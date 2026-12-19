# File service

[Start a disposable store](README.md#run-a-disposable-service) with `pg_spd_service_file`.
For the shared wire format and client contract, see [IPC](ipc.md).

## Bounds, notifications, and ownership

The CLI's experiment defaults are:

| Resource | Limit |
| --- | --- |
| Allocated physical object lengths | 64 MiB total, including metadata/retained objects |
| Physical objects | 256, including object zero |
| Allocation unit | 32 KiB |
| Relation-fork identities | 128, including tombstones |
| Metadata journal | 4096 records, preallocated plus header and allocation rounding |
| Shared-memory storage servers | 1 |
| Client ports | 8 by default; `serve --max-clients N`, 1-128 |
| Accepted requests, including queued/executing/completing | At most the configured client limit |
| File-I/O blocking workers / concurrently submitted page jobs | 2 / 2 |
| Housekeeping jobs / total Tokio blocking-thread cap | 1 / 3 |
| Outstanding requests / loaned requests per client | 1 / 1 |
| Buffered / borrowed responses per pending request | 1 / 1 |
| Encoded protocol header, including its length prefix | 256 bytes |
| Page payload / growth work per request | 256 KiB |
| Shared request/response slice | 262400 bytes maximum |
| Diagnostic payload | 1024 UTF-8 bytes |

Both request and response safe-overflow/overwrite modes are disabled. Full
queues and failed loans/sends produce explicit errors, never silent replacement
of storage requests. Shared-memory allocation is static: an oversized loan does
not grow a pool. Each client preallocates three maximum-sized request chunks.
The single storage owner preallocates at most `max_clients + 1` response chunks,
covering one retained completion per normal client and its current response.
At the default client limit, these payload pools account for about 8.3 MiB,
excluding iceoryx2 headers/alignment, event/control storage, and local buffers.
At capacity `N` with all clients connected, the payload-pool budget is
approximately `(4N + 1) * 262400` bytes; at 128 it is about 128.4 MiB.
This IPC memory is separate from the 64 MiB physical page-store budget.
Exhausted response pools are reported; raw callers must not retain old response
loans while issuing new requests beyond this client contract.

One event service provides **targeted** notifications to the storage owner and
the requesting client's unique listener. An idle client is not woken for other
clients' I/O. The service uses a current-thread Tokio runtime: the duplicated
notification descriptor is registered with its reactor, alongside file-job
completions and a 100 ms shutdown/maintenance timer. Synchronous clients retain
their event wait with a 100 ms peer-liveness recheck. Dead-node cleanup also runs
periodically in one bounded blocking housekeeping job, using only a cloned
private configuration. Enumeration/removal never runs on the coordinator
reactor or takes an iceoryx2 port/loan to another thread. A reserved blocking
slot prevents maintenance from occupying either file-worker slot. Completed
housekeeping is reaped and the next pass scheduled even under continuous IPC.
Shutdown joins any outstanding pass, then makes one final scoped cleanup
attempt. There are no connection worker threads. A live idle client retains its port until drop;
unlike the removed stream transport, there is no idle-connection eviction.

## File workers and scheduling

The Tokio coordinator alone owns iceoryx2 ports, active request loans, request
ordering, and completion delivery. Its bounded scheduler prepares existing-page
reads/writes and runs at most two file jobs using `spawn_blocking`. There is no
`Arc<Mutex<PageStore>>` and no unbounded submission to Tokio's blocking queue.
Each file job receives only owned buffers and reference-counted file/store-lock
handles, never IPC loans or PostgreSQL resources.

Reads and writes to different relation forks can overlap. All page I/O within
one fork is ordered by its in-flight ticket. Create, extend/zero-extend,
truncate, drop, sync, Hello/Ping, and existence/size lookups are by default global scheduling
barriers: they wait for all earlier page jobs, and later requests cannot bypass
them. Hello, Ping, Exists, and Nblocks then complete directly on the coordinator
without a blocking-worker handoff; these operations inspect only in-memory
state and do not allocate physical storage or issue filesystem I/O. Their
validation, error responses, and failure fence are unchanged.
For mutations and sync, the exclusively owned engine is temporarily transferred
to a blocking job and returned on completion; metadata is never mutated
concurrently or shared between workers. Truncate and drop still persist journal
records, so they are not eligible for the inline path. Allocation, fsync, and
journal I/O therefore do not block the coordinator's reactor.

### Overlap unrelated reads with growth

The experimental `serve --growth-reads` flag changes **only** the ordering
of existing-page reads relative to `Extend` and `ZeroExtend`. Growth still
drains earlier jobs. Before giving the authoritative store to the growth
worker, the coordinator captures committed EOFs and already-open positional
file handles for other live forks. It can use the second worker for one
in-range read at a time; it cannot open files, write, consult a growing EOF
or service `Nblocks` through this view. A miss or same-fork read goes through
the normal store after growth. Reads do not pass an earlier queued write,
control request or checkpoint `Sync`. No later mutation starts until the
overlapping read is accounted for and the store is reclaimed.

Allocation, data sync, journal sync, and length publication use the unchanged
growth implementation. Overlap retains the store lock, and physical failure,
loss of the growth owner, or a worker panic fences the read view. The
coordinator checks the fence again before returning read data and before
acknowledging growth. Reclaim rejects mismatched or outstanding read leases.
There is no PostgreSQL ABI, protocol, disk-format, or durability-policy change.

### Scoped growth sync

Independently, `serve --scoped-growth-sync` changes which files the two growth
barriers cover. By default both are store-wide. With the flag, `Extend` and
`ZeroExtend` first sync the growing file (including initialized gaps and new
capacity), then write and sync the journal length record before publishing
EOF or sending OK. Create has already persisted the directory entry. No
unrelated dirty flag is cleared: a buffered overwrite on another fork can
still be lost before its own durability boundary, and checkpoint `Sync`
still drains and syncs the whole store. A failed growth sync fences the
store; reopen still validates the journal and performs a store-wide barrier.
This option neither enables overlapping reads nor changes WAL or checkpoint
ordering. It is **off by default**.

### Completion and failure

The coordinator retains active loans until storage completion, even if the
requester dies. It sends a response only after the engine's durability contract
is satisfied. An abandoned request that iceoryx2 has not delivered may be discarded;
delivery to the storage owner is the acceptance boundary. Already accepted
storage work is not cancelled merely because its response is no longer wanted.
Worker panics and uncertain writes fence the store, reject queued/new work, and
drain other outstanding jobs; Tokio cancellation is not treated as cancelling
an underlying blocking write.

## Profiling and capture

Optional benchmark profiling uses fixed-size histograms by default.
`serve --profile-every N --profile-output NEW_FILE` samples read/write request
IDs divisible by N (1-1,000,000). SIGUSR1 starts and SIGUSR2 stops one admission
window; selected jobs still finish and contribute after the stop signal.
The same window counts read admissions by page count and records peak
outstanding and submitted read requests independently of timing sampling.
For sampled, successful read replies, service schema 3 times worker completion
to coordinator handoff, response loan acquisition/initialization, payload copy,
send, and targeted notification. It reports both all sizes and exactly 128 KiB.
These timers do not measure client scheduling latency. File workers still own
their buffers; no response loan leaves the coordinator.
Service schema 4 also times the file worker's `write_all_at` and `sync_all`
separately for sampled existing-page writes. Both must succeed before the
service sends OK; the two timings are published only when send and notification
also succeed. Profiling neither adds a sync nor defers one.
Schema 5 also records **all** validated write admissions by request size and
peak queued-plus-submitted and submitted-but-not-reaped writes. Reads and
writes are counted separately; these are service depths, not device depths.
In schema 6 both write operations count as writes, but `successful_write_jobs.sync_all`
only counts syncs actually issued by successful durable write jobs. It does
not include object fsyncs inside a subsequent store-wide `Sync`.
With the additional `--trace-reads` flag, schema 7 includes `read_trace`:
per-delivery timestamps for successful sampled reads and exclusive lifecycle
holds, relative to one monotonic service clock. The trace contains caller
IDs, fork identities (tablespace, database, relfilenumber, fork number) and
block numbers, not page contents. It retains at most 8,192 events in total;
`omitted` counts overflow without failing storage requests. The trace is null
unless explicitly requested. See the [foreground read breakdown](../investigations/update-contention.md#why-foreground-reads-wait)
for interval definitions and limits on attribution.
Schema 8 adds `growth` to successful `Extend` and `ZeroExtend` lifecycle spans
dispatched inside the trace window. It records allocation calls and bytes
added, zero and supplied-page writes, the length-record write, and the two
barriers. Each barrier includes nested `sync_all()` counts and times for the
growing object, journal, other objects, and directory. These are elapsed
times, not bytes flushed or device service times. A failed operation does not
publish a successful growth breakdown; its lifecycle status remains visible.
Ordinary runs do not allocate a growth probe or take these timestamps.
Schema 9 adds `sync_dirty_objects` to traced `Sync` spans. This is the dirty
file count at dispatch after earlier jobs drained. On success each such file
was synced; it is not a byte count and does not include directory sync.
For a disposable store served from initialization, `--capture-requests NEW_FILE`
alongside the profiling flags records pre-window geometry changes and every
validated request admitted between SIGUSR1 and SIGUSR2. It records encoded
**headers only**, the outstanding request ordinals and successful reply
counts, never page bytes. The capture still identifies the cluster, requester
PIDs, relation forks and accessed blocks; treat it as operator diagnostics.
It is a new private file, not a backup. An incomplete/overflowed capture
(32,768 setup and measured headers combined) is rejected on shutdown.
The [Linux replay control](../investigations/transport-replay.md#isolating-transport-with-a-matched-request-replay)
is compiled only into the library test binary. It cannot be selected by the
service and is not an IPC fallback.
The report is written on quiescent shutdown. Without the flags, profiling and
these signal handlers are disabled. PostgreSQL's restart-only
`pg_spd.profile_io_every` defaults to zero; when enabled, its wait adapter
records returned exchange stages outside iceoryx2 library frames. Sampling
also times direct loan-to-page scatter for successful 128 KiB read chunks.
The client never scatters an unvalidated response into PostgreSQL buffers. Profiling
adds clocks/counter updates, not new wait sets, IPC ports, or storage work.
Keep it off for ordinary runs and compare matched profiling-off/on runs.
See [profiling units and limitations](../benchmarks/profiling.md#optional-steady-state-profiling).
