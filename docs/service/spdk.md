# SPDK service

For a first build, start with the [SDK and standalone probe](#file-backed-blobstore-probe).
For PostgreSQL, follow the [cluster setup and restrictions](README.md#restricted-postgresql-storage-mode).

## SPDK file-backed service

On Linux, configure the [pinned SPDK SDK](#file-backed-blobstore-probe)
and build the optional binary. Use existing private mode-0700 directories on
a filesystem supporting direct I/O (tested on ext4). For example:

```sh
cargo build --locked -p pg_spd_service_spdk --bin pg_spd_service_spdk
service="${CARGO_TARGET_DIR:-target}/debug/pg_spd_service_spdk"
root=$(mktemp -d /var/tmp/pg-spd-demo.XXXXXX)
install -d -m 700 "$root/store" "$root/ipc"
"$service" init "$root/store" 12345
"$service" serve "$root/store" "$root/ipc" 12345 --max-clients 8
```

For PostgreSQL use its actual system identifier in place of `12345`.
`init` exclusively creates `store.aio` (256 MiB logical image, 129 object
slots including the journal). `serve` only opens it. Both hold the inode lock,
attach that same file via `/proc/self/fd`, disable PCI/hugepages and use a
private SPDK administration socket inside the store directory. No raw device
or PostgreSQL/extension changes are required.

### Optional RAM cache

On Linux, the pinned SPDK 26.09 SDK
includes OCF by default. For an older CMake build directory with OCF disabled,
reconfigure with `-DSPDK_WITH_OCF=ON` and rebuild the SDK. Point
`PKG_CONFIG_PATH` and `LD_LIBRARY_PATH` at that SDK. Build the service with
`cargo build --release --locked -p pg_spd_service_spdk --features ocf`. Format the
private image normally. To cache it, add `--ocf-wt` to **serve**, not `init`.
The default build does not link OCF; it rejects the flag, and even an
OCF-enabled binary uses plain AIO unless requested.

The cache is a fresh RAM bdev in write-through mode with 4 KiB lines;
the AIO image remains the backing store. `--ocf-wt` alone uses 64 MiB.
Add `--ocf-cache-mib N` to `serve` to select a whole number of MiB from
64 through 80. The size option requires `--ocf-wt`; it does not enable
caching by itself. For example:

```sh
pg_spd_service_spdk serve "$store" "$ipc" "$cluster_id" --ocf-wt --ocf-cache-mib 72
```

This is the **device size including OCF metadata**, not usable capacity.
On the [tested SDK](../investigations/ocf-capacity.md), 64, 72 and 80 MiB
left 28.375, 36.375 and 44.125 MiB for cache lines. Check occupancy, free
lines and pass-through reads rather than assuming a heap fits. The limit
keeps the tested range within the existing memory reservation; a 128 MiB
device [failed attachment](../investigations/large-scans.md) at that budget.

Change size on a subsequent service start, not on a live mount. Neither the
cache contents nor the cache device must survive a restart. Blobstore still issues explicit
flushes through the selected bdev; never switch the live cache mode or treat
RAM as persistent. The OCF-linked binary reserves 1 GiB of SPDK memory even
in its plain mode: the pinned module's request pools initialize at startup
and failed to initialize with 512 MiB on the test VM. The normal, non-OCF
build retains its 512 MiB setting. See the [cache comparison](../investigations/spdk-page-cache.md#write-through-ocf-with-postgresql-unchanged).
`cargo test --locked -p pg_spd_service_spdk --features ocf --test blob_reopen -- --test-threads=1`
formats the plain core and reopens through a fresh cache, including injection
of a failed flush below OCF. PostgreSQL WAL recovery and crashes on either
side of the checkpoint barrier were also tested with `serve --ocf-wt`.

**Do not use volatile OCF write-back.** The normal bdev flush can succeed
with dirty pages and journal records still in RAM. The
[cache-loss probe](../investigations/spdk-ocf-write-back.md#volatile-ocf-write-back) lost both
acknowledged overwrites and a length change on reopen. There is no
`--ocf-wb` service flag. A successful clean shutdown is not a test of this
boundary.

### I/O depth and queued writes

**Optional concurrent reads.** `serve --read-depth 2` or `--read-depth 4`
allows consecutive reads to overlap on one SPDK
reactor, even for the same pages of one fork. The default `--read-depth 1`
is serial. The setting works with both plain AIO and `--ocf-wt`. It does
not change PostgreSQL requests or the synchronous client's single exchange.

The selected reactor depth `D` is both the shared execution limit and the
maximum window for one [standalone read pipeline](ipc.md#standalone-read-pipeline).
This also applies to `--io-depth` and `--queue-writes` (depth four).
With `N` configured clients the service reserves `N * D + 1` response
chunks of up to 262,400 bytes, not counting iceoryx2 metadata. At eight
clients and depth four this is about 8.3 MiB for replies. Each pipeline
with window `d` reserves `2 * d + 1` header-only request chunks (256 bytes
each); ordinary clients still use three full-size request chunks. Stop
existing users before changing depth; use a fresh private IPC namespace
if the old service configuration is still registered.

**Optional concurrent buffered writes.** Use `serve --io-depth 2` or
`--io-depth 4` **instead of** `--read-depth` to also overlap existing-page
`BufferedWrite` requests. This does not enable checkpoint writes in PostgreSQL
or change `Write` durability. Reads may overlap each other. If either request
is a buffered write, they must target different relation forks or disjoint
page ranges. The scheduler checks the complete range against both active
and earlier queued requests, so a read cannot pass a waiting overwrite of
the same page. Independent requests can still pass that waiter.

**Optional queued writes.** `serve --queue-writes` replaces both depth
flags. It selects mixed I/O at depth four, and allows the service to reply
to a **single-page** `BufferedWrite` after validation, copying into owned DMA
memory and successful Blobstore submission. PostgreSQL must still have
`pg_spd.checkpoint_writes=on` to issue buffered writes. For example:

```sh
pg_spd_service_spdk serve "$store" "$ipc" "$cluster_id" --queue-writes --poll-ipc-yield
```

The checkpointer can now send the next page before the preceding transfer
completes. There are at most four active page operations, **not** four per
client. At capacity the scheduler waits for a completion before admitting
another operation. A reply releases an IPC slot, not the storage slot or
its range. Overlapping reads and writes wait for completion; there is no
cache lookup or write merging. Multi-page buffered writes still wait for
all chunks. Durable writes, growth, journal and lifecycle operations do not
use early replies. Plain AIO and OCF write-through are both supported.

Submission rejection and inline failures are reported on the original
request. An error after an early reply is logged and fences the mount:
subsequent requests, including checkpoint `Sync`, cannot succeed. There
is no second reply or automatic replay. Request telemetry measures through
the reply attempt, not the lifetime of the deferred transfer. See the
[queued write comparison](../investigations/spdk-queued-writes.md#queued-spdk-writes).

### IPC scheduling

**Recommended CPU placement.** Pin the SPDK reactor to a dedicated CPU and
exclude it from PostgreSQL's CPU affinity mask. Prefer a separate physical
core so PostgreSQL does not compete with the reactor on an SMT sibling.
Continuous polling can use 100% of the dedicated CPU even when idle. This
is expected and does not by itself indicate a performance problem.

**Optional reactor polling.** By default a separate IPC thread waits on
notifications and exchanges owned frames with the reactor. `serve --poll-ipc`
instead polls iceoryx2 on the existing SPDK reactor, without another polling
thread. The frontend yields to storage and native completion processing
when no reply is ready. This avoids waking a separate thread per completion,
but IPC work including periodic node cleanup now competes with storage on
one core. Both polling modes advertise support for the optional
[adaptive read client](ipc.md#request-and-reply-notifications); the default
client continues to send request notifications.
Reply notifications, liveness checks and the wire format do not change.
See the [measured tradeoffs](../investigations/spdk-ipc-polling.md#polling-ipc-on-the-spdk-reactor).

On a shared CPU, `serve --poll-ipc-yield` is an alternative to `--poll-ipc`.
Both run IPC on the storage reactor. The yielding mode asks the OS to run
another runnable thread when the completion queue is empty and **no request
loans or queued writes are outstanding**. It never sleeps or waits for an IPC event, and it
keeps polling while any accepted request needs progress. Unlike yielding a
Rust future to the SPDK executor, this can give PostgreSQL time on the same
CPU. It is not an idle power-saving mode: without competing work the OS can
immediately schedule the reactor again. Keep this opt-in; [read gains came
with mixed write results](../investigations/spdk-ipc-polling.md#yielding-an-idle-spdk-reactor).

### Ordering, shutdown and profiling

In all modes the IPC frontend binds only after store recovery. It holds no
more request loans than the selected depth. Only owned frames, slot numbers
and optional timing data reach the scheduler, not the loans themselves.
Replies can complete out of order through their original loans.
Other clients can queue at the shared-memory endpoint. Every operation outside
the selected group, including `Write`, `Sync`, growth and lifecycle changes,
drains preceding work and executes alone before later requests can start.
`Write` waits for a whole-device flush. With experimental
[checkpoint writes](README.md#restricted-postgresql-storage-mode), `BufferedWrite`
normally waits for the Blobstore overwrite, not a flush. A subsequent
`Sync` drains all prior submissions, checks their results and flushes
the entire bdev, including through OCF. A failed flush fences the store.
The pinned Linux AIO bdev calls `fsync` synchronously on flush. Even
with `--poll-ipc` the reactor cannot poll while inside that call. Growth
also runs exclusively between the data and journal barriers, so an
unrelated read can wait for both. See the [matched SQL and reactor
trace](../investigations/reactor-blocking.md). This is not a measurement
of native NVMe.

The service installs its own SIGINT/SIGTERM handlers before
SPDK starts; SPDK does not replace them. They flag the IPC loop to stop
admission; accepted work completes,
the healthy store is synced and unloaded, and only then is SPDK stopped.
File-specific workers and `--trace-reads` do not apply. SPDK supports
the same `serve --profile-every N --profile-output NEW_FILE` signals as the
file service, with a [read-specific report](../benchmarks/profiling.md#optional-steady-state-profiling).
On a disposable store served from initialization, add `--capture-requests NEW_FILE`
to record the same [bounded header stream](file.md) as the file service.
Start and stop at quiescent boundaries. All validated admissions in the
window are captured regardless of sampling interval, not just reads. The
private file contains identifiers and access patterns but no page contents.
The 32,768-header limit includes setup geometry changes. Incomplete,
failed or overflowed captures are rejected on shutdown. Outstanding ordinals
track IPC replies, **not** completion of early-acknowledged writes.

## PostgreSQL recovery test

To run all PostgreSQL service scenarios as in CI, use the extension installed
against the pinned PG19 build with injection points and the absolute path of
the SPDK binary just built:

```sh
TMPDIR=/var/tmp PG_SPD_TEST_SPDK_SERVICE="$(realpath "$service")" \
  cargo test --locked -p pg_spd_e2e --test smgr ipc_wait:: \
    -- --include-ignored --skip ipc_wait::service_child --test-threads=1
```

Without `PG_SPD_TEST_SPDK_SERVICE` the same command exercises the file service.
`service_child` is the file-service subprocess entry point, not a scenario.
The suite covers client lifetime, cancellation, worker reads, truncation,
and checkpoint failures before and after the storage barrier. The lifecycle
case checks cold reads, externally stored forks, checksum
failure on an intentionally damaged page, crash/WAL replay, and rejection of
a replacement service.
Both sides of that checkpoint test passed on a private ext4 AIO image. This is
not a hardware power-loss test.


## File-backed Blobstore probe

The [standalone contract test](../../crates/service-spdk/tests/blob_reopen.rs) runs on
Linux without PCI, hugepages, root, or PostgreSQL. Each fixture uses an exclusively
locked, newly created 64 MiB file under `/var/tmp` (use a filesystem supporting direct I/O; tested
on ext4). Children run one at a time, each with a single reactor and 512 MiB
of SPDK memory. The SPDK crate is a workspace member but is not built by default.

Initialize the `rust-spdk-io` submodule and use its [SPDK 26.09 SDK](../../rust-spdk-io/README.md#install-spdk-ubuntudebian)
with bundled DPDK 26.03.0. For a system install, set `PKG_CONFIG_PATH` to
`/opt/spdk/lib/pkgconfig`. For the locally built `.deb`, a private extraction
also works:

```sh
sdk="$HOME/.local/share/pg_spd/spdk-26.09"
dpkg-deb -x rust-spdk-io/build/spdk_26.09_amd64.deb "$sdk"
export PKG_CONFIG_PATH="$sdk/opt/spdk/lib/pkgconfig"
export PKG_CONFIG_RELOCATE_PATHS=1
export LD_LIBRARY_PATH="$sdk/opt/spdk/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
```

From the repository root, run:

```sh
cargo test --locked -p pg_spd_service_spdk --test blob_reopen -- --test-threads=1
```

This runs the same exact byte-I/O and page-store contract cases as the POSIX
file backend. On SPDK it also fails a bdev flush after writing page six, checks
the fence, and exits before unloading. A fresh process replays the journal and
verifies the old five-page EOF and contents. A successful retry then exits at
acknowledgement *without* unloading; a final reopen verifies the six pages.
The [physical format and barriers](../architecture/storage-backend.md#spdk-blobstore) are
independent of the shared journal's relation identity and logical length.
This tests process restart, not power loss, real NVMe, or PostgreSQL recovery.
