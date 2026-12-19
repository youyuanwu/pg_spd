# OCF cache loss and durability

**Question.** Can a volatile write-back cache preserve acknowledged Blobstore changes across a crash?

**Decision.** Do not enable volatile write-back. An ordinary bdev flush does not drain dirty cache lines to the image.

[SPDK service](../service/spdk.md) | [Durability contract](../architecture/durability.md)

## Volatile OCF write-back

Keep the service's optional RAM cache in **write-through** mode. With
SPDK 26.09 and its pinned OCF, a successful `BdevDesc::flush()` is **not**
a write-back cache drain:

- [SPDK maps a bdev flush to `ocf_core_submit_flush`](https://github.com/spdk/spdk/blob/0bbb7fe4dccfb31e8d446da8822360704949d1e9/module/bdev/ocf/vbdev_ocf.c#L570).
  [OCF forwards it to both devices](https://github.com/Open-CAS/ocf/blob/6ad1007e6fa47ff6468eaba0b304d77334c34d4a/src/engine/engine_flush.c#L39)
  without copying dirty cache lines to the core. A malloc bdev cannot
  preserve those lines across process exit.
- The separate [management flush](https://github.com/Open-CAS/ocf/blob/6ad1007e6fa47ff6468eaba0b304d77334c34d4a/src/mngt/ocf_mngt_flush.c#L557)
  collects dirty lines for cleaning. A successful
  [`bdev_ocf_flush_start`](https://github.com/spdk/spdk/blob/0bbb7fe4dccfb31e8d446da8822360704949d1e9/module/bdev/ocf/vbdev_ocf_rpc.c#L423)
  only means the operation was accepted; wait for `bdev_ocf_flush_status`
  to report `in_progress=false` and check `status`. SPDK also
  [drains during unregister](https://github.com/spdk/spdk/blob/0bbb7fe4dccfb31e8d446da8822360704949d1e9/module/bdev/ocf/vbdev_ocf.c#L330),
  so orderly teardown can hide a broken durability boundary.

### Reproduction

With the [OCF SDK environment](../service/spdk.md#file-backed-blobstore-probe)
and disk-backed `/var/tmp`, run the ignored [native characterization](../../crates/service-spdk/tests/blob_reopen/ocf_flush.rs):

```sh
cargo test --release --locked -p pg_spd_service_spdk --features ocf \
  --test blob_reopen ocf_flush::volatile_cache_barriers -- --exact --ignored --nocapture
```

### Results

Each case starts from a fresh five-page relation on a disposable AIO
image. The writer issues a durable overwrite, a buffered overwrite with
`Sync`, and an extension to six pages followed by `Sync`. All three new
pages read back correctly through OCF before exit. The writer exits
without Blobstore unload or SPDK shutdown. A fresh process reopens the
plain image without the cache. Observed dirty counts are in 4 KiB units:

| Test mode | Dirty after `Sync` | Management status | Dirty at exit | Recovered length |
|---|---:|---:|---:|---:|
| Write-through | 0 | Not requested | 0 | 6 |
| Write-back | 7 | Not requested | 7 | 5 |
| Write-back, drain then `Sync` | 7 | 0 | 0 | 6 |
| Write-back, failed backing write during drain | 7 | -1000025 | 7 | 5 |
| Write-back, failed backing flush during drain | 7 | -1000025 | 7 | 6 |

Ordinary write-back recovered the original five pages byte for byte,
losing **both** overwrites as well as the extension. Write-through and
the successful drain recovered all six expected pages. The failed drains
illustrate why a failure must fence storage even when the new bytes happen
to be readable. Their recovered lengths are observations, not guarantees.

One drain at checkpoint time cannot protect earlier durable writes, growth
or journal publication. Even a drain at each application barrier would
need a separate crash-ordering proof: [Blobstore writes metadata chains
before their root](https://github.com/spdk/spdk/blob/0bbb7fe4dccfb31e8d446da8822360704949d1e9/lib/blob/blobstore.c#L2246),
whereas the [OCF cleaner sorts by core address](https://github.com/Open-CAS/ocf/blob/6ad1007e6fa47ff6468eaba0b304d77334c34d4a/src/utils/utils_cleaner.c#L793).
The successful diagnostic drain does not prove safety during partial
write-back or hardware power loss. Keep write-back test-only.
