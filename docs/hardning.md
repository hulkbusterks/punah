# Punah Hardening Checklist

Audit-derived fixes ordered by severity and blast radius. Apply one item at a
time, add a deterministic regression test for each behavior change, and run
the full workspace gate after every step:

```bash
cargo fmt --all -- --check && \
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings && \
cargo test --workspace --all-targets --all-features --locked
```

---

## P0 — Crash Recovery & Durability Invariants

- [ ] **1. Tolerate torn 128-byte headers at the unsealed tail of active segments**
  - **Where:** `crates/punah-store/src/lib.rs` (`replay`, inside `if candidate.scan_suffix`) and `crates/punah-engine/src/recovery.rs` (`recover_segment`).
  - **Issue:** Both active-tail scanners only stop on all-zero 128-byte headers, `DecodeError::Incomplete`, or `DecodeError::InvalidCommitMarker`. A torn header with partial non-zero magic bytes passes the all-zero check and fails recovery with `BadMagic` / `HeaderChecksumMismatch` instead of truncating cleanly at the last valid record boundary.
  - **Fix:** Inside the unsealed active-tail scan *only* (never `strict_prefix`), treat any decode/copy error (`Err(_) => break`) as the end of the committed tail.

- [ ] **2. Use `sync_all()` instead of `sync_data()` in `FileMetadataIo`**
  - **Where:** `crates/punah-metadata/src/publication.rs` (`FileMetadataIo::flush` and `open`).
  - **Issue:** `sync_data()` (`fdatasync`) flushes file contents but can skip filesystem extent-allocation metadata updates when manifest checkpoints or journal records extend `metadata.punah`.
  - **Fix:** Replace `self.file.sync_data()` with `self.file.sync_all()`.

- [ ] **3. Flush the active segment before publishing a manifest checkpoint**
  - **Where:** `crates/punah-store/src/lib.rs` (`publish_manifest` and `rotate`).
  - **Issue:** `publish_manifest()` records `writer.reserved_boundary()` as `strict_prefix` without syncing the active segment first (unlike `rotate()` and `finish_prepared_compaction()`), risking a manifest that points to unflushed `Buffered` bytes after a crash. Additionally, if `publish_manifest()` fails inside `rotate()` after `self.writer` has already been replaced with the new segment, subsequent writes could append into an un-manifested segment.
  - **Fix:** Call `self.writer.device().sync_all()?;` at the start of `publish_manifest()`, and set `self.poisoned = true` if `publish_manifest()` fails after swapping `self.writer` inside `rotate()`.

- [ ] **4. Enforce `IO_DRAIN` on `io_uring` `Fsync` SQEs**
  - **Where:** `crates/punah-device/src/uring.rs` (`Pending::entry`).
  - **Issue:** `opcode::Fsync` is built without `squeue::Flags::IO_DRAIN`, allowing the kernel to execute an `fsync` SQE concurrently ahead of in-flight `Write` SQEs submitted in the same batch.
  - **Fix:** Add `.flags(squeue::Flags::IO_DRAIN)` to the `opcode::Fsync` SQE builder.

- [ ] **5. Validate `journal_tail.generation` before writing manifest bytes**
  - **Where:** `crates/punah-metadata/src/publication.rs` (`publish_checkpoint` and `read_object`).
  - **Issue:** `publish_checkpoint` checks `journal.generation == checkpoint.generation` only *after* `append_committed(manifest, ...)` has already written and flushed the manifest, leaving orphaned manifest bytes on mismatch. `read_object` also allocates `vec![0; length]` (up to 64 MiB) before checking `pointer.offset + pointer.length <= self.io.size()?`.
  - **Fix:** Check `journal.generation == checkpoint.generation` immediately after `read_journal(pointer)?` and verify `end <= self.io.size()?` before allocating in `read_object`.

---

## P1 — Service Limits, Routing Safety & Compaction Bounds

- [ ] **6. Enforce `RequestLimits` on protocol v2 requests**
  - **Where:** `crates/punah-service/src/v2_service.rs` (`RuntimeService::handle_v2_at`).
  - **Issue:** `handle_v2_at` validates wire shape via `validate_v2` but skips `self.limits` (`max_key_bytes`, `max_value_bytes`, `max_frame_bytes`), allowing v2 `ArtifactPut` / `ResultPublish` frames to bypass configured `Config::limits` that v1 enforces.
  - **Fix:** Enforce `self.limits` at the top of `handle_v2_at` before dispatching, returning `Status::Invalid` when exceeded.

- [ ] **7. Fail closed if `shard_count` is reduced on restart**
  - **Where:** `crates/punah-runtime/src/lib.rs` (`Runtime::open_with_compaction`).
  - **Issue:** Reopening a directory previously initialized with `shard_count = 8` (`shard-0000..0007`) using `shard_count = 4` opens `shard-0000..0003` without noticing `shard-0004..0007`, silently stranding data and misrouting keys.
  - **Fix:** Scan `config.directory` on startup and fail closed if any `shard-NNNN` directory exists with `NNNN >= config.shard_count`.

- [ ] **8. Allow owners to release expired leases cleanly**
  - **Where:** `crates/punah-runtime/src/lib.rs` (`Request::LeaseRelease`).
  - **Issue:** Calling `leases.authorize(..., now)` before `leases.release(...)` rejects expired leases with `LeaseError::Expired`, leaving stale entries in `LeaseTable` even when no other worker has reacquired the lease.
  - **Fix:** Call `leases.release(namespace, &operation, token)` directly (which verifies owner-token equality without rejecting expired deadlines).

- [ ] **9. Harden compaction slice durability, cohort caps, and input validation**
  - **Where:** `crates/punah-store/src/compaction_job.rs` (`copy_compaction_slice` and `begin_compaction`).
  - **Issue:** `copy_compaction_slice` submits `Durability::LocalDurable` on every slice even though the output file is private until `prepare_compaction_output` calls `device.sync_all()` + `sync_directory`; custom `CompactionSliceBudget` values can exceed `MAX_COHORT_RECORDS` (64) or `MAX_COHORT_BYTES` (1 MiB) and trigger `QueueFull`; and `begin_compaction` does not reject duplicate `(id, generation)` entries in `plan.input_segments`.
  - **Fix:** Use `Durability::Buffered` inside `copy_compaction_slice`, flush `pending` at `64` records / `1 MiB` boundaries, and reject duplicate `(id, generation)` pairs in `begin_compaction`.

- [ ] **10. Harden `punah-admin` quarantine syncs, CLI args, and concurrent-process safety**
  - **Where:** `crates/punah-admin/src/lib.rs` and `crates/punah-admin/src/main.rs`.
  - **Issue:** `fs::create_dir_all(&quarantine)` syncs `directory/quarantine` but not parent `directory` before `fs::rename` starts; `main.rs` silently ignores trailing CLI arguments on `inspect` and `quarantine-orphans`; and neither `Store` nor `punah-admin` acquires an advisory lock on `metadata.punah` to prevent running `quarantine-orphans` or `repair` against a live `punah-server`.
  - **Fix:** Sync parent `directory` immediately after `create_dir_all(&quarantine)`, reject trailing CLI args on all subcommands in `main.rs`, and acquire a shared/exclusive advisory file lock (`File::try_lock`) on `metadata.punah`.

---

## P2 — Event Ordering, Codec Canonicalization & Throughput

- [ ] **11. Fix subscription cursor race and sticky lag state in `punah-events`**
  - **Where:** `crates/punah-events/src/lib.rs` (`EventBus::subscribe` and `Subscription::try_next`).
  - **Issue:** `subscribe()` reads `observed_cursor` after releasing `subscribers.lock()`, allowing a concurrent `publish()` to trigger a spurious `Poll::Lagged` on the first `try_next()`. Additionally, `lagged.swap(false)` clears lag before `resynced_through` is called.
  - **Fix:** Snapshot `observed_cursor` while holding `subscribers.lock()` before pushing `sink`, and maintain a sticky `needs_resync: bool` flag cleared only by `resynced_through`.

- [ ] **12. Avoid phantom sequence increments on TTL expiry and replace O(N) expiry insertion**
  - **Where:** `crates/punah-engine/src/sharded.rs` (`expire_at` and `insert_expiry_sorted`).
  - **Issue:** `expire_at` passes `expiry.sequence.saturating_add(1)` to `apply_expiry`, fabricating a phantom sequence that collides with the next real mutation; `insert_expiry_sorted` performs an O(N) scan + `VecDeque::insert` shift on every TTL write.
  - **Fix:** Pass `expiry.sequence` to `apply_expiry`, and replace `VecDeque` linear insertion with `BinaryHeap<Reverse<...>>`.

- [ ] **13. Tighten canonical padding and tombstone checks in `punah-record`**
  - **Where:** `crates/punah-record/src/codec.rs` (`decode_validated_ref`) and `crates/punah-record/src/aligned.rs` (`decode_aligned_extent`).
  - **Issue:** `codec.rs` allows non-minimal `total_len` padding, unverified non-zero padding bytes, and non-empty tombstone payloads/content hashes; `aligned.rs` accepts `count == 0` extents and does not check strictly increasing interior sequence numbers.
  - **Fix:** Enforce `align_up(content_end, 8) == Some(total_len)`, zero padding bytes, and empty tombstone payload / zero `content_hash` in `codec.rs`; reject empty extents and verify `windows(2)` sequence monotonicity in `aligned.rs`.

- [ ] **14. Batch pipelined v2 mutations, enable `TCP_NODELAY`, and upgrade fault-injection tests**
  - **Where:** `crates/punah-server/src/lib.rs` (`handle_versioned_batch`), `crates/punah-network/src/{server.rs,connection.rs}`, `crates/punah-device/src/{file.rs,uring.rs,crash.rs}`, and `crates/punah-metadata/src/publication.rs` tests.
  - **Fix:**
    - Group pipelined v2 mutations into cohort batches in `NodeHandler::handle_versioned_batch` and buffer small pipelined responses with `TCP_NODELAY` in `serve_versioned_connection`.
    - Reuse a single `FrameBuffer` in `serve_connection`, shrink high-water allocations after large frames, and check `StopHandle` periodically so idle connections do not block shutdown for 30s.
    - Use `fallocate` / `posix_fallocate` (with `set_len` fallback) when creating segment files, and add torn-write + out-of-order completion fault injection to `CrashDevice` and `MemoryIo`.
1. Replace eprintln! in library code (punah-network/src/server.rs) with structured observer callbacks or tracing:
	• In punah-network/src/server.rs (eprintln!("Punah connection closed after error: {error}");), library crates shouldn't write directly to stderr. Either pass an on_connection_error hook / counter or emit a structured event.
2. Add #[non_exhaustive] on public error enums (StoreError, PublicationError, DeviceError, AppendError):
	• Marking public error enums #[non_exhaustive] is standard idiomatic Rust library hygiene so adding an error variant later isn't a semver-breaking change.
3. Keep a crystal-clear README.md with architecture diagram + reproducible benchmark numbers + explicit non-goals:
	• Senior systems engineers love honesty—stating up front "Punah is a single-node persistent artifact & exact-operation cache with fenced computation leases; multi-node replication and SPDK are explicit roadmap items" earns 10x more respect than overclaiming.

    1. Add a clean ASCII architecture diagram right under ## Initial scope in README.md:
	• A 12-line ASCII diagram showing Client (v1 / v2 TCP) -> punah-network -> punah-service (0x01 || ArtifactId / 0x02 || OperationId) -> punah-runtime (per-shard sync_channel + LeaseTable) -> punah-engine (SegmentWriter group-commit cohorts) -> punah-store (mmap reads + punah-metadata dual-slot superblocks) lets a senior engineer grasp the entire data & control path in 5 seconds.
2. Add two more fuzz targets in fuzz/fuzz_targets/:
	• decode_protocol_v2.rs: Differential fuzzer for punah_protocol::v2::decode(data) + encode(frame.to_owned()) round-trip canonicalization.
	• decode_metadata.rs: Differential fuzzer for punah_metadata::{decode_superblock, decode_manifest, decode_journal_entry} + punah_record::decode_aligned_extent.