
Punah Hardening Checklist (punah-metadata + punah-store)


Part A: crates/punah-metadata

1. Use full sync_all() instead of sync_data() (publication.rs — FileMetadataIo::flush & open):
	• Switch self.file.sync_data() to self.file.sync_all() so filesystem extent-allocation metadata on file-extending manifest/journal appends is guaranteed durable before superblock slot updates are flushed.
2. Validate journal_tail.generation before writing manifest (publication.rs — publish_checkpoint):
	• Check journal.generation == checkpoint.generation immediately after self.read_journal(pointer)? and before calling append_committed(manifest, ...) so a mismatched journal pointer doesn't leave orphaned manifest bytes on disk.
3. Check io.size() before allocating read_object buffer (publication.rs — read_object):
	• Verify pointer.offset.checked_add(pointer.length).is_some_and(|end| end <= self.io.size()?) before allocating vec![0; length] (up to 64 MiB).
4. Upgrade MemoryIo in unit tests to inject partial/torn writes (publication.rs — tests):
	• Add a torn-write failure mode in MemoryIo::write_all_at that writes &bytes[..bytes.len() / 2] into durable before returning Err so every_publication_boundary_recovers_old_or_new_root tests real torn 4 KiB sector writes.

Part B: crates/punah-store (lib.rs + compaction_job.rs)

5. Torn-header resilience in active-segment suffix scan (punah-store/src/lib.rs — replay):
	• Inside the if candidate.scan_suffix loop (and only in scan_suffix, never strict_prefix), treat any Err(_) from copy_mapped_record or decode_ref (BadMagic, ChecksumMismatch, InvalidCommitMarker, Incomplete, InvalidTotalLength) as the end of the committed suffix (break) instead of failing Store::open. A torn 128-byte header at the tail has non-zero magic bytes and currently triggers BadMagic instead of truncating cleanly.
6. Flush active segment before publishing manifest (punah-store/src/lib.rs — publish_manifest):
	• Call self.writer.device().sync_all()?; at the start of publish_manifest() (matching rotate() and finish_prepared_compaction()) so writer.reserved_boundary() never publishes unflushed Buffered bytes into strict_prefix.
7. Poison store if rotate() fails after swapping self.writer (punah-store/src/lib.rs — rotate):
	• If self.publish_manifest() returns Err inside rotate() after self.writer has already been replaced with the new segment, set self.poisoned = true before returning Err so foreground writes cannot append into an un-manifested segment.
8. Use Durability::Buffered inside compaction copy slices (compaction_job.rs — copy_compaction_slice):
	• Change output.append_cohort(pending, Durability::LocalDurable) to Durability::Buffered. The compaction output file is private and unreferenced until prepare_compaction_output runs device.sync_all()? + sync_directory, so per-slice fsyncs add redundant stalls with zero durability benefit.
9. Cap pending cohort size in compaction slices (compaction_job.rs — copy_compaction_slice):
	• Clamp pending to MAX_COHORT_RECORDS (64) and break when !pending.is_empty() and pending_bytes + encoded_len > MAX_COHORT_BYTES (1 MiB) so custom CompactionSliceBudget values cannot trigger QueueFull on append_cohort.
10. Reject duplicate segments in CompactionPlan (compaction_job.rs — begin_compaction):
	• Validate with a HashSet<(u32, u32)> that plan.input_segments contains no duplicate (id, generation) pairs so an external caller cannot double-copy live records from the same input segment.
