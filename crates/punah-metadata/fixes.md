
1. FileMetadataIo::open — Don't Zero-Extend Truncated Partial Files (publication.rs)

• Bug: if file.metadata()?.len() < SUPERBLOCK_REGION_SIZE silently extends a truncated 1..8191-byte metadata file out to 8192 bytes, which can turn a damaged/truncated file (where Slot 0 was all zeros) into PublicationError::Uninitialized instead of failing closed.
• Fix: Change the condition to if file.metadata()?.len() == 0 so only a genuinely empty 0-byte new file is extended to SUPERBLOCK_REGION_SIZE. Leave any 1..8191-byte file untouched so recover() hits UnexpectedEof and returns NoRecoverableRoot.

2. FileMetadataIo::flush — Use Full sync_all() Instead of sync_data() (publication.rs)

• Bug: self.file.sync_data() (fdatasync) flushes file data blocks, but on file-extending appends past 8192 bytes (when new filesystem extents/indirect blocks are allocated), fdatasync may not guarantee extent allocation metadata is durable before the superblock overwrite is flushed.
• Fix: Switch FileMetadataIo::flush (and the initial set_len flush in open) from sync_data() to sync_all() (fsync). Metadata writes are rare control-plane operations, so full fsync has negligible throughput impact while closing the extent-allocation crash hole.

3. Fail Closed on Equal-Generation Split-Brain (superblock.rs & publication.rs)

• Bug: Both newest_valid_superblock and MetadataPublisher::recover() silently pick Slot 0 (left.0.cmp(&right.0)) when Slot 0 and Slot 1 both validate and share gen_A == gen_B—even if their checkpoint or journal_tail pointers differ.
• Fix: If two valid slots have gen_A == gen_B, compare their decoded Superblock structs (or raw 4096-byte buffers). If identical, pick Slot 0; if they differ, fail closed with a split-brain / NoRecoverableRoot error rather than silently discarding Slot 1.

4. Validate journal_tail.generation Before Appending Manifest (publication.rs)

• Bug: In publish_checkpoint, self.read_journal(pointer)? checks decoding/CRC, then append_committed(manifest, ...) writes and flushes the manifest before verifying journal.generation == checkpoint.generation—leaving orphaned manifest bytes in metadata.punah on a generation mismatch.
• Fix: Check journal.generation == checkpoint.generation right after read_journal(pointer)? and before writing or flushing the manifest.

5. Bound read_object Against io.size() Before Heap Allocation (publication.rs)

• Bug: read_object allocates vec![0; length] (up to MAX_METADATA_OBJECT_SIZE = 64 MiB) before verifying that pointer.offset + pointer.length <= self.io.size()?.
• Fix: Query let size = self.io.size()?; and verify pointer.offset.checked_add(pointer.length).is_some_and(|end| end <= size) before allocating vec![0; length].

6. Enforce Strict Zero-Pointer & Reserved-Byte Invariants (superblock.rs)

• Bug: validate() in superblock.rs neither checks that reserved bytes (12..16 and 64..4088) are zero nor rejects half-zero MetadataPointer values (e.g., offset != 0, length == 0, checksum == 0).
• Fix: In validate(), verify reserved ranges are all zeros and ensure journal_tail is either strictly MetadataPointer::default() (all three fields zero) or has offset >= SUPERBLOCK_REGION_SIZE && length > 0.

7. Upgrade MemoryIo Fault Injection to Simulate Torn Writes (publication.rs tests)

• Bug: MemoryIo::write_all_at fails before mutating volatile, and flush() copies volatile to durable atomically—so every_publication_boundary_recovers_old_or_new_root never tests partial/torn 4096-byte superblock writes or un-flushed out-of-order writes.
• Fix: Add a torn_write_at / partial-prefix mode in MemoryIo::write_all_at that copies &bytes[..bytes.len() / 2] directly into self.durable before returning Err("injected torn write"), and assert that recover() still cleanly recovers the previous generation.

8. Spec/Design Items to Keep in Mind for SPDK/Raw-Block Backend (docs/metadata-format.md)

• Single-write 4 KiB superblock on raw NVMe/SPDK: On raw 4 KiB LBA block devices, writing the 4-byte commit marker at offset 4092 forces a Read-Modify-Write of the entire 4096-byte sector, re-exposing the superblock body to a torn write. Keep the two-phase body-then-marker write for variable-length multi-page manifests/journals, and treat the 4096-byte superblock slot as a single atomic LBA write on raw block backends.
• Advisory file lock (File::try_lock): Add an exclusive process lock in FileMetadataIo::open (and shared lock in open_existing) so punah-server and punah-admin cannot race on metadata.punah.
