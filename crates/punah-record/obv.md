
Updated Reference for crates/punah-record (codec.rs & aligned.rs)

1. codec.rs (decode_validated_ref ~line 166): Enforce canonical aligned total length (align_up(content_end, ALIGNMENT) == Some(total_len)) and zero padding (encoded[content_end..total_len].iter().all(|&b| b == 0)), matching aligned.rs.
2. codec.rs (decode_validated_ref & encode_uncommitted): Enforce that RecordType::Tombstone records carry payload_len == 0 and content_hash == [0; 32] per docs/record-format.md.
3. aligned.rs (decode_aligned_extent ~lines 155–183): Reject empty extents (body_header.count == 0 / used == HEADER_LEN) and check strictly increasing sequence numbers across interior records (windows(2)), matching encode_aligned_extent.