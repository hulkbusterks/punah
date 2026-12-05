
ine (recovery.rs & sharded.rs)

• Torn-header resilience in recover_segment (recovery.rs ~line 50): Change Err(DecodeError::Incomplete | DecodeError::InvalidCommitMarker) => break, to Err(_) => break, so a torn 128-byte header at the unsealed tail of an active segment truncates cleanly at cursor instead of returning RecoveryError::Corrupt.
• Avoid fabricating phantom sequence numbers on TTL expiry (sharded.rs — expire_at ~line 146): Pass expiry.sequence (instead of expiry.sequence.saturating_add(1)) to shard.index.apply_expiry(...) so logical expiration blocks older replays (<= expiry.sequence) without colliding with the next real write's sequence number (sequence + 1).
• Replace O(N) insert_expiry_sorted with a min-heap (sharded.rs): Swap VecDeque + linear position() scan for BinaryHeap<Reverse<...>> so heavy TTL workloads insert in O(log N) instead of O(N²).