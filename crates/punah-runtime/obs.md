
Summary of crates/punah-runtime (lib.rs & maintenance.rs)

1. lib.rs — Request::LeaseRelease (~line 118): Remove the leases.authorize(..., now) check before leases.release(namespace, &operation, token) so an expired lease can still be cleaned up by its owner token without returning LeaseError::Expired (matching LeaseTable::release's intentional design).
2. lib.rs — Runtime::open_with_compaction (~line 78): Check config.directory for any existing shard-NNNN directory with NNNN >= config.shard_count and fail closed on mismatch so reducing shard_count on restart never silently strands half the dataset on disk.