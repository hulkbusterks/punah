use std::time::{Duration, SystemTime};

use punah_record::{DecodeError, RECORD_HEADER_LEN, RecordRef, RecordType};
use punah_types::{ArtifactEntry, Namespace, RecordLocation, SegmentId};

use crate::{ReferenceIndex, ShardedCausalIndex};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RecoveryError {
    Corrupt { offset: u64, source: DecodeError },
    OffsetOverflow,
    InvalidShardCount,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RecoveryReport {
    pub records_scanned: u64,
    pub artifacts_applied: u64,
    pub tombstones_applied: u64,
    pub causal_events_applied: u64,
    pub committed_boundary: u64,
}

/// Rebuilds an index from an active segment's contiguous committed prefix.
///
/// The first all-zero record header, an incomplete record, or an uncommitted
/// record begins the unused tail of a preallocated segment. Bytes after that
/// boundary are not inspected because active appends never leave gaps.
/// Corruption before the boundary is reported.
///
/// # Errors
///
/// Returns [`RecoveryError::Corrupt`] for invalid committed data and
/// [`RecoveryError::OffsetOverflow`] when a location cannot be represented.
pub fn recover_segment(
    bytes: &[u8],
    segment_id: SegmentId,
    generation: u32,
) -> Result<(ReferenceIndex, RecoveryReport), RecoveryError> {
    let (index, _causal, report) = recover_segment_with_causal(bytes, segment_id, generation, 1)?;
    Ok((index, report))
}

/// Rebuilds both the artifact [`ReferenceIndex`] and the dual-indexed
/// [`ShardedCausalIndex`] from a segment's contiguous committed prefix.
///
/// # Errors
///
/// Returns [`RecoveryError::InvalidShardCount`] when `causal_shard_count` is
/// zero or not a power of two, [`RecoveryError::Corrupt`] for invalid committed
/// data, and [`RecoveryError::OffsetOverflow`] when a location overflows.
pub fn recover_segment_with_causal(
    bytes: &[u8],
    segment_id: SegmentId,
    generation: u32,
    causal_shard_count: usize,
) -> Result<(ReferenceIndex, ShardedCausalIndex, RecoveryReport), RecoveryError> {
    let mut index = ReferenceIndex::default();
    let mut causal_index = ShardedCausalIndex::new(causal_shard_count)
        .map_err(|_| RecoveryError::InvalidShardCount)?;
    let mut report = RecoveryReport::default();
    let mut cursor = 0_usize;

    while cursor < bytes.len() {
        let tail = &bytes[cursor..];
        if tail.len() >= RECORD_HEADER_LEN
            && tail[..RECORD_HEADER_LEN].iter().all(|byte| *byte == 0)
        {
            break;
        }
        let decoded = match punah_record::decode_ref(tail) {
            Ok(decoded) => decoded,
            Err(DecodeError::Incomplete | DecodeError::InvalidCommitMarker) => break,
            Err(source) => {
                return Err(RecoveryError::Corrupt {
                    offset: u64::try_from(cursor).map_err(|_| RecoveryError::OffsetOverflow)?,
                    source,
                });
            }
        };
        let offset = u64::try_from(cursor).map_err(|_| RecoveryError::OffsetOverflow)?;
        let stored_len =
            u32::try_from(decoded.encoded_len).map_err(|_| RecoveryError::OffsetOverflow)?;
        apply_recovered_record(
            &mut index,
            &mut causal_index,
            &mut report,
            decoded.record,
            RecordLocation {
                segment_id,
                generation,
                offset,
                stored_len,
                logical_len: stored_len,
            },
        )?;
        cursor = cursor
            .checked_add(decoded.encoded_len)
            .ok_or(RecoveryError::OffsetOverflow)?;
        report.records_scanned += 1;
        report.committed_boundary =
            u64::try_from(cursor).map_err(|_| RecoveryError::OffsetOverflow)?;
    }

    Ok((index, causal_index, report))
}

fn apply_recovered_record(
    index: &mut ReferenceIndex,
    causal_index: &mut ShardedCausalIndex,
    report: &mut RecoveryReport,
    record: RecordRef<'_>,
    mut location: RecordLocation,
) -> Result<(), RecoveryError> {
    let namespace =
        Namespace::new(record.namespace.to_vec()).map_err(|_| RecoveryError::Corrupt {
            offset: location.offset,
            source: DecodeError::InvalidNamespace,
        })?;
    location.logical_len =
        u32::try_from(record.payload.len()).map_err(|_| RecoveryError::OffsetOverflow)?;
    match record.record_type {
        RecordType::Artifact => {
            let created_at =
                SystemTime::UNIX_EPOCH + Duration::from_nanos(record.created_at_unix_ns);
            let expires_at = record
                .expires_at_unix_ns
                .map(|timestamp| SystemTime::UNIX_EPOCH + Duration::from_nanos(timestamp));
            if index.insert_latest(ArtifactEntry {
                namespace,
                content_hash: record.content_hash,
                operation_hash: record.operation_hash,
                sequence: record.sequence,
                location,
                created_at,
                expires_at,
                state: punah_types::EntryState::Live,
            }) {
                report.artifacts_applied += 1;
            }
        }
        RecordType::Tombstone => {
            if index.apply_tombstone(&namespace, &record.content_hash, record.sequence, location) {
                report.tombstones_applied += 1;
            }
        }
        RecordType::CausalEvent => {
            let event =
                punah_record::decode_causal_event_payload(record.payload).map_err(|source| {
                    RecoveryError::Corrupt {
                        offset: location.offset,
                        source,
                    }
                })?;
            causal_index.insert_recovered(&event, location);
            report.causal_events_applied += 1;
        }
    }
    Ok(())
}
