use std::collections::HashMap;

use punah_types::{CausalEventRecord, RecordLocation};

/// Location-only entry in the `decision_id` causal cascade index.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CausalDecisionEntry {
    /// Unique identifier for the causal event.
    pub event_id: u64,
    /// Parent event identifier (`0` for root events).
    pub caused_by: u64,
    /// XXH3-64 hash of the canonical symbol or AST location.
    pub location_hash: u64,
    /// Event retention/commit flags (`CONTRACT_COMMIT` vs. `DRAFT`).
    pub flags: u32,
    /// Segment location of the 144-byte `PUNAH001` causal event record.
    pub location: RecordLocation,
}

/// Location-only entry in the `location_hash` symbol history index.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CausalLocationEntry {
    /// Unique identifier for the causal event.
    pub event_id: u64,
    /// Identifier of the overarching decision that produced this event.
    pub decision_id: u64,
    /// Event retention/commit flags (`CONTRACT_COMMIT` vs. `DRAFT`).
    pub flags: u32,
    /// Segment location of the 144-byte `PUNAH001` causal event record.
    pub location: RecordLocation,
}

/// Optimistic Compare-And-Swap mismatch on a `location_hash`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CasConflict {
    /// Target symbol/location hash that experienced contention.
    pub location_hash: u64,
    /// Caller's expected latest `event_id` (`0` when expecting no prior events).
    pub expected_event_id: u64,
    /// Actual latest `event_id` currently indexed for `location_hash`.
    pub actual_event_id: u64,
}

/// Errors returned by [`ShardedCausalIndex`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CausalIndexError {
    /// Shard count must be a non-zero power of two.
    ShardCountNotPowerOfTwo,
    /// Compare-And-Swap failed because another event updated `location_hash`.
    CasConflict(CasConflict),
}

impl From<CasConflict> for CausalIndexError {
    fn from(value: CasConflict) -> Self {
        Self::CasConflict(value)
    }
}

#[derive(Default)]
struct LocationShard {
    by_location: HashMap<u64, Vec<CausalLocationEntry>>,
}

/// Dual location-only RAM indexes for causal events, partitioned by `location_hash`.
///
/// Primary writes and optimistic CAS checks route by `location_hash` (`XXH3` of
/// the canonical symbol/AST path) so conflict checks are `O(1)` shard-local
/// operations. A secondary `decision_id` map supports full causal-cascade
/// reconstruction without storing payload bytes in RAM.
pub struct ShardedCausalIndex {
    shards: Vec<LocationShard>,
    by_decision: HashMap<u64, Vec<CausalDecisionEntry>>,
    event_count: usize,
}

impl Default for ShardedCausalIndex {
    fn default() -> Self {
        Self {
            shards: vec![LocationShard::default()],
            by_decision: HashMap::new(),
            event_count: 0,
        }
    }
}

impl ShardedCausalIndex {
    /// Creates a causal index with `shard_count` power-of-two location shards.
    ///
    /// # Errors
    ///
    /// Returns [`CausalIndexError::ShardCountNotPowerOfTwo`] when `shard_count`
    /// is zero or not a power of two.
    pub fn new(shard_count: usize) -> Result<Self, CausalIndexError> {
        if !shard_count.is_power_of_two() {
            return Err(CausalIndexError::ShardCountNotPowerOfTwo);
        }
        Ok(Self {
            shards: (0..shard_count).map(|_| LocationShard::default()).collect(),
            by_decision: HashMap::new(),
            event_count: 0,
        })
    }

    /// Returns the number of `location_hash` shards.
    #[must_use]
    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    /// Returns the deterministic shard index for `location_hash`.
    #[must_use]
    pub fn shard_for_location(&self, location_hash: u64) -> usize {
        let mask = u64::try_from(self.shards.len() - 1).unwrap_or(u64::MAX);
        usize::try_from(location_hash & mask).unwrap_or(0)
    }

    /// Returns the total number of indexed causal events.
    #[must_use]
    pub const fn event_count(&self) -> usize {
        self.event_count
    }

    /// Returns the number of distinct `decision_id` chains indexed.
    #[must_use]
    pub fn decision_count(&self) -> usize {
        self.by_decision.len()
    }

    /// Returns the number of distinct `location_hash` histories indexed.
    #[must_use]
    pub fn location_count(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| shard.by_location.len())
            .sum()
    }

    /// Returns the latest `event_id` for `location_hash`, or `0` if none exists.
    #[must_use]
    pub fn latest_event_id(&self, location_hash: u64) -> u64 {
        let shard_idx = self.shard_for_location(location_hash);
        self.shards[shard_idx]
            .by_location
            .get(&location_hash)
            .and_then(|history| history.last())
            .map_or(0, |entry| entry.event_id)
    }

    /// Validates that `location_hash`'s current `event_id` matches `expected_event_id`.
    ///
    /// # Errors
    ///
    /// Returns [`CasConflict`] when `actual_event_id != expected_event_id`.
    pub fn validate_cas(
        &self,
        location_hash: u64,
        expected_event_id: u64,
    ) -> Result<u64, CasConflict> {
        let actual_event_id = self.latest_event_id(location_hash);
        if actual_event_id != expected_event_id {
            return Err(CasConflict {
                location_hash,
                expected_event_id,
                actual_event_id,
            });
        }
        Ok(actual_event_id)
    }

    /// Atomically checks `expected_event_id == current_event_id` on the owning
    /// `location_hash` shard and, on match, indexes `event` in both RAM maps.
    ///
    /// # Errors
    ///
    /// Returns [`CasConflict`] if `location_hash` was concurrently updated.
    pub fn try_append_cas(
        &mut self,
        event: &CausalEventRecord,
        location: RecordLocation,
        expected_event_id: u64,
    ) -> Result<(), CasConflict> {
        self.validate_cas(event.location_hash, expected_event_id)?;
        self.insert_recovered(event, location);
        Ok(())
    }

    /// Inserts a recovered causal event into both location-only RAM indexes.
    pub fn insert_recovered(&mut self, event: &CausalEventRecord, location: RecordLocation) {
        let shard_idx = self.shard_for_location(event.location_hash);
        self.shards[shard_idx]
            .by_location
            .entry(event.location_hash)
            .or_default()
            .push(CausalLocationEntry {
                event_id: event.event_id,
                decision_id: event.decision_id,
                flags: event.flags,
                location,
            });
        self.by_decision
            .entry(event.decision_id)
            .or_default()
            .push(CausalDecisionEntry {
                event_id: event.event_id,
                caused_by: event.caused_by,
                location_hash: event.location_hash,
                flags: event.flags,
                location,
            });
        self.event_count += 1;
    }

    /// Returns the causal cascade entries for `decision_id` in append order.
    #[must_use]
    pub fn query_by_decision(&self, decision_id: u64) -> &[CausalDecisionEntry] {
        self.by_decision
            .get(&decision_id)
            .map_or(&[], Vec::as_slice)
    }

    /// Returns the symbol history entries for `location_hash` in append order.
    #[must_use]
    pub fn query_by_location(&self, location_hash: u64) -> &[CausalLocationEntry] {
        let shard_idx = self.shard_for_location(location_hash);
        self.shards[shard_idx]
            .by_location
            .get(&location_hash)
            .map_or(&[], Vec::as_slice)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::recover_segment_with_causal;
    use punah_record::{Record, RecordType};
    use punah_types::{CausalEventFlags, Namespace, SegmentId};

    fn sample_event(
        event_id: u64,
        decision_id: u64,
        caused_by: u64,
        location_hash: u64,
        flags: u32,
    ) -> CausalEventRecord {
        CausalEventRecord {
            event_id,
            decision_id,
            caused_by,
            location_hash,
            old_val_hash: [0x10; 32],
            new_val_hash: [0x20; 32],
            reason_hash: [0x30; 32],
            timestamp_ns: 1_796_000_000_000_000_000 + event_id,
            flags,
            _pad: 0,
        }
    }

    fn sample_location(offset: u64) -> RecordLocation {
        RecordLocation {
            segment_id: SegmentId(1),
            generation: 1,
            offset,
            stored_len: 288,
            logical_len: 144,
        }
    }

    #[test]
    fn rejects_non_power_of_two_shard_count() {
        assert_eq!(
            ShardedCausalIndex::new(0).err(),
            Some(CausalIndexError::ShardCountNotPowerOfTwo)
        );
        assert_eq!(
            ShardedCausalIndex::new(3).err(),
            Some(CausalIndexError::ShardCountNotPowerOfTwo)
        );
        assert_eq!(
            ShardedCausalIndex::new(8)
                .expect("valid shards")
                .shard_count(),
            8
        );
    }

    #[test]
    fn cas_validates_expected_event_id_and_updates_dual_indexes() {
        let mut index = ShardedCausalIndex::new(4).expect("4 shards");
        let loc_a = 0xAA00_0000_0000_0001;
        let loc_b = 0xBB00_0000_0000_0002;

        let e1 = sample_event(10, 500, 0, loc_a, CausalEventFlags::DRAFT);
        index
            .try_append_cas(&e1, sample_location(0), 0)
            .expect("initial CAS from 0 succeeds");

        // Stale CAS expecting 0 when current is 10 fails.
        let e2_stale = sample_event(11, 501, 0, loc_a, CausalEventFlags::CONTRACT_COMMIT);
        assert_eq!(
            index.try_append_cas(&e2_stale, sample_location(288), 0),
            Err(CasConflict {
                location_hash: loc_a,
                expected_event_id: 0,
                actual_event_id: 10,
            })
        );

        // Matching CAS expecting 10 succeeds.
        let e2 = sample_event(12, 500, 10, loc_a, CausalEventFlags::CONTRACT_COMMIT);
        index
            .try_append_cas(&e2, sample_location(288), 10)
            .expect("CAS from 10 succeeds");

        // Independent location_hash still has current_event_id == 0.
        let e3 = sample_event(13, 500, 12, loc_b, CausalEventFlags::CONTRACT_COMMIT);
        index
            .try_append_cas(&e3, sample_location(576), 0)
            .expect("CAS on loc_b from 0 succeeds");

        assert_eq!(index.latest_event_id(loc_a), 12);
        assert_eq!(index.latest_event_id(loc_b), 13);
        assert_eq!(index.event_count(), 3);
        assert_eq!(index.decision_count(), 1);
        assert_eq!(index.location_count(), 2);

        let cascade = index.query_by_decision(500);
        assert_eq!(cascade.len(), 3);
        assert_eq!(cascade[0].event_id, 10);
        assert_eq!(cascade[1].caused_by, 10);
        assert_eq!(cascade[2].caused_by, 12);

        let history_a = index.query_by_location(loc_a);
        assert_eq!(history_a.len(), 2);
        assert_eq!(history_a[0].event_id, 10);
        assert_eq!(history_a[1].event_id, 12);
        assert_eq!(index.query_by_location(999), &[]);
        assert_eq!(index.query_by_decision(999), &[]);
    }

    #[test]
    fn recovery_rebuilds_both_artifact_and_causal_indexes() {
        let namespace = Namespace::new(b"swarm").expect("valid namespace");
        let artifact = punah_record::encode(&Record {
            record_type: RecordType::Artifact,
            flags: 0,
            namespace: namespace.clone(),
            key: b"k1".to_vec(),
            sequence: 1,
            created_at_unix_ns: 100,
            expires_at_unix_ns: None,
            operation_hash: [2; 32],
            content_hash: [1; 32],
            dependencies: Vec::new(),
            payload: b"hello".to_vec(),
        })
        .expect("encode artifact");

        let c1 = sample_event(101, 77, 0, 0xCAFE, CausalEventFlags::DRAFT);
        let c1_bytes = punah_record::encode_causal_event(&namespace, &c1).expect("encode c1");
        let c2 = sample_event(102, 77, 101, 0xCAFE, CausalEventFlags::CONTRACT_COMMIT);
        let c2_bytes = punah_record::encode_causal_event(&namespace, &c2).expect("encode c2");

        let c1_offset = artifact.len() as u64;
        let c2_offset = (artifact.len() + c1_bytes.len()) as u64;
        let mut segment = [artifact, c1_bytes.clone(), c2_bytes.clone()].concat();
        segment.resize(segment.len() + 512, 0);

        let (ref_index, causal_index, report) =
            recover_segment_with_causal(&segment, SegmentId(9), 2, 4).expect("recover");

        assert_eq!(ref_index.len(), 1);
        assert_eq!(report.records_scanned, 3);
        assert_eq!(report.artifacts_applied, 1);
        assert_eq!(report.causal_events_applied, 2);
        assert_eq!(causal_index.event_count(), 2);
        assert_eq!(causal_index.latest_event_id(0xCAFE), 102);

        let cascade = causal_index.query_by_decision(77);
        assert_eq!(cascade.len(), 2);
        assert_eq!(cascade[0].location.segment_id, SegmentId(9));
        assert_eq!(cascade[0].location.generation, 2);
        assert_eq!(cascade[0].location.offset, c1_offset);
        assert_eq!(cascade[0].location.stored_len as usize, c1_bytes.len());
        assert_eq!(cascade[0].location.logical_len, 144);
        assert_eq!(cascade[1].location.offset, c2_offset);
    }
}
