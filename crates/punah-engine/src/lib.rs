#![forbid(unsafe_code)]

mod causal;
mod index;
mod lease;
mod recovery;
mod segment;
mod sharded;

pub use causal::{
    CasConflict, CausalDecisionEntry, CausalIndexError, CausalLocationEntry, ShardedCausalIndex,
};
pub use index::{
    IndexIdentity, IndexSnapshotEntry, IndexVersion, ReferenceIndex, TombstoneMetadata,
    TombstoneSource,
};
pub use lease::{AcquireResult, Lease, LeaseError, LeaseTable, LeaseToken};
pub use recovery::{RecoveryError, RecoveryReport, recover_segment, recover_segment_with_causal};
pub use segment::{
    AppendCompletion, AppendError, AppendRejected, AppendTicket, CohortRejected, SegmentWriter,
};
pub use sharded::{ExpiryReport, ShardedIndex, ShardedIndexError};
