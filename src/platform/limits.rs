//! What a receiver takes of one message. The sender states the lengths, so they are
//! checked before anything is allocated.

/// The most bytes of data that one message may have.
pub(crate) const MAX_MESSAGE_LEN: usize = 1 << 30;

/// The most bytes of shared memory that one message may bring, all regions together. A
/// receiver may copy a region, and a region costs its sender nothing while it is not written.
pub(crate) const MAX_SHARED_LEN: usize = 1 << 31;
