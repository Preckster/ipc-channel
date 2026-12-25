// Added in the fork Preckster/ipc-channel: see PRECK.md, topic `send-lists`.

//! The lists of a thread are empty after a message that was not sent or read to
//! its end.

use super::*;
use serde_core::ser::SerializeTuple;
use std::panic::{catch_unwind, AssertUnwindSafe};

/// Writes a channel and a region of shared memory, then ends.
struct EndsEarly {
    sender: IpcSender<u8>,
    region: IpcSharedMemory,
    panics: bool,
}

impl Serialize for EndsEarly {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut tuple = serializer.serialize_tuple(3)?;
        tuple.serialize_element(&self.sender)?;
        tuple.serialize_element(&self.region)?;
        assert!(!self.panics, "ends early");
        Err(serde_core::ser::Error::custom("ends early"))
    }
}

/// `channel` asks for this; no test reads one.
impl<'de> Deserialize<'de> for EndsEarly {
    fn deserialize<D: Deserializer<'de>>(_: D) -> Result<Self, D::Error> {
        Err(D::Error::custom("never read"))
    }
}

/// Cannot be read: it panics before the channel after it is taken.
struct PanicsOnRead;

impl Serialize for PanicsOnRead {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        0u8.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for PanicsOnRead {
    fn deserialize<D: Deserializer<'de>>(_: D) -> Result<Self, D::Error> {
        panic!("ends early")
    }
}

fn send_ends_early(panics: bool) {
    let (inner, _inner_receiver) = channel().unwrap();
    let (sender, _receiver) = channel().unwrap();
    let message = EndsEarly {
        sender: inner,
        region: IpcSharedMemory::from_bytes(b"region"),
        panics,
    };
    let result = catch_unwind(AssertUnwindSafe(|| sender.send(message).is_err()));
    assert_eq!(result.ok(), (!panics).then_some(true));
    assert_eq!(OS_IPC_CHANNELS_FOR_SERIALIZATION.with_borrow(Vec::len), 0);
    assert_eq!(
        OS_IPC_SHARED_MEMORY_REGIONS_FOR_SERIALIZATION.with_borrow(Vec::len),
        0
    );
}

#[test]
fn a_send_that_fails_leaves_the_lists_empty() {
    send_ends_early(false);
}

#[test]
fn a_send_that_panics_leaves_the_lists_empty() {
    send_ends_early(true);
}

#[test]
fn a_read_that_panics_leaves_the_lists_empty() {
    let (inner, _inner_receiver) = channel::<u8>().unwrap();
    let (sender, receiver) = channel().unwrap();
    sender
        .send((PanicsOnRead, inner, IpcSharedMemory::from_bytes(b"region")))
        .unwrap();
    assert!(catch_unwind(AssertUnwindSafe(|| receiver.recv().is_ok())).is_err());
    assert_eq!(OS_IPC_CHANNELS_FOR_DESERIALIZATION.with_borrow(Vec::len), 0);
    assert_eq!(
        OS_IPC_SHARED_MEMORY_REGIONS_FOR_DESERIALIZATION.with_borrow(Vec::len),
        0
    );
}
