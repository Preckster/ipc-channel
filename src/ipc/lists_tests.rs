// Added in the fork Preckster/ipc-channel: see PRECK.md, topic `send-lists`.

//! The lists of a thread are empty after a message that was not sent or read to
//! its end, and a message takes nothing that was in them before it.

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

/// Sends a message with no channel and no region, and takes what arrives as it is.
fn send_plain() -> IpcMessage {
    let (sender, receiver) = channel::<u8>().unwrap();
    sender.send(7).unwrap();
    receiver.os_receiver.recv().unwrap()
}

#[test]
fn a_send_takes_no_region_that_was_serialized_before_it() {
    postcard::to_stdvec(&IpcSharedMemory::from_bytes(b"region")).unwrap();

    assert_eq!(send_plain().os_ipc_shared_memory_regions.len(), 0);
}

#[test]
fn a_send_takes_no_sender_that_was_serialized_before_it() {
    let (stray, _stray_receiver) = channel::<u8>().unwrap();
    postcard::to_stdvec(&stray).unwrap();

    assert_eq!(send_plain().os_ipc_channels.len(), 0);
}

#[test]
fn a_receiver_serialized_outside_a_send_is_closed_by_the_next_send() {
    let (sender, receiver) = channel::<u8>().unwrap();
    postcard::to_stdvec(&receiver).unwrap();

    assert_eq!(send_plain().os_ipc_channels.len(), 0);
    assert!(sender.send(1).is_err());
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

/// Sends when it is dropped, and says if that send panicked.
struct SendsWhenDropped {
    sender: IpcSender<()>,
    panicked: std::sync::mpsc::Sender<bool>,
}

impl Drop for SendsWhenDropped {
    fn drop(&mut self) {
        let sent = catch_unwind(AssertUnwindSafe(|| self.sender.send(()).is_ok()));
        self.panicked.send(sent.is_err()).unwrap();
    }
}

thread_local! {
    static SENDS_AT_END: RefCell<Option<SendsWhenDropped>> = const { RefCell::new(None) };
}

/// Without `try_with` in `EmptiedAtEnd` the process aborts here.
#[test]
fn a_send_after_the_lists_are_gone_panics_and_does_not_abort() {
    let (sender, _receiver) = channel().unwrap();
    let (panicked, result) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let (first, _first_receiver) = channel().unwrap();
        // Set before the lists are first used, so destroyed after them.
        SENDS_AT_END.set(Some(SendsWhenDropped { sender, panicked }));
        first.send(()).unwrap();
    })
    .join()
    .unwrap();
    assert_eq!(result.recv(), Ok(true));
}

#[test]
fn what_was_serialized_outside_a_send_is_counted_once() {
    take_serialized_descriptors();
    let (sender, _receiver) = channel::<u8>().unwrap();
    let (_other_sender, receiver) = channel::<u8>().unwrap();
    let region = IpcSharedMemory::from_bytes(b"region");
    postcard::to_stdvec(&(sender, receiver, region)).unwrap();
    assert_eq!(take_serialized_descriptors(), 3);
    assert_eq!(take_serialized_descriptors(), 0);
}
