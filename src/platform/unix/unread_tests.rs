//! What a sender is told of the writes that its receiver has not taken.

use super::{channel, OsIpcChannel, OsIpcReceiver, OsIpcSharedMemory};
use std::thread;
use std::time::{Duration, Instant};

/// Look at the next packet and leave it in the socket, without its descriptors.
fn peek(receiver: &OsIpcReceiver) {
    let mut byte = 0u8;
    let flags = libc::MSG_PEEK | libc::MSG_DONTWAIT;
    let read = unsafe { libc::recv(receiver.fd.get(), (&mut byte as *mut u8).cast(), 1, flags) };
    assert_eq!(read, 1);
}

#[test]
fn what_is_unread_goes_down_only_as_the_receiver_takes_it() {
    let (sender, receiver) = channel().unwrap();
    assert_eq!(sender.unread_bytes().unwrap(), 0);

    sender.send(b"one", vec![], vec![]).unwrap();
    let one = sender.unread_bytes().unwrap();
    assert!(one > 0);
    let region = OsIpcSharedMemory::from_bytes(b"region");
    let (end, _other) = channel().unwrap();
    sender
        .send(b"two", vec![OsIpcChannel::Sender(end)], vec![region])
        .unwrap();
    let both = sender.unread_bytes().unwrap();
    assert!(both > one);
    // Every sending end of the channel is told the same.
    assert_eq!(sender.clone().unread_bytes().unwrap(), both);

    peek(&receiver);
    assert_eq!(sender.unread_bytes().unwrap(), both);

    receiver.recv().unwrap();
    let second = sender.unread_bytes().unwrap();
    assert!(second > 0 && second < both);
    receiver.recv().unwrap();
    assert_eq!(sender.unread_bytes().unwrap(), 0);
}

#[test]
fn a_message_in_fragments_is_unread_until_it_is_taken() {
    let (sender, receiver) = channel().unwrap();
    let data = vec![7u8; 4 * super::OsIpcSender::get_max_fragment_size()];
    let writer = {
        let sender = sender.clone();
        let data = data.clone();
        thread::spawn(move || sender.send(&data, vec![], vec![]).unwrap())
    };
    // The first fragment is in the channel before the rest is written.
    let started = Instant::now();
    while sender.unread_bytes().unwrap() == 0 {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "nothing is unread"
        );
        thread::yield_now();
    }
    assert_eq!(receiver.recv().unwrap().data.len(), data.len());
    writer.join().unwrap();
    assert_eq!(sender.unread_bytes().unwrap(), 0);
}

#[test]
fn nothing_is_unread_when_nobody_is_left_to_read_it() {
    let (sender, receiver) = channel().unwrap();
    sender.send(b"never read", vec![], vec![]).unwrap();
    assert!(sender.unread_bytes().unwrap() > 0);
    drop(receiver);
    assert_eq!(sender.unread_bytes().unwrap(), 0);
}
