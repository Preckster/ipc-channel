// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! Tests that a first process does not wait for a child at the other end of a channel.
//! Topic `channel-ends`. Each has a second child that is served meanwhile.

use std::process::Child;
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use windows::Win32::Foundation::{ERROR_NOT_ENOUGH_QUOTA, ERROR_WRITE_FAULT};
use windows::Win32::System::Pipes::{SetNamedPipeHandleState, PIPE_NOWAIT};

use super::outbox::{post, Letter, Load, Outbox, MOST_BYTES_FOR_A_CHILD, MOST_WRITERS_FOR_A_CHILD};
use super::partial_tests::{begin, write};
use super::*;
use crate::test::{get_channel_name_arg, spawn_server};

const SOON: Duration = Duration::from_secs(20);

/// Far more than the buffer of a pipe holds.
const MESSAGES: usize = 100;
const SMALL: usize = 8 * 1024;
const LARGE: usize = 1024 * 1024;

fn say(to: &OsIpcSender, data: &[u8]) {
    to.send(data, vec![], vec![]).unwrap();
}

/// The data of the next message. A test that would wait for ever fails instead.
fn hear(from: &OsIpcReceiver) -> Vec<u8> {
    from.try_recv_timeout(SOON).expect("no message").data
}

/// A started process that ends with the test.
struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// A child, the channel on which it speaks, and the ends that it sent with its first words.
fn start(test: &str, part: &str) -> (Running, OsIpcReceiver, Vec<OsOpaqueIpcChannel>) {
    let (server, name) = OsIpcOneShotServer::new().unwrap();
    let child = Running(spawn_server(test, &[(part, &*name)]));
    let (from_child, message) = server.accept().unwrap();
    (child, from_child, message.os_ipc_channels)
}

/// The part of a child that reads nothing until it is told to.
fn reads_when_told(name: String) -> ! {
    let to_parent = OsIpcSender::connect(name).unwrap();
    let (data, hears) = channel().unwrap();
    let (go, told) = channel().unwrap();
    let data_again = data.clone();
    to_parent
        .send(
            b"ready",
            vec![
                OsIpcChannel::Sender(data),
                OsIpcChannel::Sender(go),
                // The same channel once more.
                OsIpcChannel::Sender(data_again),
            ],
            vec![],
        )
        .unwrap();
    let count: usize = told.recv().unwrap().data.len();
    for i in 0..count {
        assert_eq!(hears.recv().unwrap().data, vec![i as u8; SMALL]);
    }
    if count != 0 {
        assert_eq!(hears.recv().unwrap().data, vec![7; LARGE]);
    }
    say(&to_parent, b"all of it");
    thread::sleep(Duration::from_secs(1));
    unsafe { libc::exit(0) }
}

#[test]
fn cross_process_a_child_that_does_not_read_holds_no_send_up() {
    const TEST: &str = "cross_process_a_child_that_does_not_read_holds_no_send_up";
    if let Some(name) = get_channel_name_arg("quiet") {
        reads_when_told(name);
    }
    let (_quiet, from_quiet, mut quiet_ends) = start(TEST, "quiet");
    let (_other, from_other, mut other_ends) = start(TEST, "quiet");
    let data = quiet_ends[0].to_sender();
    let go = quiet_ends[1].to_sender();
    let data_again = quiet_ends[2].to_sender();

    // One queue for each channel, however its ends arrived.
    let queue = |sender: &OsIpcSender| {
        let end = sender.handle.end.as_ref().unwrap();
        end.write_later(&sender.handle).unwrap().0
    };
    assert!(Arc::ptr_eq(&queue(&data), &queue(&data_again)));
    assert!(!Arc::ptr_eq(&queue(&data), &queue(&go)));

    let (done, sent) = mpsc::channel();
    thread::spawn(move || {
        for i in 0..MESSAGES {
            let through = if i % 2 == 0 { &data } else { &data_again };
            say(through, &vec![i as u8; SMALL]);
        }
        say(&data, &vec![7; LARGE]);
        // The same thread goes on to serve another child.
        say(&other_ends[1].to_sender(), b"");
        done.send(data)
    });
    let data = sent.recv_timeout(SOON).expect("a send waits for the child");
    eprintln!("step: all sent");
    assert_eq!(hear(&from_other), b"all of it");
    eprintln!("step: the other child is served");

    // A thread that may wait does, behind what is queued.
    let (done, last) = mpsc::channel();
    thread::spawn(move || {
        broker::let_sends_of_this_thread_wait();
        say(&data, b"last");
        done.send(())
    });
    assert!(last.recv_timeout(Duration::from_millis(500)).is_err());

    // And the first one gets everything, in order.
    say(&go, &[0; MESSAGES]);
    eprintln!("step: told to read");
    assert_eq!(hear(&from_quiet), b"all of it");
    last.recv_timeout(SOON).expect("the waiting send ends");
}

#[test]
fn a_child_has_no_more_waiting_than_the_bounds() {
    let (sender, _receiver) = channel().unwrap();
    let too_many_bytes = Load {
        writers: 0,
        bytes: MOST_BYTES_FOR_A_CHILD,
    };
    let too_many_channels = Load {
        writers: MOST_WRITERS_FOR_A_CHILD,
        bytes: 0,
    };
    for load in [too_many_bytes, too_many_channels] {
        let letter = Letter {
            through: sender.clone(),
            message: vec![0; 8],
            large: None,
            tickets: vec![],
            reply: None,
        };
        let error = post(Arc::default(), Arc::new(Mutex::new(load)), letter).unwrap_err();
        assert_eq!(error.code(), ERROR_NOT_ENOUGH_QUOTA.to_hresult());
    }
}

/// A child shares the sending end that it hands over, and can set it to not wait.
#[test]
fn a_message_written_only_in_part_is_an_error_and_the_queue_goes_on() {
    let (sender, _receiver) = channel().unwrap();
    let mode = PIPE_NOWAIT;
    unsafe { SetNamedPipeHandleState(sender.handle.as_raw(), Some(&mode), None, None) }.unwrap();
    let message = vec![0; 32 * 1024];

    // Nothing reads, so the pipe is soon full.
    let error = (0..4)
        .find_map(|_| sender.send(&message, vec![], vec![]).err())
        .expect("a send to a full pipe");
    let WinIpcError::WinError(error) = error else {
        panic!("not an error of the write: {error}");
    };
    assert_eq!(error.code(), ERROR_WRITE_FAULT.to_hresult());

    // The same from the thread that writes a queue, which goes on.
    let outbox = Arc::<Outbox>::default();
    let load = Arc::<Mutex<Load>>::default();
    for _ in 0..2 {
        let (reply, result) = mpsc::channel();
        let letter = Letter {
            through: sender.clone(),
            message: message.clone(),
            large: None,
            tickets: vec![],
            reply: Some(reply),
        };
        post(Arc::clone(&outbox), Arc::clone(&load), letter).unwrap();
        let error = result
            .recv_timeout(SOON)
            .expect("the writer answers")
            .unwrap_err();
        assert_eq!(error.code(), ERROR_WRITE_FAULT.to_hresult());
    }
    let started = Instant::now();
    while !outbox.is_idle() {
        assert!(started.elapsed() < SOON, "the queue stays taken");
        thread::sleep(Duration::from_millis(10));
    }
    let load = load.lock().unwrap();
    assert_eq!((load.writers, load.bytes), (0, 0));
}

/// The part of a child that stops in the middle of a small and of a large message.
fn stops_halfway(name: String) -> ! {
    let to_parent = OsIpcSender::connect(name).unwrap();
    let (small, small_receiver) = channel().unwrap();
    let (large, large_receiver) = channel().unwrap();
    let (set_member, set_receiver) = channel().unwrap();
    let (go, told) = channel().unwrap();

    let mut message = 6u32.to_ne_bytes().to_vec();
    message.extend_from_slice(&0u32.to_ne_bytes());
    message.extend_from_slice(b"abcdef");
    write_buf(&small.handle, &message[..11], AtomicMode::Atomic).unwrap();
    let rest = begin(&large, 6);
    assert!(write(&rest, b"abc"));
    let set_rest = begin(&set_member, 6);
    assert!(write(&set_rest, b"abc"));

    to_parent
        .send(
            b"ready",
            vec![
                OsIpcChannel::Receiver(small_receiver),
                OsIpcChannel::Receiver(large_receiver),
                OsIpcChannel::Receiver(set_receiver),
                OsIpcChannel::Sender(go),
            ],
            vec![],
        )
        .unwrap();
    told.recv().unwrap();
    write_buf(&small.handle, &message[11..], AtomicMode::Atomic).unwrap();
    assert!(write(&rest, b"def"));
    assert!(write(&set_rest, b"def"));
    thread::sleep(SOON);
    unsafe { libc::exit(0) }
}

#[test]
fn cross_process_a_child_that_stops_in_a_message_holds_no_receive_up() {
    const TEST: &str = "cross_process_a_child_that_stops_in_a_message_holds_no_receive_up";
    if let Some(name) = get_channel_name_arg("halfway") {
        stops_halfway(name);
    }
    if let Some(name) = get_channel_name_arg("quiet") {
        reads_when_told(name);
    }
    let (_child, _from_child, mut ends) = start(TEST, "halfway");
    let (_other, from_other, mut other_ends) = start(TEST, "quiet");
    let receivers: Vec<OsIpcReceiver> = ends[..3].iter_mut().map(|end| end.to_receiver()).collect();
    let go = ends[3].to_sender();

    let (done, tried) = mpsc::channel();
    thread::spawn(move || {
        for receiver in &receivers {
            // Twice: what has arrived is kept.
            assert!(matches!(receiver.try_recv(), Err(WinIpcError::NoData)));
            let started = Instant::now();
            let timeout = Duration::from_millis(200);
            assert!(matches!(
                receiver.try_recv_timeout(timeout),
                Err(WinIpcError::NoData)
            ));
            // Windows counts a wait in ticks of its clock and may end it one tick early.
            assert!(started.elapsed() >= timeout - Duration::from_millis(20));
        }
        done.send(receivers)
    });
    let mut receivers = tried.recv_timeout(SOON).expect("a receive waits");

    // A set takes over a message that was begun.
    let mut set = OsIpcReceiverSet::new().unwrap();
    let member = set.add(receivers.pop().unwrap()).unwrap();
    say(&other_ends[1].to_sender(), b"");
    assert_eq!(hear(&from_other), b"all of it");

    say(&go, b"");
    for receiver in receivers {
        assert_eq!(receiver.recv().unwrap().data, b"abcdef");
    }
    let (id, message) = set.select().unwrap().pop().unwrap().unwrap();
    assert_eq!((id, &message.data[..]), (member, &b"abcdef"[..]));
}

#[test]
fn a_receiver_with_a_large_message_under_way_is_not_sent_on() {
    let (sender, receiver) = channel().unwrap();
    let rest = begin(&sender, 6);
    assert!(write(&rest, b"abc"));
    assert!(matches!(receiver.try_recv(), Err(WinIpcError::NoData)));
    let (carrier, _carried) = channel().unwrap();
    assert!(carrier
        .send(b"", vec![OsIpcChannel::Receiver(receiver)], vec![])
        .is_err());
}
