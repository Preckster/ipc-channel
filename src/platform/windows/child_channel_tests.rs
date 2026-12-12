// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! Tests of the channels that a child asks the first process for
//! (`broker::channel_from_the_first_process`): a child makes no pipe of its own, the first
//! process keeps neither end of what it made, and a channel whose other end was in a child that
//! has been killed says so.

use std::process::Child;
use std::thread;
use std::time::{Duration, Instant};

use windows::Win32::Foundation::{
    ERROR_BAD_LENGTH, ERROR_BROKEN_PIPE, ERROR_NO_DATA, ERROR_PIPE_NOT_CONNECTED, HANDLE,
};

use super::super::broker::testing::{FOR_A_LARGE_MESSAGE, MOST_AT_ONCE, PLAIN};
use super::super::broker::{self, channel_counts};
use super::super::{
    channel, OsIpcChannel, OsIpcOneShotServer, OsIpcReceiver, OsIpcSender, WinHandle, WinIpcError,
};
use super::{accept, big_data, close, link_to_this_process, receive, PATIENCE};
use crate::test::{get_channel_name_arg, spawn_server};

/// How long the other end of a channel may take to see that a child which was killed is gone.
/// Windows closes a process's handles a moment after the call that ends it returns; the rest
/// is for a busy runner.
const NOTICED_WITHIN: Duration = Duration::from_secs(5);

/// How many channels are made to say what one costs.
const TIMED: u64 = 200;

/// A started process that ends with the test, however the test ends.
struct EndsWithTheTest(Child);

impl Drop for EndsWithTheTest {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn handle_of(number: u64) -> WinHandle {
    WinHandle::new(HANDLE(number as usize as _))
}

/// The codes with which Windows says that the other end of a pipe has been closed.
fn says_that_the_other_end_is_gone(error: &WinIpcError) -> bool {
    match error {
        WinIpcError::WinError(error) => {
            [ERROR_BROKEN_PIPE, ERROR_NO_DATA, ERROR_PIPE_NOT_CONNECTED]
                .iter()
                .any(|gone| error.code() == gone.to_hresult())
        },
        _ => false,
    }
}

/// The request as a child makes it, answered for a "child" that is this process itself: the
/// channel works, and the handles that came are the only ones to its ends. The first process
/// moved both ends, so it holds neither, and the channel closes with the receiving end.
#[test]
fn a_channel_that_was_asked_for_has_no_end_left_in_the_first_process() {
    let mut child = link_to_this_process();
    let before = channel_counts();

    let numbers = child.channels(&[PLAIN]).unwrap();
    assert_eq!(numbers.len(), 2);
    assert_ne!(numbers[0], numbers[1]);
    let sender = OsIpcSender::from_handle(handle_of(numbers[0]));
    let receiver = OsIpcReceiver::from_handle(handle_of(numbers[1]));
    sender.send(b"asked for", vec![], vec![]).unwrap();
    assert_eq!(receiver.recv().unwrap().data, b"asked for");

    // If the first process had kept a handle to the receiving end, this send would be written
    // into a pipe that still has a reader, and would work.
    drop(receiver);
    let error = sender
        .send(b"to nobody", vec![], vec![])
        .expect_err("the only receiving end was dropped");
    assert!(says_that_the_other_end_is_gone(&error), "{error:?}");

    assert!(channel_counts().made_for_children > before.made_for_children);
}

/// The other way round: with the only sending end dropped, the receiving end says that the
/// channel has closed. If the first process had kept a handle to the sending end, it would
/// wait.
#[test]
fn a_channel_that_was_asked_for_closes_with_its_sending_end() {
    let mut child = link_to_this_process();
    let numbers = child.channels(&[PLAIN]).unwrap();
    let sender = OsIpcSender::from_handle(handle_of(numbers[0]));
    let receiver = OsIpcReceiver::from_handle(handle_of(numbers[1]));
    drop(sender);
    let error = receiver
        .try_recv_timeout(NOTICED_WITHIN)
        .expect_err("nothing was sent");
    assert!(
        error.channel_is_closed(),
        "the channel is still open: {error:?}"
    );
}

#[test]
fn a_child_can_ask_for_several_channels_of_both_kinds_at_once() {
    let mut child = link_to_this_process();
    let numbers = child
        .channels(&[PLAIN, FOR_A_LARGE_MESSAGE, PLAIN])
        .unwrap();
    assert_eq!(numbers.len(), 6);
    let mut different = numbers.clone();
    different.sort_unstable();
    different.dedup();
    assert_eq!(different.len(), 6, "six handles, each its own");
    for number in numbers {
        close(number);
    }
}

#[test]
fn too_many_channels_at_once_are_refused_and_the_child_is_still_served() {
    let mut child = link_to_this_process();
    let error = child.channels(&[PLAIN; MOST_AT_ONCE + 1]).unwrap_err();
    assert_eq!(error.code(), ERROR_BAD_LENGTH.to_hresult());

    let numbers = child.channels(&[PLAIN; MOST_AT_ONCE]).unwrap();
    assert_eq!(numbers.len(), MOST_AT_ONCE * 2);
    for number in numbers {
        close(number);
    }
}

#[test]
fn a_kind_of_channel_that_does_not_exist_ends_the_service() {
    let mut child = link_to_this_process();
    // The operation, one channel, and a kind that there is not.
    assert!(child.send_raw(&[3, 1, 0, 0, 0, 7]).is_err());
    assert!(child.channels(&[PLAIN]).is_err());

    let mut child = link_to_this_process();
    // A request that says two channels and names the kind of one.
    assert!(child.send_raw(&[3, 2, 0, 0, 0, 0]).is_err());
}

/// A real child. It asks the first process for every channel that it makes, the one for the
/// data of a large message among them, and makes none itself; and the channels work.
#[test]
fn cross_process_a_child_asks_for_every_channel() {
    const TEST: &str = "cross_process_a_child_asks_for_every_channel";
    if let Some(name) = get_channel_name_arg("asks") {
        // The spawned process. `spawn_server` gave it a control pipe.
        assert!(broker::is_child());
        let to_parent = OsIpcSender::connect(name).unwrap();
        let at_first = channel_counts();

        let started = Instant::now();
        let mut made = Vec::new();
        for _ in 0..TIMED {
            made.push(channel().unwrap());
        }
        let nanoseconds_each = started.elapsed().as_nanos() / u128::from(TIMED);
        drop(made);

        // A large message makes one more, for its data, without `channel` being called.
        let (reply_sender, reply_receiver) = channel().unwrap();
        to_parent
            .send(
                &big_data(),
                vec![OsIpcChannel::Sender(reply_sender)],
                vec![],
            )
            .unwrap();

        let counts = channel_counts();
        let said = format!(
            "{} {} {} {} {nanoseconds_each}",
            at_first.asked_of_the_first_process,
            counts.made_here,
            counts.asked_of_the_first_process,
            counts.made_for_children,
        );
        to_parent.send(said.as_bytes(), vec![], vec![]).unwrap();
        assert_eq!(reply_receiver.recv().unwrap().data, b"heard");

        unsafe {
            libc::exit(0);
        }
    }

    let (server, name) = OsIpcOneShotServer::new().unwrap();
    let before = channel_counts();
    let mut child = spawn_server(TEST, &[("asks", &*name)]);

    let (from_child, mut message) = accept(server, &mut child);
    assert_eq!(message.data, big_data());
    let reply = message.os_ipc_channels[0].to_sender();

    let said = receive(&from_child, &mut child).data;
    let said: Vec<u128> = String::from_utf8(said)
        .unwrap()
        .split(' ')
        .map(|number| number.parse().unwrap())
        .collect();
    let (asked_at_first, made_itself, asked, made_for_children) =
        (said[0], said[1], said[2], said[3]);
    assert_eq!(asked_at_first, 0, "the child had asked for none yet");
    assert_eq!(
        made_itself, 0,
        "the child made a channel itself: a pipe with a name"
    );
    // The timed ones, the one for the reply, and the one for the data of the large message.
    assert_eq!(asked, u128::from(TIMED) + 2);
    assert_eq!(made_for_children, 0);

    reply.send(b"heard", vec![], vec![]).unwrap();
    assert!(child.wait().expect("the child ends").success());

    // Other tests of this process have children too, so this is "at least".
    let after = channel_counts();
    assert!(after.made_for_children - before.made_for_children >= TIMED + 2);
    assert_eq!(after.asked_of_the_first_process, 0);

    let started = Instant::now();
    let mut made = Vec::new();
    for _ in 0..TIMED {
        made.push(channel().unwrap());
    }
    let here = started.elapsed().as_nanos() / u128::from(TIMED);
    println!(
        "a channel that a child asks the first process for: {} microseconds; one that the \
         first process makes itself: {} microseconds (each the mean of {TIMED})",
        said[4] / 1000,
        here / 1000
    );
}

/// The part of a child that asks for a channel, sends one end of it to the process that
/// started it, keeps the other, and then only waits. It ends by itself after a while, so that
/// no run leaves it behind.
fn keep_one_end(name: String, keep_the_receiving_end: bool) -> ! {
    assert!(broker::is_child());
    let to_parent = OsIpcSender::connect(name).unwrap();
    let (sender, receiver) = channel().unwrap();
    assert_eq!(channel_counts().made_here, 0);
    if keep_the_receiving_end {
        to_parent
            .send(b"ready", vec![OsIpcChannel::Sender(sender)], vec![])
            .unwrap();
        thread::sleep(PATIENCE * 3);
        drop(receiver);
    } else {
        to_parent
            .send(b"ready", vec![OsIpcChannel::Receiver(receiver)], vec![])
            .unwrap();
        thread::sleep(PATIENCE * 3);
        drop(sender);
    }
    unsafe { libc::exit(0) }
}

/// Start the child of `keep_one_end`, and return it with the end that it sent.
fn child_that_keeps_one_end(test: &str, which: &str) -> (EndsWithTheTest, OsIpcChannel) {
    let (server, name) = OsIpcOneShotServer::new().unwrap();
    let mut child = EndsWithTheTest(spawn_server(test, &[(which, &*name)]));
    let (_from_child, mut message) = accept(server, &mut child.0);
    assert_eq!(message.data, b"ready");
    let end = if which == "keeps_the_receiving_end" {
        OsIpcChannel::Sender(message.os_ipc_channels[0].to_sender())
    } else {
        OsIpcChannel::Receiver(message.os_ipc_channels[0].to_receiver())
    };
    (child, end)
}

/// The first process holds the sending end of a channel that a child asked for, and the child
/// holds the receiving end. The child is killed. A small message, which fits into the pipe and
/// needs no reader in order to be written, must then be an error: the child held the only
/// receiving end. A first process that had kept a handle to that end would go on writing into
/// a pipe that nobody reads.
#[test]
fn a_small_message_to_a_child_that_was_killed_is_an_error() {
    const TEST: &str = "a_small_message_to_a_child_that_was_killed_is_an_error";
    if let Some(name) = get_channel_name_arg("keeps_the_receiving_end") {
        keep_one_end(name, true);
    }

    let (mut child, end) = child_that_keeps_one_end(TEST, "keeps_the_receiving_end");
    let OsIpcChannel::Sender(to_child) = end else {
        unreachable!()
    };
    // While the child is there, a message is written, though the child does not read it.
    to_child
        .send(b"small", vec![], vec![])
        .expect("the child holds the receiving end");

    child.0.kill().expect("the child can be killed");
    let killed = Instant::now();
    let error = loop {
        match to_child.send(b"small", vec![], vec![]) {
            Err(error) => break error,
            Ok(()) => {
                assert!(
                    killed.elapsed() < NOTICED_WITHIN,
                    "a small message was still sent {NOTICED_WITHIN:?} after the child that \
                     held the receiving end was killed: another process holds that end too"
                );
                thread::sleep(Duration::from_millis(10));
            },
        }
    };
    println!(
        "a small message to a child that was killed: an error {} ms after the kill, with: {error}",
        killed.elapsed().as_millis()
    );
    assert!(says_that_the_other_end_is_gone(&error), "{error:?}");
}

/// The other way round: the child holds the sending end and is killed, and the first process,
/// which waits at the receiving end, is told that the channel has closed.
#[test]
fn a_channel_whose_sender_was_killed_says_that_it_closed() {
    const TEST: &str = "a_channel_whose_sender_was_killed_says_that_it_closed";
    if let Some(name) = get_channel_name_arg("keeps_the_sending_end") {
        keep_one_end(name, false);
    }

    let (mut child, end) = child_that_keeps_one_end(TEST, "keeps_the_sending_end");
    let OsIpcChannel::Receiver(from_child) = end else {
        unreachable!()
    };
    // While the child is there, the channel is open and empty.
    assert!(matches!(from_child.try_recv(), Err(WinIpcError::NoData)));

    child.0.kill().expect("the child can be killed");
    let error = from_child
        .try_recv_timeout(NOTICED_WITHIN)
        .expect_err("nothing was ever sent");
    assert!(
        error.channel_is_closed(),
        "{NOTICED_WITHIN:?} after the child that held the sending end was killed, the channel \
         is still open: another process holds that end too ({error:?})"
    );
}
