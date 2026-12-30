// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! The end of a channel is not reported before all that was sent into it has been read, also
//! when the sender sends and closes while the receiver looks. Topic `early-end`.
//!
//! A race: a round of these tests meets it rarely, so there are many.

use super::*;
use std::sync::mpsc;

/// Send `messages` messages of `length` bytes into each of `rounds` channels and close it, while
/// this thread reads without pause.
fn all_arrive(rounds: u32, messages: u32, length: usize) {
    let (to_writer, senders) = mpsc::channel::<OsIpcSender>();
    let writer = thread::spawn(move || {
        let data = vec![7; length];
        for sender in senders {
            for _ in 0..messages {
                sender.send(&data, Vec::new(), Vec::new()).unwrap();
            }
        }
    });
    for round in 0..rounds {
        let (sender, receiver) = channel().unwrap();
        to_writer.send(sender).unwrap();
        let mut read = 0;
        loop {
            match receiver.try_recv() {
                Ok(message) => {
                    assert_eq!(message.data.len(), length, "round {round}: cut");
                    read += 1;
                },
                Err(UnixError::Errno(code)) if code == EWOULDBLOCK => {},
                Err(UnixError::ChannelClosed) => break,
                Err(error) => panic!("round {round}: {error}"),
            }
        }
        assert_eq!(read, messages, "round {round}: ended early");
    }
    drop(to_writer);
    writer.join().unwrap();
}

#[test]
fn no_message_is_lost_at_the_end_of_a_channel() {
    all_arrive(500_000, 4, 16);
}

/// A set reads the rest of a large message without waiting, as soon as it has the first
/// fragment: the sender may then just be sending the last one, before it closes its channel.
#[test]
fn no_fragment_is_lost_at_the_end_of_its_channel() {
    // The rest is of another length in each round, so that the two threads meet at some.
    let least = OsIpcSender::get_max_fragment_size() + 1;
    let length_of = move |round: usize| least + round * 997 % (least / 2);
    let (to_writer, senders) = mpsc::channel::<OsIpcSender>();
    let writer = thread::spawn(move || {
        let data = vec![7; least + least / 2];
        for (round, sender) in senders.into_iter().enumerate() {
            sender
                .send(&data[..length_of(round)], Vec::new(), Vec::new())
                .unwrap();
        }
    });
    let mut set = OsIpcReceiverSet::new().unwrap();
    for round in 0..100_000 {
        let (sender, receiver) = channel().unwrap();
        set.add(receiver).unwrap();
        to_writer.send(sender).unwrap();
        let (mut read, mut ended) = (0, false);
        while !ended {
            for result in set.select().unwrap() {
                match result {
                    OsIpcSelectionResult::DataReceived(_, message) => {
                        assert_eq!(message.data.len(), length_of(round), "round {round}: cut");
                        read += 1;
                    },
                    OsIpcSelectionResult::ChannelClosed(_) => ended = true,
                }
            }
        }
        assert_eq!(read, 1, "round {round}: ended early");
    }
    drop(to_writer);
    writer.join().unwrap();
}
