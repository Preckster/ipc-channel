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
//! A race: a round meets it rarely, so there are many. The same race for the channel of a large
//! message's data is not tested: no test met it.

use std::sync::mpsc;

use super::*;

/// The order of that race, forced: the first read says "ended" and a message waits behind it. An
/// empty packet, which this library never sends, is read as an end is. This is the answer to one
/// request, whose channel the sender closes as soon as it has sent.
#[test]
fn an_end_does_not_count_while_a_message_waits_behind_it() {
    let (sender, receiver) = channel().unwrap();
    // SAFETY: the descriptor is open while `sender` lives, and no byte of the pointer is read.
    let sent = unsafe { libc::send(sender.fd.0, std::ptr::null(), 0, libc::MSG_NOSIGNAL) };
    assert_eq!(sent, 0);
    sender.send(&[7; 16], Vec::new(), Vec::new()).unwrap();
    drop(sender);
    assert_eq!(receiver.recv().expect("the answer").data, [7; 16]);
    assert!(matches!(receiver.recv(), Err(UnixError::ChannelClosed)));
}

/// Send four small messages into a channel and close it, while this thread reads without pause.
#[test]
fn no_message_is_lost_at_the_end_of_a_channel() {
    let (rounds, messages, length) = (500_000, 4, 16);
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
