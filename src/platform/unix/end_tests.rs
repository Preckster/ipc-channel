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

use super::*;
use std::sync::mpsc;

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
