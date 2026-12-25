// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! Closing a receiver together with the message that waits in it, without waiting for the
//! sender. Topic `discard`.
//!
//! A handle that a message brings is in the first process's table from the moment it is sent
//! (see `broker`), so a receiver that is dropped unread leaves it there. `try_recv` takes it out,
//! but only until the first byte of a message has arrived: from there on it waits for the rest,
//! for as long as the sender likes.
//!
//! On a synchronous handle `ReadFile` waits also with an `OVERLAPPED`, and a child can name one
//! as a receiving end. So only a handle known to be an overlapped pipe is read.

use std::mem::ManuallyDrop;
use std::thread;

use super::{MessageReader, OsIpcReceiver, WinHandle};

impl OsIpcReceiver {
    /// Close the receiver, and with it the handles of the next message if the message is here.
    /// This never waits for the sender.
    ///
    /// A receiving end is read only if it is known to be an overlapped pipe: one that this
    /// process made or asked the first process for, or one that a message brought to the first
    /// process. Any other is closed unread, on a thread of its own, and the handles of its
    /// messages stay until the sending child ends.
    ///
    /// Of a large message the data is not read: its pipe is closed, so that its `send` fails.
    /// Of a message that has arrived only in part, and of one that is sent while this runs,
    /// the handles stay where they are until the sending child ends. So do those of any message
    /// behind the first.
    pub fn discard(self) {
        self.reader.into_inner().discard_message();
    }
}

impl MessageReader {
    fn discard_message(&mut self) {
        // A `try_recv` that found nothing left a read in flight.
        self.cancel_io();
        if !self.handle.overlapped {
            close_elsewhere(self.handle.take());
            return;
        }
        loop {
            // Dropping what is taken closes it. `true`: the data of a large message stays in
            // its pipe, which is closed unread.
            if !matches!(self.take_message(true), Ok(None)) {
                return;
            }
            let had = self.read_buf.len();
            if self.start_read().is_err() {
                return;
            }
            match self.conclude_ended_read() {
                // A read that brought nothing ends the loop: it could go on for ever.
                Some(Ok(())) if self.read_buf.len() > had => {},
                Some(_) => return,
                None => break,
            }
        }
        // A read that ends as it is cancelled has taken its bytes out of the pipe.
        self.cancel_io();
        drop(self.take_message(true));
    }
}

/// Closing the last handle of a synchronous pipe waits for the read or write that is under way
/// on it, so that is left to a thread that nothing waits for. It lasts until the child that has
/// the read under way ends, at the latest.
fn close_elsewhere(handle: WinHandle) {
    let handle = ManuallyDrop::new(handle);
    // Without a thread the handle stays open, which is better than waiting.
    let _ = thread::Builder::new()
        .name("ipc-discard".into())
        .spawn(move || drop(ManuallyDrop::into_inner(handle)));
}
