// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! A sending end, and a receiving end, as a handle, on Windows: how a process gives a child
//! that it starts its first channels without a name that the child would have to look up.
//!
//! The process that starts the child makes a channel, turns the sending end into an
//! [`OwnedHandle`], lets the child inherit that handle, and tells the child its number. The
//! child turns the handle back into an [`IpcSender`]. For the other direction the process makes
//! a second channel and lets the child inherit its receiving end in the same way, so that the
//! child has to make no channel to be told things. Handles inside later messages need the
//! child to have a control pipe: see [`crate::platform::broker`].

use std::io;
use std::marker::PhantomData;
use std::os::windows::io::OwnedHandle;

use serde_core::{Deserialize, Serialize};

use super::{IpcReceiver, IpcSender};
use crate::platform::broker::ChildLink;

impl<T> IpcSender<T> {
    /// Say that the child of `link` reads what is sent here, because it inherits the receiving
    /// end: see [`ChildLink::reads_from`], which also says what is returned.
    #[must_use]
    pub fn is_read_by(&self, link: &ChildLink) -> bool {
        link.reads_from(&self.os_sender)
    }
}

/// The sending end as a handle. The handle is not inheritable as it comes.
impl<T> From<IpcSender<T>> for OwnedHandle {
    fn from(sender: IpcSender<T>) -> OwnedHandle {
        sender.os_sender.into()
    }
}

/// A sending end from a handle that was made from one, in this process or in the process that
/// this one inherited the handle from. Nothing checks that the messages are of type `T`: as with
/// [`IpcSender::connect`], the two processes have to agree on it.
impl<T> From<OwnedHandle> for IpcSender<T>
where
    T: Serialize,
{
    fn from(handle: OwnedHandle) -> IpcSender<T> {
        IpcSender {
            os_sender: handle.into(),
            phantom: PhantomData,
        }
    }
}

impl<T> IpcReceiver<T> {
    /// Close the receiver, and with it the handles of its next message if that message is here.
    /// This never waits for the sender, so it may run on a thread that serves others, a router's
    /// callback among them. A receiver that is only dropped leaves those handles in the first
    /// process until the sending child ends.
    ///
    /// Only a receiving end known to be an overlapped pipe is read: one that this process made or
    /// asked the first process for, or one that a message brought to the first process. Any other
    /// (a synchronous handle that a child named, or one that came as an `OwnedHandle`) is closed
    /// unread, and what its messages hold stays until the sending child ends.
    ///
    /// The data of a large message is not read, and its `send` fails. What has arrived only in
    /// part, what is sent while this runs, and what is behind the first message are not reached.
    pub fn discard(self) {
        self.os_receiver.discard()
    }
}

/// The receiving end as a handle. The handle is not inheritable as it comes.
///
/// It is for a receiving end that has not been used, or that has handed on every message that
/// it took out of its pipe. One that still holds bytes that it has read cannot become a handle:
/// that is an error, and the receiving end is closed with it.
impl<T> TryFrom<IpcReceiver<T>> for OwnedHandle {
    type Error = io::Error;

    fn try_from(receiver: IpcReceiver<T>) -> io::Result<OwnedHandle> {
        receiver.os_receiver.try_into()
    }
}

/// A receiving end from a handle that was made from one, in this process or in the process that
/// this one inherited the handle from. Nothing checks that the messages are of type `T`: the two
/// processes have to agree on it.
impl<T> From<OwnedHandle> for IpcReceiver<T>
where
    T: for<'de> Deserialize<'de> + Serialize,
{
    fn from(handle: OwnedHandle) -> IpcReceiver<T> {
        IpcReceiver {
            os_receiver: handle.into(),
            phantom: PhantomData,
        }
    }
}
