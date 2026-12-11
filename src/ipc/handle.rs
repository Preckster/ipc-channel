// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! A sending end as a handle, on Windows: how a process gives a child that it starts its first
//! channel without a name that the child would have to look up.
//!
//! The process that starts the child makes a channel, turns the sending end into an
//! [`OwnedHandle`], lets the child inherit that handle, and tells the child its number. The
//! child turns the handle back into an [`IpcSender`]. Handles inside later messages need the
//! child to have a control pipe: see [`crate::platform::broker`].

use std::marker::PhantomData;
use std::os::windows::io::OwnedHandle;

use serde_core::Serialize;

use super::IpcSender;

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
