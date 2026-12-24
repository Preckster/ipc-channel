// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! A receiving end that another process has tied to a completion port of its own, before it
//! sent the end here. Every handle of the end shares that tie, and a read whose completion went
//! to the port would tell the other process the address of this process's `OVERLAPPED`.
//!
//! The "other process" is a second handle of the same end and a port in this process: the tie is
//! one of the file object, so it is the same from any process.

use std::time::Duration;

use windows::core::HRESULT;
use windows::Win32::Foundation::{
    DuplicateHandle, DUPLICATE_SAME_ACCESS, INVALID_HANDLE_VALUE, WAIT_TIMEOUT,
};
use windows::Win32::System::Threading::GetCurrentProcess;
use windows::Win32::System::IO::{CreateIoCompletionPort, GetQueuedCompletionStatus, OVERLAPPED};

use super::ends_in_time;
use crate::platform::windows::{channel, write_buf, AtomicMode, OsIpcReceiver, WinHandle};

/// A second handle of the end of `receiver`. It is taken before the receiver reads: a read in
/// flight holds the reader's own handle.
fn second_handle(receiver: &OsIpcReceiver) -> WinHandle {
    let mut copy = INVALID_HANDLE_VALUE;
    unsafe {
        DuplicateHandle(
            GetCurrentProcess(),
            receiver.reader.borrow().handle.as_raw(),
            GetCurrentProcess(),
            &mut copy,
            0,
            false,
            DUPLICATE_SAME_ACCESS,
        )
    }
    .unwrap();
    WinHandle::new(copy)
}

/// Tie the end that `copy` is a handle of to a new completion port.
fn tie(copy: &WinHandle) -> WinHandle {
    let port = unsafe { CreateIoCompletionPort(INVALID_HANDLE_VALUE, None, 0, 0) }.unwrap();
    let port = WinHandle::new(port);
    unsafe { CreateIoCompletionPort(copy.as_raw(), Some(port.as_raw()), 1, 0) }.unwrap();
    port
}

/// The addresses of the `OVERLAPPED`s that were queued to `port`.
fn queued(port: &WinHandle) -> Vec<usize> {
    let mut addresses = vec![];
    loop {
        let (mut bytes, mut key) = (0, 0);
        let mut overlapped: *mut OVERLAPPED = std::ptr::null_mut();
        let result = unsafe {
            GetQueuedCompletionStatus(port.as_raw(), &mut bytes, &mut key, &mut overlapped, 0)
        };
        if overlapped.is_null() {
            // Nothing is there, and not some other failure of the question.
            assert_eq!(
                result.unwrap_err().code(),
                HRESULT::from_win32(WAIT_TIMEOUT.0)
            );
            return addresses;
        }
        addresses.push(overlapped as usize);
    }
}

const NOTHING: Vec<usize> = Vec::new();

#[test]
fn a_blocking_read_tells_another_port_nothing() {
    ends_in_time(|| {
        let (sender, receiver) = channel().unwrap();
        let copy = second_handle(&receiver);
        let port = tie(&copy);
        sender.send(b"here", vec![], vec![]).unwrap();
        assert_eq!(receiver.recv().unwrap().data, b"here");
        assert_eq!(queued(&port), NOTHING);
    });
}

#[test]
fn a_read_that_is_given_up_tells_another_port_nothing() {
    ends_in_time(|| {
        let (_sender, receiver) = channel().unwrap();
        let copy = second_handle(&receiver);
        let port = tie(&copy);
        assert!(receiver
            .try_recv_timeout(Duration::from_millis(10))
            .is_err());
        assert!(receiver.try_recv().is_err());
        // The read that `try_recv` left in flight is cancelled here.
        drop(receiver);
        assert_eq!(queued(&port), NOTHING);
    });
}

/// The other process need not tie the end before it sends it.
#[test]
fn a_read_tells_a_port_that_is_tied_after_it_began_nothing() {
    ends_in_time(|| {
        let (sender, receiver) = channel().unwrap();
        let copy = second_handle(&receiver);
        assert!(receiver.try_recv().is_err());
        let port = tie(&copy);
        sender.send(b"late", vec![], vec![]).unwrap();
        assert_eq!(receiver.recv().unwrap().data, b"late");
        assert_eq!(queued(&port), NOTHING);
    });
}

/// The data of a large message comes through a channel that the sender chose.
#[test]
fn the_read_of_a_large_message_tells_another_port_nothing() {
    ends_in_time(|| {
        let (sender, receiver) = channel().unwrap();
        let copy = second_handle(&receiver);
        let port = tie(&copy);
        let data = vec![7; 1000];
        write_buf(&sender.handle, &data, AtomicMode::Atomic).unwrap();
        assert_eq!(receiver.recv_raw(data.len()).unwrap(), data);
        assert_eq!(queued(&port), NOTHING);
    });
}
