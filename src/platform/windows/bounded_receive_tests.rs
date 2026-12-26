// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! Tests that `try_recv` and `try_recv_timeout` return however a message is written. Topic
//! `channel-ends`.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use windows::Win32::Foundation::ERROR_IO_PENDING;
use windows::Win32::Storage::FileSystem::WriteFile;
use windows::Win32::System::IO::{GetOverlappedResult, OVERLAPPED};

use super::partial_tests::{begin, write};
use super::tests::AFTER_READ_WAIT;
use super::*;

const SOON: Duration = Duration::from_secs(20);

/// The data of each message here: more bytes than a receive may read in pieces of one.
const MESSAGE: usize = 4000;

/// A write of no bytes, which `write_buf` does not make. It ends no read of a pipe of bytes.
fn write_nothing(to: &OsIpcSender) {
    let mut written = 0;
    let mut overlapped: OVERLAPPED = unsafe { std::mem::zeroed() };
    let pipe = to.handle.as_raw();
    let started = unsafe { WriteFile(pipe, Some(&[]), None, Some(&mut overlapped)) };
    if started.is_err_and(|error| error.code() != ERROR_IO_PENDING.to_hresult()) {
        panic!("the write was not started");
    }
    unsafe { GetOverlappedResult(pipe, &overlapped, &mut written, true) }.unwrap();
}

/// A sender that does not stop: after each wait for a read on this thread, one more byte. After
/// `left` of them all that the message can still lack, so that a receive without a bound ends
/// too, with the message.
fn after_each_read(pipe: OsIpcSender, pause: Duration, left: usize) {
    AFTER_READ_WAIT.set(Some(Box::new(move || {
        thread::sleep(pause);
        if left == 0 {
            assert!(write(&pipe, &[0; MESSAGE]));
        } else {
            assert!(write(&pipe, &[0]));
            after_each_read(pipe, pause, left - 1);
        }
    })));
}

/// A channel with a message of [`MESSAGE`] bytes begun on it, and where its data goes.
fn begun(large: bool) -> (OsIpcSender, OsIpcReceiver, OsIpcSender) {
    let (sender, receiver) = channel().unwrap();
    let rest = if large {
        begin(&sender, MESSAGE)
    } else {
        let mut header = (MESSAGE as u32).to_ne_bytes().to_vec();
        header.extend_from_slice(&0u32.to_ne_bytes());
        assert!(write(&sender, &header));
        sender.clone()
    };
    (sender, receiver, rest)
}

/// `receive` returns without a message although the sender goes on, and keeps what it read.
fn assert_returns_from_a_sender_that_does_not_stop(
    pause: Duration,
    receive: fn(&OsIpcReceiver) -> Result<IpcMessage, WinIpcError>,
) {
    for large in [false, true] {
        let (_sender, receiver, rest) = begun(large);
        after_each_read(rest.clone(), pause, 1000);
        let result = receive(&receiver);
        AFTER_READ_WAIT.set(None);
        assert!(matches!(result, Err(WinIpcError::NoData)), "large: {large}");
        assert!(write(&rest, &[0; MESSAGE]));
        assert_eq!(receiver.recv().unwrap().data.len(), MESSAGE);
    }
}

#[test]
fn try_recv_returns_from_a_sender_that_does_not_stop() {
    assert_returns_from_a_sender_that_does_not_stop(Duration::ZERO, OsIpcReceiver::try_recv);
}

#[test]
fn try_recv_timeout_ends_at_its_time_with_a_sender_that_does_not_stop() {
    assert_returns_from_a_sender_that_does_not_stop(Duration::from_millis(10), |receiver| {
        receiver.try_recv_timeout(Duration::from_millis(100))
    });
}

#[test]
fn a_receive_returns_from_writes_of_nothing_without_a_pause() {
    let (_sender, receiver, rest) = begun(false);
    let stop = Arc::new(AtomicBool::new(false));
    let writer = thread::spawn({
        let stop = Arc::clone(&stop);
        move || {
            while !stop.load(Ordering::SeqCst) {
                write_nothing(&rest);
            }
        }
    });
    let started = Instant::now();
    for _ in 0..10 {
        assert!(matches!(receiver.try_recv(), Err(WinIpcError::NoData)));
        assert!(matches!(
            receiver.try_recv_timeout(Duration::from_millis(50)),
            Err(WinIpcError::NoData)
        ));
    }
    stop.store(true, Ordering::SeqCst);
    writer.join().unwrap();
    assert!(started.elapsed() < SOON);
}

#[test]
fn a_receiver_says_whether_a_message_has_begun() {
    let short = Duration::from_millis(50);
    for large in [false, true] {
        let (sender, receiver) = channel().unwrap();
        assert!(!receiver.has_begun_message());
        // A read is left in flight, with nothing in it.
        assert!(receiver.try_recv().is_err());
        assert!(!receiver.has_begun_message(), "large: {large}");
        let rest = if large {
            begin(&sender, MESSAGE)
        } else {
            let mut header = (MESSAGE as u32).to_ne_bytes().to_vec();
            header.extend_from_slice(&0u32.to_ne_bytes());
            assert!(write(&sender, &header));
            sender.clone()
        };
        // A receive with a time cancels its read when the time is up.
        assert!(matches!(
            receiver.try_recv_timeout(short),
            Err(WinIpcError::NoData)
        ));
        assert!(receiver.has_begun_message(), "large: {large}");
        // `try_recv` leaves its read in flight: of a small message, what has arrived is then in
        // the buffer of that read.
        assert!(matches!(receiver.try_recv(), Err(WinIpcError::NoData)));
        assert!(receiver.has_begun_message(), "large: {large}");
        assert!(write(&rest, &[0; MESSAGE]));
        assert_eq!(receiver.recv().unwrap().data.len(), MESSAGE);
        assert!(!receiver.has_begun_message(), "large: {large}");
    }
}
