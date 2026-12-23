// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! A signal that interrupts a read is not an error of its channel.

use super::*;
use std::sync::atomic::AtomicBool;

const MESSAGES: u32 = 100;

/// How many signals the handler has seen, in all tests.
static SEEN: AtomicUsize = AtomicUsize::new(0);

extern "C" fn count_signal(_: c_int) {
    SEEN.fetch_add(1, Ordering::SeqCst);
}

/// Run `read` on this thread while another one sends it a signal every millisecond, for ten
/// seconds at the most, so that a wait that every signal starts anew ends as well.
fn under_signals<T>(read: impl FnOnce() -> T) -> T {
    unsafe {
        // Without `SA_RESTART`, so that the kernel does not take up the call again by itself.
        let mut action: libc::sigaction = mem::zeroed();
        action.sa_sigaction = count_signal as extern "C" fn(c_int) as libc::sighandler_t;
        assert_eq!(libc::sigaction(libc::SIGUSR1, &action, ptr::null_mut()), 0);
    }
    let before = SEEN.load(Ordering::SeqCst);
    let reader = unsafe { libc::pthread_self() };
    let done = AtomicBool::new(false);
    let result = thread::scope(|scope| {
        scope.spawn(|| {
            let started = Instant::now();
            while !done.load(Ordering::SeqCst) && started.elapsed() < Duration::from_secs(10) {
                // The reader waits for this thread before it ends, so it is there.
                unsafe { libc::pthread_kill(reader, libc::SIGUSR1) };
                thread::sleep(Duration::from_millis(1));
            }
        });
        let result = read();
        done.store(true, Ordering::SeqCst);
        result
    });
    assert!(
        SEEN.load(Ordering::SeqCst) > before,
        "no signal reached the reader"
    );
    result
}

/// Read [`MESSAGES`] messages with `read`, each sent a while after the one before, so that the
/// reader waits for each. The first error ends it.
fn read_all(
    read: impl Fn(&OsIpcReceiver) -> Result<IpcMessage, UnixError>,
) -> Result<Vec<u32>, UnixError> {
    let (sender, receiver) = channel().unwrap();
    let writer = thread::spawn(move || {
        for number in 0..MESSAGES {
            thread::sleep(Duration::from_millis(3));
            sender.send(&number.to_le_bytes(), vec![], vec![]).unwrap();
        }
    });
    let numbers = under_signals(|| {
        (0..MESSAGES)
            .map(|_| {
                let message = read(&receiver)?;
                Ok(u32::from_le_bytes(message.data[..].try_into().unwrap()))
            })
            .collect()
    });
    // The receiver is still there, so no send has failed.
    writer.join().unwrap();
    numbers
}

#[test]
fn recv_goes_on_after_a_signal() {
    let numbers = read_all(OsIpcReceiver::recv).expect("a signal is no error of the channel");
    assert!(numbers.into_iter().eq(0..MESSAGES));
}

#[test]
fn try_recv_timeout_goes_on_after_a_signal() {
    let numbers = read_all(|receiver| receiver.try_recv_timeout(Duration::from_secs(5)))
        .expect("a signal is no error of the channel");
    assert!(numbers.into_iter().eq(0..MESSAGES));
}

#[test]
fn signals_do_not_change_how_long_a_read_waits() {
    const WAIT: Duration = Duration::from_millis(500);
    let (_sender, receiver) = channel().unwrap();
    let (result, waited) = under_signals(|| {
        let started = Instant::now();
        (receiver.try_recv_timeout(WAIT), started.elapsed())
    });
    assert!(matches!(result, Err(UnixError::Errno(EAGAIN))));
    // `poll` counts whole milliseconds.
    assert!(waited >= WAIT - Duration::from_millis(2), "{waited:?}");
    assert!(waited < Duration::from_secs(5), "{waited:?}");
}

#[test]
fn the_end_of_a_channel_is_seen_under_signals() {
    let (sender, receiver) = channel().unwrap();
    let writer = thread::spawn(move || {
        thread::sleep(Duration::from_millis(100));
        drop(sender);
    });
    let result = under_signals(|| receiver.recv());
    writer.join().unwrap();
    assert!(matches!(result, Err(UnixError::ChannelClosed)));
}
