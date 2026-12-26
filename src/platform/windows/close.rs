// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! Which thread closes a handle. Topic `discard`.
//!
//! Closing the last handle of a synchronous file object waits for the read or write that is
//! under way on it. The first process closes handles on threads that serve all its children, so
//! it must not wait there.
//!
//! The rule: a handle that a child deposited, and every sending end of a first process, is closed
//! on another thread, unless it is known to be an overlapped pipe. For a deposited handle that
//! holds for every kind of object, so the first process need not ask what it is. The sending ends
//! of this library are synchronous.

use std::sync::mpsc::{self, SyncSender};
use std::sync::{Mutex, MutexGuard};
use std::thread;

use windows::Win32::Foundation::{CloseHandle, HANDLE};

use super::WinHandle;

impl WinHandle {
    /// Whether the thread that lets go of this handle must leave closing it to another.
    pub(super) fn is_closed_elsewhere(&self) -> bool {
        self.close_can_wait && !self.overlapped
    }
}

impl Drop for WinHandle {
    fn drop(&mut self) {
        if !self.is_valid() {
            return;
        }
        if self.is_closed_elsewhere() {
            close_elsewhere(self.take_raw());
        } else {
            close(self.take_raw());
        }
    }
}

fn close(handle: HANDLE) {
    let result = unsafe { CloseHandle(handle) };
    assert!(result.is_ok() || thread::panicking());
}

/// How many threads stay to close the next handle.
const MOST_IDLE: usize = 4;

/// Where to hand a handle to each of the threads that have nothing to close. Handles travel as
/// numbers, so that nothing closes one that is dropped on the way.
static IDLE: Mutex<Vec<SyncSender<usize>>> = Mutex::new(Vec::new());

fn idle() -> MutexGuard<'static, Vec<SyncSender<usize>>> {
    IDLE.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Close `handle` on a thread that nothing waits for. A thread that waits in a close is not
/// idle, so it holds up no other handle; it lasts until the child that has the read or write
/// under way ends, at the latest.
pub(super) fn close_elsewhere(handle: HANDLE) {
    let mut number = handle.0 as usize;
    loop {
        // Not in the `while`, which would keep the lock.
        let waiting = idle().pop();
        let Some(waiting) = waiting else { break };
        match waiting.send(number) {
            Ok(()) => return,
            Err(error) => number = error.0,
        }
    }
    // Without a thread the handle stays open, which is better than waiting.
    let _ = thread::Builder::new()
        .name("ipc-close".into())
        .stack_size(64 * 1024)
        .spawn(move || {
            let (hand_over, next) = mpsc::sync_channel(1);
            loop {
                close(HANDLE(number as _));
                {
                    let mut idle = idle();
                    if idle.len() >= MOST_IDLE {
                        return;
                    }
                    idle.push(hand_over.clone());
                }
                match next.recv() {
                    Ok(handle) => number = handle,
                    Err(_) => return,
                }
            }
        });
}
