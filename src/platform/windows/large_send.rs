// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! How a large message is written, so that its sender does not wait for a receiver that is gone.
//!
//! A message that does not fit into one write to a pipe travels through a channel of its own.
//! The message proper carries the receiving end of that channel as a ticket (see `broker`), and
//! the sender then writes the data into the channel, which takes as long as the receiver takes
//! to read it. Until the receiver has redeemed the ticket, the receiving end waits in the first
//! process's table, so the channel does not close when the receiver ends: a plain write to it
//! waited for ever for a process that no longer existed.
//!
//! Here the write is one that can be given up:
//!
//! * The sending end of a large message's channel is opened for overlapped writes
//!   ([`channel`]), and [`write`] waits for the write in steps of [`CHECK_EVERY`].
//! * At each step it asks whether the channel that the message proper went into still has a
//!   receiving end. When that end has been closed (its process has ended, or has dropped it),
//!   nobody can receive the message any more: the write is cancelled and `send` returns the
//!   error.
//! * A process can set a limit ([`set_large_send_limit`]) on how long a large message may wait
//!   for a receiver that is there and does not read. There is none unless it is set: how long a
//!   process may take is for the program to say, not for this crate.
//! * Whenever a message cannot be sent, the handles that were deposited for it are taken back
//!   out of the table and closed ([`take_back`]). That holds for a message of any size whose
//!   write fails, so a channel end inside it closes, and whoever waits at its other end sees
//!   that.
//!
//! What this does not do:
//!
//! * A message that has been written, and whose receiver ends before reading it, still leaves
//!   its handles in the table (see `broker`). Only a sender that is still in `send` takes them
//!   back.
//! * If the receiving end of the channel is itself inside a message that nobody has received,
//!   it is open in the table, and the sender cannot tell that nobody will read. Only the limit
//!   ends that wait.
//! * A channel whose buffer is full of messages that were not read makes every `send` to it
//!   wait, large or small, as on the other systems. The limit does not cover that wait, nor the
//!   question at each step, which waits behind such a `send` on the same channel.

use std::mem;
use std::slice;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::Duration;

use windows::core::{Error as WinError, PCSTR};
use windows::Win32::Foundation::{
    ERROR_BROKEN_PIPE, ERROR_IO_INCOMPLETE, ERROR_IO_PENDING, ERROR_NO_DATA,
    ERROR_PIPE_NOT_CONNECTED, ERROR_TIMEOUT, WAIT_OBJECT_0, WAIT_TIMEOUT,
};
use windows::Win32::Storage::FileSystem::{
    CreateFileA, WriteFile, FILE_FLAG_OVERLAPPED, FILE_GENERIC_READ, FILE_GENERIC_WRITE,
    FILE_SHARE_MODE, OPEN_EXISTING,
};
use windows::Win32::System::Pipes::PeekNamedPipe;
use windows::Win32::System::Threading::{CreateEventA, WaitForSingleObject};
use windows::Win32::System::IO::{CancelIoEx, GetOverlappedResult, OVERLAPPED};

use super::broker::{self, Ticket};
use super::{make_pipe_id, make_pipe_name, OsIpcReceiver, OsIpcSender, WinHandle};

/// How often a sender that waits for its large message to be taken asks whether the receiver is
/// still there. It is also the step in which the limit is counted.
pub const CHECK_EVERY: Duration = Duration::from_millis(100);

/// The number of the error with which a `send` ends at the limit of [`set_large_send_limit`]:
/// `ERROR_TIMEOUT` as an `HRESULT`, which is what `io::Error::raw_os_error` gives for it.
pub const TIMED_OUT: i32 = 0x8007_05B4_u32 as i32;

/// The limit of this process in milliseconds; 0 is none.
static LIMIT: AtomicU64 = AtomicU64::new(0);

/// Set how long a `send` of a large message from this process may wait for a receiver that is
/// there and takes nothing, or `None` for no limit, which is how a process starts.
///
/// A large message is one that does not fit into one write to a pipe, about 64 KiB. When the
/// limit has passed and the receiver has not taken all of the message, `send` returns an error
/// whose code is `ERROR_TIMEOUT`, and the message is lost: its receiver, if it reads on, gets an
/// error in the message's place and then the messages after it. The limit is counted in steps
/// of [`CHECK_EVERY`] that the message waited, so it is rounded up to whole steps, and the time
/// that the computer was asleep does not count.
///
/// How a caller knows that error: [`TIMED_OUT`] is its number. From `IpcSender::send` it comes
/// as `IpcError::Io`, and the number is the `raw_os_error` of the `io::Error` in it. The kind of
/// that `io::Error` is not `TimedOut`: ipc-channel passes Windows' errors on as `HRESULT`s,
/// which Rust does not sort into kinds.
///
/// A receiver that has ended, or has dropped its receiving end, is noticed within about
/// [`CHECK_EVERY`] whatever the limit is.
pub fn set_large_send_limit(limit: Option<Duration>) {
    let milliseconds = match limit {
        // A limit of nothing would be no limit; the shortest is one step.
        Some(limit) => u64::try_from(limit.as_millis()).unwrap_or(u64::MAX).max(1),
        None => 0,
    };
    LIMIT.store(milliseconds, Ordering::SeqCst);
}

/// The limit that [`set_large_send_limit`] set.
pub fn large_send_limit() -> Option<Duration> {
    match LIMIT.load(Ordering::SeqCst) {
        0 => None,
        milliseconds => Some(Duration::from_millis(milliseconds)),
    }
}

/// A channel for the data of one large message. It is `super::channel`, except that the sending
/// end is opened for overlapped writes, which [`write`] needs in order to give a write up.
pub(super) fn channel() -> Result<(OsIpcSender, OsIpcReceiver), WinError> {
    // A child asks the first process for this channel, as for every other.
    if let Some(ends) = broker::channel_from_the_first_process(true) {
        return ends;
    }
    let pipe_name = make_pipe_name(&make_pipe_id());
    let receiver = OsIpcReceiver::new_named(&pipe_name)?;
    let sender = unsafe {
        CreateFileA(
            PCSTR::from_raw(pipe_name.as_ptr() as *const u8),
            FILE_GENERIC_WRITE.0 | FILE_GENERIC_READ.0,
            FILE_SHARE_MODE(0),
            None,
            OPEN_EXISTING,
            FILE_FLAG_OVERLAPPED,
            None,
        )
    }?;
    Ok((OsIpcSender::from_handle(WinHandle::new(sender)), receiver))
}

/// Take the handles of a message that could not be sent back out of the table, and close them.
/// Returns `error`, for the caller to pass on.
///
/// A ticket that is no longer there is one that the receiver has redeemed; that handle is the
/// receiver's.
pub(super) fn take_back(tickets: &[Ticket], error: WinError) -> WinError {
    for ticket in tickets {
        // One at a time: a ticket that is gone must not keep the others in the table.
        drop(broker::redeem(slice::from_ref(ticket)));
    }
    error
}

/// Whether the receiving end of the channel that `sender` writes to has been closed.
pub(super) fn receiver_is_gone(sender: &WinHandle) -> Option<WinError> {
    // Nothing is ever written towards a sending end, so there is nothing to look at; what
    // matters is whether Windows still has an other end to look at.
    match unsafe { PeekNamedPipe(sender.as_raw(), None, 0, None, None, None) } {
        Ok(()) => None,
        Err(error) => [ERROR_BROKEN_PIPE, ERROR_NO_DATA, ERROR_PIPE_NOT_CONNECTED]
            .iter()
            .any(|gone| error.code() == gone.to_hresult())
            .then_some(error),
    }
}

/// Write the data of a large message into its own channel, `large`, whose receiving end is one
/// of `tickets`. `message_channel` is the channel that the message proper was written to.
///
/// Returns when the receiver has taken all of it, or with an error when the receiving end of
/// `message_channel` has been closed, when the limit of [`set_large_send_limit`] has passed, or
/// when the write fails. On an error the handles of `tickets` have been taken back.
pub(super) fn write(
    message_channel: &OsIpcSender,
    large: &OsIpcSender,
    data: &[u8],
    tickets: &[Ticket],
) -> Result<(), WinError> {
    write_or_give_up(&message_channel.handle, &large.handle, data)
        .map_err(|error| take_back(tickets, error))
}

fn write_or_give_up(
    message_channel: &WinHandle,
    large: &WinHandle,
    data: &[u8],
) -> Result<(), WinError> {
    // A manual-reset event of this write's own. Windows resets it when a write starts and sets
    // it when the write is done.
    let event = WinHandle::new(unsafe { CreateEventA(None, true, false, None) }?);
    let step = CHECK_EVERY.as_millis() as u32;

    let mut written = 0;
    while written < data.len() {
        // SAFETY: an `OVERLAPPED` of zeros is a valid one. This one and `data` are not touched
        // or left behind before Windows has said that the write is over: every way out of the
        // loop below goes through `GetOverlappedResult`, after the event was set or with a wait.
        let mut overlapped: Box<OVERLAPPED> = Box::new(unsafe { mem::zeroed() });
        overlapped.hEvent = event.as_raw();

        let started = unsafe {
            WriteFile(
                large.as_raw(),
                Some(&data[written..]),
                None,
                Some(&mut *overlapped),
            )
        };
        let mut gave_up = None;
        match started {
            Ok(()) => {},
            Err(error) if error.code() == ERROR_IO_PENDING.to_hresult() => {
                let mut waited: u64 = 0;
                loop {
                    let wait = unsafe { WaitForSingleObject(event.as_raw(), step) };
                    if wait == WAIT_OBJECT_0 {
                        break;
                    }
                    if wait != WAIT_TIMEOUT {
                        gave_up = Some(WinError::from_thread());
                    } else if let Some(error) = receiver_is_gone(message_channel) {
                        gave_up = Some(error);
                    } else {
                        waited += u64::from(step);
                        let limit = LIMIT.load(Ordering::SeqCst);
                        if limit != 0 && waited >= limit {
                            gave_up = Some(WinError::new(
                                ERROR_TIMEOUT.to_hresult(),
                                "the receiver did not take a large message within the limit",
                            ));
                        }
                    }
                    if gave_up.is_some() {
                        // The answer does not matter: a write that has just ended by itself
                        // cannot be cancelled, and the wait below returns at once.
                        let _ = unsafe { CancelIoEx(large.as_raw(), Some(&*overlapped)) };
                        break;
                    }
                }
            },
            Err(error) => return Err(error),
        }

        let mut count: u32 = 0;
        let finished = loop {
            let finished = unsafe {
                GetOverlappedResult(
                    large.as_raw(),
                    &*overlapped,
                    &mut count,
                    // Wait, if the write was cancelled: Windows may still be reading `data`.
                    gave_up.is_some(),
                )
            };
            match &finished {
                // Not over yet, although this asked to wait: ask again rather than leave.
                Err(error)
                    if gave_up.is_some() && error.code() == ERROR_IO_INCOMPLETE.to_hresult() =>
                {
                    thread::sleep(Duration::from_millis(1))
                },
                _ => break finished,
            }
        };
        written += count as usize;
        if written >= data.len() {
            // All of it went, even if only while this was giving up.
            break;
        }
        if let Some(error) = gave_up {
            return Err(error);
        }
        finished?;
        if count == 0 {
            return Err(WinError::new(
                ERROR_BROKEN_PIPE.to_hresult(),
                "a write of a large message wrote nothing",
            ));
        }
    }
    Ok(())
}
