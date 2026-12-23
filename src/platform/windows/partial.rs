// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! A large message whose data has not all arrived, in a receiver set. The pipe that the data
//! comes through is read like the channels of the set, so that the set does not wait for it.
//! Topic `unfinished-message`.
//!
//! Only a large message can stand still: any other is written into its channel at once, and a
//! set takes it when all of it is in its buffer.

use super::*;
use crate::platform::unfinished::{over_the_bounds, Stall, MOST_READS_IN_A_PASS};
use std::time::Instant;

/// The tickets of a message that waits. While it waits, its handles stay in the first process's
/// table, counted on the account of the child that sent them. A message that is dropped takes
/// them out and closes them.
#[derive(Debug)]
pub(super) struct Tickets(Option<OutOfBandMessage>);

impl Tickets {
    pub(super) fn new(oob: OutOfBandMessage) -> Tickets {
        Tickets(Some(oob))
    }

    fn redeem(&mut self) -> Result<RecoveredHandles, WinError> {
        self.0
            .take()
            .expect("the tickets are redeemed once")
            .recover_handles()
    }
}

impl Drop for Tickets {
    fn drop(&mut self) {
        if let Some(oob) = self.0.take() {
            // Closes them. There is nobody to tell of a ticket that is not there.
            drop(oob.recover_handles());
        }
    }
}

/// A large message that a set has found in a channel.
#[derive(Debug)]
pub(super) struct Large {
    /// The handles that the message brings, but for the pipe.
    pub(super) tickets: Tickets,
    /// The pipe that the data comes through.
    pub(super) pipe: WinHandle,
    pub(super) size: u64,
}

/// An unfinished message in a set. Between two calls of the set, a read of `pipe` is in flight.
pub(super) struct Unfinished {
    serial: u64,
    pub(super) pipe: MessageReader,
    size: usize,
    tickets: Tickets,
    /// The channel that the message came in. It is not read until the message has ended: the
    /// order of a channel.
    channel: MessageReader,
    stall: Stall,
}

/// What a completion packet was of.
pub(super) enum Packet {
    /// A read of a channel of the set, which is out of `readers`.
    Channel(MessageReader, Result<(), WinIpcError>),
    /// A read of the pipe of an unfinished message, by its place in `unfinished`.
    Pipe(usize, Result<(), WinIpcError>),
}

/// Read what comes next of the `size` bytes of a message into the buffer of `pipe`.
fn read_on(pipe: &mut MessageReader, size: usize) -> Result<(), WinIpcError> {
    let len = pipe.read_buf.len();
    if len == pipe.read_buf.capacity() {
        // Grows with what arrives, not with what the sender says is still to come.
        let more = cmp::min(size - len, cmp::max(len, PIPE_BUFFER_SIZE));
        if pipe.read_buf.try_reserve_exact(more).is_err() {
            return Err(too_long("data").into());
        }
    }
    pipe.start_read()
}

impl OsIpcReceiverSet {
    /// Begin to read the data of `large`, which came in `channel`.
    pub(super) fn park(
        &mut self,
        channel: MessageReader,
        large: Large,
        results: &mut Vec<OsIpcSelectionResult>,
    ) -> Result<(), WinError> {
        let mut pipe = MessageReader::new(large.pipe);
        let group = channel.group;
        let size = usize::try_from(large.size)
            .ok()
            .filter(|&size| size <= MAX_MESSAGE_LEN);
        // A pipe that cannot be read, or that is tied to another completion port, is the end
        // of its message only.
        let begun = size.filter(|&size| {
            let key = pipe.handle.as_raw().0 as usize;
            // SAFETY: a call with a handle that this process holds, and the set's port.
            let joined = unsafe {
                CreateIoCompletionPort(pipe.handle.as_raw(), Some(self.iocp.as_raw()), key, 0)
            };
            joined.is_ok() && (size == 0 || read_on(&mut pipe, size).is_ok())
        });
        self.serial += 1;
        let unfinished = Unfinished {
            serial: self.serial,
            stall: Stall::new(group, 0, 0),
            pipe,
            size: begun.unwrap_or(0),
            tickets: large.tickets,
            channel,
        };
        match begun {
            None => self.end(unfinished, false, results),
            Some(0) => self.end(unfinished, true, results),
            Some(_) => {
                self.unfinished.push(unfinished);
                // What is in the pipe already is taken before anything that was sent later.
                self.drain_port(results)?;
                self.keep_the_bounds(results)?;
            },
        }
        Ok(())
    }

    /// Take an ended message: give it, or a message that cannot be read, and read its channel
    /// next. No read of its pipe is in flight.
    fn end(
        &mut self,
        unfinished: Unfinished,
        complete: bool,
        results: &mut Vec<OsIpcSelectionResult>,
    ) {
        let Unfinished {
            mut pipe,
            size,
            mut tickets,
            channel,
            ..
        } = unfinished;
        let message = complete
            .then(|| {
                let mut data = mem::take(&mut pipe.read_buf);
                data.truncate(size);
                assemble(tickets.redeem().ok()?, data).ok()
            })
            .flatten()
            .unwrap_or_else(IpcMessage::unreadable);
        // Closes the pipe, and so ends the `send` of a message that was not read to its end.
        drop(pipe);
        results.push(OsIpcSelectionResult::DataReceived(
            channel.entry_id.expect("a reader of the set"),
            message,
        ));
        self.resumed.push_front(channel);
    }

    /// A read of the pipe of the unfinished message at `index` has ended.
    pub(super) fn pipe_was_read(
        &mut self,
        index: usize,
        result: Result<(), WinIpcError>,
        results: &mut Vec<OsIpcSelectionResult>,
    ) {
        let unfinished = &mut self.unfinished[index];
        let len = unfinished.pipe.read_buf.len();
        // A read of nothing is what a sender of this library never writes, and one that writes
        // such pieces without end would keep the set busy.
        let goes_on = result.is_ok() && len > unfinished.stall.bytes;
        unfinished.stall.has(len);
        if goes_on && len < unfinished.size {
            if read_on(&mut unfinished.pipe, unfinished.size).is_ok() {
                return;
            }
        }
        let complete = goes_on && len >= unfinished.size;
        let unfinished = self.unfinished.remove(index);
        self.end(unfinished, complete, results);
    }

    /// Take the completion packets that are there, as long as a message is unfinished. Reads of
    /// pipes are dealt with here, so that a message whose `send` has returned is complete before
    /// anything that was sent after it is taken. Reads of channels wait in `done`.
    pub(super) fn drain_port(
        &mut self,
        results: &mut Vec<OsIpcSelectionResult>,
    ) -> Result<(), WinError> {
        let mut pipe_reads = 0;
        while !self.unfinished.is_empty() && pipe_reads < MOST_READS_IN_A_PASS {
            match self.fetch_iocp_result(0) {
                Ok(Packet::Channel(reader, result)) => self.done.push_back((reader, result)),
                Ok(Packet::Pipe(index, result)) => {
                    pipe_reads += 1;
                    self.pipe_was_read(index, result, results);
                },
                Err(error) if error.code() == HRESULT::from_win32(WAIT_TIMEOUT.0) => break,
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// Drop the messages that have stood still. Call it only after `drain_port`.
    pub(super) fn drop_what_stands_still(
        &mut self,
        results: &mut Vec<OsIpcSelectionResult>,
    ) -> Result<(), WinError> {
        let now = Instant::now();
        let limit = self.stall_limit;
        let expired: Vec<u64> = self
            .unfinished
            .iter_mut()
            .filter_map(|unfinished| {
                unfinished
                    .stall
                    .expired(now, limit)
                    .then_some(unfinished.serial)
            })
            .collect();
        for serial in expired {
            self.give_up(serial, "it stood still", results)?;
        }
        Ok(())
    }

    fn keep_the_bounds(
        &mut self,
        results: &mut Vec<OsIpcSelectionResult>,
    ) -> Result<(), WinError> {
        loop {
            let messages: Vec<(u64, &Stall)> = self
                .unfinished
                .iter()
                .map(|unfinished| (unfinished.serial, &unfinished.stall))
                .collect();
            let Some(victim) = over_the_bounds(&messages) else {
                return Ok(());
            };
            self.give_up(victim, "there are too many unfinished messages", results)?;
        }
    }

    /// Drop the unfinished message with `serial`, if it is still there. Its channel gets one
    /// message that cannot be read, and its sender's `send` fails.
    fn give_up(
        &mut self,
        serial: u64,
        why: &str,
        results: &mut Vec<OsIpcSelectionResult>,
    ) -> Result<(), WinError> {
        let place = |set: &OsIpcReceiverSet| set.unfinished.iter().position(|u| u.serial == serial);
        let Some(index) = place(self) else {
            return Ok(());
        };
        let unfinished = &mut self.unfinished[index];
        eprintln!(
            "ipc-channel: a message of group {} was dropped with {} of {} bytes: {why}",
            unfinished.stall.group.id(),
            unfinished.pipe.read_buf.len(),
            unfinished.size,
        );
        // The read in flight ends with a packet, which must still find its pipe.
        unfinished.pipe.issue_async_cancel();
        loop {
            match self.fetch_iocp_result(INFINITE)? {
                Packet::Channel(reader, result) => self.done.push_back((reader, result)),
                Packet::Pipe(index, result) => {
                    if self.unfinished[index].serial == serial {
                        break;
                    }
                    self.pipe_was_read(index, result, results);
                },
            }
        }
        let index = place(self).expect("only its own read ends it");
        let unfinished = self.unfinished.remove(index);
        self.end(unfinished, false, results);
        Ok(())
    }

    /// How long a wait of at most `wait` milliseconds may last, so that the set looks at its
    /// unfinished messages in time.
    pub(super) fn wait_time(&self, wait: u32) -> u32 {
        let now = Instant::now();
        self.unfinished
            .iter()
            .filter_map(|unfinished| unfinished.stall.wait(now, self.stall_limit))
            // Rounded up, or the wait would end just before the time.
            .map(|time| u32::try_from(time.as_millis() + 1).unwrap_or(INFINITE - 1))
            .fold(wait, cmp::min)
    }
}
