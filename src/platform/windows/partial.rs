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

use std::collections::VecDeque;
use std::io::Write;

use super::*;
use crate::platform::unfinished::{over_the_bounds, Stall, MOST_OF_A_GROUP};

/// The most dropped messages of a set that are written to standard error: the lines must not
/// fill a pipe by themselves.
const MOST_DROPS_WRITTEN: u32 = 10;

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
    /// The pipe that the data comes through, with what has been read of it.
    pub(super) pipe: MessageReader,
    pub(super) size: u64,
}

impl Large {
    /// The whole message, for a receiver that is read by itself. `NoData` if `blocking_mode`
    /// does not wait for the rest; what has arrived is kept for the next call.
    pub(super) fn arrive(
        &mut self,
        blocking_mode: BlockingMode,
    ) -> Result<IpcMessage, WinIpcError> {
        // Before anything is allocated for it.
        if self.size > MAX_MESSAGE_LEN as u64 {
            return Err(too_long("data").into());
        }
        let data = self
            .pipe
            .read_raw_sized(self.size as usize, blocking_mode)?;
        let handles = self.tickets.redeem()?;
        assemble(handles, data)
    }
}

/// An unfinished message in a set. A read of `pipe` is in flight.
pub(super) struct Unfinished {
    serial: u64,
    pub(super) pipe: MessageReader,
    size: usize,
    tickets: Tickets,
    /// The channel that the message came in. It is not read until the message has ended: the
    /// order of a channel.
    channel: MessageReader,
    stall: Stall,
    /// Whether the set has waited since the message was begun.
    waited: bool,
    /// How often it has been read since the set last waited.
    reads: usize,
}

/// A channel that the set can take something from without waiting.
pub(super) struct Ready {
    reader: MessageReader,
    /// How its read has ended, or `Ok` if it has none.
    result: Result<(), WinIpcError>,
    /// Whether it has been left unread while the set waited: what was sent into it meanwhile
    /// is taken before what was sent later into other channels.
    resumed: bool,
}

impl Ready {
    pub(super) fn new(reader: MessageReader, result: Result<(), WinIpcError>) -> Ready {
        Ready {
            reader,
            result,
            resumed: false,
        }
    }

    fn again(reader: MessageReader, resumed: bool) -> Ready {
        Ready {
            reader,
            result: Ok(()),
            resumed,
        }
    }
}

/// What a set keeps for this topic.
#[derive(Default)]
pub(super) struct Kept {
    pub(super) unfinished: Vec<Unfinished>,
    /// Channels to take from, in this order.
    pub(super) ready: VecDeque<Ready>,
    /// The channels whose unfinished message has just ended.
    freed: Vec<Ready>,
    /// Channels that are not read while their group has as many unfinished messages as it may.
    pub(super) held: HashMap<Group, VecDeque<MessageReader>>,
    /// The group of each receiver that was added with one.
    groups: HashMap<u64, Group>,
    /// The number of the last unfinished message.
    serial: u64,
    /// Whether there is something to read of which no packet need tell.
    pub(super) more: bool,
    drops_written: u32,
}

impl Kept {
    pub(super) fn is_empty(&self) -> bool {
        self.unfinished.is_empty()
            && self.ready.is_empty()
            && self.freed.is_empty()
            && self.held.is_empty()
    }

    pub(super) fn set_group(&mut self, entry_id: u64, group: Group) {
        if group != Group::default() {
            self.groups.insert(entry_id, group);
        }
    }

    pub(super) fn forget(&mut self, entry_id: u64) {
        self.groups.remove(&entry_id);
    }

    fn group_of(&self, entry_id: u64) -> Group {
        self.groups.get(&entry_id).copied().unwrap_or_default()
    }

    /// Whether a packet with `key` and the number `read` is of a read of an unfinished message.
    pub(super) fn is_read_of_a_pipe(&self, key: usize, read: usize) -> bool {
        self.unfinished.iter().any(|unfinished| {
            unfinished.pipe.r#async.as_ref().is_some_and(|cell| {
                // SAFETY: only the handle and the number of the read are looked at, which the
                // kernel does not write to.
                let async_data = unsafe { cell.alias() };
                async_data.handle.as_raw().0 as usize == key && async_data.ov.read == read
            })
        })
    }
}

fn is_full(unfinished: &[Unfinished], group: Group) -> bool {
    unfinished
        .iter()
        .filter(|message| message.stall.group == group)
        .count()
        >= MOST_OF_A_GROUP
}

/// Read what comes next of the `size` bytes of a message into the buffer of `pipe`.
fn read_on(pipe: &mut MessageReader, size: usize) -> Result<(), WinIpcError> {
    let len = pipe.read_buf.len();
    if len == pipe.read_buf.capacity() {
        // Grows with what arrives, not with what the sender says is still to come.
        let more = cmp::min(size - len, cmp::max(len, PIPE_BUFFER_SIZE));
        if pipe.read_buf.try_reserve_exact(more).is_err() {
            // This process's own shortage, not the sender's: see `refused`.
            return Err(WinError::new(
                ERROR_NOT_ENOUGH_MEMORY.to_hresult(),
                "no memory for the data of a message",
            )
            .into());
        }
    }
    pipe.start_read()
}

impl OsIpcReceiverSet {
    /// Take from every channel that can be taken from without waiting. Before each, every
    /// unfinished message is read on: one whose `send` has returned is then complete before
    /// anything is taken that was sent after it.
    pub(super) fn serve_ready(&mut self, results: &mut Vec<OsIpcSelectionResult>) {
        loop {
            self.read_unfinished(results);
            self.put_first_what_can_go_on();
            let Some(next) = self.kept.ready.pop_front() else {
                break;
            };
            self.serve(next, results);
        }
    }

    /// Put first what an ended message lets the set read: the channel of the message itself,
    /// and before it the channels that were held back for its group, which have waited longer.
    fn put_first_what_can_go_on(&mut self) {
        let Kept {
            unfinished,
            ready,
            freed,
            held,
            ..
        } = &mut self.kept;
        let mut first = Vec::new();
        held.retain(|&group, readers| {
            let full = is_full(unfinished, group);
            if !full {
                // Should the first of them fill the group again, `serve` holds the others
                // again, in the same order.
                first.extend(readers.drain(..).map(|reader| Ready::again(reader, true)));
            }
            full
        });
        first.append(freed);
        for next in first.into_iter().rev() {
            ready.push_front(next);
        }
    }

    /// Take what a channel has, and begin its next read.
    fn serve(&mut self, next: Ready, results: &mut Vec<OsIpcSelectionResult>) {
        let Ready {
            mut reader,
            result,
            mut resumed,
        } = next;
        let entry_id = reader.entry_id.expect("a reader of the set");
        let group = self.kept.group_of(entry_id);
        let mut closed = match result {
            Ok(()) => false,
            Err(WinIpcError::ChannelClosed) => true,
            Err(err) => self.ends_alone(&reader, &err),
        };

        while !closed {
            // Drain as many messages as we can.
            loop {
                // Not while the group has as many unfinished messages as it may: this one may
                // be one more.
                // The process's own channel is not held: no other process writes into it.
                if !self.own_channels.contains(&entry_id)
                    && Message::from_bytes(&reader.read_buf).is_some()
                    && is_full(&self.kept.unfinished, group)
                {
                    self.kept.held.entry(group).or_default().push_back(reader);
                    return;
                }
                // A message that cannot be taken is an error for that message, not for
                // the set and every other receiver in it.
                let ipc_message = match reader.take_message() {
                    Ok(Some(Taken::Whole(ipc_message))) => ipc_message,
                    // The reader waits with the message.
                    Ok(Some(Taken::Large(large))) => return self.park(reader, *large, results),
                    Ok(None) => break,
                    Err(WinIpcError::ChannelClosed) => {
                        closed = true;
                        break;
                    },
                    Err(error) => refused(&error),
                };
                win32_trace!(
                    "[# {:?}] receiver {:?} ({}) got a message",
                    self.iocp.as_raw(),
                    reader.get_raw_handle(),
                    entry_id
                );
                results.push(OsIpcSelectionResult::DataReceived(entry_id, ipc_message));
            }
            if closed {
                break;
            }
            // Now that we are done frobbing the buffer,
            // we can safely initiate the next async read operation.
            let mut begun = reader.start_read();
            if begun.is_ok() && resumed && reader.end_of_read().is_some() {
                // What waited in the channel is taken now, not when the packet of this read
                // comes, behind those of other channels. Once, or a sender that does not stop
                // would keep the set here.
                resumed = false;
                match reader.conclude_ended_read() {
                    Some(Ok(())) => {
                        self.read_unfinished(results);
                        continue;
                    },
                    Some(Err(err)) => begun = Err(err),
                    None => {},
                }
            }
            match begun.and_then(|()| self.keep(&mut reader)) {
                // It is back in the list.
                Ok(()) => return,
                Err(WinIpcError::ChannelClosed) => closed = true,
                Err(err) => closed = self.ends_alone(&reader, &err),
            }
        }

        win32_trace!(
            "[# {:?}] receiver {:?} ({}) -- now closed!",
            self.iocp.as_raw(),
            reader.get_raw_handle(),
            entry_id
        );
        self.kept.forget(entry_id);
        results.push(OsIpcSelectionResult::ChannelClosed(entry_id));
    }

    /// Begin to read the data of `large`, which came in `channel`.
    fn park(
        &mut self,
        channel: MessageReader,
        large: Large,
        results: &mut Vec<OsIpcSelectionResult>,
    ) {
        let group = self
            .kept
            .group_of(channel.entry_id.expect("a reader of the set"));
        let mut pipe = large.pipe;
        // A `try_recv` may have left a read in flight, which was issued without the port.
        pipe.cancel_io();
        pipe.set_port = Some(SetPort(self.iocp.as_raw()));
        let size = usize::try_from(large.size)
            .ok()
            .filter(|&size| size <= MAX_MESSAGE_LEN);
        // A handle that cannot be read, or that is tied to another completion port, is the
        // end of its message only. Joining the port also refuses one that was opened for
        // reads that block.
        let begun = size.ok_or_else(IpcMessage::unreadable).and_then(|size| {
            let key = pipe.handle.as_raw().0 as usize;
            // SAFETY: a call with a handle that this process holds, and the set's port.
            let joined = unsafe {
                CreateIoCompletionPort(pipe.handle.as_raw(), Some(self.iocp.as_raw()), key, 0)
            };
            joined.map_err(|error| refused(&error.into()))?;
            if pipe.read_buf.len() < size {
                read_on(&mut pipe, size).map_err(|error| refused(&error))?;
            }
            Ok(size)
        });
        self.kept.serial += 1;
        let unfinished = Unfinished {
            serial: self.kept.serial,
            stall: Stall::new(group, 0, 0),
            pipe,
            size: begun.as_ref().copied().unwrap_or(0),
            tickets: large.tickets,
            channel,
            waited: false,
            reads: 0,
        };
        match begun {
            Err(message) => self.end(unfinished, Some(message), results),
            Ok(size) if unfinished.pipe.read_buf.len() >= size => {
                self.end(unfinished, None, results)
            },
            Ok(_) => {
                self.kept.unfinished.push(unfinished);
                // What is in the pipe already is taken at once.
                self.read_pipe(self.kept.serial, results);
                self.keep_the_bounds(results);
            },
        }
    }

    /// Take an ended message: give it, or `failed` if it did not arrive, and free its channel.
    /// No read of its pipe is in flight.
    fn end(
        &mut self,
        unfinished: Unfinished,
        failed: Option<IpcMessage>,
        results: &mut Vec<OsIpcSelectionResult>,
    ) {
        let Unfinished {
            mut pipe,
            size,
            mut tickets,
            channel,
            waited,
            ..
        } = unfinished;
        let message = failed.unwrap_or_else(|| {
            let mut data = mem::take(&mut pipe.read_buf);
            data.truncate(size);
            tickets
                .redeem()
                .map_err(WinIpcError::from)
                .and_then(|handles| assemble(handles, data))
                .unwrap_or_else(|error| refused(&error))
        });
        // Closes the pipe, and so ends the `send` of a message that was not read to its end.
        drop(pipe);
        results.push(OsIpcSelectionResult::DataReceived(
            channel.entry_id.expect("a reader of the set"),
            message,
        ));
        self.kept.freed.push(Ready::again(channel, waited));
    }

    /// Read every unfinished message as far as it goes. One that is complete goes into the
    /// results, and its channel is free again.
    pub(super) fn read_unfinished(&mut self, results: &mut Vec<OsIpcSelectionResult>) {
        // By number, not by place: reading one message on may drop others. They are in the
        // order of their numbers.
        let mut last = 0;
        while let Some(serial) = self
            .kept
            .unfinished
            .iter()
            .map(|unfinished| unfinished.serial)
            .find(|&serial| serial > last)
        {
            last = serial;
            self.read_pipe(serial, results);
        }
    }

    /// Read the unfinished message with `serial` until nothing is there or it has ended.
    ///
    /// A read that this call began and that did not fill its room has taken all that was
    /// there: the message is then left until the next call, so that a sender of tiny pieces
    /// costs two reads at a time and no more.
    fn read_pipe(&mut self, serial: u64, results: &mut Vec<OsIpcSelectionResult>) {
        // The read in flight at the start may have ended long ago, with little.
        let mut begun_here = false;
        loop {
            // Looked up each time: keeping the bounds may have dropped this one, or others.
            let Some(index) = self
                .kept
                .unfinished
                .iter()
                .position(|unfinished| unfinished.serial == serial)
            else {
                return;
            };
            let unfinished = &mut self.kept.unfinished[index];
            if unfinished.reads >= self.most_reads {
                // The read in flight may have ended already.
                self.kept.more = true;
                return;
            }
            let Some(result) = unfinished.pipe.conclude_ended_read() else {
                return;
            };
            unfinished.reads += 1;
            #[cfg(test)]
            {
                self.pipe_reads += 1;
            }
            let len = unfinished.pipe.read_buf.len();
            let short = len < unfinished.pipe.read_buf.capacity();
            // A read of nothing is what a sender of this library never writes, and one that
            // writes such pieces without end would keep the set busy.
            let goes_on = result.is_ok() && len > unfinished.stall.bytes;
            unfinished.stall.has(len);
            let size = unfinished.size;
            // What the message ends with here: nothing if all of it has arrived.
            let ended = if !goes_on {
                Some(Some(IpcMessage::unreadable()))
            } else if len >= size {
                Some(None)
            } else {
                read_on(&mut unfinished.pipe, size)
                    .err()
                    .map(|error| Some(refused(&error)))
            };
            if let Some(failed) = ended {
                let unfinished = self.kept.unfinished.remove(index);
                self.end(unfinished, failed, results);
                return;
            }
            // The message has grown, and its group may now hold more than it may.
            self.keep_the_bounds(results);
            if begun_here && short {
                return;
            }
            begun_here = true;
        }
    }

    /// Begin what lies between two waits: each unfinished message may be read anew.
    pub(super) fn new_pass(&mut self) {
        self.kept.more = false;
        for unfinished in &mut self.kept.unfinished {
            unfinished.reads = 0;
        }
    }

    /// Note that the set waits now.
    pub(super) fn about_to_wait(&mut self) {
        for unfinished in &mut self.kept.unfinished {
            unfinished.waited = true;
        }
    }

    /// Drop the messages that have stood still. Call it only after `read_unfinished`.
    pub(super) fn drop_what_stands_still(&mut self, results: &mut Vec<OsIpcSelectionResult>) {
        let now = Instant::now();
        let limit = self.stall_limit;
        let expired: Vec<u64> = self
            .kept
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
            self.give_up(serial, "it stood still", results);
        }
    }

    fn keep_the_bounds(&mut self, results: &mut Vec<OsIpcSelectionResult>) {
        loop {
            let messages: Vec<(u64, &Stall)> = self
                .kept
                .unfinished
                .iter()
                .map(|unfinished| (unfinished.serial, &unfinished.stall))
                .collect();
            let Some(victim) = over_the_bounds(&messages, self.most_bytes) else {
                return;
            };
            self.give_up(victim, "there are too many unfinished messages", results);
        }
    }

    /// Drop the unfinished message with `serial`, if it is still there. Its channel gets one
    /// message that cannot be read, and its sender's `send` fails.
    fn give_up(&mut self, serial: u64, why: &str, results: &mut Vec<OsIpcSelectionResult>) {
        let Some(index) = self
            .kept
            .unfinished
            .iter()
            .position(|unfinished| unfinished.serial == serial)
        else {
            return;
        };
        let mut unfinished = self.kept.unfinished.remove(index);
        if self.kept.drops_written < MOST_DROPS_WRITTEN {
            self.kept.drops_written += 1;
            // Not `eprintln!`, which panics when the write fails: this is the router's thread.
            let _ = writeln!(
                io::stderr(),
                "ipc-channel: a message of group {} was dropped with {} of {} bytes: {why}",
                unfinished.stall.group.id(),
                unfinished.stall.bytes,
                unfinished.size,
            );
        }
        // The kernel writes to the memory of the read until it has ended.
        unfinished.pipe.issue_async_cancel();
        let started = Instant::now();
        while unfinished.pipe.conclude_ended_read().is_none() {
            if started.elapsed() > TIME_TO_CANCEL {
                // So that memory is never freed.
                mem::forget(unfinished.pipe.take());
                break;
            }
            thread::sleep(Duration::from_millis(1));
        }
        self.end(unfinished, Some(IpcMessage::unreadable()), results);
    }

    /// How long a wait of at most `wait` milliseconds may last, so that the set looks at its
    /// unfinished messages in time.
    pub(super) fn wait_time(&self, wait: u32) -> u32 {
        if self.kept.more {
            return 0;
        }
        let now = Instant::now();
        self.kept
            .unfinished
            .iter()
            .filter_map(|unfinished| unfinished.stall.wait(now, self.stall_limit))
            // Rounded up, or the wait would end just before the time.
            .map(|time| u32::try_from(time.as_millis() + 1).unwrap_or(INFINITE - 1))
            .fold(wait, cmp::min)
    }
}
