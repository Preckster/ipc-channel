// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! A message of several fragments as far as it has arrived, and what a receiver set does with
//! one: it keeps it with its channel, reads the other channels meanwhile, and drops it when its
//! sender leaves it standing. Topic `unfinished-message`.
//!
//! The turns of a set are here too: how much it takes from one channel before it goes on to the
//! next. Topic `fair-turn`.

use super::*;
use crate::platform::unfinished::{over_the_bounds, Stall, MOST_IN_A_SET};
use std::collections::VecDeque;
use std::io::Write;

/// The most bytes that a set reads of a message whose first fragment it has just taken, before
/// it looks at anything else.
pub(super) const MOST_AT_FIRST: usize = 4 << 20;

/// The most messages, and the most bytes of them, that a set takes from one channel in one share
/// of a turn. A channel has two shares in a turn at most; what is left comes in the next turn
/// (topic `fair-turn`).
///
/// Each is more than a full socket buffer holds (some hundred of the smallest packets, and about
/// 400 KiB), so what a sender had sent is taken in one share. That keeps the order between
/// channels: see `catch_up`.
pub(super) const MOST_MESSAGES_IN_A_SHARE: usize = 1024;
pub(super) const MOST_BYTES_IN_A_SHARE: usize = 1 << 20;

/// What a channel has given in the share with the number `share`.
#[derive(Default)]
pub(super) struct Taken {
    share: u64,
    messages: usize,
    bytes: usize,
}

/// The most dropped messages of a set that are written to standard error: the lines must not
/// fill a pipe by themselves.
pub(super) const MOST_DROPS_WRITTEN: u32 = 10;

#[derive(Debug)]
pub(super) struct Partial {
    /// What has arrived.
    pub(super) buffer: Vec<u8>,
    /// What the whole message is to have.
    pub(super) total: usize,
    pub(super) channels: Vec<OsOpaqueIpcChannel>,
    pub(super) regions: Vec<OsIpcSharedMemory>,
    /// The channel that the rest comes through.
    pub(super) dedicated: OsIpcReceiver,
}

/// What one read of a fragment gave.
enum Step {
    More,
    Complete,
    /// Nothing is there, and the read was not to wait.
    Empty,
    /// The message cannot be had.
    Broken,
}

impl Partial {
    /// The most bytes of the next fragment.
    fn want(&self) -> usize {
        cmp::min(
            OsIpcSender::fragment_size(*SYSTEM_SENDBUF_SIZE),
            self.total - self.buffer.len(),
        )
    }

    fn read(&mut self, flags: c_int) -> Step {
        let len = self.buffer.len();
        if len == self.total {
            return Step::Complete;
        }
        let want = self.want();
        if self.buffer.capacity() - len < want {
            // Grows with what arrives, not with what the sender says is still to come.
            let new = cmp::min(self.total, cmp::max(len + want, len.saturating_mul(2)));
            if self.buffer.try_reserve_exact(new - len).is_err() {
                return Step::Broken;
            }
        }
        loop {
            // SAFETY: the buffer has room for `want` bytes after `len`, checked above, and
            // the kernel writes no more than it is given; only what it wrote is counted.
            let result = unsafe {
                libc::recv(
                    self.dedicated.fd.get(),
                    self.buffer.as_mut_ptr().add(len) as *mut c_void,
                    want,
                    flags,
                )
            };
            match result.cmp(&0) {
                cmp::Ordering::Greater => {
                    // SAFETY: as above.
                    unsafe { self.buffer.set_len(len + result as usize) };
                    return if self.buffer.len() == self.total {
                        Step::Complete
                    } else {
                        Step::More
                    };
                },
                // The channel is one that the sender made: what is wrong with it, its early end
                // too, is wrong with this message only.
                cmp::Ordering::Equal => return Step::Broken,
                cmp::Ordering::Less => match io::Error::last_os_error().kind() {
                    io::ErrorKind::Interrupted => {},
                    io::ErrorKind::WouldBlock => return Step::Empty,
                    _ => return Step::Broken,
                },
            }
        }
    }

    pub(super) fn message(self) -> IpcMessage {
        IpcMessage::new(self.buffer, self.channels, self.regions)
    }

    /// Wait for the whole message, as a receiver that is read by itself does.
    pub(super) fn read_to_the_end(mut self) -> IpcMessage {
        // All of it at once: there is one such message for each thread that waits.
        if self
            .buffer
            .try_reserve_exact(self.total - self.buffer.len())
            .is_err()
        {
            return IpcMessage::unreadable();
        }
        loop {
            match self.read(0) {
                Step::More => {},
                Step::Complete => return self.message(),
                Step::Empty | Step::Broken => return IpcMessage::unreadable(),
            }
        }
    }
}

/// An unfinished message in a set.
pub(super) struct Unfinished {
    pub(super) partial: Partial,
    pub(super) stall: Stall,
    /// Whether the poll watches its channel.
    watched: bool,
}

/// What a set has still to do in its turn.
enum Work {
    /// Take the next thing from the channel of this token.
    Read(Token),
    /// Put this into the results. It waits until what stands before it in the list is done.
    Give(OsIpcSelectionResult),
}

/// The turn of a set: what it has collected, and what it has still to do. The list is worked
/// off from its front, in a loop: the senders decide how long it gets.
#[derive(Default)]
struct Turn {
    results: Vec<OsIpcSelectionResult>,
    /// The channels whose unfinished message has just ended. They are read before anything
    /// else: what waited behind that message was sent before what the set holds now.
    freed: Vec<Token>,
    work: VecDeque<Work>,
    /// The channels that have used up a share, each with the place in `results` after what it
    /// gave.
    full: Vec<(Token, usize)>,
}

impl Turn {
    fn read_freed_first(&mut self) {
        for token in self.freed.drain(..).rev() {
            self.work.push_front(Work::Read(token));
        }
    }
}

impl OsIpcReceiverSet {
    /// How long the next poll may sleep, at most `limit`.
    pub(super) fn poll_time(&self, limit: Option<Duration>) -> Option<Duration> {
        if self.more {
            return Some(Duration::ZERO);
        }
        let now = Instant::now();
        self.waiting
            .iter()
            .filter_map(|token| {
                let unfinished = self.pollfds.get(token)?.unfinished.as_ref()?;
                unfinished.stall.wait(now, self.stall_limit)
            })
            // Rounded up, or the poll would end just before the time.
            .map(|wait| wait + Duration::from_millis(1))
            .chain(limit)
            .min()
    }

    /// Everything that can be had without waiting, after a poll.
    pub(super) fn turn(&mut self) -> Vec<OsIpcSelectionResult> {
        let mut turn = Turn::default();
        self.more = false;
        // The unfinished messages first: one whose `send` has returned is then complete before
        // anything is read that was sent after it.
        self.share += 1;
        self.read_unfinished(&mut turn);
        turn.read_freed_first();
        // What was left over is older than what the events tell of.
        turn.work.extend(self.left.drain(..).map(Work::Read));
        turn.work
            .extend(self.events.iter().map(|event| Work::Read(event.token())));
        self.work_off(&mut turn);
        self.catch_up(&mut turn);
        // Only now, after everything has been read, is a message known to stand still.
        let now = Instant::now();
        let limit = self.stall_limit;
        for token in self.waiting.clone() {
            let expired = self
                .pollfds
                .get_mut(&token)
                .and_then(|entry| entry.unfinished.as_mut())
                .is_some_and(|unfinished| unfinished.stall.expired(now, limit));
            if expired {
                self.give_up(token, "it stood still", &mut turn);
            }
        }
        turn.read_freed_first();
        self.work_off(&mut turn);
        // No new event need tell of what these still have.
        self.left = turn.full.into_iter().map(|(token, _)| token).collect();
        self.more |= !self.left.is_empty();
        turn.results
    }

    /// A second share for each channel that used up its first. A message of another channel that
    /// was taken meanwhile may have been sent after one that still waited here; that one was then
    /// in the socket's buffer, and a share takes all of that. What it gives goes to where the
    /// channel's first share ended, so before what was taken from the channels after it.
    fn catch_up(&mut self, turn: &mut Turn) {
        self.share += 1;
        let mut added = 0;
        for (token, place) in std::mem::take(&mut turn.full) {
            let after = turn.results.split_off(place + added);
            let before = turn.results.len();
            turn.work.push_back(Work::Read(token));
            self.work_off(turn);
            added += turn.results.len() - before;
            turn.results.extend(after);
        }
    }

    fn work_off(&mut self, turn: &mut Turn) {
        while let Some(work) = turn.work.pop_front() {
            match work {
                Work::Read(token) => self.read_next(token, turn),
                Work::Give(result) => turn.results.push(result),
            }
        }
    }

    /// Read every unfinished message as far as it goes. One that is complete goes into the
    /// results, and its channel is free again.
    fn read_unfinished(&mut self, turn: &mut Turn) {
        for token in self.waiting.clone() {
            if let Some(message) = self.advance(token, usize::MAX, turn) {
                self.deliver(token, message, turn);
                turn.freed.push(token);
            }
        }
    }

    /// Read the unfinished message of `token` until nothing is there, it has ended, or `most`
    /// bytes have been read. Gives the message if it has ended.
    fn advance(&mut self, token: Token, most: usize, turn: &mut Turn) -> Option<IpcMessage> {
        let unfinished = self
            .pollfds
            .get_mut(&token)
            .and_then(|entry| entry.unfinished.as_mut())?;
        let start = unfinished.partial.buffer.len();
        let mut reads = 0;
        let step = loop {
            let step = unfinished.partial.read(libc::MSG_DONTWAIT);
            unfinished.stall.has(unfinished.partial.buffer.len());
            reads += 1;
            match step {
                Step::More
                    if reads < self.most_reads
                        && unfinished.partial.buffer.len() - start < most => {},
                _ => break step,
            }
        };
        match step {
            Step::Complete => Some(self.take_unfinished(token).partial.message()),
            Step::Broken => {
                self.take_unfinished(token);
                Some(IpcMessage::unreadable())
            },
            Step::More | Step::Empty => {
                if matches!(step, Step::More) {
                    // No new event will tell of what is left.
                    self.more = true;
                }
                if !unfinished.watched {
                    let fd = unfinished.partial.dedicated.fd.get();
                    if self
                        .poll
                        .registry()
                        .register(&mut SourceFd(&fd), Token(fd as usize), Interest::READABLE)
                        .is_err()
                    {
                        self.give_up(token, "it cannot be watched", turn);
                        return None;
                    }
                    unfinished.watched = true;
                }
                self.keep_the_bounds(turn);
                None
            },
        }
    }

    /// Take the next thing from the channel of `token`, if there is one and no unfinished
    /// message stands before it. Before it is given out, every unfinished message is read on:
    /// what was sent before it, on another channel, comes first.
    fn read_next(&mut self, token: Token, turn: &mut Turn) {
        // Not there: the event of a dedicated channel, or of one that has ended.
        let Some(entry) = self.pollfds.get(&token) else {
            return;
        };
        // Nothing behind an unfinished message can be read: the order of a channel.
        if entry.unfinished.is_some() {
            return;
        }
        let taken = &entry.taken;
        if taken.share == self.share
            && (taken.messages >= self.share_messages || taken.bytes >= self.share_bytes)
        {
            if turn.full.iter().all(|&(full, _)| full != token) {
                turn.full.push((token, turn.results.len()));
            }
            return;
        }
        let (fd, id) = (entry.fd, entry.id);
        let result = match recv_first(fd, BlockingMode::Nonblocking) {
            Ok(First::Whole(message)) => OsIpcSelectionResult::DataReceived(id, message),
            Ok(First::Part(partial)) => {
                self.park(token, partial);
                let Some(message) = self.advance(token, self.most_at_first, turn) else {
                    // The bounds may have dropped messages.
                    turn.read_freed_first();
                    return;
                };
                OsIpcSelectionResult::DataReceived(id, message)
            },
            // We tried to read another message from the file descriptor and it would have
            // blocked, so we have exhausted all of the data pending to read.
            Err(UnixError::Errno(code)) if code == EWOULDBLOCK => return,
            // Closed, or a descriptor that cannot be read at all: it is whatever its sender
            // put into a message, and only its own place in the set ends.
            Err(_) => {
                self.pollfds.remove(&token);
                self.poll.registry().deregister(&mut SourceFd(&fd)).unwrap();
                unsafe {
                    libc::close(fd);
                }
                OsIpcSelectionResult::ChannelClosed(id)
            },
        };
        if let OsIpcSelectionResult::DataReceived(_, ref message) = result {
            self.count(token, message.data.len());
        }
        // In the order in which they are done: the channels that the next line frees, then
        // this result, then what else its channel has.
        turn.work.push_front(Work::Read(token));
        turn.work.push_front(Work::Give(result));
        self.read_unfinished(turn);
        turn.read_freed_first();
    }

    /// One message of `bytes` bytes counts against the share of the channel of `token`.
    fn count(&mut self, token: Token, bytes: usize) {
        let share = self.share;
        let Some(entry) = self.pollfds.get_mut(&token) else {
            return;
        };
        let taken = &mut entry.taken;
        if taken.share != share {
            *taken = Taken {
                share,
                ..Taken::default()
            };
        }
        taken.messages += 1;
        taken.bytes = taken.bytes.saturating_add(bytes);
    }

    fn deliver(&mut self, token: Token, message: IpcMessage, turn: &mut Turn) {
        let id = self.pollfds[&token].id;
        turn.results
            .push(OsIpcSelectionResult::DataReceived(id, message));
    }

    fn park(&mut self, token: Token, partial: Partial) {
        let entry = self.pollfds.get_mut(&token).unwrap();
        let descriptors = partial.channels.len() + partial.regions.len() + 1;
        let stall = Stall::new(entry.group, descriptors, partial.buffer.len());
        entry.unfinished = Some(Box::new(Unfinished {
            partial,
            stall,
            watched: false,
        }));
        self.waiting.push(token);
    }

    fn take_unfinished(&mut self, token: Token) -> Box<Unfinished> {
        self.waiting.retain(|&waiting| waiting != token);
        let unfinished = self
            .pollfds
            .get_mut(&token)
            .and_then(|entry| entry.unfinished.take())
            .expect("an unfinished message");
        if unfinished.watched {
            // Before it is closed: its sender may hold the same socket open.
            let fd = unfinished.partial.dedicated.fd.get();
            let _ = self.poll.registry().deregister(&mut SourceFd(&fd));
        }
        unfinished
    }

    /// Drop the unfinished message of `token`. Its channel gets one message that cannot be
    /// read, and its sender finds nobody who receives the rest.
    fn give_up(&mut self, token: Token, why: &str, turn: &mut Turn) {
        let unfinished = self.take_unfinished(token);
        if self.drops_written < MOST_DROPS_WRITTEN {
            self.drops_written += 1;
            // Not `eprintln!`, which panics when the write fails: this is the router's thread.
            let _ = writeln!(
                io::stderr(),
                "ipc-channel: a message of group {} was dropped with {} of {} bytes: {why}",
                unfinished.stall.group.id(),
                unfinished.partial.buffer.len(),
                unfinished.partial.total,
            );
        }
        drop(unfinished);
        self.deliver(token, IpcMessage::unreadable(), turn);
        turn.freed.push(token);
    }

    fn keep_the_bounds(&mut self, turn: &mut Turn) {
        loop {
            let messages: Vec<(Token, &Stall)> = self
                .waiting
                .iter()
                .filter_map(|&token| {
                    let unfinished = self.pollfds.get(&token)?.unfinished.as_ref()?;
                    Some((token, &unfinished.stall))
                })
                .collect();
            debug_assert!(messages.len() <= MOST_IN_A_SET + 1);
            let Some(victim) = over_the_bounds(&messages) else {
                return;
            };
            self.give_up(victim, "there are too many unfinished messages", turn);
        }
    }
}
