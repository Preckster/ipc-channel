// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! What a first process sends through a channel that a child reads. Topic `channel-ends`.
//!
//! A write to a pipe waits while the pipe is full, and the threads of a first process serve all
//! its children. So `send` puts such a message into the queue of its channel and returns; a
//! thread that lives while the queue has something writes the messages, in order.
//!
//! A thread that serves one child only may wait for it, and may need to know that a message was
//! not written: after [`let_sends_of_this_thread_wait`] its `send` returns when the message is
//! written, or with the error of the write. It writes by itself while its channel has nothing
//! queued, and otherwise waits for its turn in the queue.
//!
//! What a child has not taken is bounded for each child: [`MOST_WRITERS_FOR_A_CHILD`] channels
//! with a message waiting, and [`MOST_BYTES_FOR_A_CHILD`] bytes. Beyond either, `send` returns
//! `ERROR_NOT_ENOUGH_QUOTA`. When the child ends, the pipes break and the threads end.

use std::cell::Cell;
use std::collections::VecDeque;
use std::sync::{mpsc, Arc, Mutex, MutexGuard};
use std::thread;

use windows::core::Error as WinError;
use windows::Win32::Foundation::{ERROR_NOT_ENOUGH_MEMORY, ERROR_NOT_ENOUGH_QUOTA};

use super::broker::Ticket;
use super::{large_send, write_buf, AtomicMode, OsIpcSender};

/// The most channels of one child that may have a message waiting at once.
pub(super) const MOST_WRITERS_FOR_A_CHILD: usize = 256;

/// The most bytes that may wait to be written for one child. One message alone always goes.
pub(super) const MOST_BYTES_FOR_A_CHILD: usize = 512 * 1024 * 1024;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

thread_local! {
    static MAY_WAIT: Cell<bool> = const { Cell::new(false) };
}

/// From now on a `send` of this thread waits until its message is written, and returns the
/// error of the write. Only for a thread of a first process that serves one child, so that a
/// child that does not read holds up nobody else.
pub fn let_sends_of_this_thread_wait() {
    MAY_WAIT.set(true);
}

pub(super) fn may_wait() -> bool {
    MAY_WAIT.get()
}

/// What waits to be written for one child, over all its channels.
#[derive(Debug, Default)]
pub(super) struct Load {
    pub(super) writers: usize,
    pub(super) bytes: usize,
}

/// The queue of one channel. All sending ends of it that this process has for one child share
/// it, which keeps their order.
#[derive(Debug, Default)]
pub(super) struct Outbox {
    queue: Mutex<Queue>,
}

impl Outbox {
    /// Whether nothing is queued and nothing is being written.
    pub(super) fn is_idle(&self) -> bool {
        !lock(&self.queue).writing
    }
}

#[derive(Debug, Default)]
struct Queue {
    letters: VecDeque<Letter>,
    /// Whether a thread writes what is here.
    writing: bool,
}

/// A message that is ready to be written.
#[derive(Debug)]
pub(super) struct Letter {
    /// A copy of the sending end, so that the channel stays open until the message is written.
    pub(super) through: OsIpcSender,
    pub(super) message: Vec<u8>,
    /// The channel and the data of a large message.
    pub(super) large: Option<(OsIpcSender, Vec<u8>)>,
    pub(super) tickets: Vec<Ticket>,
    /// Where a thread that waits hears what became of the write.
    pub(super) reply: Option<mpsc::Sender<Result<(), WinError>>>,
}

impl Letter {
    fn len(&self) -> usize {
        self.message.len() + self.large.as_ref().map_or(0, |(_, data)| data.len())
    }

    fn write(&self) -> Result<(), WinError> {
        write_buf(&self.through.handle, &self.message, AtomicMode::Atomic)
            .map_err(|error| large_send::take_back(&self.tickets, error))?;
        if let Some((large, data)) = &self.large {
            large_send::write(&self.through, large, data, &self.tickets)?;
        }
        Ok(())
    }
}

/// Queue `letter`, or take back its handles and return an error if the child has too much
/// waiting or nobody will read it.
pub(super) fn post(
    outbox: Arc<Outbox>,
    load: Arc<Mutex<Load>>,
    letter: Letter,
) -> Result<(), WinError> {
    let refused = |letter: &Letter, error| Err(large_send::take_back(&letter.tickets, error));
    if let Some(error) = large_send::receiver_is_gone(&letter.through.handle) {
        return refused(&letter, error);
    }
    let mut queue = lock(&outbox.queue);
    {
        let mut load = lock(&load);
        let too_many_bytes = load.bytes != 0 && load.bytes + letter.len() > MOST_BYTES_FOR_A_CHILD;
        let too_many_writers = !queue.writing && load.writers >= MOST_WRITERS_FOR_A_CHILD;
        if too_many_bytes || too_many_writers {
            let error = WinError::new(
                ERROR_NOT_ENOUGH_QUOTA.to_hresult(),
                "the child has not taken what was sent to it",
            );
            return refused(&letter, error);
        }
        load.bytes += letter.len();
        if !queue.writing {
            load.writers += 1;
        }
    }
    queue.letters.push_back(letter);
    if queue.writing {
        return Ok(());
    }
    let (its_outbox, its_load) = (Arc::clone(&outbox), Arc::clone(&load));
    let started = thread::Builder::new()
        .name("ipc-write".into())
        .stack_size(128 * 1024)
        .spawn(move || write_all(&its_outbox, &its_load));
    if started.is_err() {
        let letter = queue.letters.pop_back().expect("the letter just put there");
        let mut load = lock(&load);
        load.bytes -= letter.len();
        load.writers -= 1;
        let error = WinError::new(
            ERROR_NOT_ENOUGH_MEMORY.to_hresult(),
            "no thread to write a message",
        );
        return refused(&letter, error);
    }
    queue.writing = true;
    Ok(())
}

fn write_all(outbox: &Outbox, load: &Mutex<Load>) {
    loop {
        let letter = {
            let mut queue = lock(&outbox.queue);
            match queue.letters.pop_front() {
                Some(letter) => letter,
                None => {
                    queue.writing = false;
                    lock(load).writers -= 1;
                    return;
                },
            }
        };
        // A message that cannot be written is lost, and its handles are taken back. Unless a
        // thread waits for it, nobody hears of it; if the receiver is gone, the next `send`
        // says so.
        let result = letter.write();
        lock(load).bytes -= letter.len();
        if let Some(reply) = &letter.reply {
            let _ = reply.send(result);
        }
    }
}
