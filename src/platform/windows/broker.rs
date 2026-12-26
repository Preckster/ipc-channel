// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! How a handle gets from one process to another without either process holding a handle to
//! the other.
//!
//! A channel or a piece of shared memory inside a message is a handle, and a handle means
//! something only in the process that holds it. ipc-channel 0.23.1 solved that from the sender's
//! side: the sender opened the process that had made the pipe with `PROCESS_DUP_HANDLE`, copied
//! its handle into it, and wrote the copy's number into the message; a receiver in another
//! process opened that process again and copied the handle out. So every process that sent or
//! received a handle had to be able to open another one with a right that amounts to full
//! control of it. A process that is locked down must not have that right over anything.
//!
//! Here no process opens another. A message carries **tickets**, not handle numbers:
//!
//! * One process is **the first process**. It keeps a table from tickets to handles. A process
//!   that nobody has told otherwise is its own first process, which is all that a program with
//!   one process needs.
//! * A **child** is a process that the first process started and gave one end of a control pipe
//!   ([`ChildLink`]), which the child passed to [`enter_child`] before it did anything else. The
//!   first process holds the child's process handle, from having started it.
//! * To send handles, a process **deposits** them. The first process puts them into its table.
//!   A child asks over its control pipe; the first process copies the handles out of the child
//!   into its table, and the child then closes its own. Either way the answer is one ticket for
//!   each handle, and the tickets travel in the message.
//! * To receive, a process **redeems** the tickets of the message. The first process takes the
//!   handles out of its table. A child asks over its control pipe; the first process moves the
//!   handles into the child and answers with their numbers there.
//!
//! A ticket is 122 random bits from the system's generator. It can be redeemed once, by whoever
//! received the message, in whichever process the receiving end of the channel is by then: a
//! message that waits in a pipe while its receiver moves to another process keeps its meaning,
//! which a handle number did not. Only the first process ever calls `DuplicateHandle` across
//! processes, with the handles it got when it started its children, and nothing in this crate
//! calls `OpenProcess`.
//!
//! A child also asks the first process for every **channel** that it wants. ipc-channel makes a
//! channel by making a pipe with a name and opening it by that name, and a process that is
//! locked down may do neither. So a child asks over its control pipe; the first process makes
//! the pipe, moves both of its ends into the child, and keeps neither. See
//! `channel_from_the_first_process`.
//!
//! What this costs: one exchange on the control pipe for each message with handles that a child
//! sends, one for each that it receives, and one for each channel that it makes; nothing but a
//! table look-up in the first process.
//!
//! What it does not do:
//!
//! * A handle whose message is never received stays in the table: one that a child deposited, or
//!   that the first process sent to a child, until [`GRACE_AFTER_A_CHILD`] after that child has
//!   ended, and one that the first process sent to itself until the first process ends. A
//!   sending end among them keeps its channel open for as long. (In 0.23.1 such handles stayed
//!   in the process that had made the pipe.) A message that could not be sent is not one of
//!   these: its sender takes its handles back, and so does the sender of a large message that
//!   finds its receiver gone while it waits (see `large_send`).
//! * The first process does not look at what kind of object a child deposits. So it closes each
//!   on another thread, unless it knows that closing it cannot wait (see `close`). It does count
//!   them: it holds at most [`MOST_IN_TRANSIT_FOR_A_CHILD`] at once that one child has deposited
//!   and nobody has redeemed, and a deposit that would pass that is refused whole. How much
//!   memory is behind them it does not know.
//! * What the first process sends to one child is counted too, in handles
//!   ([`MOST_IN_TRANSIT_TO_A_CHILD`]) and in bytes of shared memory
//!   ([`MOST_SHARED_IN_TRANSIT_TO_A_CHILD`]). `End` says how it knows the child.
//! * Two processes that are not a first process and its child cannot pass handles to each other:
//!   the tickets of one mean nothing to the other, and the receiver gets an error.
//! * Nothing limits how many channels a child asks for, beyond how many it may ask for at once.
//!   Both ends of each go into the child, so the handles are the child's own; the pipes are
//!   objects that the first process made.
//! * A child that makes a one-shot server, or a control pipe for a child of its own, still makes
//!   a pipe with a name. Only a channel is asked for.

use std::collections::HashMap;
use std::os::windows::io::{
    AsRawHandle, BorrowedHandle, FromRawHandle, IntoRawHandle, OwnedHandle, RawHandle,
};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, OnceLock, Weak};
use std::thread::{self, JoinHandle};
use std::time::Duration;
use std::{io, mem};

use uuid::Uuid;
use windows::core::{Error as WinError, PCSTR};
use windows::Wdk::Storage::FileSystem::{NtQueryInformationFile, FILE_INFORMATION_CLASS};
use windows::Win32::Foundation::{
    DuplicateHandle, DUPLICATE_HANDLE_OPTIONS, DUPLICATE_SAME_ACCESS, ERROR_BAD_LENGTH,
    ERROR_BROKEN_PIPE, ERROR_INVALID_DATA, ERROR_INVALID_HANDLE, ERROR_IO_INCOMPLETE,
    ERROR_IO_PENDING, ERROR_NOT_ENOUGH_QUOTA, ERROR_NOT_FOUND, HANDLE, INVALID_HANDLE_VALUE,
    STATUS_OBJECT_TYPE_MISMATCH, WAIT_OBJECT_0, WIN32_ERROR,
};
use windows::Win32::Storage::FileSystem::{
    CreateFileA, FileNameInfo, GetFileInformationByHandleEx, GetFileType, ReadFile, WriteFile,
    FILE_FLAG_FIRST_PIPE_INSTANCE,
    FILE_FLAG_OVERLAPPED, FILE_GENERIC_READ, FILE_GENERIC_WRITE, FILE_SHARE_MODE, FILE_TYPE_PIPE,
    OPEN_EXISTING, PIPE_ACCESS_DUPLEX,
};
use windows::Win32::System::Pipes::{
    CreateNamedPipeA, DisconnectNamedPipe, GetNamedPipeInfo, NAMED_PIPE_MODE, PIPE_READMODE_BYTE,
    PIPE_REJECT_REMOTE_CLIENTS, PIPE_SERVER_END, PIPE_TYPE_BYTE, PIPE_TYPE_MESSAGE,
};
use windows::Win32::System::Threading::{
    CreateEventA, WaitForSingleObject, INFINITE, PROCESS_ACCESS_RIGHTS, PROCESS_DUP_HANDLE,
    PROCESS_SYNCHRONIZE,
};
use windows::Win32::System::IO::{GetOverlappedResult, IO_STATUS_BLOCK, OVERLAPPED};

pub use super::large_send::{
    large_send_limit, set_large_send_limit, CHECK_EVERY as LARGE_SEND_CHECK_EVERY,
    TIMED_OUT as LARGE_SEND_TIMED_OUT,
};
pub use super::outbox::let_sends_of_this_thread_wait;
use super::outbox::{Load, Outbox};
use super::{
    dup_handle, large_send, make_pipe_id, make_pipe_name, move_handle_to_process, OsIpcReceiver,
    OsIpcSender, WinHandle, CURRENT_PROCESS_HANDLE,
};

/// What stands for a handle while it is in a message.
pub(super) type Ticket = [u8; 16];

/// A ticket for the place of one that is not known yet, when only the size of a message matters.
pub(super) const NO_TICKET: Ticket = [0; 16];

/// One handle that a message takes with it.
pub(super) enum Transfer<'a> {
    /// The handle goes with the message: a sending end.
    Move(WinHandle),
    /// As `Move`, for a receiving end. A child says so to the first process, which then finds
    /// out whether it can be read without waiting (topic `discard`).
    Receiver(WinHandle),
    /// The sender keeps its handle and the receiver gets one of its own: shared memory, and how
    /// many bytes of it there are.
    Copy(&'a WinHandle, u64),
}

impl Transfer<'_> {
    fn handle(&self) -> &WinHandle {
        match self {
            Transfer::Move(handle) | Transfer::Receiver(handle) => handle,
            Transfer::Copy(handle, _) => handle,
        }
    }

    fn shared_bytes(&self) -> u64 {
        match self {
            Transfer::Move(_) | Transfer::Receiver(_) => 0,
            Transfer::Copy(_, bytes) => *bytes,
        }
    }
}

/// The most handles that the first process holds at once that one child has deposited and nobody
/// has redeemed. Beyond it a deposit of the child is refused with `ERROR_NOT_ENOUGH_QUOTA`, so
/// the `send` that made it fails in the child, and nothing of it is kept.
///
/// A handle is in the table from before its message is written until the message is read, so a
/// receiver that takes one message at a time does not bound them, as it does where a handle that
/// has not been read is the kernel's: a child could fill the pipes with messages, or deposit and
/// send nothing. The bound is as large as one message may need ([`MAX_HANDLES`]). A handle whose
/// message is lost, because its receiver ended without reading it, counts for as long as it
/// stays in the table: until [`GRACE_AFTER_A_CHILD`] after the child that deposited it has ended.
///
/// So a receiver that reads messages and does not redeem their tickets uses up the places of the
/// sender. A child must therefore not receive handles directly from a child that serves others
/// too, or it could stop that child from sending handles to anyone.
pub const MOST_IN_TRANSIT_FOR_A_CHILD: usize = MAX_HANDLES;

/// The most handles that the first process holds at once that it has itself sent to one child and
/// the child has not redeemed. Beyond it the `send` fails with `ERROR_NOT_ENOUGH_QUOTA`, and
/// nothing of the message is kept.
///
/// Such a handle lies in the first process until the child asks for it, and a child that has been
/// taken over can read its messages and ask for nothing. Sent to a child is what goes through a
/// sending end that the child gave this process, or through a channel whose receiving end this
/// process gave the child.
pub const MOST_IN_TRANSIT_TO_A_CHILD: usize = MAX_HANDLES;

/// The most bytes of shared memory behind those handles. The memory lives for as long as the
/// first process holds a handle to it, so without this bound the number of handles would let a
/// child keep any amount of it.
///
/// A message is refused if it would pass the bound, unless no shared memory waits for the child:
/// one large region alone always goes through, up to what one message may bring.
pub const MOST_SHARED_IN_TRANSIT_TO_A_CHILD: u64 = 512 * 1024 * 1024;

/// How long the handles that a child deposited can still be redeemed after the child has ended:
/// for the messages that it sent just before. Then the first process closes those that are left,
/// and those that it had sent to the child. Otherwise each child that ends could leave
/// [`MOST_IN_TRANSIT_FOR_A_CHILD`] handles behind, and the next one would begin at none.
pub const GRACE_AFTER_A_CHILD: Duration = Duration::from_secs(if cfg!(test) { 3 } else { 30 });

/// What the first process holds in its table for one child, in both directions.
#[derive(Debug, Default)]
struct Account {
    /// How many handles the child has deposited that are still there.
    from_child: AtomicUsize,
    /// What the first process has sent to the child that is still there.
    to_child: Mutex<Waiting>,
    /// Set when the child has ended and what was left has been closed. From then on nothing is
    /// deposited for the child. Only read and written with the lock on the table.
    closed: AtomicBool,
    /// What waits to be written for the child (see `outbox`).
    load: Arc<Mutex<Load>>,
    /// The queues of the channels that the child reads, by the name of the pipe: each sending
    /// end that came apart, in a message of its own, is a handle and an `End` of its own.
    outboxes: Mutex<HashMap<Vec<u16>, Weak<Outbox>>>,
}

impl Account {
    fn outbox_of(&self, channel: &WinHandle) -> Arc<Outbox> {
        let Some(name) = name_of(channel) else {
            return Arc::default();
        };
        let mut outboxes = self
            .outboxes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(outbox) = outboxes.get(&name).and_then(Weak::upgrade) {
            return outbox;
        }
        // Now and then: what nothing uses any more goes.
        if outboxes.len().is_power_of_two() {
            outboxes.retain(|_, outbox| outbox.strong_count() != 0);
        }
        let outbox = Arc::default();
        outboxes.insert(name, Arc::downgrade(&outbox));
        outbox
    }
}

/// The name of the pipe that `handle` is an end of. Both ends have the same one. Only asked
/// about an end of a channel, which is opened for overlapped use: the question does not wait.
fn name_of(handle: &WinHandle) -> Option<Vec<u16>> {
    // A `FILE_NAME_INFO`: the length of the name in bytes, then the name.
    let mut info = [0u32; 140];
    unsafe {
        GetFileInformationByHandleEx(
            handle.as_raw(),
            FileNameInfo,
            info.as_mut_ptr().cast(),
            mem::size_of_val(&info) as u32,
        )
    }
    .ok()?;
    let units = info[0] as usize / 2;
    let name = info[1..].iter().flat_map(|&pair| {
        let bytes = pair.to_ne_bytes();
        [
            u16::from_ne_bytes([bytes[0], bytes[1]]),
            u16::from_ne_bytes([bytes[2], bytes[3]]),
        ]
    });
    Some(name.take(units).collect())
}

#[derive(Debug, Default)]
struct Waiting {
    handles: usize,
    shared_bytes: u64,
}

impl Account {
    fn to_child(&self) -> MutexGuard<'_, Waiting> {
        self.to_child
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// The place of one handle among those that the table may hold for a child, given back when this
/// is dropped.
struct Place {
    account: Arc<Account>,
    way: Way,
}

enum Way {
    FromChild,
    ToChild { shared_bytes: u64 },
}

impl Drop for Place {
    fn drop(&mut self) {
        match self.way {
            Way::FromChild => {
                self.account.from_child.fetch_sub(1, Ordering::SeqCst);
            },
            Way::ToChild { shared_bytes } => {
                let mut waiting = self.account.to_child();
                waiting.handles -= 1;
                waiting.shared_bytes -= shared_bytes;
            },
        }
    }
}

/// `count` places for handles that a child deposits, or an error if it may not have so many.
/// Only the thread that serves the child takes places for it, so none are taken in between.
fn take_places(account: &Arc<Account>, count: usize) -> Result<Vec<Place>, WinError> {
    let taken = &account.from_child;
    if taken.load(Ordering::SeqCst).saturating_add(count) > MOST_IN_TRANSIT_FOR_A_CHILD {
        return Err(error(
            ERROR_NOT_ENOUGH_QUOTA,
            "the child has too many handles on their way",
        ));
    }
    taken.fetch_add(count, Ordering::SeqCst);
    Ok((0..count)
        .map(|_| Place {
            account: Arc::clone(account),
            way: Way::FromChild,
        })
        .collect())
}

/// A place for each handle of a message to a child, given how many bytes of shared memory are
/// behind each, or an error if so much may not wait for the child. Any thread may send to it.
fn take_places_to_child(
    account: &Arc<Account>,
    shared_bytes: &[u64],
) -> Result<Vec<Place>, WinError> {
    let of_the_message = shared_bytes
        .iter()
        .fold(0u64, |sum, &bytes| sum.saturating_add(bytes));
    let mut waiting = account.to_child();
    let handles = waiting.handles.saturating_add(shared_bytes.len());
    let bytes = waiting.shared_bytes.saturating_add(of_the_message);
    let too_much_memory = of_the_message != 0
        && waiting.shared_bytes != 0
        && bytes > MOST_SHARED_IN_TRANSIT_TO_A_CHILD;
    if handles > MOST_IN_TRANSIT_TO_A_CHILD || too_much_memory {
        return Err(error(
            ERROR_NOT_ENOUGH_QUOTA,
            "the child has not taken the handles of too many messages",
        ));
    }
    waiting.handles = handles;
    waiting.shared_bytes = bytes;
    Ok(shared_bytes
        .iter()
        .map(|&shared_bytes| Place {
            account: Arc::clone(account),
            way: Way::ToChild { shared_bytes },
        })
        .collect())
}

/// What a first process knows about an end of a channel that it holds: which child is on the
/// account for what this process sends through the channel. A copy of the end knows it too.
///
/// * **A child gave this process the sending end** (or any other handle): that child. It named
///   the place where the messages go, whoever reads there.
/// * **This process made the channel:** the child that got its receiving end, from the moment
///   that end is on its way there. Until then nobody: what is sent earlier is not counted, but
///   it is closed with the rest when that child has ended. (It is no more than the messages
///   that fit into the buffer of the pipe.) An end that a child inherits is named with
///   [`ChildLink::reads_from`].
///
/// The first child counts. When it passes a receiving end on to another child, what is sent stays
/// on its account, and is closed when it ends.
#[derive(Clone, Debug)]
pub(super) struct End {
    reader: Arc<OnceLock<Arc<Account>>>,
    /// Whether this is the receiving end, which takes the messages with it when it moves.
    receiving: bool,
    /// The queue of what the first process sends through this end and its copies, found at
    /// the first such send. It is one for the channel (see `Account::outboxes`).
    outbox: Arc<OnceLock<Arc<Outbox>>>,
}

impl End {
    /// Where `send` puts a message instead of writing it: in a first process, if a child
    /// reads the channel.
    pub(super) fn write_later(
        &self,
        channel: &WinHandle,
    ) -> Option<(Arc<Outbox>, Arc<Mutex<Load>>)> {
        let child = self.reader.get().filter(|_| !is_child())?;
        let outbox = self.outbox.get_or_init(|| child.outbox_of(channel));
        Some((Arc::clone(outbox), Arc::clone(&child.load)))
    }

    fn given_by(child: &Arc<Account>) -> End {
        End {
            reader: Arc::new(OnceLock::from(Arc::clone(child))),
            receiving: false,
            outbox: Arc::default(),
        }
    }

    fn moves_to(&self, child: &Arc<Account>) {
        if self.receiving {
            let _ = self.reader.set(Arc::clone(child));
        }
    }
}

/// Let the two ends of a channel that this process has made know of each other: see [`End`].
pub(super) fn know_both_ends(sending: &mut WinHandle, receiving: &mut WinHandle) {
    let reader = Arc::new(OnceLock::new());
    sending.end = Some(End {
        reader: Arc::clone(&reader),
        receiving: false,
        outbox: Arc::default(),
    });
    receiving.end = Some(End {
        reader,
        receiving: true,
        outbox: Arc::default(),
    });
}

/// A handle in the table.
struct Deposited {
    handle: WinHandle,
    /// Given back when the entry is dropped. There is none for what this process sends to itself.
    place: Option<Place>,
    /// The sending end that the message goes through, if this process sends it.
    through: Option<End>,
}

impl Deposited {
    /// Whether this is on the account of `child`: from it, or on its way to it.
    fn is_of(&self, child: &Arc<Account>) -> bool {
        let reader = self.through.as_ref().and_then(|end| end.reader.get());
        let place = self.place.as_ref().map(|place| &place.account);
        [reader, place]
            .into_iter()
            .flatten()
            .any(|account| Arc::ptr_eq(account, child))
    }
}

/// The handles that the first process holds for messages that are on their way.
static TABLE: LazyLock<Mutex<HashMap<Ticket, Deposited>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Set once this process has put a handle into its own table, which only a first process does.
static USED_OWN_TABLE: AtomicBool = AtomicBool::new(false);

/// The control pipe of a child. Not set in a first process.
static CONTROL: OnceLock<Mutex<ControlPipe>> = OnceLock::new();

/// The most handles in one request. A message's tickets must fit into one write to a pipe
/// (`PIPE_BUFFER_SIZE`), which is fewer than this.
const MAX_HANDLES: usize = 8192;

/// The largest request or answer on a control pipe, in bytes.
const MAX_FRAME: usize = 8 + MAX_HANDLES * mem::size_of::<Ticket>();

/// The size asked for the buffers of a control pipe.
const CONTROL_BUFFER_SIZE: u32 = 64 * 1024;

/// How an invalid handle is written on the control pipe. ipc-channel lets an end that has been
/// used up travel as `INVALID_HANDLE_VALUE`, and it arrives as that. It is never passed to
/// `DuplicateHandle`, which would read it as "the process itself".
const NO_HANDLE: u64 = u64::MAX;

/// Set in the number of a handle that a child deposits as a receiving end. No handle's number
/// has this bit (see [`is_plausible_handle`]).
const RECEIVING_END: u64 = 1 << 63;

/// The class of `NtQueryInformationFile` that gives the mode a file was opened in.
const FILE_MODE_INFORMATION: FILE_INFORMATION_CLASS = FILE_INFORMATION_CLASS(16);

/// `FILE_SYNCHRONOUS_IO_ALERT` and `FILE_SYNCHRONOUS_IO_NONALERT`.
const SYNCHRONOUS_MODES: u32 = 0x10 | 0x20;

const OP_DEPOSIT: u8 = 1;
const OP_REDEEM: u8 = 2;
const OP_CHANNELS: u8 = 3;

/// The kinds of channel that a child asks for, one byte for each channel of a request: the
/// channel of `ipc::channel()`, and the channel for the data of one large message, whose
/// sending end is opened for writes that can be given up (see `large_send`).
const CHANNEL_PLAIN: u8 = 0;
const CHANNEL_FOR_A_LARGE_MESSAGE: u8 = 1;

/// The most channels in one request. A child asks for one at a time; the number is here so
/// that a request cannot ask for more than this.
const MAX_CHANNELS_AT_ONCE: usize = 64;

/// Channels that this process made itself: a pipe with a name, opened by that name.
static MADE_HERE: AtomicU64 = AtomicU64::new(0);

/// Channels that this process, a child, asked the first process for.
static ASKED_FOR: AtomicU64 = AtomicU64::new(0);

/// Channels that this process, a first process, made for its children and moved into them.
static MADE_FOR_CHILDREN: AtomicU64 = AtomicU64::new(0);
const ANSWER_DONE: u8 = 0;
const ANSWER_FAILED: u8 = 1;

fn error(code: WIN32_ERROR, what: &'static str) -> WinError {
    WinError::new(code.to_hresult(), what)
}

fn new_ticket() -> Ticket {
    Uuid::new_v4().into_bytes()
}

fn handle_to_number(handle: &WinHandle) -> u64 {
    if handle.is_valid() {
        handle.as_raw().0 as usize as u64
    } else {
        NO_HANDLE
    }
}

fn handle_from_number(number: u64) -> WinHandle {
    if number == NO_HANDLE {
        WinHandle::invalid()
    } else {
        WinHandle::new(HANDLE(number as usize as _))
    }
}

/// Whether a number that a child sent can be one of its handles. Windows' handles are small
/// positive numbers. The numbers below zero are what Windows reads as "the process itself" or
/// "the thread itself", and those must not be copied out of a child as if they were pipes.
fn is_plausible_handle(number: u64) -> bool {
    number != 0 && number <= i32::MAX as u64
}

/// Look at what a child has handed over, before the first process uses or keeps it. A file
/// object must be an end of a channel as this library makes them: a pipe of bytes, opened for
/// overlapped reads and writes, the server's end if the child calls it a receiving end and the
/// client's end if not. Another kind of object (shared memory) is taken as it is, but not as a
/// receiving end.
///
/// Returns whether it is an end of a channel, or an error if the handle is refused.
///
/// On a synchronous file object this waits for a read or write that is under way on it, so it
/// is only called on the thread that serves the child.
fn take_in(handle: &WinHandle, receiving: bool) -> Result<bool, WinError> {
    let refused = || {
        error(
            ERROR_INVALID_HANDLE,
            "not an end of a channel of this library",
        )
    };
    let mut status = IO_STATUS_BLOCK::default();
    let mut mode = 0u32;
    let asked = unsafe {
        NtQueryInformationFile(
            handle.as_raw(),
            &mut status,
            (&raw mut mode).cast(),
            mem::size_of::<u32>() as u32,
            FILE_MODE_INFORMATION,
        )
    };
    if asked == STATUS_OBJECT_TYPE_MISMATCH && !receiving {
        return Ok(false);
    }
    // The pipe is asked last: on a synchronous object that question waits too.
    if asked.is_err() || mode & SYNCHRONOUS_MODES != 0 {
        return Err(refused());
    }
    let mut flags = NAMED_PIPE_MODE(0);
    unsafe { GetNamedPipeInfo(handle.as_raw(), Some(&mut flags), None, None, None) }
        .map_err(|_| refused())?;
    let server = flags.0 & PIPE_SERVER_END.0 != 0;
    if flags.0 & PIPE_TYPE_MESSAGE.0 != 0 || server != receiving {
        return Err(refused());
    }
    Ok(true)
}

/// Hand over the handles of a message that is about to be sent, and get one ticket for each, in
/// the same order. Either all of them are deposited or none is. The handles that were moved are
/// closed in this process when this returns.
///
/// `through` is what this process knows about the sending end that the message goes through.
pub(super) fn deposit(
    transfers: Vec<Transfer<'_>>,
    through: Option<&End>,
) -> Result<Vec<Ticket>, WinError> {
    if transfers.is_empty() {
        return Ok(Vec::new());
    }
    if let Some(control) = CONTROL.get() {
        let numbers: Vec<u64> = transfers
            .iter()
            .map(|transfer| {
                let number = handle_to_number(transfer.handle());
                match transfer {
                    Transfer::Receiver(_) if number != NO_HANDLE => number | RECEIVING_END,
                    _ => number,
                }
            })
            .collect();
        let mut control = control
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // The first process copies the handles out of this process. `transfers` is dropped
        // when this returns, which closes this process's own handles of the ends that moved.
        return control.deposit(&numbers);
    }

    USED_OWN_TABLE.store(true, Ordering::SeqCst);
    // Before anything is copied, as for a child's own deposits.
    let places: Vec<Option<Place>> = match through.and_then(|end| end.reader.get()) {
        Some(child) => {
            let shared_bytes: Vec<u64> = transfers.iter().map(Transfer::shared_bytes).collect();
            take_places_to_child(child, &shared_bytes)?
                .into_iter()
                .map(Some)
                .collect()
        },
        None => transfers.iter().map(|_| None).collect(),
    };
    let mut deposited = Vec::with_capacity(transfers.len());
    for (transfer, place) in transfers.into_iter().zip(places) {
        deposited.push(Deposited {
            handle: match transfer {
                Transfer::Move(handle) | Transfer::Receiver(handle) => handle,
                Transfer::Copy(handle, _) => dup_handle(handle)?,
            },
            place,
            through: through.cloned(),
        });
    }
    deposit_in_table(deposited, through)
}

/// Put a message's handles into the table. `through` is as in [`deposit`], and `None` for a
/// message that a child sends.
fn deposit_in_table(
    deposited: Vec<Deposited>,
    through: Option<&End>,
) -> Result<Vec<Ticket>, WinError> {
    let mut table = TABLE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(child) = through.and_then(|end| end.reader.get()) {
        // Nobody would close them any more: the child's have been swept.
        if child.closed.load(Ordering::SeqCst) {
            return Err(error(ERROR_BROKEN_PIPE, "the child has ended"));
        }
        for entry in &deposited {
            if let Some(end) = &entry.handle.end {
                end.moves_to(child);
            }
        }
    }
    Ok(deposited
        .into_iter()
        .map(|entry| {
            let ticket = new_ticket();
            table.insert(ticket, entry);
            ticket
        })
        .collect())
}

/// Take the handles of `tickets` out of the table. A ticket that is not there (it was never
/// given out, or it has been redeemed) fails the whole call, and the handles of all the others,
/// before it and after it, are closed.
fn take_from_table(tickets: &[Ticket]) -> Result<Vec<WinHandle>, WinError> {
    let taken = remove_from_table(tickets);
    if taken.len() != tickets.len() {
        return Err(error(
            ERROR_NOT_FOUND,
            "a message names a handle that the first process does not hold",
        ));
    }
    Ok(taken
        .into_iter()
        .map(|deposited| deposited.handle)
        .collect())
}

/// Take the entries of those of `tickets` that are in the table out of it, in the same order.
/// The caller drops them, and so closes their handles, without the lock on the table.
fn remove_from_table(tickets: &[Ticket]) -> Vec<Deposited> {
    let mut table = TABLE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    tickets
        .iter()
        .filter_map(|ticket| table.remove(ticket))
        .collect()
}

/// Close the handles that are in the table on the account of a child that has ended, once
/// [`GRACE_AFTER_A_CHILD`] has passed. In the same step the account is closed: whoever still
/// sends to the child gets an error, so nothing is left behind afterwards either.
fn close_after_the_grace_period(child: &Arc<Account>) {
    thread::sleep(GRACE_AFTER_A_CHILD);
    let mut left: Vec<Deposited> = Vec::new();
    {
        let mut table = TABLE
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        child.closed.store(true, Ordering::SeqCst);
        loop {
            let tickets: Vec<Ticket> = table
                .iter()
                .filter(|(_, deposited)| deposited.is_of(child))
                .map(|(ticket, _)| *ticket)
                .collect();
            if tickets.is_empty() {
                break;
            }
            for entry in tickets.iter().filter_map(|ticket| table.remove(ticket)) {
                // A receiving end that is closed here takes along what waits in its channel,
                // which the next round finds.
                if let Some(end) = &entry.handle.end {
                    end.moves_to(child);
                }
                left.push(entry);
            }
        }
    }
    // Without the lock on the table.
    drop(left);
}

/// Exchange the tickets of a message that has been received for handles of this process, in the
/// same order. A ticket can be redeemed once.
pub(super) fn redeem(tickets: &[Ticket]) -> Result<Vec<WinHandle>, WinError> {
    if tickets.is_empty() {
        return Ok(Vec::new());
    }
    if let Some(control) = CONTROL.get() {
        let mut control = control
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        return control.redeem(tickets);
    }
    take_from_table(tickets)
}

/// How many handles the table of this process holds: those of messages that have been sent and
/// not yet received.
pub fn handles_in_transit() -> usize {
    TABLE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .len()
}

/// Make this process a child: from now on it deposits and redeems through `control`, the end of
/// a control pipe that the process that started it made with [`ChildLink::new`] and let it
/// inherit.
///
/// This must be the first thing that the process does with this crate. It fails if the process
/// has already passed a handle as a first process, if it is a child already, or if `control` is
/// not a pipe.
pub fn enter_child(control: OwnedHandle) -> io::Result<()> {
    let control = WinHandle::new(HANDLE(control.into_raw_handle()));
    if unsafe { GetFileType(control.as_raw()) } != FILE_TYPE_PIPE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "the handle for the control pipe is not a pipe",
        ));
    }
    if USED_OWN_TABLE.load(Ordering::SeqCst) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "this process has already passed handles as a first process",
        ));
    }
    let pipe = FramePipe::new(control)?;
    CONTROL.set(Mutex::new(ControlPipe { pipe })).map_err(|_| {
        io::Error::new(
            io::ErrorKind::AlreadyExists,
            "this process is a child already",
        )
    })
}

/// Whether [`enter_child`] has made this process a child.
pub fn is_child() -> bool {
    CONTROL.get().is_some()
}

/// A child's end of its control pipe.
struct ControlPipe {
    pipe: FramePipe,
}

impl ControlPipe {
    fn deposit(&mut self, numbers: &[u64]) -> Result<Vec<Ticket>, WinError> {
        let mut items = Vec::with_capacity(numbers.len() * 8);
        for number in numbers {
            items.extend_from_slice(&number.to_le_bytes());
        }
        let answer = self.exchange(OP_DEPOSIT, numbers.len(), &items)?;
        if answer.len() != numbers.len() * mem::size_of::<Ticket>() {
            return Err(error(ERROR_BAD_LENGTH, "the answer to a deposit"));
        }
        Ok(answer
            .chunks_exact(mem::size_of::<Ticket>())
            .map(|chunk| chunk.try_into().unwrap())
            .collect())
    }

    fn redeem(&mut self, tickets: &[Ticket]) -> Result<Vec<WinHandle>, WinError> {
        let answer = self.exchange(OP_REDEEM, tickets.len(), tickets.as_flattened())?;
        if answer.len() != tickets.len() * 8 {
            return Err(error(ERROR_BAD_LENGTH, "the answer to a redemption"));
        }
        Ok(answer
            .chunks_exact(8)
            .map(|chunk| handle_from_number(u64::from_le_bytes(chunk.try_into().unwrap())))
            .collect())
    }

    /// Ask for one channel of `kind`, and get its two ends as handles of this process: the
    /// sending end, then the receiving end.
    fn channel(&mut self, kind: u8) -> Result<(WinHandle, WinHandle), WinError> {
        let answer = self.exchange(OP_CHANNELS, 1, &[kind])?;
        if answer.len() != 16 {
            return Err(error(
                ERROR_BAD_LENGTH,
                "the answer to a request for a channel",
            ));
        }
        let number = |bytes: &[u8]| u64::from_le_bytes(bytes.try_into().unwrap());
        let (sending, receiving) = (number(&answer[..8]), number(&answer[8..]));
        if !is_plausible_handle(sending) || !is_plausible_handle(receiving) || sending == receiving
        {
            return Err(error(
                ERROR_INVALID_DATA,
                "the answer to a request for a channel names no two handles",
            ));
        }
        Ok((handle_from_number(sending), handle_from_number(receiving)))
    }

    /// One request and its answer. The caller holds the lock, so requests do not mix.
    fn exchange(&mut self, op: u8, count: usize, items: &[u8]) -> Result<Vec<u8>, WinError> {
        if count > MAX_HANDLES {
            return Err(error(ERROR_BAD_LENGTH, "too many handles in one message"));
        }
        let mut request = Vec::with_capacity(5 + items.len());
        request.push(op);
        request.extend_from_slice(&(count as u32).to_le_bytes());
        request.extend_from_slice(items);
        self.pipe.write_frame(&request)?;

        let mut answer = self.pipe.read_frame()?;
        match answer.first() {
            Some(&ANSWER_DONE) => {
                answer.remove(0);
                Ok(answer)
            },
            Some(&ANSWER_FAILED) if answer.len() == 5 => {
                let code = u32::from_le_bytes(answer[1..5].try_into().unwrap());
                Err(error(WIN32_ERROR(code), "the first process refused"))
            },
            _ => Err(error(ERROR_INVALID_DATA, "the answer of the first process")),
        }
    }
}

/// The first process's side of a child's control pipe, from before the child is started until
/// it is served.
///
/// The process that starts a child makes one of these, lets the child inherit
/// [`child_end`](ChildLink::child_end) (and nothing else of it), tells the child the handle's
/// number, and calls [`serve`](ChildLink::serve) with the child's process handle as soon as the
/// child exists. The child passes the handle to [`enter_child`].
pub struct ChildLink {
    server: WinHandle,
    child_end: OwnedHandle,
    account: Arc<Account>,
}

impl ChildLink {
    pub fn new() -> io::Result<ChildLink> {
        let pipe_name = make_pipe_name(&make_pipe_id());
        let name = PCSTR::from_raw(pipe_name.as_ptr() as *const u8);
        // Both ends are made here, by this process, so that no other process ever looks the
        // pipe up by its name: it has one instance, and that one is connected at once. This
        // process's end is opened for overlapped reads and writes: on another, Windows would let
        // `DisconnectNamedPipe` wait until the read that is under way has ended.
        let server = unsafe {
            CreateNamedPipeA(
                name,
                PIPE_ACCESS_DUPLEX | FILE_FLAG_FIRST_PIPE_INSTANCE | FILE_FLAG_OVERLAPPED,
                PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_REJECT_REMOTE_CLIENTS,
                1,
                CONTROL_BUFFER_SIZE,
                CONTROL_BUFFER_SIZE,
                0,
                None,
            )
        }
        .map(WinHandle::new)?;
        let child_end = unsafe {
            CreateFileA(
                name,
                FILE_GENERIC_WRITE.0 | FILE_GENERIC_READ.0,
                FILE_SHARE_MODE(0),
                None,
                OPEN_EXISTING,
                FILE_FLAG_OVERLAPPED,
                None,
            )
        }?;
        // SAFETY: the handle was just made, is valid, and has no other owner.
        let child_end = unsafe { OwnedHandle::from_raw_handle(child_end.0) };
        Ok(ChildLink {
            server,
            child_end,
            account: Arc::default(),
        })
    }

    /// Say that the child reads what this process sends through `sender`: for the first channel
    /// on which it is told things, whose receiving end it inherits. (A receiving end that goes to
    /// the child in a message needs no such word.) From then on the handles that are sent through
    /// `sender`, and through every copy of it, are counted for the child
    /// ([`MOST_IN_TRANSIT_TO_A_CHILD`]) and closed when it has ended.
    ///
    /// `sender` must be an end of a channel that this process has made. Returns whether what it
    /// sends is on the account of this child now: not if it is an end of another kind, or if
    /// another child reads there.
    #[must_use]
    pub fn reads_from(&self, sender: &OsIpcSender) -> bool {
        sender.handle.end.as_ref().is_some_and(|end| {
            let child = end.reader.get_or_init(|| Arc::clone(&self.account));
            Arc::ptr_eq(child, &self.account)
        })
    }

    /// The end of the control pipe that the child is to inherit. It is not inheritable as it
    /// is made: the caller makes it so for the moment of the start, and not longer.
    pub fn child_end(&self) -> RawHandle {
        self.child_end.as_raw_handle()
    }

    /// Start to serve the child, on a thread of its own that ends when the child does. A second
    /// thread waits for the end of the child's process, and then disconnects the control pipe.
    ///
    /// `process` is the child's process handle, as the call that started the child returned it.
    /// A handle of its own with the rights to duplicate handles and to wait for the process, and
    /// no other, is kept until the child has ended. This process's copy of the child's end is
    /// closed.
    ///
    /// [`GRACE_AFTER_A_CHILD`] after the child has ended, or after it has closed its end of the
    /// control pipe, the handles that it deposited and nobody has redeemed are closed, and those
    /// that were sent to it and that it has not redeemed.
    pub fn serve(self, process: BorrowedHandle<'_>) -> io::Result<()> {
        let process = process_handle(process, PROCESS_DUP_HANDLE | PROCESS_SYNCHRONIZE)?;
        self.serve_on_threads(process).map(drop)
    }

    /// Start the thread that serves the child and the one that waits for the end of `process`,
    /// and return them in this order.
    fn serve_on_threads(self, process: WinHandle) -> io::Result<[JoinHandle<()>; 2]> {
        let ChildLink {
            server,
            child_end,
            account,
        } = self;
        let server = Arc::new(FramePipe::new(server)?);
        let process = Arc::new(process);
        // With this copy closed, the pipe breaks when the child ends, and the thread with it.
        drop(child_end);

        // Unless another process has the child's end by then: a child can deposit that handle
        // like any other, and then its pipe outlives it. So when the process has ended, the pipe
        // is disconnected: the thread below ends, and whoever has the child's end is cut off.
        // (Weak, so that a pipe that broke earlier is closed at once.)
        let (ending, its_pipe) = (Arc::clone(&process), Arc::downgrade(&server));
        let waiting = thread::Builder::new()
            .name("IpcChildWaiter".to_owned())
            .stack_size(64 * 1024)
            .spawn(move || {
                if wait_for_the_end(&ending) {
                    if let Some(pipe) = its_pipe.upgrade() {
                        pipe.disconnect();
                    }
                }
            })?;
        let serving = thread::Builder::new()
            .name("IpcHandleBroker".to_owned())
            .spawn(move || {
                serve_child(&server, &process, &account);
                drop((server, process));
                close_after_the_grace_period(&account);
            })?;
        Ok([serving, waiting])
    }
}

/// A handle of this process's own to `process`, with `rights` and no other.
fn process_handle(
    process: BorrowedHandle<'_>,
    rights: PROCESS_ACCESS_RIGHTS,
) -> Result<WinHandle, WinError> {
    let mut handle = INVALID_HANDLE_VALUE;
    unsafe {
        DuplicateHandle(
            CURRENT_PROCESS_HANDLE.as_raw(),
            HANDLE(process.as_raw_handle()),
            CURRENT_PROCESS_HANDLE.as_raw(),
            &mut handle,
            rights.0,
            false,
            DUPLICATE_HANDLE_OPTIONS(0),
        )
    }?;
    Ok(WinHandle::new(handle))
}

/// Wait until `process` has ended. `false` if the wait itself failed, which says nothing about
/// the process.
fn wait_for_the_end(process: &WinHandle) -> bool {
    unsafe { WaitForSingleObject(process.as_raw(), INFINITE) == WAIT_OBJECT_0 }
}

/// Answer a child's requests until its control pipe breaks or is disconnected, which is when the
/// child has ended or nobody has its end any more, or until it sends something that is not a
/// request. `account` counts what the child has in the table.
fn serve_child(pipe: &FramePipe, process: &WinHandle, account: &Arc<Account>) {
    while let Ok(request) = pipe.read_frame() {
        let Some(answer) = answer_request(&request, process, account) else {
            break;
        };
        if pipe.write_frame(&answer).is_err() {
            break;
        }
    }
}

/// The answer to one request of a child, or `None` if it was not a request.
fn answer_request(request: &[u8], process: &WinHandle, account: &Arc<Account>) -> Option<Vec<u8>> {
    if request.len() < 5 {
        return None;
    }
    let count = u32::from_le_bytes(request[1..5].try_into().unwrap()) as usize;
    let items = &request[5..];
    let result = match request[0] {
        OP_DEPOSIT if items.len() == count * 8 => {
            let numbers: Vec<u64> = items
                .chunks_exact(8)
                .map(|chunk| u64::from_le_bytes(chunk.try_into().unwrap()))
                .collect();
            deposit_for_child(&numbers, process, account)
                .map(|tickets| tickets.as_flattened().to_vec())
        },
        OP_REDEEM if items.len() == count * mem::size_of::<Ticket>() => {
            let tickets: Vec<Ticket> = items
                .chunks_exact(mem::size_of::<Ticket>())
                .map(|chunk| chunk.try_into().unwrap())
                .collect();
            redeem_for_child(&tickets, process, account).map(|numbers| {
                numbers
                    .iter()
                    .flat_map(|number| number.to_le_bytes())
                    .collect()
            })
        },
        OP_CHANNELS
            if items.len() == count
                && items
                    .iter()
                    .all(|&kind| kind == CHANNEL_PLAIN || kind == CHANNEL_FOR_A_LARGE_MESSAGE) =>
        {
            channels_for_child(items, process).map(|numbers| {
                numbers
                    .iter()
                    .flat_map(|number| number.to_le_bytes())
                    .collect()
            })
        },
        _ => return None,
    };
    Some(match result {
        Ok(items) => {
            let mut answer = Vec::with_capacity(1 + items.len());
            answer.push(ANSWER_DONE);
            answer.extend_from_slice(&items);
            answer
        },
        Err(error) => {
            let code = WIN32_ERROR::from_error(&error).unwrap_or(ERROR_INVALID_DATA);
            let mut answer = Vec::with_capacity(5);
            answer.push(ANSWER_FAILED);
            answer.extend_from_slice(&code.0.to_le_bytes());
            answer
        },
    })
}

/// Copy the handles that a child named out of it and into the table. The child keeps its own
/// and closes those that are to move. `account` counts what the child has in the table.
fn deposit_for_child(
    numbers: &[u64],
    process: &WinHandle,
    account: &Arc<Account>,
) -> Result<Vec<Ticket>, WinError> {
    // Before anything is copied, so that a refused deposit costs the first process nothing.
    let places = take_places(account, numbers.len())?;
    let mut handles = Vec::with_capacity(numbers.len());
    for &number in numbers {
        if number == NO_HANDLE {
            handles.push(WinHandle::invalid());
            continue;
        }
        let receiving = number & RECEIVING_END != 0;
        let number = number & !RECEIVING_END;
        if !is_plausible_handle(number) {
            return Err(error(ERROR_INVALID_HANDLE, "not a handle of the child"));
        }
        let mut copy = INVALID_HANDLE_VALUE;
        unsafe {
            DuplicateHandle(
                process.as_raw(),
                HANDLE(number as usize as _),
                CURRENT_PROCESS_HANDLE.as_raw(),
                &mut copy,
                0,
                false,
                DUPLICATE_SAME_ACCESS,
            )
        }?;
        let mut copy = WinHandle::new(copy);
        copy.end = Some(End::given_by(account));
        // Here, on the child's own thread and without the lock on the table: what is refused
        // is also closed here, and a wait in either holds up only this child.
        copy.overlapped = take_in(&copy, receiving)?;
        handles.push(copy);
    }
    let deposited = handles
        .into_iter()
        .zip(places)
        .map(|(handle, place)| Deposited {
            handle,
            place: Some(place),
            through: None,
        })
        .collect();
    deposit_in_table(deposited, None)
}

/// Move the handles of `tickets` out of the table and into a child, and say what their numbers
/// are there.
fn redeem_for_child(
    tickets: &[Ticket],
    process: &WinHandle,
    account: &Arc<Account>,
) -> Result<Vec<u64>, WinError> {
    let handles = take_from_table(tickets)?;
    let mut numbers = Vec::with_capacity(handles.len());
    for handle in handles {
        if let Some(end) = &handle.end {
            end.moves_to(account);
        }
        // An invalid handle stays one; a valid one is closed here whether or not the child
        // still exists to get it.
        let mut moved = move_handle_to_process(handle, process)?;
        numbers.push(handle_to_number(&moved));
        // The number is the child's, not this process's: there is nothing to close here.
        moved.take_raw();
    }
    Ok(numbers)
}

/// Make one channel for each of `kinds` and move both of its ends into a child. The answer is
/// two numbers for each channel: those of its sending end and of its receiving end in the child.
///
/// This process keeps no handle to either end: each is moved, which closes it here whether or
/// not the child still exists to get it. So a channel that a child asked for closes when the
/// last process that holds an end of it lets go, as one that the child had made itself would,
/// and whoever is at its other end sees that.
fn channels_for_child(kinds: &[u8], process: &WinHandle) -> Result<Vec<u64>, WinError> {
    if kinds.len() > MAX_CHANNELS_AT_ONCE {
        return Err(error(ERROR_BAD_LENGTH, "too many channels in one request"));
    }
    let mut numbers = Vec::with_capacity(kinds.len() * 2);
    for &kind in kinds {
        let (mut sender, receiver) = if kind == CHANNEL_FOR_A_LARGE_MESSAGE {
            large_send::channel()?
        } else {
            super::channel()?
        };
        let sending = sender.handle.take();
        // The receiving end is new: it has read nothing, and no read waits on it.
        let receiving = receiver.reader.into_inner().handle.take();
        for handle in [sending, receiving] {
            let mut moved = move_handle_to_process(handle, process)?;
            numbers.push(handle_to_number(&moved));
            // The number is the child's, not this process's: there is nothing to close here.
            moved.take_raw();
        }
        MADE_FOR_CHILDREN.fetch_add(1, Ordering::Relaxed);
    }
    Ok(numbers)
}

/// A channel for this process, if it is a child: the first process makes it, and both ends are
/// handles of this process when this returns. `for_a_large_message` asks for the channel that
/// carries the data of one large message. In a first process this returns `None`, and the
/// caller makes the channel itself.
///
/// ipc-channel makes a channel by making a pipe with a name and opening it by that name. A
/// process under a token that may open nothing by name can do neither, so a child makes no
/// channel itself: it asks over its control pipe, as it does for the handles of a message.
/// Every channel is asked for, also where the child's token would allow the name, so that there
/// is one way and it is the one that is tested.
///
/// Either way the channel is counted (see [`channel_counts`]).
pub(super) fn channel_from_the_first_process(
    for_a_large_message: bool,
) -> Option<Result<(OsIpcSender, OsIpcReceiver), WinError>> {
    let Some(control) = CONTROL.get() else {
        MADE_HERE.fetch_add(1, Ordering::Relaxed);
        return None;
    };
    ASKED_FOR.fetch_add(1, Ordering::Relaxed);
    let kind = if for_a_large_message {
        CHANNEL_FOR_A_LARGE_MESSAGE
    } else {
        CHANNEL_PLAIN
    };
    let mut control = control
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    Some(control.channel(kind).map(|(sending, mut receiving)| {
        // The first process made it as it makes every receiving end.
        receiving.overlapped = true;
        (
            OsIpcSender::from_handle(sending),
            OsIpcReceiver::from_handle(receiving),
        )
    }))
}

/// How many channels this process has made, and how. See [`channel_counts`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ChannelCounts {
    /// Channels that this process made itself, each a pipe with a name that it opened by that
    /// name. A first process makes all of its channels so, and those that it makes for its
    /// children are among them. In a child this stays 0.
    pub made_here: u64,
    /// Channels that this process, a child, asked the first process for, whether or not it
    /// got them. In a first process this stays 0.
    pub asked_of_the_first_process: u64,
    /// Channels that this process, a first process, made for its children and moved into them.
    pub made_for_children: u64,
}

/// How many channels this process has made since it started, and how: itself, by asking the
/// first process, and for its children. A channel for the data of a large message counts as
/// one. A one-shot server and a control pipe are no channels and are not counted.
pub fn channel_counts() -> ChannelCounts {
    ChannelCounts {
        made_here: MADE_HERE.load(Ordering::Relaxed),
        asked_of_the_first_process: ASKED_FOR.load(Ordering::Relaxed),
        made_for_children: MADE_FOR_CHILDREN.load(Ordering::Relaxed),
    }
}

/// An end of a control pipe, for requests and answers one after the other. One thread at a time
/// reads and writes; another may call [`disconnect`](FramePipe::disconnect) meanwhile.
struct FramePipe {
    pipe: WinHandle,
    /// The event of the one read or write that is under way. Windows resets it when one starts.
    done: WinHandle,
}

impl FramePipe {
    fn new(pipe: WinHandle) -> Result<FramePipe, WinError> {
        let done = WinHandle::new(unsafe { CreateEventA(None, true, false, None) }?);
        Ok(FramePipe { pipe, done })
    }

    /// End every read and write on this pipe, those that are under way and later ones, in this
    /// process and in whichever has the other end. Only for the end that made the pipe.
    fn disconnect(&self) {
        // It fails if the pipe has ended already, which is as good.
        let _ = unsafe { DisconnectNamedPipe(self.pipe.as_raw()) };
    }

    /// Start one read or write with `start`, and wait until it has ended. Returns how many bytes
    /// it moved, which is never 0.
    ///
    /// The first process's end is opened for overlapped reads and writes, which need this. For a
    /// child's end, which is not, Windows waits in `start` already.
    fn wait_for(
        &self,
        start: impl FnOnce(*mut OVERLAPPED) -> windows::core::Result<()>,
    ) -> Result<usize, WinError> {
        // SAFETY: an `OVERLAPPED` of zeros is a valid one. It stays where it is until Windows
        // has said that the read or write is over: this returns only when none was started, or
        // after `GetOverlappedResult`, which waits for it.
        let mut overlapped: Box<OVERLAPPED> = Box::new(unsafe { mem::zeroed() });
        overlapped.hEvent = self.done.as_raw();
        match start(&mut *overlapped) {
            Err(error) if error.code() != ERROR_IO_PENDING.to_hresult() => return Err(error),
            _ => {},
        }
        let mut count: u32 = 0;
        loop {
            let result =
                unsafe { GetOverlappedResult(self.pipe.as_raw(), &*overlapped, &mut count, true) };
            match result {
                // Not over yet, although this asked to wait: ask again rather than leave.
                Err(error) if error.code() == ERROR_IO_INCOMPLETE.to_hresult() => {
                    thread::sleep(Duration::from_millis(1))
                },
                Err(error) => return Err(error),
                Ok(()) if count == 0 => return Err(error(ERROR_BROKEN_PIPE, "the control pipe")),
                Ok(()) => return Ok(count as usize),
            }
        }
    }

    /// Write one request or answer: its length, then its bytes.
    fn write_frame(&self, bytes: &[u8]) -> Result<(), WinError> {
        if bytes.len() > MAX_FRAME {
            return Err(error(ERROR_BAD_LENGTH, "a request on the control pipe"));
        }
        let mut frame = Vec::with_capacity(4 + bytes.len());
        frame.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
        frame.extend_from_slice(bytes);
        let mut written = 0;
        while written < frame.len() {
            let rest = &frame[written..];
            written += self.wait_for(|overlapped| unsafe {
                WriteFile(self.pipe.as_raw(), Some(rest), None, Some(overlapped))
            })?;
        }
        Ok(())
    }

    fn read_exactly(&self, buffer: &mut [u8]) -> Result<(), WinError> {
        let mut read = 0;
        while read < buffer.len() {
            let rest = &mut buffer[read..];
            read += self.wait_for(|overlapped| unsafe {
                ReadFile(self.pipe.as_raw(), Some(rest), None, Some(overlapped))
            })?;
        }
        Ok(())
    }

    /// Read one request or answer.
    fn read_frame(&self) -> Result<Vec<u8>, WinError> {
        let mut length = [0u8; 4];
        self.read_exactly(&mut length)?;
        let length = u32::from_le_bytes(length) as usize;
        if length > MAX_FRAME {
            return Err(error(ERROR_BAD_LENGTH, "a request on the control pipe"));
        }
        let mut bytes = vec![0u8; length];
        self.read_exactly(&mut bytes)?;
        Ok(bytes)
    }
}

/// The sending end as a handle, for a child to inherit as its first channel. The handle is not
/// inheritable as it comes.
impl From<OsIpcSender> for OwnedHandle {
    fn from(mut sender: OsIpcSender) -> OwnedHandle {
        // SAFETY: the sender owned the handle, and gives it up here.
        unsafe { OwnedHandle::from_raw_handle(sender.handle.take_raw().0) }
    }
}

/// A sending end from the handle that its process inherited.
impl From<OwnedHandle> for OsIpcSender {
    fn from(handle: OwnedHandle) -> OsIpcSender {
        OsIpcSender::from_handle(WinHandle::new(HANDLE(handle.into_raw_handle())))
    }
}

/// The receiving end as a handle, for a child to inherit: the end of a channel that the first
/// process made, on which the child is to hear from it. The handle is not inheritable as it
/// comes.
///
/// A read that waits for bytes is given up first, as it is when a receiving end travels in a
/// message. A receiving end that has taken bytes out of its pipe and has not handed them on as
/// a message cannot become a handle, because those bytes would stay behind: that is an error,
/// and the receiving end is closed with it.
impl TryFrom<OsIpcReceiver> for OwnedHandle {
    type Error = io::Error;

    fn try_from(receiver: OsIpcReceiver) -> io::Result<OwnedHandle> {
        if !receiver.prepare_for_transfer().map_err(io::Error::from)? {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the receiving end holds bytes that it has read and not yet handed on",
            ));
        }
        let mut reader = receiver.reader.into_inner();
        if !reader.handle.is_valid() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the receiving end has no handle: it was moved elsewhere",
            ));
        }
        // SAFETY: the reader owned the handle, and gives it up here.
        Ok(unsafe { OwnedHandle::from_raw_handle(reader.handle.take_raw().0) })
    }
}

/// A receiving end from the handle that its process inherited.
impl From<OwnedHandle> for OsIpcReceiver {
    fn from(handle: OwnedHandle) -> OsIpcReceiver {
        OsIpcReceiver::from_handle(WinHandle::new(HANDLE(handle.into_raw_handle())))
    }
}

#[cfg(test)]
pub(super) mod testing {
    //! What the tests need to act as a child towards a first process, without making the test
    //! process itself a child.

    use super::*;

    pub(crate) const AS_A_RECEIVING_END: u64 = RECEIVING_END;

    /// A control pipe's child end that is used directly, as [`enter_child`] would use it.
    pub(crate) struct Client(ControlPipe);

    impl Client {
        pub(crate) fn new(control: OwnedHandle) -> Client {
            let pipe = WinHandle::new(HANDLE(control.into_raw_handle()));
            Client(ControlPipe {
                pipe: FramePipe::new(pipe).expect("an event"),
            })
        }

        pub(crate) fn deposit(&mut self, numbers: &[u64]) -> Result<Vec<Ticket>, WinError> {
            self.0.deposit(numbers)
        }

        pub(crate) fn redeem(&mut self, tickets: &[Ticket]) -> Result<Vec<u64>, WinError> {
            let handles = self.0.redeem(tickets)?;
            Ok(handles
                .into_iter()
                .map(|mut handle| {
                    let number = handle_to_number(&handle);
                    handle.take_raw();
                    number
                })
                .collect())
        }

        /// Ask for one channel of each of `kinds`, and get the numbers of the two ends of
        /// each: the sending end, then the receiving end.
        pub(crate) fn channels(&mut self, kinds: &[u8]) -> Result<Vec<u64>, WinError> {
            let answer = self.0.exchange(OP_CHANNELS, kinds.len(), kinds)?;
            Ok(answer
                .chunks_exact(8)
                .map(|chunk| u64::from_le_bytes(chunk.try_into().unwrap()))
                .collect())
        }

        /// Send bytes that are not a request, and say whether the first process still answers.
        pub(crate) fn send_raw(&mut self, bytes: &[u8]) -> Result<Vec<u8>, WinError> {
            self.0.pipe.write_frame(bytes)?;
            self.0.pipe.read_frame()
        }

        /// Ask to deposit `count` times no handle, and leave the answer in the pipe.
        pub(crate) fn deposit_and_not_read(&mut self, count: usize) {
            let mut request = vec![OP_DEPOSIT];
            request.extend_from_slice(&(count as u32).to_le_bytes());
            request.extend_from_slice(&NO_HANDLE.to_le_bytes().repeat(count));
            self.0.pipe.write_frame(&request).unwrap();
        }
    }

    /// How many handles, and how many bytes of shared memory behind them, wait for the child
    /// that reads what is sent through `sender`. `None` if no child is known to read there.
    pub(crate) fn waiting_behind(sender: &OsIpcSender) -> Option<(usize, u64)> {
        let child = sender.handle.end.as_ref()?.reader.get()?;
        let waiting = child.to_child();
        Some((waiting.handles, waiting.shared_bytes))
    }

    /// Serve `link` as [`ChildLink::serve`] does, with a handle to the child's process that has
    /// `rights`. Returns the serving thread and the waiting one.
    pub(crate) fn serve_on_threads(
        link: ChildLink,
        process: BorrowedHandle<'_>,
        rights: PROCESS_ACCESS_RIGHTS,
    ) -> [JoinHandle<()>; 2] {
        link.serve_on_threads(process_handle(process, rights).unwrap())
            .unwrap()
    }

    /// Whether the handle of `ticket` is in the table of this process. It stays there.
    pub(crate) fn is_in_table(ticket: &Ticket) -> bool {
        TABLE
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .contains_key(ticket)
    }

    /// Deposit this process's own end of its control pipe, `count` times. This process is a
    /// child ([`enter_child`]).
    pub(crate) fn deposit_own_control_pipe(count: usize) -> Vec<Ticket> {
        let mut control = CONTROL.get().expect("a child").lock().unwrap();
        let number = handle_to_number(&control.pipe.pipe);
        control.deposit(&vec![number; count]).unwrap()
    }

    /// The two kinds of channel that a child asks for, and the most in one request.
    pub(crate) const PLAIN: u8 = CHANNEL_PLAIN;
    pub(crate) const FOR_A_LARGE_MESSAGE: u8 = CHANNEL_FOR_A_LARGE_MESSAGE;
    pub(crate) const MOST_AT_ONCE: usize = MAX_CHANNELS_AT_ONCE;

    /// The child end of a link, taken out of it for a [`Client`] of this same process.
    pub(crate) fn duplicate_child_end(link: &ChildLink) -> OwnedHandle {
        link.child_end
            .try_clone()
            .expect("the child end can be duplicated")
    }
}
