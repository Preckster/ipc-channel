// Copyright 2016 The Servo Project Developers. See the COPYRIGHT
// file at the top-level directory of this distribution.
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.
//
// Changed in the fork Preckster/ipc-channel: see PRECK.md, topics `broker-handles`,
// `large-send`, `receiver-set-drop`, `read-event`, `receiver-refused`, `transit-bound`,
// `packet-is-a-hint`, `read-no-packet`, `unfinished-message`, `unreadable-cause` and `region-kind`.
use crate::ipc::IpcMessage;
use crate::platform::limits::{MAX_MESSAGE_LEN, MAX_SHARED_LEN};
use crate::platform::unfinished::{
    stall_limit, Group, MOST_BYTES_OF_A_GROUP, MOST_READS_IN_A_PASS,
};
use postcard;
use serde_core;
use thiserror::Error;

use std::{
    cell::RefCell,
    cmp::{self, PartialEq},
    collections::HashMap,
    convert::TryInto,
    env,
    ffi::CString,
    fmt, io,
    marker::{Send, Sync},
    mem,
    ops::{Deref, DerefMut, RangeFrom},
    ptr, slice,
    sync::{
        atomic::{AtomicUsize, Ordering},
        LazyLock,
    },
    thread,
    time::{Duration, Instant},
};
use uuid::Uuid;
use windows::{
    core::{Error as WinError, HRESULT, PCSTR},
    Win32::{
        Foundation::{
            CloseHandle, CompareObjectHandles, DuplicateHandle, GetLastError,
            DUPLICATE_CLOSE_SOURCE, DUPLICATE_HANDLE_OPTIONS, DUPLICATE_SAME_ACCESS,
            ERROR_BROKEN_PIPE, ERROR_COMMITMENT_LIMIT, ERROR_INVALID_DATA, ERROR_IO_INCOMPLETE,
            ERROR_IO_PENDING, ERROR_NOT_ENOUGH_MEMORY, ERROR_NOT_FOUND, ERROR_NO_DATA,
            ERROR_NO_SYSTEM_RESOURCES, ERROR_OUTOFMEMORY, ERROR_PIPE_CONNECTED,
            ERROR_TOO_MANY_OPEN_FILES, ERROR_WRITE_FAULT, HANDLE, INVALID_HANDLE_VALUE, NTSTATUS,
            WAIT_TIMEOUT,
        },
        Storage::FileSystem::{
            CreateFileA, ReadFile, WriteFile, FILE_FLAG_OVERLAPPED, FILE_GENERIC_READ,
            FILE_GENERIC_WRITE, FILE_SHARE_MODE, OPEN_EXISTING, PIPE_ACCESS_DUPLEX,
        },
        System::{
            Memory::{
                CreateFileMappingA, MapViewOfFile, UnmapViewOfFile, VirtualQuery,
                FILE_MAP_ALL_ACCESS, MEMORY_BASIC_INFORMATION, MEMORY_MAPPED_VIEW_ADDRESS,
                MEM_COMMIT, MEM_MAPPED, PAGE_READWRITE, SEC_COMMIT,
            },
            Pipes::{
                ConnectNamedPipe, CreateNamedPipeA, GetNamedPipeServerProcessId,
                PIPE_READMODE_BYTE, PIPE_REJECT_REMOTE_CLIENTS, PIPE_TYPE_BYTE,
            },
            Threading::{CreateEventA, GetCurrentProcess, INFINITE},
            IO::{
                CancelIoEx, CreateIoCompletionPort, GetOverlappedResult, GetOverlappedResultEx,
                GetQueuedCompletionStatus, PostQueuedCompletionStatus, OVERLAPPED,
            },
        },
    },
};

mod aliased_cell;

pub mod broker;

mod wait_packet;

use self::aliased_cell::AliasedCell;
use self::wait_packet::{SetPort, WaitPacket};

mod large_send;

mod outbox;

#[cfg(test)]
mod tests;

use self::partial::{Kept, Large, Ready, Tickets};

#[derive(Debug, Error)]
pub enum OsTrySelectError {
    #[error("Error in IO: {0}.")]
    IoError(#[from] WinIpcError),
    #[error("No messages were received and no disconnections occurred.")]
    Empty,
}

/// The number of the next read that is begun.
static NEXT_READ: AtomicUsize = AtomicUsize::new(1);

static CURRENT_PROCESS_ID: LazyLock<u32> = LazyLock::new(std::process::id);
static CURRENT_PROCESS_HANDLE: LazyLock<WinHandle> =
    LazyLock::new(|| WinHandle::new(unsafe { GetCurrentProcess() }));

// Added to overcome build error where Box<OVERLAPPED> was used and
// struct had a trait of #[derive(Debug)].  Adding NoDebug<> overrode the Debug() trait.
// e.g. - NoDebug<Box<OVERLAPPED>>,
struct NoDebug<T>(T);

impl<T> Deref for NoDebug<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T> DerefMut for NoDebug<T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.0
    }
}

impl<T> fmt::Debug for NoDebug<T> {
    fn fmt(&self, _f: &mut fmt::Formatter) -> fmt::Result {
        Ok(())
    }
}

static DEBUG_TRACE_ENABLED: LazyLock<bool> =
    LazyLock::new(|| env::var_os("IPC_CHANNEL_WIN_DEBUG_TRACE").is_some());

/// Debug macro to better track what's going on in case of errors.
macro_rules! win32_trace {
    ($($rest:tt)*) => {
        if cfg!(feature = "win32-trace") {
            if *DEBUG_TRACE_ENABLED { println!($($rest)*); }
        }
    }
}

// After `win32_trace!`, which it uses.
mod partial;
#[cfg(test)]
mod partial_tests;

mod discard;
#[cfg(test)]
mod discard_tests;

#[cfg(test)]
mod channel_ends_tests;

#[cfg(test)]
mod bounded_receive_tests;

/// When we create the pipe, how big of a write buffer do we specify?
///
/// This is reserved in the nonpaged pool.  The fragment size is the
/// max we can write to the pipe without fragmentation, and the
/// buffer size is what we tell the pipe it is, so we have room
/// for out of band data etc.
const MAX_FRAGMENT_SIZE: usize = 64 * 1024;

/// Size of the pipe's write buffer, with excess room for the header.
const PIPE_BUFFER_SIZE: usize = MAX_FRAGMENT_SIZE + 4 * 1024;

/// How long over its time a set goes on taking completion packets that tell of none of its reads,
/// to find one behind them that does (topic `packet-is-a-hint`).
const TIME_FOR_OTHER_PACKETS: Duration = Duration::from_millis(10);

/// How long a set that is dropped waits for its cancelled reads to end. `CancelIoEx` does not wait
/// for that, and its documentation says that the `OVERLAPPED` must not be used again before. They
/// end soon; this is only so that nothing can make it wait for ever (topic `packet-is-a-hint`).
const TIME_TO_CANCEL: Duration = Duration::from_secs(2);

/// How often, in milliseconds, a set that is dropped looks at its reads if no packet comes.
const LOOK_AGAIN: u32 = 10;

/// The key of the packets that a set posts to its own IOCP. No receiver has it: the number of a
/// handle is a multiple of four (topic `packet-is-a-hint`).
const OWN_PACKET: usize = 1;

pub fn channel() -> Result<(OsIpcSender, OsIpcReceiver), WinError> {
    if let Some(ends) = broker::channel_from_the_first_process(false) {
        return ends;
    }
    let pipe_id = make_pipe_id();
    let pipe_name = make_pipe_name(&pipe_id);

    let mut receiver = OsIpcReceiver::new_named(&pipe_name)?;
    let mut sender = OsIpcSender::connect_named(&pipe_name)?;
    broker::know_both_ends(&mut sender.handle, &mut receiver.reader.get_mut().handle);

    Ok((sender, receiver))
}

/// Unify the creation of sender and receiver duplex pipes to allow for either to be spawned first.
/// Requires the use of a duplex and therefore lets both sides read and write.
unsafe fn create_duplex(pipe_name: &CString) -> Result<HANDLE, WinError> {
    CreateFileA(
        PCSTR::from_raw(pipe_name.as_ptr() as *const u8),
        FILE_GENERIC_WRITE.0 | FILE_GENERIC_READ.0,
        FILE_SHARE_MODE(0),
        None, // lpSecurityAttributes
        OPEN_EXISTING,
        FILE_FLAG_OVERLAPPED,
        None,
    )
    .or_else(|_| {
        CreateNamedPipeA(
            PCSTR::from_raw(pipe_name.as_ptr() as *const u8),
            PIPE_ACCESS_DUPLEX | FILE_FLAG_OVERLAPPED,
            PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_REJECT_REMOTE_CLIENTS,
            // 1 max instance of this pipe
            1,
            // out/in buffer sizes
            0,
            PIPE_BUFFER_SIZE as u32,
            0, // default timeout for WaitNamedPipe (0 == 50ms as default)
            None,
        )
    })
}

struct MessageHeader {
    data_len: u32,
    oob_len: u32,
}

impl MessageHeader {
    fn total_message_bytes_needed(&self) -> usize {
        mem::size_of::<MessageHeader>() + self.data_len as usize + self.oob_len as usize
    }
}

struct Message<'data> {
    data_len: usize,
    oob_len: usize,
    bytes: &'data [u8],
}

impl<'data> Message<'data> {
    /// The length that the header at the start of `bytes` states for its message.
    fn stated_len(bytes: &[u8]) -> Option<u64> {
        let data_len = u32::from_ne_bytes(bytes.get(0..4)?.try_into().ok()?);
        let oob_len = u32::from_ne_bytes(bytes.get(4..8)?.try_into().ok()?);
        Some(mem::size_of::<MessageHeader>() as u64 + u64::from(data_len) + u64::from(oob_len))
    }

    fn from_bytes(bytes: &'data [u8]) -> Option<Message<'data>> {
        if bytes.len() < mem::size_of::<MessageHeader>() {
            return None;
        }

        unsafe {
            let header = &(*(bytes.as_ptr() as *const MessageHeader));
            if bytes.len() < header.total_message_bytes_needed() {
                return None;
            }

            Some(Message {
                data_len: header.data_len as usize,
                oob_len: header.oob_len as usize,
                bytes: &bytes[0..header.total_message_bytes_needed()],
            })
        }
    }

    fn data(&self) -> &[u8] {
        &self.bytes
            [mem::size_of::<MessageHeader>()..(mem::size_of::<MessageHeader>() + self.data_len)]
    }

    fn oob_bytes(&self) -> &[u8] {
        &self.bytes[(mem::size_of::<MessageHeader>() + self.data_len)..]
    }

    /// The handles that the message brought with it, if it brought any.
    fn oob_message(&self) -> Result<Option<OutOfBandMessage>, WinError> {
        if self.oob_len == 0 {
            return Ok(None);
        }
        postcard::from_bytes::<OutOfBandMessage>(self.oob_bytes())
            .map(Some)
            .map_err(|_| WinError::new(ERROR_INVALID_DATA.to_hresult(), "OOB data"))
    }

    fn size(&self) -> usize {
        mem::size_of::<MessageHeader>() + self.data_len + self.oob_len
    }
}

/// If we have any channel handles or shmem segments, then we'll send an
/// OutOfBandMessage after the data message.
///
/// It names each handle by a ticket (see `broker`), which the receiver
/// exchanges for a handle of its own in `recover_handles`, in whichever
/// process the receiving end is when the message is read. So a message that
/// was sitting in a channel's buffer when that channel got transferred to
/// another process keeps its meaning.
#[derive(Debug)]
struct OutOfBandMessage {
    channel_tickets: Vec<broker::Ticket>,
    shmem_tickets: Vec<(broker::Ticket, u64)>, // ticket and size
    big_data_receiver_ticket: Option<(broker::Ticket, u64)>, // ticket and size
}

/// What the tickets of an `OutOfBandMessage` stood for.
#[derive(Debug)]
struct RecoveredHandles {
    channel_handles: Vec<WinHandle>,
    shmem_handles: Vec<(WinHandle, u64)>, // handle and size
}

impl OutOfBandMessage {
    fn needs_to_be_sent(&self) -> bool {
        !self.channel_tickets.is_empty()
            || !self.shmem_tickets.is_empty()
            || self.big_data_receiver_ticket.is_some()
    }

    /// Every ticket of the message: those of the shared memory, then those of
    /// the channels, then that of the big data receiver. `send` deposits the
    /// handles in this order, and `recover_handles` reads them back in it.
    fn tickets_mut(&mut self) -> impl Iterator<Item = &mut broker::Ticket> {
        self.shmem_tickets
            .iter_mut()
            .map(|(ticket, _)| ticket)
            .chain(self.channel_tickets.iter_mut())
            .chain(
                self.big_data_receiver_ticket
                    .iter_mut()
                    .map(|(ticket, _)| ticket),
            )
    }

    /// Exchange the tickets for handles of the current process.
    fn recover_handles(mut self) -> Result<RecoveredHandles, WinError> {
        let tickets: Vec<broker::Ticket> = self.tickets_mut().map(|ticket| *ticket).collect();
        let mut handles = broker::redeem(&tickets)?.into_iter();
        let mut next = || handles.next().expect("one handle for each ticket");

        let shmem_handles = self
            .shmem_tickets
            .iter()
            .map(|&(_, size)| (next(), size))
            .collect();
        let channel_handles = self.channel_tickets.iter().map(|_| next()).collect();
        Ok(RecoveredHandles {
            channel_handles,
            shmem_handles,
        })
    }
}

impl serde_core::Serialize for OutOfBandMessage {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde_core::Serializer,
    {
        (
            &self.channel_tickets,
            &self.shmem_tickets,
            &self.big_data_receiver_ticket,
        )
            .serialize(serializer)
    }
}

impl<'de> serde_core::Deserialize<'de> for OutOfBandMessage {
    fn deserialize<D>(deserializer: D) -> Result<OutOfBandMessage, D::Error>
    where
        D: serde_core::Deserializer<'de>,
    {
        let (channel_tickets, shmem_tickets, big_data_receiver_ticket) =
            serde_core::Deserialize::deserialize(deserializer)?;
        Ok(OutOfBandMessage {
            channel_tickets,
            shmem_tickets,
            big_data_receiver_ticket,
        })
    }
}

fn make_pipe_id() -> Uuid {
    Uuid::new_v4()
}

fn make_pipe_name(pipe_id: &Uuid) -> CString {
    CString::new(format!("\\\\.\\pipe\\rust-ipc-{}", pipe_id)).unwrap()
}

/// Duplicate a given handle from this process to the target one, passing the
/// given flags to DuplicateHandle.
///
/// Unlike win32 DuplicateHandle, this will preserve INVALID_HANDLE_VALUE (which is
/// also the pseudohandle for the current process).
fn dup_handle_to_process_with_flags(
    handle: &WinHandle,
    other_process: &WinHandle,
    flags: DUPLICATE_HANDLE_OPTIONS,
) -> Result<WinHandle, WinError> {
    if !handle.is_valid() {
        return Ok(WinHandle::invalid());
    }

    unsafe {
        let mut new_handle: HANDLE = INVALID_HANDLE_VALUE;
        DuplicateHandle(
            CURRENT_PROCESS_HANDLE.as_raw(),
            handle.as_raw(),
            other_process.as_raw(),
            &mut new_handle,
            0,
            false,
            flags,
        )
        .map(|()| WinHandle::new(new_handle))
    }
}

/// Duplicate a handle in the current process.
fn dup_handle(handle: &WinHandle) -> Result<WinHandle, WinError> {
    let mut copy = dup_handle_to_process(handle, &WinHandle::new(CURRENT_PROCESS_HANDLE.as_raw()))?;
    copy.end = handle.end.clone();
    copy.overlapped = handle.overlapped;
    Ok(copy)
}

/// Duplicate a handle to the target process.
fn dup_handle_to_process(
    handle: &WinHandle,
    other_process: &WinHandle,
) -> Result<WinHandle, WinError> {
    dup_handle_to_process_with_flags(handle, other_process, DUPLICATE_SAME_ACCESS)
}

/// Duplicate a handle to the target process, closing the source handle.
fn move_handle_to_process(
    mut handle: WinHandle,
    other_process: &WinHandle,
) -> Result<WinHandle, WinError> {
    let result = dup_handle_to_process_with_flags(
        &handle,
        other_process,
        DUPLICATE_CLOSE_SOURCE | DUPLICATE_SAME_ACCESS,
    );
    // Since the handle was moved to another process, the original is no longer valid;
    // so we probably shouldn't try to close it explicitly?
    handle.take_raw();
    result
}

#[derive(Debug)]
struct WinHandle {
    handle: HANDLE,
    /// In a first process, for an end of a channel: which child reads what is sent through it
    /// (topic `transit-bound`).
    end: Option<broker::End>,
    /// Known to be a pipe opened for overlapped reads, on which `ReadFile` returns at once
    /// (topic `discard`). `false` also where that is not known.
    overlapped: bool,
}

unsafe impl Send for WinHandle {}
unsafe impl Sync for WinHandle {}

impl Default for WinHandle {
    fn default() -> WinHandle {
        WinHandle {
            handle: INVALID_HANDLE_VALUE,
            end: None,
            overlapped: false,
        }
    }
}

impl PartialEq for WinHandle {
    fn eq(&self, other: &WinHandle) -> bool {
        unsafe { CompareObjectHandles(self.handle, other.handle).into() }
    }
}

impl Drop for WinHandle {
    fn drop(&mut self) {
        if self.is_valid() {
            let result = unsafe { CloseHandle(self.take_raw()) };
            assert!(result.is_ok() || thread::panicking());
        }
    }
}

impl WinHandle {
    fn new(handle: HANDLE) -> WinHandle {
        WinHandle {
            handle,
            end: None,
            overlapped: false,
        }
    }

    fn invalid() -> WinHandle {
        WinHandle {
            handle: INVALID_HANDLE_VALUE,
            end: None,
            overlapped: false,
        }
    }

    fn is_valid(&self) -> bool {
        self.handle != INVALID_HANDLE_VALUE
    }

    fn as_raw(&self) -> HANDLE {
        self.handle
    }

    fn take_raw(&mut self) -> HANDLE {
        mem::replace(&mut self.handle, INVALID_HANDLE_VALUE)
    }

    fn take(&mut self) -> WinHandle {
        mem::take(self)
    }
}

/// Helper struct for all data being aliased by the kernel during async reads.
#[derive(Debug)]
struct AsyncData {
    /// File handle of the pipe on which the async operation is performed.
    handle: WinHandle,

    /// Meta-data for this async read operation, filled by the kernel.
    ///
    /// This must be on the heap, in order for its memory location --
    /// which is registered in the kernel during an async read --
    /// to remain stable even when the enclosing structure is passed around.
    ov: NoDebug<Box<Overlapped>>,

    /// Buffer for the kernel to store the results of the async read operation.
    ///
    /// The vector provided here needs to have some allocated yet unused space,
    /// i.e. `capacity()` needs to be larger than `len()`.
    /// If part of the vector is already filled, that is left in place;
    /// the new data will only be written to the unused space.
    buf: Vec<u8>,
}

/// What a read has on the heap: the kernel's part, and the number that the packet of its wait
/// names. The number is here so that a reader, which the router sends in a message, stays small.
struct Overlapped {
    ov: OVERLAPPED,
    read: usize,
}

impl Drop for Overlapped {
    fn drop(&mut self) {
        unsafe {
            if !self.ov.hEvent.is_invalid() {
                let result = CloseHandle(self.ov.hEvent);
                assert!(result.is_ok() || thread::panicking());
            }
        }
    }
}

impl Overlapped {
    fn new(ov: OVERLAPPED, read: usize) -> Self {
        Self { ov, read }
    }
}

impl Deref for Overlapped {
    type Target = OVERLAPPED;

    fn deref(&self) -> &Self::Target {
        &self.ov
    }
}

impl DerefMut for Overlapped {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.ov
    }
}

/// The manually reset event of a read. There is none when no handle or no memory is left.
fn read_event() -> Result<HANDLE, WinError> {
    #[cfg(test)]
    tests::fail_read_event_if_asked()?;
    unsafe { CreateEventA(None, true, false, None) }
}

/// A reader taken out of its set, with what its read ended with.
type EndedRead = (MessageReader, Result<(), WinIpcError>);

/// Main object keeping track of a receive handle and its associated state.
///
/// Implements blocking/nonblocking reads of messages from the handle.
#[derive(Debug)]
struct MessageReader {
    /// The pipe read handle.
    ///
    /// Note: this is only set while no async read operation
    /// is currently in progress with the kernel.
    /// When an async read is in progress,
    /// it is moved into the `async` sub-structure (see below)
    /// along with the other fields used for the async operation,
    /// to make sure they all stay in sync,
    /// and nothing else can meddle with the the pipe
    /// until the operation is completed.
    handle: WinHandle,

    /// Buffer for outstanding data, that has been received but not yet processed.
    ///
    /// Note: just like `handle` above,
    /// this is only set while no async read is in progress.
    /// When an async read is in progress,
    /// the receive buffer is aliased by the kernel;
    /// so we need to temporarily move it into an `AliasedCell`,
    /// thus making it inaccessible from safe code --
    /// see `async` below.
    /// We only move it back once the kernel signals completion of the async read.
    read_buf: Vec<u8>,

    /// Data used by the kernel during an async read operation.
    ///
    /// Note: Since this field only has a value
    /// when an async read operation is in progress
    /// (i.e. has been issued to the system, and not completed yet),
    /// this also serves as an indicator of the latter.
    ///
    /// WARNING: As the kernel holds mutable aliases of this data
    /// while an async read is in progress,
    /// it is crucial that it is never accessed in user space
    /// from the moment we issue an async read in `start_read()`,
    /// until the moment we process the event
    /// signalling completion of the async read in `notify_completion()`.
    ///
    /// Since Rust's type system is not aware of the kernel aliases,
    /// the compiler cannot guarantee exclusive access the way it normally would,
    /// i.e. any access to this value is inherently unsafe!
    /// We thus wrap it in an `AliasedCell`,
    /// making sure the data is only accessible from code marked `unsafe`;
    /// and only move it out when the kernel signals that the async read is done.
    r#async: Option<AliasedCell<AsyncData>>,

    /// Token identifying the reader/receiver within an `OsIpcReceiverSet`.
    ///
    /// This is returned to callers of `OsIpcReceiverSet.add()` and `OsIpcReceiverSet.select()`.
    ///
    /// `None` if this `MessageReader` is not part of any set.
    entry_id: Option<u64>,

    /// The number of the packet that the set has posted for this reader, if it has.
    ///
    /// See `OsIpcReceiverSet::keep()`.
    own_packet: Option<usize>,

    /// The port of the set that this reader is in.
    set_port: Option<SetPort>,

    /// The wait by which the set hears that the read in flight has ended.
    /// Only held: dropping it ends the wait.
    _wait: Option<WaitPacket>,

    /// A large message that was taken from the buffer and whose data has not all arrived.
    /// Nothing more is taken from the channel before it: the order of a channel.
    large: Option<Box<Large>>,
}

/// What a reader found in its buffer.
enum Taken {
    Whole(IpcMessage),
    /// A large message whose data is still in its pipe.
    Large(Box<Large>),
}

// We need to explicitly declare this, because of the raw pointer
// contained in the `OVERLAPPED` structure.
//
// Note: the `Send` claim is only really fulfilled
// as long as nothing can ever alias the aforementioned raw pointer.
// As explained in the documentation of the `async` field,
// this is a tricky condition (because of kernel aliasing),
// which we however need to uphold regardless of the `Send` property --
// so claiming `Send` should not introduce any additional issues.
unsafe impl Send for OsIpcReceiver {}

impl Drop for MessageReader {
    fn drop(&mut self) {
        // Before dropping the `ov` structure and read buffer,
        // make sure the kernel won't do any more async updates to them!
        self.cancel_io();
    }
}

impl MessageReader {
    fn new(handle: WinHandle) -> MessageReader {
        MessageReader {
            handle,
            read_buf: Vec::new(),
            r#async: None,
            entry_id: None,
            own_packet: None,
            set_port: None,
            _wait: None,
            large: None,
        }
    }

    fn take(&mut self) -> MessageReader {
        // This is currently somewhat inefficient,
        // because of the initialisation of things that won't be used.
        // Moving the data items of `MessageReader` into an enum will fix this,
        // as that way we will be able to just define a data-less `Invalid` case.
        mem::replace(self, MessageReader::new(WinHandle::invalid()))
    }

    /// Request the kernel to cancel a pending async I/O operation on this reader.
    ///
    /// Note that this only schedules the cancel request;
    /// but doesn't guarantee that the operation is done
    /// (and the buffers are no longer used by the kernel)
    /// before this method returns.
    ///
    /// A caller that wants to ensure the operation is really done,
    /// will need to wait using `fetch_async_result()`.
    /// (Or ask with `conclude_ended_read()` for readers in a set.)
    ///
    /// That holds as well if the kernel says that no operation was outstanding any more:
    /// the read has ended then, and what it brought is still to be fetched.
    fn issue_async_cancel(&mut self) {
        unsafe {
            let result = CancelIoEx(
                self.r#async.as_ref().unwrap().alias().handle.as_raw(),
                self.r#async
                    .as_ref()
                    .map(|a| std::ptr::addr_of!(a.alias().ov.0.deref().ov)),
            );

            if let Err(error) = result {
                // A cancel operation is not expected to fail.
                // If it does, callers are not prepared for that -- so we have to bail.
                //
                // Note that we should never ignore a failed cancel,
                // since that would affect further operations;
                // and the caller definitely must not free the aliased data in that case!
                //
                // `ERROR_NOT_FOUND` is the exception: the read ended before it could be cancelled.
                // It is then like any other read that has ended, and must be fetched like one
                // (topic `receiver-set-drop`). Its bytes have left the pipe and are in the buffer,
                // but are only counted when the result is fetched; and for a reader in a set, a
                // completion packet waits in the set's IOCP, which must still find its reader.
                assert!(error.code() == ERROR_NOT_FOUND.to_hresult());
            }
        }
    }

    fn cancel_io(&mut self) {
        if self.r#async.is_some() {
            // This doesn't work for readers in a receiver set.
            // (`fetch_async_result()` would hang indefinitely.)
            // Receiver sets have to handle cancellation specially,
            // and make sure they always do that *before* dropping readers.
            assert!(self.entry_id.is_none());

            self.issue_async_cancel();

            // If there is an operation still in flight, wait for it to complete.
            //
            // This will usually fail with `ERROR_OPERATION_ABORTED`;
            // but it could also return success, or some other error,
            // if the operation actually completed in the mean time.
            // We don't really care either way --
            // we just want to be certain there is no operation in flight any more.
            if self.r#async.is_some() {
                let _ = self.fetch_async_result(BlockingMode::Blocking);
            }
        }
    }

    /// Kick off an asynchronous read.
    ///
    /// When an async read is started successfully,
    /// the receive buffer is moved out of `read_buf`
    /// into the `AliasedCell<>` in `async`,
    /// thus making it inaccessible from safe code;
    /// it will only be moved back in `notify_completion()`.
    /// (See documentation of the `read_buf` and `async` fields.)
    fn start_read(&mut self) -> Result<(), WinIpcError> {
        // Nothing needs to be done if an async read operation is already in progress.
        if self.r#async.is_some() {
            return Ok(());
        }

        win32_trace!("[$ {:?}] start_read", self.handle);

        if self.read_buf.len() == self.read_buf.capacity() {
            self.read_buf.reserve(PIPE_BUFFER_SIZE);
        }

        unsafe {
            // This can fail, so it comes before the handle and the buffer are touched: the reader
            // then stays as it was, and can be read again (topic `read-event`).
            let mut overlapped: OVERLAPPED = mem::zeroed();
            // Create a manually reset event. The documentation for GetOverlappedResultEx
            // states you must do this in the remarks section.
            let event = read_event()?;
            // Another process may share this end, and the end may be on a completion port of
            // that process. With the low bit of the event's handle set, Windows queues nothing
            // for this read to the port of the end, which would tell that process the address
            // of the `OVERLAPPED`; the event is set as ever (topic `read-no-packet`).
            overlapped.hEvent = HANDLE((event.0 as usize | 1) as *mut _);
            // The number is that of no other read in the process. The address of the
            // `OVERLAPPED` and the value of the handle can both come back for a later read.
            let read = NEXT_READ.fetch_add(1, Ordering::Relaxed);
            let ov = NoDebug(Box::new(Overlapped::new(overlapped, read)));
            // A set hears of the end of the read from the event. The wait begins before the
            // read, so that the packets come in the order in which the reads end.
            self._wait = match self.set_port {
                Some(port) => Some(WaitPacket::new(
                    port,
                    event,
                    self.handle.as_raw().0 as usize,
                    read,
                )?),
                None => None,
            };

            // Temporarily extend the vector to span its entire capacity,
            // so we can safely sub-slice it for the actual read.
            let buf_len = self.read_buf.len();
            let buf_cap = self.read_buf.capacity();
            self.read_buf.set_len(buf_cap);

            // issue the read to the buffer, at the current length offset
            self.r#async = Some(AliasedCell::new(AsyncData {
                handle: self.handle.take(),
                ov,
                buf: std::mem::take(&mut self.read_buf),
            }));
            let result = {
                let async_data = self.r#async.as_mut().unwrap().alias_mut();
                let remaining_buf = &mut async_data.buf[buf_len..];
                ReadFile(
                    async_data.handle.as_raw(),
                    Some(remaining_buf),
                    None,
                    Some(&mut ***async_data.ov.deref_mut()),
                )
            };

            // Reset the vector to only expose the already filled part.
            //
            // This means that the async read
            // will actually fill memory beyond the exposed part of the vector.
            // While this use of a vector is officially sanctioned for such cases,
            // it still feel rather icky to me...
            //
            // On the other hand, this way we make sure
            // the buffer never appears to have more valid data
            // than what is actually present,
            // which could pose a potential danger in its own right.
            // Also, it avoids the need to keep a separate state variable --
            // which would bear some risk of getting out of sync.
            self.r#async
                .as_mut()
                .unwrap()
                .alias_mut()
                .buf
                .set_len(buf_len);

            match result.as_ref().map_err(|e| e.code()) {
                // Normally, for an async operation, a call like
                // `ReadFile` would return `false`, and the error code
                // would be `ERROR_IO_PENDING`.  But in some situations,
                // `ReadFile` can complete synchronously (returns `true`).
                // Its result is then fetched like any other. In a set,
                // `OsIpcReceiverSet::keep()` posts a packet of its own for
                // such a read, beside the one of the wait.
                Ok(_) => Ok(()),
                Err(err) => {
                    if err == ERROR_IO_PENDING.to_hresult() {
                        Ok(())
                    } else if err == ERROR_BROKEN_PIPE.to_hresult() {
                        win32_trace!("[$ {:?}] BROKEN_PIPE straight from ReadFile", self.handle);

                        let async_data = self.r#async.take().unwrap().into_inner();
                        self.handle = async_data.handle;
                        self.read_buf = async_data.buf;

                        Err(WinIpcError::ChannelClosed)
                    } else {
                        let async_data = self.r#async.take().unwrap().into_inner();
                        self.handle = async_data.handle;
                        self.read_buf = async_data.buf;

                        result.map_err(|e| e.into())
                    }
                },
            }
        }
    }

    /// How the read that was begun has ended; `None` if it has not, or if there is none. This
    /// never waits, and changes nothing.
    ///
    /// Only the `OVERLAPPED` of the read itself can say so: the kernel writes the final status
    /// into it when it is done with the memory of the read. That a completion packet has come
    /// does not say it (topic `packet-is-a-hint`).
    fn end_of_read(&self) -> Option<Result<(), WinError>> {
        unsafe {
            let async_data = self.r#async.as_ref()?.alias();
            let mut nbytes: u32 = 0;
            let io_result = GetOverlappedResult(
                async_data.handle.as_raw(),
                &***async_data.ov,
                &mut nbytes,
                false,
            );
            match io_result {
                Err(err) if err.code() == ERROR_IO_INCOMPLETE.to_hresult() => None,
                io_result => Some(io_result),
            }
        }
    }

    /// Conclude the read in flight if it has ended; `None` if it has not. This never waits.
    fn conclude_ended_read(&mut self) -> Option<Result<(), WinIpcError>> {
        let io_result = self.end_of_read()?;
        Some(unsafe { self.notify_completion(io_result) })
    }

    /// Called when the read in flight has ended.
    ///
    /// During its course, this method moves `async.buf` back into `read_buf`,
    /// thus making it accessible from normal code again;
    /// so `get_message()` can extract the received messages from the buffer.
    ///
    /// Invoking this is unsafe, since calling it in error
    /// while an async read is actually still in progress in the kernel
    /// would have catastrophic effects,
    /// as the `async` data is still mutably aliased by the kernel in that case!
    /// (See documentation of the `async` field.)
    ///
    /// Also, this method relies on `async` actually having valid data,
    /// i.e. nothing should modify its constituent fields
    /// between learning from the kernel that the read has ended
    /// and invoking this method.
    unsafe fn notify_completion(
        &mut self,
        io_result: Result<(), WinError>,
    ) -> Result<(), WinIpcError> {
        win32_trace!(
            "[$ {:?}] notify_completion",
            self.r#async.as_ref().unwrap().alias().handle
        );

        // Regardless whether the kernel reported success or error,
        // it doesn't have an async read operation in flight at this point anymore.
        // (And it's safe again to access the `async` data.)
        let async_data = self.r#async.take().unwrap().into_inner();
        self.handle = async_data.handle;
        let ov = async_data.ov;
        self.read_buf = async_data.buf;

        match io_result {
            Ok(()) => {},
            Err(err) => {
                if err.code() == ERROR_BROKEN_PIPE.to_hresult() {
                    // Remote end closed the channel.
                    return Err(WinIpcError::ChannelClosed);
                }
                return Err(err.into());
            },
        }

        let nbytes = ov.InternalHigh as u32;
        let offset = ov.Anonymous.Anonymous.Offset;

        assert!(offset == 0);

        let new_size = self.read_buf.len() + nbytes as usize;
        win32_trace!(
            "nbytes: {}, offset {}, buf len {}->{}, capacity {}",
            nbytes,
            offset,
            self.read_buf.len(),
            new_size,
            self.read_buf.capacity()
        );
        assert!(new_size <= self.read_buf.capacity());
        self.read_buf.set_len(new_size);

        Ok(())
    }

    /// Attempt to conclude an already issued async read operation.
    ///
    /// If successful, the result will be ready for picking up by `get_message()`.
    ///
    /// (`get_message()` might still yield nothing though,
    /// in case only part of the message was received in this read,
    /// and further read operations are necessary to get the rest.)
    ///
    /// In non-blocking mode, this may return with `WinError:NoData`,
    /// while the async operation remains in flight.
    /// The read buffer remains unavailable in that case,
    /// since it's still aliased by the kernel.
    /// (And there is nothing new to pick up anyway.)
    /// It will only become available again
    /// when `fetch_async_result()` returns successfully upon retry.
    /// (Or the async read is aborted with `cancel_io()`.)
    fn fetch_async_result(&mut self, blocking_mode: BlockingMode) -> Result<(), WinIpcError> {
        unsafe {
            // Get the overlapped result, blocking if we need to.
            let mut nbytes: u32 = 0;
            let timeout = match blocking_mode {
                BlockingMode::Blocking => INFINITE,
                BlockingMode::Nonblocking => 0,
                BlockingMode::Timeout(duration) => {
                    duration.as_millis().try_into().unwrap_or(INFINITE)
                },
            };
            let result = GetOverlappedResultEx(
                self.r#async.as_ref().unwrap().alias().handle.as_raw(),
                &***self.r#async.as_mut().unwrap().alias_mut().ov.deref(),
                &mut nbytes,
                timeout,
                false,
            );
            // The event is not reset here. A read that ends after the wait has given up has
            // set it, and whoever fetches that read next would wait for it for ever.
            #[cfg(test)]
            tests::after_read_wait();
            let io_result = if result.is_err() {
                let err = GetLastError();
                if blocking_mode != BlockingMode::Blocking && err == ERROR_IO_INCOMPLETE {
                    // Async read hasn't completed yet.
                    // Inform the caller, while keeping the read in flight.
                    return Err(WinIpcError::NoData);
                }
                // Timeout has elapsed, so we must cancel the read operation before proceeding
                if err.0 == WAIT_TIMEOUT.0 {
                    self.cancel_io();
                    return Err(WinIpcError::NoData);
                }
                // We pass err through to notify_completion so
                // that it can handle other errors.
                Err(WinError::new(err.to_hresult(), ""))
            } else {
                Ok(())
            };

            // Notify that the read completed, which will update the
            // read pointers
            self.notify_completion(io_result)
        }
    }

    /// Whether part of a message has arrived and not all of it. For a reader in no set, after
    /// a receive that returned `NoData`: no whole message waits in the buffer then.
    fn has_begun_message(&self) -> bool {
        // With a read in flight, what had arrived before it is in the buffer of that read. Only
        // its length is looked at, which the kernel does not write.
        let buffered = match &self.r#async {
            Some(read) => unsafe { read.alias() }.buf.len(),
            None => self.read_buf.len(),
        };
        self.large.is_some() || buffered > 0
    }

    /// The next message in the buffer. The data of a large one is left in its pipe.
    fn take_message(&mut self) -> Result<Option<Taken>, WinIpcError> {
        if let Some(large) = self.large.take() {
            return Ok(Some(Taken::Large(large)));
        }

        // Never touch the buffer while it's still mutably aliased by the kernel!
        if self.r#async.is_some() {
            return Ok(None);
        }

        // A sender of this library puts no more than one buffer of the pipe into a message
        // of this kind. Another length cannot be skipped, so the channel is at its end.
        if Message::stated_len(&self.read_buf).is_some_and(|len| len > PIPE_BUFFER_SIZE as u64) {
            return Err(WinIpcError::ChannelClosed);
        }

        let drain_bytes;
        let result;
        if let Some(message) = Message::from_bytes(&self.read_buf) {
            // The message leaves the buffer whether or not its handles can be had: a message
            // that failed once would fail for ever, and block the ones behind it.
            drain_bytes = Some(message.size());
            result = self.message_with_handles(&message).map(Some);
        } else {
            drain_bytes = None;
            result = Ok(None);
        }

        if let Some(size) = drain_bytes {
            // If the only valid bytes in the buffer are what we just
            // consumed, then just set the vector's length to 0.  This
            // avoids reallocations as in the drain() case, and is
            // a significant speedup.
            if self.read_buf.len() == size {
                self.read_buf.clear();
            } else {
                self.read_buf.drain(0..size);
            }
        }

        result
    }

    /// A message from the buffer as the receiver gets it: its data, and the handles that it
    /// brought, exchanged for handles of this process.
    fn message_with_handles(&self, message: &Message) -> Result<Taken, WinIpcError> {
        let Some(mut oob) = message.oob_message()? else {
            return Ok(Taken::Whole(IpcMessage::new(
                message.data().to_vec(),
                vec![],
                vec![],
            )));
        };

        if let Some((ticket, size)) = oob.big_data_receiver_ticket.take() {
            // The pipe alone: the other handles stay in the table while the message waits.
            let tickets = Tickets::new(oob);
            let pipe = broker::redeem(&[ticket])?
                .pop()
                .expect("one handle for each ticket");
            return Ok(Taken::Large(Box::new(Large {
                tickets,
                pipe: MessageReader::new(pipe),
                size,
            })));
        }

        let handles = oob.recover_handles()?;
        let data = message.data().to_vec();

        win32_trace!(
            "[$ {:?}] get_message success -> {} bytes, {} channels, {} shmems",
            self.handle,
            data.len(),
            handles.channel_handles.len(),
            handles.shmem_handles.len()
        );
        Ok(Taken::Whole(assemble(handles, data)?))
    }

    /// Afterwards a read is in flight, unless bytes wait in `read_buf`: those come first.
    fn add_to_iocp(&mut self, iocp: &WinHandle, entry_id: u64) -> Result<(), WinIpcError> {
        // A `try_recv` that found nothing leaves a read in flight, which was issued without the
        // IOCP and holds the handle. It must not cross into the set (topic `receiver-set-drop`).
        self.cancel_io();

        unsafe {
            assert!(self.entry_id.is_none());

            let completion_key = self.handle.as_raw().0;
            CreateIoCompletionPort(
                self.handle.as_raw(),
                Some(iocp.as_raw()),
                completion_key as usize,
                0,
            )?;
        }

        self.entry_id = Some(entry_id);
        self.set_port = Some(SetPort(iocp.as_raw()));

        if !self.read_buf.is_empty() || self.large.is_some() {
            return Ok(());
        }

        // The readers in the IOCP need to have async reads in flight,
        // so they can actually get completion events --
        // otherwise, a subsequent `select()` call would just hang indefinitely.
        self.start_read()
    }

    /// Specialized read for out-of-band data ports.
    ///
    /// Here the buffer size is known in advance,
    /// and the transfer doesn't have our typical message framing.
    ///
    /// Where `patience` does not wait for ever, it can return `NoData`; the next call then goes
    /// on where this one stopped.
    fn read_raw_sized(
        &mut self,
        size: usize,
        patience: &mut Patience,
    ) -> Result<Vec<u8>, WinIpcError> {
        // With a read in flight the buffer is with the kernel, and looks empty.
        while self.r#async.is_some() || self.read_buf.len() < size {
            // Grows with what arrives, not with what the sender says is still to come.
            let len = self.read_buf.len();
            if self.r#async.is_none() && self.read_buf.capacity() == len {
                let more = len.max(PIPE_BUFFER_SIZE).min(size - len);
                if self.read_buf.try_reserve_exact(more).is_err() {
                    // This process's own shortage, not the sender's: see `refused`.
                    return Err(WinError::new(
                        ERROR_NOT_ENOUGH_MEMORY.to_hresult(),
                        "no memory for the data of a message",
                    )
                    .into());
                }
            }
            let mode = patience.next_read()?;
            // Because our handle is asynchronous, we have to do a two-part read --
            // first issue the operation, then wait for its completion.
            match self.start_read() {
                Err(WinIpcError::ChannelClosed) => {
                    // If the helper channel closes unexpectedly
                    // (i.e. before supplying the expected amount of data),
                    // don't report that as a "sender closed" condition on the main channel:
                    // rather, fail with the actual raw error code.
                    return Err(WinError::new(ERROR_BROKEN_PIPE.to_hresult(), "ReadFile").into());
                },
                Err(err) => return Err(err),
                Ok(()) => {},
            };
            match self.fetch_async_result(mode) {
                Err(WinIpcError::ChannelClosed) => {
                    return Err(WinError::new(ERROR_BROKEN_PIPE.to_hresult(), "ReadFile").into());
                },
                Err(err) => return Err(err),
                Ok(()) => {},
            };
        }

        let mut data = std::mem::take(&mut self.read_buf);
        data.truncate(size);
        Ok(data)
    }

    /// Get raw handle of the receive port.
    ///
    /// This is only for debug tracing purposes, and must not be used for anything else.
    fn get_raw_handle(&self) -> HANDLE {
        self.handle.as_raw()
    }
}

#[derive(Clone, Copy, Debug)]
enum AtomicMode {
    Atomic,
    Nonatomic,
}

/// Write data to a handle.
///
/// In `Atomic` mode, it is an error if a single system call does not write all of the data. A
/// pipe that another process shares can be set by it to not wait (`PIPE_NOWAIT`), and a write to
/// it then writes less than asked when the pipe is full.
fn write_buf(handle: &WinHandle, bytes: &[u8], atomic: AtomicMode) -> Result<(), WinError> {
    let total = bytes.len();
    if total == 0 {
        return Ok(());
    }

    // The handle is opened for overlapped writes, so that a read that another process has under
    // way on the same file object does not hold the write up. A write of this library still
    // returns when Windows has taken the bytes.
    let event = WinHandle::new(unsafe { CreateEventA(None, true, false, None) }?);
    let mut written = 0;
    while written < total {
        let mut sz: u32 = 0;
        let bytes_to_write = &bytes[written..];
        // SAFETY: an `OVERLAPPED` of zeros is a valid one. It and `bytes` are not left before
        // `GetOverlappedResult` has said that the write is over.
        let mut overlapped: Box<OVERLAPPED> = Box::new(unsafe { mem::zeroed() });
        // The low bit: nothing is queued to a completion port that another process has put
        // the handle on (topic `read-no-packet`).
        overlapped.hEvent = HANDLE((event.as_raw().0 as usize | 1) as *mut _);
        match unsafe {
            WriteFile(
                handle.as_raw(),
                Some(bytes_to_write),
                None,
                Some(&mut *overlapped),
            )
        } {
            Err(error) if error.code() != ERROR_IO_PENDING.to_hresult() => return Err(error),
            _ => {},
        }
        loop {
            match unsafe { GetOverlappedResult(handle.as_raw(), &*overlapped, &mut sz, true) } {
                // Not over yet, although this asked to wait: ask again rather than leave.
                Err(error) if error.code() == ERROR_IO_INCOMPLETE.to_hresult() => {
                    thread::sleep(Duration::from_millis(1))
                },
                result => break result?,
            }
        }
        written += sz as usize;
        match atomic {
            AtomicMode::Atomic => {
                if written != total {
                    return Err(WinError::new(
                        ERROR_WRITE_FAULT.to_hresult(),
                        "a message was written only in part",
                    ));
                }
            },
            AtomicMode::Nonatomic => {
                win32_trace!(
                    "[c {:?}] ... wrote {} bytes, total {}/{} err {}",
                    handle.as_raw(),
                    sz,
                    written,
                    total,
                    WinError::from_thread()
                );
            },
        }
    }

    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum BlockingMode {
    Blocking,
    Nonblocking,
    Timeout(Duration),
}

/// How long one receive goes on reading (topic `channel-ends`). A sender can write in pieces of
/// any size without end, so a receive that must not wait is bounded here: `try_recv` by the
/// number of reads, `try_recv_timeout` by its deadline.
struct Patience {
    mode: BlockingMode,
    /// One time limit for the whole message, however many reads it takes.
    deadline: Option<Instant>,
    reads: usize,
}

impl Patience {
    fn new(mode: BlockingMode) -> Patience {
        let deadline = match mode {
            BlockingMode::Timeout(duration) => Instant::now().checked_add(duration),
            _ => None,
        };
        Patience {
            mode,
            deadline,
            reads: 0,
        }
    }

    /// How to wait for one more read, or `NoData` if there is to be none. What has arrived
    /// stays in the reader.
    fn next_read(&mut self) -> Result<BlockingMode, WinIpcError> {
        let now = Instant::now();
        let spent = match self.mode {
            BlockingMode::Blocking => false,
            BlockingMode::Nonblocking => self.reads >= MOST_READS_IN_A_PASS,
            // One read also with no time at all, to take what is there.
            BlockingMode::Timeout(_) => {
                self.reads > 0 && self.deadline.is_some_and(|end| now >= end)
            },
        };
        if spent {
            return Err(WinIpcError::NoData);
        }
        self.reads += 1;
        Ok(match self.deadline {
            // Rounded up to a whole millisecond, which is what Windows counts.
            Some(end) => BlockingMode::Timeout(
                end.saturating_duration_since(now) + Duration::from_nanos(999_999),
            ),
            None => self.mode,
        })
    }
}

#[derive(Debug)]
pub struct OsIpcReceiver {
    /// The receive handle and its associated state.
    ///
    /// We can't just deal with raw handles like in the other platform back-ends,
    /// since this implementation -- using plain pipes with no native packet handling --
    /// requires keeping track of various bits of receiver state,
    /// which must not be separated from the handle itself.
    ///
    /// Note: Inner mutability is necessary,
    /// since the `consume()` method needs to move out the reader
    /// despite only getting a shared reference to `self`.
    reader: RefCell<MessageReader>,
}

impl PartialEq for OsIpcReceiver {
    fn eq(&self, other: &OsIpcReceiver) -> bool {
        self.reader.borrow().handle == other.reader.borrow().handle
    }
}

impl OsIpcReceiver {
    fn from_handle(handle: WinHandle) -> OsIpcReceiver {
        OsIpcReceiver {
            reader: RefCell::new(MessageReader::new(handle)),
        }
    }

    fn new_named(pipe_name: &CString) -> Result<OsIpcReceiver, WinError> {
        unsafe {
            // create the pipe server
            // The name is new, so this is the server's end, which is opened for overlapped reads.
            let mut handle = WinHandle::new(create_duplex(pipe_name)?);
            handle.overlapped = true;

            Ok(OsIpcReceiver {
                reader: RefCell::new(MessageReader::new(handle)),
            })
        }
    }

    fn prepare_for_transfer(&self) -> Result<bool, WinError> {
        let mut reader = self.reader.borrow_mut();
        // cancel any outstanding IO request
        reader.cancel_io();
        // this is only okay if we have nothing in the read buf
        Ok(reader.read_buf.is_empty() && reader.large.is_none())
    }

    pub fn consume(&self) -> OsIpcReceiver {
        let mut reader = self.reader.borrow_mut();
        assert!(reader.r#async.is_none());
        OsIpcReceiver::from_handle(reader.handle.take())
    }

    // This is only used for recv/try_recv/try_recv_timeout.  When this is added to an IpcReceiverSet, then
    // the implementation in select() is used.  It does much the same thing, but across multiple
    // channels.
    fn receive_message(&self, blocking_mode: BlockingMode) -> Result<IpcMessage, WinIpcError> {
        let mut reader = self.reader.borrow_mut();
        assert!(
            reader.entry_id.is_none(),
            "receive_message is only valid before this OsIpcReceiver was added to a Set"
        );
        let mut patience = Patience::new(blocking_mode);
        // This function loops, because we may need to read multiple sets of bytes from the
        // pipe to receive a complete message. A sender can stop in the middle of one, so
        // only `recv` waits for the rest; what has arrived stays in the reader.
        loop {
            if let Some(mut large) = reader.large.take() {
                return match large.arrive(&mut patience) {
                    Err(WinIpcError::NoData) => {
                        reader.large = Some(large);
                        Err(WinIpcError::NoData)
                    },
                    // An error for that message, not for the channel.
                    result => Ok(result.unwrap_or_else(|error| refused(&error))),
                };
            }

            // First, try to fetch a message, in case we have one pending
            // in the reader's receive buffer
            match reader.take_message() {
                Ok(Some(Taken::Whole(ipc_message))) => return Ok(ipc_message),
                Ok(Some(Taken::Large(large))) => {
                    reader.large = Some(large);
                    continue;
                },
                Ok(None) => {},
                Err(WinIpcError::ChannelClosed) => return Err(WinIpcError::ChannelClosed),
                // As in `select()`: an error for that message, not for the channel.
                Err(error) => return Ok(refused(&error)),
            }

            // Then, issue a read if we don't have one already in flight.
            let mode = patience.next_read()?;
            reader.start_read()?;

            // Attempt to complete the read.
            //
            // May return `WinError::NoData` in non-blocking mode.
            // The async read remains in flight in that case;
            // and another attempt at getting a result
            // can be done the next time we are called.
            reader.fetch_async_result(mode)?;
        }
    }

    pub fn recv(&self) -> Result<IpcMessage, WinIpcError> {
        win32_trace!("recv");
        self.receive_message(BlockingMode::Blocking)
    }

    pub fn try_recv(&self) -> Result<IpcMessage, WinIpcError> {
        win32_trace!("try_recv");
        self.receive_message(BlockingMode::Nonblocking)
    }

    pub fn try_recv_timeout(&self, duration: Duration) -> Result<IpcMessage, WinIpcError> {
        win32_trace!("try_recv_timeout");
        self.receive_message(BlockingMode::Timeout(duration))
    }

    /// See `IpcReceiver::has_begun_message`.
    pub fn has_begun_message(&self) -> bool {
        self.reader.borrow().has_begun_message()
    }

    /// Do a pipe connect.
    ///
    /// Only used for one-shot servers.
    fn accept(&self) -> Result<(), WinError> {
        unsafe {
            let reader_borrow = self.reader.borrow();
            let handle = &reader_borrow.handle;
            // Boxing this to get a stable address is not strictly necesssary here,
            // since we are not moving the local variable around -- but better safe than sorry...
            let mut ov = AliasedCell::new(Box::new(mem::zeroed::<OVERLAPPED>()));
            let result = ConnectNamedPipe(handle.as_raw(), Some(ov.alias_mut().deref_mut()));

            // we should always get false with async IO
            assert!(result.is_err());
            let result = match GetLastError() {
                // did we successfully connect? (it's reported as an error [ok==false])
                ERROR_PIPE_CONNECTED => {
                    win32_trace!("[$ {:?}] accept (PIPE_CONNECTED)", handle.as_raw());
                    Ok(())
                },

                // This is a weird one -- if we create a named pipe (like we do
                // in new() ), the client connects, sends data, then drops its handle,
                // a Connect here will get ERROR_NO_DATA -- but there may be data in
                // the pipe that we'll be able to read.  So we need to go do some reads
                // like normal and wait until ReadFile gives us ERROR_NO_DATA.
                ERROR_NO_DATA => {
                    win32_trace!("[$ {:?}] accept (ERROR_NO_DATA)", handle.as_raw());
                    Ok(())
                },

                // the connect is pending; wait for it to complete
                ERROR_IO_PENDING => {
                    let mut nbytes: u32 = 0;
                    GetOverlappedResult(
                        handle.as_raw(),
                        ov.alias_mut().deref_mut(),
                        &mut nbytes,
                        true,
                    )
                },

                // Anything else signifies some actual I/O error.
                err => {
                    win32_trace!("[$ {:?}] accept error -> {:?}", handle.as_raw(), err);
                    Err(WinError::new(err.to_hresult(), "ConnectNamedPipe"))
                },
            };

            ov.into_inner();
            result
        }
    }

    /// Does a single explicitly-sized recv from the handle,
    /// consuming the receiver in the process.
    ///
    /// This is used for receiving data from the out-of-band big data buffer.
    #[cfg(test)]
    fn recv_raw(self, size: usize) -> Result<Vec<u8>, WinIpcError> {
        self.reader
            .into_inner()
            .read_raw_sized(size, &mut Patience::new(BlockingMode::Blocking))
    }
}

#[derive(Debug)]
pub struct OsIpcSender {
    handle: WinHandle,
}

impl Clone for OsIpcSender {
    fn clone(&self) -> OsIpcSender {
        OsIpcSender::from_handle(dup_handle(&self.handle).unwrap())
    }
}

impl OsIpcSender {
    pub fn connect(name: String) -> Result<OsIpcSender, WinError> {
        let pipe_name = make_pipe_name(&Uuid::parse_str(&name).unwrap());
        OsIpcSender::connect_named(&pipe_name)
    }

    /// Only Linux tells a sender how much is unread.
    pub fn unread_bytes(&self) -> io::Result<usize> {
        Err(io::ErrorKind::Unsupported.into())
    }

    pub fn get_max_fragment_size() -> usize {
        MAX_FRAGMENT_SIZE
    }

    fn from_handle(handle: WinHandle) -> OsIpcSender {
        OsIpcSender { handle }
    }

    /// Connect to a pipe server.
    fn connect_named(pipe_name: &CString) -> Result<OsIpcSender, WinError> {
        unsafe {
            let handle = create_duplex(pipe_name)?;

            win32_trace!("[c {:?}] connect_to_server success", handle);

            Ok(OsIpcSender::from_handle(WinHandle::new(handle)))
        }
    }

    fn get_pipe_server_process_id(&self) -> Result<u32, WinError> {
        unsafe {
            let mut server_pid = 0;
            GetNamedPipeServerProcessId(self.handle.as_raw(), &mut server_pid).map(|()| server_pid)
        }
    }

    fn needs_fragmentation(data_len: usize, oob: &OutOfBandMessage) -> bool {
        let oob_size = if oob.needs_to_be_sent() {
            postcard::experimental::serialized_size(oob).unwrap()
        } else {
            0
        };

        // make sure we don't have too much oob data to begin with
        assert!(
            (oob_size as usize) <= (PIPE_BUFFER_SIZE - mem::size_of::<MessageHeader>()),
            "too much oob data"
        );

        let bytes_left_for_data =
            (PIPE_BUFFER_SIZE - mem::size_of::<MessageHeader>()) - (oob_size as usize);
        data_len >= bytes_left_for_data
    }

    /// An internal-use-only send method that sends just raw data, with no header.
    #[allow(dead_code)]
    fn send_raw(&self, data: &[u8]) -> Result<(), WinError> {
        win32_trace!(
            "[c {:?}] writing {} bytes raw to (pid {}->{})",
            self.handle.as_raw(),
            data.len(),
            *CURRENT_PROCESS_ID,
            self.get_pipe_server_process_id()?
        );

        // Write doesn't need to be atomic,
        // since the pipe is exclusive for this message,
        // so we don't have to fear intermixing with parts of other messages.
        write_buf(&self.handle, data, AtomicMode::Nonatomic)
    }

    pub fn send(
        &self,
        data: &[u8],
        ports: Vec<OsIpcChannel>,
        shared_memory_regions: Vec<OsIpcSharedMemory>,
    ) -> Result<(), WinIpcError> {
        // We limit the max size we can send here; we can fix this
        // just by upping the header to be 2x u64 if we really want
        // to.
        assert!(data.len() <= u32::MAX as usize);

        // The handles that the message takes with it are deposited, all in one exchange,
        // and the message carries the tickets (see `broker`). The order here is the order
        // of `OutOfBandMessage::tickets_mut`.
        let mut transfers = Vec::with_capacity(shared_memory_regions.len() + ports.len() + 1);
        let mut oob = OutOfBandMessage {
            channel_tickets: vec![broker::NO_TICKET; ports.len()],
            shmem_tickets: Vec::with_capacity(shared_memory_regions.len()),
            big_data_receiver_ticket: None,
        };

        for shmem in &shared_memory_regions {
            // shmem.handle, shmem.length
            transfers.push(broker::Transfer::Copy(&shmem.handle, shmem.length as u64));
            oob.shmem_tickets
                .push((broker::NO_TICKET, shmem.length as u64));
        }

        for port in ports {
            match port {
                OsIpcChannel::Sender(s) => {
                    transfers.push(broker::Transfer::Move(s.handle));
                },
                OsIpcChannel::Receiver(r) => {
                    if !(r.prepare_for_transfer()?) {
                        // A child can leave a message unfinished, so this is no panic.
                        return Err(WinError::new(
                            ERROR_INVALID_DATA.to_hresult(),
                            "a receiver with an unfinished message cannot be sent",
                        )
                        .into());
                    }

                    let handle = r.reader.into_inner().handle.take();
                    transfers.push(broker::Transfer::Receiver(handle));
                },
            }
        }

        // Do we need to fragment?
        let big_data_sender: Option<OsIpcSender> =
            if OsIpcSender::needs_fragmentation(data.len(), &oob) {
                // We need to create a channel for the big data
                let (sender, receiver) = large_send::channel()?;

                // Put the receiver in the OOB data
                let handle = receiver.reader.into_inner().handle.take();
                transfers.push(broker::Transfer::Receiver(handle));
                oob.big_data_receiver_ticket = Some((broker::NO_TICKET, data.len() as u64));

                Some(sender)
            } else {
                None
            };

        let tickets = broker::deposit(transfers, self.handle.end.as_ref())?;
        for (place, ticket) in oob.tickets_mut().zip(&tickets) {
            *place = *ticket;
        }

        // If we need to send OOB data, serialize it
        let mut oob_data: Vec<u8> = vec![];
        if oob.needs_to_be_sent() {
            oob_data = postcard::to_allocvec(&oob).unwrap();
        }

        let in_band_data_len = if big_data_sender.is_none() {
            data.len()
        } else {
            0
        };
        let header = MessageHeader {
            data_len: in_band_data_len as u32,
            oob_len: oob_data.len() as u32,
        };
        let full_in_band_len = header.total_message_bytes_needed();
        assert!(full_in_band_len <= PIPE_BUFFER_SIZE);
        let mut full_message = Vec::<u8>::with_capacity(full_in_band_len);

        {
            let header_bytes = unsafe {
                slice::from_raw_parts(&header as *const _ as *const u8, mem::size_of_val(&header))
            };
            full_message.extend_from_slice(header_bytes);
        }

        // A child that does not read must not hold this thread up (see `outbox`).
        // A thread that may wait writes by itself, further down, if nothing is queued.
        if let Some((queue, load)) = self
            .handle
            .end
            .as_ref()
            .and_then(|end| end.write_later(&self.handle))
            .filter(|(queue, _)| !(outbox::may_wait() && queue.is_idle()))
        {
            let (reply, result) = if outbox::may_wait() {
                let (reply, result) = std::sync::mpsc::channel();
                (Some(reply), Some(result))
            } else {
                (None, None)
            };
            let large = big_data_sender.map(|sender| (sender, data.to_vec()));
            if large.is_none() {
                full_message.extend_from_slice(data);
            }
            full_message.extend_from_slice(&oob_data);
            let through =
                dup_handle(&self.handle).map_err(|error| large_send::take_back(&tickets, error))?;
            let letter = outbox::Letter {
                through: OsIpcSender::from_handle(through),
                message: full_message,
                large,
                tickets,
                reply,
            };
            outbox::post(queue, load, letter)?;
            if let Some(result) = result {
                result.recv().expect("the writer answers each message")?;
            }
            return Ok(());
        }

        if let Some(big_data_sender) = big_data_sender {
            full_message.extend_from_slice(&oob_data);
            assert!(full_message.len() == full_in_band_len);

            write_buf(&self.handle, &full_message, AtomicMode::Atomic)
                .map_err(|error| large_send::take_back(&tickets, error))?;
            large_send::write(self, &big_data_sender, data, &tickets)?;
        } else {
            full_message.extend_from_slice(data);
            full_message.extend_from_slice(&oob_data);
            assert!(full_message.len() == full_in_band_len);

            // Write needs to be atomic, since otherwise concurrent sending
            // could result in parts of different messages getting intermixed,
            // and the receiver would not be able to extract the individual messages.
            write_buf(&self.handle, &full_message, AtomicMode::Atomic)
                .map_err(|error| large_send::take_back(&tickets, error))?;
        }

        Ok(())
    }
}

/// A message of `data`, with the channels and the shared memory of `handles`.
fn assemble(handles: RecoveredHandles, data: Vec<u8>) -> Result<IpcMessage, WinIpcError> {
    let channels = handles
        .channel_handles
        .into_iter()
        .map(OsOpaqueIpcChannel::new)
        .collect();
    let mut shmems: Vec<OsIpcSharedMemory> = vec![];
    let mut shared_len = 0u64;
    for (handle, size) in handles.shmem_handles {
        shared_len = shared_len.saturating_add(size);
        if shared_len > MAX_SHARED_LEN as u64 {
            return Err(too_long("shared memory").into());
        }
        shmems.push(OsIpcSharedMemory::from_received_handle(
            handle,
            size as usize,
        )?);
    }
    Ok(IpcMessage::new(data, channels, shmems))
}

pub enum OsIpcSelectionResult {
    DataReceived(u64, IpcMessage),
    ChannelClosed(u64),
}

pub struct OsIpcReceiverSet {
    /// Our incrementor, for unique handle IDs.
    incrementor: RangeFrom<u64>,

    /// The IOCP that we select on.
    iocp: WinHandle,

    /// The set of receivers, stored as MessageReaders.
    ///
    /// Each has a read in flight, with a wait that tells the IOCP of its end, or a packet in
    /// the IOCP that the set has posted for it: see `keep()`.
    readers: Vec<MessageReader>,

    /// The number of the next packet that the set posts for a reader.
    next_own_packet: usize,

    /// Readers that got closed before adding them to the set, or that the set refused.
    ///
    /// These need to report a "closed" event on the next `select()` call.
    ///
    /// Only the `entry_id` is necessary for that.
    closed_readers: Vec<u64>,

    /// Unfinished messages and the channels that wait for them (topic `unfinished-message`).
    kept: Kept,

    /// How long an unfinished message may stand still.
    stall_limit: Option<Duration>,

    /// The most bytes that the unfinished messages of one group may have received.
    most_bytes: usize,

    /// `MOST_READS_IN_A_PASS`, but for a test.
    most_reads: usize,

    /// The channels added with `add_own`, which are never held for the unfinished messages of
    /// a group.
    own_channels: Vec<u64>,

    /// How many reads of unfinished messages the set has concluded.
    #[cfg(test)]
    pipe_reads: usize,
}

impl Drop for OsIpcReceiverSet {
    fn drop(&mut self) {
        // We need to cancel any in-flight read operations before we drop the receivers,
        // since otherwise the receivers' `Drop` implementation would try to cancel them --
        // but the implementation there doesn't work for receivers in a set...
        //
        // A reader that was added with bytes in its buffer has no read (see `keep()`).
        // The pipe of an unfinished message has one; its tickets are dropped here.
        self.readers.extend(
            mem::take(&mut self.kept.unfinished)
                .into_iter()
                .map(|unfinished| unfinished.pipe),
        );
        self.readers.retain(|reader| reader.r#async.is_some());
        for reader in &mut self.readers {
            reader.issue_async_cancel();
        }

        // Wait for any reads still in flight to complete,
        // thus freeing the associated async data.
        //
        // Whether a read has ended is asked of the read itself. A packet, whatever it tells of,
        // is only a reason to look again, and so is its absence (topic `packet-is-a-hint`).
        let started = Instant::now();
        loop {
            self.readers
                .retain_mut(|reader| reader.conclude_ended_read().is_none());
            if self.readers.is_empty() {
                break;
            }
            if started.elapsed() > TIME_TO_CANCEL {
                // The kernel may still write to the memory of these reads, so it is never freed.
                self.readers.drain(..).for_each(mem::forget);
                break;
            }
            let _ = self.next_packet(LOOK_AGAIN);
        }
    }
}

impl OsIpcReceiverSet {
    pub fn new() -> Result<OsIpcReceiverSet, WinError> {
        unsafe {
            let iocp = CreateIoCompletionPort(INVALID_HANDLE_VALUE, None, 0, 0)?;

            Ok(OsIpcReceiverSet {
                incrementor: 0..,
                iocp: WinHandle::new(iocp),
                readers: vec![],
                next_own_packet: 1,
                closed_readers: vec![],
                kept: Kept::default(),
                stall_limit: stall_limit(),
                most_bytes: MOST_BYTES_OF_A_GROUP,
                most_reads: MOST_READS_IN_A_PASS,
                own_channels: Vec::new(),
                #[cfg(test)]
                pipe_reads: 0,
            })
        }
    }

    pub fn add(&mut self, receiver: OsIpcReceiver) -> Result<u64, WinIpcError> {
        self.add_in_group(receiver, Group::default())
    }

    /// Like `add`, with whom the receiver's unfinished messages count against.
    pub fn add_in_group(
        &mut self,
        receiver: OsIpcReceiver,
        group: Group,
    ) -> Result<u64, WinIpcError> {
        // consume the receiver, and take the reader out
        let mut reader = receiver.reader.into_inner();

        let entry_id = self.incrementor.next().unwrap();
        self.kept.set_group(entry_id, group);

        // The handle may be whatever another process put into a message, and cannot be read at
        // all. That is the end of this receiver, and no error of the set: the next `select()`
        // reports it (topic `receiver-refused`).
        if let Err(err) = self.add_reader(&mut reader, entry_id) {
            self.ends_alone(&reader, &err);
            self.closed_readers.push(entry_id);
        }

        Ok(entry_id)
    }

    /// Like `add`, but a refusal is an error. For a receiver that this process made itself, and
    /// without which the set is of no use (topic `receiver-refused`).
    pub(crate) fn add_own(&mut self, receiver: OsIpcReceiver) -> Result<u64, WinIpcError> {
        let mut reader = receiver.reader.into_inner();
        let entry_id = self.incrementor.next().unwrap();
        self.own_channels.push(entry_id);
        self.add_reader(&mut reader, entry_id)?;
        Ok(entry_id)
    }

    /// Take the reader into the set. With an error it stays with the caller, and no read of it is
    /// in flight.
    fn add_reader(&mut self, reader: &mut MessageReader, entry_id: u64) -> Result<(), WinIpcError> {
        match reader.add_to_iocp(&self.iocp, entry_id) {
            Ok(()) => {
                win32_trace!(
                    "[# {:?}] ReceiverSet add {:?}, id {}",
                    self.iocp.as_raw(),
                    reader.get_raw_handle(),
                    entry_id
                );
                self.keep(reader)?;
            },
            Err(WinIpcError::ChannelClosed) => {
                // If the sender has already been closed, we need to stash this information,
                // so we can report the corresponding event in the next `select()` call.
                win32_trace!(
                    "[# {:?}] ReceiverSet add {:?} (closed), id {}",
                    self.iocp.as_raw(),
                    reader.get_raw_handle(),
                    entry_id
                );
                self.closed_readers.push(entry_id);
            },
            Err(err) => return Err(err),
        };

        Ok(())
    }

    /// Put a reader into the set, or back into it, once its next read has begun.
    ///
    /// The wait of a read queues its packet when the read ends. No packet comes for bytes that
    /// were in the buffer when the receiver was added, so the set posts one of its own for such
    /// a reader, and also for a read that has ended already: of two packets for one read, the
    /// second is passed over (topic `packet-is-a-hint`). The IOCP hands out its packets in the
    /// order in which they came, so messages of different channels are reported in the order in
    /// which they came, and a busy channel does not keep the others waiting.
    ///
    /// With an error the reader stays with the caller, and no read of it is in flight.
    fn keep(&mut self, reader: &mut MessageReader) -> Result<(), WinIpcError> {
        if reader.r#async.is_none() || reader.end_of_read().is_some() {
            let number = self.next_own_packet;
            self.next_own_packet = number.wrapping_add(1);
            let posted = unsafe {
                PostQueuedCompletionStatus(
                    self.iocp.as_raw(),
                    0,
                    OWN_PACKET,
                    Some(number as *const OVERLAPPED),
                )
            };
            if let Err(err) = posted {
                let _ = reader.conclude_ended_read();
                return Err(err.into());
            }
            reader.own_packet = Some(number);
        }
        self.readers.push(reader.take());
        Ok(())
    }

    /// Conclude an async read operation on any of the receivers in the set.
    ///
    /// This fetches a completion event from the set's IOCP;
    /// finds the matching `MessageReader`;
    /// removes it from the list of active readers
    /// (since no operation is in flight on this reader at this point);
    /// and notifies the reader of the completion event.
    ///
    /// An event that tells of no read of the set that has ended is passed over,
    /// and the wait goes on for the time that is left
    /// (topic `packet-is-a-hint`).
    ///
    /// If the IOCP call is successful, this returns the respective reader,
    /// along with an inner status describing the type of event received.
    /// This can be a success status, indicating data has been received,
    /// and is ready to be picked up with `get_message()` on the reader;
    /// an error status indicating that the sender connected to this receiver
    /// has closed the connection;
    /// or some other I/O error status.
    ///
    /// Unless a "closed" or another error status is returned,
    /// the respective reader remains a member of the set,
    /// and the caller should add it back to the list of active readers
    /// after kicking off a new read operation on it.
    fn fetch_iocp_result(&mut self, wait: u32) -> Result<Option<EndedRead>, WinError> {
        let started = Instant::now();
        loop {
            let left = if wait == INFINITE {
                INFINITE
            } else {
                let passed = started.elapsed().as_millis().try_into();
                wait.saturating_sub(passed.unwrap_or(u32::MAX))
            };
            let (completion_key, ov_ptr) = self.next_packet(left)?;
            if let Some(ended) = self.take_ended_reader(completion_key, ov_ptr) {
                return Ok(Some(ended));
            }
            if self.kept.is_read_of_a_pipe(completion_key, ov_ptr as usize) {
                return Ok(None);
            }
            let longest = Duration::from_millis(wait.into()) + TIME_FOR_OTHER_PACKETS;
            if wait != INFINITE && started.elapsed() > longest {
                return Err(HRESULT::from_win32(WAIT_TIMEOUT.0).into());
            }
        }
    }

    /// Take what can be had without waiting, and if that gives nothing wait once, for at most
    /// `wait` milliseconds or until an unfinished message is due. An error with `WAIT_TIMEOUT`
    /// says that `wait` has passed.
    fn turn(&mut self, wait: u32, results: &mut Vec<OsIpcSelectionResult>) -> Result<(), WinError> {
        self.new_pass();
        self.serve_ready(results);
        // Only now, after everything has been read, is a message known to stand still.
        self.drop_what_stands_still(results);
        self.serve_ready(results);
        if !results.is_empty() {
            return Ok(());
        }
        let time = self.wait_time(wait);
        self.about_to_wait();
        match self.fetch_iocp_result(time) {
            Ok(Some((reader, result))) => self.kept.ready.push_back(Ready::new(reader, result)),
            // A read of the pipe of an unfinished message has ended.
            Ok(None) => {},
            // The wait was cut short for an unfinished message.
            Err(error) if time < wait && error.code() == HRESULT::from_win32(WAIT_TIMEOUT.0) => {},
            Err(error) => return Err(error),
        }
        Ok(())
    }

    /// Whether there is nothing in the set.
    fn is_empty(&self) -> bool {
        self.readers.is_empty() && self.closed_readers.is_empty() && self.kept.is_empty()
    }

    /// Take the reader out of the set that a completion packet points to, and conclude its read.
    /// `None`, and nothing changes, if there is no such reader or its read has not ended.
    fn take_ended_reader(
        &mut self,
        completion_key: usize,
        ov_ptr: *mut OVERLAPPED,
    ) -> Option<EndedRead> {
        // Find the matching receiver
        let reader_index = self.readers.iter().position(|reader| {
            if completion_key == OWN_PACKET {
                return reader.own_packet == Some(ov_ptr as usize);
            }
            // The packet of a wait names the number of its read in place of an `OVERLAPPED`.
            reader.r#async.as_ref().is_some_and(|cell| {
                let async_data = unsafe { cell.alias() };
                async_data.handle.as_raw().0 as usize == completion_key
                    && async_data.ov.read == ov_ptr as usize
            })
        })?;

        // The packet is only a hint. What counts is what the read itself says.
        // A reader without a read has bytes in its buffer already.
        let reader = &mut self.readers[reader_index];
        let result = match reader.r#async {
            Some(_) => reader.conclude_ended_read()?,
            None => Ok(()),
        };
        reader.own_packet = None;

        // Remove the entry from the set for now -- we will re-add it later,
        // if we can successfully initiate another async read operation.
        let reader = self.readers.swap_remove(reader_index);
        win32_trace!(
            "[# {:?}] result for receiver {:?}",
            self.iocp.as_raw(),
            reader.get_raw_handle()
        );
        Some((reader, result))
    }

    /// Take the next completion packet, whatever it tells of: its key, and the value that it
    /// carries in place of the address of an `OVERLAPPED`. An error is one of the wait.
    fn next_packet(&self, wait: u32) -> Result<(usize, *mut OVERLAPPED), WinError> {
        unsafe {
            let mut nbytes: u32 = 0;
            let mut completion_key = 0;
            let mut ov_ptr: *mut OVERLAPPED = ptr::null_mut();
            // XXX use GetQueuedCompletionStatusEx to dequeue multiple CP at once!
            // Note: GetQueuedCompletionStatus with a non-zero wait time sometimes
            // returns a timeout error before the wait time has elapsed.
            let result = GetQueuedCompletionStatus(
                self.iocp.as_raw(),
                &mut nbytes,
                &mut completion_key,
                &mut ov_ptr,
                wait,
            );
            win32_trace!(
                "[# {:?}] GetQueuedCS -> ok:{} nbytes:{} key:{:?}",
                self.iocp.as_raw(),
                result.is_ok(),
                nbytes,
                completion_key
            );
            if let Err(err) = result {
                // If there is neither a key nor an OVERLAPPED, then the
                // function call itself failed or timed out.
                // Otherwise the packet is that of an operation that failed.
                if ov_ptr.is_null() && completion_key == 0 {
                    return Err(err);
                }
            }
            Ok((completion_key, ov_ptr))
        }
    }

    /// Whether a receiver whose read failed with `err` is at its end: it always is. It cannot be
    /// read any more, but that is no error of the set and the other receivers in it (topic
    /// `receiver-ends-alone`).
    fn ends_alone(&self, reader: &MessageReader, err: &WinIpcError) -> bool {
        win32_trace!(
            "[# {:?}] receiver {:?} ({:?}) cannot be read: {:?}",
            self.iocp.as_raw(),
            reader.get_raw_handle(),
            reader.entry_id,
            err
        );
        true
    }

    pub fn select(&mut self) -> Result<Vec<OsIpcSelectionResult>, WinIpcError> {
        assert!(!self.is_empty(), "selecting with no objects?");
        win32_trace!(
            "[# {:?}] select() with {} active and {} closed receivers",
            self.iocp.as_raw(),
            self.readers.len(),
            self.closed_readers.len()
        );

        // the ultimate results
        let mut selection_results = vec![];

        // Process any pending "closed" events
        // from channels that got closed before being added to the set,
        // and thus received "closed" notifications while being added.
        self.closed_readers.drain(..).for_each(|entry_id| {
            self.kept.forget(entry_id);
            selection_results.push(OsIpcSelectionResult::ChannelClosed(entry_id))
        });

        // Do this in a loop, because we may need to dequeue multiple packets to
        // read a complete message.
        while selection_results.is_empty() {
            self.turn(INFINITE, &mut selection_results)?;
        }

        win32_trace!("select() -> {} results", selection_results.len());
        Ok(selection_results)
    }

    pub fn try_select(&mut self) -> Result<Vec<OsIpcSelectionResult>, OsTrySelectError> {
        self.try_select_wait(0)
    }

    pub fn try_select_timeout(
        &mut self,
        duration: Duration,
    ) -> Result<Vec<OsIpcSelectionResult>, OsTrySelectError> {
        // Since try_select_wait sometimes returns prematurely, loop until it returns
        // an error or the specified duration has elapsed.
        let mut remaining = duration;
        loop {
            let entry = std::time::Instant::now();
            let v = self.try_select_wait(remaining.as_millis().try_into().unwrap_or(INFINITE));
            match v {
                Err(OsTrySelectError::Empty) => {
                    let rem = remaining.checked_sub(entry.elapsed());
                    if rem.is_none() {
                        return v;
                    }
                    remaining = rem.unwrap();
                },
                _ => return v,
            }
        }
    }

    // try_select_wait sometimes returns a timeout error before the wait time has expired.
    fn try_select_wait(
        &mut self,
        wait: u32,
    ) -> Result<Vec<OsIpcSelectionResult>, OsTrySelectError> {
        if self.is_empty() {
            thread::sleep(Duration::from_millis(wait as u64));
            // The set is still empty since the current method is &mut self amd receivers
            // does not have interior mutability.
            win32_trace!(
                "[# {:?}] try_select_wait with 0 active and 0 closed receivers returning Empty",
                self.iocp.as_raw()
            );
            return Err(OsTrySelectError::Empty);
        }
        win32_trace!(
            "[# {:?}] try_select_wait() with {} active and {} closed receivers",
            self.iocp.as_raw(),
            self.readers.len(),
            self.closed_readers.len()
        );

        // the ultimate results
        let mut selection_results = vec![];

        // Process any pending "closed" events
        // from channels that got closed before being added to the set,
        // and thus received "closed" notifications while being added.
        self.closed_readers.drain(..).for_each(|entry_id| {
            self.kept.forget(entry_id);
            selection_results.push(OsIpcSelectionResult::ChannelClosed(entry_id))
        });

        // Do this in a loop, because we may need to dequeue multiple packets to
        // read a complete message.
        let started = Instant::now();
        while selection_results.is_empty() {
            let left = if wait == INFINITE {
                INFINITE
            } else {
                let passed = started.elapsed().as_millis().try_into();
                wait.saturating_sub(passed.unwrap_or(u32::MAX))
            };
            match self.turn(left, &mut selection_results) {
                Ok(()) => {},
                // If operation timed out, return empty vector of results.
                // Note: sometimes fetch_iocp_result returns a timeout error prematurely.
                Err(winerr) if winerr.code() == HRESULT::from_win32(WAIT_TIMEOUT.0) => break,
                Err(winerr) => return Err(OsTrySelectError::IoError(winerr.into())),
            }
            // Packets of which nothing comes do not make the wait longer.
            let longest = Duration::from_millis(wait.into()) + TIME_FOR_OTHER_PACKETS;
            if wait != INFINITE && started.elapsed() > longest {
                break;
            }
        }

        if selection_results.is_empty() {
            win32_trace!("try_select_wait() -> Empty");
            Err(OsTrySelectError::Empty)
        } else {
            win32_trace!("try_select_wait() -> {} results", selection_results.len());
            Ok(selection_results)
        }
    }
}

impl OsIpcSelectionResult {
    pub fn unwrap(self) -> (u64, IpcMessage) {
        match self {
            OsIpcSelectionResult::DataReceived(id, ipc_message) => (id, ipc_message),
            OsIpcSelectionResult::ChannelClosed(id) => {
                panic!(
                    "OsIpcSelectionResult::unwrap(): receiver ID {} was closed!",
                    id
                )
            },
        }
    }
}

fn too_long(what: &str) -> WinError {
    WinError::new(
        ERROR_INVALID_DATA.to_hresult(),
        format!("more {what} than a message may bring"),
    )
}

/// `SECTION_BASIC_INFORMATION`, what `NtQuerySection` says of a section in its class 0.
#[repr(C)]
#[derive(Default)]
struct SectionBasicInformation {
    base_address: usize,
    attributes: u32,
    maximum_size: i64,
}

#[link(name = "ntdll")]
extern "system" {
    fn NtQuerySection(
        section: HANDLE,
        class: i32,
        information: *mut SectionBasicInformation,
        length: usize,
        returned: *mut usize,
    ) -> NTSTATUS;
}

/// Whether `handle` is a section as [`OsIpcSharedMemory::new`] makes it: memory of the page file,
/// committed, and nothing else. A handle that is no section, or that may not be asked, is not.
fn is_of_our_kind(handle: &WinHandle) -> bool {
    let mut information = SectionBasicInformation::default();
    let status = unsafe {
        NtQuerySection(
            handle.as_raw(),
            0,
            &mut information,
            mem::size_of::<SectionBasicInformation>(),
            ptr::null_mut(),
        )
    };
    status.is_ok() && information.attributes == SEC_COMMIT.0
}

#[derive(Debug)]
pub struct OsIpcSharedMemory {
    handle: WinHandle,
    view_handle: MEMORY_MAPPED_VIEW_ADDRESS,
    length: usize,
}

unsafe impl Send for OsIpcSharedMemory {}
unsafe impl Sync for OsIpcSharedMemory {}

impl Drop for OsIpcSharedMemory {
    fn drop(&mut self) {
        unsafe {
            let result = UnmapViewOfFile(self.view_handle);
            assert!(result.is_ok() || thread::panicking());
        }
    }
}

impl Clone for OsIpcSharedMemory {
    /// Panics where [`OsIpcSharedMemory::try_clone`] returns an error.
    fn clone(&self) -> OsIpcSharedMemory {
        self.try_clone().expect("copying shared memory")
    }
}

impl PartialEq for OsIpcSharedMemory {
    fn eq(&self, other: &OsIpcSharedMemory) -> bool {
        self.handle == other.handle
    }
}

impl Deref for OsIpcSharedMemory {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &[u8] {
        assert!(!self.view_handle.Value.is_null() && self.handle.is_valid());
        unsafe { slice::from_raw_parts(self.view_handle.Value as _, self.length) }
    }
}

impl OsIpcSharedMemory {
    /// # Safety
    ///
    /// This is safe if there is only one reader/writer on the data.
    /// User can achieve this by not cloning [`IpcSharedMemory`]
    /// and serializing/deserializing only once.
    #[inline]
    pub unsafe fn deref_mut(&mut self) -> &mut [u8] {
        assert!(!self.view_handle.Value.is_null() && self.handle.is_valid());
        unsafe { slice::from_raw_parts_mut(self.view_handle.Value as _, self.length) }
    }

    pub fn take(self) -> Option<Vec<u8>> {
        Some((*self).to_vec())
    }
}

impl OsIpcSharedMemory {
    fn new(length: usize) -> io::Result<OsIpcSharedMemory> {
        if length >= u32::MAX as usize {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "shared memory is limited to less than 4 GiB",
            ));
        }
        unsafe {
            let (lhigh, llow) = (length.checked_shr(32).unwrap_or(0) as u32, length as u32);
            let handle = CreateFileMappingA(
                INVALID_HANDLE_VALUE,
                None,
                PAGE_READWRITE | SEC_COMMIT,
                lhigh,
                llow,
                None,
            )?;

            Ok(OsIpcSharedMemory::from_handle(
                WinHandle::new(handle),
                length,
            )?)
        }
    }

    // There is no easy way to query the size of the mapping -- you
    // can use NtQuerySection, but that's an undocumented NT kernel
    // API.  Instead we'll just always pass the length along.
    //
    // This function takes ownership of the handle, and will close it
    // when finished.
    /// The region of a message: the length is what its sender wrote, and the section may be
    /// smaller, or only reserved. Reading beyond what is committed would end this process.
    fn from_received_handle(
        handle: WinHandle,
        length: usize,
    ) -> Result<OsIpcSharedMemory, WinError> {
        // Before it is mapped: only the kind of section that `new` makes is used.
        if !is_of_our_kind(&handle) {
            return Err(WinError::new(
                ERROR_INVALID_DATA.to_hresult(),
                "shared memory is not of the kind that this library makes",
            ));
        }
        let region = OsIpcSharedMemory::from_handle(handle, length)?;
        let mut information = MEMORY_BASIC_INFORMATION::default();
        let written = unsafe {
            VirtualQuery(
                Some(region.view_handle.Value),
                &mut information,
                mem::size_of::<MEMORY_BASIC_INFORMATION>(),
            )
        };
        // Committed pages of a mapped view cannot be taken back, so this cannot be raced.
        if written == 0
            || information.State != MEM_COMMIT
            || information.Type != MEM_MAPPED
            || information.RegionSize < length
        {
            return Err(WinError::new(
                ERROR_INVALID_DATA.to_hresult(),
                "shared memory is not as long as stated",
            ));
        }
        Ok(region)
    }

    fn from_handle(handle: WinHandle, length: usize) -> Result<OsIpcSharedMemory, WinError> {
        unsafe {
            // As long as stated and no longer: a section can be far larger than what its
            // sender says. A length of 0 would map all of it.
            let address = MapViewOfFile(handle.as_raw(), FILE_MAP_ALL_ACCESS, 0, 0, length.max(1));
            if address.Value.is_null() {
                return Err(WinError::from_thread());
            }

            Ok(OsIpcSharedMemory {
                handle,
                view_handle: address,
                length,
            })
        }
    }

    /// Panics where [`OsIpcSharedMemory::try_from_byte`] returns an error.
    pub fn from_byte(byte: u8, length: usize) -> OsIpcSharedMemory {
        Self::try_from_byte(byte, length).expect("making shared memory")
    }

    /// Panics where [`OsIpcSharedMemory::try_from_bytes`] returns an error.
    pub fn from_bytes(bytes: &[u8]) -> OsIpcSharedMemory {
        Self::try_from_bytes(bytes).expect("making shared memory")
    }

    /// A second handle and view of the region; an error if either cannot be made.
    pub fn try_clone(&self) -> io::Result<OsIpcSharedMemory> {
        let handle = dup_handle(&self.handle)?;
        Ok(OsIpcSharedMemory::from_handle(handle, self.length)?)
    }

    pub fn try_from_byte(byte: u8, length: usize) -> io::Result<OsIpcSharedMemory> {
        let mem = OsIpcSharedMemory::new(length)?;
        unsafe {
            for element in slice::from_raw_parts_mut(mem.view_handle.Value as _, mem.length) {
                *element = byte;
            }
        }
        Ok(mem)
    }

    pub fn try_from_bytes(bytes: &[u8]) -> io::Result<OsIpcSharedMemory> {
        let mem = OsIpcSharedMemory::new(bytes.len())?;
        unsafe {
            ptr::copy_nonoverlapping(bytes.as_ptr(), mem.view_handle.Value as _, bytes.len());
        }
        Ok(mem)
    }
}

pub struct OsIpcOneShotServer {
    receiver: OsIpcReceiver,
}

impl OsIpcOneShotServer {
    pub fn new() -> Result<(OsIpcOneShotServer, String), WinError> {
        let pipe_id = make_pipe_id();
        let pipe_name = make_pipe_name(&pipe_id);
        let receiver = OsIpcReceiver::new_named(&pipe_name)?;
        Ok((OsIpcOneShotServer { receiver }, pipe_id.to_string()))
    }

    pub fn accept(self) -> Result<(OsIpcReceiver, IpcMessage), WinIpcError> {
        let receiver = self.receiver;
        receiver.accept()?;
        let ipc_message = receiver.recv()?;
        Ok((receiver, ipc_message))
    }
}

pub enum OsIpcChannel {
    Sender(OsIpcSender),
    Receiver(OsIpcReceiver),
}

#[derive(Debug)]
pub struct OsOpaqueIpcChannel {
    handle: WinHandle,
}

impl Drop for OsOpaqueIpcChannel {
    fn drop(&mut self) {
        // What nobody took with `to_sender()` or `to_receiver()` is closed with its handle:
        // the channels of a message that was not read, or not read to its end.
    }
}

impl OsOpaqueIpcChannel {
    fn new(handle: WinHandle) -> OsOpaqueIpcChannel {
        OsOpaqueIpcChannel { handle }
    }

    pub fn to_receiver(&mut self) -> OsIpcReceiver {
        OsIpcReceiver::from_handle(self.handle.take())
    }

    pub fn to_sender(&mut self) -> OsIpcSender {
        OsIpcSender::from_handle(self.handle.take())
    }
}

#[derive(Debug, Error)]
pub enum WinIpcError {
    #[error("Windows Error {0}.")]
    WinError(#[from] WinError),
    #[error("Channel Closed.")]
    ChannelClosed,
    #[error("No Data.")]
    NoData,
}

/// A message that could not be taken, with whose doing that is: this process's when it has no
/// memory, handle or other resource left (to map a region or to read the data of a large
/// message), else the sender's.
fn refused(error: &WinIpcError) -> IpcMessage {
    let out_of_room = [
        ERROR_TOO_MANY_OPEN_FILES,
        ERROR_NOT_ENOUGH_MEMORY,
        ERROR_OUTOFMEMORY,
        ERROR_NO_SYSTEM_RESOURCES,
        ERROR_COMMITMENT_LIMIT,
    ];
    match error {
        WinIpcError::WinError(error)
            if out_of_room
                .iter()
                .any(|code| error.code() == code.to_hresult()) =>
        {
            IpcMessage::untaken()
        },
        _ => IpcMessage::unreadable(),
    }
}

impl WinIpcError {
    pub fn channel_is_closed(&self) -> bool {
        matches!(self, Self::ChannelClosed)
    }
}

impl From<WinIpcError> for crate::IpcError {
    fn from(error: WinIpcError) -> Self {
        match error {
            WinIpcError::ChannelClosed => crate::IpcError::Disconnected,
            e => crate::IpcError::Io(io::Error::from(e)),
        }
    }
}

impl From<WinIpcError> for crate::TryRecvError {
    fn from(error: WinIpcError) -> Self {
        match error {
            WinIpcError::ChannelClosed => {
                crate::TryRecvError::IpcError(crate::IpcError::Disconnected)
            },
            WinIpcError::NoData => crate::TryRecvError::Empty,
            e => crate::TryRecvError::IpcError(crate::IpcError::Io(io::Error::from(e))),
        }
    }
}

impl From<WinIpcError> for io::Error {
    fn from(error: WinIpcError) -> io::Error {
        match error {
            WinIpcError::ChannelClosed => {
                // This is the error code we originally got from the Windows API
                // to signal the "channel closed" (no sender) condition --
                // so hand it back to the Windows API to create an appropriate `Error` value.
                io::Error::from_raw_os_error(ERROR_BROKEN_PIPE.0 as i32)
            },
            WinIpcError::NoData => io::Error::new(
                io::ErrorKind::WouldBlock,
                "Win channel has no data available",
            ),
            WinIpcError::WinError(err) => io::Error::from_raw_os_error(err.code().0),
        }
    }
}
