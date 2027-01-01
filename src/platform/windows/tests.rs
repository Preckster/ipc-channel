// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! Tests of how handles travel on Windows (the module `broker`). They take the place of
//! ipc-channel's tests of `recover_handles`, which opened the other process; nothing does that
//! any more.

use std::cell::Cell;
use std::io;
use std::mem;
use std::os::windows::io::{AsRawHandle, BorrowedHandle, FromRawHandle, OwnedHandle};
use std::process::Child;
use std::slice;
use std::sync::{mpsc, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant};

use windows::core::PCSTR;
use windows::Win32::Foundation::{
    CloseHandle, CompareObjectHandles, DuplicateHandle, GetLastError, SetLastError,
    DUPLICATE_HANDLE_OPTIONS, ERROR_ACCESS_DENIED, ERROR_BROKEN_PIPE, ERROR_COMMITMENT_LIMIT,
    ERROR_INVALID_DATA, ERROR_INVALID_HANDLE, ERROR_NOT_ENOUGH_MEMORY, ERROR_NOT_ENOUGH_QUOTA,
    ERROR_NOT_FOUND, ERROR_NO_SYSTEM_RESOURCES, ERROR_OUTOFMEMORY, ERROR_TOO_MANY_OPEN_FILES,
    HANDLE, INVALID_HANDLE_VALUE, WIN32_ERROR,
};
use windows::Win32::Storage::FileSystem::{
    FILE_FLAG_OVERLAPPED, FILE_GENERIC_WRITE, PIPE_ACCESS_DUPLEX,
};
use windows::Win32::System::Memory::{
    CreateFileMappingA, VirtualQuery, MEMORY_BASIC_INFORMATION, PAGE_READWRITE, SEC_RESERVE,
};
use windows::Win32::System::Pipes::{CreateNamedPipeA, PIPE_READMODE_MESSAGE, PIPE_TYPE_MESSAGE};
use windows::Win32::System::Threading::{CreateEventA, GetCurrentProcess, GetProcessHandleCount};
use windows::Win32::System::IO::CreateIoCompletionPort;

use super::broker::testing::{deposit_own_control_pipe, duplicate_child_end, is_in_table, Client};
use super::broker::{self, ChildLink, Ticket, Transfer};
use super::{
    channel, make_pipe_id, make_pipe_name, write_buf, AtomicMode, MessageHeader, OsIpcChannel,
    OsIpcOneShotServer, OsIpcReceiver, OsIpcReceiverSet, OsIpcSelectionResult, OsIpcSender,
    OsTrySelectError, OutOfBandMessage, WinHandle, WinIpcError, PIPE_BUFFER_SIZE,
};
use crate::ipc::{self, IpcMessage, IpcReceiver, IpcSender};
use crate::platform::limits::{MAX_MESSAGE_LEN, MAX_SHARED_LEN};
use crate::platform::OsIpcSharedMemory;
use crate::test::{get_channel_name_arg, spawn_server, spawn_server_inheriting};

/// How long a test waits for the other process before it gives up. A test that waited for ever
/// would hold up the whole run.
const PATIENCE: Duration = Duration::from_secs(60);

#[path = "child_channel_tests.rs"]
mod child_channel;

#[path = "read_no_packet_tests.rs"]
mod read_no_packet;

#[path = "set_no_packet_tests.rs"]
mod set_no_packet;

/// An object to have a handle to. Any kind will do: the table does not look at it.
fn new_event() -> WinHandle {
    WinHandle::new(unsafe { CreateEventA(None, false, false, None) }.expect("an event"))
}

fn number_of(handle: &WinHandle) -> u64 {
    handle.as_raw().0 as usize as u64
}

fn same_object(number: u64, handle: &WinHandle) -> bool {
    unsafe { CompareObjectHandles(HANDLE(number as usize as _), handle.as_raw()) }.as_bool()
}

fn close(number: u64) {
    unsafe { CloseHandle(HANDLE(number as usize as _)) }.expect("the handle can be closed");
}

/// A link whose "child" is this process itself, and a client for the child's end. The first
/// process's side does what it does for a real child: it copies handles out of and into the
/// process whose handle it was given.
fn link_to_this_process() -> Client {
    let link = ChildLink::new().expect("a control pipe");
    let client = Client::new(duplicate_child_end(&link));
    // `GetCurrentProcess` gives the number that means "this process"; `serve` makes a real
    // handle from it.
    let this_process = unsafe { BorrowedHandle::borrow_raw(GetCurrentProcess().0) };
    link.serve(this_process).expect("the link is served");
    client
}

#[test]
fn a_region_too_long_for_a_mapping_is_an_error() {
    // Refused by its length alone: no memory of that size is asked for.
    let error = OsIpcSharedMemory::try_from_byte(1, u32::MAX as usize).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
}

#[test]
fn a_ticket_gives_the_handle_back_once() {
    let events = [new_event(), new_event(), new_event()];
    let numbers: Vec<u64> = events.iter().map(number_of).collect();

    let transfers = events.into_iter().map(Transfer::Move).collect();
    let tickets = broker::deposit(transfers, None).unwrap();
    assert_eq!(tickets.len(), 3);
    assert!(tickets[0] != tickets[1] && tickets[1] != tickets[2] && tickets[0] != tickets[2]);

    // In the first process a handle that moves is not copied: it is the same handle.
    let handles = broker::redeem(&tickets).unwrap();
    let redeemed: Vec<u64> = handles.iter().map(number_of).collect();
    assert_eq!(redeemed, numbers);

    let again = broker::redeem(&tickets).unwrap_err();
    assert_eq!(again.code(), ERROR_NOT_FOUND.to_hresult());
}

#[test]
fn a_copy_leaves_the_sender_its_handle() {
    let event = new_event();
    let tickets = broker::deposit(vec![Transfer::Copy(&event, 0)], None).unwrap();
    let handles = broker::redeem(&tickets).unwrap();
    assert_ne!(number_of(&handles[0]), number_of(&event));
    assert!(handles[0] == event, "both are handles to the same object");
    // Dropping both closes two handles; a handle that was closed twice would fail the drop.
}

#[test]
fn a_ticket_that_was_never_given_out_fails_the_redemption() {
    let transfers = vec![Transfer::Move(new_event()), Transfer::Move(new_event())];
    let tickets = broker::deposit(transfers, None).unwrap();
    let unknown: Ticket = [0xA5; 16];

    let error = broker::redeem(&[tickets[0], unknown, tickets[1]]).unwrap_err();
    assert_eq!(error.code(), ERROR_NOT_FOUND.to_hresult());

    // The handles of the others were taken out and closed, before the unknown ticket and after
    // it: nothing of the message stays in the table.
    for ticket in &tickets {
        assert!(!is_in_table(ticket));
    }
}

#[test]
fn a_redemption_that_fails_gives_every_place_back() {
    const MOST: usize = broker::MOST_IN_TRANSIT_FOR_A_CHILD;
    let _alone = counting_handles();
    let mut child = link_to_this_process();
    let event = new_event();

    let tickets = child.deposit(&[number_of(&event); 2]).unwrap();
    let unknown: Ticket = [0xA5; 16];
    let error = broker::redeem(&[tickets[0], unknown, tickets[1]]).unwrap_err();
    assert_eq!(error.code(), ERROR_NOT_FOUND.to_hresult());

    // The child may have as many in transit as before the message.
    let all = child
        .deposit(&vec![number_of(&event); MOST])
        .expect("no place is still taken");
    drop(broker::redeem(&all).unwrap());
}

#[test]
fn an_invalid_handle_travels_as_one() {
    let tickets = broker::deposit(vec![Transfer::Move(WinHandle::invalid())], None).unwrap();
    let handles = broker::redeem(&tickets).unwrap();
    assert!(!handles[0].is_valid());
}

#[test]
fn a_child_deposits_and_the_first_process_redeems() {
    let mut child = link_to_this_process();
    let event = new_event();

    let tickets = child.deposit(&[number_of(&event)]).unwrap();
    // The first process copied the handle out of the child, which still has its own.
    let handles = broker::redeem(&tickets).unwrap();
    assert_ne!(number_of(&handles[0]), number_of(&event));
    assert!(handles[0] == event);
}

#[test]
fn the_first_process_deposits_and_a_child_redeems() {
    let mut child = link_to_this_process();
    let event = new_event();

    let tickets = broker::deposit(vec![Transfer::Copy(&event, 0)], None).unwrap();
    let numbers = child.redeem(&tickets).unwrap();
    assert!(same_object(numbers[0], &event));
    close(numbers[0]);

    // Once only, here too.
    assert!(child.redeem(&tickets).is_err());
}

#[test]
fn one_child_deposits_and_another_redeems() {
    let mut sender = link_to_this_process();
    let mut receiver = link_to_this_process();
    let event = new_event();

    let tickets = sender.deposit(&[number_of(&event)]).unwrap();
    let numbers = receiver.redeem(&tickets).unwrap();
    assert!(same_object(numbers[0], &event));
    close(numbers[0]);
}

#[test]
fn an_invalid_handle_travels_as_one_through_a_child() {
    let mut child = link_to_this_process();
    let tickets = child.deposit(&[u64::MAX]).unwrap();
    assert_eq!(child.redeem(&tickets).unwrap(), [u64::MAX]);
}

#[test]
fn the_first_process_refuses_numbers_that_are_not_handles() {
    let mut child = link_to_this_process();
    let event = new_event();

    // 0 is no handle. The numbers just below zero are what Windows reads as "this process" and
    // "this thread": copied out of a child, they would be handles to the child itself.
    for number in [0, (-2i64) as u64, (-6i64) as u64, 1 << 40] {
        let error = child.deposit(&[number_of(&event), number]).unwrap_err();
        assert_eq!(
            error.code(),
            ERROR_INVALID_HANDLE.to_hresult(),
            "for the number {number:#x}"
        );
    }
    // A number that could be a handle and is none of the child's is refused by Windows.
    let error = child.deposit(&[0x7fff_fff0]).unwrap_err();
    assert_eq!(error.code(), ERROR_INVALID_HANDLE.to_hresult());

    // The child is still served.
    let tickets = child.deposit(&[number_of(&event)]).unwrap();
    assert_eq!(broker::redeem(&tickets).unwrap().len(), 1);
}

/// How many handles this process has open.
fn open_handles() -> usize {
    let mut count = 0;
    unsafe { GetProcessHandleCount(GetCurrentProcess(), &mut count) }.expect("a count");
    count as usize
}

/// The other tests of this program run at the same time and open handles of their own: far
/// fewer than this.
const OTHERS: usize = 1000;

/// Held by each test that opens thousands of handles, so that no two of them count each
/// other's.
fn counting_handles() -> MutexGuard<'static, ()> {
    static COUNTING: Mutex<()> = Mutex::new(());
    COUNTING
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Wait until the handle of `ticket` has left the table, for at most [`PATIENCE`].
fn wait_until_swept(ticket: &Ticket) {
    let started = Instant::now();
    while is_in_table(ticket) {
        assert!(
            started.elapsed() < PATIENCE,
            "the handle is still in the table"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn what_a_child_left_in_transit_is_closed_after_a_grace_period() {
    const MOST: usize = broker::MOST_IN_TRANSIT_FOR_A_CHILD;
    let _alone = counting_handles();
    let mut child = link_to_this_process();
    let mut other_child = link_to_this_process();
    let event = new_event();
    let before = open_handles();

    let of_the_other = other_child.deposit(&[number_of(&event)]).unwrap();
    let held = child.deposit(&vec![number_of(&event); MOST]).unwrap();
    let peak = open_handles();
    // The child ends: its control pipe breaks.
    drop(child);

    // A message that it had sent before can still be received for a while.
    thread::sleep(broker::GRACE_AFTER_A_CHILD / 3);
    assert_eq!(broker::redeem(&held[..1]).unwrap().len(), 1);

    // Then what is left is closed. (All of it leaves the table at once, and is closed next.)
    wait_until_swept(&held[1]);
    assert!(held.iter().all(|ticket| !is_in_table(ticket)));
    let started = Instant::now();
    while open_handles() > before + OTHERS {
        assert!(started.elapsed() < PATIENCE, "the handles are still open");
        thread::sleep(Duration::from_millis(50));
    }
    println!(
        "a child that ends with {MOST} handles in transit: the first process had {before} \
         handles open before, {peak} with them and {} after the grace period",
        open_handles()
    );
    assert!(
        peak + OTHERS >= before + MOST,
        "{before} before, {peak} at the peak"
    );
    let error = broker::redeem(&held[1..2]).unwrap_err();
    assert_eq!(error.code(), ERROR_NOT_FOUND.to_hresult());

    // What a child that has not ended deposited is still there.
    assert_eq!(broker::redeem(&of_the_other).unwrap().len(), 1);
}

#[test]
fn cross_process_a_child_cannot_keep_its_handles_in_transit_by_depositing_its_control_pipe() {
    if let Some(name) = get_channel_name_arg("server") {
        // The spawned process. With its own end of the control pipe in the first process's
        // table, that pipe does not break when this process ends.
        let to_parent = OsIpcSender::connect(name).unwrap();
        let tickets = deposit_own_control_pipe(3);
        to_parent
            .send(tickets.as_flattened(), vec![], vec![])
            .unwrap();
        unsafe {
            libc::exit(0);
        }
    }

    let (server, name) = OsIpcOneShotServer::new().unwrap();
    let mut child = spawn_server(
        "cross_process_a_child_cannot_keep_its_handles_in_transit_by_depositing_its_control_pipe",
        &[("server", &*name)],
    );
    let (_from_child, message) = accept(server, &mut child);
    assert!(child.wait().expect("the child ends").success());

    let tickets: Vec<Ticket> = message
        .data
        .chunks_exact(mem::size_of::<Ticket>())
        .map(|chunk| chunk.try_into().unwrap())
        .collect();
    assert_eq!(tickets.len(), 3);
    assert!(tickets.iter().all(is_in_table));
    for ticket in &tickets {
        wait_until_swept(ticket);
    }
}

#[test]
fn a_child_has_only_so_many_handles_in_transit() {
    const MOST: usize = broker::MOST_IN_TRANSIT_FOR_A_CHILD;
    let _alone = counting_handles();
    let mut child = link_to_this_process();
    let mut other_child = link_to_this_process();
    let event = new_event();
    let before = open_handles();

    // A child that deposits and sends nothing: four times what it may have, 256 at a time.
    let mut held: Vec<Ticket> = Vec::new();
    let mut refused = 0;
    for _ in 0..4 * MOST / 256 {
        match child.deposit(&[number_of(&event); 256]) {
            Ok(tickets) => held.extend(tickets),
            Err(error) => {
                assert_eq!(error.code(), ERROR_NOT_ENOUGH_QUOTA.to_hresult());
                refused += 1;
            },
        }
    }
    let peak = open_handles();
    println!(
        "a child that deposits {} handles: {} held, {refused} deposits refused; the first \
         process had {before} handles open before and {peak} after",
        4 * MOST,
        held.len()
    );
    assert_eq!(held.len(), MOST);
    assert!(
        peak <= before + MOST + OTHERS,
        "{before} before, {peak} after"
    );

    // The bound is the child's own: another child is served.
    let tickets = other_child.deposit(&[number_of(&event)]).unwrap();
    assert_eq!(broker::redeem(&tickets).unwrap().len(), 1);

    // A handle that is redeemed, by whomever, makes room for one more and no more than one. A
    // deposit that does not fit is refused whole.
    drop(broker::redeem(&held[..1]).unwrap());
    assert!(child.deposit(&[number_of(&event); 2]).is_err());
    held[0] = child.deposit(&[number_of(&event)]).unwrap()[0];
    assert!(child.deposit(&[number_of(&event)]).is_err());

    // A deposit that fails for another reason gives its places back.
    drop(broker::redeem(&held[..2]).unwrap());
    assert!(child.deposit(&[number_of(&event), 0]).is_err());
    let again = child.deposit(&[number_of(&event); 2]).unwrap();
    held[..2].copy_from_slice(&again);

    // With all of them redeemed, a message may bring as many again.
    drop(broker::redeem(&held).unwrap());
    let all = child.deposit(&vec![number_of(&event); MOST]).unwrap();
    drop(broker::redeem(&all).unwrap());
}

#[test]
fn a_request_that_is_not_one_ends_the_service() {
    let event = new_event();

    let mut child = link_to_this_process();
    // An operation that does not exist.
    assert!(child.send_raw(&[9, 0, 0, 0, 0]).is_err());
    // The first process has closed its end: nothing more is answered.
    assert!(child.deposit(&[number_of(&event)]).is_err());

    let mut child = link_to_this_process();
    // A deposit that says two handles and brings one.
    let mut request = vec![1u8];
    request.extend_from_slice(&2u32.to_le_bytes());
    request.extend_from_slice(&number_of(&event).to_le_bytes());
    assert!(child.send_raw(&request).is_err());
}

#[test]
fn a_sending_end_survives_being_a_handle() {
    let (sender, receiver) = ipc::channel::<String>().unwrap();
    let handle: OwnedHandle = sender.into();
    assert!(!handle.as_raw_handle().is_null());
    let sender: IpcSender<String> = handle.into();
    sender.send("as before".to_owned()).unwrap();
    assert_eq!(receiver.recv().unwrap(), "as before");
}

#[test]
fn a_receiving_end_survives_being_a_handle() {
    let (sender, receiver) = ipc::channel::<String>().unwrap();
    // A message that was sent and not read waits in the pipe, not in the receiving end, so it
    // goes where the handle goes.
    sender.send("sent before".to_owned()).unwrap();
    let handle = OwnedHandle::try_from(receiver).unwrap();
    assert!(!handle.as_raw_handle().is_null());
    let receiver: IpcReceiver<String> = handle.into();
    sender.send("sent after".to_owned()).unwrap();
    assert_eq!(receiver.recv().unwrap(), "sent before");
    assert_eq!(receiver.recv().unwrap(), "sent after");
}

#[test]
fn a_receiving_end_that_waited_for_nothing_becomes_a_handle() {
    let (sender, receiver) = ipc::channel::<String>().unwrap();
    // Nothing has been sent, so this leaves a read waiting on the pipe, and the read holds the
    // handle until it is given up.
    assert!(matches!(
        receiver.try_recv(),
        Err(crate::TryRecvError::Empty)
    ));
    let handle = OwnedHandle::try_from(receiver).unwrap();
    assert!(!handle.as_raw_handle().is_null());
    let receiver: IpcReceiver<String> = handle.into();
    sender.send("sent after".to_owned()).unwrap();
    assert_eq!(receiver.try_recv_timeout(PATIENCE).unwrap(), "sent after");
}

#[test]
fn a_receiving_end_that_holds_bytes_does_not_become_a_handle() {
    let (sender, receiver) = ipc::channel::<String>().unwrap();
    // Both messages are in the pipe before the first read, and one read takes the bytes of
    // both. The second then waits in the receiving end, and would stay behind.
    sender.send("first".to_owned()).unwrap();
    sender.send("second".to_owned()).unwrap();
    assert_eq!(receiver.recv().unwrap(), "first");
    let error = OwnedHandle::try_from(receiver).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{error}");
    // The receiving end was closed with the error, so nothing can be sent any more.
    assert!(sender.send("third".to_owned()).is_err());
}

/// Write a message as `OsIpcSender::send` writes it, with out-of-band bytes of the test's own.
fn send_with_oob_bytes(sender: &OsIpcSender, data: &[u8], oob_bytes: &[u8]) {
    let header = MessageHeader {
        data_len: data.len() as u32,
        oob_len: oob_bytes.len() as u32,
    };
    let header_bytes = unsafe {
        slice::from_raw_parts(&header as *const _ as *const u8, mem::size_of_val(&header))
    };
    let mut message = header_bytes.to_vec();
    message.extend_from_slice(data);
    message.extend_from_slice(oob_bytes);
    write_buf(&sender.handle, &message, AtomicMode::Atomic).unwrap();
}

#[test]
fn a_message_whose_handles_cannot_be_had_is_an_error_and_is_gone() {
    let (sender, receiver) = channel().unwrap();

    sender.send(b"first", vec![], vec![]).unwrap();
    // A ticket that nobody holds, as a process that is no child of this one would send it, or
    // one that sends the same message twice.
    let forged = OutOfBandMessage {
        channel_tickets: vec![[0x5A; 16]],
        shmem_tickets: vec![],
        big_data_receiver_ticket: None,
    };
    send_with_oob_bytes(&sender, b"forged", &postcard::to_allocvec(&forged).unwrap());
    // Out-of-band bytes that are no list of tickets at all.
    send_with_oob_bytes(&sender, b"garbled", &[0xFF; 7]);
    sender.send(b"last", vec![], vec![]).unwrap();

    assert_eq!(receiver.recv().unwrap().data, b"first");
    for _ in 0..2 {
        assert!(
            receiver.recv().unwrap().to::<()>().is_err(),
            "a message that does not read, not the end of the channel"
        );
    }
    // The messages that failed are gone, and the channel goes on.
    assert_eq!(receiver.recv().unwrap().data, b"last");
}

/// A section of the sender's own making, as a process that has gone wrong would offer it.
fn section(length: u32, flags: u32) -> WinHandle {
    let handle = unsafe {
        CreateFileMappingA(
            HANDLE(-1isize as *mut _),
            None,
            windows::Win32::System::Memory::PAGE_PROTECTION_FLAGS(PAGE_READWRITE.0 | flags),
            0,
            length,
            None,
        )
    };
    WinHandle::new(handle.expect("a section"))
}

/// A message that brings `handle` as a region of `stated` bytes.
fn send_region(sender: &OsIpcSender, handle: &WinHandle, stated: u64) {
    let tickets = broker::deposit(vec![Transfer::Copy(handle, stated)], None).unwrap();
    let oob = OutOfBandMessage {
        channel_tickets: vec![],
        shmem_tickets: vec![(tickets[0], stated)],
        big_data_receiver_ticket: None,
    };
    send_with_oob_bytes(sender, b"region", &postcard::to_allocvec(&oob).unwrap());
}

/// The message that `refused` sends arrives as one that does not read, and not as an error of the
/// channel, whichever way it is received; the one after it is good. What `refused` returns is kept
/// until then.
fn assert_refused<T>(
    sender: &OsIpcSender,
    receiver: &OsIpcReceiver,
    what: &str,
    refused: impl Fn(&OsIpcSender) -> T,
) {
    type Receive = fn(&OsIpcReceiver) -> Result<IpcMessage, WinIpcError>;
    let ways: [(&str, Receive); 3] = [
        ("recv", |receiver| receiver.recv()),
        ("try_recv", |receiver| receiver.try_recv()),
        ("try_recv_timeout", |receiver| {
            receiver.try_recv_timeout(PATIENCE)
        }),
    ];
    for (way, receive) in ways {
        let _kept = refused(sender);
        sender.send(b"next", vec![], vec![]).unwrap();
        let message = receive(receiver).unwrap_or_else(|error| panic!("{what}, {way}: {error}"));
        // No bytes at all read as `()`, so this fails only for a message that is marked.
        assert!(message.to::<()>().is_err(), "{what}, {way}");
        assert_eq!(receive(receiver).unwrap().data, b"next", "{what}, {way}");
    }
}

#[test]
fn a_region_that_is_not_as_long_as_stated_is_refused() {
    let (sender, receiver) = channel().unwrap();

    send_region(&sender, &section(4096, 0), 4096);
    assert_eq!(
        receiver.recv().unwrap().os_ipc_shared_memory_regions[0].len(),
        4096
    );

    assert_refused(&sender, &receiver, "shorter than stated", |sender| {
        send_region(sender, &section(4096, 0), 1 << 20)
    });
    assert_refused(&sender, &receiver, "only reserved", |sender| {
        send_region(sender, &section(1 << 20, SEC_RESERVE.0), 4096)
    });
    assert_refused(&sender, &receiver, "no section", |sender| {
        send_region(sender, &new_event(), 4096)
    });
    assert_refused(&sender, &receiver, "beyond the bound", |sender| {
        send_region(sender, &section(4096, 0), MAX_SHARED_LEN as u64 + 1)
    });
}

/// A section of 4096 bytes that is not of the page file, and the file that it was made over.
fn section_over_a_file() -> (WinHandle, std::path::PathBuf) {
    let path = std::env::temp_dir().join(format!("ipc-channel-region-{}", uuid::Uuid::new_v4()));
    let file = std::fs::File::options()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)
        .expect("a file");
    file.set_len(4096).expect("a file of 4096 bytes");
    let handle = unsafe {
        CreateFileMappingA(
            HANDLE(file.as_raw_handle()),
            None,
            PAGE_READWRITE,
            0,
            4096,
            None,
        )
    };
    (WinHandle::new(handle.expect("a section")), path)
}

#[test]
fn a_region_of_another_kind_is_refused() {
    let (sender, receiver) = channel().unwrap();
    let (other, path) = section_over_a_file();

    assert_refused(&sender, &receiver, "another kind", |sender| {
        send_region(sender, &other, 4096)
    });
    drop(other);
    std::fs::remove_file(path).expect("nothing keeps the file");
}

#[test]
fn a_region_is_mapped_no_further_than_stated() {
    let (sender, receiver) = channel().unwrap();
    send_region(&sender, &section(64 << 20, 0), 4096);
    let message = receiver.recv().unwrap();
    let region = &message.os_ipc_shared_memory_regions[0];
    let mut information = MEMORY_BASIC_INFORMATION::default();
    let written = unsafe {
        VirtualQuery(
            Some(region.as_ptr().cast()),
            &mut information,
            mem::size_of::<MEMORY_BASIC_INFORMATION>(),
        )
    };
    assert_ne!(written, 0);
    assert_eq!(information.RegionSize, 4096);
}

#[test]
fn a_shortage_is_told_apart_by_its_code() {
    let receivers = |code: WIN32_ERROR| {
        let error = WinIpcError::from(windows::core::Error::from_hresult(code.to_hresult()));
        super::refused(&error)
            .to::<()>()
            .expect_err("a message that does not read")
            .is_receivers_fault()
    };
    for code in [
        ERROR_TOO_MANY_OPEN_FILES,
        ERROR_NOT_ENOUGH_MEMORY,
        ERROR_OUTOFMEMORY,
        ERROR_NO_SYSTEM_RESOURCES,
        ERROR_COMMITMENT_LIMIT,
    ] {
        assert!(receivers(code), "{code:?}");
    }
    for code in [ERROR_INVALID_DATA, ERROR_BROKEN_PIPE, ERROR_ACCESS_DENIED] {
        assert!(!receivers(code), "{code:?}");
    }
}

/// A message whose data, `stated` bytes, is to come through a channel of its own. Returns the
/// sending end of that channel, into which nothing was written.
pub(super) fn send_stated_data(sender: &OsIpcSender, stated: u64) -> OsIpcSender {
    let (rest_sender, rest_receiver) = channel().unwrap();
    let handle = rest_receiver.reader.into_inner().handle.take();
    let tickets = broker::deposit(vec![Transfer::Move(handle)], None).unwrap();
    let oob = OutOfBandMessage {
        channel_tickets: vec![],
        shmem_tickets: vec![],
        big_data_receiver_ticket: Some((tickets[0], stated)),
    };
    send_with_oob_bytes(sender, b"", &postcard::to_allocvec(&oob).unwrap());
    rest_sender
}

#[test]
fn data_that_ends_early_is_refused() {
    let (sender, receiver) = channel().unwrap();
    assert_refused(&sender, &receiver, "no data", |sender| {
        drop(send_stated_data(sender, 1 << 20))
    });
}

#[test]
fn a_stated_length_of_data_beyond_the_bound_is_refused() {
    let (sender, receiver) = channel().unwrap();
    for stated in [MAX_MESSAGE_LEN as u64 + 1, 1 << 40] {
        assert_refused(&sender, &receiver, "beyond the bound", |sender| {
            send_stated_data(sender, stated)
        });
    }

    // A length in the header that no sender of this library writes: nothing after it can be
    // found, so the channel is at its end.
    let mut header = u32::MAX.to_ne_bytes().to_vec();
    header.extend_from_slice(&0u32.to_ne_bytes());
    write_buf(&sender.handle, &header, AtomicMode::Atomic).unwrap();
    assert!(receiver.recv().unwrap_err().channel_is_closed());
}

#[test]
fn a_message_that_cannot_be_taken_leaves_the_set_alone() {
    let (sender, receiver) = channel().unwrap();
    let mut set = OsIpcReceiverSet::new().unwrap();
    let id = set.add(receiver).unwrap();
    // A channel travels with it, which nobody takes.
    let (carried, _other) = channel().unwrap();
    let tickets = broker::deposit(vec![Transfer::Move(carried.handle)], None).unwrap();
    let oob = OutOfBandMessage {
        channel_tickets: vec![tickets[0]],
        shmem_tickets: vec![([0x5A; 16], 1)],
        big_data_receiver_ticket: None,
    };
    send_with_oob_bytes(&sender, b"forged", &postcard::to_allocvec(&oob).unwrap());
    send_region(&sender, &section(4096, 0), 1 << 20);
    sender.send(b"last", vec![], vec![]).unwrap();

    let mut messages = vec![];
    while messages.len() < 3 {
        for result in set.select().unwrap() {
            match result {
                OsIpcSelectionResult::DataReceived(from, message) => {
                    assert_eq!(from, id);
                    messages.push(message);
                },
                OsIpcSelectionResult::ChannelClosed(_) => panic!("the channel is open"),
            }
        }
    }
    let last = messages.pop().unwrap();
    assert_eq!(last.data, b"last");
    for message in messages {
        assert!(message.to::<()>().is_err());
    }
}

/// Wait for a spawned process to connect to `server`, for at most [`PATIENCE`].
fn accept(server: OsIpcOneShotServer, child: &mut Child) -> (OsIpcReceiver, IpcMessage) {
    let (result_sender, result_receiver) = mpsc::channel();
    thread::spawn(move || {
        let _ = result_sender.send(server.accept());
    });
    match result_receiver.recv_timeout(PATIENCE) {
        Ok(result) => result.expect("the other process connects"),
        Err(_) => {
            let _ = child.kill();
            panic!("the other process did not connect in {PATIENCE:?}");
        },
    }
}

fn receive(receiver: &OsIpcReceiver, child: &mut Child) -> IpcMessage {
    match receiver.try_recv_timeout(PATIENCE) {
        Ok(message) => message,
        Err(error) => {
            let _ = child.kill();
            panic!("nothing came from the other process in {PATIENCE:?}: {error}");
        },
    }
}

/// More than one write to a pipe holds, so that the data goes through a channel of its own,
/// whose receiving end travels as a handle.
fn big_data() -> Vec<u8> {
    (0..300_000u32).map(|i| (i % 251) as u8).collect()
}

#[test]
fn cross_process_handles_both_ways_through_the_first_process() {
    if let Some(name) = get_channel_name_arg("server") {
        // The spawned process. `spawn_server` gave it a control pipe.
        assert!(broker::is_child());
        let to_parent = OsIpcSender::connect(name).unwrap();
        let (sub_sender, sub_receiver) = channel().unwrap();
        let memory = OsIpcSharedMemory::from_bytes(b"from the child");
        to_parent
            .send(
                &big_data(),
                vec![OsIpcChannel::Sender(sub_sender)],
                vec![memory],
            )
            .unwrap();

        let mut answer = sub_receiver.recv().unwrap();
        assert_eq!(answer.data, big_data());
        assert_eq!(
            &*answer.os_ipc_shared_memory_regions[0],
            b"from the first process"
        );
        // A receiving end, with a message already waiting in it.
        let waiting = answer.os_ipc_channels[0].to_receiver();
        assert_eq!(waiting.recv().unwrap().data, b"waiting");
        let reply = answer.os_ipc_channels[1].to_sender();
        reply.send(b"all of it arrived", vec![], vec![]).unwrap();

        unsafe {
            libc::exit(0);
        }
    }

    let (server, name) = OsIpcOneShotServer::new().unwrap();
    let mut child = spawn_server(
        "cross_process_handles_both_ways_through_the_first_process",
        &[("server", &*name)],
    );

    let (_from_child, mut message) = accept(server, &mut child);
    assert_eq!(message.data, big_data());
    assert_eq!(&*message.os_ipc_shared_memory_regions[0], b"from the child");
    let to_child = message.os_ipc_channels[0].to_sender();

    let (waiting_sender, waiting_receiver) = channel().unwrap();
    waiting_sender.send(b"waiting", vec![], vec![]).unwrap();
    let (reply_sender, reply_receiver) = channel().unwrap();
    let memory = OsIpcSharedMemory::from_bytes(b"from the first process");
    to_child
        .send(
            &big_data(),
            vec![
                OsIpcChannel::Receiver(waiting_receiver),
                OsIpcChannel::Sender(reply_sender),
            ],
            vec![memory],
        )
        .unwrap();

    assert_eq!(
        receive(&reply_receiver, &mut child).data,
        b"all of it arrived"
    );
    assert!(child.wait().expect("the child ends").success());
}

#[test]
fn cross_process_first_channel_as_an_inherited_handle() {
    if let Some(number) = get_channel_name_arg("inherited") {
        // The spawned process. Its first channel is a handle that it inherited: it looks up no
        // name, and connects to nothing.
        let number: usize = number.parse().unwrap();
        let handle = unsafe { OwnedHandle::from_raw_handle(number as _) };
        let to_parent: IpcSender<(String, IpcSender<String>)> = handle.into();
        let (sender, receiver) = ipc::channel::<String>().unwrap();
        to_parent
            .send(("from the child".to_owned(), sender))
            .unwrap();
        assert_eq!(receiver.recv().unwrap(), "from the first process");

        unsafe {
            libc::exit(0);
        }
    }

    let (sender, receiver) = ipc::channel::<(String, IpcSender<String>)>().unwrap();
    let handle: OwnedHandle = sender.into();
    let number = (handle.as_raw_handle() as usize).to_string();
    let mut child = spawn_server_inheriting(
        "cross_process_first_channel_as_an_inherited_handle",
        &[("inherited", &*number)],
        &[handle.as_raw_handle()],
    );
    // The child has its own handle to the sending end now. With this one closed, the channel
    // closes when the child ends.
    drop(handle);

    let (text, to_child) = match receiver.try_recv_timeout(PATIENCE) {
        Ok(message) => message,
        Err(error) => {
            let _ = child.kill();
            panic!("nothing came from the other process in {PATIENCE:?}: {error:?}");
        },
    };
    assert_eq!(text, "from the child");
    to_child.send("from the first process".to_owned()).unwrap();
    assert!(child.wait().expect("the child ends").success());

    // The child has ended, and it held the only sending end.
    assert!(matches!(
        receiver.try_recv_timeout(PATIENCE),
        Err(crate::TryRecvError::IpcError(crate::IpcError::Disconnected))
    ));
}

/// What a spawned process says on a channel, or a panic after [`PATIENCE`].
fn hear(receiver: &IpcReceiver<String>, child: &mut Child) -> String {
    match receiver.try_recv_timeout(PATIENCE) {
        Ok(text) => text,
        Err(error) => {
            let _ = child.kill();
            panic!("nothing came from the other process in {PATIENCE:?}: {error:?}");
        },
    }
}

#[test]
fn cross_process_receiving_end_as_an_inherited_handle() {
    if let Some(numbers) = get_channel_name_arg("inherited") {
        // The spawned process. Both of its channels are handles that it inherited: it makes no
        // channel, looks up no name, and connects to nothing.
        let (to_parent, from_parent) = numbers.split_once(',').unwrap();
        let own = |number: &str| {
            let number: usize = number.parse().unwrap();
            unsafe { OwnedHandle::from_raw_handle(number as _) }
        };
        let to_parent: IpcSender<String> = own(to_parent).into();
        let from_parent: IpcReceiver<String> = own(from_parent).into();
        // The first message was sent before this process existed.
        assert_eq!(from_parent.recv().unwrap(), "sent before the child existed");
        to_parent.send("heard the first".to_owned()).unwrap();
        assert_eq!(from_parent.recv().unwrap(), "sent afterwards");
        to_parent.send("heard the second".to_owned()).unwrap();
        // The first process then drops the only sending end.
        assert!(matches!(
            from_parent.recv(),
            Err(crate::IpcError::Disconnected)
        ));

        unsafe {
            libc::exit(0);
        }
    }

    let (to_parent, from_child) = ipc::channel::<String>().unwrap();
    let (to_child, from_parent) = ipc::channel::<String>().unwrap();
    to_child
        .send("sent before the child existed".to_owned())
        .unwrap();
    let sending: OwnedHandle = to_parent.into();
    let receiving = OwnedHandle::try_from(from_parent).unwrap();
    let numbers = format!(
        "{},{}",
        sending.as_raw_handle() as usize,
        receiving.as_raw_handle() as usize
    );
    let mut child = spawn_server_inheriting(
        "cross_process_receiving_end_as_an_inherited_handle",
        &[("inherited", &*numbers)],
        &[sending.as_raw_handle(), receiving.as_raw_handle()],
    );
    // The child has its own handles to both ends now. With these closed, it holds the only
    // sending end of the one channel and the only receiving end of the other.
    drop(sending);
    drop(receiving);

    assert_eq!(hear(&from_child, &mut child), "heard the first");
    to_child.send("sent afterwards".to_owned()).unwrap();
    assert_eq!(hear(&from_child, &mut child), "heard the second");
    drop(to_child);
    assert!(child.wait().expect("the child ends").success());
}

/// A set of two receivers, and their sending ends.
fn set_of_two() -> (OsIpcReceiverSet, OsIpcSender, OsIpcSender) {
    let mut set = OsIpcReceiverSet::new().unwrap();
    let (first_sender, first) = channel().unwrap();
    let (second_sender, second) = channel().unwrap();
    set.add(first).unwrap();
    set.add(second).unwrap();
    (set, first_sender, second_sender)
}

#[test]
fn a_set_can_be_dropped_while_a_message_waits_in_it() {
    // The message ends the read of the one receiver, and the packet that says so waits in the
    // set. The read of the other is still going on when the set is dropped.
    let (set, first, _second) = set_of_two();
    first.send(b"never selected", vec![], vec![]).unwrap();
    drop(set);
    assert!(first.send(b"nobody", vec![], vec![]).is_err());

    // The same with the receivers the other way round.
    let (set, _first, second) = set_of_two();
    second.send(b"never selected", vec![], vec![]).unwrap();
    drop(set);
    assert!(second.send(b"nobody", vec![], vec![]).is_err());
}

#[test]
fn a_set_can_be_dropped_while_the_end_of_a_channel_waits_in_it() {
    let (set, first, second) = set_of_two();
    drop(first);
    drop(set);
    assert!(second.send(b"nobody", vec![], vec![]).is_err());
}

#[test]
fn a_message_that_comes_as_its_read_is_given_up_is_not_lost() {
    // `try_recv_timeout` gives its read up when the time has passed. Here the message comes just
    // before that: it ends the read, so there is nothing left to cancel.
    let (sender, receiver) = channel().unwrap();
    receiver.reader.borrow_mut().start_read().unwrap();
    sender.send(b"first", vec![], vec![]).unwrap();
    receiver.reader.borrow_mut().cancel_io();
    sender.send(b"second", vec![], vec![]).unwrap();
    assert_eq!(receiver.try_recv_timeout(PATIENCE).unwrap().data, b"first");
    assert_eq!(receiver.try_recv_timeout(PATIENCE).unwrap().data, b"second");
}

thread_local! {
    /// What happens after the next wait for a read on this thread, before its result is used.
    pub(super) static AFTER_READ_WAIT: Cell<Option<Box<dyn FnOnce()>>> = const { Cell::new(None) };
}

/// Called where a read has been waited for. The result of the wait is in the thread's last
/// error, so that is put back.
pub(super) fn after_read_wait() {
    if let Some(happen) = AFTER_READ_WAIT.take() {
        let error = unsafe { GetLastError() };
        happen();
        unsafe { SetLastError(error) };
    }
}

/// `give_up` finds no message, and one arrives just after its wait: it ends the read before the
/// read is cancelled or left in flight. The message is then received, and nothing waits for ever.
fn assert_a_late_message_is_received(
    give_up: fn(&OsIpcReceiver) -> Result<IpcMessage, super::WinIpcError>,
) {
    let (sender, receiver) = channel().unwrap();
    let late = sender.clone();
    let (done, result) = mpsc::channel();
    // On a thread of its own: a read that stands still fails the test and does not hold it.
    thread::spawn(move || {
        AFTER_READ_WAIT.set(Some(Box::new(move || {
            late.send(b"late", vec![], vec![]).unwrap();
        })));
        assert!(matches!(
            give_up(&receiver),
            Err(super::WinIpcError::NoData)
        ));
        done.send(receiver.recv().unwrap().data).unwrap();
    });
    let data = result
        .recv_timeout(Duration::from_secs(20))
        .expect("the message is received");
    assert_eq!(data, b"late");
    drop(sender);
}

#[test]
fn a_message_that_comes_after_the_time_has_run_out_is_received() {
    assert_a_late_message_is_received(|receiver| {
        receiver.try_recv_timeout(Duration::from_millis(10))
    });
}

#[test]
fn a_message_that_comes_after_a_read_found_nothing_is_received() {
    assert_a_late_message_is_received(OsIpcReceiver::try_recv);
}

thread_local! {
    /// Whether the next read that begins on this thread gets no event.
    static NO_READ_EVENT: Cell<bool> = const { Cell::new(false) };
}

/// Called where a read makes its event.
pub(super) fn fail_read_event_if_asked() -> windows::core::Result<()> {
    if NO_READ_EVENT.replace(false) {
        return Err(ERROR_NO_SYSTEM_RESOURCES.into());
    }
    Ok(())
}

/// Read with `receive` while no event can be made. The receiver must keep its handle and exactly
/// the bytes `buffered`.
fn assert_unharmed_without_an_event(
    receiver: &OsIpcReceiver,
    receive: impl FnOnce(&OsIpcReceiver) -> Result<IpcMessage, super::WinIpcError>,
    buffered: &[u8],
) {
    let handle = receiver.reader.borrow().handle.as_raw();
    assert_ne!(handle, INVALID_HANDLE_VALUE);
    NO_READ_EVENT.set(true);
    match receive(receiver) {
        Err(super::WinIpcError::WinError(error)) => {
            assert_eq!(error.code(), ERROR_NO_SYSTEM_RESOURCES.to_hresult())
        },
        Err(error) => panic!("another error: {error:?}"),
        Ok(_) => panic!("a message came without a read"),
    }
    assert!(!NO_READ_EVENT.get(), "no read began");
    let reader = receiver.reader.borrow();
    assert!(reader.r#async.is_none());
    // The length first: beyond the right one, the memory may not be initialised.
    assert_eq!(reader.read_buf.len(), buffered.len());
    assert_eq!(reader.read_buf, buffered);
    assert_eq!(reader.handle.as_raw(), handle);
}

#[test]
fn a_read_that_gets_no_event_leaves_its_receiver_as_it_was() {
    let (sender, receiver) = channel().unwrap();
    // The bytes of this message stay in the memory of the buffer, beyond its length.
    sender.send(b"first", vec![], vec![]).unwrap();
    assert_eq!(receiver.recv().unwrap().data, b"first");

    assert_unharmed_without_an_event(&receiver, |r| r.recv(), b"");
    assert_unharmed_without_an_event(&receiver, |r| r.try_recv(), b"");
    assert_unharmed_without_an_event(&receiver, |r| r.try_recv_timeout(PATIENCE), b"");

    sender.send(b"second", vec![], vec![]).unwrap();
    assert_eq!(receiver.try_recv_timeout(PATIENCE).unwrap().data, b"second");
}

#[test]
fn a_read_that_gets_no_event_keeps_the_part_of_a_message_that_has_come() {
    let (sender, receiver) = channel().unwrap();
    // The two lengths of the header, and the data.
    let mut message = 4u32.to_ne_bytes().to_vec();
    message.extend_from_slice(&0u32.to_ne_bytes());
    message.extend_from_slice(b"data");
    let (part, rest) = message.split_at(10);

    write_buf(&sender.handle, part, AtomicMode::Atomic).unwrap();
    {
        let mut reader = receiver.reader.borrow_mut();
        reader.start_read().unwrap();
        reader
            .fetch_async_result(super::BlockingMode::Blocking)
            .unwrap();
    }
    assert_unharmed_without_an_event(&receiver, |r| r.recv(), part);

    write_buf(&sender.handle, rest, AtomicMode::Atomic).unwrap();
    assert_eq!(receiver.try_recv_timeout(PATIENCE).unwrap().data, b"data");
}

/// Run `test` on a thread of its own, and fail if it has not ended after five seconds. A set
/// cannot move to another thread, so the test makes it there.
fn ends_in_time(test: impl FnOnce() + Send + 'static) {
    let (done, is_done) = mpsc::channel();
    let thread = thread::spawn(move || {
        test();
        let _ = done.send(());
    });
    if let Err(mpsc::RecvTimeoutError::Timeout) = is_done.recv_timeout(Duration::from_secs(5)) {
        panic!("it has not ended after five seconds");
    }
    thread.join().expect("the test on the thread passes");
}

/// A receiver whose read began outside a set and has ended with the message "early".
fn read_before_it_is_added() -> (OsIpcSender, OsIpcReceiver) {
    let (sender, receiver) = channel().unwrap();
    assert!(receiver.try_recv().is_err(), "nothing was sent yet");
    sender.send(b"early", vec![], vec![]).unwrap();
    (sender, receiver)
}

/// What one `select` reports: the data of each message, and `None` for the end of a channel.
fn selected(set: &mut OsIpcReceiverSet) -> Vec<Option<Vec<u8>>> {
    set.select()
        .unwrap()
        .into_iter()
        .map(|result| match result {
            OsIpcSelectionResult::DataReceived(_, message) => Some(message.data),
            OsIpcSelectionResult::ChannelClosed(_) => None,
        })
        .collect()
}

#[test]
fn a_set_can_be_dropped_after_a_receiver_was_added_whose_read_had_ended() {
    ends_in_time(|| {
        let (_sender, receiver) = read_before_it_is_added();
        let mut set = OsIpcReceiverSet::new().unwrap();
        set.add(receiver).unwrap();
        drop(set);
    });
}

#[test]
fn a_set_reports_a_message_that_was_read_before_its_receiver_was_added() {
    ends_in_time(|| {
        let (sender, receiver) = read_before_it_is_added();
        let mut set = OsIpcReceiverSet::new().unwrap();
        set.add(receiver).unwrap();
        assert_eq!(selected(&mut set), [Some(b"early".to_vec())]);
        // From then on it is a receiver like any other.
        sender.send(b"later", vec![], vec![]).unwrap();
        assert_eq!(selected(&mut set), [Some(b"later".to_vec())]);
        drop(sender);
        assert_eq!(selected(&mut set), [None]);
    });
}

#[test]
fn a_set_takes_a_receiver_whose_read_still_waits() {
    ends_in_time(|| {
        let (sender, receiver) = channel().unwrap();
        assert!(receiver.try_recv().is_err(), "nothing was sent yet");
        let mut set = OsIpcReceiverSet::new().unwrap();
        set.add(receiver).unwrap();
        sender.send(b"later", vec![], vec![]).unwrap();
        assert_eq!(selected(&mut set), [Some(b"later".to_vec())]);
    });
}

#[test]
fn a_set_reports_a_message_that_waits_in_the_buffer_of_its_receiver() {
    ends_in_time(|| {
        // Both messages are in the pipe before the first read, which takes the bytes of both.
        let (sender, receiver) = channel().unwrap();
        sender.send(b"first", vec![], vec![]).unwrap();
        sender.send(b"second", vec![], vec![]).unwrap();
        assert_eq!(receiver.recv().unwrap().data, b"first");
        // The channel has ended as well, which must not hide the message.
        drop(sender);
        let mut set = OsIpcReceiverSet::new().unwrap();
        set.add(receiver).unwrap();
        let mut reported = Vec::new();
        while reported.last() != Some(&None) {
            reported.extend(selected(&mut set));
        }
        assert_eq!(reported, [Some(b"second".to_vec()), None]);
    });
}

#[test]
fn a_message_in_the_buffer_of_a_receiver_that_is_sent_is_lost() {
    // This is how it is, also in ipc-channel, and not how it should be: only the handle travels.
    // A change to it is to show here.
    let (sender, receiver) = ipc::channel::<String>().unwrap();
    sender.send("first".to_owned()).unwrap();
    sender.send("in the buffer".to_owned()).unwrap();
    assert_eq!(receiver.recv().unwrap(), "first");

    let (carrier, carried) = ipc::channel::<IpcReceiver<String>>().unwrap();
    carrier.send(receiver).unwrap();
    let receiver = carried.recv().unwrap();
    sender.send("in the pipe".to_owned()).unwrap();
    assert_eq!(receiver.try_recv_timeout(PATIENCE).unwrap(), "in the pipe");
}

/// A way to select, until there is a result: the number of the receiver with the data of its
/// message, or with `None` for its end.
type Select = fn(&mut OsIpcReceiverSet) -> Vec<(u64, Option<Vec<u8>>)>;

const WAYS_TO_SELECT: [Select; 3] = [
    |set| numbered(set.select().unwrap()),
    |set| loop {
        match set.try_select() {
            Ok(results) => return numbered(results),
            Err(OsTrySelectError::Empty) => thread::yield_now(),
            Err(error) => panic!("the set failed: {error:?}"),
        }
    },
    |set| numbered(set.try_select_timeout(PATIENCE).unwrap()),
];

fn numbered(results: Vec<OsIpcSelectionResult>) -> Vec<(u64, Option<Vec<u8>>)> {
    results
        .into_iter()
        .map(|result| match result {
            OsIpcSelectionResult::DataReceived(id, message) => (id, Some(message.data)),
            OsIpcSelectionResult::ChannelClosed(id) => (id, None),
        })
        .collect()
}

/// In a set of two, make the first receiver fail with `fail`. `select` must report `data` of it,
/// if any, and its end, and the second receiver must go on as before.
fn assert_ends_alone(
    select: Select,
    fail: fn(&mut OsIpcReceiverSet, &OsIpcSender),
    data: Option<&[u8]>,
) {
    let mut set = OsIpcReceiverSet::new().unwrap();
    let (first_sender, first) = channel().unwrap();
    let (second_sender, second) = channel().unwrap();
    let first = set.add(first).unwrap();
    let second = set.add(second).unwrap();

    fail(&mut set, &first_sender);
    let mut expected = vec![];
    if let Some(data) = data {
        expected.push((first, Some(data.to_vec())));
    }
    expected.push((first, None));
    assert_eq!(select(&mut set), expected);
    assert!(!NO_READ_EVENT.get(), "no read began");
    assert!(first_sender.send(b"nobody", vec![], vec![]).is_err());

    for data in [b"next", b"last"] {
        second_sender.send(data, vec![], vec![]).unwrap();
        assert_eq!(select(&mut set), [(second, Some(data.to_vec()))]);
    }
    drop(second_sender);
    assert_eq!(select(&mut set), [(second, None)]);
}

#[test]
fn a_receiver_in_a_set_whose_next_read_cannot_begin_ends_alone() {
    for select in WAYS_TO_SELECT {
        ends_in_time(move || {
            assert_ends_alone(
                select,
                |_, sender| {
                    sender.send(b"kept", vec![], vec![]).unwrap();
                    NO_READ_EVENT.set(true);
                },
                Some(b"kept"),
            );
        });
    }
}

#[test]
fn a_receiver_in_a_set_whose_read_ends_with_an_error_ends_alone() {
    for select in WAYS_TO_SELECT {
        ends_in_time(move || {
            // A read that is cancelled ends with `ERROR_OPERATION_ABORTED`.
            assert_ends_alone(select, |set, _| set.readers[0].issue_async_cancel(), None);
        });
    }
}

/// A receiver that a set refuses, as another process could put it into a message, and its sending
/// end if it has one.
type Refused = (Option<OsIpcSender>, OsIpcReceiver);

fn without_read_access() -> Refused {
    let (sender, receiver) = channel().unwrap();
    let mut write_only = INVALID_HANDLE_VALUE;
    unsafe {
        DuplicateHandle(
            GetCurrentProcess(),
            receiver.reader.borrow().handle.as_raw(),
            GetCurrentProcess(),
            &mut write_only,
            FILE_GENERIC_WRITE.0,
            false,
            DUPLICATE_HANDLE_OPTIONS(0),
        )
    }
    .unwrap();
    let write_only = OsIpcReceiver::from_handle(WinHandle::new(write_only));
    (Some(sender), write_only)
}

fn tied_to_another_port() -> Refused {
    let (sender, receiver) = channel().unwrap();
    let handle = receiver.reader.borrow().handle.as_raw();
    let port = unsafe { CreateIoCompletionPort(INVALID_HANDLE_VALUE, None, 0, 0) }.unwrap();
    let port = WinHandle::new(port);
    unsafe { CreateIoCompletionPort(handle, Some(port.as_raw()), 1, 0) }.unwrap();
    (Some(sender), receiver)
}

fn no_pipe() -> Refused {
    (None, OsIpcReceiver::from_handle(new_event()))
}

fn no_handle() -> Refused {
    (None, OsIpcReceiver::from_handle(WinHandle::invalid()))
}

/// A channel over a pipe in message mode, which this library never makes but another process can.
/// There is room for some messages of `TOO_LONG` in it, so that a write does not wait.
fn message_mode_channel() -> (OsIpcSender, OsIpcReceiver) {
    let name = make_pipe_name(&make_pipe_id());
    let pipe = unsafe {
        CreateNamedPipeA(
            PCSTR::from_raw(name.as_ptr() as *const u8),
            PIPE_ACCESS_DUPLEX | FILE_FLAG_OVERLAPPED,
            PIPE_TYPE_MESSAGE | PIPE_READMODE_MESSAGE,
            1,
            0,
            4 * TOO_LONG as u32,
            0,
            None,
        )
    }
    .unwrap();
    let receiver = OsIpcReceiver::from_handle(WinHandle::new(pipe));
    (OsIpcSender::connect_named(&name).unwrap(), receiver)
}

/// The length of a message that is longer than the buffer of a read. In message mode such a read
/// ends with `ERROR_MORE_DATA`. For a handle that is tied to a port, `ReadFile` says
/// `ERROR_IO_PENDING` all the same, and a completion packet comes (seen on Windows Server 2022).
/// The set ends the receiver whether it learns of the end right after the read began or by the
/// packet.
const TOO_LONG: usize = 2 * PIPE_BUFFER_SIZE;

fn send_too_long(sender: &OsIpcSender) {
    write_buf(&sender.handle, &vec![0; TOO_LONG], AtomicMode::Atomic).unwrap();
}

fn with_a_message_too_long() -> Refused {
    let (sender, receiver) = message_mode_channel();
    send_too_long(&sender);
    (Some(sender), receiver)
}

/// In a set, the end of the refused receiver is reported once, its handle is closed, and the
/// receivers before it and after it go on.
fn assert_refused_ends_alone(refused: fn() -> Refused) {
    for select in WAYS_TO_SELECT {
        ends_in_time(move || {
            let mut set = OsIpcReceiverSet::new().unwrap();
            let (before_sender, before) = channel().unwrap();
            let (after_sender, after) = channel().unwrap();
            let (its_sender, receiver) = refused();
            let before = set.add(before).unwrap();
            let refused = set.add(receiver).unwrap();
            let after = set.add(after).unwrap();

            assert_eq!(select(&mut set), [(refused, None)]);
            if let Some(its_sender) = its_sender {
                assert!(its_sender.send(b"nobody", vec![], vec![]).is_err());
            }
            for (sender, id) in [(&before_sender, before), (&after_sender, after)] {
                sender.send(b"still here", vec![], vec![]).unwrap();
                assert_eq!(select(&mut set), [(id, Some(b"still here".to_vec()))]);
            }
        });
    }
}

/// Route the refused receiver, after it has travelled in a message.
fn assert_refused_ends_only_its_own_route(refused: fn() -> Refused) {
    let (_its_sender, receiver) = refused();
    let (carrier, carried) = channel().unwrap();
    carrier
        .send(&[0], vec![OsIpcChannel::Receiver(receiver)], vec![])
        .unwrap();
    crate::test::assert_only_its_own_route_ends(carried.recv().unwrap().to().unwrap());
}

#[test]
fn a_refused_receiver_without_read_access_ends_alone_in_a_set() {
    assert_refused_ends_alone(without_read_access);
}

#[test]
fn a_refused_receiver_without_read_access_ends_only_its_own_route() {
    assert_refused_ends_only_its_own_route(without_read_access);
}

#[test]
fn a_refused_receiver_tied_to_another_port_ends_alone_in_a_set() {
    assert_refused_ends_alone(tied_to_another_port);
}

#[test]
fn a_refused_receiver_tied_to_another_port_ends_only_its_own_route() {
    assert_refused_ends_only_its_own_route(tied_to_another_port);
}

#[test]
fn a_refused_receiver_that_is_no_pipe_ends_alone_in_a_set() {
    assert_refused_ends_alone(no_pipe);
}

#[test]
fn a_refused_receiver_that_is_no_pipe_ends_only_its_own_route() {
    assert_refused_ends_only_its_own_route(no_pipe);
}

#[test]
fn a_refused_receiver_without_a_handle_ends_alone_in_a_set() {
    assert_refused_ends_alone(no_handle);
}

#[test]
fn a_refused_receiver_without_a_handle_ends_only_its_own_route() {
    assert_refused_ends_only_its_own_route(no_handle);
}

#[test]
fn a_refused_receiver_with_a_message_too_long_ends_alone_in_a_set() {
    assert_refused_ends_alone(with_a_message_too_long);
}

#[test]
fn a_refused_receiver_with_a_message_too_long_ends_only_its_own_route() {
    assert_refused_ends_only_its_own_route(with_a_message_too_long);
}

/// The same when the message too long is met by the read that `select` begins.
#[test]
fn a_receiver_in_a_set_whose_next_message_is_too_long_ends_alone() {
    for select in WAYS_TO_SELECT {
        ends_in_time(move || {
            let mut set = OsIpcReceiverSet::new().unwrap();
            let (first_sender, first) = message_mode_channel();
            let (second_sender, second) = channel().unwrap();
            let first = set.add(first).unwrap();
            let second = set.add(second).unwrap();

            first_sender.send(b"kept", vec![], vec![]).unwrap();
            send_too_long(&first_sender);
            let mut reported = vec![];
            while reported.last() != Some(&(first, None)) {
                reported.extend(select(&mut set));
            }
            assert_eq!(reported, [(first, Some(b"kept".to_vec())), (first, None)]);

            second_sender.send(b"next", vec![], vec![]).unwrap();
            assert_eq!(select(&mut set), [(second, Some(b"next".to_vec()))]);
        });
    }
}

#[path = "large_send_tests.rs"]
mod large_send;

#[path = "set_packet_tests.rs"]
mod set_packets;

#[path = "to_child_tests.rs"]
mod to_child;
