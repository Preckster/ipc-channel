// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! Tests of `OsIpcReceiver::discard`. Topic `discard`.

use std::os::windows::io::BorrowedHandle;
use std::process::Command;
use std::sync::mpsc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use windows::Win32::Foundation::HANDLE;
use windows::Win32::Storage::FileSystem::{
    CreateFileA, FILE_ATTRIBUTE_NORMAL, FILE_GENERIC_READ, FILE_GENERIC_WRITE, FILE_SHARE_MODE,
    OPEN_EXISTING, PIPE_ACCESS_DUPLEX, ReadFile, WriteFile,
};
use windows::Win32::System::IO::{GetOverlappedResult, OVERLAPPED};
use windows::Win32::System::Pipes::{CreateNamedPipeA, PIPE_READMODE_BYTE, PIPE_TYPE_BYTE};
use windows::Win32::System::Threading::{CreateEventA, GetCurrentProcess};
use windows::core::PCSTR;

use super::broker::testing::{AS_A_RECEIVING_END, Client, duplicate_child_end, is_in_table};
use super::broker::{ChildLink, Ticket, Transfer};
use super::partial::Tickets;
use super::*;
use crate::platform::OsIpcSharedMemory;
use crate::test::{get_channel_name_arg, spawn_server};

/// How long `discard` may take. A sender that is waited for never comes.
const SOON: Duration = Duration::from_secs(10);

/// Discard on a thread of its own, so that a `discard` that waits fails the test.
fn discard_soon(receiver: OsIpcReceiver) {
    let (done, finished) = mpsc::channel();
    thread::spawn(move || {
        receiver.discard();
        done.send(())
    });
    finished
        .recv_timeout(SOON)
        .expect("discard waits for the sender");
}

fn message_bytes(data: &[u8], oob: &OutOfBandMessage) -> Vec<u8> {
    let oob = postcard::to_allocvec(oob).unwrap();
    let mut bytes = (data.len() as u32).to_ne_bytes().to_vec();
    bytes.extend_from_slice(&(oob.len() as u32).to_ne_bytes());
    bytes.extend_from_slice(data);
    bytes.extend_from_slice(&oob);
    bytes
}

/// A region on its way, and what a message says of it. With `pipe`, the data of the message is
/// to come through it.
fn on_its_way(
    sender: &OsIpcSender,
    pipe: Option<(WinHandle, u64)>,
) -> (OutOfBandMessage, Vec<Ticket>) {
    let region = OsIpcSharedMemory::from_bytes(&[7; 4096]);
    let size = pipe.as_ref().map(|&(_, size)| size);
    let mut transfers = vec![Transfer::Copy(&region.handle, region.length as u64)];
    transfers.extend(pipe.map(|(pipe, _)| Transfer::Move(pipe)));
    let tickets = broker::deposit(transfers, sender.handle.end.as_ref()).unwrap();
    let oob = OutOfBandMessage {
        channel_tickets: vec![],
        shmem_tickets: vec![(tickets[0], region.length as u64)],
        big_data_receiver_ticket: size.map(|size| (tickets[1], size)),
    };
    (oob, tickets)
}

fn assert_taken(tickets: &[Ticket]) {
    for ticket in tickets {
        assert!(!is_in_table(ticket), "a handle stayed in the table");
    }
}

#[test]
fn a_message_that_has_arrived_is_discarded_with_its_handles() {
    let (sender, receiver) = channel().unwrap();
    let (oob, tickets) = on_its_way(&sender, None);
    write_buf(
        &sender.handle,
        &message_bytes(b"whole", &oob),
        AtomicMode::Atomic,
    )
    .unwrap();
    discard_soon(receiver);
    assert_taken(&tickets);
}

#[test]
fn an_empty_channel_is_discarded_at_once() {
    let (sender, receiver) = channel().unwrap();
    discard_soon(receiver);
    assert!(sender.send(b"late", vec![], vec![]).is_err());
}

#[test]
fn a_part_of_a_message_is_not_waited_for() {
    for read_before in [false, true] {
        let (sender, receiver) = channel().unwrap();
        let (oob, _) = on_its_way(&sender, None);
        let bytes = message_bytes(b"part", &oob);
        if read_before {
            // This leaves a read in flight.
            assert!(receiver.try_recv().is_err());
        }
        write_buf(
            &sender.handle,
            &bytes[..bytes.len() - 1],
            AtomicMode::Atomic,
        )
        .unwrap();
        discard_soon(receiver);
    }
}

#[test]
fn a_message_that_a_read_in_flight_has_brought_is_discarded() {
    let (sender, receiver) = channel().unwrap();
    assert!(receiver.try_recv().is_err());
    let (oob, tickets) = on_its_way(&sender, None);
    write_buf(
        &sender.handle,
        &message_bytes(b"late", &oob),
        AtomicMode::Atomic,
    )
    .unwrap();
    discard_soon(receiver);
    assert_taken(&tickets);
}

#[test]
fn the_data_of_a_large_message_is_not_waited_for() {
    for part in [0, 1000] {
        let (sender, receiver) = channel().unwrap();
        let (rest, pipe) = channel().unwrap();
        let pipe = pipe.reader.into_inner().handle.take();
        let (oob, tickets) = on_its_way(&sender, Some((pipe, 1 << 20)));
        write_buf(
            &sender.handle,
            &message_bytes(b"", &oob),
            AtomicMode::Atomic,
        )
        .unwrap();
        // The sending end of the data lives on until after the discard.
        write_buf(&rest.handle, &vec![1; part], AtomicMode::Nonatomic).unwrap();
        discard_soon(receiver);
        assert_taken(&tickets);
        assert!(write_buf(&rest.handle, b"more", AtomicMode::Nonatomic).is_err());
    }
}

/// The two ends of a pipe on which this process reads and writes synchronously.
fn synchronous_pipe() -> (WinHandle, WinHandle) {
    let name = make_pipe_name(&make_pipe_id());
    let name = PCSTR::from_raw(name.as_ptr() as *const u8);
    let server = unsafe {
        CreateNamedPipeA(
            name,
            PIPE_ACCESS_DUPLEX,
            PIPE_TYPE_BYTE | PIPE_READMODE_BYTE,
            1,
            4096,
            4096,
            0,
            None,
        )
    }
    .unwrap();
    let other = unsafe {
        CreateFileA(
            name,
            FILE_GENERIC_WRITE.0 | FILE_GENERIC_READ.0,
            FILE_SHARE_MODE(0),
            None,
            OPEN_EXISTING,
            FILE_ATTRIBUTE_NORMAL,
            None,
        )
    }
    .unwrap();
    (WinHandle::new(server), WinHandle::new(other))
}

#[test]
fn a_synchronous_receiver_is_not_waited_for() {
    let (end, _other) = synchronous_pipe();
    discard_soon(OsIpcReceiver::from_handle(end));
}

/// The child reads on the same object. With `the_child_lets_go`, the handle that is discarded is
/// the last one, and closing it waits for that read.
#[test]
fn a_synchronous_receiver_with_a_read_under_way_is_not_waited_for() {
    for the_child_lets_go in [false, true] {
        let (end, other) = synchronous_pipe();
        let childs = dup_handle(&end).unwrap();
        let number = childs.as_raw().0 as usize;
        let read = thread::spawn(move || {
            let mut byte = [0u8];
            let mut read = 0;
            let handle = HANDLE(number as _);
            unsafe { ReadFile(handle, Some(&mut byte), Some(&mut read), None) }.unwrap();
        });
        // Until the read is under way.
        thread::sleep(Duration::from_millis(500));
        let kept = if the_child_lets_go {
            drop(childs);
            None
        } else {
            Some(childs)
        };
        discard_soon(OsIpcReceiver::from_handle(end));
        assert!(!read.is_finished(), "nothing was read under way");
        write_buf(&other, b"x", AtomicMode::Atomic).unwrap();
        read.join().unwrap();
        drop(kept);
    }
}

/// A client for a link whose child is this process.
fn child() -> Client {
    let link = ChildLink::new().unwrap();
    let client = Client::new(duplicate_child_end(&link));
    // SAFETY: the number that means "this process"; `serve` makes a handle of its own.
    let this_process = unsafe { BorrowedHandle::borrow_raw(GetCurrentProcess().0) };
    link.serve(this_process).unwrap();
    client
}

/// The handle of `number`, deposited by a child and taken out by the first process.
fn deposited(client: &mut Client, number: u64) -> WinHandle {
    let tickets = client.deposit(&[number]).unwrap();
    broker::redeem(&tickets).unwrap().pop().unwrap()
}

fn number_of(handle: &WinHandle) -> u64 {
    handle.as_raw().0 as usize as u64
}

#[test]
fn a_deposited_receiver_is_still_read() {
    let mut client = child();
    let (sender, receiver) = channel().unwrap();
    let (oob, tickets) = on_its_way(&sender, None);
    write_buf(
        &sender.handle,
        &message_bytes(b"whole", &oob),
        AtomicMode::Atomic,
    )
    .unwrap();
    let childs = receiver.reader.into_inner().handle.take();
    let brought = deposited(&mut client, number_of(&childs) | AS_A_RECEIVING_END);
    drop(childs);
    discard_soon(OsIpcReceiver::from_handle(brought));
    assert_taken(&tickets);
}

#[test]
fn only_an_overlapped_pipe_that_is_called_a_receiving_end_is_known_as_one() {
    let mut client = child();
    let (_sender, receiver) = channel().unwrap();
    let overlapped = receiver.reader.into_inner().handle.take();
    let (synchronous, _other) = synchronous_pipe();
    let event = WinHandle::new(unsafe { CreateEventA(None, false, false, None) }.unwrap());
    for (handle, claim, known) in [
        (&overlapped, AS_A_RECEIVING_END, true),
        (&overlapped, 0, false),
        (&synchronous, AS_A_RECEIVING_END, false),
        (&event, AS_A_RECEIVING_END, false),
    ] {
        let brought = deposited(&mut client, number_of(handle) | claim);
        assert_eq!(brought.overlapped, known);
    }
}

/// A real child says of the receiving end that it sends that it is one.
#[test]
fn cross_process_a_receiver_that_a_child_sends_is_known_to_be_overlapped() {
    if let Some(name) = get_channel_name_arg("server") {
        let to_parent = OsIpcSender::connect(name).unwrap();
        let (_sender, receiver) = channel().unwrap();
        to_parent
            .send(b"", vec![OsIpcChannel::Receiver(receiver)], vec![])
            .unwrap();
        unsafe {
            libc::exit(0);
        }
    }

    let (server, name) = OsIpcOneShotServer::new().unwrap();
    let mut child = spawn_server(
        "cross_process_a_receiver_that_a_child_sends_is_known_to_be_overlapped",
        &[("server", &*name)],
    );
    let (_from_child, mut message) = server.accept().unwrap();
    assert!(child.wait().unwrap().success());
    let receiver = message.os_ipc_channels[0].to_receiver();
    assert!(receiver.reader.borrow().handle.overlapped);
}

/// The only handle of a synchronous pipe end with a read under way, as the first process has it
/// after a child has deposited it. A write into the second handle ends the read.
fn brought_with_a_read_under_way(client: &mut Client) -> (Vec<Ticket>, WinHandle, JoinHandle<()>) {
    let (end, other) = synchronous_pipe();
    let number = number_of(&end) as usize;
    let read = thread::spawn(move || {
        let mut byte = [0u8];
        let mut read = 0;
        let handle = HANDLE(number as _);
        unsafe { ReadFile(handle, Some(&mut byte), Some(&mut read), None) }.unwrap();
    });
    // Until the read is under way.
    thread::sleep(Duration::from_millis(500));
    let tickets = client.deposit(&[number as u64]).unwrap();
    // The copy in the table is the last one now.
    drop(end);
    (tickets, other, read)
}

/// Run `close` on a thread of its own, so that a close that waits fails the test.
fn returns_soon(close: impl FnOnce() + Send + 'static) {
    let (done, finished) = mpsc::channel();
    thread::spawn(move || {
        close();
        done.send(())
    });
    finished
        .recv_timeout(SOON)
        .expect("closing waits for the read");
}

fn end_the_read(other: &WinHandle, read: JoinHandle<()>) {
    assert!(!read.is_finished(), "nothing was read under way");
    write_buf(other, b"x", AtomicMode::Atomic).unwrap();
    read.join().unwrap();
}

fn taken_out(tickets: &[Ticket]) -> WinHandle {
    broker::redeem(tickets).unwrap().pop().unwrap()
}

#[test]
fn a_sender_that_a_child_deposited_is_not_waited_for() {
    let mut client = child();
    let (tickets, other, read) = brought_with_a_read_under_way(&mut client);
    // Not as a sender: what the child deposited is marked whatever it is taken for.
    let handle = taken_out(&tickets);
    let copy = dup_handle(&handle).unwrap();
    returns_soon(move || drop(handle));
    returns_soon(move || drop(copy));
    end_the_read(&other, read);
}

/// A sending end that this process made itself.
#[test]
fn a_sender_of_the_first_process_is_not_waited_for() {
    let (sender, receiver) = channel().unwrap();
    let childs = dup_handle_to_process(
        &sender.handle,
        &WinHandle::new(CURRENT_PROCESS_HANDLE.as_raw()),
    )
    .unwrap();
    let number = number_of(&childs) as usize;
    let read = thread::spawn(move || {
        let mut byte = [0u8];
        let mut read = 0;
        let handle = HANDLE(number as _);
        unsafe { ReadFile(handle, Some(&mut byte), Some(&mut read), None) }.unwrap();
    });
    // Until the read is under way.
    thread::sleep(Duration::from_millis(500));
    // Not the last handle, so this returns at once.
    drop(childs);
    returns_soon(move || drop(sender));
    assert!(!read.is_finished(), "nothing was read under way");

    // The receiving end was opened for overlapped writes.
    let pipe = receiver.reader.borrow().handle.as_raw();
    let done = WinHandle::new(unsafe { CreateEventA(None, true, false, None) }.unwrap());
    let mut overlapped: Box<OVERLAPPED> = Box::default();
    overlapped.hEvent = done.as_raw();
    let mut written = 0;
    // A write that does not end at once is waited for below.
    let _ = unsafe { WriteFile(pipe, Some(b"x"), None, Some(&mut *overlapped)) };
    unsafe { GetOverlappedResult(pipe, &*overlapped, &mut written, true) }.unwrap();
    read.join().unwrap();
}

#[test]
fn a_region_that_a_child_deposited_is_not_waited_for() {
    let mut client = child();
    let (tickets, other, read) = brought_with_a_read_under_way(&mut client);
    let handle = taken_out(&tickets);
    returns_soon(move || assert!(OsIpcSharedMemory::from_received_handle(handle, 16).is_err()));
    end_the_read(&other, read);
}

#[test]
fn a_dropped_part_of_a_message_is_not_waited_for() {
    let mut client = child();
    let (tickets, other, read) = brought_with_a_read_under_way(&mut client);
    let message = Tickets::new(OutOfBandMessage {
        channel_tickets: vec![tickets[0]],
        shmem_tickets: vec![],
        big_data_receiver_ticket: None,
    });
    returns_soon(move || drop(message));
    assert_taken(&tickets);
    end_the_read(&other, read);
}

/// Where nothing could be copied, a move closes the source all the same.
#[test]
fn a_move_to_another_process_does_not_wait_to_close_the_source() {
    let mut client = child();
    let (tickets, other, read) = brought_with_a_read_under_way(&mut client);
    let handle = taken_out(&tickets);
    returns_soon(move || {
        let no_process = WinHandle::new(unsafe { CreateEventA(None, false, false, None) }.unwrap());
        assert!(move_handle_to_process(handle, &no_process).is_err());
    });
    end_the_read(&other, read);
}

/// A close that waits holds up no other.
#[test]
fn a_handle_is_closed_while_another_one_waits() {
    // In a process of its own: what other tests close would reach the same threads.
    if std::env::var_os("IPC_TEST_ALONE").is_none() {
        let status = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "platform::windows::discard_tests::a_handle_is_closed_while_another_one_waits",
            ])
            .env("IPC_TEST_ALONE", "1")
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    let mut client = child();
    let (tickets, other, read) = brought_with_a_read_under_way(&mut client);
    let waits = taken_out(&tickets);
    returns_soon(move || drop(waits));
    // Until its thread is in the close.
    thread::sleep(Duration::from_millis(500));
    for _ in 0..3 {
        let (end, peer) = synchronous_pipe();
        let brought = deposited(&mut client, number_of(&end));
        drop(end);
        drop(brought);
        // The read ends with an error once the last handle of the other end is closed.
        returns_soon(move || {
            let mut byte = [0u8];
            let mut read = 0;
            let ended = unsafe { ReadFile(peer.as_raw(), Some(&mut byte), Some(&mut read), None) };
            assert!(ended.is_err());
        });
    }
    end_the_read(&other, read);
}
