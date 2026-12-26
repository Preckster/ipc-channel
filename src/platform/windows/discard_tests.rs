// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! Tests of `OsIpcReceiver::discard`. Topic `discard`.

use std::os::windows::io::BorrowedHandle;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use windows::core::PCSTR;
use windows::Win32::Foundation::HANDLE;
use windows::Win32::Storage::FileSystem::{
    CreateFileA, ReadFile, FILE_ATTRIBUTE_NORMAL, FILE_FLAG_OVERLAPPED, FILE_GENERIC_READ,
    FILE_GENERIC_WRITE, FILE_SHARE_MODE, OPEN_EXISTING, PIPE_ACCESS_DUPLEX,
};
use windows::Win32::System::Pipes::{
    CreateNamedPipeA, PIPE_READMODE_BYTE, PIPE_TYPE_BYTE, PIPE_TYPE_MESSAGE,
};
use windows::Win32::System::Threading::{CreateEventA, GetCurrentProcess};

use super::broker::testing::{duplicate_child_end, is_in_table, Client, AS_A_RECEIVING_END};
use super::broker::{ChildLink, Ticket, Transfer};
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

/// Refused, or taken in as an end of a channel or as something else.
fn offered(client: &mut Client, number: u64) -> Option<bool> {
    let tickets = client.deposit(&[number]).ok()?;
    Some(broker::redeem(&tickets).unwrap().pop().unwrap().overlapped)
}

/// The two ends of a pipe that is as this library makes them, but keeps messages apart.
fn message_pipe() -> (WinHandle, WinHandle) {
    let name = make_pipe_name(&make_pipe_id());
    let name = PCSTR::from_raw(name.as_ptr() as *const u8);
    let server = unsafe {
        CreateNamedPipeA(
            name,
            PIPE_ACCESS_DUPLEX | FILE_FLAG_OVERLAPPED,
            PIPE_TYPE_MESSAGE | PIPE_READMODE_BYTE,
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
            FILE_FLAG_OVERLAPPED,
            None,
        )
    }
    .unwrap();
    (WinHandle::new(server), WinHandle::new(other))
}

#[test]
fn only_an_end_of_a_channel_of_this_library_is_taken_in() {
    let mut client = child();
    let (sender, receiver) = channel().unwrap();
    let receiving = receiver.reader.into_inner().handle.take();
    let sending = number_of(&sender.handle);
    let (synchronous, synchronous_other) = synchronous_pipe();
    let event = WinHandle::new(unsafe { CreateEventA(None, false, false, None) }.unwrap());
    let (messages, messages_other) = message_pipe();
    for (number, expected) in [
        (number_of(&receiving) | AS_A_RECEIVING_END, Some(true)),
        (sending, Some(true)),
        (number_of(&event), Some(false)),
        (number_of(&receiving), None),
        (sending | AS_A_RECEIVING_END, None),
        (number_of(&synchronous), None),
        (number_of(&synchronous) | AS_A_RECEIVING_END, None),
        (number_of(&synchronous_other), None),
        (number_of(&event) | AS_A_RECEIVING_END, None),
        (number_of(&messages) | AS_A_RECEIVING_END, None),
        (number_of(&messages_other), None),
    ] {
        assert_eq!(offered(&mut client, number), expected, "{number:#x}");
    }
}

/// The question about a synchronous end waits for the read under way on it. It is asked on the
/// thread of the child that sent the end, so another child is served meanwhile.
#[test]
fn another_child_is_served_while_an_end_with_a_read_under_way_is_looked_at() {
    let mut client = child();
    let mut other_client = child();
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
    let asking = thread::spawn(move || client.deposit(&[number as u64]).is_err());
    thread::sleep(Duration::from_millis(500));
    let (sender, _receiver) = channel().unwrap();
    let sending = number_of(&sender.handle);
    let (done, served) = mpsc::channel();
    thread::spawn(move || done.send(offered(&mut other_client, sending)));
    assert_eq!(served.recv_timeout(SOON), Ok(Some(true)));
    assert!(!read.is_finished(), "nothing was read under way");
    write_buf(&other, b"x", AtomicMode::Atomic).unwrap();
    read.join().unwrap();
    assert!(asking.join().unwrap(), "the end was taken in");
}
