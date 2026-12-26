// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! Tests of what the first process holds for a child to which it sends: it is counted, bounded,
//! and closed when the child has ended, and so is the thread that serves the child.
//!
//! A test that compares `handles_in_transit` with a number runs in a process of its own
//! (`run_alone_in`), whose table holds nothing but the test's handles.

use std::os::windows::io::{AsHandle, AsRawHandle, BorrowedHandle, FromRawHandle, OwnedHandle};
use std::process::{Command, Stdio};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use windows::core::Error as WinError;
use windows::Win32::Foundation::{ERROR_IO_PENDING, ERROR_NOT_ENOUGH_QUOTA, ERROR_NOT_FOUND, HANDLE};
use windows::Win32::Storage::FileSystem::ReadFile;
use windows::Win32::System::IO::{GetOverlappedResult, OVERLAPPED};
use windows::Win32::System::Threading::{
    GetCurrentProcess, PROCESS_DUP_HANDLE, PROCESS_SYNCHRONIZE,
};

use super::super::broker::testing::{
    deposit_own_control_pipe, duplicate_child_end, serve_on_threads, waiting_behind, Client,
};
use super::super::broker::{self, ChildLink, Ticket, Transfer};
use super::super::{
    channel, BlockingMode, Message, OsIpcChannel, OsIpcOneShotServer, OsIpcReceiver, OsIpcSender,
    WinIpcError,
};
use super::large_send::{is_alone, run_alone_in, EndsWithTheTest};
use super::{
    accept, close, counting_handles, new_event, number_of, receive, wait_until_swept, PATIENCE,
};
use crate::ipc;
use crate::platform::OsIpcSharedMemory;
use crate::test::{get_channel_name_arg, spawn_server, spawn_server_inheriting};

/// The size of the regions that are sent here.
const REGION: usize = 256 * 1024;

fn region() -> OsIpcSharedMemory {
    OsIpcSharedMemory::from_byte(7, REGION)
}

/// A link whose child is this process, a client for the child's end, and a channel on which that
/// child is told things. The child ends when the client is dropped.
fn child_that_is_told_things() -> (Client, OsIpcSender, OsIpcReceiver) {
    let link = ChildLink::new().expect("a control pipe");
    let (to_child, hears) = channel().unwrap();
    assert!(link.reads_from(&to_child));
    let client = Client::new(duplicate_child_end(&link));
    let this_process = unsafe { BorrowedHandle::borrow_raw(GetCurrentProcess().0) };
    link.serve(this_process).expect("the link is served");
    (client, to_child, hears)
}

fn assert_over_the_bound(error: WinError) {
    assert_eq!(error.code(), ERROR_NOT_ENOUGH_QUOTA.to_hresult());
}

const MESSAGES: usize = 100;

/// The part of a child that has been taken over: it reads the bytes of [`MESSAGES`] messages,
/// takes none of their handles, says so, and then only waits.
fn read_raw(name: String) -> ! {
    assert!(broker::is_child());
    let to_parent = OsIpcSender::connect(name).unwrap();
    let (sender, receiver) = channel().unwrap();
    to_parent
        .send(b"ready", vec![OsIpcChannel::Sender(sender)], vec![])
        .unwrap();
    let mut reader = receiver.reader.into_inner();
    // All of the messages have the same size.
    let mut size = None;
    while size.is_none_or(|size| reader.read_buf.len() < MESSAGES * size) {
        reader.start_read().unwrap();
        reader.fetch_async_result(BlockingMode::Blocking).unwrap();
        size = Message::from_bytes(&reader.read_buf).map(|message| message.size());
    }
    to_parent.send(b"read them all", vec![], vec![]).unwrap();
    thread::sleep(PATIENCE * 3);
    unsafe { libc::exit(0) }
}

/// Issue 772 of `preck-dev/project-sisu`.
#[test]
fn what_a_child_does_not_redeem_is_closed_when_it_has_ended() {
    const TEST: &str = "what_a_child_does_not_redeem_is_closed_when_it_has_ended";
    if let Some(name) = get_channel_name_arg("reads_raw") {
        read_raw(name);
    }
    if !is_alone() {
        return run_alone_in(module_path!(), TEST);
    }

    let (server, name) = OsIpcOneShotServer::new().unwrap();
    let mut child = EndsWithTheTest(spawn_server(TEST, &[("reads_raw", &*name)]));
    let (from_child, mut message) = accept(server, &mut child.0);
    let to_child = message.os_ipc_channels[0].to_sender();
    let before = broker::handles_in_transit();

    for _ in 0..MESSAGES {
        to_child.send(b"pixels", vec![], vec![region()]).unwrap();
    }
    assert_eq!(receive(&from_child, &mut child.0).data, b"read them all");
    assert_eq!(broker::handles_in_transit(), before + MESSAGES);
    assert_eq!(
        waiting_behind(&to_child),
        Some((MESSAGES, (MESSAGES * REGION) as u64))
    );

    child.0.kill().expect("the child can be killed");
    child.0.wait().expect("the child ends");
    let ended = Instant::now();
    // They leave the table together, and are then closed one after the other.
    while broker::handles_in_transit() != before || waiting_behind(&to_child) != Some((0, 0)) {
        assert!(
            ended.elapsed() < broker::GRACE_AFTER_A_CHILD + Duration::from_secs(2),
            "{} handles are still there, and {:?} are counted",
            broker::handles_in_transit() - before,
            waiting_behind(&to_child)
        );
        thread::sleep(Duration::from_millis(20));
    }
    println!(
        "{MESSAGES} handles that a child did not redeem were closed {} ms after its end",
        ended.elapsed().as_millis()
    );

    // Whoever still sends to it gets an error and leaves nothing behind.
    assert!(to_child.send(b"pixels", vec![], vec![region()]).is_err());
    assert_eq!(broker::handles_in_transit(), before);
}

#[test]
fn a_child_is_sent_only_so_many_handles() {
    const MOST: usize = broker::MOST_IN_TRANSIT_TO_A_CHILD;
    let _alone = counting_handles();
    let (mut client, to_child, _hears) = child_that_is_told_things();
    let (_other_client, to_other_child, _other_hears) = child_that_is_told_things();
    let event = new_event();
    let deposit = |to: &OsIpcSender, count: usize| {
        let transfers = (0..count).map(|_| Transfer::Copy(&event, 0)).collect();
        broker::deposit(transfers, to.handle.end.as_ref())
    };

    let held = deposit(&to_child, MOST).unwrap();
    assert_over_the_bound(deposit(&to_child, 1).unwrap_err());

    // A message with a handle is refused whole: the channel end in it is closed.
    let (carried, other_end) = channel().unwrap();
    match to_child.send(b"no room", vec![OsIpcChannel::Sender(carried)], vec![]) {
        Err(WinIpcError::WinError(error)) => assert_over_the_bound(error),
        other => panic!("not refused: {other:?}"),
    }
    let error = other_end.try_recv_timeout(PATIENCE).unwrap_err();
    assert!(error.channel_is_closed(), "{error:?}");
    // One without is sent; another child has its own bound; and so has what the child deposits.
    to_child.send(b"no handle", vec![], vec![]).unwrap();
    drop(broker::redeem(&deposit(&to_other_child, 1).unwrap()).unwrap());
    drop(broker::redeem(&client.deposit(&[number_of(&event)]).unwrap()).unwrap());

    // A handle that the child redeems makes room for one more, and no more than one.
    close(client.redeem(&held[..1]).unwrap()[0]);
    assert_over_the_bound(deposit(&to_child, 2).unwrap_err());
    let one_more = deposit(&to_child, 1).unwrap();
    assert_over_the_bound(deposit(&to_child, 1).unwrap_err());

    // So does one that is taken back.
    drop(broker::redeem(&held[1..]).unwrap());
    drop(broker::redeem(&one_more).unwrap());
    assert_eq!(waiting_behind(&to_child), Some((0, 0)));
}

#[test]
fn a_child_is_sent_only_so_much_shared_memory() {
    const MOST: u64 = broker::MOST_SHARED_IN_TRANSIT_TO_A_CHILD;
    let (_client, to_child, hears) = child_that_is_told_things();
    let event = new_event();
    // The table takes the length from the sender, so no memory is needed to test the bound.
    let deposit = |sizes: &[u64]| {
        let transfers = sizes
            .iter()
            .map(|&bytes| Transfer::Copy(&event, bytes))
            .collect();
        broker::deposit(transfers, to_child.handle.end.as_ref())
    };
    let give_back = |tickets: &[Ticket]| drop(broker::redeem(tickets).unwrap());

    let first = deposit(&[MOST / 2]).unwrap();
    // The regions of one message count together.
    assert_over_the_bound(deposit(&[MOST / 2, 1]).unwrap_err());
    let second = deposit(&[MOST / 2]).unwrap();
    assert_over_the_bound(deposit(&[1]).unwrap_err());
    // Something without shared memory is not held up by it.
    give_back(&deposit(&[0]).unwrap());
    give_back(&first);
    give_back(&deposit(&[1]).unwrap());
    give_back(&second);

    // A message that is over the bound by itself goes through when no other waits, and only then.
    let large = deposit(&[MOST, 1]).unwrap();
    assert_over_the_bound(deposit(&[1]).unwrap_err());
    give_back(&large);
    let small = deposit(&[1]).unwrap();
    assert_over_the_bound(deposit(&[MOST, 1]).unwrap_err());
    give_back(&small);
    assert_eq!(waiting_behind(&to_child), Some((0, 0)));

    // What `send` counts is the length of the region.
    to_child.send(b"pixels", vec![], vec![region()]).unwrap();
    assert_eq!(waiting_behind(&to_child), Some((1, REGION as u64)));
    assert_eq!(hears.recv().unwrap().os_ipc_shared_memory_regions.len(), 1);
    assert_eq!(waiting_behind(&to_child), Some((0, 0)));
}

#[test]
fn what_goes_through_a_sending_end_of_a_child_counts_for_it() {
    let (mut client, _to_child, _hears) = child_that_is_told_things();
    let (sender, receiver) = channel().unwrap();

    // The child sends it to the first process, as with a request that wants an answer.
    let tickets = client.deposit(&[number_of(&sender.handle)]).unwrap();
    let answers = OsIpcSender::from_handle(broker::redeem(&tickets).unwrap().remove(0));
    assert_eq!(waiting_behind(&answers), Some((0, 0)));
    answers.send(b"pixels", vec![], vec![region()]).unwrap();
    assert_eq!(waiting_behind(&answers), Some((1, REGION as u64)));
    let copy = answers.clone();
    copy.send(b"pixels", vec![], vec![region()]).unwrap();
    assert_eq!(waiting_behind(&answers), Some((2, 2 * REGION as u64)));

    // It stays so when the end travels inside the first process.
    let (inside, takes) = channel().unwrap();
    inside
        .send(b"", vec![OsIpcChannel::Sender(copy)], vec![])
        .unwrap();
    let moved = takes.recv().unwrap().os_ipc_channels[0].to_sender();
    assert_eq!(waiting_behind(&moved), Some((2, 2 * REGION as u64)));

    receiver.recv().unwrap();
    receiver.recv().unwrap();
    assert_eq!(waiting_behind(&answers), Some((0, 0)));
}

#[test]
fn what_goes_to_a_receiving_end_that_a_child_got_counts_for_it() {
    let (mut client, to_child, _hears) = child_that_is_told_things();

    // In a message to the child: from the moment that it is sent.
    let (sender, receiver) = channel().unwrap();
    let earlier_copy = sender.clone();
    assert_eq!(waiting_behind(&sender), None);
    to_child
        .send(b"", vec![OsIpcChannel::Receiver(receiver)], vec![])
        .unwrap();
    // The receiving end itself waits for the child.
    assert_eq!(waiting_behind(&sender), Some((1, 0)));
    earlier_copy
        .send(b"pixels", vec![], vec![region()])
        .unwrap();
    assert_eq!(waiting_behind(&to_child), Some((2, REGION as u64)));

    // In a message of which the first process did not know who reads it: when the child redeems.
    let (sender, receiver) = channel().unwrap();
    let handle = receiver.reader.into_inner().handle.take();
    let tickets = broker::deposit(vec![Transfer::Move(handle)], None).unwrap();
    assert_eq!(waiting_behind(&sender), None);
    let numbers = client.redeem(&tickets).unwrap();
    assert_eq!(waiting_behind(&sender), Some((2, REGION as u64)));
    close(numbers[0]);

    // A sending end that goes to the child says nothing about who reads.
    let (sender, _receiver) = channel().unwrap();
    to_child
        .send(b"", vec![OsIpcChannel::Sender(sender.clone())], vec![])
        .unwrap();
    assert_eq!(waiting_behind(&sender), None);
}

#[test]
fn a_child_is_named_as_the_reader_once() {
    let (first, second) = (ChildLink::new().unwrap(), ChildLink::new().unwrap());
    let (sender, _receiver) = channel().unwrap();
    assert!(first.reads_from(&sender));
    assert!(first.reads_from(&sender.clone()));
    assert!(!second.reads_from(&sender));

    // An end that was a handle in between is not known as one of a channel of this process.
    let sender = OsIpcSender::from(OwnedHandle::from(sender));
    assert!(!first.reads_from(&sender));

    let (sender, _receiver) = ipc::channel::<String>().unwrap();
    assert!(sender.is_read_by(&second));
    assert!(!sender.is_read_by(&first));
}

#[test]
fn what_was_sent_before_a_child_got_the_receiving_end_is_closed_too() {
    const TEST: &str = "what_was_sent_before_a_child_got_the_receiving_end_is_closed_too";
    if !is_alone() {
        return run_alone_in(module_path!(), TEST);
    }
    let (client, to_child, _hears) = child_that_is_told_things();
    let (_other_client, to_other_child, _other_hears) = child_that_is_told_things();

    // These two stay: one for another child, and one that this process sent to itself.
    to_other_child
        .send(b"pixels", vec![], vec![region()])
        .unwrap();
    let (to_itself, itself) = channel().unwrap();
    to_itself.send(b"pixels", vec![], vec![region()]).unwrap();
    assert_eq!(broker::handles_in_transit(), 2);

    // A region waits in a channel, whose receiving end waits in a second channel, whose
    // receiving end goes to the child. Four handles; only the last is counted.
    let (inner, inner_receiver) = channel().unwrap();
    inner.send(b"pixels", vec![], vec![region()]).unwrap();
    let (outer, outer_receiver) = channel().unwrap();
    outer
        .send(b"", vec![OsIpcChannel::Receiver(inner_receiver)], vec![])
        .unwrap();
    outer.send(b"pixels", vec![], vec![region()]).unwrap();
    to_child
        .send(b"", vec![OsIpcChannel::Receiver(outer_receiver)], vec![])
        .unwrap();
    assert_eq!(broker::handles_in_transit(), 6);
    assert_eq!(waiting_behind(&to_child), Some((1, 0)));

    drop(client);
    let ended = Instant::now();
    while broker::handles_in_transit() > 2 {
        assert!(
            ended.elapsed() < PATIENCE,
            "{} handles are still there",
            broker::handles_in_transit()
        );
        thread::sleep(Duration::from_millis(20));
    }
    // Nothing more goes into any of the three.
    for sender in [&to_child, &outer, &inner] {
        assert!(sender.send(b"pixels", vec![], vec![region()]).is_err());
    }
    assert_eq!(broker::handles_in_transit(), 2);
    assert_eq!(itself.recv().unwrap().data, b"pixels");
}

/// Issue 718 of `preck-dev/project-sisu`: a child deposits its end of the control pipe, another
/// process gets it and keeps it, and the child ends.
#[test]
fn cross_process_whoever_keeps_the_control_pipe_of_a_child_that_ended_is_cut_off() {
    const TEST: &str =
        "cross_process_whoever_keeps_the_control_pipe_of_a_child_that_ended_is_cut_off";
    if let Some(name) = get_channel_name_arg("leaves") {
        // The child.
        let to_parent = OsIpcSender::connect(name).unwrap();
        let (sender, receiver) = channel().unwrap();
        let tickets = deposit_own_control_pipe(2);
        to_parent
            .send(
                tickets.as_flattened(),
                vec![OsIpcChannel::Sender(sender)],
                vec![],
            )
            .unwrap();
        receiver.recv().unwrap();
        unsafe { libc::exit(0) }
    }
    if let Some(argument) = get_channel_name_arg("keeps") {
        // The other process. It reads from the pipe, which gives nothing for as long as the pipe
        // is there, and it keeps its handle afterwards.
        let (number, name) = argument.split_once(',').unwrap();
        let number: usize = number.parse().unwrap();
        let to_parent = OsIpcSender::connect(name.to_owned()).unwrap();
        to_parent.send(b"has it", vec![], vec![]).unwrap();
        let mut byte = [0u8; 1];
        let mut count = 0;
        let pipe = HANDLE(number as _);
        let mut overlapped: OVERLAPPED = unsafe { std::mem::zeroed() };
        let result =
            match unsafe { ReadFile(pipe, Some(&mut byte), None, Some(&mut overlapped)) } {
                Err(error) if error.code() != ERROR_IO_PENDING.to_hresult() => Err(error),
                _ => unsafe { GetOverlappedResult(pipe, &overlapped, &mut count, true) },
            };
        let said: &[u8] = if result.is_err() {
            b"cut off"
        } else {
            b"read something"
        };
        to_parent.send(said, vec![], vec![]).unwrap();
        thread::sleep(PATIENCE * 3);
        unsafe { libc::exit(0) }
    }

    let (server, name) = OsIpcOneShotServer::new().unwrap();
    let mut child = EndsWithTheTest(spawn_server(TEST, &[("leaves", &*name)]));
    let (_from_child, mut message) = accept(server, &mut child.0);
    let tickets: Vec<Ticket> = message
        .data
        .chunks_exact(size_of::<Ticket>())
        .map(|chunk| chunk.try_into().unwrap())
        .collect();
    let to_child = message.os_ipc_channels[0].to_sender();

    let mut control_pipe = broker::redeem(&tickets[..1]).unwrap().remove(0);
    let control_pipe = unsafe { OwnedHandle::from_raw_handle(control_pipe.take_raw().0) };
    let (server, name) = OsIpcOneShotServer::new().unwrap();
    let mut keeper = EndsWithTheTest(spawn_server_inheriting(
        TEST,
        &[(
            "keeps",
            &*format!("{},{name}", control_pipe.as_raw_handle() as usize),
        )],
        &[control_pipe.as_raw_handle()],
    ));
    drop(control_pipe);
    let (from_keeper, message) = accept(server, &mut keeper.0);
    assert_eq!(message.data, b"has it");
    // While the child is there, so is its pipe.
    assert!(from_keeper
        .try_recv_timeout(Duration::from_millis(500))
        .is_err());

    to_child.send(b"end", vec![], vec![]).unwrap();
    assert!(child.0.wait().expect("the child ends").success());
    assert_eq!(receive(&from_keeper, &mut keeper.0).data, b"cut off");
    // The thread that served the child has ended its service: it is the one that closes this.
    wait_until_swept(&tickets[1]);
    assert!(
        keeper.0.try_wait().expect("it can be asked").is_none(),
        "the other process was there all the time"
    );
}

fn wait_until_finished(thread: &JoinHandle<()>, what: &str) {
    let started = Instant::now();
    while !thread.is_finished() {
        assert!(started.elapsed() < PATIENCE, "{what} is still there");
        thread::sleep(Duration::from_millis(50));
    }
}

/// The same while the serving thread is not waiting for a request but for room for its answer.
#[test]
fn the_service_ends_with_the_process_while_it_waits_to_answer() {
    let _alone = counting_handles();
    // Another program, which waits for input until it is killed.
    let mut process = EndsWithTheTest(
        Command::new("cmd.exe")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("a process"),
    );
    let link = ChildLink::new().expect("a control pipe");
    let mut kept = Client::new(duplicate_child_end(&link));
    let rights = PROCESS_DUP_HANDLE | PROCESS_SYNCHRONIZE;
    let [serving, waiting] = serve_on_threads(link, process.0.as_handle(), rights);

    // The child is served for as long as it lives.
    let error = kept.redeem(&[[0xA5; 16]]).unwrap_err();
    assert_eq!(error.code(), ERROR_NOT_FOUND.to_hresult());
    // The answer is twice as long as the buffer of the pipe, and nobody reads it.
    kept.deposit_and_not_read(8192);
    thread::sleep(Duration::from_millis(200));
    assert!(!serving.is_finished() && !waiting.is_finished());

    process.0.kill().unwrap();
    process.0.wait().unwrap();
    wait_until_finished(&waiting, "the waiting thread");
    wait_until_finished(&serving, "the serving thread");
    assert!(kept.deposit(&[u64::MAX]).is_err());
}

#[test]
fn a_wait_that_fails_is_not_the_end_of_the_child() {
    let link = ChildLink::new().expect("a control pipe");
    let mut child = Client::new(duplicate_child_end(&link));
    let this_process = unsafe { BorrowedHandle::borrow_raw(GetCurrentProcess().0) };
    // Without the right to wait for the process.
    let [serving, waiting] = serve_on_threads(link, this_process, PROCESS_DUP_HANDLE);
    wait_until_finished(&waiting, "the waiting thread");

    // The child is still served.
    let event = new_event();
    let tickets = child.deposit(&[number_of(&event)]).unwrap();
    assert_eq!(broker::redeem(&tickets).unwrap().len(), 1);

    // The end of its pipe still ends the service.
    drop(child);
    wait_until_finished(&serving, "the serving thread");
}
