// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! Tests of the module `large_send`: a `send` of a large message returns with an error when
//! its receiver is gone, or at the limit when one is set, and the handles that it had deposited
//! are taken back.
//!
//! Each test runs its scenario in a process of its own (`run_alone`): a first process whose
//! table holds nothing but the test's handles, so that `handles_in_transit` can be compared
//! with a number, and whose limit no other test sees. That process prints what it measured; it
//! is started with `--nocapture`, so the lines are in the output of `cargo test`.

use std::ffi::c_void;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};
use std::{env, io, mem, thread};

use windows::Win32::Foundation::{
    ERROR_BROKEN_PIPE, ERROR_NO_DATA, ERROR_PIPE_NOT_CONNECTED, ERROR_TIMEOUT,
};
use windows::Win32::System::JobObjects::{
    AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_PROCESS_MEMORY,
    JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
    SetInformationJobObject,
};
use windows::Win32::System::Threading::GetCurrentProcess;
use windows::core::HRESULT;

use super::super::tests::send_stated_data;
use super::super::{
    AtomicMode, OsIpcChannel, OsIpcOneShotServer, OsIpcReceiver, OsIpcSender, WinIpcError, broker,
    channel, write_buf,
};
use super::{PATIENCE, accept, big_data};
use crate::ipc::IpcMessage;
use crate::platform::limits::MAX_MESSAGE_LEN;
use crate::test::{get_channel_name_arg, spawn_server};

/// How long a `send` of a large message may take to return once its receiver is gone. The
/// sender asks every tenth of a second (`broker::LARGE_SEND_CHECK_EVERY`); the rest is for a
/// busy runner.
const NOTICED_WITHIN: Duration = Duration::from_secs(5);

/// How long a test watches a `send` that is to wait, before it takes the receiver away.
const WATCHED_FOR: Duration = Duration::from_secs(2);

/// How long the process of `run_alone` may take.
const ALONE_PATIENCE: Duration = Duration::from_secs(180);

/// A started process that ends with the test, however the test ends.
pub(super) struct EndsWithTheTest(pub(super) Child);

impl Drop for EndsWithTheTest {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Whether this process is the one that `run_alone` started.
pub(super) fn is_alone() -> bool {
    get_channel_name_arg("alone").is_some()
}

/// Run the test `test` of this module again, in a process of its own, and require that it
/// passes there. That process is not given a control pipe: it is a first process.
fn run_alone(test: &str) {
    run_alone_in(module_path!(), test);
}

/// [`run_alone`] for a test of the module with the path `module`.
pub(super) fn run_alone_in(module: &str, test: &str) {
    let (_, module) = module.split_once("::").expect("a module of this crate");
    let mut alone = EndsWithTheTest(
        Command::new(env::current_exe().unwrap())
            .arg(format!("{module}::{test}"))
            .args(["--exact", "--nocapture", "channel_name-alone:1"])
            .stdin(Stdio::null())
            .spawn()
            .expect("the test's own process starts"),
    );
    let started = Instant::now();
    loop {
        if let Some(status) = alone.0.try_wait().expect("the process can be asked") {
            assert!(
                status.success(),
                "the test failed in its own process ({status}); its output is above"
            );
            return;
        }
        assert!(
            started.elapsed() < ALONE_PATIENCE,
            "the test's own process did not end in {ALONE_PATIENCE:?}"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

/// The part of a child that holds a receiving end and never reads from it: it connects to
/// `name`, sends the sending end of a channel that it made, and then only waits. It ends by
/// itself after a while, so that no run leaves it behind.
fn never_read(name: String) -> ! {
    assert!(broker::is_child());
    let to_parent = OsIpcSender::connect(name).unwrap();
    let (sender, receiver) = channel().unwrap();
    to_parent
        .send(b"ready", vec![OsIpcChannel::Sender(sender)], vec![])
        .unwrap();
    thread::sleep(PATIENCE * 3);
    drop(receiver);
    unsafe { libc::exit(0) }
}

/// Start the child of `never_read`, and return it with the sending end of its channel.
fn child_that_never_reads(test: &str) -> (EndsWithTheTest, OsIpcSender) {
    let (server, name) = OsIpcOneShotServer::new().unwrap();
    let mut child = EndsWithTheTest(spawn_server(test, &[("never_reads", &*name)]));
    let (_from_child, mut message) = accept(server, &mut child.0);
    assert_eq!(message.data, b"ready");
    let to_child = message.os_ipc_channels[0].to_sender();
    (child, to_child)
}

type Sent = (Result<(), WinIpcError>, Duration);

/// Send a large message on a thread of its own, with the sending end of another channel in
/// it, as a message that asks for a reply has. Returns where the outcome of `send` arrives,
/// with the time that `send` took, and the receiving end of the other channel.
fn send_large_on_a_thread(sender: OsIpcSender) -> (mpsc::Receiver<Sent>, OsIpcReceiver) {
    let (reply_sender, reply_receiver) = channel().unwrap();
    let (outcome_sender, outcome) = mpsc::channel();
    thread::spawn(move || {
        // As a thread that serves this child only: it waits, and hears of an error.
        broker::let_sends_of_this_thread_wait();
        let started = Instant::now();
        let result = sender.send(
            &big_data(),
            vec![OsIpcChannel::Sender(reply_sender)],
            vec![],
        );
        let _ = outcome_sender.send((result, started.elapsed()));
    });
    (outcome, reply_receiver)
}

/// Put this process into a job that lets it commit `most` bytes and no more.
fn limit_memory(most: usize) {
    unsafe {
        let job = CreateJobObjectW(None, None).expect("a job");
        let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
        limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_PROCESS_MEMORY;
        limits.ProcessMemoryLimit = most;
        SetInformationJobObject(
            job,
            JobObjectExtendedLimitInformation,
            &limits as *const _ as *const c_void,
            mem::size_of_val(&limits) as u32,
        )
        .expect("the limit is set");
        AssignProcessToJobObject(job, GetCurrentProcess()).expect("the process is in the job");
    }
}

fn is_receivers(message: IpcMessage) -> bool {
    message
        .to::<()>()
        .expect_err("a message that does not read")
        .is_receivers_fault()
}

/// Data that is stated and does not come takes no memory, so its end is the sender's doing.
#[test]
fn a_stated_length_alone_is_not_a_shortage_of_the_receiver() {
    const TEST: &str = "a_stated_length_alone_is_not_a_shortage_of_the_receiver";
    if !is_alone() {
        return run_alone(TEST);
    }
    let (sender, receiver) = channel().unwrap();
    limit_memory(256 << 20);
    let rest_sender = send_stated_data(&sender, MAX_MESSAGE_LEN as u64);
    write_buf(&rest_sender.handle, &[0; 1024], AtomicMode::Atomic).unwrap();
    drop(rest_sender);
    assert!(!is_receivers(receiver.recv().unwrap()));
}

/// Data that comes and finds no memory is the receiver's shortage.
#[test]
fn no_memory_for_data_that_arrives_is_the_receivers_shortage() {
    const TEST: &str = "no_memory_for_data_that_arrives_is_the_receivers_shortage";
    if !is_alone() {
        return run_alone(TEST);
    }
    let (sender, receiver) = channel().unwrap();
    let data = vec![7u8; 300 << 20];
    // Room for what the sender holds, and not for as much again.
    limit_memory(556 << 20);
    let send = thread::spawn(move || sender.send(&data, vec![], vec![]).is_err());
    assert!(is_receivers(receiver.recv().unwrap()));
    assert!(send.join().unwrap());
}

fn code_of(error: &WinIpcError) -> HRESULT {
    match error {
        WinIpcError::WinError(error) => error.code(),
        other => panic!("not an error of Windows: {other:?}"),
    }
}

/// The codes with which Windows says that the other end of a pipe has been closed.
fn says_that_the_receiver_is_gone(error: &WinIpcError) -> bool {
    [ERROR_BROKEN_PIPE, ERROR_NO_DATA, ERROR_PIPE_NOT_CONNECTED]
        .iter()
        .any(|gone| code_of(error) == gone.to_hresult())
}

/// The sending end inside the message was closed when the message's handles were taken back:
/// whoever waits for a reply sees that the channel has ended.
fn assert_reply_channel_closed(reply_receiver: &OsIpcReceiver) {
    let error = reply_receiver
        .try_recv_timeout(NOTICED_WITHIN)
        .expect_err("nothing was ever sent on the channel inside the message");
    assert!(
        error.channel_is_closed(),
        "the channel inside the message is still open: {error:?}"
    );
}

/// Issue 243 of `Preckster/project-sisu`: the first process sends a large message to a child
/// that is then killed. Before, the thread stayed in `send` for ever.
#[test]
fn large_send_to_a_child_that_is_killed_returns_an_error() {
    const TEST: &str = "large_send_to_a_child_that_is_killed_returns_an_error";
    if let Some(name) = get_channel_name_arg("never_reads") {
        never_read(name);
    }
    if !is_alone() {
        return run_alone(TEST);
    }

    assert!(!broker::is_child());
    let (mut child, to_child) = child_that_never_reads(TEST);
    assert_eq!(broker::handles_in_transit(), 0);

    let (outcome, reply_receiver) = send_large_on_a_thread(to_child);
    // While the child is there and does not read, `send` waits, as it does on every system,
    // and the message's two handles wait in the table: the receiving end of the channel for
    // the data, and the sending end inside the message.
    assert!(
        outcome.recv_timeout(WATCHED_FOR).is_err(),
        "send returned while the child held the receiving end and did not read"
    );
    assert_eq!(broker::handles_in_transit(), 2);

    child.0.kill().expect("the child can be killed");
    let killed = Instant::now();
    let (result, _) = outcome
        .recv_timeout(NOTICED_WITHIN)
        .unwrap_or_else(|_| panic!("send did not return within {NOTICED_WITHIN:?} of the kill"));
    let noticed = killed.elapsed();
    let error = result.expect_err("a message to a process that was killed is not sent");
    println!(
        "a large message to a child that was killed: send returned {} ms after the kill, \
         with: {error}",
        noticed.as_millis()
    );
    assert!(says_that_the_receiver_is_gone(&error), "{error:?}");

    assert_eq!(broker::handles_in_transit(), 0);
    assert_reply_channel_closed(&reply_receiver);
}

/// The first process sends a large message to a child that is there and never reads. Without
/// a limit that waits, as on the other systems; with the limit that a process sets for itself,
/// `send` returns an error when the limit has passed.
#[test]
fn large_send_to_a_child_that_never_reads_ends_at_the_limit() {
    const TEST: &str = "large_send_to_a_child_that_never_reads_ends_at_the_limit";
    const LIMIT: Duration = Duration::from_secs(3);
    if let Some(name) = get_channel_name_arg("never_reads") {
        never_read(name);
    }
    if !is_alone() {
        return run_alone(TEST);
    }

    assert_eq!(broker::large_send_limit(), None, "a process starts without");
    broker::set_large_send_limit(Some(LIMIT));
    assert_eq!(broker::large_send_limit(), Some(LIMIT));

    let (mut child, to_child) = child_that_never_reads(TEST);
    let small = to_child.clone();
    let (outcome, reply_receiver) = send_large_on_a_thread(to_child);
    let (result, took) = outcome
        .recv_timeout(LIMIT + NOTICED_WITHIN)
        .unwrap_or_else(|_| panic!("send did not return within {:?}", LIMIT + NOTICED_WITHIN));
    let error = result.expect_err("a message that nobody took is not sent");
    println!(
        "a large message to a child that never reads, with a limit of {LIMIT:?}: send \
         returned after {} ms, with: {error}",
        took.as_millis()
    );
    assert_eq!(code_of(&error), ERROR_TIMEOUT.to_hresult(), "{error:?}");
    // As a caller of `IpcSender::send` sees it: an `io::Error` with this number.
    assert_eq!(
        io::Error::from(error).raw_os_error(),
        Some(broker::LARGE_SEND_TIMED_OUT)
    );
    // Not early: it was the limit that ended it. (A wait of Windows may end a little before
    // its time, so the limit is not required to the millisecond.)
    assert!(took >= LIMIT - Duration::from_millis(500), "{took:?}");
    assert!(
        child
            .0
            .try_wait()
            .expect("the child can be asked")
            .is_none(),
        "the child was there all the time"
    );

    assert_eq!(broker::handles_in_transit(), 0);
    assert_reply_channel_closed(&reply_receiver);
    // The channel itself is as it was: the child has not closed it.
    small.send(b"a small message", vec![], vec![]).unwrap();
}

/// The other direction: a child sends a large message to the first process, which drops the
/// receiving end without reading it. The child's `send` returns an error, and the handle that
/// the child had deposited leaves the first process's table.
#[test]
fn large_send_from_a_child_whose_receiver_is_dropped_returns_an_error() {
    const TEST: &str = "large_send_from_a_child_whose_receiver_is_dropped_returns_an_error";
    if let Some(name) = get_channel_name_arg("sends_large") {
        // The child. It says how its `send` ended by how it ends itself.
        assert!(broker::is_child());
        let to_parent = OsIpcSender::connect(name).unwrap();
        to_parent.send(b"ready", vec![], vec![]).unwrap();
        let code = match to_parent.send(&big_data(), vec![], vec![]) {
            Ok(()) => 2,
            Err(error) if says_that_the_receiver_is_gone(&error) => 0,
            Err(_) => 3,
        };
        unsafe { libc::exit(code) }
    }
    if !is_alone() {
        return run_alone(TEST);
    }

    let (server, name) = OsIpcOneShotServer::new().unwrap();
    let mut child = EndsWithTheTest(spawn_server(TEST, &[("sends_large", &*name)]));
    let (from_child, message) = accept(server, &mut child.0);
    assert_eq!(message.data, b"ready");

    // The child's large message is on its way when the receiving end of its data's channel is
    // in this process's table.
    let started = Instant::now();
    while broker::handles_in_transit() != 1 {
        assert!(
            started.elapsed() < PATIENCE,
            "the child deposited nothing in {PATIENCE:?}"
        );
        thread::sleep(Duration::from_millis(20));
    }
    thread::sleep(WATCHED_FOR);
    assert!(
        child
            .0
            .try_wait()
            .expect("the child can be asked")
            .is_none(),
        "the child's send returned while this process held the receiving end"
    );
    assert_eq!(broker::handles_in_transit(), 1);

    drop(from_child);
    let dropped = Instant::now();
    let status = loop {
        if let Some(status) = child.0.try_wait().expect("the child can be asked") {
            break status;
        }
        assert!(
            dropped.elapsed() < NOTICED_WITHIN,
            "the child's send did not return within {NOTICED_WITHIN:?} of the drop"
        );
        thread::sleep(Duration::from_millis(10));
    };
    println!(
        "a large message from a child whose receiver was dropped: the child ended {} ms \
         after the drop, with {status}",
        dropped.elapsed().as_millis()
    );
    assert_eq!(
        status.code(),
        Some(0),
        "0: its send returned that the receiver is gone; 2: its send succeeded; 3: another error"
    );
    assert_eq!(broker::handles_in_transit(), 0);
}

/// One process, as a program without children has it: the receiving end is dropped while a
/// large message waits, and before a message of either size is sent.
#[test]
fn large_send_in_one_process_returns_an_error_when_the_receiver_is_dropped() {
    const TEST: &str = "large_send_in_one_process_returns_an_error_when_the_receiver_is_dropped";
    if !is_alone() {
        return run_alone(TEST);
    }

    // Dropped while the message waits.
    let (sender, receiver) = channel().unwrap();
    let (outcome, reply_receiver) = send_large_on_a_thread(sender);
    assert!(
        outcome.recv_timeout(WATCHED_FOR).is_err(),
        "send returned while nobody read"
    );
    assert_eq!(broker::handles_in_transit(), 2);
    drop(receiver);
    let dropped = Instant::now();
    let (result, _) = outcome
        .recv_timeout(NOTICED_WITHIN)
        .unwrap_or_else(|_| panic!("send did not return within {NOTICED_WITHIN:?} of the drop"));
    let noticed = dropped.elapsed();
    let error = result.expect_err("a message whose receiver was dropped is not sent");
    println!(
        "a large message whose receiver was dropped in the same process: send returned {} ms \
         after the drop, with: {error}",
        noticed.as_millis()
    );
    assert!(says_that_the_receiver_is_gone(&error), "{error:?}");
    assert_eq!(broker::handles_in_transit(), 0);
    assert_reply_channel_closed(&reply_receiver);

    // Dropped before the message is sent: the write of the message proper fails, and what was
    // deposited for it is taken back. A large message first, then a small one.
    for data in [big_data(), b"a small message".to_vec()] {
        let (sender, receiver) = channel().unwrap();
        drop(receiver);
        let (reply_sender, reply_receiver) = channel().unwrap();
        let error = sender
            .send(&data, vec![OsIpcChannel::Sender(reply_sender)], vec![])
            .expect_err("a message to a channel without a receiver is not sent");
        assert!(says_that_the_receiver_is_gone(&error), "{error:?}");
        assert_eq!(broker::handles_in_transit(), 0);
        assert_reply_channel_closed(&reply_receiver);
    }

    // And a large message that is read arrives as before.
    let (sender, receiver) = channel().unwrap();
    let (outcome, _reply_receiver) = send_large_on_a_thread(sender);
    let mut message = receiver.recv().unwrap();
    assert_eq!(message.data, big_data());
    assert_eq!(message.os_ipc_channels.len(), 1);
    drop(message.os_ipc_channels[0].to_sender());
    let (result, _) = outcome.recv_timeout(PATIENCE).expect("send returns");
    result.expect("a message that was read was sent");
    assert_eq!(broker::handles_in_transit(), 0);
}
