// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! Tests of what a set of receivers does with completion packets (topic `packet-is-a-hint`): a
//! packet that tells of none of its reads changes nothing, and a read that ends without a packet
//! is reported all the same.

use std::collections::HashSet;
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use windows::Win32::Foundation::{
    DuplicateHandle, DUPLICATE_SAME_ACCESS, ERROR_IO_PENDING, HANDLE, INVALID_HANDLE_VALUE,
};
use windows::Win32::Storage::FileSystem::{ReadFile, SetFileCompletionNotificationModes};
use windows::Win32::System::Threading::GetCurrentProcess;
use windows::Win32::System::IO::{CancelIoEx, OVERLAPPED};

use super::super::aliased_cell::AliasedCell;
use super::super::{
    channel, read_event, AsyncData, MessageReader, NoDebug, OsIpcReceiver, OsIpcReceiverSet,
    OsIpcSender, OsTrySelectError, Overlapped, WinHandle, PIPE_BUFFER_SIZE,
};
use super::{
    ends_in_time, message_mode_channel, numbered, read_before_it_is_added, Select, WAYS_TO_SELECT,
};

/// How long a test looks whether a set reports something that it should not.
const QUIET: Duration = Duration::from_millis(100);

const STATUS_SUCCESS: i32 = 0;
const STATUS_PENDING: usize = 0x103;
const STATUS_CANCELLED: i32 = 0xC000_0120_u32 as i32;

/// `FILE_SKIP_COMPLETION_PORT_ON_SUCCESS`
const NO_PACKET_ON_SUCCESS: u8 = 1;

/// A key that no receiver has: the number of a handle is a multiple of four.
const UNKNOWN_KEY: usize = 3;

#[link(name = "ntdll", kind = "raw-dylib")]
extern "system" {
    /// What `PostQueuedCompletionStatus` calls, which cannot post the packet of a failure.
    fn NtSetIoCompletion(
        port: HANDLE,
        key: usize,
        overlapped: *mut OVERLAPPED,
        status: i32,
        bytes: usize,
    ) -> i32;
}

fn copy_of(handle: HANDLE) -> WinHandle {
    let mut copy = INVALID_HANDLE_VALUE;
    unsafe {
        DuplicateHandle(
            GetCurrentProcess(),
            handle,
            GetCurrentProcess(),
            &mut copy,
            0,
            false,
            DUPLICATE_SAME_ACCESS,
        )
    }
    .unwrap();
    WinHandle::new(copy)
}

/// A set with one receiver whose read is in flight, its sending end, its number, and another
/// handle to its pipe.
fn set_of_one() -> (OsIpcReceiverSet, OsIpcSender, u64, WinHandle) {
    let (sender, receiver) = channel().unwrap();
    let other = copy_of(receiver.reader.borrow().handle.as_raw());
    let mut set = OsIpcReceiverSet::new().unwrap();
    let id = set.add(receiver).unwrap();
    assert_eq!(set.readers.len(), 1);
    (set, sender, id, other)
}

/// Begin a read that is not one of the set. Its memory is never freed.
fn other_read(handle: &WinHandle, length: usize) -> *mut OVERLAPPED {
    let buffer = Box::leak(vec![0; length].into_boxed_slice());
    let overlapped: *mut OVERLAPPED = Box::leak(Box::<OVERLAPPED>::default());
    if let Err(error) = unsafe { ReadFile(handle.as_raw(), Some(buffer), None, Some(overlapped)) } {
        assert_eq!(error.code(), ERROR_IO_PENDING.to_hresult());
    }
    overlapped
}

/// The key and the address in the packet of a read that is in flight in the set.
fn read_in_flight(set: &OsIpcReceiverSet, index: usize) -> (usize, *mut OVERLAPPED) {
    let async_data = unsafe { set.readers[index].r#async.as_ref().unwrap().alias() };
    let overlapped: *const OVERLAPPED = &***async_data.ov;
    (
        async_data.handle.as_raw().0 as usize,
        overlapped as *mut OVERLAPPED,
    )
}

fn post(set: &OsIpcReceiverSet, (key, overlapped): (usize, *mut OVERLAPPED), status: i32) {
    let posted = unsafe { NtSetIoCompletion(set.iocp.as_raw(), key, overlapped, status, 0) };
    assert_eq!(posted, 0);
}

fn assert_reports_nothing(set: &mut OsIpcReceiverSet) {
    let before = Instant::now();
    match set.try_select_timeout(QUIET) {
        Err(OsTrySelectError::Empty) => {},
        Err(error) => panic!("the set failed: {error:?}"),
        Ok(results) => panic!("reported: {:?}", numbered(results)),
    }
    assert!(before.elapsed() >= QUIET, "it did not wait");
    assert!(matches!(set.try_select(), Err(OsTrySelectError::Empty)));
}

/// The receiver `id` still gets what is sent to it, byte for byte.
fn assert_goes_on(select: Select, set: &mut OsIpcReceiverSet, sender: &OsIpcSender, id: u64) {
    let long: Vec<u8> = (0..50_000u32).map(|n| (n % 251) as u8).collect();
    for data in [b"short".to_vec(), long, b"last".to_vec()] {
        sender.send(&data, vec![], vec![]).unwrap();
        assert_eq!(select(set), [(id, Some(data))]);
    }
}

#[test]
fn the_packet_of_another_read_that_was_cancelled_is_passed_over() {
    for select in WAYS_TO_SELECT {
        ends_in_time(move || {
            let (mut set, sender, id, other) = set_of_one();
            let read = other_read(&other, 100);
            unsafe { CancelIoEx(other.as_raw(), Some(read)) }.unwrap();
            assert_reports_nothing(&mut set);
            assert_goes_on(select, &mut set, &sender, id);
        });
    }
}

#[test]
fn the_packet_of_another_read_that_brought_data_is_passed_over() {
    for select in WAYS_TO_SELECT {
        ends_in_time(move || {
            let (mut set, sender, id, other) = set_of_one();
            // The reads of a pipe are served in their order: first that of the set.
            other_read(&other, 100);
            sender.send(b"for the set", vec![], vec![]).unwrap();
            sender.send(b"for the other", vec![], vec![]).unwrap();
            assert_eq!(select(&mut set), [(id, Some(b"for the set".to_vec()))]);
            assert_reports_nothing(&mut set);
            assert_goes_on(select, &mut set, &sender, id);
        });
    }
}

#[test]
fn the_packet_of_another_read_of_no_bytes_is_passed_over() {
    for select in WAYS_TO_SELECT {
        ends_in_time(move || {
            let (mut set, sender, id, other) = set_of_one();
            other_read(&other, 0);
            for data in [b"first", b"other"] {
                sender.send(data, vec![], vec![]).unwrap();
            }
            for data in [b"first", b"other"] {
                assert_eq!(select(&mut set), [(id, Some(data.to_vec()))]);
            }
            assert_reports_nothing(&mut set);
            assert_goes_on(select, &mut set, &sender, id);
        });
    }
}

/// Post a packet to a set with one read in flight; the set must not take it for that read's.
fn assert_passed_over(packet: fn(&OsIpcReceiverSet) -> (usize, *mut OVERLAPPED)) {
    for status in [STATUS_SUCCESS, STATUS_CANCELLED] {
        for select in WAYS_TO_SELECT {
            ends_in_time(move || {
                let (mut set, sender, id, other) = set_of_one();
                post(&set, packet(&set), status);
                assert_reports_nothing(&mut set);
                post(&set, packet(&set), status);
                assert_goes_on(select, &mut set, &sender, id);
                post(&set, packet(&set), status);
                drop(set);
                // The pipe is open for as long as any handle to its receiving end is.
                drop(other);
                assert!(sender.send(b"nobody", vec![], vec![]).is_err());
            });
        }
    }
}

#[test]
fn a_packet_that_comes_while_the_read_it_names_is_in_flight_is_passed_over() {
    assert_passed_over(|set| read_in_flight(set, 0));
}

#[test]
fn a_packet_with_an_unknown_key_is_passed_over() {
    assert_passed_over(|set| (UNKNOWN_KEY, read_in_flight(set, 0).1));
}

#[test]
fn a_packet_that_names_no_read_is_passed_over() {
    assert_passed_over(|set| (read_in_flight(set, 0).0, ptr::null_mut()));
}

#[test]
fn a_packet_for_a_receiver_that_has_ended_is_passed_over() {
    for select in WAYS_TO_SELECT {
        ends_in_time(move || {
            let (mut set, sender, id, _other) = set_of_one();
            let its_read = read_in_flight(&set, 0);
            let (second_sender, second) = channel().unwrap();
            let second = set.add(second).unwrap();
            drop(sender);
            assert_eq!(select(&mut set), [(id, None)]);
            post(&set, its_read, STATUS_SUCCESS);
            post(&set, its_read, STATUS_CANCELLED);
            assert_reports_nothing(&mut set);
            assert_goes_on(select, &mut set, &second_sender, second);
        });
    }
}

#[test]
fn a_packet_for_a_receiver_that_has_no_read_in_flight_is_passed_over() {
    for select in WAYS_TO_SELECT {
        ends_in_time(move || {
            let (sender, receiver) = read_before_it_is_added();
            let mut set = OsIpcReceiverSet::new().unwrap();
            let id = set.add(receiver).unwrap();
            assert!(set.readers[0].r#async.is_none());
            let key = set.readers[0].handle.as_raw().0 as usize;
            let (second_sender, second) = channel().unwrap();
            let second = set.add(second).unwrap();
            post(&set, (key, ptr::null_mut()), STATUS_SUCCESS);
            post(&set, (key, ptr::dangling_mut()), STATUS_CANCELLED);
            assert_eq!(select(&mut set), [(id, Some(b"early".to_vec()))]);
            assert_reports_nothing(&mut set);
            assert_goes_on(select, &mut set, &sender, id);
            assert_goes_on(select, &mut set, &second_sender, second);
        });
    }
}

#[test]
fn a_read_that_ends_at_once_and_sends_no_packet_is_reported() {
    for select in WAYS_TO_SELECT {
        ends_in_time(move || {
            let (sender, receiver) = channel().unwrap();
            let handle = receiver.reader.borrow().handle.as_raw();
            unsafe { SetFileCompletionNotificationModes(handle, NO_PACKET_ON_SUCCESS) }.unwrap();
            let mut set = OsIpcReceiverSet::new().unwrap();
            // The read that begins when it is added, and the next one.
            sender.send(b"before", vec![], vec![]).unwrap();
            let id = set.add(receiver).unwrap();
            sender.send(b"next", vec![], vec![]).unwrap();
            assert_eq!(select(&mut set), [(id, Some(b"before".to_vec()))]);
            assert_eq!(select(&mut set), [(id, Some(b"next".to_vec()))]);
            assert_goes_on(select, &mut set, &sender, id);
            // A read that has ended waits in the set when it is dropped.
            sender.send(b"for nobody", vec![], vec![]).unwrap();
            let (sender, receiver) = channel().unwrap();
            let handle = receiver.reader.borrow().handle.as_raw();
            unsafe { SetFileCompletionNotificationModes(handle, NO_PACKET_ON_SUCCESS) }.unwrap();
            sender.send(b"for nobody", vec![], vec![]).unwrap();
            set.add(receiver).unwrap();
            drop(set);
            assert!(sender.send(b"nobody", vec![], vec![]).is_err());
        });
    }
}

/// Post packets that tell of no read to the set until the value is dropped.
struct OtherPackets {
    stop: Arc<AtomicBool>,
    threads: Vec<thread::JoinHandle<()>>,
}

impl OtherPackets {
    fn new(set: &OsIpcReceiverSet, threads: usize, pause: Option<Duration>) -> OtherPackets {
        let stop = Arc::new(AtomicBool::new(false));
        let threads = (0..threads)
            .map(|_| {
                let stop = stop.clone();
                // A handle of its own, so that the set can close its one.
                let mut port = copy_of(set.iocp.as_raw());
                let port = port.take_raw().0 as usize;
                thread::spawn(move || {
                    let port = WinHandle::new(HANDLE(port as _));
                    while !stop.load(Ordering::Relaxed) {
                        unsafe {
                            NtSetIoCompletion(port.as_raw(), UNKNOWN_KEY, ptr::null_mut(), 0, 0)
                        };
                        if let Some(pause) = pause {
                            thread::sleep(pause);
                        }
                    }
                })
            })
            .collect();
        OtherPackets { stop, threads }
    }
}

impl Drop for OtherPackets {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}

#[test]
fn packets_that_are_passed_over_do_not_lengthen_the_wait() {
    ends_in_time(|| {
        let (mut set, sender, id, _other) = set_of_one();
        let others = OtherPackets::new(&set, 1, Some(Duration::from_millis(5)));
        let before = Instant::now();
        assert_reports_nothing(&mut set);
        assert!(before.elapsed() < Duration::from_secs(1));
        assert_goes_on(WAYS_TO_SELECT[0], &mut set, &sender, id);
        drop(set);
        drop(others);
    });
}

/// One packet late in the wait, and none after it: only the time that is left is waited for.
#[test]
fn a_late_packet_that_is_passed_over_does_not_begin_the_wait_again() {
    ends_in_time(|| {
        let (mut set, _sender, _id, _other) = set_of_one();
        let mut port = copy_of(set.iocp.as_raw());
        let port = port.take_raw().0 as usize;
        let before = Instant::now();
        let late = thread::spawn(move || {
            let port = WinHandle::new(HANDLE(port as _));
            thread::sleep(Duration::from_millis(800));
            unsafe { NtSetIoCompletion(port.as_raw(), UNKNOWN_KEY, ptr::null_mut(), 0, 0) }
        });
        let result = set.try_select_timeout(Duration::from_millis(1000));
        let waited = before.elapsed();
        assert!(matches!(result, Err(OsTrySelectError::Empty)));
        assert!(waited >= Duration::from_millis(1000), "{waited:?}");
        assert!(waited < Duration::from_millis(1500), "{waited:?}");
        assert_eq!(late.join().unwrap(), 0);
    });
}

#[test]
fn packets_without_a_pause_do_not_lengthen_the_wait() {
    ends_in_time(|| {
        let (mut set, _sender, _id, _other) = set_of_one();
        let others = OtherPackets::new(&set, 3, None);
        // Let some gather, so that there is always a next one.
        thread::sleep(QUIET);
        let before = Instant::now();
        assert_reports_nothing(&mut set);
        assert!(before.elapsed() < Duration::from_secs(1));
        drop(set);
        drop(others);
    });
}

/// One message in each of many channels: some wait when their receiver is added, some have been
/// read before that, and the others come later. They are reported in the order in which they came.
fn assert_reported_in_order(notification_modes: Option<u8>) {
    for select in WAYS_TO_SELECT {
        ends_in_time(move || {
            let mut set = OsIpcReceiverSet::new().unwrap();
            let mut senders = vec![];
            let mut expected = vec![];
            for n in 0..60u8 {
                let (sender, receiver) = if n % 3 == 2 {
                    read_before_it_is_added()
                } else {
                    channel().unwrap()
                };
                if let Some(modes) = notification_modes {
                    let handle = receiver.reader.borrow().handle.as_raw();
                    // The handle is with the read, if there is one.
                    if handle != INVALID_HANDLE_VALUE {
                        unsafe { SetFileCompletionNotificationModes(handle, modes) }.unwrap();
                    }
                }
                let (id, data) = match n % 3 {
                    0 => {
                        sender.send(&[n], vec![], vec![]).unwrap();
                        (set.add(receiver).unwrap(), vec![n])
                    },
                    1 => {
                        let id = set.add(receiver).unwrap();
                        sender.send(&[n], vec![], vec![]).unwrap();
                        (id, vec![n])
                    },
                    _ => (set.add(receiver).unwrap(), b"early".to_vec()),
                };
                expected.push((id, Some(data)));
                senders.push(sender);
            }
            let mut reported = vec![];
            while reported.len() < expected.len() {
                reported.extend(select(&mut set));
            }
            assert_eq!(reported, expected);
            assert_reports_nothing(&mut set);
        });
    }
}

#[test]
fn messages_of_different_channels_are_reported_in_the_order_in_which_they_came() {
    assert_reported_in_order(None);
}

#[test]
fn messages_of_different_channels_keep_their_order_without_a_packet_for_each() {
    assert_reported_in_order(Some(NO_PACKET_ON_SUCCESS));
}

#[test]
fn receivers_with_and_without_a_waiting_message_take_turns() {
    for select in WAYS_TO_SELECT {
        ends_in_time(move || {
            // In message mode a read brings one message, so each next read ends at once.
            let mut set = OsIpcReceiverSet::new().unwrap();
            let mut all = HashSet::new();
            let mut senders = vec![];
            for _ in 0..2 {
                let (sender, receiver) = message_mode_channel();
                for _ in 0..20 {
                    sender.send(b"one of many", vec![], vec![]).unwrap();
                }
                all.insert(set.add(receiver).unwrap());
                senders.push(sender);
            }
            let (sender, receiver) = channel().unwrap();
            all.insert(set.add(receiver).unwrap());

            let mut reported = HashSet::new();
            for _ in 0..10 {
                sender.send(b"one at a time", vec![], vec![]).unwrap();
                reported.extend(select(&mut set).into_iter().map(|(id, _)| id));
            }
            assert_eq!(reported, all);
        });
    }
}

#[test]
fn a_set_can_be_dropped_although_a_read_does_not_end() {
    ends_in_time(|| {
        // A reader that looks as if its read were in flight for ever: the kernel knows of none.
        let (sender, receiver) = channel().unwrap();
        let mut handle = receiver.reader.borrow_mut().handle.take();
        let mut set = OsIpcReceiverSet::new().unwrap();
        let overlapped = OVERLAPPED {
            Internal: STATUS_PENDING,
            hEvent: read_event().unwrap(),
            ..Default::default()
        };
        let mut reader = MessageReader::new(WinHandle::invalid());
        reader.entry_id = Some(0);
        reader.r#async = Some(AliasedCell::new(AsyncData {
            handle: handle.take(),
            ov: NoDebug(Box::new(Overlapped::new(overlapped))),
            buf: Vec::with_capacity(PIPE_BUFFER_SIZE),
        }));
        set.readers.push(reader);
        drop(set);
        // Its memory was not freed, nor its handle closed.
        sender.send(b"still open", vec![], vec![]).unwrap();
    });
}

/// A receiver that is not in a set does not look at packets at all.
#[test]
fn a_receiver_outside_a_set_reads_beside_another_read() {
    ends_in_time(|| {
        let (sender, receiver): (OsIpcSender, OsIpcReceiver) = channel().unwrap();
        let other = copy_of(receiver.reader.borrow().handle.as_raw());
        assert!(receiver.try_recv().is_err());
        let read = other_read(&other, 100);
        unsafe { CancelIoEx(other.as_raw(), Some(read)) }.unwrap();
        assert!(receiver.try_recv().is_err());
        sender.send(b"data", vec![], vec![]).unwrap();
        assert_eq!(receiver.recv().unwrap().data, b"data");
    });
}
