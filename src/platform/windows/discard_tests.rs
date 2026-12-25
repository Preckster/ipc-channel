// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! Tests of `OsIpcReceiver::discard`. Topic `discard`.

use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use super::broker::testing::is_in_table;
use super::broker::{Ticket, Transfer};
use super::*;
use crate::platform::OsIpcSharedMemory;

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
