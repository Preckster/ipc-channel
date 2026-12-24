// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! A read of an end in a set queues nothing by itself to the port that the end is on: the set
//! is told by a wait of its own (topic `read-no-packet`). So there is one packet for each read,
//! and not a second one from the end.

use windows::Win32::System::IO::PostQueuedCompletionStatus;

use super::{ends_in_time, WAYS_TO_SELECT};
use crate::platform::windows::{channel, OsIpcReceiverSet, OsIpcSelectionResult, OWN_PACKET};

/// How long a test looks for a further packet, in milliseconds.
const QUIET: u32 = 200;

/// How many packets the port of `set` holds: those of reads, and those that the set has posted
/// itself. Takes them.
fn all_packets(set: &OsIpcReceiverSet) -> (usize, usize) {
    let (mut of_reads, mut own) = (0, 0);
    while let Ok((key, _)) = set.next_packet(QUIET) {
        if key == OWN_PACKET {
            own += 1;
        } else {
            of_reads += 1;
        }
    }
    (of_reads, own)
}

/// How many packets of reads the port of `set` holds, and takes them all.
fn packets(set: &OsIpcReceiverSet) -> usize {
    all_packets(set).0
}

#[test]
fn a_read_in_a_set_that_ends_later_queues_one_packet() {
    ends_in_time(|| {
        let (sender, receiver) = channel().unwrap();
        let mut set = OsIpcReceiverSet::new().unwrap();
        set.add(receiver).unwrap();
        assert_eq!(packets(&set), 0);
        sender.send(b"later", vec![], vec![]).unwrap();
        assert_eq!(packets(&set), 1);
    });
}

#[test]
fn a_read_in_a_set_that_ends_at_once_queues_one_packet() {
    ends_in_time(|| {
        let (sender, receiver) = channel().unwrap();
        sender.send(b"early", vec![], vec![]).unwrap();
        let mut set = OsIpcReceiverSet::new().unwrap();
        set.add(receiver).unwrap();
        // One of the read, and one of the set's own.
        assert_eq!(all_packets(&set), (1, 1));
    });
}

#[test]
fn the_next_read_in_a_set_queues_one_packet() {
    ends_in_time(|| {
        let (sender, receiver) = channel().unwrap();
        let mut set = OsIpcReceiverSet::new().unwrap();
        set.add(receiver).unwrap();
        sender.send(b"first", vec![], vec![]).unwrap();
        let results = set.select().unwrap();
        assert!(matches!(
            results[..],
            [OsIpcSelectionResult::DataReceived(..)]
        ));
        // A packet of the first read may be left over; the set passes over it.
        packets(&set);
        sender.send(b"second", vec![], vec![]).unwrap();
        assert_eq!(packets(&set), 1);
    });
}

#[test]
fn a_packet_left_over_from_a_read_does_not_end_the_next_read_early() {
    for select in WAYS_TO_SELECT {
        ends_in_time(move || {
            let (first_sender, first) = channel().unwrap();
            let (second_sender, second) = channel().unwrap();
            first_sender.send(b"X", vec![], vec![]).unwrap();
            let mut set = OsIpcReceiverSet::new().unwrap();
            let first = set.add(first).unwrap();
            let second = set.add(second).unwrap();

            // Both packets of the read that ended at once, put back the other way round: the
            // set's own one comes first, and that of the wait is left over.
            let mut queued = Vec::new();
            while let Ok(packet) = set.next_packet(QUIET) {
                queued.push(packet);
            }
            assert_eq!(queued.len(), 2);
            for (key, overlapped) in queued.into_iter().rev() {
                unsafe {
                    PostQueuedCompletionStatus(set.iocp.as_raw(), 0, key, Some(overlapped))
                }
                .unwrap();
            }

            second_sender.send(b"Y", vec![], vec![]).unwrap();
            first_sender.send(b"Z", vec![], vec![]).unwrap();
            let mut got = Vec::new();
            while got.len() < 3 {
                got.extend(select(&mut set));
            }
            assert_eq!(
                got,
                [
                    (first, Some(b"X".to_vec())),
                    (second, Some(b"Y".to_vec())),
                    (first, Some(b"Z".to_vec())),
                ]
            );
        });
    }
}
