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

use super::ends_in_time;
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
