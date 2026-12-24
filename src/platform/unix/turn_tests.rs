// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! How much a set takes from one channel before it goes on to the next. Topic `fair-turn`.

use super::partial::{MOST_BYTES_IN_A_SHARE, MOST_MESSAGES_IN_A_SHARE};
use super::*;

const SOON: Duration = Duration::from_secs(1);
const PATIENCE: Duration = Duration::from_secs(20);

fn member(set: &mut OsIpcReceiverSet) -> (OsIpcSender, u64) {
    let (sender, receiver) = channel().unwrap();
    let id = set.add(receiver).unwrap();
    (sender, id)
}

fn send(sender: &OsIpcSender, data: &[u8]) {
    sender.send(data, vec![], vec![]).unwrap();
}

/// What the next turn of the set gives, without waiting for an event if something was left.
fn turn(set: &mut OsIpcReceiverSet) -> Vec<(u64, u8)> {
    let start = Instant::now();
    let results = set.try_select_timeout(PATIENCE).unwrap();
    assert!(start.elapsed() < SOON, "what was left waited for an event");
    results
        .into_iter()
        .map(|result| {
            let (id, message) = result.unwrap();
            (id, message.data[0])
        })
        .collect()
}

fn from(id: u64, numbers: std::ops::Range<u8>) -> Vec<(u64, u8)> {
    numbers.map(|number| (id, number)).collect()
}

fn nothing_more(set: &mut OsIpcReceiverSet) {
    assert!(matches!(set.try_select(), Err(OsTrySelectError::Empty)));
}

#[test]
fn a_channel_gives_two_shares_in_a_turn_and_the_rest_later() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    set.share_messages = 4;
    let (a, a_id) = member(&mut set);
    let (b, b_id) = member(&mut set);
    for number in 0..20 {
        send(&a, &[number]);
    }
    send(&b, &[100]);
    // The second share of `a` stands before what was sent after it.
    let mut first = from(a_id, 0..8);
    first.push((b_id, 100));
    assert_eq!(turn(&mut set), first);
    // A new event for a channel that has something left gives it no third share.
    send(&a, &[20]);
    assert_eq!(turn(&mut set), from(a_id, 8..16));
    // And it is noted once, or the note would grow with every turn.
    assert_eq!(set.left.len(), 1);
    assert_eq!(turn(&mut set), from(a_id, 16..21));
    nothing_more(&mut set);
}

#[test]
fn a_share_is_bounded_in_bytes() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    set.share_bytes = 10;
    let (a, a_id) = member(&mut set);
    for number in 0..6 {
        send(&a, &[number; 5]);
    }
    assert_eq!(turn(&mut set), from(a_id, 0..4));
    assert_eq!(turn(&mut set), from(a_id, 4..6));
    nothing_more(&mut set);
}

#[test]
fn what_was_left_comes_before_what_is_new() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    set.share_messages = 4;
    let (a, a_id) = member(&mut set);
    let (c, c_id) = member(&mut set);
    for number in 0..16 {
        send(&a, &[number]);
    }
    assert_eq!(turn(&mut set), from(a_id, 0..8));
    send(&c, &[100]);
    let mut second = from(a_id, 8..16);
    second.push((c_id, 100));
    assert_eq!(turn(&mut set), second);
    nothing_more(&mut set);
}

#[test]
fn each_second_share_stands_after_the_first_of_its_channel() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    set.share_messages = 4;
    let (a, a_id) = member(&mut set);
    let (b, b_id) = member(&mut set);
    let (c, c_id) = member(&mut set);
    for number in 0..12 {
        send(&a, &[number]);
    }
    for number in 0..12 {
        send(&b, &[number]);
    }
    send(&c, &[100]);
    let mut first = from(a_id, 0..8);
    first.extend(from(b_id, 0..8));
    first.push((c_id, 100));
    assert_eq!(turn(&mut set), first);
    let mut second = from(a_id, 8..12);
    second.extend(from(b_id, 8..12));
    assert_eq!(turn(&mut set), second);
    nothing_more(&mut set);
}

/// Send messages of `len` bytes until the socket takes no more, and say how many it took.
fn fill(len: usize) -> usize {
    let (sender, _receiver) = channel().unwrap();
    // As much room as a process may give itself.
    let most: c_int = c_int::MAX / 2;
    unsafe {
        assert_eq!(
            libc::setsockopt(
                sender.fd.0,
                libc::SOL_SOCKET,
                libc::SO_SNDBUF,
                &most as *const c_int as *const c_void,
                mem::size_of::<c_int>() as libc::socklen_t,
            ),
            0
        );
        assert_eq!(libc::fcntl(sender.fd.0, libc::F_SETFL, libc::O_NONBLOCK), 0);
    }
    let data = vec![0; len];
    let mut count = 0;
    while sender.send(&data, vec![], vec![]).is_ok() {
        count += 1;
        assert!(count <= 1 << 20);
    }
    count
}

/// The order between channels rests on this: what waits in a socket is taken in one share.
#[test]
fn a_share_takes_a_full_socket_buffer() {
    let smallest = fill(1);
    assert!(smallest < MOST_MESSAGES_IN_A_SHARE, "{smallest} messages");
    let large = fill(32 << 10);
    assert!(
        large * (32 << 10) < MOST_BYTES_IN_A_SHARE,
        "{large} messages"
    );
}
