// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! How much a set takes from one channel before it goes on to the next. Topic `fair-turn`.

use super::partial::{MOST_BYTES_IN_A_SHARE, MOST_MESSAGES_IN_A_SHARE};
use super::untrusted_tests::send_first;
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

/// One byte of an unfinished message, as a packet of its own.
fn write_piece(rest: &OsIpcSender, piece: u8) {
    let sent = unsafe {
        libc::send(
            rest.fd.0,
            &piece as *const u8 as *const c_void,
            1,
            libc::MSG_NOSIGNAL,
        )
    };
    assert_eq!(sent, 1);
}

/// A message of `b` ends while `a` has its second share: the set reads one of its pieces at a
/// time. With `around`, `b` sends a message before it and one behind it. `d` sends one message
/// after `b` began.
fn a_message_that_ends_in_a_second_share(around: bool) {
    let mut set = OsIpcReceiverSet::new().unwrap();
    set.share_messages = 2;
    set.most_at_first = 1;
    set.most_reads = 1;
    let (a, a_id) = member(&mut set);
    let (b, b_id) = member(&mut set);
    let (d, d_id) = member(&mut set);
    for number in 0..6 {
        send(&a, &[number]);
    }
    if around {
        send(&b, &[100]);
    }
    let (rest, receiver) = channel().unwrap();
    // Three pieces to come: one is read with the first packet, one after the message of `d`,
    // and the last one in the second share of `a`.
    send_first(&b, 4, &[101], &[receiver.fd.get()]);
    for _ in 0..3 {
        write_piece(&rest, 0);
    }
    if around {
        send(&b, &[102]);
    }
    send(&d, &[200]);

    let mut expected = from(a_id, 0..2);
    if around {
        expected.extend([(b_id, 100), (b_id, 101), (b_id, 102)]);
    } else {
        // Nothing of `b` waits before it, so it stands where it ended.
        expected.push((b_id, 101));
    }
    expected.extend(from(a_id, 2..4));
    expected.push((d_id, 200));
    assert_eq!(turn(&mut set), expected);
}

#[test]
fn a_second_share_keeps_the_order_of_another_channel() {
    a_message_that_ends_in_a_second_share(true);
}

#[test]
fn what_ends_in_a_second_share_stands_before_what_was_read_after_it() {
    a_message_that_ends_in_a_second_share(false);
}

#[test]
fn a_message_that_ends_later_counts_against_its_share() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    set.share_messages = 2;
    set.most_at_first = 1;
    let (d, d_id) = member(&mut set);
    let (b, b_id) = member(&mut set);
    let (c, c_id) = member(&mut set);
    // Ten messages of three bytes on `d`, each complete in its sockets before the turn.
    for number in 0..10 {
        let (rest, receiver) = channel().unwrap();
        send_first(&d, 3, &[number], &[receiver.fd.get()]);
        write_piece(&rest, 0);
        write_piece(&rest, 0);
    }
    for number in 0..10 {
        send(&b, &[number]);
        send(&c, &[number]);
    }

    let mut all = turn(&mut set);
    let of_d = all.iter().filter(|&&(id, _)| id == d_id).count();
    assert_eq!(of_d, 4, "two shares of two messages: {all:?}");

    // Nothing is lost, and the order of each channel holds.
    while all.len() < 30 {
        all.extend(turn(&mut set));
    }
    for channel_id in [d_id, b_id, c_id] {
        let of_one: Vec<_> = all
            .iter()
            .copied()
            .filter(|&(id, _)| id == channel_id)
            .collect();
        assert_eq!(of_one, from(channel_id, 0..10));
    }
    nothing_more(&mut set);
}

#[test]
fn an_unfinished_message_is_read_a_share_at_a_time() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    set.most_at_first = 2;
    set.share_bytes = 4;
    let (a, a_id) = member(&mut set);
    let (rest, receiver) = channel().unwrap();
    send_first(&a, 20, &[1], &[receiver.fd.get()]);
    // All of it is there before the first turn.
    for _ in 0..19 {
        write_piece(&rest, 0);
    }
    let arrived = |set: &OsIpcReceiverSet| -> Vec<usize> {
        set.pollfds
            .values()
            .filter_map(|entry| entry.unfinished.as_ref())
            .map(|unfinished| unfinished.partial.buffer.len())
            .collect()
    };
    // A wait of no length is one turn.
    for length in [3, 5, 7] {
        nothing_more(&mut set);
        assert_eq!(arrived(&set), [length]);
    }
    assert_eq!(turn(&mut set), [(a_id, 1)]);
    nothing_more(&mut set);
}

/// The limit of the order between channels: a second share can hold what was sent after the
/// message of another channel, and it is reported before that message.
#[test]
fn a_second_share_can_pass_what_was_sent_before_it_on_another_channel() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    set.share_messages = 2;
    let (a, a_id) = member(&mut set);
    let (e, e_id) = member(&mut set);
    for number in 0..3 {
        send(&a, &[number]);
    }
    send(&e, &[100]);
    send(&a, &[3]);
    let mut expected = from(a_id, 0..4);
    expected.push((e_id, 100));
    assert_eq!(turn(&mut set), expected);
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

/// `catch_up` rests on this: what waits in a socket is taken in one share.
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
