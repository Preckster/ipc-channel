// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! A message of which only a part arrives: it holds its own channel, and nothing else in a set
//! or a router. The sender here writes the packets itself. Topic `unfinished-message`.

use super::partial::MOST_DROPS_WRITTEN;
use super::untrusted_tests::{send_first, send_packet, typed};
use super::*;
use crate::ipc::{self, IpcReceiver};
use crate::platform::limits::MAX_MESSAGE_LEN;
use crate::platform::unfinished::{MOST_DESCRIPTORS_OF_A_GROUP, MOST_IN_A_SET, MOST_OF_A_GROUP};
use crate::router::RouterProxy;
use std::collections::HashMap;
use std::sync::atomic::AtomicBool;
use std::sync::mpsc;

const SOON: Duration = Duration::from_secs(1);
const PATIENCE: Duration = Duration::from_secs(20);

/// Send the first fragment of a message of `total` bytes, with `fds`, and give the channel for
/// the rest of it.
fn begin(sender: &OsIpcSender, total: usize, data: &[u8], fds: &[c_int]) -> OsIpcSender {
    let (rest, receiver) = channel().unwrap();
    let mut fds = fds.to_vec();
    fds.push(receiver.fd.get());
    send_first(sender, total, data, &fds);
    rest
}

fn write(rest: &OsIpcSender, bytes: &[u8]) -> bool {
    let sent = unsafe {
        libc::send(
            rest.fd.0,
            bytes.as_ptr() as *const c_void,
            bytes.len(),
            libc::MSG_NOSIGNAL,
        )
    };
    sent == bytes.len() as isize
}

/// A channel in `set`, in the group with `group`.
fn member(set: &mut OsIpcReceiverSet, group: u64) -> (OsIpcSender, u64) {
    let (sender, receiver) = channel().unwrap();
    let id = set.add_in_group(receiver, Group::new(group)).unwrap();
    (sender, id)
}

/// What a set reports: the number of the receiver, and the data of its message. `None` is the
/// end of a channel, and empty data a message that cannot be read (no test sends an empty one).
type Event = (u64, Option<Vec<u8>>);

fn events(results: Vec<OsIpcSelectionResult>) -> Vec<Event> {
    results
        .into_iter()
        .map(|result| match result {
            OsIpcSelectionResult::DataReceived(id, message) => (id, Some(message.data)),
            OsIpcSelectionResult::ChannelClosed(id) => (id, None),
        })
        .collect()
}

/// Whatever the set reports within `time`.
fn all_within(set: &mut OsIpcReceiverSet, time: Duration) -> Vec<Event> {
    let start = Instant::now();
    let mut all = Vec::new();
    while let Some(left) = time.checked_sub(start.elapsed()) {
        if let Ok(results) = set.try_select_timeout(left) {
            all.extend(events(results));
        }
    }
    all
}

/// The first `count` things that the set reports.
fn take(set: &mut OsIpcReceiverSet, count: usize) -> Vec<Event> {
    let start = Instant::now();
    let mut all = Vec::new();
    while all.len() < count {
        assert!(start.elapsed() < PATIENCE, "only {all:?}");
        if let Ok(results) = set.try_select_timeout(SOON) {
            all.extend(events(results));
        }
    }
    all
}

fn whole(id: u64, data: &[u8]) -> Event {
    (id, Some(data.to_vec()))
}

fn unreadable(id: u64) -> Event {
    (id, Some(Vec::new()))
}

fn held_descriptors(set: &OsIpcReceiverSet) -> usize {
    set.pollfds
        .values()
        .filter_map(|entry| entry.unfinished.as_ref())
        .map(|unfinished| unfinished.partial.channels.len() + unfinished.partial.regions.len() + 1)
        .sum()
}

#[test]
fn a_set_goes_on_past_an_unfinished_message() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    let (a, a_id) = member(&mut set, 0);
    let (b, b_id) = member(&mut set, 0);
    let rest = begin(&a, 6, b"one", &[]);
    b.send(b"other", vec![], vec![]).unwrap();
    let start = Instant::now();
    assert_eq!(take(&mut set, 1), [whole(b_id, b"other")]);
    assert!(start.elapsed() < SOON);

    // What follows on the same channel waits its turn.
    a.send(b"after", vec![], vec![]).unwrap();
    assert!(all_within(&mut set, Duration::from_millis(100)).is_empty());
    assert!(write(&rest, b"two"));
    assert_eq!(
        take(&mut set, 2),
        [whole(a_id, b"onetwo"), whole(a_id, b"after")]
    );
    assert!(set.waiting.is_empty());
}

#[test]
fn a_blocking_select_goes_on_past_an_unfinished_message() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    let (a, _) = member(&mut set, 0);
    let (b, b_id) = member(&mut set, 0);
    let _rest = begin(&a, 6, b"one", &[]);
    let sender = thread::spawn(move || {
        thread::sleep(Duration::from_millis(100));
        b.send(b"other", vec![], vec![]).unwrap();
        b
    });
    let (done, finished) = mpsc::channel();
    thread::spawn(move || done.send(events(set.select().unwrap())));
    assert_eq!(
        finished.recv_timeout(PATIENCE).unwrap(),
        [whole(b_id, b"other")]
    );
    sender.join().unwrap();
}

#[test]
fn a_router_goes_on_past_an_unfinished_message() {
    let router = RouterProxy::new();
    let (hostile, receiver) = typed::<IpcReceiver<String>>();
    let (sent, got) = mpsc::channel();
    router.add_typed_route(
        receiver,
        Box::new(move |message| drop(sent.send(message.ok()))),
    );
    let _rest = begin(&hostile, 1 << 20, b"a", &[]);
    thread::sleep(Duration::from_millis(100));

    let (sender, receiver) = ipc::channel::<String>().unwrap();
    let honest = router.route_ipc_receiver_to_new_crossbeam_receiver(receiver);
    sender.send("hello".to_string()).unwrap();
    assert_eq!(honest.recv_timeout(SOON).unwrap(), "hello");
    assert!(got.try_recv().is_err());
}

#[test]
fn a_router_counts_a_route_in_its_group() {
    let router = RouterProxy::new();
    let (sent, got) = mpsc::channel();
    let route = |number: usize, group: u64| {
        let (sender, receiver) = typed::<IpcReceiver<String>>();
        let sent = sent.clone();
        router.add_typed_route_in_group(
            receiver,
            Group::new(group),
            Box::new(move |message| {
                let _ = sent.send((number, message.ok()));
            }),
        );
        sender
    };
    let kept: Vec<_> = (0..MOST_OF_A_GROUP)
        .map(|number| {
            let sender = route(number, 5);
            (begin(&sender, 1 << 20, b"a", &[]), sender)
        })
        .collect();
    thread::sleep(Duration::from_millis(100));
    let same = route(100, 5);
    let other = route(101, 6);
    let message = postcard::to_stdvec("small").unwrap();
    same.send(&message, vec![], vec![]).unwrap();
    other.send(&message, vec![], vec![]).unwrap();
    assert_eq!(
        got.recv_timeout(SOON).unwrap(),
        (101, Some("small".to_string()))
    );
    assert!(got.recv_timeout(Duration::from_millis(200)).is_err());
    drop(kept);
}

/// More messages than a group may have unfinished, all on their way at once: none is dropped.
#[test]
fn a_group_at_its_bound_gets_every_message_whole() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    let mut kept = Vec::new();
    for _ in 0..MOST_OF_A_GROUP + 1 {
        let (sender, id) = member(&mut set, 1);
        kept.push((begin(&sender, 2, b"a", &[]), sender, id));
    }
    assert!(all_within(&mut set, Duration::from_millis(100)).is_empty());
    assert_eq!(set.waiting.len(), MOST_OF_A_GROUP);
    assert_eq!(set.held.len(), 1);
    // A held channel does not make the set wake without a wait, and is noted once however
    // often its events come.
    assert!(!set.more);
    let (_, sender, _) = &kept[MOST_OF_A_GROUP];
    sender.send(b"next", vec![], vec![]).unwrap();
    assert!(all_within(&mut set, Duration::from_millis(100)).is_empty());
    assert_eq!(set.held.len(), 1);
    assert_ne!(set.poll_time(None), Some(Duration::ZERO));

    for (rest, _, _) in &kept {
        // The last of these was not taken yet: it waits in its channel's buffer.
        assert!(write(rest, b"z"));
    }
    let mut got = take(&mut set, MOST_OF_A_GROUP + 2);
    let last = kept[MOST_OF_A_GROUP].2;
    let of_last: Vec<_> = got.iter().filter(|(id, _)| *id == last).cloned().collect();
    assert_eq!(of_last, [whole(last, b"az"), whole(last, b"next")]);
    got.sort();
    let mut expected: Vec<Event> = kept.iter().map(|(_, _, id)| whole(*id, b"az")).collect();
    expected.push(whole(last, b"next"));
    expected.sort();
    assert_eq!(got, expected);
    assert!(set.held.is_empty());
}

#[test]
fn large_messages_sent_at_once_by_one_group_all_arrive() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    let data: Vec<u8> = (0..8 << 20).map(|i| (i % 251) as u8).collect();
    let data = Arc::new(data);
    let senders: Vec<_> = (0..MOST_OF_A_GROUP + 1)
        .map(|_| {
            let (sender, _) = member(&mut set, 1);
            let data = data.clone();
            thread::spawn(move || {
                sender.send(&data, vec![], vec![]).unwrap();
                sender
            })
        })
        .collect();
    let mut got = 0;
    let start = Instant::now();
    while got < MOST_OF_A_GROUP + 1 {
        assert!(start.elapsed() < PATIENCE, "only {got}");
        for (_, message) in set.try_select_timeout(SOON).map(events).unwrap_or_default() {
            // No channel ends before all have sent: the senders are kept.
            assert!(message.as_ref() == Some(&*data));
            got += 1;
        }
    }
    for sender in senders {
        drop(sender.join().unwrap());
    }
}

/// A group whose messages stand still gets its next one when the first of them is dropped, and
/// another group does not wait at all.
#[test]
fn a_held_channel_is_read_when_a_message_of_its_group_expires() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    set.stall_limit = Some(Duration::from_millis(600));
    let mut kept = Vec::new();
    let mut ids = Vec::new();
    let mut stall = |set: &mut OsIpcReceiverSet| {
        let (sender, id) = member(set, 1);
        kept.push((begin(&sender, 100, b"a", &[]), sender));
        ids.push(id);
        assert!(all_within(set, Duration::from_millis(10)).is_empty());
    };
    stall(&mut set);
    thread::sleep(Duration::from_millis(500));
    for _ in 1..MOST_OF_A_GROUP {
        stall(&mut set);
    }
    let (ninth, ninth_id) = member(&mut set, 1);
    let (other, other_id) = member(&mut set, 2);
    ninth.send(b"ninth", vec![], vec![]).unwrap();
    other.send(b"other", vec![], vec![]).unwrap();
    assert_eq!(take(&mut set, 1), [whole(other_id, b"other")]);
    // Nothing arrives that would wake the set.
    assert_eq!(
        events(set.select().unwrap()),
        [unreadable(ids[0]), whole(ninth_id, b"ninth")]
    );
    assert_eq!(set.waiting.len(), MOST_OF_A_GROUP - 1);
}

/// The channel whose message has just ended does not take the place in its group before one
/// that was held back.
#[test]
fn a_held_channel_comes_before_one_that_has_just_been_freed() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    let mut kept = Vec::new();
    for _ in 0..MOST_OF_A_GROUP {
        let (sender, id) = member(&mut set, 1);
        kept.push((begin(&sender, 2, b"a", &[]), sender, id));
    }
    let (held, _) = member(&mut set, 1);
    assert!(all_within(&mut set, Duration::from_millis(50)).is_empty());
    let _held_rest = begin(&held, 2, b"h", &[]);
    assert!(all_within(&mut set, Duration::from_millis(50)).is_empty());
    let (rest, sender, id) = &kept[0];
    let _next_rest = begin(sender, 2, b"n", &[]);
    assert!(write(rest, b"z"));
    assert_eq!(take(&mut set, 1), [whole(*id, b"az")]);
    assert_eq!(set.waiting.len(), MOST_OF_A_GROUP);
    let freed = set
        .pollfds
        .iter()
        .find(|(_, entry)| entry.id == *id)
        .map(|(token, _)| *token)
        .unwrap();
    assert_eq!(set.held, [freed]);
}

/// One group begins more messages than it may have unfinished, then many groups more than the
/// set may hold, and all of those keep trickling. A slow message of another group arrives whole.
fn a_slow_message_survives(hostile_group: u64) {
    const LEN: usize = 32 << 20;
    let mut set = OsIpcReceiverSet::new().unwrap();
    let (honest, honest_id) = member(&mut set, 1000);
    let fragment = OsIpcSender::fragment_size(*SYSTEM_SENDBUF_SIZE);
    let data: Vec<u8> = (0..LEN).map(|i| (i % 251) as u8).collect();
    let rest = begin(&honest, LEN, &data[..1000], &[]);
    assert!(all_within(&mut set, Duration::from_millis(50)).is_empty());

    let mut hostile = Vec::new();
    let mut ids = Vec::new();
    let mut add = |set: &mut OsIpcReceiverSet, group| {
        let (sender, id) = member(set, group);
        hostile.push((begin(&sender, MAX_MESSAGE_LEN, b"a", &[]), sender));
        ids.push(id);
        id
    };
    // One group by itself: the ninth is held, and nothing is dropped.
    for _ in 0..MOST_OF_A_GROUP + 1 {
        add(&mut set, hostile_group);
    }
    assert!(all_within(&mut set, Duration::from_millis(50)).is_empty());
    assert_eq!(set.held.len(), 1);
    // Seven more groups, and more messages than the whole set may hold.
    for group in 1..8 {
        for _ in 0..MOST_OF_A_GROUP {
            add(&mut set, hostile_group + group);
        }
    }
    add(&mut set, hostile_group + 8);

    let stop = Arc::new(AtomicBool::new(false));
    let trickle = {
        let stop = stop.clone();
        thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                for (rest, _) in &hostile {
                    // Fails for those that were dropped.
                    write(rest, b"a");
                }
                thread::sleep(Duration::from_millis(10));
            }
        })
    };
    let writer = thread::spawn(move || {
        for (index, piece) in data[1000..].chunks(fragment).enumerate() {
            if index % 40 == 0 {
                thread::sleep(Duration::from_millis(200));
            }
            assert!(write(&rest, piece), "the honest message was dropped");
        }
        data
    });

    let start = Instant::now();
    let arrived = loop {
        assert!(start.elapsed() < PATIENCE);
        let found = set
            .try_select_timeout(SOON)
            .map(events)
            .unwrap_or_default()
            .into_iter()
            .find(|(id, _)| *id == honest_id);
        assert!(set.waiting.len() <= MOST_IN_A_SET);
        if let Some((_, data)) = found {
            break data.unwrap();
        }
    };
    stop.store(true, Ordering::Relaxed);
    trickle.join().unwrap();
    assert!(arrived == writer.join().unwrap(), "{} bytes", arrived.len());
}

#[test]
fn hostile_groups_do_not_push_out_the_message_of_another() {
    a_slow_message_survives(1);
}

#[test]
fn group_zero_does_not_push_out_the_message_of_another() {
    a_slow_message_survives(0);
}

/// A large message whose `send` has returned comes out before one that was sent after it on
/// another channel.
fn order_is_kept(len: usize, rounds: usize) {
    let mut set = OsIpcReceiverSet::new().unwrap();
    let (stalled, _) = member(&mut set, 0);
    let _rest = begin(&stalled, 1 << 20, b"a", &[]);
    let (a, a_id) = member(&mut set, 0);
    let (b, b_id) = member(&mut set, 0);
    let (next, go) = mpsc::channel::<()>();
    let sender = thread::spawn(move || {
        let data = vec![7; len];
        while go.recv().is_ok() {
            a.send(&data, vec![], vec![]).unwrap();
            b.send(b"b", vec![], vec![]).unwrap();
        }
    });
    for round in 0..rounds {
        next.send(()).unwrap();
        let ids: Vec<u64> = take(&mut set, 2).iter().map(|&(id, _)| id).collect();
        assert_eq!(ids, [a_id, b_id], "round {round}");
    }
    drop(next);
    sender.join().unwrap();
}

#[test]
fn a_message_of_two_fragments_keeps_its_order() {
    order_is_kept(OsIpcSender::get_max_fragment_size() + 1, 1000);
}

#[test]
fn a_message_of_8_mib_keeps_its_order() {
    order_is_kept(8 << 20, 100);
}

/// A sends and then B, both before the set looks, when A's message is already unfinished.
#[test]
fn a_message_that_is_all_there_comes_before_what_was_sent_after_it() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    let (b, b_id) = member(&mut set, 0);
    let (a, a_id) = member(&mut set, 0);
    let rest = begin(&a, 2, b"a", &[]);
    assert!(all_within(&mut set, Duration::from_millis(50)).is_empty());
    // B's event is the older one now.
    b.send(b"0", vec![], vec![]).unwrap();
    assert!(write(&rest, b"z"));
    b.send(b"b", vec![], vec![]).unwrap();
    assert_eq!(
        take(&mut set, 3),
        [whole(a_id, b"az"), whole(b_id, b"0"), whole(b_id, b"b")]
    );
}

#[test]
fn what_is_left_to_read_does_not_wait_for_an_event() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    set.most_at_first = 1;
    let (a, a_id) = member(&mut set, 0);
    let rest = begin(&a, 4, b"a", &[]);
    for byte in [b"b", b"c", b"d"] {
        assert!(write(&rest, byte));
    }
    let start = Instant::now();
    let got = events(set.try_select_timeout(PATIENCE).unwrap());
    assert_eq!(got, [whole(a_id, b"abcd")]);
    assert!(start.elapsed() < SOON);
}

#[test]
fn a_message_that_stands_still_is_dropped() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    set.stall_limit = Some(Duration::from_millis(300));
    let (a, a_id) = member(&mut set, 0);
    let rest = begin(&a, 6, b"one", &[]);
    a.send(b"next", vec![], vec![]).unwrap();
    let start = Instant::now();
    // Nothing arrives that would wake the set: it wakes by itself.
    let got = events(set.select().unwrap());
    let waited = start.elapsed();
    assert_eq!(got, [unreadable(a_id), whole(a_id, b"next")]);
    assert!(waited >= Duration::from_millis(1300), "{waited:?}");
    assert!(waited < Duration::from_secs(5), "{waited:?}");
    // Its sender finds nobody.
    assert!(!write(&rest, b"two"));
}

#[test]
fn a_sender_that_could_not_run_while_the_set_was_busy_is_not_dropped() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    set.stall_limit = Some(Duration::from_millis(300));
    let (a, a_id) = member(&mut set, 0);
    let rest = begin(&a, 6, b"one", &[]);
    assert!(all_within(&mut set, Duration::from_millis(50)).is_empty());
    thread::sleep(Duration::from_millis(1500));
    // The first look after the limit drops nothing.
    assert!(set.try_select().is_err());
    assert!(write(&rest, b"two"));
    assert_eq!(take(&mut set, 1), [whole(a_id, b"onetwo")]);
}

#[test]
fn the_end_of_a_sender_ends_its_unfinished_message() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    let (a, a_id) = member(&mut set, 0);
    let rest = begin(&a, 6, b"one", &[]);
    assert!(all_within(&mut set, Duration::from_millis(50)).is_empty());
    drop(a);
    drop(rest);
    assert_eq!(take(&mut set, 2), [unreadable(a_id), (a_id, None)]);
}

#[test]
fn what_is_kept_for_a_message_grows_with_what_arrives() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    let mut kept = Vec::new();
    for message in 0..MOST_IN_A_SET as u64 {
        let (sender, _) = member(&mut set, message / MOST_OF_A_GROUP as u64);
        let rest = begin(&sender, MAX_MESSAGE_LEN, b"a", &[]);
        kept.push((sender, rest));
    }
    let start = Instant::now();
    while set.waiting.len() < MOST_IN_A_SET {
        assert!(start.elapsed() < PATIENCE, "{}", set.waiting.len());
        assert!(set.try_select().is_err());
    }
    let capacity = |set: &OsIpcReceiverSet| -> (usize, usize) {
        set.pollfds
            .values()
            .filter_map(|entry| entry.unfinished.as_ref())
            .map(|u| (u.partial.buffer.len(), u.partial.buffer.capacity()))
            .fold((0, 0), |a, b| (a.0 + b.0, a.1 + b.1))
    };
    let fragment = OsIpcSender::fragment_size(*SYSTEM_SENDBUF_SIZE);
    let (len, held) = capacity(&set);
    assert_eq!(len, MOST_IN_A_SET);
    // Room for one fragment more than has arrived, whatever the sender says.
    assert!(held <= MOST_IN_A_SET * (fragment + 2), "{held}");

    for _ in 0..50 {
        assert!(write(&kept[0].1, &vec![0; fragment]));
        assert!(set.try_select().is_err());
    }
    assert!(capacity(&set).0 > 50 * fragment);
    // Each on its own: none has room for more than twice what arrived, and one fragment.
    for message in set.pollfds.values().filter_map(|e| e.unfinished.as_ref()) {
        let (len, held) = (
            message.partial.buffer.len(),
            message.partial.buffer.capacity(),
        );
        assert!(held <= 2 * len + fragment + 2, "{held} for {len}");
    }
}

/// The rest of a message was not all taken when its channel was read, and another channel
/// has a message that was sent after it: the rest is read before that one is given out.
#[test]
fn what_is_left_is_read_before_what_was_sent_later() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    set.most_at_first = 1;
    let (a, a_id) = member(&mut set, 0);
    let (b, b_id) = member(&mut set, 0);
    let rest = begin(&a, 3, b"a", &[]);
    assert!(write(&rest, b"b"));
    assert!(write(&rest, b"c"));
    b.send(b"B", vec![], vec![]).unwrap();
    assert_eq!(take(&mut set, 2), [whole(a_id, b"abc"), whole(b_id, b"B")]);
}

/// More pieces than one pass reads: the set comes back to them although nothing new arrives.
#[test]
fn a_pass_that_stops_early_goes_on_without_an_event() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    set.most_reads = 1;
    let (a, a_id) = member(&mut set, 0);
    let rest = begin(&a, 4, b"a", &[]);
    assert!(all_within(&mut set, Duration::from_millis(50)).is_empty());
    for byte in [b"b", b"c", b"d"] {
        assert!(write(&rest, byte));
    }
    let start = Instant::now();
    assert_eq!(take(&mut set, 1), [whole(a_id, b"abcd")]);
    assert!(start.elapsed() < SOON);
}

/// Raise the number of descriptors this process may hold as far as it may.
fn most_descriptors() {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    unsafe {
        assert_eq!(libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit), 0);
        limit.rlim_cur = limit.rlim_max;
        assert_eq!(libc::setrlimit(libc::RLIMIT_NOFILE, &limit), 0);
    }
}

#[test]
fn the_descriptors_of_unfinished_messages_are_bounded() {
    // This test and the ones beside it can need more than the usual limit leaves, and a cut
    // at the limit makes a message unreadable for another reason.
    most_descriptors();
    let mut set = OsIpcReceiverSet::new().unwrap();
    let mut kept = Vec::new();
    let mut ids = Vec::new();
    // Three messages of 63 descriptors and the one for the rest: two fit.
    for _ in 0..3 {
        let (sender, id) = member(&mut set, 3);
        let pairs: Vec<_> = (0..63).map(|_| channel().unwrap()).collect();
        let fds: Vec<c_int> = pairs.iter().map(|(_, r)| r.fd.get()).collect();
        let rest = begin(&sender, 100, b"a", &fds);
        let ends: Vec<OsIpcSender> = pairs.into_iter().map(|(s, _)| s).collect();
        kept.push((sender, rest, ends));
        ids.push(id);
    }
    assert_eq!(take(&mut set, 1), [unreadable(ids[0])]);
    assert!(held_descriptors(&set) <= MOST_DESCRIPTORS_OF_A_GROUP);
    assert_eq!(set.waiting.len(), 2);
    // Those of the dropped message are closed: nobody holds the receiving ends.
    assert!(!write(&kept[0].2[0], b"x"));
    assert!(!write(&kept[0].2[62], b"x"));
    assert!(write(&kept[1].2[0], b"x"));
}

/// A sender that made the receiving end shares its flags, and can change them at any moment.
#[test]
fn a_sender_that_sets_the_flags_of_the_receiving_end_does_not_stop_the_set() {
    let (sender, receiver) = channel().unwrap();
    let shared = unsafe { libc::dup(receiver.fd.get()) };
    assert!(shared >= 0);
    let stop = Arc::new(AtomicBool::new(false));
    let toggle = {
        let stop = stop.clone();
        thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                unsafe {
                    libc::fcntl(shared, libc::F_SETFL, libc::O_NONBLOCK);
                    libc::fcntl(shared, libc::F_SETFL, 0);
                }
            }
            unsafe { libc::close(shared) };
        })
    };
    let mut set = OsIpcReceiverSet::new().unwrap();
    set.add(receiver).unwrap();
    let (done, finished) = mpsc::channel();
    let looking = thread::spawn(move || {
        for _ in 0..20_000 {
            sender.send(b"x", vec![], vec![]).unwrap();
            drop(set.try_select());
        }
        done.send(()).unwrap();
    });
    finished
        .recv_timeout(PATIENCE)
        .expect("the set waited in a read");
    stop.store(true, Ordering::Relaxed);
    toggle.join().unwrap();
    looking.join().unwrap();
}

#[test]
fn a_receiver_read_by_itself_waits_for_the_whole_message() {
    let (sender, receiver) = channel().unwrap();
    let rest = begin(&sender, 6, b"one", &[]);
    let writer = thread::spawn(move || {
        thread::sleep(Duration::from_millis(100));
        assert!(write(&rest, b"two"));
    });
    assert_eq!(receiver.try_recv().unwrap().data, b"onetwo");
    writer.join().unwrap();
    // A first fragment that is no message is refused as before.
    send_packet(&sender, b"x", &[]);
    assert!(receiver.recv().unwrap().to::<()>().is_err());
}

/// The same, when the later message is one of two fragments that is complete at once.
#[test]
fn a_later_message_of_two_fragments_waits_for_what_is_left() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    set.most_at_first = 1;
    let (a, a_id) = member(&mut set, 0);
    let (b, b_id) = member(&mut set, 0);
    let rest = begin(&a, 3, b"a", &[]);
    assert!(write(&rest, b"b"));
    assert!(write(&rest, b"c"));
    let later = begin(&b, 2, b"B", &[]);
    assert!(write(&later, b"C"));
    assert_eq!(take(&mut set, 2), [whole(a_id, b"abc"), whole(b_id, b"BC")]);
}

#[test]
fn the_end_of_a_channel_waits_for_what_is_left() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    set.most_at_first = 1;
    let (a, a_id) = member(&mut set, 0);
    let (b, b_id) = member(&mut set, 0);
    let rest = begin(&a, 3, b"a", &[]);
    assert!(write(&rest, b"b"));
    assert!(write(&rest, b"c"));
    drop(b);
    assert_eq!(take(&mut set, 2), [whole(a_id, b"abc"), (b_id, None)]);
}

/// Two unfinished messages end in the same pass: both are read before the channel of the first
/// is read further.
#[test]
fn every_unfinished_message_is_read_before_a_freed_channel() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    let (x, x_id) = member(&mut set, 0);
    let (y, y_id) = member(&mut set, 0);
    let (z, z_id) = member(&mut set, 0);
    let mut parked = |sender: &OsIpcSender, data: &[u8], count| {
        let rest = begin(sender, 3, data, &[]);
        let start = Instant::now();
        while set.waiting.len() < count {
            assert!(start.elapsed() < PATIENCE);
            assert!(all_within(&mut set, Duration::from_millis(10)).is_empty());
        }
        rest
    };
    let x_rest = parked(&x, b"u", 1);
    let y_rest = parked(&y, b"m", 2);
    for rest in [&x_rest, &y_rest] {
        assert!(write(rest, b"1"));
        assert!(write(rest, b"2"));
    }
    x.send(b"n", vec![], vec![]).unwrap();
    z.send(b"w", vec![], vec![]).unwrap();
    assert_eq!(
        take(&mut set, 4),
        [
            whole(x_id, b"u12"),
            whole(y_id, b"m12"),
            whole(x_id, b"n"),
            whole(z_id, b"w")
        ]
    );
}

/// Random work on two groups with shares of a few messages, so that channels are held for their
/// group and left over for the next turn at once: each channel's messages arrive whole and in
/// their order, its end last, and a channel is held only while its group is full.
#[test]
fn small_shares_and_full_groups_lose_nothing() {
    struct Side {
        sender: Option<OsIpcSender>,
        rests: Vec<(OsIpcSender, Vec<u8>)>,
        expected: Vec<Option<Vec<u8>>>,
        got: Vec<Option<Vec<u8>>>,
    }
    fn take_in(set: &mut OsIpcReceiverSet, sides: &mut HashMap<u64, Side>, all: Vec<Event>) {
        for (id, message) in all {
            sides.get_mut(&id).unwrap().got.push(message);
        }
        for token in &set.held {
            let group = set.pollfds[token].group;
            assert!(set.pollfds[token].held);
            let count = set
                .waiting
                .iter()
                .filter(|waiting| set.pollfds[*waiting].group == group)
                .count();
            assert_eq!(count, MOST_OF_A_GROUP, "held for nothing");
        }
    }

    let mut most_held = 0;
    for seed in 1..=200u64 {
        let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let mut random = |below: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 20) as usize % below
        };
        let mut set = OsIpcReceiverSet::new().unwrap();
        set.stall_limit = None;
        set.share_messages = 1 + random(3);
        let mut sides = HashMap::new();
        let mut ids = Vec::new();
        for number in 0..24u64 {
            let (sender, id) = member(&mut set, 1 + number % 2);
            ids.push(id);
            let side = Side {
                sender: Some(sender),
                rests: vec![],
                expected: vec![],
                got: vec![],
            };
            sides.insert(id, side);
        }
        for step in 0..300u32 {
            let id = ids[random(ids.len())];
            let side = sides.get_mut(&id).unwrap();
            let data = [&id.to_le_bytes()[..], &step.to_le_bytes()[..]].concat();
            match random(10) {
                0..=2 => {
                    if let Some(sender) = &side.sender {
                        sender.send(&data, vec![], vec![]).unwrap();
                        side.expected.push(Some(data));
                    }
                },
                3..=5 => {
                    if let Some(sender) = &side.sender {
                        let rest = begin(sender, data.len(), &data[..3], &[]);
                        side.rests.push((rest, data[3..].to_vec()));
                        side.expected.push(Some(data));
                    }
                },
                6..=7 => {
                    if !side.rests.is_empty() {
                        let index = random(side.rests.len());
                        let (rest, left) = side.rests.remove(index);
                        assert!(write(&rest, &left[..4]));
                        assert!(write(&rest, &left[4..]));
                    }
                },
                8 => {
                    if random(20) == 0 {
                        side.sender = None;
                    }
                },
                _ => {
                    let all = set.try_select().map(events).unwrap_or_default();
                    take_in(&mut set, &mut sides, all);
                    most_held = most_held.max(set.held.len());
                },
            }
        }
        for side in sides.values_mut() {
            side.sender = None;
            side.expected.push(None);
            for (rest, left) in side.rests.drain(..) {
                assert!(write(&rest, &left));
            }
        }
        let start = Instant::now();
        while sides
            .values()
            .any(|side| side.got.len() < side.expected.len())
        {
            assert!(
                start.elapsed() < PATIENCE,
                "seed {seed}: something never came"
            );
            let all = set.try_select_timeout(SOON).map(events).unwrap_or_default();
            take_in(&mut set, &mut sides, all);
        }
        for (id, side) in &sides {
            assert_eq!(side.got, side.expected, "seed {seed}, channel {id}");
        }
        assert!(set.held.is_empty() && set.waiting.is_empty() && set.pollfds.is_empty());
    }
    assert!(most_held > 1, "no run held channels");
}

/// Set for the run of a test program that replaces its own standard error.
const BROKEN_STDERR: &str = "PRECK_TEST_STDERR";

/// Begin `drops` messages that stand still, and wait until each is dropped.
fn drop_messages(set: &mut OsIpcReceiverSet, drops: usize) -> Vec<(OsIpcSender, OsIpcSender)> {
    set.stall_limit = Some(Duration::from_millis(100));
    let kept = (0..drops)
        .map(|group| {
            let (sender, _) = member(set, group as u64);
            (begin(&sender, 100, b"a", &[]), sender)
        })
        .collect();
    let dropped = take(set, drops);
    assert!(dropped.iter().all(|(_, data)| data == &Some(Vec::new())));
    kept
}

/// A drop is written to standard error a few times only, and a standard error that cannot be
/// written to ends nothing. In a process of its own, because it replaces descriptor 2.
#[test]
fn the_line_about_a_drop_cannot_end_the_set() {
    if std::env::var_os(BROKEN_STDERR).is_none() {
        let module = module_path!().split_once("::").unwrap().1;
        let test = format!("{module}::the_line_about_a_drop_cannot_end_the_set");
        // `--nocapture`: the test harness would take what `eprintln!` writes.
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &test, "--nocapture"])
            .env(BROKEN_STDERR, "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(output.status.success(), "{stdout}");
        assert!(stdout.contains("1 passed"), "{stdout}");
        return;
    }
    let mut ends = [0; 2];
    unsafe {
        assert_eq!(libc::pipe(ends.as_mut_ptr()), 0);
        assert_eq!(libc::dup2(ends[1], 2), 2);
        assert_eq!(libc::fcntl(ends[0], libc::F_SETFL, libc::O_NONBLOCK), 0);
    }

    let mut set = OsIpcReceiverSet::new().unwrap();
    let _kept = drop_messages(&mut set, MOST_DROPS_WRITTEN as usize + 2);
    let mut written = vec![0u8; 1 << 16];
    let len = unsafe { libc::read(ends[0], written.as_mut_ptr() as *mut c_void, written.len()) };
    assert!(len > 0);
    let lines = String::from_utf8_lossy(&written[..len as usize])
        .matches("was dropped")
        .count();
    assert_eq!(lines, MOST_DROPS_WRITTEN as usize);

    // Now nobody reads it: a write fails.
    unsafe { libc::close(ends[0]) };
    let mut set = OsIpcReceiverSet::new().unwrap();
    let _more = drop_messages(&mut set, 1);
}

/// The process's own channel is in no group that another can fill: routes are added, and the
/// router ends, while the group without a number has all the unfinished messages that it may.
#[test]
fn a_router_own_channel_is_never_held() {
    let router = RouterProxy::new();
    let kept: Vec<_> = (0..MOST_OF_A_GROUP)
        .map(|_| {
            let (sender, receiver) = typed::<IpcReceiver<String>>();
            router.add_typed_route(receiver, Box::new(|_| {}));
            (begin(&sender, 1 << 20, b"a", &[]), sender)
        })
        .collect();
    thread::sleep(Duration::from_millis(100));
    let (sender, receiver) = ipc::channel::<String>().unwrap();
    let (sent, got) = mpsc::channel();
    router.add_typed_route_in_group(
        receiver,
        Group::new(7),
        Box::new(move |message| drop(sent.send(message.ok()))),
    );
    sender.send("hello".to_string()).unwrap();
    assert_eq!(got.recv_timeout(SOON).unwrap(), Some("hello".to_string()));

    let (done, ended) = mpsc::channel();
    thread::spawn(move || {
        router.shutdown();
        done.send(()).unwrap();
    });
    ended.recv_timeout(SOON).unwrap();
    drop(kept);
}

/// A set with as many unfinished messages as a group may have, each with many tiny pieces
/// waiting.
fn tiny_pieces(set: &mut OsIpcReceiverSet) -> Vec<(OsIpcSender, OsIpcSender)> {
    let kept: Vec<_> = (0..MOST_OF_A_GROUP)
        .map(|_| {
            let (sender, _) = member(set, 1);
            (begin(&sender, 1 << 20, b"a", &[]), sender)
        })
        .collect();
    assert!(all_within(set, Duration::from_millis(50)).is_empty());
    for (rest, _) in &kept {
        for _ in 0..100 {
            assert!(write(rest, b"x"));
        }
    }
    kept
}

/// Tiny pieces cost one read of each message for each message that is taken, not all of them.
#[test]
fn tiny_pieces_cost_one_read_at_a_time() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    let (b, b_id) = member(&mut set, 2);
    let _kept = tiny_pieces(&mut set);
    b.send(b"B", vec![], vec![]).unwrap();
    let before = set.pipe_reads;
    assert_eq!(take(&mut set, 1), [whole(b_id, b"B")]);
    // At most: at the start of a turn, before the message and after it; in two turns.
    let reads = set.pipe_reads - before;
    assert!(reads <= 8 * MOST_OF_A_GROUP, "{reads}");
}

/// The reads between two waits do not grow with the messages that are taken meanwhile.
#[test]
fn the_reads_of_a_pass_are_bounded() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    let (b, b_id) = member(&mut set, 2);
    let _kept = tiny_pieces(&mut set);
    set.most_reads = 3;
    for _ in 0..50 {
        b.send(b"B", vec![], vec![]).unwrap();
    }
    let before = set.pipe_reads;
    // One turn takes them all.
    let got = events(set.try_select().unwrap());
    assert_eq!(got, vec![whole(b_id, b"B"); 50]);
    let reads = set.pipe_reads - before;
    assert!(reads <= 3 * MOST_OF_A_GROUP, "{reads}");
}
