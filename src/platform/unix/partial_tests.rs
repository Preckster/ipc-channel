// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! A message of which only a part arrives: it holds its own channel, and nothing else in a set
//! or a router. The sender here writes the packets itself. Topic `unfinished-message`.

use super::untrusted_tests::{send_first, send_packet, typed};
use super::*;
use crate::ipc::{self, IpcReceiver};
use crate::platform::limits::MAX_MESSAGE_LEN;
use crate::platform::unfinished::{MOST_DESCRIPTORS_OF_A_GROUP, MOST_IN_A_SET, MOST_OF_A_GROUP};
use crate::router::RouterProxy;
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
    let mut kept = Vec::new();
    // The first of them, and so the one that has stood still the longest, is of another group.
    for route in 0..MOST_OF_A_GROUP + 2 {
        let group = Group::new(if route == 0 { 6 } else { 5 });
        let (sender, receiver) = typed::<IpcReceiver<String>>();
        let sent = sent.clone();
        router.add_typed_route_in_group(
            receiver,
            group,
            Box::new(move |message| {
                let _ = sent.send((route, message.is_err()));
            }),
        );
        let rest = begin(&sender, 1 << 20, b"a", &[]);
        kept.push((sender, rest));
        thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(got.recv_timeout(SOON).unwrap(), (1, true));
    assert!(got.recv_timeout(Duration::from_millis(200)).is_err());
}

/// One group begins more messages than it may, then many groups more than the set may hold, and
/// all of those keep trickling. A slow message of another group arrives whole.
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
    // One group by itself: the ninth pushes out the first.
    let first = add(&mut set, hostile_group);
    for _ in 1..MOST_OF_A_GROUP + 1 {
        thread::sleep(Duration::from_millis(1));
        add(&mut set, hostile_group);
    }
    assert_eq!(take(&mut set, 1), [unreadable(first)]);
    // Seven more groups, and 9 more messages than the whole set may hold.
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

#[test]
fn the_descriptors_of_unfinished_messages_are_bounded() {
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
