// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! A large message of which only a part arrives: it holds its own channel, and nothing else in
//! a set or a router. The sender here writes the message itself. Topic `unfinished-message`.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::time::Instant;

use windows::Win32::Storage::FileSystem::WriteFile;
use windows::Win32::System::Pipes::{PIPE_READMODE_MESSAGE, PIPE_TYPE_MESSAGE};

use super::broker::testing::is_in_table;
use super::broker::{Ticket, Transfer};
use super::*;
use crate::ipc::{self, IpcReceiver};
use crate::platform::unfinished::{MOST_IN_A_SET, MOST_OF_A_GROUP};
use crate::platform::OsIpcSharedMemory;
use crate::router::RouterProxy;

/// For what returns at once, with room for a busy machine; less than the stall limit of 30 s, so
/// that what waits for a stalled message to expire does not pass.
const SOON: Duration = Duration::from_secs(20);
const PATIENCE: Duration = Duration::from_secs(60);

/// Write what a sender writes into a channel for a large message of `size` bytes, whose data is
/// to come through `pipe`. Gives the tickets of the regions.
pub(super) fn announce(
    sender: &OsIpcSender,
    size: u64,
    regions: &[OsIpcSharedMemory],
    pipe: WinHandle,
) -> Vec<Ticket> {
    let mut transfers: Vec<Transfer> = regions
        .iter()
        .map(|region| Transfer::Copy(&region.handle, region.length as u64))
        .collect();
    transfers.push(Transfer::Receiver(pipe));
    let tickets = broker::deposit(transfers, sender.handle.end.as_ref()).unwrap();
    let (pipe_ticket, region_tickets) = tickets.split_last().unwrap();
    let oob = OutOfBandMessage {
        channel_tickets: vec![],
        shmem_tickets: region_tickets
            .iter()
            .zip(regions)
            .map(|(&ticket, region)| (ticket, region.length as u64))
            .collect(),
        big_data_receiver_ticket: Some((*pipe_ticket, size)),
    };
    let oob = postcard::to_allocvec(&oob).unwrap();
    let header = MessageHeader {
        data_len: 0,
        oob_len: oob.len() as u32,
    };
    let mut bytes = header.data_len.to_ne_bytes().to_vec();
    bytes.extend_from_slice(&header.oob_len.to_ne_bytes());
    bytes.extend_from_slice(&oob);
    write_buf(&sender.handle, &bytes, AtomicMode::Atomic).unwrap();
    region_tickets.to_vec()
}

/// Announce a large message and give the sending end of its data.
pub(super) fn begin(sender: &OsIpcSender, size: usize) -> OsIpcSender {
    let (rest, receiver) = channel().unwrap();
    let pipe = receiver.reader.into_inner().handle.take();
    announce(sender, size as u64, &[], pipe);
    rest
}

pub(super) fn write(rest: &OsIpcSender, bytes: &[u8]) -> bool {
    write_buf(&rest.handle, bytes, AtomicMode::Nonatomic).is_ok()
}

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

/// What the set reports in `time`. It ends with a look that begins after `time` and finds
/// nothing, so a thread that did not run for all of `time` has still looked.
fn all_within(set: &mut OsIpcReceiverSet, time: Duration) -> Vec<Event> {
    let start = Instant::now();
    let mut all = Vec::new();
    loop {
        let left = time.saturating_sub(start.elapsed());
        match set.try_select_timeout(left) {
            Ok(results) => all.extend(events(results)),
            Err(_) if left.is_zero() => return all,
            Err(_) => {},
        }
    }
}

fn take(set: &mut OsIpcReceiverSet, count: usize) -> Vec<Event> {
    let start = Instant::now();
    let mut all = Vec::new();
    while all.len() < count {
        assert!(start.elapsed() < PATIENCE, "only {} of {count}", all.len());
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

#[test]
fn a_set_goes_on_past_an_unfinished_message() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    let (a, a_id) = member(&mut set, 0);
    let (b, b_id) = member(&mut set, 0);
    let rest = begin(&a, 6);
    assert!(write(&rest, b"one"));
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
    assert!(set.kept.unfinished.is_empty());
}

#[test]
fn a_blocking_select_goes_on_past_an_unfinished_message() {
    let (done, finished) = mpsc::channel();
    // A set cannot move between threads.
    thread::spawn(move || {
        let mut set = OsIpcReceiverSet::new().unwrap();
        let (a, _) = member(&mut set, 0);
        let (b, b_id) = member(&mut set, 0);
        let _rest = begin(&a, 6);
        let sender = thread::spawn(move || {
            thread::sleep(Duration::from_millis(100));
            b.send(b"other", vec![], vec![]).unwrap();
            b
        });
        let got = events(set.select().unwrap());
        sender.join().unwrap();
        done.send(got == [whole(b_id, b"other")])
    });
    assert!(finished.recv_timeout(PATIENCE).unwrap());
}

/// A receiver as one that arrives in a message is, and the sending end of it.
fn typed() -> (OsIpcSender, IpcReceiver<String>) {
    let (carrier, carried) = channel().unwrap();
    let (sender, receiver) = channel().unwrap();
    carrier
        .send(&[0], vec![OsIpcChannel::Receiver(receiver)], vec![])
        .unwrap();
    (sender, carried.recv().unwrap().to().unwrap())
}

#[test]
fn a_router_goes_on_past_an_unfinished_message() {
    let router = RouterProxy::new();
    let (hostile, receiver) = typed();
    let (sent, got) = mpsc::channel();
    router.add_typed_route(
        receiver,
        Box::new(move |message| {
            let _ = sent.send(message.is_err());
        }),
    );
    let _rest = begin(&hostile, 1 << 20);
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
        let (sender, receiver) = typed();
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
            (begin(&sender, 1 << 20), sender)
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

/// How many channels a set holds back.
fn held(set: &OsIpcReceiverSet) -> usize {
    set.kept.held.values().map(|readers| readers.len()).sum()
}

/// More messages than a group may have unfinished, all on their way at once: none is dropped.
#[test]
fn a_group_at_its_bound_gets_every_message_whole() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    let mut kept = Vec::new();
    for _ in 0..MOST_OF_A_GROUP + 1 {
        let (sender, id) = member(&mut set, 1);
        let rest = begin(&sender, 2);
        assert!(write(&rest, b"a"));
        kept.push((rest, sender, id));
        assert!(all_within(&mut set, Duration::from_millis(10)).is_empty());
    }
    assert_eq!(set.kept.unfinished.len(), MOST_OF_A_GROUP);
    assert_eq!(held(&set), 1);
    for (rest, _, _) in &kept[..MOST_OF_A_GROUP] {
        assert!(write(rest, b"z"));
    }
    // The last of these was not taken yet: its data waits in its pipe.
    assert!(write(&kept[MOST_OF_A_GROUP].0, b"z"));
    let last = kept[MOST_OF_A_GROUP].2;
    kept[MOST_OF_A_GROUP]
        .1
        .send(b"next", vec![], vec![])
        .unwrap();
    let mut got = take(&mut set, MOST_OF_A_GROUP + 2);
    let of_last: Vec<_> = got.iter().filter(|(id, _)| *id == last).cloned().collect();
    assert_eq!(of_last, [whole(last, b"az"), whole(last, b"next")]);
    got.sort();
    let mut expected: Vec<Event> = kept.iter().map(|(_, _, id)| whole(*id, b"az")).collect();
    expected.push(whole(last, b"next"));
    expected.sort();
    assert_eq!(got, expected);
    assert_eq!(held(&set), 0);
}

/// A group whose messages stand still gets its next one when the first of them is dropped, and
/// another group does not wait at all. Nothing expires while this is set up, and only the
/// first message does afterwards, however slow the machine is.
#[test]
fn a_held_channel_is_read_when_a_message_of_its_group_expires() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    set.stall_limit = None;
    let mut kept = Vec::new();
    let mut ids = Vec::new();
    let mut stall = |set: &mut OsIpcReceiverSet| {
        let (sender, id) = member(set, 1);
        kept.push((begin(&sender, 100), sender));
        ids.push(id);
        assert!(all_within(set, Duration::from_millis(10)).is_empty());
    };
    for _ in 0..MOST_OF_A_GROUP {
        stall(&mut set);
    }
    let (ninth, ninth_id) = member(&mut set, 1);
    let (other, other_id) = member(&mut set, 2);
    ninth.send(b"ninth", vec![], vec![]).unwrap();
    other.send(b"other", vec![], vec![]).unwrap();
    assert_eq!(take(&mut set, 1), [whole(other_id, b"other")]);
    // What was sent before that was taken in first.
    assert_eq!(set.kept.unfinished.len(), MOST_OF_A_GROUP);
    assert_eq!(held(&set), 1);
    for unfinished in &mut set.kept.unfinished[1..] {
        unfinished.stall.make_younger(Duration::from_secs(3600));
    }
    set.stall_limit = Some(Duration::from_millis(100));
    // Nothing arrives that would wake the set.
    let mut got = events(set.select().unwrap());
    if got.len() < 2 {
        got.extend(take(&mut set, 1));
    }
    assert_eq!(got, [unreadable(ids[0]), whole(ninth_id, b"ninth")]);
    assert_eq!(set.kept.unfinished.len(), MOST_OF_A_GROUP - 1);
}

/// A channel that waited for its group is read before the channel whose message has just ended,
/// or a channel with one large message behind another would keep its group full.
#[test]
fn a_held_channel_comes_before_the_channel_that_has_just_been_freed() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    let (first, first_id) = member(&mut set, 1);
    let rest = begin(&first, 2);
    assert!(all_within(&mut set, Duration::from_millis(10)).is_empty());
    let mut kept = Vec::new();
    for _ in 1..MOST_OF_A_GROUP {
        let (sender, _) = member(&mut set, 1);
        kept.push((begin(&sender, 2), sender));
        assert!(all_within(&mut set, Duration::from_millis(10)).is_empty());
    }
    // A second large message waits in the first channel.
    let _second = begin(&first, 2);
    let (waiting, waiting_id) = member(&mut set, 1);
    waiting.send(b"held", vec![], vec![]).unwrap();
    assert!(all_within(&mut set, Duration::from_millis(50)).is_empty());
    assert_eq!(held(&set), 1);
    assert!(write(&rest, b"az"));
    assert_eq!(
        take(&mut set, 2),
        [whole(first_id, b"az"), whole(waiting_id, b"held")]
    );
}

/// The data of an unfinished message wakes a set that waits for nothing else.
#[test]
fn data_that_arrives_wakes_a_set_that_waits() {
    let (done, finished) = mpsc::channel();
    // A set cannot move between threads.
    thread::spawn(move || {
        let mut set = OsIpcReceiverSet::new().unwrap();
        // No time limit would wake it.
        set.stall_limit = None;
        let (a, a_id) = member(&mut set, 0);
        let rest = begin(&a, 2);
        let writer = thread::spawn(move || {
            thread::sleep(Duration::from_millis(100));
            assert!(write(&rest, b"az"));
            rest
        });
        let got = events(set.select().unwrap());
        drop(writer.join().unwrap());
        done.send(got == [whole(a_id, b"az")])
    });
    assert!(finished.recv_timeout(PATIENCE).unwrap());
}

/// What waited in a channel behind its unfinished message comes before what was sent later on
/// another channel, although nothing read the channel meanwhile.
#[test]
fn what_waited_in_a_channel_comes_before_what_was_sent_later() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    let (x, x_id) = member(&mut set, 0);
    let (z, z_id) = member(&mut set, 0);
    let rest = begin(&x, 2);
    assert!(write(&rest, b"a"));
    assert!(all_within(&mut set, Duration::from_millis(50)).is_empty());
    x.send(b"waited", vec![], vec![]).unwrap();
    assert!(write(&rest, b"z"));
    z.send(b"later", vec![], vec![]).unwrap();
    assert_eq!(
        take(&mut set, 3),
        [
            whole(x_id, b"az"),
            whole(x_id, b"waited"),
            whole(z_id, b"later")
        ]
    );
}

/// The same, when the channel waited for its group.
#[test]
fn what_waited_in_a_held_channel_comes_before_what_was_sent_later() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    let mut kept = Vec::new();
    for _ in 0..MOST_OF_A_GROUP {
        let (sender, _) = member(&mut set, 1);
        kept.push((begin(&sender, 2), sender));
        assert!(all_within(&mut set, Duration::from_millis(10)).is_empty());
    }
    let (x, x_id) = member(&mut set, 1);
    let (z, z_id) = member(&mut set, 0);
    x.send(b"first", vec![], vec![]).unwrap();
    assert!(all_within(&mut set, Duration::from_millis(50)).is_empty());
    assert_eq!(held(&set), 1);
    x.send(b"second", vec![], vec![]).unwrap();
    drop(kept.remove(0));
    z.send(b"later", vec![], vec![]).unwrap();
    let got: Vec<_> = take(&mut set, 5)
        .into_iter()
        .filter(|(id, _)| *id == x_id || *id == z_id)
        .collect();
    assert_eq!(
        got,
        [
            whole(x_id, b"first"),
            whole(x_id, b"second"),
            whole(z_id, b"later")
        ]
    );
}

/// A message that is complete goes before what the set takes from a channel afterwards, also
/// when the packet of its last read comes behind that of the channel.
#[test]
fn a_message_that_is_all_there_comes_before_what_was_sent_after_it() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    let (a, a_id) = member(&mut set, 0);
    let (b, b_id) = member(&mut set, 0);
    let rest = begin(&a, 2);
    assert!(all_within(&mut set, Duration::from_millis(50)).is_empty());
    b.send(b"b", vec![], vec![]).unwrap();
    assert!(write(&rest, b"az"));
    assert_eq!(take(&mut set, 2), [whole(a_id, b"az"), whole(b_id, b"b")]);
}

fn a_slow_message_survives(hostile_group: u64) {
    const LEN: usize = 32 << 20;
    let mut set = OsIpcReceiverSet::new().unwrap();
    let (honest, honest_id) = member(&mut set, 1000);
    let data: Vec<u8> = (0..LEN).map(|i| (i % 251) as u8).collect();
    let rest = begin(&honest, LEN);
    assert!(write(&rest, &data[..1000]));
    assert!(all_within(&mut set, Duration::from_millis(50)).is_empty());

    let mut hostile = Vec::new();
    let mut add = |set: &mut OsIpcReceiverSet, group| {
        let (sender, id) = member(set, group);
        let rest = begin(&sender, MAX_MESSAGE_LEN);
        assert!(write(&rest, b"a"));
        hostile.push((rest, sender));
        id
    };
    // One group by itself: the ninth is held, and nothing is dropped.
    for _ in 0..MOST_OF_A_GROUP + 1 {
        add(&mut set, hostile_group);
    }
    assert!(all_within(&mut set, Duration::from_millis(50)).is_empty());
    assert_eq!(held(&set), 1);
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
        for (index, piece) in data[1000..].chunks(64 * 1024).enumerate() {
            if index % 120 == 0 {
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
        assert!(set.kept.unfinished.len() <= MOST_IN_A_SET);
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
    let _rest = begin(&stalled, 1 << 20);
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
fn a_message_just_over_one_write_keeps_its_order() {
    order_is_kept(PIPE_BUFFER_SIZE + 1, 1000);
}

#[test]
fn a_message_of_8_mib_keeps_its_order() {
    order_is_kept(8 << 20, 100);
}

#[test]
fn large_messages_back_to_back_arrive_as_they_were_sent() {
    const MESSAGES: usize = 1000;
    let data = |n: usize| -> Vec<u8> {
        (0..PIPE_BUFFER_SIZE + n % 5000)
            .map(|i| ((i + n) % 251) as u8)
            .collect()
    };
    let mut set = OsIpcReceiverSet::new().unwrap();
    let (a, a_id) = member(&mut set, 0);
    let (b, b_id) = member(&mut set, 0);
    let stop = Arc::new(AtomicBool::new(false));
    let large = thread::spawn(move || {
        for n in 0..MESSAGES {
            a.send(&data(n), vec![], vec![]).unwrap();
        }
        a
    });
    let busy = {
        let stop = stop.clone();
        thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                b.send(b"busy", vec![], vec![]).unwrap();
                thread::sleep(Duration::from_micros(100));
            }
            b
        })
    };
    let mut arrived = 0;
    let start = Instant::now();
    while arrived < MESSAGES {
        assert!(start.elapsed() < PATIENCE, "{arrived}");
        for (id, got) in take(&mut set, 1) {
            if id == a_id {
                assert!(got == Some(data(arrived)), "message {arrived}");
                arrived += 1;
            } else {
                assert_eq!((id, got), whole(b_id, b"busy"));
            }
        }
    }
    stop.store(true, Ordering::Relaxed);
    // Whatever `busy` still has to write is read, so that it can stop.
    while !busy.is_finished() {
        drop(set.try_select());
    }
    drop((busy.join().unwrap(), large.join().unwrap()));
}

#[test]
fn a_message_that_stands_still_is_dropped() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    set.stall_limit = Some(Duration::from_millis(300));
    let (a, a_id) = member(&mut set, 0);
    let rest = begin(&a, 6);
    assert!(write(&rest, b"one"));
    a.send(b"next", vec![], vec![]).unwrap();
    let start = Instant::now();
    // Nothing arrives that would wake the set: it wakes by itself.
    let mut got = events(set.select().unwrap());
    if got.len() < 2 {
        got.extend(take(&mut set, 1));
    }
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
    // No limit yet: a pause while the message is taken in would use up its last call.
    set.stall_limit = None;
    let (a, a_id) = member(&mut set, 0);
    let rest = begin(&a, 6);
    assert!(write(&rest, b"one"));
    assert!(all_within(&mut set, Duration::from_millis(50)).is_empty());
    set.stall_limit = Some(Duration::from_millis(300));
    thread::sleep(Duration::from_millis(1500));
    // The first look after the limit drops nothing.
    assert!(set.try_select().is_err());
    assert!(write(&rest, b"two"));
    assert_eq!(take(&mut set, 1), [whole(a_id, b"onetwo")]);
}

/// Write `len` bytes of a message while the set reads.
fn feed(set: &mut OsIpcReceiverSet, rest: OsIpcSender, len: usize) -> (OsIpcSender, Vec<Event>) {
    let writer = thread::spawn(move || {
        assert!(write(&rest, &vec![1; len]));
        rest
    });
    let start = Instant::now();
    let mut got = Vec::new();
    while !writer.is_finished() {
        assert!(start.elapsed() < PATIENCE);
        if let Ok(results) = set.try_select_timeout(Duration::from_millis(10)) {
            got.extend(events(results));
        }
    }
    got.extend(all_within(set, Duration::from_millis(100)));
    (writer.join().unwrap(), got)
}

/// Messages that begin small are held to the bytes of their group while they grow.
#[test]
fn a_group_is_held_to_its_bytes_while_its_messages_grow() {
    const PIECE: usize = 100_000;
    let mut set = OsIpcReceiverSet::new().unwrap();
    set.stall_limit = None;
    set.most_bytes = 2 * PIECE;
    let start = |set: &mut OsIpcReceiverSet, group| {
        let (sender, id) = member(set, group);
        let rest = begin(&sender, 1 << 20);
        let (rest, got) = feed(set, rest, 1);
        assert!(got.is_empty());
        (sender, rest, id)
    };
    // The message of another group stands still the longest of all.
    let other = start(&mut set, 2);
    let (other_rest, got) = feed(&mut set, other.1, PIECE + PIECE / 2);
    assert!(got.is_empty());
    let first = start(&mut set, 1);
    let (first_rest, got) = feed(&mut set, first.1, PIECE + PIECE / 2);
    assert!(got.is_empty());
    let grown = start(&mut set, 1);
    let (_grown_rest, got) = feed(&mut set, grown.1, PIECE);
    assert_eq!(got, [unreadable(first.2)]);
    assert_eq!(set.kept.unfinished.len(), 2);
    assert!(!write(&first_rest, b"a"));
    assert!(write(&other_rest, b"a"));
}

/// A message of which nothing has arrived counts to the bound of the set as any other.
#[test]
fn a_message_that_has_not_begun_to_arrive_counts_to_the_bound_of_the_set() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    set.stall_limit = None;
    let mut kept = Vec::new();
    let mut silent = |set: &mut OsIpcReceiverSet, group| {
        let (sender, id) = member(set, group);
        kept.push((begin(&sender, 6), sender));
        (all_within(set, Duration::from_millis(10)), id)
    };
    let (got, first_id) = silent(&mut set, 0);
    assert!(got.is_empty());
    for message in 1..MOST_IN_A_SET as u64 {
        let (got, _) = silent(&mut set, message / MOST_OF_A_GROUP as u64);
        assert!(got.is_empty());
    }
    assert_eq!(set.kept.unfinished.len(), MOST_IN_A_SET);
    // One more, of a group that holds nothing else: the oldest of a group of 8 goes.
    let (got, _) = silent(&mut set, 100);
    assert_eq!(got, [unreadable(first_id)]);
    assert_eq!(set.kept.unfinished.len(), MOST_IN_A_SET);
}

#[test]
fn the_end_of_a_sender_ends_its_unfinished_message() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    let (a, a_id) = member(&mut set, 0);
    let rest = begin(&a, 6);
    assert!(write(&rest, b"one"));
    assert!(all_within(&mut set, Duration::from_millis(50)).is_empty());
    drop(a);
    drop(rest);
    assert_eq!(take(&mut set, 2), [unreadable(a_id), (a_id, None)]);
}

#[test]
fn a_write_of_nothing_ends_the_message() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    let (a, a_id) = member(&mut set, 0);
    let rest = begin(&a, 6);
    assert!(all_within(&mut set, Duration::from_millis(50)).is_empty());
    // A write of no bytes: `write_buf` writes none at all for an empty slice.
    let mut written = 0;
    let mut overlapped: OVERLAPPED = unsafe { std::mem::zeroed() };
    let pipe = rest.handle.as_raw();
    let started = unsafe { WriteFile(pipe, Some(&[]), None, Some(&mut overlapped)) };
    if started.is_err_and(|error| error.code() != ERROR_IO_PENDING.to_hresult()) {
        panic!("the write was not started");
    }
    unsafe { GetOverlappedResult(pipe, &overlapped, &mut written, true) }.unwrap();
    assert_eq!(take(&mut set, 1), [unreadable(a_id)]);
}

/// While a message waits, its region stays in the table, and on the account of its sender.
#[test]
fn the_handles_of_a_waiting_message_stay_in_the_table() {
    let region = OsIpcSharedMemory::from_byte(7, 4096);
    for complete in [true, false] {
        let mut set = OsIpcReceiverSet::new().unwrap();
        let (a, a_id) = member(&mut set, 0);
        let (rest, receiver) = channel().unwrap();
        let pipe = receiver.reader.into_inner().handle.take();
        let tickets = announce(&a, 2, std::slice::from_ref(&region), pipe);
        assert!(write(&rest, b"a"));
        assert!(all_within(&mut set, Duration::from_millis(50)).is_empty());
        assert!(is_in_table(&tickets[0]));
        if complete {
            assert!(write(&rest, b"z"));
            let mut results = Vec::new();
            while results.is_empty() {
                results = set.try_select_timeout(SOON).unwrap_or_default();
            }
            let (id, message) = results.pop().unwrap().unwrap();
            assert_eq!((id, &message.data[..]), (a_id, &b"az"[..]));
            assert_eq!(&*message.os_ipc_shared_memory_regions[0], &*region);
        } else {
            drop(rest);
            assert_eq!(take(&mut set, 1), [unreadable(a_id)]);
        }
        assert!(!is_in_table(&tickets[0]));
    }
}

#[test]
fn a_set_with_an_unfinished_message_can_be_dropped() {
    let region = OsIpcSharedMemory::from_byte(7, 4096);
    let mut set = OsIpcReceiverSet::new().unwrap();
    let (a, _) = member(&mut set, 0);
    let (rest, receiver) = channel().unwrap();
    let pipe = receiver.reader.into_inner().handle.take();
    let tickets = announce(&a, 2, std::slice::from_ref(&region), pipe);
    assert!(all_within(&mut set, Duration::from_millis(50)).is_empty());
    drop(set);
    assert!(!is_in_table(&tickets[0]));
    assert!(!write(&rest, b"a"));
}

/// A pipe that is tied to another completion port already, and something that is no pipe.
#[test]
fn a_pipe_that_the_set_cannot_read_ends_its_message_only() {
    let other = unsafe { CreateIoCompletionPort(INVALID_HANDLE_VALUE, None, 0, 0) }.unwrap();
    let other = WinHandle::new(other);
    let (_keep, receiver) = channel().unwrap();
    let tied = receiver.reader.into_inner().handle.take();
    unsafe { CreateIoCompletionPort(tied.as_raw(), Some(other.as_raw()), 1, 0) }.unwrap();
    let event = WinHandle::new(unsafe { CreateEventA(None, false, false, None) }.unwrap());

    let mut set = OsIpcReceiverSet::new().unwrap();
    // The message ends because its pipe is refused, not because it stands still.
    set.stall_limit = None;
    let (a, a_id) = member(&mut set, 0);
    for pipe in [tied, event] {
        announce(&a, 6, &[], pipe);
        a.send(b"next", vec![], vec![]).unwrap();
        assert_eq!(take(&mut set, 2), [unreadable(a_id), whole(a_id, b"next")]);
    }
}

#[test]
fn what_is_kept_for_a_message_grows_with_what_arrives() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    let mut kept = Vec::new();
    for message in 0..MOST_IN_A_SET as u64 {
        let (sender, _) = member(&mut set, message / MOST_OF_A_GROUP as u64);
        let rest = begin(&sender, MAX_MESSAGE_LEN);
        kept.push((sender, rest));
    }
    let start = Instant::now();
    while set.kept.unfinished.len() < MOST_IN_A_SET {
        assert!(start.elapsed() < PATIENCE, "{}", set.kept.unfinished.len());
        assert!(set.try_select().is_err());
    }
    // What a read in flight has in its buffer is not to be touched, so the growth is seen by
    // how much the set asks for: a buffer of the pipe for each.
    let held: usize = set
        .kept
        .unfinished
        .iter()
        .map(|unfinished| unsafe {
            unfinished
                .pipe
                .r#async
                .as_ref()
                .unwrap()
                .alias()
                .buf
                .capacity()
        })
        .sum();
    assert!(held <= MOST_IN_A_SET * 2 * PIPE_BUFFER_SIZE, "{held}");
}

/// The process's own channel is in no group that another can fill: routes are added, and the
/// router ends, while the group without a number has all the unfinished messages that it may.
#[test]
fn a_router_own_channel_is_never_held() {
    let router = RouterProxy::new();
    let kept: Vec<_> = (0..MOST_OF_A_GROUP)
        .map(|_| {
            let (sender, receiver) = typed();
            router.add_typed_route(receiver, Box::new(|_| {}));
            (begin(&sender, 1 << 20), sender)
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

/// The writing and the reading end of a pipe in message mode, which this library never makes but
/// another process can.
fn message_pipe() -> (OsIpcSender, WinHandle) {
    let name = make_pipe_name(&make_pipe_id());
    let read = unsafe {
        CreateNamedPipeA(
            PCSTR::from_raw(name.as_ptr() as *const u8),
            PIPE_ACCESS_DUPLEX | FILE_FLAG_OVERLAPPED,
            PIPE_TYPE_MESSAGE | PIPE_READMODE_MESSAGE,
            1,
            0,
            PIPE_BUFFER_SIZE as u32,
            0,
            None,
        )
    }
    .unwrap();
    let read = WinHandle::new(read);
    (OsIpcSender::connect_named(&name).unwrap(), read)
}

/// As many unfinished messages as a group may have, whose pipes give one read for each write.
fn unfinished_in_messages(set: &mut OsIpcReceiverSet) -> Vec<(OsIpcSender, OsIpcSender)> {
    let kept: Vec<_> = (0..MOST_OF_A_GROUP)
        .map(|_| {
            let (sender, _) = member(set, 1);
            let (rest, read) = message_pipe();
            announce(&sender, 1 << 20, &[], read);
            (rest, sender)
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

/// Tiny pieces cost two reads of each message for each message that is taken, not all of them.
#[test]
fn tiny_pieces_cost_two_reads_at_a_time() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    set.stall_limit = None;
    let (b, b_id) = member(&mut set, 2);
    let _kept = unfinished_in_messages(&mut set);
    b.send(b"B", vec![], vec![]).unwrap();
    let before = set.pipe_reads;
    assert_eq!(take(&mut set, 1), [whole(b_id, b"B")]);
    // Far less than the 800 pieces that wait.
    let reads = set.pipe_reads - before;
    assert!(reads <= 24 * MOST_OF_A_GROUP, "{reads}");
}

/// The reads between two waits are bounded, however often the set looks at its messages.
#[test]
fn the_reads_of_a_pass_are_bounded() {
    let mut set = OsIpcReceiverSet::new().unwrap();
    set.stall_limit = None;
    let _kept = unfinished_in_messages(&mut set);
    set.most_reads = 1;
    let before = set.pipe_reads;
    // One turn, which looks at the messages twice.
    let _ = set.turn(0, &mut Vec::new());
    let reads = set.pipe_reads - before;
    assert!(reads <= MOST_OF_A_GROUP, "{reads}");
    assert!(reads > 0);
    // The next turn may read them anew.
    let before = set.pipe_reads;
    let _ = set.turn(0, &mut Vec::new());
    assert!(set.pipe_reads > before);
}
