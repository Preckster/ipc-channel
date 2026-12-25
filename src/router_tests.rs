// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! What the router does when its own wake-up channel ends or is refused (topic `receiver-refused`),
//! and when a callback panics (topic `callback-panic`).

use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use super::*;

/// Long enough for a busy machine; a test waits this long only when it fails.
const LONG: Duration = Duration::from_secs(20);

/// A route that answers each number on the returned receiver.
fn echo(router: &RouterProxy) -> (IpcSender<u32>, Receiver<u32>) {
    let (sender, receiver) = ipc::channel::<u32>().unwrap();
    (
        sender,
        router.route_ipc_receiver_to_new_crossbeam_receiver(receiver),
    )
}

fn answers(route: &(IpcSender<u32>, Receiver<u32>), number: u32) {
    route.0.send(number).unwrap();
    assert_eq!(route.1.recv_timeout(LONG), Ok(number));
}

/// Panics when it is dropped, unless a panic is under way.
struct PanicsAtDrop(Sender<()>);

impl Drop for PanicsAtDrop {
    fn drop(&mut self) {
        let _ = self.0.send(());
        if !thread::panicking() {
            panic!("the drop of a callback");
        }
    }
}

#[test]
fn a_callback_that_panics_ends_its_own_route_only() {
    let router = RouterProxy::start(false).unwrap();
    let before = echo(&router);
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    // What the callback holds is dropped with it, which ends `held`.
    let (holds, held) = crossbeam_channel::bounded::<()>(0);
    let (sender, receiver) = ipc::channel::<u32>().unwrap();
    router.add_typed_route(
        receiver,
        Box::new(move |_| {
            let _ = &holds;
            counted.fetch_add(1, Ordering::SeqCst);
            panic!("a callback of the test");
        }),
    );

    sender.send(1).unwrap();
    assert_eq!(
        held.recv_timeout(LONG),
        Err(crossbeam_channel::RecvTimeoutError::Disconnected)
    );
    // The channel stays open, and what comes on it goes nowhere.
    sender.send(2).unwrap();
    answers(&before, 3);
    answers(&echo(&router), 4);
    drop(sender);
    answers(&before, 5);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    router.shutdown();
}

#[test]
fn a_one_shot_callback_that_panics_ends_its_own_route_only() {
    let router = RouterProxy::start(false).unwrap();
    let other = echo(&router);
    let (holds, held) = crossbeam_channel::bounded::<()>(0);
    let (sender, receiver) = ipc::channel::<u32>().unwrap();
    router.add_typed_one_shot_route(
        receiver,
        Box::new(move |_| {
            let _holds = holds;
            panic!("a callback of the test");
        }),
    );

    sender.send(1).unwrap();
    assert_eq!(
        held.recv_timeout(LONG),
        Err(crossbeam_channel::RecvTimeoutError::Disconnected)
    );
    sender.send(2).unwrap();
    answers(&other, 3);
    router.shutdown();
}

/// What a callback holds may panic when it is dropped: after the callback's own panic, and when
/// its channel ends.
#[test]
fn a_panic_in_the_drop_of_a_callback_does_not_end_the_router() {
    let router = RouterProxy::start(false).unwrap();
    let other = echo(&router);
    for panics_when_called in [true, false] {
        let (dropped, was_dropped) = crossbeam_channel::unbounded();
        let held = PanicsAtDrop(dropped);
        let (sender, receiver) = ipc::channel::<u32>().unwrap();
        router.add_typed_route(
            receiver,
            Box::new(move |_| {
                let _ = &held;
                // The closure owns `held`, so this unwind does not drop it.
                assert!(!panics_when_called, "a callback of the test");
            }),
        );
        if panics_when_called {
            sender.send(1).unwrap();
        }
        drop(sender);
        assert_eq!(was_dropped.recv_timeout(LONG), Ok(()));
        answers(&other, 2);
    }
    router.shutdown();
}

/// What a panic carries is dropped by the router, and that drop can panic too: after the
/// callback's own panic, and after a panic in the drop of a callback.
#[test]
fn a_panic_in_the_drop_of_what_a_panic_carries_does_not_end_the_router() {
    struct CarriesAtDrop(Option<Sender<()>>);
    impl Drop for CarriesAtDrop {
        fn drop(&mut self) {
            if let Some(dropped) = self.0.take() {
                panic::panic_any(PanicsAtDrop(dropped));
            }
        }
    }

    let router = RouterProxy::start(false).unwrap();
    let other = echo(&router);
    for panics_when_called in [true, false] {
        let (dropped, was_dropped) = crossbeam_channel::unbounded();
        let (carried, held) = if panics_when_called {
            (Some(PanicsAtDrop(dropped)), None)
        } else {
            (None, Some(CarriesAtDrop(Some(dropped))))
        };
        let mut carried = carried;
        let (sender, receiver) = ipc::channel::<u32>().unwrap();
        router.add_typed_route(
            receiver,
            Box::new(move |_| {
                let _ = &held;
                if let Some(carried) = carried.take() {
                    panic::panic_any(carried);
                }
            }),
        );
        if panics_when_called {
            sender.send(1).unwrap();
        }
        drop(sender);
        assert_eq!(was_dropped.recv_timeout(LONG), Ok(()));
        answers(&other, 2);
    }
    router.shutdown();
}

/// The drop of what a panic carries panics, and what that second panic carries would panic if
/// it were dropped. The router never drops it.
#[test]
fn what_a_second_panic_carries_is_never_dropped() {
    struct PanicsTwice(Sender<()>);
    impl Drop for PanicsTwice {
        fn drop(&mut self) {
            let _ = self.0.send(());
            panic::panic_any(PanicsAtDrop(self.0.clone()));
        }
    }

    let router = RouterProxy::start(false).unwrap();
    let other = echo(&router);
    let (dropped, was_dropped) = crossbeam_channel::unbounded();
    let mut carried = Some(PanicsTwice(dropped));
    let (sender, receiver) = ipc::channel::<u32>().unwrap();
    router.add_typed_route(
        receiver,
        Box::new(move |_| panic::panic_any(carried.take().unwrap())),
    );

    sender.send(1).unwrap();
    assert_eq!(was_dropped.recv_timeout(LONG), Ok(()));
    answers(&other, 2);
    router.shutdown();
    // `Disconnected` would say that the second payload was dropped.
    assert_eq!(
        was_dropped.try_recv(),
        Err(crossbeam_channel::TryRecvError::Empty)
    );
}

/// The callbacks that are left when the router stops are dropped under the catch too.
#[test]
fn a_panic_in_the_drop_of_a_callback_at_shutdown_stays_in_the_router() {
    let router = RouterProxy::start(false).unwrap();
    let (dropped, was_dropped) = crossbeam_channel::unbounded();
    let mut senders = Vec::new();
    for _ in 0..2 {
        let held = PanicsAtDrop(dropped.clone());
        let (sender, receiver) = ipc::channel::<u32>().unwrap();
        router.add_typed_route(
            receiver,
            Box::new(move |_| {
                let _ = &held;
            }),
        );
        senders.push(sender);
    }
    router.shutdown();
    for _ in 0..2 {
        assert_eq!(was_dropped.try_recv(), Ok(()));
    }
}

/// Many routes that panic write a bounded number of lines, each of bounded length. Standard
/// error is read from a process of its own.
#[test]
fn the_lines_about_panics_are_bounded() {
    const CHILD: &str = "PRECK_IPC_ROUTER_LINES_CHILD";
    if std::env::var_os(CHILD).is_some() {
        let router = RouterProxy::start(false).unwrap();
        for _ in 0..MOST_PANIC_LINES + 3 {
            let (holds, held) = crossbeam_channel::bounded::<()>(0);
            let (sender, receiver) = ipc::channel::<u32>().unwrap();
            router.add_typed_route(
                receiver,
                Box::new(move |_| {
                    let _ = &holds;
                    panic!("{}", "é".repeat(MOST_PANIC_CHARS + 50));
                }),
            );
            sender.send(1).unwrap();
            assert_eq!(
                held.recv_timeout(LONG),
                Err(crossbeam_channel::RecvTimeoutError::Disconnected)
            );
        }
        router.shutdown();
        return;
    }

    let child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "router::tests::the_lines_about_panics_are_bounded",
            "--nocapture",
        ])
        .env(CHILD, "1")
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&child.stderr);
    assert!(child.status.success(), "{said}");
    let lines: Vec<&str> = said
        .lines()
        .filter(|line| line.starts_with("ipc-channel router:"))
        .collect();
    assert_eq!(lines.len(), MOST_PANIC_LINES, "{said}");
    for line in lines {
        assert_eq!(line.matches('é').count(), MOST_PANIC_CHARS, "{line}");
    }
}

/// A test run sets `PRECK_IPC_ROUTER_PANIC=abort`, and a panic in a callback fails it. The test
/// runs itself once more as a process of its own, which is the one that is ended.
#[test]
fn a_test_run_can_have_a_callbacks_panic_end_the_process() {
    const CHILD: &str = "PRECK_IPC_ROUTER_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        let router = RouterProxy::new();
        let (sender, receiver) = ipc::channel::<u32>().unwrap();
        router.add_typed_route(receiver, Box::new(|_| panic!("a callback of the test")));
        sender.send(1).unwrap();
        // The router's thread ends the process; if it does not, the child passes.
        thread::sleep(Duration::from_secs(3));
        return;
    }

    let child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "router::tests::a_test_run_can_have_a_callbacks_panic_end_the_process",
            "--nocapture",
        ])
        .env(CHILD, "1")
        .env("PRECK_IPC_ROUTER_PANIC", "abort")
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&child.stderr);
    assert!(!child.status.success(), "{said}");
    assert!(
        said.contains("the callback of a route for u32 panicked: a callback of the test."),
        "{said}"
    );
}

#[test]
fn a_router_that_cannot_be_woken_says_so() {
    let (_messages, msg_receiver) = crossbeam_channel::unbounded();
    let (wakeup_sender, wakeup_receiver) = ipc::channel().unwrap();
    // The router is made on its own thread, as `RouterProxy` does it.
    let router = thread::spawn(move || Router::new(msg_receiver, wakeup_receiver).unwrap().run());
    drop(wakeup_sender);
    let panic = router.join().expect_err("the router ends with a panic");
    assert_eq!(
        panic.downcast_ref::<&str>(),
        Some(&"the router's wake-up channel cannot be read; every route has ended")
    );
}

/// On Windows a set reports a refused receiver as ended, but this one is the router's own.
#[cfg(all(not(feature = "force-inprocess"), target_os = "windows"))]
#[test]
fn a_router_whose_wake_up_channel_is_refused_is_not_made() {
    // A file that was not opened for overlapped reads cannot be tied to a completion port.
    let file = std::fs::File::open("Cargo.toml").unwrap();
    let refused = IpcReceiver::from(std::os::windows::io::OwnedHandle::from(file));
    let (_messages, msg_receiver) = crossbeam_channel::unbounded();
    assert!(Router::new(msg_receiver, refused).is_err());
}
