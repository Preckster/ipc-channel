// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! What the router does when its own wake-up channel ends or is refused (topic `receiver-refused`).

use super::*;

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
