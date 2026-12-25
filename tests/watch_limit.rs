//! A process for which the kernel watches no further channel: the router ends the route that
//! it cannot add, and goes on. A test program of its own with one test, because the limit is
//! put on the whole process and cannot be taken off again.
//!
//! The limit of the kernel (`fs.epoll.max_user_watches`) belongs to the user, not to the
//! process, and only root can lower it. A `seccomp` filter gives this process the answer that
//! the kernel gives at that limit: `epoll_ctl` cannot add, `ENOSPC`.

#![cfg(all(target_os = "linux", not(feature = "force-inprocess")))]

use std::io;
use std::mem::offset_of;
use std::time::Duration;

use ipc_channel::ipc::{self, IpcReceiverSet};
use ipc_channel::router::RouterProxy;

/// Far more than the test needs on a slow machine.
const TIME_LIMIT: Duration = Duration::from_secs(60);

/// From here on every thread of this process gets `ENOSPC` when it asks to add to an `epoll`.
fn no_more_watches() {
    let load = |offset: usize| libc::sock_filter {
        code: (libc::BPF_LD | libc::BPF_W | libc::BPF_ABS) as u16,
        jt: 0,
        jf: 0,
        k: offset as u32,
    };
    // Go on if the loaded value is `value`, and past `otherwise` instructions if not.
    let only = |value: u32, otherwise: u8| libc::sock_filter {
        code: (libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K) as u16,
        jt: 0,
        jf: otherwise,
        k: value,
    };
    let answer = |value: u32| libc::sock_filter {
        code: (libc::BPF_RET | libc::BPF_K) as u16,
        jt: 0,
        jf: 0,
        k: value,
    };
    // The second argument, the operation: its low half, on a little-endian machine.
    let operation = offset_of!(libc::seccomp_data, args) + size_of::<u64>();
    let mut filter = [
        load(offset_of!(libc::seccomp_data, nr)),
        only(libc::SYS_epoll_ctl as u32, 3),
        load(operation),
        only(libc::EPOLL_CTL_ADD as u32, 1),
        answer(libc::SECCOMP_RET_ERRNO | libc::ENOSPC as u32),
        answer(libc::SECCOMP_RET_ALLOW),
    ];
    let program = libc::sock_fprog {
        len: filter.len() as u16,
        filter: filter.as_mut_ptr(),
    };
    unsafe {
        assert_eq!(libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0), 0);
        let installed = libc::syscall(
            libc::SYS_seccomp,
            libc::SECCOMP_SET_MODE_FILTER,
            libc::SECCOMP_FILTER_FLAG_TSYNC,
            &program,
        );
        assert_eq!(installed, 0, "{}", io::Error::last_os_error());
    }
}

#[test]
fn a_channel_that_cannot_be_watched_is_an_error_for_its_owner_and_the_router_goes_on() {
    let router = RouterProxy::new();
    let (kept, receiver) = ipc::channel::<u32>().unwrap();
    let kept_route = router.route_ipc_receiver_to_new_crossbeam_receiver(receiver);
    kept.send(1).unwrap();
    // The route is in the set.
    assert_eq!(kept_route.recv_timeout(TIME_LIMIT), Ok(1));
    let mut set = IpcReceiverSet::new().unwrap();

    no_more_watches();

    let (refused, receiver) = ipc::channel::<u32>().unwrap();
    let refused_route = router.route_ipc_receiver_to_new_crossbeam_receiver(receiver);
    // The callback is dropped, and with it the sending end that it held.
    assert_eq!(
        refused_route.recv_timeout(TIME_LIMIT),
        Err(crossbeam_channel::RecvTimeoutError::Disconnected)
    );
    assert!(refused.send(2).is_err(), "nobody reads this channel");

    kept.send(3).unwrap();
    assert_eq!(kept_route.recv_timeout(TIME_LIMIT), Ok(3));

    // Whoever has a set of its own is told why.
    let (refused, receiver) = ipc::channel::<u32>().unwrap();
    let error = set.add(receiver).expect_err("no watch is left");
    assert_eq!(error.raw_os_error(), Some(libc::ENOSPC));
    assert!(refused.send(4).is_err(), "the set has closed the channel");
}
