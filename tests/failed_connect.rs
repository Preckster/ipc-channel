//! Connecting, making a one-shot server and accepting leave no descriptor open when they fail,
//! and say what failed. A test program of its own with one test, because it counts the
//! descriptors of the process and because what it refuses the process cannot be allowed again.
//!
//! A `seccomp` filter makes the calls fail that do not fail by themselves.

#![cfg(all(target_os = "linux", not(feature = "force-inprocess")))]

use std::io;
use std::mem::offset_of;

use ipc_channel::ipc::{IpcOneShotServer, IpcSender};
use ipc_channel::IpcError;

/// From here on the system call `number` gives `error` in every thread of this process.
fn refuse(number: libc::c_long, error: i32) {
    let instruction = |code: u32, jump_if_not: u8, value: u32| libc::sock_filter {
        code: code as u16,
        jt: 0,
        jf: jump_if_not,
        k: value,
    };
    let mut filter = [
        instruction(
            libc::BPF_LD | libc::BPF_W | libc::BPF_ABS,
            0,
            offset_of!(libc::seccomp_data, nr) as u32,
        ),
        instruction(
            libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K,
            1,
            number as u32,
        ),
        instruction(
            libc::BPF_RET | libc::BPF_K,
            0,
            libc::SECCOMP_RET_ERRNO | error as u32,
        ),
        instruction(libc::BPF_RET | libc::BPF_K, 0, libc::SECCOMP_RET_ALLOW),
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

fn descriptors() -> usize {
    std::fs::read_dir("/proc/self/fd").unwrap().count()
}

fn connect_error(name: &str) -> Option<i32> {
    IpcSender::<u32>::connect(name.to_owned())
        .expect_err("connect")
        .raw_os_error()
}

fn server_error() -> Option<i32> {
    match IpcOneShotServer::<u32>::new() {
        Ok(_) => panic!("the server was made"),
        Err(error) => error.raw_os_error(),
    }
}

#[test]
fn what_fails_leaves_no_descriptor_open() {
    let mut open = descriptors();
    let mut left_open = Vec::new();
    // Each place is named by itself, so that one run shows all that leave something open.
    let mut look = |what: &'static str| {
        let now = descriptors();
        if now != open {
            left_open.push(what);
        }
        open = now;
    };

    // Nobody listens there.
    assert_eq!(connect_error("/nowhere/socket"), Some(libc::ENOENT));
    look("connect");

    // The connection is there, and cannot be set up.
    let (server, name) = IpcOneShotServer::<u32>::new().unwrap();
    let sender = IpcSender::<u32>::connect(name).unwrap();
    refuse(libc::SYS_setsockopt, libc::ENOBUFS);
    match server.accept() {
        Err(IpcError::Io(error)) => assert_eq!(error.raw_os_error(), Some(libc::ENOBUFS)),
        Err(error) => panic!("another error: {error}"),
        Ok(_) => panic!("accepted"),
    }
    drop(sender);
    look("accept");

    refuse(libc::SYS_listen, libc::EADDRINUSE);
    assert_eq!(server_error(), Some(libc::EADDRINUSE));
    look("listen");

    refuse(libc::SYS_bind, libc::EACCES);
    assert_eq!(server_error(), Some(libc::EACCES));
    look("bind");

    assert!(left_open.is_empty(), "left open after {left_open:?}");

    // With no socket at all the error is that of `socket`, not of what would have used it.
    refuse(libc::SYS_socket, libc::EMFILE);
    assert_eq!(connect_error("/nowhere/socket"), Some(libc::EMFILE));
    assert_eq!(server_error(), Some(libc::EMFILE));
}
