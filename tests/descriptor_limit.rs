//! A process at its limit on open descriptors gets a message that it cannot read, and not a
//! panic; the channel goes on. A test program of its own, with one test: the limit is the
//! process's.

#![cfg(all(target_os = "linux", not(feature = "force-inprocess")))]

use ipc_channel::ipc::{self, IpcSender, IpcSharedMemory};
use ipc_channel::router::RouterProxy;
use ipc_channel::IpcError;

fn descriptors() -> usize {
    std::fs::read_dir("/proc/self/fd").unwrap().count()
}

fn limit() -> libc::rlimit {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    assert_eq!(
        unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) },
        0
    );
    limit
}

fn set_soft_limit(soft: libc::rlim_t) {
    let new = libc::rlimit {
        rlim_cur: soft,
        ..limit()
    };
    assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &new) }, 0);
}

/// Run `body` with room for `room` more descriptors and no more.
fn with_room_for<R>(room: usize, body: impl FnOnce() -> R) -> R {
    let before = limit().rlim_cur;
    let mut held = Vec::new();
    // The limit is on the numbers, so fill every gap below the highest number that is open.
    let highest = std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .map(|entry| {
            entry
                .unwrap()
                .file_name()
                .to_str()
                .unwrap()
                .parse::<i32>()
                .unwrap()
        })
        .max()
        .unwrap();
    loop {
        let fd = unsafe { libc::dup(0) };
        assert!(fd >= 0);
        if fd > highest {
            unsafe { libc::close(fd) };
            break;
        }
        held.push(fd);
    }
    set_soft_limit(highest as libc::rlim_t + 1 + room as libc::rlim_t);
    let result = body();
    set_soft_limit(before);
    for fd in held {
        unsafe { libc::close(fd) };
    }
    result
}

type Message = (Vec<u8>, Vec<IpcSender<u32>>, IpcSharedMemory);

#[test]
fn a_message_whose_descriptors_cannot_be_taken_is_refused_whole() {
    let (sender, receiver) = ipc::channel::<Message>().unwrap();
    let (answers, _answered) = ipc::channel::<u32>().unwrap();
    let message = |bytes: usize| {
        (
            vec![7u8; bytes],
            vec![answers.clone(); 3],
            IpcSharedMemory::from_bytes(b"shared"),
        )
    };

    // Small messages, and one that is sent in fragments (its last descriptor is the channel of
    // the fragments); with room for none, some and all but one of the descriptors.
    for bytes in [10, 4 * 1024 * 1024] {
        // All but one of them: a small message brings 3 senders and 1 region, a large one the
        // channel of its fragments too.
        for room in [0, 2, if bytes < 1024 { 3 } else { 4 }] {
            let big = message(bytes);
            let to = sender.clone();
            // A large send waits for the receiver to read, so it has a thread of its own.
            let send = std::thread::spawn(move || to.send(big).is_ok());
            std::thread::sleep(std::time::Duration::from_millis(100));
            let before = descriptors();
            let received = with_room_for(room, || receiver.recv());
            assert!(
                matches!(received, Err(IpcError::SerializationError(_))),
                "room {room}, {bytes} bytes: {:?}",
                received.map(|_| "a message")
            );
            // The sender of a large message is told that the rest of it has nowhere to go.
            assert_eq!(send.join().unwrap(), bytes < 1024);
            if bytes < 1024 {
                // What arrived of it was closed again.
                assert_eq!(descriptors(), before);
            }

            // The channel is in step: the next message arrives whole.
            sender.send(message(10)).unwrap();
            let (data, senders, shared) = receiver.recv().unwrap();
            assert_eq!(
                (data.len(), senders.len(), &*shared),
                (10, 3, &b"shared"[..])
            );
        }
    }

    // A router cannot be started with no room, and says so.
    with_room_for(0, || assert!(RouterProxy::try_new().is_err()));
    with_room_for(2, || assert!(RouterProxy::try_new().is_err()));
    RouterProxy::try_new().unwrap();
}

#[test]
fn a_descriptor_that_is_named_and_not_sent_is_an_error() {
    // The index in the message is the sender's to write. `u32` 5 reads as the index 5 of a
    // channel that the message does not carry.
    let (sender, receiver) = ipc::channel::<u32>().unwrap();
    sender.send(5).unwrap();
    let receiver = receiver.to_opaque().to::<IpcSender<u32>>();
    assert!(matches!(
        receiver.recv(),
        Err(IpcError::SerializationError(_))
    ));
}
