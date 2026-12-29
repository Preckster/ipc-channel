//! A process at its limit on open descriptors gets a message that it cannot read, and not a
//! panic; the channel goes on. A test program of its own, whose tests run one at a time: the
//! limit is the process's.

#![cfg(all(target_os = "linux", not(feature = "force-inprocess")))]

use ipc_channel::ipc::{self, IpcSender, IpcSharedMemory};
use ipc_channel::router::RouterProxy;
use ipc_channel::IpcError;
use std::os::fd::RawFd;
use std::sync::{mpsc, Mutex, PoisonError};
use std::thread;
use std::time::Duration;

/// Held by each test while it runs.
static ALONE: Mutex<()> = Mutex::new(());

/// Far more than the tests need on a slow machine. A test that takes longer hangs.
const TIME_LIMIT: Duration = Duration::from_secs(120);

/// Run a test alone, and fail if it hangs.
fn alone_and_in_time(test: impl FnOnce() + Send + 'static) {
    let _alone = ALONE.lock().unwrap_or_else(PoisonError::into_inner);
    let soft = limit().rlim_cur;
    let (done, ended) = mpsc::channel();
    let test = thread::spawn(move || {
        test();
        let _ = done.send(());
    });
    if let Err(mpsc::RecvTimeoutError::Timeout) = ended.recv_timeout(TIME_LIMIT) {
        set_soft_limit(soft);
        panic!("the test hangs: it has not ended in {TIME_LIMIT:?}");
    }
    if let Err(panic) = test.join() {
        std::panic::resume_unwind(panic);
    }
}

fn descriptors() -> usize {
    std::fs::read_dir("/proc/self/fd").unwrap().count()
}

/// The descriptors of this process that are sockets, as the ends of channels are.
fn sockets() -> Vec<RawFd> {
    std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| {
            // One that another thread has closed since has no target any more.
            std::fs::read_link(entry.path())
                .is_ok_and(|target| target.to_string_lossy().starts_with("socket:"))
        })
        .map(|entry| entry.file_name().to_str().unwrap().parse().unwrap())
        .collect()
}

/// Wait until a large message is on its way in the channel whose ends are `channel`: its first
/// fragment has arrived, with the receiving end of the channel for the other fragments, and the
/// sender has closed its own copy of that end. From then on `send` opens and closes nothing until
/// the message is received. `before` is how many sockets were open before `send`.
fn wait_until_on_its_way(channel: &[RawFd], before: usize) {
    let mut ends: Vec<_> = channel
        .iter()
        .map(|&fd| libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        })
        .collect();
    let ready = unsafe { libc::poll(ends.as_mut_ptr(), ends.len() as libc::nfds_t, -1) };
    assert_eq!(ready, 1, "only the receiving end has something to read");
    // What is left is the sending end of the channel for the other fragments.
    while sockets().len() != before + 1 {
        thread::sleep(Duration::from_millis(1));
    }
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
    alone_and_in_time(refused_whole);
}

fn refused_whole() {
    let others = sockets();
    let (sender, receiver) = ipc::channel::<Message>().unwrap();
    let mut channel = sockets();
    channel.retain(|fd| !others.contains(fd));
    assert_eq!(channel.len(), 2);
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
            let open = sockets().len();
            // A large send waits for the receiver to read, so it has a thread of its own. It needs
            // descriptors too, so the limit must not come before it has them. A small one ends.
            let send = thread::spawn(move || to.send(big).is_ok());
            if bytes < 1024 {
                while !send.is_finished() {
                    thread::sleep(Duration::from_millis(1));
                }
            } else {
                wait_until_on_its_way(&channel, open);
            }
            let before = descriptors();
            let received = with_room_for(room, || receiver.recv());
            assert!(
                matches!(&received, Err(IpcError::SerializationError(error))
                    if error.is_receivers_fault()
                        && error.to_string() == ipc_channel::RECEIVERS_FAULT),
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
    alone_and_in_time(named_and_not_sent);
}

fn named_and_not_sent() {
    // The index in the message is the sender's to write. `u32` 5 reads as the index 5 of a
    // channel that the message does not carry.
    let (sender, receiver) = ipc::channel::<u32>().unwrap();
    sender.send(5).unwrap();
    let receiver = receiver.to_opaque().to::<IpcSender<u32>>();
    assert!(matches!(
        receiver.recv(),
        Err(IpcError::SerializationError(error)) if !error.is_receivers_fault()
    ));
}

#[test]
fn a_region_that_cannot_be_made_or_copied_is_an_error() {
    alone_and_in_time(region_not_made);
}

fn region_not_made() {
    let (sender, receiver) = ipc::channel::<IpcSharedMemory>().unwrap();
    let region = IpcSharedMemory::from_bytes(b"region");
    let held = IpcSharedMemory::from_bytes(b"held");

    let open = descriptors();
    with_room_for(0, || {
        assert!(region.try_clone().is_err());
        assert!(IpcSharedMemory::try_from_bytes(b"bytes").is_err());
        assert!(IpcSharedMemory::try_from_byte(1, 8).is_err());
        // Nothing to make for an empty one.
        assert!(IpcSharedMemory::try_from_bytes(&[]).unwrap().is_empty());
        // `send` copies the region: an error too.
        assert!(sender.send(held).is_err());
    });
    // The refused message was dropped, and its region closed with it.
    assert_eq!(descriptors(), open - 1);
    let open = descriptors();

    // A length that no mapping has room for: the file that was made is closed again.
    assert!(IpcSharedMemory::try_from_byte(1, 1 << 62).is_err());
    assert_eq!(descriptors(), open);

    // All works again, on the same channel.
    let copy = region.try_clone().unwrap();
    sender.send(copy).unwrap();
    assert_eq!(&*receiver.recv().unwrap(), b"region");
}
