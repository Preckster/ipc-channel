//! What a hostile sender can put into a message. Each time the receiver gets an error, its
//! process lives, and the channel goes on. The sender here writes the packets itself.

use super::*;
use crate::ipc::{IpcBytesReceiver, IpcReceiver, IpcSharedMemory};
use crate::platform::limits::{MAX_MESSAGE_LEN, MAX_SHARED_LEN};
use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd, OwnedFd};

const HEADER: usize = 2 * mem::size_of::<usize>();

/// One packet as it is, with `fds`.
pub(super) fn send_packet(sender: &OsIpcSender, bytes: &[u8], fds: &[c_int]) {
    let mut iovec = [iovec {
        iov_base: bytes.as_ptr() as *mut c_void,
        iov_len: bytes.len(),
    }];
    // Room for as many as a message may have, aligned as a control header must be.
    let mut control = [0u64; 64];
    let cmsg_length = mem::size_of_val(fds) as c_uint;
    let buffer = control.as_mut_ptr() as *mut cmsghdr;
    let space = if fds.is_empty() {
        0
    } else {
        unsafe {
            assert!(CMSG_SPACE(cmsg_length) as usize <= mem::size_of_val(&control));
            (*buffer).cmsg_len = CMSG_LEN(cmsg_length) as MsgControlLen;
            (*buffer).cmsg_level = SOL_SOCKET;
            (*buffer).cmsg_type = libc::SCM_RIGHTS;
            ptr::copy_nonoverlapping(fds.as_ptr(), CMSG_DATA(buffer) as *mut c_int, fds.len());
            CMSG_SPACE(cmsg_length)
        }
    };
    let buffer = if fds.is_empty() {
        ptr::null_mut()
    } else {
        buffer
    };
    let header = new_msghdr(&mut iovec, buffer, space as MsgControlLen);
    let sent = unsafe { sendmsg(sender.fd.0, &header, MSG_EOR) };
    assert_eq!(sent, bytes.len() as isize, "{}", UnixError::last());
}

/// A first fragment that states `total` bytes in the whole message and carries `data`.
pub(super) fn send_first(sender: &OsIpcSender, total: usize, data: &[u8], fds: &[c_int]) {
    let mut packet = (HEADER + data.len()).to_ne_bytes().to_vec();
    packet.extend_from_slice(&total.to_ne_bytes());
    packet.extend_from_slice(data);
    send_packet(sender, &packet, fds);
}

fn memfd(flags: c_uint, length: u64, seals: c_int) -> OwnedFd {
    unsafe {
        let fd = libc::memfd_create(c"hostile".as_ptr(), libc::MFD_CLOEXEC | flags);
        assert!(fd >= 0, "{}", UnixError::last());
        let fd = OwnedFd::from_raw_fd(fd);
        assert_eq!(libc::ftruncate(fd.as_raw_fd(), length as off_t), 0);
        if seals != 0 {
            assert_eq!(libc::fcntl(fd.as_raw_fd(), libc::F_ADD_SEALS, seals), 0);
        }
        fd
    }
}

const GOOD: c_int = libc::F_SEAL_SEAL | libc::F_SEAL_SHRINK | libc::F_SEAL_GROW;

fn sealed(length: u64, seals: c_int) -> OwnedFd {
    memfd(libc::MFD_ALLOW_SEALING, length, seals)
}

/// The message that the next `recv` gives is one that cannot be read, and the one after it is
/// good again.
fn assert_refused(sender: &OsIpcSender, receiver: &OsIpcReceiver, what: &str) {
    sender.send(b"next", vec![], vec![]).unwrap();
    let message = receiver.recv().expect(what);
    assert!(message.data.is_empty(), "{what}");
    assert!(message.os_ipc_shared_memory_regions.is_empty(), "{what}");
    assert!(
        message.to::<()>().is_err_and(|e| !e.is_receivers_fault()),
        "{what}"
    );
    assert_eq!(receiver.recv().unwrap().data, b"next", "{what}");
}

/// A message of one region, as `IpcSharedMemory` is serialized: its index.
fn assert_region_refused(fds: &[c_int], what: &str) {
    let (sender, receiver) = channel().unwrap();
    send_first(&sender, 1, &[0], fds);
    assert_refused(&sender, &receiver, what);
}

/// A typed receiver, made as one that arrives in a message is, and the sending end of it.
pub(super) fn typed<T>() -> (OsIpcSender, T)
where
    T: for<'de> serde_core::Deserialize<'de> + serde_core::Serialize,
{
    let (carrier, carried) = channel().unwrap();
    let (sender, receiver) = channel().unwrap();
    carrier
        .send(&[0], vec![OsIpcChannel::Receiver(receiver)], vec![])
        .unwrap();
    (sender, carried.recv().unwrap().to().unwrap())
}

#[test]
fn a_region_that_cannot_be_mapped_for_writing_is_refused() {
    let write_sealed = sealed(4096, GOOD & !libc::F_SEAL_SEAL);
    assert_eq!(
        unsafe {
            libc::fcntl(
                write_sealed.as_raw_fd(),
                libc::F_ADD_SEALS,
                libc::F_SEAL_WRITE | libc::F_SEAL_SEAL,
            )
        },
        0
    );
    assert_region_refused(&[write_sealed.as_raw_fd()], "sealed against writing");

    let writable = sealed(4096, GOOD);
    let read_only = std::fs::File::open(format!("/proc/self/fd/{}", writable.as_raw_fd())).unwrap();
    assert_region_refused(&[read_only.as_raw_fd()], "opened for reading only");
}

#[test]
fn a_typed_receiver_gets_an_error() {
    let (sender, receiver) = typed::<IpcReceiver<IpcSharedMemory>>();
    let region = sealed(4096, 0);
    send_first(&sender, 1, &[0], &[region.as_raw_fd()]);
    assert!(matches!(
        receiver.recv(),
        Err(crate::IpcError::SerializationError(_))
    ));
}

#[test]
fn a_bytes_receiver_gets_an_error() {
    let (sender, receiver) = typed::<IpcBytesReceiver>();
    let region = sealed(4096, 0);
    send_first(&sender, 1, &[0], &[region.as_raw_fd()]);
    assert!(receiver.recv().is_err());
    send_first(&sender, 1, &[0], &[region.as_raw_fd()]);
    assert!(receiver.try_recv().is_err());
}

#[test]
fn a_region_that_can_change_its_size_is_refused() {
    for (seals, what) in [
        (0, "no seal"),
        (GOOD & !libc::F_SEAL_SHRINK, "can shrink"),
        (GOOD & !libc::F_SEAL_GROW, "can grow"),
        (GOOD & !libc::F_SEAL_SEAL, "takes more seals"),
    ] {
        let region = sealed(4096, seals);
        assert_region_refused(&[region.as_raw_fd()], what);
    }

    // Shrunk after it was sent, before it is read.
    let (sender, receiver) = channel().unwrap();
    let region = sealed(1 << 20, 0);
    send_first(&sender, 1, &[0], &[region.as_raw_fd()]);
    assert_eq!(unsafe { libc::ftruncate(region.as_raw_fd(), 4096) }, 0);
    assert_refused(&sender, &receiver, "shrunk after sending");
}

#[test]
fn what_is_no_region_of_memory_is_refused() {
    let mut pipe = [0; 2];
    assert_eq!(unsafe { libc::pipe(pipe.as_mut_ptr()) }, 0);
    let pipe = pipe.map(|fd| unsafe { OwnedFd::from_raw_fd(fd) });
    assert_region_refused(&[pipe[0].as_raw_fd()], "a pipe");

    let file = tempfile::tempfile().unwrap();
    assert_region_refused(&[file.as_raw_fd()], "a file");

    // Huge pages take the seals. Empty, so that no huge page is needed to see the refusal.
    let huge = unsafe {
        libc::memfd_create(
            c"huge".as_ptr(),
            libc::MFD_CLOEXEC | libc::MFD_ALLOW_SEALING | libc::MFD_HUGETLB,
        )
    };
    if huge >= 0 {
        let huge = unsafe { OwnedFd::from_raw_fd(huge) };
        assert_eq!(
            unsafe { libc::fcntl(huge.as_raw_fd(), libc::F_ADD_SEALS, GOOD) },
            0
        );
        assert_region_refused(&[huge.as_raw_fd()], "huge pages");
    }
}

/// A sender that fills the room for control data has the kernel cut it, as a receiver at its
/// limit on descriptors does. That is the sender's fault.
#[test]
fn more_descriptors_than_a_message_may_have_are_the_senders_fault() {
    let (sender, receiver) = channel().unwrap();
    let region = sealed(4096, GOOD);
    let fds = vec![region.as_raw_fd(); MAX_FDS_IN_CMSG as usize + 8];
    send_first(&sender, 0, b"", &fds);
    assert_refused(&sender, &receiver, "too many descriptors");
}

#[test]
fn the_regions_of_a_message_are_bounded() {
    let too_long = sealed(MAX_SHARED_LEN as u64 + 1, GOOD);
    assert_region_refused(&[too_long.as_raw_fd()], "one region too long");
    let beyond_the_address_space = sealed(1 << 62, GOOD);
    assert_region_refused(
        &[beyond_the_address_space.as_raw_fd()],
        "beyond the address space",
    );
    let half = sealed(MAX_SHARED_LEN as u64 / 2 + 1, GOOD);
    assert_region_refused(&[half.as_raw_fd(), half.as_raw_fd()], "two that add up");
}

#[test]
fn a_region_of_ours_is_sealed_and_stays_writable() {
    let region = OsIpcSharedMemory::from_bytes(b"region");
    let fd = region.store.fd();
    let seals = unsafe { libc::fcntl(fd, libc::F_GET_SEALS) };
    assert_eq!(seals & GOOD, GOOD);
    assert_eq!(seals & libc::F_SEAL_WRITE, 0);

    let (sender, receiver) = channel().unwrap();
    sender.send(&[0], vec![], vec![region]).unwrap();
    let mut message = receiver.recv().unwrap();
    let mut region = message.os_ipc_shared_memory_regions.remove(0);
    let fd = region.store.fd();
    assert_eq!(unsafe { libc::ftruncate(fd, 0) }, -1);
    assert_eq!(unsafe { libc::ftruncate(fd, 1 << 20) }, -1);
    assert_eq!(
        unsafe { libc::fcntl(fd, libc::F_ADD_SEALS, libc::F_SEAL_FUTURE_WRITE) },
        -1
    );
    unsafe { region.deref_mut()[0] = b'R' };
    assert_eq!(&region.clone()[..], b"Region");
}

#[test]
fn an_empty_region_arrives_empty() {
    let (sender, receiver) = channel().unwrap();
    let region = OsIpcSharedMemory::from_bytes(&[]);
    sender.send(&[0], vec![], vec![region]).unwrap();
    let message = receiver.recv().unwrap();
    assert!(message.os_ipc_shared_memory_regions[0].is_empty());
}

#[test]
fn a_stated_length_beyond_the_bound_is_refused_before_it_is_allocated() {
    // Just over the bound too, which an allocation would not fail for. The rest never comes:
    // a receiver that went to read it would find the channel closed.
    for total in [MAX_MESSAGE_LEN + 1, 1 << 40, usize::MAX] {
        let (sender, receiver) = channel().unwrap();
        let (rest_sender, rest_receiver) = channel().unwrap();
        send_first(&sender, total, b"first", &[rest_receiver.fd.get()]);
        drop((rest_sender, rest_receiver));
        assert_refused(&sender, &receiver, "a length beyond the bound");
    }
}

#[test]
fn lengths_and_packets_that_do_not_fit_are_refused() {
    let (sender, receiver) = channel().unwrap();

    let (rest_sender, rest_receiver) = channel().unwrap();
    send_first(&sender, 2, b"longer than stated", &[rest_receiver.fd.get()]);
    drop((rest_sender, rest_receiver));
    assert_refused(&sender, &receiver, "a length under the first fragment");

    send_first(&sender, 100, b"first", &[]);
    assert_refused(&sender, &receiver, "no channel for the rest");

    // Shorter than a header, saying so.
    let short = mem::size_of::<usize>().to_ne_bytes();
    send_packet(&sender, &short, &[]);
    assert_refused(&sender, &receiver, "no whole header");

    let mut wrong = (HEADER + 100).to_ne_bytes().to_vec();
    wrong.extend_from_slice(&100usize.to_ne_bytes());
    send_packet(&sender, &wrong, &[]);
    assert_refused(&sender, &receiver, "a packet shorter than it says");

    // As long as its message says, and not as long as it says of itself.
    let mut wrong = (HEADER + 100).to_ne_bytes().to_vec();
    wrong.extend_from_slice(&3usize.to_ne_bytes());
    wrong.extend_from_slice(b"abc");
    send_packet(&sender, &wrong, &[]);
    assert_refused(
        &sender,
        &receiver,
        "a whole message in a packet of another length",
    );

    // A channel for the rest that nothing can be read from.
    let unconnected = unsafe { libc::socket(libc::AF_UNIX, SOCK_SEQPACKET | SOCK_FLAGS, 0) };
    let unconnected = unsafe { OwnedFd::from_raw_fd(unconnected) };
    send_first(&sender, 100, b"first", &[unconnected.as_raw_fd()]);
    assert_refused(&sender, &receiver, "a channel that cannot be read");
}

/// A first fragment of a longer message, with the channel that the rest is to come through.
fn start_long_message(sender: &OsIpcSender) -> OsIpcSender {
    let (rest_sender, rest_receiver) = channel().unwrap();
    send_first(sender, 100, b"first", &[rest_receiver.fd.get()]);
    rest_sender
}

#[test]
fn a_rest_channel_that_closes_early_is_refused() {
    let (sender, receiver) = channel().unwrap();
    drop(start_long_message(&sender));
    assert_refused(&sender, &receiver, "a closed channel for the rest");
}

#[test]
fn an_empty_packet_for_the_rest_is_refused() {
    let (sender, receiver) = channel().unwrap();
    let rest_sender = start_long_message(&sender);
    send_packet(&rest_sender, &[], &[]);
    assert_refused(&sender, &receiver, "an empty packet for the rest");
}

#[test]
fn a_rest_channel_that_closes_early_leaves_its_receiver_in_the_set() {
    let (sender, receiver) = channel().unwrap();
    let mut set = OsIpcReceiverSet::new().unwrap();
    let id = set.add(receiver).unwrap();
    drop(start_long_message(&sender));
    sender.send(b"next", vec![], vec![]).unwrap();

    let mut messages = Vec::new();
    while messages.len() < 2 {
        for result in set.select().unwrap() {
            match result {
                OsIpcSelectionResult::DataReceived(from, message) => {
                    assert_eq!(from, id);
                    messages.push(message);
                },
                OsIpcSelectionResult::ChannelClosed(_) => panic!("the receiver was closed"),
            }
        }
    }
    assert_eq!(messages[1].data, b"next");
    assert!(messages.remove(0).to::<()>().is_err());
}

#[test]
fn a_receiver_that_cannot_be_read_leaves_the_set_alone() {
    let listening = unsafe { libc::socket(libc::AF_UNIX, SOCK_SEQPACKET | SOCK_FLAGS, 0) };
    let directory = tempfile::tempdir().unwrap();
    let path = CString::new(directory.path().join("socket").to_str().unwrap()).unwrap();
    unsafe {
        let (address, length) = new_sockaddr_un(path.as_ptr());
        let address = &address as *const _ as *const sockaddr;
        assert_eq!(libc::bind(listening, address, length as socklen_t), 0);
        assert_eq!(libc::listen(listening, 1), 0);
    }
    let (sender, receiver) = channel().unwrap();
    let mut set = OsIpcReceiverSet::new().unwrap();
    let hostile = set.add(OsIpcReceiver::from_fd(listening)).unwrap();
    let honest = set.add(receiver).unwrap();
    // A connection that waits makes the listening socket readable.
    let _client = OsIpcSender::connect(path.to_str().unwrap().to_owned()).unwrap();
    sender.send(b"still here", vec![], vec![]).unwrap();

    let (mut closed, mut received) = (false, false);
    while !(closed && received) {
        for result in set.select().unwrap() {
            match result {
                OsIpcSelectionResult::ChannelClosed(id) => {
                    assert_eq!(id, hostile);
                    closed = true;
                },
                OsIpcSelectionResult::DataReceived(id, message) => {
                    assert_eq!(id, honest);
                    assert_eq!(message.data, b"still here");
                    received = true;
                },
            }
        }
    }
}

/// A set refuses a regular file (`epoll` cannot wait for it), and the router ends if a set refuses
/// a receiver. No message brings one: only a socket arrives as a channel (topic
/// `receiver-refused`).
#[test]
fn a_file_does_not_arrive_as_a_receiver() {
    let file = memfd(0, 0, 0);
    let mut set = OsIpcReceiverSet::new().unwrap();
    let copy = file.try_clone().unwrap().into_raw_fd();
    assert!(set.add(OsIpcReceiver::from_fd(copy)).is_err());

    let (sender, receiver) = channel().unwrap();
    send_first(&sender, 1, &[0], &[file.as_raw_fd()]);
    let message = receiver.recv().unwrap();
    assert!(message.os_ipc_channels.is_empty());
    assert!(message.to::<IpcReceiver<String>>().is_err());
}

#[test]
fn a_long_message_that_nobody_takes_fails_its_send() {
    let (sender, receiver) = channel().unwrap();
    let (done, sent) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let message = vec![0; 8 * OsIpcSender::get_max_fragment_size()];
        done.send(sender.send(&message, vec![], vec![]).is_err())
    });
    // The first fragment is queued and the sender waits for someone to read the rest.
    std::thread::sleep(Duration::from_millis(100));
    drop(receiver);
    assert_eq!(sent.recv_timeout(Duration::from_secs(30)), Ok(true));
}

const SO_PASSPIDFD: c_int = 76;

#[test]
fn a_cut_that_drops_the_kernels_own_message_is_the_senders() {
    for count in [59, 60] {
        let (sender, receiver) = channel().unwrap();
        let on: c_int = 1;
        let set = unsafe {
            libc::setsockopt(
                receiver.fd.get(),
                SOL_SOCKET,
                SO_PASSPIDFD,
                &on as *const c_int as *const c_void,
                mem::size_of::<c_int>() as socklen_t,
            )
        };
        if set != 0 {
            // Linux before 6.5.
            return;
        }
        let region = sealed(4096, GOOD);
        send_first(&sender, 0, b"", &vec![region.as_raw_fd(); count]);
        assert_refused(&sender, &receiver, "a cut after many descriptors");
    }
}

/// A socket whose next read fails with `ENOBUFS`: a netlink socket that has been asked for
/// more answers than it holds. Any process can make one.
fn overrun_socket() -> OwnedFd {
    let socket = unsafe {
        let fd = libc::socket(
            libc::AF_NETLINK,
            libc::SOCK_RAW | libc::SOCK_CLOEXEC,
            libc::NETLINK_ROUTE,
        );
        assert!(fd >= 0, "{}", UnixError::last());
        OwnedFd::from_raw_fd(fd)
    };
    // Port 0 and no group: the kernel gives the socket a port, and as a destination it is
    // the kernel.
    let mut address: libc::sockaddr_nl = unsafe { mem::zeroed() };
    address.nl_family = libc::AF_NETLINK as libc::sa_family_t;
    let address = &address as *const libc::sockaddr_nl as *const sockaddr;
    let length = mem::size_of::<libc::sockaddr_nl>() as socklen_t;
    let none: c_int = 0;
    let request = libc::nlmsghdr {
        nlmsg_len: mem::size_of::<libc::nlmsghdr>() as u32,
        nlmsg_type: libc::NLMSG_NOOP as u16,
        nlmsg_flags: (libc::NLM_F_REQUEST | libc::NLM_F_ACK) as u16,
        nlmsg_seq: 0,
        nlmsg_pid: 0,
    };
    unsafe {
        assert_eq!(
            libc::setsockopt(
                socket.as_raw_fd(),
                SOL_SOCKET,
                libc::SO_RCVBUF,
                &none as *const c_int as *const c_void,
                mem::size_of::<c_int>() as socklen_t,
            ),
            0
        );
        assert_eq!(libc::bind(socket.as_raw_fd(), address, length), 0);
        // Each is answered, and no answer is read.
        for _ in 0..64 {
            let sent = libc::sendto(
                socket.as_raw_fd(),
                &request as *const libc::nlmsghdr as *const c_void,
                mem::size_of::<libc::nlmsghdr>(),
                0,
                address,
                length,
            );
            assert_eq!(sent, mem::size_of::<libc::nlmsghdr>() as isize);
        }
    }
    socket
}

#[test]
fn a_rest_channel_whose_read_fails_for_no_room_is_the_senders() {
    let (sender, receiver) = channel().unwrap();
    send_first(&sender, 100, b"", &[overrun_socket().as_raw_fd()]);
    assert_refused(&sender, &receiver, "a channel that says it has no room");

    let mut set = OsIpcReceiverSet::new().unwrap();
    set.add(receiver).unwrap();
    send_first(&sender, 100, b"", &[overrun_socket().as_raw_fd()]);
    let message = loop {
        if let Some(result) = set.select().unwrap().pop() {
            match result {
                OsIpcSelectionResult::DataReceived(_, message) => break message,
                OsIpcSelectionResult::ChannelClosed(_) => panic!("the receiver was closed"),
            }
        }
    };
    assert!(message.to::<()>().is_err_and(|e| !e.is_receivers_fault()));
}

/// Set in the process that the test below starts for itself: it limits its address space.
const ALONE: &str = "PRECK_TEST_ADDRESS_SPACE";

/// Give this process `more` bytes of address space beyond what it has.
fn leave_address_space(more: u64) {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let used: u64 = status
        .lines()
        .find_map(|line| line.strip_prefix("VmSize:"))
        .and_then(|size| size.trim().strip_suffix(" kB")?.parse().ok())
        .unwrap();
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    unsafe {
        assert_eq!(libc::getrlimit(libc::RLIMIT_AS, &mut limit), 0);
        limit.rlim_cur = (used * 1024 + more) as libc::rlim_t;
        assert_eq!(libc::setrlimit(libc::RLIMIT_AS, &limit), 0);
    }
}

#[test]
fn a_receiver_read_by_itself_needs_memory_only_for_what_arrives() {
    if std::env::var_os(ALONE).is_none() {
        let (_, module) = module_path!().split_once("::").unwrap();
        let name = "a_receiver_read_by_itself_needs_memory_only_for_what_arrives";
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([&format!("{module}::{name}"), "--exact", "--nocapture"])
            .env(ALONE, "1")
            .output()
            .unwrap();
        let printed = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && printed.contains("1 passed"),
            "{printed}{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    let (sender, receiver) = channel().unwrap();
    // Much is stated and little sent.
    {
        let (rest_sender, rest_receiver) = channel().unwrap();
        send_first(
            &sender,
            MAX_MESSAGE_LEN,
            b"first",
            &[rest_receiver.fd.get()],
        );
        send_packet(&rest_sender, &[0; 1024], &[]);
    }
    // Much is sent in full. The sender has its data and its thread before the limit.
    let data = vec![7u8; 200 << 20];
    let (go, gone) = std::sync::mpsc::channel();
    let to = sender.clone();
    let (ready, running) = std::sync::mpsc::channel();
    let send = std::thread::spawn(move || {
        ready.send(()).unwrap();
        gone.recv().unwrap();
        to.send(&data, vec![], vec![]).is_err()
    });
    // A thread needs address space to start.
    running.recv().unwrap();

    leave_address_space(64 << 20);
    let message = receiver.recv().unwrap();
    assert!(message.to::<()>().is_err_and(|e| !e.is_receivers_fault()));
    go.send(()).unwrap();
    let message = receiver.recv().unwrap();
    assert!(message.to::<()>().is_err_and(|e| e.is_receivers_fault()));
    assert!(send.join().unwrap());
}

/// The descriptors of this process that stand for this process: what `SO_PASSPIDFD` gives.
fn descriptors_of_this_process() -> usize {
    let own = format!("Pid:\t{}\n", std::process::id());
    std::fs::read_dir("/proc/self/fdinfo")
        .unwrap()
        .filter_map(|entry| std::fs::read_to_string(entry.ok()?.path()).ok())
        .filter(|info| info.contains(&own))
        .count()
}

#[test]
fn control_data_that_is_not_descriptors_is_not_taken_for_them() {
    let (sender, receiver) = channel().unwrap();
    let on: c_int = 1;
    let set = |option| unsafe {
        libc::setsockopt(
            receiver.fd.get(),
            SOL_SOCKET,
            option,
            &on as *const c_int as *const c_void,
            mem::size_of::<c_int>() as socklen_t,
        )
    };
    // As a sender that makes a channel and gives away its receiving end can.
    assert_eq!(set(libc::SO_PASSCRED), 0);
    // Linux 6.5 and later.
    set(SO_PASSPIDFD);

    let region = OsIpcSharedMemory::from_bytes(b"region");
    sender.send(b"data", vec![], vec![region]).unwrap();
    let message = receiver.recv().unwrap();
    assert_eq!(message.data, b"data");
    assert_eq!(message.os_ipc_shared_memory_regions.len(), 1);
    assert_eq!(&message.os_ipc_shared_memory_regions[0][..], b"region");
    assert_eq!(descriptors_of_this_process(), 0);
}

/// A packet with no bytes reads as the end of the channel. What came with it is closed: a pipe
/// whose writing end only the packet still holds ends. `before` empty packets with nothing in
/// them go first, so that the read that finds the descriptors is the first or the second one.
#[test]
fn what_comes_with_an_empty_packet_is_closed() {
    for before in [0, 1] {
        let (sender, receiver) = channel().unwrap();
        let mut ends = [0; 2];
        assert_eq!(
            unsafe { libc::pipe2(ends.as_mut_ptr(), libc::O_CLOEXEC | libc::O_NONBLOCK) },
            0,
            "{}",
            UnixError::last()
        );
        let [read, write] = ends.map(|fd| unsafe { OwnedFd::from_raw_fd(fd) });
        for _ in 0..before {
            send_packet(&sender, &[], &[]);
        }
        send_packet(&sender, &[], &[write.as_raw_fd(); 3]);
        drop(write);
        assert!(matches!(receiver.recv(), Err(UnixError::ChannelClosed)));
        let mut byte = 0u8;
        let got = unsafe { libc::read(read.as_raw_fd(), (&mut byte as *mut u8).cast(), 1) };
        assert_eq!(got, 0, "{before} before: a copy of the writing end is still open");
    }
}
