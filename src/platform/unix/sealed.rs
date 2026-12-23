//! Shared memory that its receiver can read without trusting its sender.
//!
//! A region is a memory file whose size is sealed. A process that cuts such a file while
//! another reads it ends the reader with `SIGBUS`, so a receiver maps only a file that
//! cannot be cut any more. Seals cannot be removed, so the check cannot be raced.

use libc::c_int;
use std::ffi::CStr;
use std::io;
use std::mem;

/// What a region that arrives must carry. `F_SEAL_SEAL` too: a holder of the file could
/// otherwise add `F_SEAL_FUTURE_WRITE` later, and the next writable mapping of the region
/// (a clone, which every forwarding makes) would fail. `F_SEAL_WRITE` stays off: regions
/// are written to after they are made.
const SEALS: c_int = libc::F_SEAL_SEAL | libc::F_SEAL_SHRINK | libc::F_SEAL_GROW;

/// A new memory file that takes seals.
pub(super) fn create(name: &CStr) -> c_int {
    let flags = libc::MFD_CLOEXEC | libc::MFD_ALLOW_SEALING;
    #[cfg(target_os = "linux")]
    unsafe {
        // Not executable as a program. Linux before 6.3 does not know the flag.
        let fd = libc::memfd_create(name.as_ptr(), flags | libc::MFD_NOEXEC_SEAL);
        if fd >= 0 || io::Error::last_os_error().raw_os_error() != Some(libc::EINVAL) {
            return fd;
        }
    }
    unsafe { libc::memfd_create(name.as_ptr(), flags) }
}

/// Fix the size of a file made by [`create`], once it has it.
pub(super) fn seal(fd: c_int) -> io::Result<()> {
    if unsafe { libc::fcntl(fd, libc::F_ADD_SEALS, SEALS) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// The size of the region that arrived as `fd`, or `None` if it may change, or if `fd` is
/// not a memory file at all.
pub(super) fn size_of_received(fd: c_int) -> Option<usize> {
    unsafe {
        let seals = libc::fcntl(fd, libc::F_GET_SEALS);
        if seals < 0 || seals & SEALS != SEALS {
            return None;
        }
        // A memory file of huge pages takes the seals too, but a hole punched into it can
        // end a reader with `SIGBUS` when no huge page is free.
        #[cfg(target_os = "linux")]
        {
            let mut fs = mem::MaybeUninit::<libc::statfs>::uninit();
            if libc::fstatfs(fd, fs.as_mut_ptr()) != 0
                || fs.assume_init().f_type as u32 != libc::TMPFS_MAGIC as u32
            {
                return None;
            }
        }
        let mut st = mem::MaybeUninit::<libc::stat>::uninit();
        if libc::fstat(fd, st.as_mut_ptr()) != 0 {
            return None;
        }
        usize::try_from(st.assume_init().st_size).ok()
    }
}
