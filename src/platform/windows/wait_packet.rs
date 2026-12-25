// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! How a set of receivers hears that one of its reads has ended (topic `read-no-packet`).
//!
//! No read of this library queues anything to a completion port by itself. A read in a set has
//! an event, like every read, and a wait completion packet of the process's own: Windows queues
//! it to the set's port when the event is set. So what a set is told depends on nothing that
//! belongs to the pipe's end, which other processes may share. The packets of one port are
//! queued in the order in which the events were set.

use std::ffi::c_void;

use windows::core::Error as WinError;
use windows::Win32::Foundation::{HANDLE, NTSTATUS};
use windows::Win32::System::IO::OVERLAPPED;

use super::WinHandle;

const GENERIC_ALL: u32 = 0x1000_0000;

#[link(name = "ntdll", kind = "raw-dylib")]
extern "system" {
    fn NtCreateWaitCompletionPacket(
        packet: *mut HANDLE,
        access: u32,
        attributes: *const c_void,
    ) -> NTSTATUS;

    fn NtAssociateWaitCompletionPacket(
        packet: HANDLE,
        port: HANDLE,
        target: HANDLE,
        key: usize,
        overlapped: *const OVERLAPPED,
        status: NTSTATUS,
        information: usize,
        already_signaled: *mut u8,
    ) -> NTSTATUS;

    fn NtCancelWaitCompletionPacket(packet: HANDLE, remove_signaled: u8) -> NTSTATUS;
}

/// The completion port of a set, which outlives the reads of its receivers.
#[derive(Clone, Copy, Debug)]
pub(super) struct SetPort(pub(super) HANDLE);

// A handle of a port can be used from any thread.
unsafe impl Send for SetPort {}

/// A wait for one event. Dropping it ends the wait; a packet that is queued already stays.
#[derive(Debug)]
pub(super) struct WaitPacket(WinHandle);

impl WaitPacket {
    /// Have a packet with `key` and the number `read` queued to `port` when `event` is set.
    /// Windows looks at neither: the packet only carries them, `read` in the place of the
    /// address of an `OVERLAPPED`.
    pub(super) fn new(
        port: SetPort,
        event: HANDLE,
        key: usize,
        read: usize,
    ) -> Result<WaitPacket, WinError> {
        let mut handle = HANDLE::default();
        unsafe { NtCreateWaitCompletionPacket(&mut handle, GENERIC_ALL, std::ptr::null()) }.ok()?;
        let packet = WaitPacket(WinHandle::new(handle));
        unsafe {
            NtAssociateWaitCompletionPacket(
                handle,
                port.0,
                event,
                key,
                read as *const OVERLAPPED,
                NTSTATUS(0),
                0,
                std::ptr::null_mut(),
            )
        }
        .ok()?;
        Ok(packet)
    }
}

impl Drop for WaitPacket {
    fn drop(&mut self) {
        // It fails only for a wait that is over, which is as good.
        let _ = unsafe { NtCancelWaitCompletionPacket(self.0.as_raw(), 0) };
    }
}
