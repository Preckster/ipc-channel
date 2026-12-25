// Changed in the fork Preckster/ipc-channel: see PRECK.md, topic `unreadable-cause`.

use std::fmt::Display;
use std::io;

use thiserror::Error;

/// What [`SerDeError`] says of a message that the receiving process could not take for a cause
/// of its own. A program that keeps only the text of an error can compare it with this.
pub const RECEIVERS_FAULT: &str = "The receiving process could not take the message";

#[derive(Debug, Error)]
/// An error that occurs for serialization or deserialization
pub struct SerDeError(
    #[source] pub(crate) postcard::Error,
    /// Whether the receiving process is the cause, see [`SerDeError::is_receivers_fault`].
    pub(crate) bool,
);

impl SerDeError {
    /// Whether the message could not be taken because of the process that receives it: it is at
    /// its limit on open descriptors, or has no memory to map a region, to hold the message or
    /// to watch its channel. The sender did nothing wrong. `false` for everything else.
    pub fn is_receivers_fault(&self) -> bool {
        self.1
    }
}

impl From<postcard::Error> for SerDeError {
    fn from(error: postcard::Error) -> Self {
        Self(error, false)
    }
}

impl Display for SerDeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.1 {
            return f.write_str(RECEIVERS_FAULT);
        }
        write!(f, "Serialization/Deserialization error")
    }
}

#[derive(Debug, Error)]
pub enum IpcError {
    #[error("Error in decoding or encoding: {0}.")]
    SerializationError(#[from] SerDeError),
    #[error("Error in IO: {0}.")]
    Io(#[from] io::Error),
    /// Disconnected is returned when receiving from a channel if
    /// all senders for the channel have been dropped and no messages
    /// remain to be received.
    #[error("Ipc Disconnected.")]
    Disconnected,
}

#[derive(Debug, Error)]
pub enum TryRecvError {
    #[error("IPC error {0}.")]
    IpcError(#[from] IpcError),
    #[error("Channel empty.")]
    Empty,
}

/// TrySelectError is returned by non-blocking variants of IpcReceiverSet::select.
#[derive(Debug, Error)]
pub enum TrySelectError {
    #[error("Error in IO: {0}.")]
    IoError(#[from] io::Error),
    #[error("No messages were received and no disconnections occurred.")]
    Empty,
}
