// Copyright 2015 The Servo Project Developers. See the COPYRIGHT
// file at the top-level directory of this distribution.
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.
//
// Changed in the fork Preckster/ipc-channel: see PRECK.md, topics `no-panic-without-descriptors`,
// `receiver-refused`, `unfinished-message` and `callback-panic`.

//! Routers allow converting IPC channels to crossbeam channels.
//! The [RouterProxy] provides various methods to register
//! `IpcReceiver<T>`s. The router will then either call the appropriate callback or route the
//! message to a crossbeam `Sender<T>` or `Receiver<T>`. You should use the global `ROUTER` to
//! access the `RouterProxy` methods (via `ROUTER`'s `Deref` for `RouterProxy`.
//!
//! A callback that panics does not end the router. The router catches the panic, says so on
//! standard error (for its first 10 panics), drops that route's callback and never calls it again; the other routes go on.
//! The route's receiver stays open, and what arrives on it is dropped unread. With
//! `PRECK_IPC_ROUTER_PANIC=abort` in the environment when a router is made, the process is
//! ended instead, after the same line, so that a test run cannot pass over the fault. A program
//! built with `panic = "abort"` ends at the panic itself, and nothing is caught.

use std::any::Any;
use std::collections::HashMap;
use std::io::{self, Write};
use std::panic::{self, AssertUnwindSafe};
use std::sync::{LazyLock, Mutex};
use std::thread::{self, JoinHandle};

use crate::error::SerDeError;
use crate::ipc::OpaqueIpcReceiver;
use crate::ipc::{
    self, Group, IpcMessage, IpcReceiver, IpcReceiverSet, IpcSelectionResult, IpcSender,
};
use crossbeam_channel::{self, Receiver, Sender};
use serde_core::{Deserialize, Serialize};

/// A router writes a line for so many panics of callbacks, and no more.
const MOST_PANIC_LINES: usize = 10;
/// A router writes a line for so many routes that could not be added, and no more.
const MOST_REFUSED_LINES: usize = 10;
/// How many characters of what a panic said the line holds.
const MOST_PANIC_CHARS: usize = 256;

/// Global object wrapping a `RouterProxy`.
/// Add routes ([add_typed_route](RouterProxy::add_typed_route)), or convert `IpcReceiver<T>`
/// to crossbeam channels (e.g. [route_ipc_receiver_to_new_crossbeam_receiver](RouterProxy::route_ipc_receiver_to_new_crossbeam_receiver))
pub static ROUTER: LazyLock<RouterProxy> = LazyLock::new(RouterProxy::new);

/// A `RouterProxy` provides methods for talking to the router. Calling
/// [new](RouterProxy::new) automatically spins up a router thread which
/// waits for events on its registered `IpcReceiver<T>`s. The `RouterProxy`'s
/// methods communicate with the running router thread to register new
/// `IpcReceiver<T>`'s
pub struct RouterProxy {
    comm: Mutex<RouterProxyComm>,
}

impl Drop for RouterProxy {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[allow(clippy::new_without_default)]
impl RouterProxy {
    pub fn new() -> RouterProxy {
        RouterProxy::try_new().expect("Failed to start a router")
    }

    /// Like [new](RouterProxy::new), but an error, and not a panic, if the router cannot be
    /// made: a process at its limit on open descriptors.
    pub fn try_new() -> io::Result<RouterProxy> {
        let abort_at_panic =
            std::env::var_os("PRECK_IPC_ROUTER_PANIC").is_some_and(|value| value == "abort");
        RouterProxy::start(abort_at_panic)
    }

    fn start(abort_at_panic: bool) -> io::Result<RouterProxy> {
        // Router acts like a receiver, running in its own thread with both
        // receiver ends.
        // Router proxy takes both sending ends.
        let (msg_sender, msg_receiver) = crossbeam_channel::unbounded();
        let (wakeup_sender, wakeup_receiver) = ipc::channel()?;
        // The router is made on its own thread: on Windows it cannot be sent to another one,
        // and it has started to read on the thread that made it.
        let (ready_sender, ready_receiver) = crossbeam_channel::bounded(1);
        let handle = thread::Builder::new()
            .name("router-proxy".to_string())
            .spawn(move || match Router::new(msg_receiver, wakeup_receiver) {
                Ok(mut router) => {
                    router.abort_at_panic = abort_at_panic;
                    let _ = ready_sender.send(Ok(()));
                    router.run();
                },
                Err(error) => {
                    let _ = ready_sender.send(Err(error));
                },
            })?;
        ready_receiver.recv().map_err(io::Error::other)??;
        Ok(RouterProxy {
            comm: Mutex::new(RouterProxyComm {
                msg_sender,
                wakeup_sender,
                shutdown: false,
                handle: Some(handle),
            }),
        })
    }

    /// Add a new (receiver, callback) pair to the router, and send a wakeup message
    /// to the router.
    ///
    /// The `callback` is dropped when `receiver`'s channel disconnects.
    fn add_route(&self, receiver: OpaqueIpcReceiver, group: Group, route: Route) {
        let comm = self.comm.lock().unwrap();

        if comm.shutdown {
            return;
        }

        comm.msg_sender
            .send(RouterMsg::AddRoute(receiver, group, route))
            .unwrap();
        comm.wakeup_sender.send(()).unwrap();
    }

    /// Add a new `(receiver, callback)` pair to the router, and send a wakeup message
    /// to the router.
    ///
    /// The `callback` is dropped when `receiver`'s channel disconnects.
    pub fn add_typed_route<T>(&self, receiver: IpcReceiver<T>, callback: TypedRouterMultiHandler<T>)
    where
        T: Serialize + for<'de> Deserialize<'de> + 'static,
    {
        self.add_typed_route_in_group(receiver, Group::default(), callback);
    }

    /// Like [add_typed_route](RouterProxy::add_typed_route), with whom the receiver's
    /// unfinished messages count against (topic `unfinished-message` in PRECK.md).
    pub fn add_typed_route_in_group<T>(
        &self,
        receiver: IpcReceiver<T>,
        group: Group,
        mut callback: TypedRouterMultiHandler<T>,
    ) where
        T: Serialize + for<'de> Deserialize<'de> + 'static,
    {
        // Before passing the message on to the callback, turn it into the appropriate type
        let modified_callback = move |msg: IpcMessage| {
            let typed_message = msg.to::<T>();
            callback(typed_message)
        };

        self.add_route(
            receiver.to_opaque(),
            group,
            Route {
                message_type: std::any::type_name::<T>(),
                handler: RouterHandler::Multi(Box::new(modified_callback)),
            },
        );
    }

    /// Add a new `(receiver, callback)` pair to the router, and send a wakeup message
    /// to the router.
    pub fn add_typed_one_shot_route<T>(
        &self,
        receiver: IpcReceiver<T>,
        callback: TypedRouterOneShotHandler<T>,
    ) where
        T: Serialize + for<'de> Deserialize<'de> + 'static,
    {
        // Before passing the message on to the callback, turn it into the appropriate type
        let modified_callback = move |msg: IpcMessage| {
            let typed_message = msg.to::<T>();
            callback(typed_message)
        };

        self.add_route(
            receiver.to_opaque(),
            Group::default(),
            Route {
                message_type: std::any::type_name::<T>(),
                handler: RouterHandler::Once(Some(Box::new(modified_callback))),
            },
        );
    }

    /// Send a shutdown message to the router containing a ACK sender,
    /// send a wakeup message to the router, and block on the ACK.
    /// Calling it is idempotent,
    /// which can be useful when running a multi-process system in single-process mode.
    pub fn shutdown(&self) {
        let mut comm = self.comm.lock().unwrap();

        if comm.shutdown {
            return;
        }
        comm.shutdown = true;

        let (ack_sender, ack_receiver) = crossbeam_channel::unbounded();
        comm.wakeup_sender
            .send(())
            .map(|_| {
                comm.msg_sender
                    .send(RouterMsg::Shutdown(ack_sender))
                    .unwrap();
                ack_receiver.recv().unwrap();
            })
            .unwrap();
        comm.handle
            .take()
            .expect("Should have a join handle at shutdown")
            .join()
            .expect("Failed to join on the router proxy thread");
    }

    /// A convenience function to route an `IpcReceiver<T>` to an existing `Sender<T>`.
    pub fn route_ipc_receiver_to_crossbeam_sender<T>(
        &self,
        ipc_receiver: IpcReceiver<T>,
        crossbeam_sender: Sender<T>,
    ) where
        T: for<'de> Deserialize<'de> + Serialize + Send + 'static,
    {
        self.add_typed_route(
            ipc_receiver,
            // A message that does not read is dropped; it does not end the router, which
            // serves every other route.
            Box::new(move |message| {
                if let Ok(message) = message {
                    drop(crossbeam_sender.send(message));
                }
            }),
        )
    }

    /// A convenience function to route an `IpcReceiver<T>` to a `Receiver<T>`: the most common
    /// use of a `Router`.
    pub fn route_ipc_receiver_to_new_crossbeam_receiver<T>(
        &self,
        ipc_receiver: IpcReceiver<T>,
    ) -> Receiver<T>
    where
        T: for<'de> Deserialize<'de> + Serialize + Send + 'static,
    {
        let (crossbeam_sender, crossbeam_receiver) = crossbeam_channel::unbounded();
        self.route_ipc_receiver_to_crossbeam_sender(ipc_receiver, crossbeam_sender);
        crossbeam_receiver
    }
}

struct RouterProxyComm {
    msg_sender: Sender<RouterMsg>,
    wakeup_sender: IpcSender<()>,
    shutdown: bool,
    handle: Option<JoinHandle<()>>,
}

/// Router runs in its own thread listening for events. Adds events to its IpcReceiverSet
/// and listens for events using select().
struct Router {
    /// Get messages from RouterProxy.
    msg_receiver: Receiver<RouterMsg>,
    /// The ID/index of the special channel we use to identify messages from msg_receiver.
    msg_wakeup_id: u64,
    /// Set of all receivers which have been registered for us to select on.
    ipc_receiver_set: IpcReceiverSet,
    /// Maps ids to their handler functions.
    handlers: HashMap<u64, Route>,
    /// End the process at a callback's panic, after the line about it (for test runs).
    abort_at_panic: bool,
    /// How many lines about panics have been written.
    panic_lines: usize,
    /// How many lines about routes that could not be added have been written.
    refused_lines: usize,
}

impl Router {
    fn new(
        msg_receiver: Receiver<RouterMsg>,
        wakeup_receiver: IpcReceiver<()>,
    ) -> io::Result<Router> {
        let mut ipc_receiver_set = IpcReceiverSet::new()?;
        let msg_wakeup_id = ipc_receiver_set.add_own(wakeup_receiver)?;
        Ok(Router {
            msg_receiver,
            msg_wakeup_id,
            ipc_receiver_set,
            handlers: HashMap::new(),
            abort_at_panic: false,
            panic_lines: 0,
            refused_lines: 0,
        })
    }

    /// Continuously loop waiting for wakeup signals from router proxy.
    /// Iterate over events either:
    /// 1) If a message comes in from our special `wakeup_receiver` (identified through
    ///    msg_wakeup_id. Read message from `msg_receiver` and add a new receiver
    ///    to our receiver set.
    /// 2) Call appropriate handler based on message id.
    /// 3) Remove handler once channel closes.
    fn run(&mut self) {
        'select: loop {
            // Wait for events to come from our select() new channels are added to
            // our ReceiverSet below.
            let results = match self.ipc_receiver_set.select() {
                Ok(results) => results,
                Err(_) => break 'select,
            };

            // Iterate over numerous events that were ready at this time.
            for result in results.into_iter() {
                match result {
                    // Message came from the RouterProxy. Listen on our `msg_receiver`
                    // channel.
                    IpcSelectionResult::MessageReceived(id, _) if id == self.msg_wakeup_id => {
                        match self.msg_receiver.recv().unwrap() {
                            RouterMsg::AddRoute(receiver, group, route) => {
                                match self.ipc_receiver_set.add_opaque_in_group(receiver, group) {
                                    Ok(id) => {
                                        self.handlers.insert(id, route);
                                    },
                                    Err(error) => self.refuse(route, error),
                                }
                            },
                            RouterMsg::Shutdown(sender) => {
                                sender
                                    .send(())
                                    .expect("Failed to send comfirmation of shutdown.");
                                break 'select;
                            },
                        }
                    },
                    // Event from one of our registered receivers, call callback.
                    IpcSelectionResult::MessageReceived(id, message) => {
                        self.call(id, message);
                    },
                    IpcSelectionResult::ChannelClosed(id) if id == self.msg_wakeup_id => {
                        panic!("the router's wake-up channel cannot be read; every route has ended")
                    },
                    IpcSelectionResult::ChannelClosed(id) => {
                        let route = self.handlers.remove(&id).unwrap();
                        // Dropping the callback runs the drop of what it holds.
                        self.catch(route.message_type, move || drop(route.handler));
                    },
                }
            }
        }
        // Dropped one by one here, and not with the router, so that a panic is caught.
        for (_, route) in std::mem::take(&mut self.handlers) {
            self.catch(route.message_type, move || drop(route.handler));
        }
    }

    /// The set did not take the receiver of `route`, and has closed it (Unix: the process has
    /// no watch left, for one). That is the end of this route alone: its callback is dropped,
    /// which its owner sees as at the end of a channel, and a sender gets an error.
    fn refuse(&mut self, route: Route, error: io::Error) {
        if self.refused_lines < MOST_REFUSED_LINES {
            self.refused_lines += 1;
            // Not `eprintln!`, which panics if standard error cannot be written.
            let _ = writeln!(
                io::stderr(),
                "ipc-channel router: a route for {} cannot be added: {error}. Its callback is \
                 dropped and the other routes go on.",
                route.message_type
            );
        }
        self.catch(route.message_type, move || drop(route.handler));
    }

    /// Call the callback of route `id`. If it panics, it is dropped and never called again.
    fn call(&mut self, id: u64, message: IpcMessage) {
        let route = self.handlers.get_mut(&id).unwrap();
        let message_type = route.message_type;
        // Nothing of the router's own is in reach of the callback, and a callback that
        // panicked is not called again. What it shares with others is for its owner to check.
        let called = panic::catch_unwind(AssertUnwindSafe(|| match &mut route.handler {
            RouterHandler::Once(handler) => {
                if let Some(handler) = handler.take() {
                    (handler)(message);
                }
            },
            RouterHandler::Multi(handler) => (handler)(message),
            // The message is dropped unread.
            RouterHandler::Panicked => {},
        }));
        if let Err(panic) = called {
            let handler = std::mem::replace(&mut route.handler, RouterHandler::Panicked);
            self.report_panic(message_type, panic);
            self.catch(message_type, move || drop(handler));
        }
    }

    /// Run `run`, a part of the callback of a route for `message_type`, and catch its panic.
    fn catch(&mut self, message_type: &str, run: impl FnOnce()) {
        if let Err(panic) = panic::catch_unwind(AssertUnwindSafe(run)) {
            self.report_panic(message_type, panic);
        }
    }

    /// Say that a callback panicked, and let go of what the panic carries.
    fn report_panic(&mut self, message_type: &str, panic: Box<dyn Any + Send>) {
        if self.panic_lines < MOST_PANIC_LINES {
            self.panic_lines += 1;
            let said = panic
                .downcast_ref::<&str>()
                .copied()
                .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
                .unwrap_or("no message");
            let said = said
                .char_indices()
                .nth(MOST_PANIC_CHARS)
                .map_or(said, |(end, _)| &said[..end]);
            // Not `eprintln!`, which panics if standard error cannot be written.
            let _ = writeln!(
                io::stderr(),
                "ipc-channel router: the callback of a route for {message_type} panicked: {said}. \
                 The callback is dropped and the other routes go on."
            );
        }
        if self.abort_at_panic {
            std::process::abort();
        }
        // The drop of what a panic carries can panic too. What that second panic carries is
        // never dropped, so that this ends here.
        if let Err(again) = panic::catch_unwind(AssertUnwindSafe(move || drop(panic))) {
            std::mem::forget(again);
        }
    }
}

enum RouterMsg {
    /// Register the receiver OpaqueIpcReceiver for listening for events on.
    /// When a message comes from this receiver, call RouterHandler.
    AddRoute(OpaqueIpcReceiver, Group, Route),
    /// Shutdown the router, providing a sender to send an acknowledgement.
    Shutdown(Sender<()>),
}

/// Function to call when a new event is received from the corresponding receiver.
pub type RouterMultiHandler = Box<dyn FnMut(IpcMessage) + Send>;

/// Function to call the first time that a message is received from the corresponding receiver.
pub type RouterOneShotHandler = Box<dyn FnOnce(IpcMessage) + Send>;

struct Route {
    /// For the line about a panic: it tells the routes apart.
    message_type: &'static str,
    handler: RouterHandler,
}

enum RouterHandler {
    Once(Option<RouterOneShotHandler>),
    Multi(RouterMultiHandler),
    /// The callback panicked. The receiver stays in the set, which cannot let go of one.
    Panicked,
}

/// Like [RouterMultiHandler] but includes the type that will be passed to the callback
pub type TypedRouterMultiHandler<T> = Box<dyn FnMut(Result<T, SerDeError>) + Send>;

/// Like [RouterOneShotHandler] but includes the type that will be passed to the callback
pub type TypedRouterOneShotHandler<T> = Box<dyn FnOnce(Result<T, SerDeError>) + Send>;

#[cfg(test)]
#[path = "router_tests.rs"]
mod tests;
