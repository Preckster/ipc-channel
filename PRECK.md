# This repository is a fork of ipc-channel

This is **not the ipc-channel project**, and it is **not affiliated with it** or
with the Servo project. It is a fork of
[`servo/ipc-channel`](https://github.com/servo/ipc-channel), kept so that the
browser in [`Preckster/project-sisu`](https://github.com/Preckster/project-sisu)
can depend on a version of `ipc-channel` that has a few changes of ours. If you
want ipc-channel, use ipc-channel: <https://crates.io/crates/ipc-channel>.

The reasons for having a fork, and how the browser depends on it, are in
decision record 0004 (`docs/decisions/0004-windows-transport.md`) in
`Preckster/project-sisu`.

## Licences

ipc-channel's licences apply here unchanged: the MIT licence or the Apache
licence, version 2.0, at your option. `LICENSE-MIT` and `LICENSE-APACHE` are
exactly as in ipc-channel. ipc-channel's authors keep the credit for their
work; the history of ipc-channel up to the commit that published version 0.23.1
is in this repository as it was.

Our own changes in this repository are offered under both of ipc-channel's
licences, like the rest. A file of ipc-channel's that we changed says so in one
line under its header, because the Apache licence asks for that; the topics
below say what was changed.

## Branches

- `preck-0.23.1` is the default branch. It starts at the commit that published
  ipc-channel 0.23.1 (`7448f0ef5cf2754043518f40eacdc9c3eb00c728`; ipc-channel has
  no tag for that version, and the crate on crates.io names this commit), with
  our commits on top.
- The branch only moves forward: no forced pushes and no deletion, so that
  every commit that the browser has pinned stays reachable.
- A new release of ipc-channel gets a new branch, for example `preck-0.23.2`,
  cut from that release's commit. Each topic that is still needed is applied to
  it again as one commit. The old branch stays.
- No branch named `main` is ever pushed here: ipc-channel's workflow is written
  for that name.

## Rules for changes

- A change reaches `preck-*` only through a pull request in this repository,
  reviewed before it is merged. The pull request says which of ipc-channel's
  own tests were run, on which systems, and with what result.
- **One topic per change.** A topic has a short name, and every commit of it
  starts its subject with that name in square brackets, for example
  `[broker-handles] Pass handles through the first process`. Every commit is
  signed off (`git commit -s`).
- `git log --oneline 7448f0e..preck-0.23.1` lists our changes, and
  `git diff 7448f0e..preck-0.23.1` is the whole difference from ipc-channel
  0.23.1.
- Edits to ipc-channel's own files are kept small: no reformatting, no
  renaming, no moving, and no marker comments other than the one line under the
  header. New code goes into new files where the change allows it.
- A commit that starts or ends a topic changes that topic's row below in the
  same commit.
- Nothing is opened, commented on or reacted to in any repository of the Servo
  project from here, and nothing is offered to it, unless the owner of this
  repository has decided so.

## Topics

States: *ours only* (nobody has been asked), *not offered*, *offered*, *taken
from upstream*, *dropped*.

| Topic | What it does | Why we need it | ipc-channel's project on the same subject | State |
| --- | --- | --- | --- | --- |
| `github` | Removes ipc-channel's `.github` directory, with its workflow. | Workflows that arrive with another project's files would run here. | None. Ours by nature. | ours only; never offered |
| `preck` | Adds this file, and a notice at the top of `README.md` that points to it. | So that nobody mistakes this repository for ipc-channel. | None. Ours by nature. | ours only; never offered |
| `lock` | Adds `Cargo.lock`, which ipc-channel does not keep (its `.gitignore` names the file, so it is added with `git add -f`). | This repository runs no checks of its own. The browser's checks run this crate's tests in a checkout of the commit that the browser pins, with `cargo test --locked`, and they must build the same crates every time. The file has no effect on a program that depends on this crate: Cargo reads the lock file of the program. | None. Ours by nature. | ours only; never offered |
| `broker-handles` | Windows only. A handle inside a message (a channel end, shared memory, the channel for a large message) travels as a **ticket**. One process, the first, keeps the handles of messages that are on their way; a child that it started asks it over a control pipe to take a handle or to hand one over, and the first process copies the handle out of or into the child. Nothing calls `OpenProcess` any more. New: `platform::broker` (`ChildLink`, `enter_child`, `is_child`, `handles_in_transit`), and `From` between `IpcSender<T>` and `OwnedHandle`, so that a child can inherit its first channel. Changed: how `src/platform/windows/mod.rs` sends and receives handles; a message whose handles cannot be had is an error and no longer a panic or a silent loss. ipc-channel's Windows tests of `recover_handles` are replaced by tests of the new code, and its test `cross_process_two_step_transfer_spawn`, which it skips on Windows, runs. Limits: two processes pass handles only if one is the first process and the other its child, or both are children of the same first process; a handle whose message is never received stays open in the first process. The other systems are untouched. | In ipc-channel 0.23.1 every process that sends or receives a handle opens another process with `PROCESS_DUP_HANDLE`, which amounts to full control of it. The browser's content processes are to run under a token that can open no process (decision record 0004 in `Preckster/project-sisu`). | Nobody there has proposed this. Searches of ipc-channel's issues and pull requests for `OpenProcess` and `PROCESS_DUP_HANDLE` on 11 December 2026 gave two open issues about the code that this topic replaces: [#425](https://github.com/servo/ipc-channel/issues/425), processes in different window sessions, and [#461](https://github.com/servo/ipc-channel/issues/461), a handle that the receiver leaks for each handle received, with the open pull request [#462](https://github.com/servo/ipc-channel/pull/462). The code that leaks, `recover_handles`, is gone here. | ours only |
| `large-send` | Windows only. A message of more than about 64 KiB travels through a channel of its own, and its `send` returns when the receiver has read it. That `send` can now be given up. While it waits, the sender asks every tenth of a second whether the channel that the message went into still has a receiving end; when that end is closed (its process has ended, or has dropped it), `send` returns the error. A process can also set a limit on that wait for a receiver that is there and does not read (`platform::broker::set_large_send_limit`; none unless it is set), after which `send` returns `ERROR_TIMEOUT`. Whenever a message of any size cannot be sent, the handles that were deposited for it are taken out of the first process's table and closed, so a channel end inside it closes. New: `src/platform/windows/large_send.rs` and its tests. Changed in ipc-channel's `src/platform/windows/mod.rs`: `send` makes the large message's channel and writes to it through the new file, and takes the handles back when a write fails; `send_raw`, which did the plain write, is no longer called and is kept, so that the edit stays small. Limits: a message that was written and is never received still leaves its handles in the table; a receiving end that is itself inside a message that nobody received looks open; a channel whose buffer is full of unread messages makes every `send` wait, as on the other systems. | With `broker-handles`, the receiving end of a large message's channel waits in the first process until the receiver asks for it. A receiver that ended first left it open there, and the thread that sent stayed in `send` for ever: a content process that was killed could stall the browser's first process (issue 243 of `Preckster/project-sisu`). ipc-channel 0.23.1 has the same fault when the channel was made by a process that outlives the receiver, because it parks that handle in the process that made the channel; it has no fault when the receiver made the channel. | Nobody there has proposed this. Searches of ipc-channel's issues and pull requests for `big data`, `send blocks`, `deadlock send` and `send hang receiver` on 11 December 2026 gave nothing about a receiver that has ended. Two issues are about a `send` that waits for a receiver that does not read, on any system: [#101](https://github.com/servo/ipc-channel/issues/101), open, and [#275](https://github.com/servo/ipc-channel/issues/275), closed. | ours only |
| `receiver-handle` | Windows only. A receiving end can be turned into an `OwnedHandle` and back (`TryFrom<IpcReceiver<T>> for OwnedHandle`, `From<OwnedHandle> for IpcReceiver<T>`), as `broker-handles` did for a sending end. So the process that starts a child can make the channel on which the child is to hear from it, and let the child inherit its receiving end. A read that waits for bytes is given up first, as when a receiving end travels in a message; a receiving end that has read bytes and not handed them on as a message cannot become a handle, which is an error, and it is closed with the error. Nothing of ipc-channel's own files changes: the code is in `src/ipc/handle.rs` and `src/platform/windows/broker.rs`, which are files of `broker-handles`, and its tests are in `src/platform/windows/tests.rs`. Limits: nothing checks that the handle is a pipe, nor that the messages are of the type that the receiver names; as with the sending end, the two processes have to agree. | A child that inherits only a sending end has to make a channel itself to be told anything, and ipc-channel makes a channel by making a pipe with a name and opening it by that name. Under the tokens that the browser's content processes are to run under, Windows refuses one or the other, so such a child could not finish its start (issue 271 of `Preckster/project-sisu`). | Nobody there has proposed this. Searches of ipc-channel's issues and pull requests for `inherit`, `OwnedHandle`, `raw handle`, `from_raw`, `AppContainer` and `restricted token` on 12 December 2026 gave nothing about a channel end made from a handle that a process inherited. ipc-channel's own way to give a child its first channel is `IpcOneShotServer`, a pipe that the child opens by its name. | ours only |
| `child-channel` | Windows only. A child asks the first process for every channel that it makes: `platform::channel()`, which is what `ipc::channel()` and the others call, and the channel for the data of a large message. The request goes over the control pipe of `broker-handles`, as a third kind of request; the first process makes the pipe, moves both of its ends into the child, and keeps neither, so the channel closes when the last holder of an end lets go, as one that the child had made would. A first process, and a program with one process, make their channels as before. Every channel is asked for, also where the child's token would allow the name, so that there is one way and it is the tested one. New: `platform::broker::channel_counts`, which says how many channels a process has made itself, has asked for, and has made for its children. Changed in ipc-channel's `src/platform/windows/mod.rs`: three lines at the head of `channel()`; the rest is in `broker.rs` and `large_send.rs`, which are files of ours, and the tests are in the new `src/platform/windows/child_channel_tests.rs`. Cost: one exchange on the control pipe for each channel that a child makes. Limits: nothing limits how many channels a child asks for, beyond 64 in one request; a one-shot server, and a control pipe for a child of its own, are still pipes that a child makes by name; a child of a child is not thought of. | ipc-channel makes a channel by making a pipe with a name and opening it by that name, in the process that asks. Under the tokens that the browser's content processes are to run under, Windows refuses one or the other, and the engine's content process makes channels from its first moments (issue 272 of `Preckster/project-sisu`). | Nobody there has proposed this. Searches of ipc-channel's issues and pull requests for `named pipe`, `CreateNamedPipe`, `sandbox`, `broker`, `pipe name` and `low integrity` on 12 December 2026 gave nothing about a process that may not make or open a pipe by name. The nearest are about the name of a one-shot server: [#333](https://github.com/servo/ipc-channel/issues/333), open, which asks for a name that the caller chooses, and the open pull request [#456](https://github.com/servo/ipc-channel/pull/456), which takes the one-shot server's socket out of the file system on Linux. | ours only |
| `receiver-set-drop` | Windows only. A read that ended just before it was to be cancelled is fetched like any other read. `CancelIoEx` answers `ERROR_NOT_FOUND` for such a read, and ipc-channel then let go of it at once, which had two effects. **A set of receivers could not be dropped while something that nobody had selected waited in it** (a message, or the end of a channel): the completion packet of the read was still queued, and the wait for the other readers fetched a packet that belonged to no reader and panicked. **`try_recv_timeout` could lose a message** that came as the time ran out: its bytes had left the pipe and were never counted in the buffer. **A receiver whose read began before it was added to a set** (a `try_recv` that found nothing leaves one) now ends that read before it joins the set, and a set reports a message that was already in the buffer of a receiver when it was added; no completion packet tells of either. Limit: a message in the buffer of a receiver that is sent to another process (`IpcSender<IpcReceiver<T>>`) is lost, as before, because only the handle travels; `OsIpcSender::send` with a raw receiver panics instead. Changed in ipc-channel's `src/platform/windows/mod.rs`: `issue_async_cancel`, `add_to_iocp`, and `OsIpcReceiverSet` with its new field `unread`. | The threads of the browser's first process that read many channels drop their sets when the browser ends, and the panic ended the program; and the gates of its content processes read with a time limit (issue 510 of `Preckster/project-sisu`). | Reported there, not mended, read on 23 December 2026: [#427](https://github.com/servo/ipc-channel/issues/427), open, a panic in the same place of the drop, whose cause is not named; [#450](https://github.com/servo/ipc-channel/issues/450), open, the lost message, with its cause. The pull request [#453](https://github.com/servo/ipc-channel/pull/453), closed and not merged, would have hidden the panic and left the reads unfinished. The change here is our own. | ours only |
