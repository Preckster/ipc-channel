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
