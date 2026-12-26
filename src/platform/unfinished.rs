// Copyright (c) Preck.Dev
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! The messages that a receiver set has begun to read and has not finished: whose they count as,
//! how many there may be, and how long one may stand still. Topic `unfinished-message`.

/// Whom the unfinished messages of a receiver count against, for example one process that sends.
///
/// The bounds hold for each group, so that one group cannot push out the messages of another.
/// Receivers that are added without a group share [`Group::default`].
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub struct Group {
    id: u64,
}

impl Group {
    /// The group with this number. 0 is the group of the receivers that are added without one.
    pub const fn new(id: u64) -> Group {
        Group { id }
    }

    /// The number of the group.
    pub const fn id(&self) -> u64 {
        self.id
    }
}

#[cfg(all(
    not(feature = "force-inprocess"),
    any(
        target_os = "linux",
        target_os = "openbsd",
        target_os = "freebsd",
        target_os = "illumos",
        target_os = "windows",
    )
))]
pub(crate) use self::bounds::*;

#[cfg(all(
    not(feature = "force-inprocess"),
    any(
        target_os = "linux",
        target_os = "openbsd",
        target_os = "freebsd",
        target_os = "illumos",
        target_os = "windows",
    )
))]
mod bounds {
    use super::Group;
    use crate::platform::limits::MAX_MESSAGE_LEN;
    use std::time::{Duration, Instant};

    /// The most unfinished messages of one group. A set does not drop one to keep this: it
    /// reads none of the group's other channels meanwhile.
    pub(crate) const MOST_OF_A_GROUP: usize = 8;

    /// The most descriptors that the unfinished messages of one group may hold (Unix).
    pub(crate) const MOST_DESCRIPTORS_OF_A_GROUP: usize = 128;

    /// The most bytes that the unfinished messages of one group may have received.
    pub(crate) const MOST_BYTES_OF_A_GROUP: usize = MAX_MESSAGE_LEN;

    /// The most unfinished messages of one set.
    pub(crate) const MOST_IN_A_SET: usize = 64;

    /// The most reads of one unfinished message between two waits of a set, however many
    /// channels and messages the set takes meanwhile. A sender whose `send` has returned has
    /// left no more than one buffer to read, which needs fewer.
    pub(crate) const MOST_READS_IN_A_PASS: usize = 512;

    /// How long an unfinished message may stand still, unless `PRECK_IPC_STALL_SECS` says
    /// otherwise.
    const STALL: Duration = Duration::from_secs(30);

    /// What a sender still gets when its message has stood still for the limit: the set may
    /// have been asleep with the machine, or busy, and the sender not have run since.
    pub(crate) const LAST_CALL: Duration = Duration::from_secs(1);

    /// The variable that sets the limit, in seconds; 0 means that there is none.
    const STALL_VARIABLE: &str = "PRECK_IPC_STALL_SECS";

    pub(crate) fn stall_limit() -> Option<Duration> {
        stall_limit_from(std::env::var(STALL_VARIABLE).ok().as_deref())
    }

    fn stall_limit_from(value: Option<&str>) -> Option<Duration> {
        match value.map(str::parse::<u64>) {
            Some(Ok(0)) => None,
            Some(Ok(seconds)) => Some(Duration::from_secs(seconds)),
            _ => Some(STALL),
        }
    }

    /// What the set knows of one unfinished message.
    #[derive(Debug)]
    pub(crate) struct Stall {
        pub(crate) group: Group,
        /// The descriptors that the message holds while it waits.
        pub(crate) descriptors: usize,
        /// The bytes of it that have arrived.
        pub(crate) bytes: usize,
        /// When the last of them arrived.
        progress: Instant,
        /// When the last call was made, if the message has stood still for the limit.
        last_call: Option<Instant>,
    }

    impl Stall {
        pub(crate) fn new(group: Group, descriptors: usize, bytes: usize) -> Stall {
            Stall {
                group,
                descriptors,
                bytes,
                progress: Instant::now(),
                last_call: None,
            }
        }

        /// Count the message as `time` younger than it is, so that a test can say which of its
        /// messages stands still, however long it took to set them up.
        #[cfg(all(test, target_os = "windows"))]
        pub(crate) fn make_younger(&mut self, time: Duration) {
            self.progress += time;
        }

        /// The message now has `bytes` bytes.
        pub(crate) fn has(&mut self, bytes: usize) {
            if bytes > self.bytes {
                self.bytes = bytes;
                self.progress = Instant::now();
                self.last_call = None;
            }
        }

        /// Whether the message is to be dropped. Call it only after trying to read: the first
        /// call after the limit is the last call, and only one that finds nothing new a while
        /// later says yes.
        pub(crate) fn expired(&mut self, now: Instant, limit: Option<Duration>) -> bool {
            let Some(limit) = limit else {
                return false;
            };
            match self.last_call {
                Some(called) => now.saturating_duration_since(called) >= LAST_CALL,
                None => {
                    if now.saturating_duration_since(self.progress) >= limit {
                        self.last_call = Some(now);
                    }
                    false
                },
            }
        }

        /// How long the set may sleep before it has to look at this message again.
        pub(crate) fn wait(&self, now: Instant, limit: Option<Duration>) -> Option<Duration> {
            let limit = limit?;
            let until = match self.last_call {
                Some(called) => called.checked_add(LAST_CALL),
                None => self.progress.checked_add(limit),
            };
            until.map(|until| until.saturating_duration_since(now))
        }
    }

    /// One message that has to go so that the bounds hold, if they do not. `messages` names
    /// each unfinished message of a set. The number of a group's messages is not looked at
    /// here: see [`MOST_OF_A_GROUP`].
    ///
    /// A group over its bounds loses its own message that has stood still the longest. A set
    /// over its bound takes it from the group that holds the most. `most_bytes` is
    /// [`MOST_BYTES_OF_A_GROUP`], or less in a test.
    pub(crate) fn over_the_bounds<K: Copy>(
        messages: &[(K, &Stall)],
        most_bytes: usize,
    ) -> Option<K> {
        let of = |group: Group| messages.iter().filter(move |(_, m)| m.group == group);
        let longest_still = |group: Group| {
            of(group)
                .min_by_key(|(_, m)| m.progress)
                .map(|&(key, _)| key)
        };
        for (_, message) in messages {
            let group = message.group;
            if of(group).map(|(_, m)| m.descriptors).sum::<usize>() > MOST_DESCRIPTORS_OF_A_GROUP
                || of(group).map(|(_, m)| m.bytes).sum::<usize>() > most_bytes
            {
                return longest_still(group);
            }
        }
        if messages.len() <= MOST_IN_A_SET {
            return None;
        }
        let most = messages.iter().map(|(_, m)| of(m.group).count()).max()?;
        messages
            .iter()
            .filter(|(_, m)| of(m.group).count() == most)
            .min_by_key(|(_, m)| m.progress)
            .map(|&(key, _)| key)
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn the_variable_sets_the_limit() {
            assert_eq!(stall_limit_from(None), Some(STALL));
            assert_eq!(stall_limit_from(Some("0")), None);
            assert_eq!(stall_limit_from(Some("5")), Some(Duration::from_secs(5)));
            assert_eq!(stall_limit_from(Some("soon")), Some(STALL));
        }

        #[test]
        fn a_message_gets_a_last_call() {
            let limit = Some(Duration::from_secs(2));
            let mut message = Stall::new(Group::default(), 0, 10);
            let start = message.progress;
            assert!(!message.expired(start + Duration::from_secs(1), limit));
            assert_eq!(message.wait(start, limit), limit);
            // Long after the limit, the first look only makes the last call.
            let late = start + Duration::from_secs(60);
            assert!(!message.expired(late, limit));
            assert_eq!(message.wait(late, limit), Some(LAST_CALL));
            assert!(!message.expired(late + LAST_CALL / 2, limit));
            assert!(message.expired(late + LAST_CALL, limit));
            // A new byte ends the last call; the same number of bytes does not.
            message.has(10);
            assert!(message.expired(late + LAST_CALL, limit));
            message.has(11);
            assert!(!message.expired(message.progress, limit));
            assert_eq!(message.wait(message.progress, limit), limit);
            assert!(!message.expired(late + Duration::from_secs(600), None));
        }

        fn stalls(groups: &[(u64, usize)]) -> Vec<Stall> {
            let mut all = Vec::new();
            for &(group, count) in groups {
                for _ in 0..count {
                    all.push(Stall::new(Group::new(group), 1, 1));
                }
            }
            all
        }

        fn victim(all: &[Stall]) -> Option<usize> {
            over_the_bounds(
                &all.iter().enumerate().collect::<Vec<_>>(),
                MOST_BYTES_OF_A_GROUP,
            )
        }

        #[test]
        fn a_group_pushes_out_only_its_own() {
            // The honest message is the oldest of all.
            let mut all = stalls(&[(2, 1), (1, 2)]);
            all[1].descriptors = 100;
            all[2].descriptors = 29;
            assert_eq!(victim(&all), Some(1));
            all[2].descriptors = 28;
            assert_eq!(victim(&all), None);

            let mut all = stalls(&[(2, 1), (1, 2)]);
            all[1].bytes = MOST_BYTES_OF_A_GROUP;
            assert_eq!(victim(&all), Some(1));
            all[2].bytes = 0;
            assert_eq!(victim(&all), None);
        }

        #[test]
        fn a_full_set_takes_from_the_group_that_holds_the_most() {
            let mut groups = vec![(100, 1)];
            groups.extend((0..7).map(|group| (group, MOST_OF_A_GROUP)));
            groups.push((7, 7));
            let all = stalls(&groups);
            assert_eq!(all.len(), MOST_IN_A_SET);
            assert_eq!(victim(&all), None);
            let mut all = all;
            all.push(Stall::new(Group::new(101), 1, 1));
            // The oldest of a group of 8, not the older one of group 100.
            assert_eq!(victim(&all), Some(1));
        }
    }
}
