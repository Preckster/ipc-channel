//! Tests of the limit of [`crate::depth`].

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::thread;

use serde::{Deserialize, Serialize};

use crate::depth::MOST_NESTED_LEVELS;
use crate::ipc::{self, IpcMessage};

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
enum Newtype {
    End,
    Next(Box<Newtype>),
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
enum Tuple {
    End,
    Next(u8, Box<Tuple>),
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
enum Fields {
    End,
    Next { next: Box<Fields> },
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct Optional(Option<Box<Optional>>);

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct List(Vec<List>);

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct Map(BTreeMap<u8, Map>);

/// Sends `value` through a channel and reads it on a thread with the stack that Rust gives a
/// new thread, which is what the reader of a channel usually has. The reader starts first: on
/// Windows a large message is sent only as fast as it is read.
fn arrives<T>(value: T) -> bool
where
    T: for<'de> Deserialize<'de> + Serialize + Clone + PartialEq + Debug + Send + 'static,
{
    let (sender, receiver) = ipc::channel::<T>().unwrap();
    let expected = value.clone();
    let reader = thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(move || match receiver.recv() {
            Ok(read) => {
                assert_eq!(read, expected);
                true
            },
            Err(crate::IpcError::SerializationError(_)) => false,
            Err(error) => panic!("the channel failed: {error}"),
        })
        .unwrap();
    sender.send(value).unwrap();
    reader.join().unwrap()
}

fn chain<T>(links: usize, end: T, next: impl Fn(T) -> T) -> T {
    (0..links).fold(end, |inside, _| next(inside))
}

/// `links` links are the most that arrive, and one more is refused.
fn limit_is<T>(links: usize, end: fn() -> T, next: fn(T) -> T)
where
    T: for<'de> Deserialize<'de> + Serialize + Clone + PartialEq + Debug + Send + 'static,
{
    assert!(arrives(chain(links, end(), next)), "at the limit");
    assert!(!arrives(chain(links + 1, end(), next)), "above the limit");
}

#[test]
fn enum_that_holds_itself() {
    // One level for each link, and one for the end.
    limit_is(
        MOST_NESTED_LEVELS - 1,
        || Newtype::End,
        |inside| Newtype::Next(Box::new(inside)),
    );
}

#[test]
fn tuple_variant_that_holds_itself() {
    // Two levels for each link (the enum and the tuple), and one for the end.
    limit_is(
        (MOST_NESTED_LEVELS - 1) / 2,
        || Tuple::End,
        |inside| Tuple::Next(0, Box::new(inside)),
    );
}

#[test]
fn struct_variant_that_holds_itself() {
    limit_is(
        (MOST_NESTED_LEVELS - 1) / 2,
        || Fields::End,
        |inside| Fields::Next {
            next: Box::new(inside),
        },
    );
}

#[test]
fn option_that_holds_itself() {
    // A newtype and an option for each link, and the same for the end.
    limit_is(
        MOST_NESTED_LEVELS / 2 - 1,
        || Optional(None),
        |inside| Optional(Some(Box::new(inside))),
    );
}

#[test]
fn list_that_holds_itself() {
    // A newtype and a sequence for each link, and the same for the end.
    limit_is(
        MOST_NESTED_LEVELS / 2 - 1,
        || List(Vec::new()),
        |inside| List(vec![inside]),
    );
}

#[test]
fn map_that_holds_itself() {
    limit_is(
        MOST_NESTED_LEVELS / 2 - 1,
        || Map(BTreeMap::new()),
        |inside| Map(BTreeMap::from([(0, inside)])),
    );
}

#[test]
fn breadth_is_not_depth() {
    assert!(arrives(vec![Some(vec![(1u8, 2u8); 3]); 10_000]));
}

#[test]
fn far_above_the_limit_is_refused() {
    // A million links of `Newtype::Next`, each one byte, and the end.
    let mut bytes = vec![1; 1_000_000];
    bytes.push(0);
    assert!(IpcMessage::from_data(bytes).to::<Newtype>().is_err());
}

#[test]
fn a_refused_message_leaves_the_channel_readable() {
    let (sender, receiver) = ipc::channel().unwrap();
    let deep = chain(MOST_NESTED_LEVELS, Newtype::End, |inside| {
        Newtype::Next(Box::new(inside))
    });
    sender.send(deep).unwrap();
    sender.send(Newtype::End).unwrap();
    assert!(receiver.recv().is_err());
    assert_eq!(receiver.recv().unwrap(), Newtype::End);
}
