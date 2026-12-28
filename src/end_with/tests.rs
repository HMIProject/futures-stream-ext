// SPDX-FileCopyrightText: The futures-stream-ext authors
// SPDX-License-Identifier: MPL-2.0

use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    pin::pin,
    rc::Rc,
    task::Poll,
};

use futures_util::{
    Stream as _, StreamExt as _,
    stream::{self, FusedStream as _},
};

use crate::{
    DefaultItem, MakeItem, StreamExt as _,
    test_util::{assert_not_unpin, poll_next, queued_stream},
};

#[test]
fn end_with_yields_final_item_after_stream_ended() {
    let mut stream = stream::iter([1, 2]).end_with(|| 0);
    assert_eq!(stream.size_hint(), (3, Some(3)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(1)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(2)));
    assert!(!stream.is_terminated());
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(0)));
    assert_eq!(stream.size_hint(), (0, Some(0)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
    assert!(stream.is_terminated());
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
}

#[test]
fn end_with_yields_final_item_after_empty_stream() {
    let mut stream = stream::empty().end_with(|| 0);
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(0)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
}

#[test]
fn end_with_accepts_default_item() {
    let mut stream = stream::iter([1]).end_with(DefaultItem::new());
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(1)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(0)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
}

#[test]
fn end_with_creates_final_item_only_after_stream_ended() {
    let created = Rc::new(Cell::new(false));
    let mut stream = stream::iter([1]).chain(stream::pending()).end_with({
        let created = Rc::clone(&created);
        move || {
            created.set(true);
            0
        }
    });
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(1)));
    assert_eq!(poll_next(&mut stream), Poll::Pending);
    assert!(!created.get());
}

#[test]
fn end_with_accepts_streams_that_are_not_unpin() {
    let inner = stream::once(async { 1 });
    assert_not_unpin(&inner);
    let mut stream = pin!(inner.end_with(|| 0));
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(1)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(0)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
}

#[test]
fn end_with_if_nonempty_yields_final_item_after_nonempty_stream_ended() {
    let mut stream = stream::iter([1, 2]).end_with_if_nonempty(|| 0);
    assert_eq!(stream.size_hint(), (3, Some(3)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(1)));
    assert_eq!(stream.size_hint(), (2, Some(2)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(2)));
    assert_eq!(stream.size_hint(), (1, Some(1)));
    assert!(!stream.is_terminated());
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(0)));
    assert_eq!(stream.size_hint(), (0, Some(0)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
    assert!(stream.is_terminated());
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
}

#[test]
fn end_with_if_nonempty_keeps_empty_stream_empty() {
    let created = Rc::new(Cell::new(false));
    let mut stream = stream::empty().end_with_if_nonempty({
        let created = Rc::clone(&created);
        move || {
            created.set(true);
            0
        }
    });
    assert_eq!(stream.size_hint(), (0, Some(0)));
    assert!(!stream.is_terminated());
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
    assert!(stream.is_terminated());
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
    assert!(!created.get());
}

#[test]
fn end_with_if_nonempty_size_hint_of_unknown_stream() {
    let queue = Rc::new(RefCell::new(VecDeque::from([1])));
    let mut stream = queued_stream(&queue).end_with_if_nonempty(|| 0);
    assert_eq!(stream.size_hint(), (0, None));
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(1)));
    assert_eq!(stream.size_hint(), (1, None));
}

#[test]
fn end_with_if_nonempty_creates_final_item_only_after_stream_ended() {
    let created = Rc::new(Cell::new(false));
    let mut stream = stream::iter([1])
        .chain(stream::pending())
        .end_with_if_nonempty({
            let created = Rc::clone(&created);
            move || {
                created.set(true);
                0
            }
        });
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(1)));
    assert_eq!(poll_next(&mut stream), Poll::Pending);
    assert!(!created.get());
}

#[test]
fn end_with_if_nonempty_accepts_streams_that_are_not_unpin() {
    let inner = stream::once(async { 1 });
    assert_not_unpin(&inner);
    let mut stream = pin!(inner.end_with_if_nonempty(|| 0));
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(1)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(0)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
}

#[test]
fn end_with_and_default_if_empty_with_implement_debug_for_closures() {
    let debug = format!("{:?}", stream::iter([1]).end_with(|| 0));
    assert!(debug.starts_with("EndWith { stream: "), "{debug}");
    assert!(
        debug.ends_with(", mode: Always, nonempty: false, .. }"),
        "{debug}"
    );
    let debug = format!("{:?}", stream::iter([1]).end_with_if_nonempty(|| 0));
    assert!(
        debug.ends_with(", mode: IfNonempty, nonempty: false, .. }"),
        "{debug}"
    );
    let debug = format!("{:?}", stream::iter([1]).default_if_empty_with(|| 0));
    assert!(
        debug.ends_with(", mode: IfEmpty, nonempty: false, .. }"),
        "{debug}"
    );
}

#[test]
fn default_if_empty_yields_default_item_after_empty_stream() {
    let mut stream = stream::empty::<u32>().default_if_empty();
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(0)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
}

#[test]
fn default_if_empty_with_accepts_custom_make_item() {
    struct Fallback;

    impl MakeItem<u32> for Fallback {
        fn make_item(self) -> u32 {
            42
        }
    }

    let mut stream = stream::empty().default_if_empty_with(Fallback);
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(42)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
}

#[test]
fn default_if_empty_passes_through_non_empty_stream() {
    let mut stream = stream::iter([1, 2]).default_if_empty();
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(1)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(2)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
}

#[test]
fn default_if_empty_with_is_terminated_after_empty_stream_ended() {
    let mut stream = stream::empty().default_if_empty_with(|| 0);
    assert_eq!(stream.size_hint(), (1, Some(1)));
    assert!(!stream.is_terminated());
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(0)));
    assert_eq!(stream.size_hint(), (0, Some(0)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
    assert!(stream.is_terminated());
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
}

#[test]
fn default_if_empty_with_is_terminated_after_non_empty_stream_ended() {
    let mut stream = stream::iter([1, 2]).default_if_empty_with(|| 0);
    assert_eq!(stream.size_hint(), (2, Some(2)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(1)));
    assert_eq!(stream.size_hint(), (1, Some(1)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(2)));
    assert!(!stream.is_terminated());
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
    assert!(stream.is_terminated());
}

#[test]
fn default_if_empty_with_stays_pending_while_stream_is_pending() {
    let mut stream = stream::pending::<u32>().default_if_empty_with(|| 0);
    assert_eq!(poll_next(&mut stream), Poll::Pending);
}

#[test]
fn default_if_empty_with_stays_pending_after_items_while_stream_is_pending() {
    let mut stream = stream::iter([1])
        .chain(stream::pending())
        .default_if_empty_with(|| 0);
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(1)));
    assert_eq!(poll_next(&mut stream), Poll::Pending);
}

#[test]
fn end_with_should_drop_stream_before_creating_final_item() {
    let queue = Rc::new(RefCell::new(VecDeque::from([Some(1), None])));
    let mut stream = queued_stream(&queue).end_with({
        let queue = Rc::downgrade(&queue);
        move || u32::try_from(queue.strong_count()).unwrap()
    });
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(1)));
    assert_eq!(Rc::strong_count(&queue), 2);
    // The final item is the strong count, i.e. only `queue` itself remains.
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(1)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
}
