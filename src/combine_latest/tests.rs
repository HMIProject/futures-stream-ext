// SPDX-FileCopyrightText: The futures-stream-ext authors
// SPDX-License-Identifier: MPL-2.0

use std::{cell::RefCell, collections::VecDeque, num::NonZeroUsize, pin::pin, rc::Rc, task::Poll};

use futures_util::{
    Stream as _, StreamExt as _,
    stream::{self, FusedStream as _},
};

use crate::{
    StreamExt as _,
    test_util::{assert_not_unpin, poll_next, queued_stream},
};

#[test]
fn combine_latest_waits_for_first_item_of_both_streams() {
    let first = Rc::new(RefCell::new(VecDeque::from([1])));
    let second = Rc::new(RefCell::new(VecDeque::new()));
    let mut stream = queued_stream(&first).combine_latest(queued_stream(&second));
    assert_eq!(poll_next(&mut stream), Poll::Pending);

    first.borrow_mut().push_back(2);
    assert_eq!(poll_next(&mut stream), Poll::Pending);

    second.borrow_mut().push_back(10);
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some((2, 10))));
    // Each update is yielded only once.
    assert_eq!(poll_next(&mut stream), Poll::Pending);

    first.borrow_mut().push_back(3);
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some((3, 10))));
    second.borrow_mut().push_back(20);
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some((3, 20))));
    assert!(!stream.is_terminated());
}

#[test]
fn combine_latest_keeps_last_item_of_ended_stream() {
    let first = Rc::new(RefCell::new(VecDeque::from([Some(1), None])));
    let second = Rc::new(RefCell::new(VecDeque::from([Some(10)])));
    let mut stream = queued_stream(&first)
        .combine_latest(queued_stream(&second))
        .yield_after(NonZeroUsize::MAX);
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some((1, 10))));
    // The first stream ended, the second one continues.
    assert_eq!(poll_next(&mut stream), Poll::Pending);
    assert!(!stream.is_terminated());

    second.borrow_mut().push_back(Some(20));
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some((1, 20))));

    second.borrow_mut().extend([Some(30), None]);
    // The final update is yielded together with the end of both streams.
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some((1, 30))));
    assert!(stream.is_terminated());
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
}

#[test]
fn combine_latest_scoped_ends_as_soon_as_either_stream_ended() {
    let first = Rc::new(RefCell::new(VecDeque::from([Some(1)])));
    let second = Rc::new(RefCell::new(VecDeque::from([Some(10)])));
    let mut stream = queued_stream(&first).combine_latest_scoped(queued_stream(&second));
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some((1, 10))));

    // The update that arrives together with the end is discarded.
    first.borrow_mut().push_back(Some(2));
    first.borrow_mut().push_back(None);
    let mut stream = stream.yield_after(NonZeroUsize::MAX);
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
    assert!(stream.is_terminated());
}

#[test]
fn combine_latest_should_drop_input_stream_after_it_ended() {
    let first = Rc::new(RefCell::new(VecDeque::from([Some(1), None])));
    let second = Rc::new(RefCell::new(VecDeque::from([Some(10)])));
    let mut stream = queued_stream(&first).combine_latest(queued_stream(&second));
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some((1, 10))));
    assert_eq!(Rc::strong_count(&first), 2);

    // The first stream is dropped while the second one continues.
    assert_eq!(poll_next(&mut stream), Poll::Pending);
    assert_eq!(Rc::strong_count(&first), 1);
    assert_eq!(Rc::strong_count(&second), 2);

    second.borrow_mut().push_back(None);
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
    assert_eq!(Rc::strong_count(&second), 1);
}

#[test]
fn combine_latest_ends_and_drops_both_streams_if_a_stream_ended_empty() {
    // Either of the input streams could end first.
    for (first_item, second_item) in [(None, Some(10)), (Some(1), None)] {
        let first = Rc::new(RefCell::new(VecDeque::from([first_item])));
        let second = Rc::new(RefCell::new(VecDeque::from([second_item])));
        let mut stream = queued_stream(&first).combine_latest(queued_stream(&second));
        assert_eq!(poll_next(&mut stream), Poll::Ready(None));
        assert!(stream.is_terminated());
        assert_eq!(Rc::strong_count(&first), 1);
        assert_eq!(Rc::strong_count(&second), 1);
    }
}

#[test]
fn combine_latest_scoped_should_drop_both_streams_when_either_ends() {
    // Either of the input streams could end first.
    for first_ends in [true, false] {
        let first = Rc::new(RefCell::new(VecDeque::from([Some(1)])));
        let second = Rc::new(RefCell::new(VecDeque::from([Some(10)])));
        let mut stream = queued_stream(&first).combine_latest_scoped(queued_stream(&second));
        assert_eq!(poll_next(&mut stream), Poll::Ready(Some((1, 10))));

        let (ending, continuing) = if first_ends {
            (&first, &second)
        } else {
            (&second, &first)
        };
        ending.borrow_mut().push_back(None);
        assert_eq!(poll_next(&mut stream), Poll::Ready(None));
        assert_eq!(Rc::strong_count(&first), 1);
        assert_eq!(Rc::strong_count(&second), 1);

        // Polling the ended stream again does not consume any items.
        continuing.borrow_mut().push_back(Some(2));
        assert_eq!(poll_next(&mut stream), Poll::Ready(None));
        assert!(stream.is_terminated());
        assert_eq!(continuing.borrow().len(), 1);
    }
}

#[test]
fn combine_latest_accepts_streams_that_are_not_unpin() {
    let first = stream::once(async { 1 });
    let second = stream::once(async { 10 });
    assert_not_unpin(&first);
    assert_not_unpin(&second);
    let mut stream = pin!(first.combine_latest(second));
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some((1, 10))));
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
}

#[test]
fn combine_latest_size_hint() {
    let stream = stream::iter([1, 2]).combine_latest(stream::iter([10, 20, 30]));
    assert_eq!(stream.size_hint(), (0, Some(5)));
    let stream = stream::iter([1, 2]).combine_latest(stream::repeat(0));
    assert_eq!(stream.size_hint(), (0, None));
    let stream = stream::empty::<u32>().combine_latest(stream::pending::<u32>());
    let mut stream = pin!(stream);
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
    assert_eq!(stream.size_hint(), (0, Some(0)));
}

#[tokio::test]
async fn combine_latest_should_limit_polling_of_ready_items() {
    // Both input streams are always ready and never finish.
    let actual = stream::iter(0..)
        .combine_latest(stream::repeat(0))
        .yield_after(NonZeroUsize::new(3).unwrap())
        .take(2)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(vec![(2, 0), (5, 0)], actual);
}
