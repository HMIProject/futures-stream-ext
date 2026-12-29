// SPDX-FileCopyrightText: The futures-stream-ext authors
// SPDX-License-Identifier: MPL-2.0

use std::{
    cell::RefCell,
    collections::VecDeque,
    num::NonZeroUsize,
    pin::pin,
    rc::Rc,
    task::{Context, Poll},
};

use futures_util::{
    Stream, StreamExt as _,
    stream::{self, FusedStream as _},
};

use crate::{
    StreamExt as _,
    test_util::{WakeFlag, assert_not_unpin, poll_next, queued_stream},
};

#[test]
fn switch_map_yields_only_inner_items_of_last_ready_outer_item() {
    let mut stream = stream::iter([1, 2])
        .switch_map(|n| stream::iter([n * 10, n * 10 + 1]))
        .yield_after(NonZeroUsize::MAX);
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(20)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(21)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
}

#[test]
fn switch_map_continues_after_inner_ended_while_outer_continues() {
    let queue = Rc::new(RefCell::new(VecDeque::from([1])));
    let mut stream = queued_stream(&queue)
        .switch_map(|n| stream::iter([n * 10]))
        .yield_after(NonZeroUsize::MAX);
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(10)));
    // Inner stream ended, outer stream pending: switch_map must not end.
    assert_eq!(poll_next(&mut stream), Poll::Pending);
    assert!(!stream.is_terminated());

    queue.borrow_mut().push_back(2);
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(20)));
}

#[test]
fn switch_map_discards_pending_items_of_stale_inner_stream() {
    let queue = Rc::new(RefCell::new(VecDeque::from([1])));
    let mut stream = queued_stream(&queue)
        .switch_map(|n| stream::iter([n * 10, n * 10 + 1]).chain(stream::pending()))
        .yield_after(NonZeroUsize::MAX);
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(10)));

    queue.borrow_mut().push_back(2);
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(20)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(21)));
    assert_eq!(poll_next(&mut stream), Poll::Pending);
}

#[test]
fn switch_map_accepts_streams_that_are_not_unpin() {
    let outer = stream::once(async { 1 });
    assert_not_unpin(&outer);
    let mut stream = pin!(
        outer
            .switch_map(|n| {
                let inner = stream::once(async move { n * 10 });
                assert_not_unpin(&inner);
                inner
            })
            .yield_after(NonZeroUsize::MAX)
    );
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(10)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
}

#[tokio::test]
async fn switch_map_should_limit_polling_of_ready_outer_items() {
    // The outer stream is always ready and never finishes.
    let actual = stream::iter(0..)
        .switch_map(|n| stream::iter([n]))
        .yield_after(NonZeroUsize::new(3).unwrap())
        .take(2)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(vec![2, 5], actual);
}

#[test]
fn switch_map_should_wake_itself_if_outer_stream_might_still_be_ready() {
    let (wake_flag, waker) = WakeFlag::new_waker();
    let mut cx = Context::from_waker(&waker);

    // The inner streams are always pending and never wake up the task.
    let mut stream = stream::iter(0..10)
        .switch_map(|_| stream::pending::<u32>())
        .yield_after(NonZeroUsize::new(3).unwrap());

    // Consumes the outer items 0..=8 in chunks of 3. The limit is reached while
    // the outer stream might still be ready.
    for _ in 0..3 {
        assert_eq!(stream.poll_next_unpin(&mut cx), Poll::Pending);
        assert!(wake_flag.take());
    }

    // Consumes the outer item 9 and the end of the outer stream. Only the outer
    // stream could wake up the task, but it has ended.
    assert_eq!(stream.poll_next_unpin(&mut cx), Poll::Pending);
    assert!(!wake_flag.take());
}

#[test]
fn switch_map_should_only_switch_to_latest_ready_outer_item() {
    let mut switched = Vec::new();
    let mut stream = stream::iter(1..=5)
        .switch_map(|n| {
            switched.push(n);
            stream::iter([n * 10])
        })
        .yield_after(NonZeroUsize::new(2).unwrap());
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(20)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(40)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(50)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
    drop(stream);
    assert_eq!(vec![2, 4, 5], switched);
}

#[test]
fn switch_map_should_drop_switch_to_after_outer_ended() {
    let captured = Rc::new(());
    let mut stream = stream::iter([1])
        .switch_map({
            let captured = Rc::clone(&captured);
            move |n| {
                let _ = &captured;
                stream::iter([n * 10]).chain(stream::pending())
            }
        })
        .yield_after(NonZeroUsize::MAX);
    assert_eq!(Rc::strong_count(&captured), 2);
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(10)));
    // The outer stream ended, but the inner stream is still active.
    assert_eq!(poll_next(&mut stream), Poll::Pending);
    assert_eq!(Rc::strong_count(&captured), 1);
}

#[test]
fn switch_map_should_drop_outer_stream_after_it_ended() {
    let captured = Rc::new(());
    let mut stream = stream::iter([1])
        .map({
            let captured = Rc::clone(&captured);
            move |n| {
                let _ = &captured;
                n
            }
        })
        .switch_map(|n| stream::iter([n * 10]).chain(stream::pending()));
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(10)));
    assert_eq!(Rc::strong_count(&captured), 2);
    // The outer stream ended, but the inner stream is still active.
    assert_eq!(poll_next(&mut stream), Poll::Pending);
    assert_eq!(Rc::strong_count(&captured), 1);
    assert!(!stream.is_terminated());
}

#[test]
fn switch_map_should_be_terminated_after_outer_and_inner_ended() {
    let mut stream = stream::iter([1])
        .switch_map(|n| stream::iter([n * 10]))
        .yield_after(NonZeroUsize::MAX);
    assert!(!stream.is_terminated());
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(10)));
    // The outer stream ended, but the inner stream has not reported its end yet.
    assert!(!stream.is_terminated());
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
    assert!(stream.is_terminated());
    // Polling a terminated stream again is safe.
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
}

#[test]
fn switch_map_should_report_size_hint() {
    let mut stream = stream::iter([1])
        .chain(stream::pending())
        .switch_map(|n| stream::iter([n * 10]))
        .yield_after(NonZeroUsize::MAX);
    // The outer stream continues.
    assert_eq!(stream.size_hint(), (0, None));
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(10)));
    assert_eq!(stream.size_hint(), (0, None));

    let mut stream = stream::iter([1])
        .switch_map(|n| stream::iter([n * 10, n * 10 + 1]))
        .yield_after(NonZeroUsize::MAX);
    assert_eq!(stream.size_hint(), (0, None));
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(10)));
    // The outer stream ended, so only the remaining items of the inner stream follow.
    assert_eq!(stream.size_hint(), (1, Some(1)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(11)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
    assert_eq!(stream.size_hint(), (0, Some(0)));

    let mut stream = stream::empty::<u32>().switch_map(|n| stream::iter([n]));
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
    assert_eq!(stream.size_hint(), (0, Some(0)));
}

#[test]
fn switch_map_should_implement_debug_for_closures() {
    let mut stream = stream::iter([1]).switch_map(|n| stream::iter([n * 10]));
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(10)));
    let debug = format!("{stream:?}");
    assert!(debug.starts_with("SwitchMap { outer: "), "{debug}");
    assert!(debug.contains("inner: Some("), "{debug}");
    assert!(debug.ends_with(", max_ready_count: 1, .. }"), "{debug}");
}

#[test]
fn switch_map_scoped_should_drop_inner_stream_when_outer_ends() {
    let queue = Rc::new(RefCell::new(VecDeque::from([1])));
    let captured = Rc::new(());
    let mut stream = queued_stream(&queue)
        .take_while(|n| futures_util::future::ready(*n != 0))
        .switch_map_scoped({
            let captured = Rc::clone(&captured);
            move |n| {
                let guard = Rc::clone(&captured);
                stream::iter([n * 10, n * 10 + 1])
                    .chain(stream::pending())
                    .map(move |item| {
                        let _ = &guard;
                        item
                    })
            }
        })
        .yield_after(NonZeroUsize::MAX);
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(10)));
    // Shared with both `switch_to` and the inner stream.
    assert_eq!(Rc::strong_count(&captured), 3);

    // The outer stream ends while the inner stream still has a ready item.
    queue.borrow_mut().push_back(0);
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
    assert_eq!(Rc::strong_count(&captured), 1);
    assert!(stream.is_terminated());
    assert_eq!(stream.size_hint(), (0, Some(0)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
}

#[test]
fn switch_map_scoped_should_wake_up_when_outer_ends_while_inner_is_pending() {
    let (wake_flag, waker) = WakeFlag::new_waker();
    let mut cx = Context::from_waker(&waker);

    // The outer stream yields a single item and then stays pending until it
    // is ended explicitly, waking up the task that polled it.
    let (end_outer, outer_ended) = tokio::sync::oneshot::channel::<()>();
    let outer = stream::iter([1])
        .chain(stream::pending())
        .take_until(outer_ended);

    // The inner stream is always pending and never wakes up the task.
    let mut stream = outer
        .switch_map_scoped(|_| stream::pending::<u32>())
        .yield_after(NonZeroUsize::MAX);
    assert_eq!(stream.poll_next_unpin(&mut cx), Poll::Pending);
    assert!(!wake_flag.take());

    end_outer.send(()).unwrap();
    assert!(wake_flag.take());
    assert_eq!(stream.poll_next_unpin(&mut cx), Poll::Ready(None));
    assert!(stream.is_terminated());
}

#[test]
fn switch_map_scoped_should_continue_after_inner_ended_while_outer_continues() {
    let queue = Rc::new(RefCell::new(VecDeque::from([1])));
    let mut stream = queued_stream(&queue)
        .switch_map_scoped(|n| stream::iter([n * 10]))
        .yield_after(NonZeroUsize::MAX);
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(10)));
    assert_eq!(poll_next(&mut stream), Poll::Pending);
    assert!(!stream.is_terminated());

    queue.borrow_mut().push_back(2);
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(20)));
}

#[test]
fn switch_map_scoped_should_not_switch_to_item_that_arrived_with_end() {
    let mut switched = Vec::new();
    let mut stream = stream::iter([1, 2])
        .switch_map_scoped(|n| {
            switched.push(n);
            stream::iter([n * 10])
        })
        .yield_after(NonZeroUsize::MAX);
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
    drop(stream);
    assert_eq!(switched, [] as [u32; 0]);
}

#[test]
fn switch_map_scoped_should_drop_switch_to_after_outer_ended() {
    let captured = Rc::new(());
    let mut stream = stream::iter([1])
        .switch_map_scoped({
            let captured = Rc::clone(&captured);
            move |n| {
                let _ = &captured;
                stream::iter([n * 10]).chain(stream::pending())
            }
        })
        .yield_after(NonZeroUsize::MIN);
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(10)));
    assert_eq!(Rc::strong_count(&captured), 2);
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
    assert_eq!(Rc::strong_count(&captured), 1);
}

type EventLog = Rc<RefCell<Vec<&'static str>>>;

/// Logs an event when dropped.
struct LogOnDrop {
    log: EventLog,
    event: &'static str,
}

impl LogOnDrop {
    fn new(log: &EventLog, event: &'static str) -> Self {
        let log = Rc::clone(log);
        Self { log, event }
    }
}

impl Drop for LogOnDrop {
    fn drop(&mut self) {
        let Self { log, event } = self;
        log.borrow_mut().push(event);
    }
}

/// Keeps the guard alive until the returned stream is dropped.
fn guarded_stream<St: Stream + Unpin>(
    stream: St,
    guard: LogOnDrop,
) -> impl Stream<Item = St::Item> + Unpin {
    stream.map(move |item| {
        let _ = &guard;
        item
    })
}

#[test]
fn switch_map_should_drop_ended_outer_stream_before_switching() {
    let log = EventLog::default();
    let queue = Rc::new(RefCell::new(VecDeque::from([Some(1)])));
    let outer = guarded_stream(queued_stream(&queue), LogOnDrop::new(&log, "drop outer"));
    let mut stream = outer
        .switch_map({
            let log = Rc::clone(&log);
            let guard = LogOnDrop::new(&log, "drop switch_to");
            move |n| {
                let _ = &guard;
                log.borrow_mut().push("switch");
                guarded_stream(
                    stream::iter([n * 10]).chain(stream::pending()),
                    LogOnDrop::new(&log, "drop inner"),
                )
            }
        })
        .yield_after(NonZeroUsize::MAX);
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(10)));
    assert_eq!(*log.borrow(), ["switch"]);
    log.borrow_mut().clear();

    // The last outer item arrives together with the end of the outer stream.
    queue.borrow_mut().extend([Some(2), None]);
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(20)));
    assert_eq!(
        *log.borrow(),
        ["drop outer", "drop inner", "switch", "drop switch_to"]
    );
}

#[test]
fn switch_map_scoped_should_drop_ended_outer_stream_first() {
    let log = EventLog::default();
    let queue = Rc::new(RefCell::new(VecDeque::from([Some(1)])));
    let outer = guarded_stream(queued_stream(&queue), LogOnDrop::new(&log, "drop outer"));
    let mut stream = outer
        .switch_map_scoped({
            let log = Rc::clone(&log);
            let guard = LogOnDrop::new(&log, "drop switch_to");
            move |n| {
                let _ = &guard;
                guarded_stream(
                    stream::iter([n * 10]).chain(stream::pending()),
                    LogOnDrop::new(&log, "drop inner"),
                )
            }
        })
        .yield_after(NonZeroUsize::MAX);
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(10)));
    assert!(log.borrow().is_empty());

    queue.borrow_mut().push_back(None);
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
    assert_eq!(
        *log.borrow(),
        ["drop outer", "drop inner", "drop switch_to"]
    );
}
