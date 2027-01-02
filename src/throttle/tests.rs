// SPDX-FileCopyrightText: The futures-stream-ext authors
// SPDX-License-Identifier: MPL-2.0

use std::{
    cell::{Cell, RefCell},
    num::NonZeroUsize,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll},
};

use futures_util::{StreamExt as _, stream};

use super::MAX_POSTPONED_COUNT;
use crate::{
    StreamExt as _, Throttler,
    test_util::{new_queue, poll_next, queued_stream},
};

/// A [`Throttler`] that is always ready.
#[derive(Debug)]
struct NoThrottler;

impl Throttler for NoThrottler {
    fn poll_tick(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
        Poll::Ready(())
    }

    fn on_first_item(self: Pin<&mut Self>) {}

    fn on_tick(self: Pin<&mut Self>, _item_yielded: bool) {}
}

#[tokio::test]
async fn throttle_should_skip_ready_items_with_greater_ready_count() {
    let actual = stream::iter([1, 2, 3])
        .throttle(NoThrottler)
        .yield_after(NonZeroUsize::new(2).unwrap())
        .collect::<Vec<_>>()
        .await;
    assert_eq!(vec![2, 3], actual);
}

#[tokio::test]
async fn throttle_should_pass_through_all_items_if_always_ready() {
    let actual = stream::iter([1, 2, 3])
        .throttle(NoThrottler)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(vec![1, 2, 3], actual);
}

/// A [`Throttler`] that is always ready and skips ready items.
///
/// Checks that each tick is completed before polling for the next one.
#[derive(Debug, Default)]
struct SkipReadyThrottler {
    tick_ready: bool,
}

impl Throttler for SkipReadyThrottler {
    fn poll_tick(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
        let Self { tick_ready } = &mut *self;
        assert!(!*tick_ready, "on_tick not called");
        *tick_ready = true;
        Poll::Ready(())
    }

    fn on_first_item(self: Pin<&mut Self>) {}

    fn on_tick(mut self: Pin<&mut Self>, _item_yielded: bool) {
        let Self { tick_ready } = &mut *self;
        assert!(*tick_ready, "no tick ready");
        *tick_ready = false;
    }

    fn skip_ready_items(&self) -> bool {
        true
    }
}

#[test]
fn throttle_should_skip_all_ready_items_if_requested() {
    let queue = new_queue([1, 2, 3]);
    let mut stream = queued_stream(&queue).throttle(SkipReadyThrottler::default());
    assert_eq!(poll_next(&mut stream), Poll::Pending);
    assert_eq!(poll_next(&mut stream), Poll::Pending);
    assert_eq!(poll_next(&mut stream), Poll::Pending);
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(3)));
    assert_eq!(poll_next(&mut stream), Poll::Pending);
}

#[tokio::test]
async fn throttle_should_yield_last_item_after_skipping_ready_items() {
    let actual = stream::iter([1, 2, 3])
        .throttle(SkipReadyThrottler::default())
        .collect::<Vec<_>>()
        .await;
    assert_eq!(vec![3], actual);
}

#[tokio::test]
async fn throttle_should_limit_skipping_of_ready_items() {
    // The input stream is always ready and never finishes.
    let actual = stream::iter(0..)
        .throttle(SkipReadyThrottler::default())
        .take(2)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(
        vec![MAX_POSTPONED_COUNT, 2 * MAX_POSTPONED_COUNT + 1],
        actual
    );
}

/// A [`Throttler`] that is ready while the shared flag is set.
#[derive(Debug)]
struct ManualThrottler(Rc<Cell<bool>>);

impl Throttler for ManualThrottler {
    fn poll_tick(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
        if self.0.get() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }

    fn on_first_item(self: Pin<&mut Self>) {}

    fn on_tick(self: Pin<&mut Self>, _item_yielded: bool) {}
}

#[test]
fn throttle_should_drop_input_stream_while_last_item_is_pending() {
    let queue = new_queue([Some(1), None]);
    let tick_ready = Rc::new(Cell::new(false));
    let mut stream = queued_stream(&queue)
        .throttle(ManualThrottler(Rc::clone(&tick_ready)))
        .yield_after(NonZeroUsize::MAX);
    assert_eq!(poll_next(&mut stream), Poll::Pending);
    assert_eq!(Rc::strong_count(&queue), 1);
    // The throttler is still needed for the last item.
    assert_eq!(Rc::strong_count(&tick_ready), 2);

    tick_ready.set(true);
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(1)));
    assert_eq!(Rc::strong_count(&tick_ready), 1);
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
}

#[test]
fn throttle_should_drop_throttler_after_stream_ended_without_pending_item() {
    let tick_ready = Rc::new(Cell::new(true));
    let mut stream = stream::iter([1]).throttle(ManualThrottler(Rc::clone(&tick_ready)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(1)));
    assert_eq!(Rc::strong_count(&tick_ready), 2);
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
    assert_eq!(Rc::strong_count(&tick_ready), 1);
    // Polling the ended stream again is safe.
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
}

/// A [`Throttler`] that is always ready and records the calls of `on_tick`.
#[derive(Debug)]
struct RecordingThrottler(Rc<RefCell<Vec<bool>>>);

impl Throttler for RecordingThrottler {
    fn poll_tick(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
        Poll::Ready(())
    }

    fn on_first_item(self: Pin<&mut Self>) {}

    fn on_tick(self: Pin<&mut Self>, item_yielded: bool) {
        self.0.borrow_mut().push(item_yielded);
    }
}

#[test]
fn throttle_should_call_on_tick_for_last_item_after_stream_ended() {
    let ticks = Rc::new(RefCell::new(Vec::new()));
    let mut stream = stream::iter([1])
        .throttle(RecordingThrottler(Rc::clone(&ticks)))
        .yield_after(NonZeroUsize::MAX);
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(1)));
    assert_eq!(*ticks.borrow(), [true]);
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
    assert_eq!(*ticks.borrow(), [true]);
}
