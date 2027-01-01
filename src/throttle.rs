// SPDX-FileCopyrightText: The futures-stream-ext authors
// SPDX-License-Identifier: MPL-2.0

use std::{
    debug_assert_matches,
    num::NonZeroUsize,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use futures_util::Stream;
use pin_project_lite::pin_project;

use crate::{
    Sleep,
    poll::{pending_and_wake_if, poll_input},
    sleep::reset_or_sleep,
};

/// Limits how often yielding an item is postponed to skip ready items.
///
/// Ensures progress for input streams that are always ready.
const MAX_POSTPONED_COUNT: usize = 1024;

/// Interval edge trigger variants
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum IntervalEdge {
    Leading,
    Trailing,
}

/// Throttling strategy of [`Throttle`].
///
/// Ticks control when the pending item of the throttled stream is yielded.
pub trait Throttler {
    /// Polls for the next tick.
    ///
    /// Returns `Ready` if the pending item of the throttled stream should be
    /// yielded now. Like [`Future::poll()`], it must register the waker of `cx`
    /// when returning `Pending`.
    fn poll_tick(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()>;

    /// A new item has been received from the input stream while idle.
    ///
    /// The throttler is idle initially and after `on_tick` has been
    /// called with `false`. This method is not called again until then.
    ///
    /// After invocation of this method `on_tick` will be called
    /// with `true` when the next tick is ready. The current
    /// item that will be yielded may still change until `on_tick`
    /// is called.
    ///
    /// [`poll_tick()`](Self::poll_tick) will be invoked immediately after this
    /// method returns.
    fn on_first_item(self: Pin<&mut Self>);

    /// A tick has been ready.
    ///
    /// Called after each tick before `poll_tick()` is invoked again.
    /// `item_yielded` is `true` if a pending item of the throttled stream is
    /// about to be yielded and `false` if no item has been received from the
    /// input stream since the last tick. The throttler should start the next
    /// interval only if `item_yielded` is `true`.
    fn on_tick(self: Pin<&mut Self>, item_yielded: bool);

    /// Whether to skip ready items of the input stream before yielding.
    ///
    /// Called after a tick has been ready and before `on_tick()`, if more items
    /// of the input stream might be ready. If `true`, the throttled stream
    /// continues to consume the input stream until it is pending, and then
    /// yields the latest item. The number of skipped items is limited to ensure
    /// progress for input streams that are always ready.
    ///
    /// Return `true` if the tick has been delayed and might be handled late.
    /// Otherwise, a consumer that is too slow receives outdated items.
    ///
    /// The default implementation returns `false`, i.e. the pending item is
    /// yielded immediately.
    fn skip_ready_items(&self) -> bool {
        false
    }
}

pin_project! {
    /// Result of [`StreamExt::throttle()`](crate::StreamExt::throttle).
    #[derive(Debug)]
    #[must_use = "streams do nothing unless polled"]
    pub struct Throttle<St: Stream, Th> {
        // `None` after the input stream ended to release its resources early,
        // while the last item might still be pending.
        #[pin]
        stream: Option<St>,
        // `None` after the throttled stream ended or yielded its last item,
        // e.g. to not wake up the task needlessly later.
        #[pin]
        throttler: Option<Th>,
        max_ready_count: NonZeroUsize,
        pending_item: Option<St::Item>,
        // Set until `on_first_item` has been called and
        // again after `on_tick` has been called with `false`.
        throttler_idle: bool,
        // How often yielding the pending item has been postponed since the tick
        // has been ready. If not zero, `on_tick` has not been called yet for this
        // tick and `poll_tick` must not be called again until then.
        postponed_count: usize,
    }
}

impl<St: Stream, Th> Throttle<St, Th> {
    pub(crate) const fn new(stream: St, throttler: Th) -> Self {
        Self {
            stream: Some(stream),
            throttler: Some(throttler),
            max_ready_count: NonZeroUsize::MIN,
            pending_item: None,
            throttler_idle: true,
            postponed_count: 0,
        }
    }

    /// Yields to the executor after consuming `max_ready_count` consecutive
    /// ready items of the input stream.
    ///
    /// Defaults to [`NonZeroUsize::MIN`]. See
    /// [Polling ready items](crate::StreamExt#polling-ready-items) for how to
    /// choose `max_ready_count`. See [`StreamExt::throttle()`](crate::StreamExt::throttle)
    /// for how it affects which items are yielded.
    pub const fn yield_after(mut self, max_ready_count: NonZeroUsize) -> Self {
        self.max_ready_count = max_ready_count;
        self
    }
}

impl<St, Th> Stream for Throttle<St, Th>
where
    St: Stream,
    Th: Throttler,
{
    type Item = St::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();
        let Some(mut throttler) = this.throttler.as_mut().as_pin_mut() else {
            // The last item has already been yielded.
            return Poll::Ready(None);
        };

        // We want to receive the most recent item that is ready.
        let (latest_item, stream_maybe_ready) =
            poll_input(this.stream.as_mut(), cx, *this.max_ready_count);
        if let Some(latest_item) = latest_item {
            if *this.throttler_idle {
                *this.throttler_idle = false;
                throttler.as_mut().on_first_item();
            }
            *this.pending_item = Some(latest_item);
        }

        let stream_ended = this.stream.is_none();
        if stream_ended && this.pending_item.is_none() {
            this.throttler.set(None);
            return Poll::Ready(None);
        }

        if *this.postponed_count > 0 || throttler.as_mut().poll_tick(cx).is_ready() {
            if stream_maybe_ready
                && *this.postponed_count < MAX_POSTPONED_COUNT
                && throttler.skip_ready_items()
            {
                // The pending item might be outdated.
                *this.postponed_count += 1;
                return pending_and_wake_if(cx, stream_maybe_ready);
            }
            *this.postponed_count = 0;
            let yielded_item = this.pending_item.take();
            throttler.on_tick(yielded_item.is_some());
            *this.throttler_idle = yielded_item.is_none();
            if stream_ended {
                // The last item is about to be yielded.
                this.throttler.set(None);
            }
            if yielded_item.is_some() {
                return Poll::Ready(yielded_item);
            }
        }
        pending_and_wake_if(cx, stream_maybe_ready)
    }
}

#[derive(Debug, Clone, Copy)]
enum IntervalThrottlerState {
    /// No interval is running until the first item arrives.
    Idle,
    /// The next tick is ready immediately.
    TickReady,
    /// The next tick is ready when `sleep` has elapsed.
    Sleeping,
}

pin_project! {
    /// Throttles a stream by using a fixed interval.
    ///
    /// The interval is implemented by the given [`Sleep`] type. While items are
    /// pending, intervals follow a fixed schedule with missed intervals skipped
    /// (see [`Sleep::reset_next_period()`]).
    ///
    /// The `period` is the minimum interval between subsequent items, which
    /// limits the maximum frequency of the throttled stream. The `edge`
    /// controls whether a pending item is yielded at the start or at the end
    /// of an interval.
    ///
    /// In the following marble diagram, time passes from left to right, `|`
    /// marks the end of a stream, and the period spans 4 columns:
    ///
    /// ```text
    /// input:     -ab-c-d-e----------f-g------|
    /// leading:   -a---c---e---------f---g----|
    /// trailing:  -----c---e-------------g----|
    /// ```
    ///
    /// With [`IntervalEdge::Leading`], the first item of a burst is yielded
    /// immediately. With [`IntervalEdge::Trailing`], the first interval
    /// starts when the first item arrives. With both edges, the latest pending
    /// item is yielded at the end of each interval, and all other items are
    /// discarded. Intervals continue on a fixed schedule while items are
    /// pending. After an interval without items the throttler is idle again,
    /// e.g. before `f` arrives.
    ///
    /// At the end of an interval, all items that are ready are skipped except for
    /// the latest one. A consumer that is slower than the `period` receives the
    /// latest item whenever it polls the stream, not a backlog of outdated items.
    /// Only if the input stream remains ready, an item is yielded after skipping
    /// at least 1024 items.
    ///
    /// The `max_ready_count` of [`Throttle::yield_after()`] affects which items are
    /// yielded only if a tick is ready without waiting for the end of an interval:
    ///
    /// - With [`IntervalEdge::Trailing`], a greater value only improves the
    ///   efficiency.
    /// - With [`IntervalEdge::Leading`], the first item of a burst is yielded
    ///   immediately. [`NonZeroUsize::MIN`] yields the first ready item, a greater
    ///   value the latest of up to `max_ready_count` items that are
    ///   ready at the same time.
    /// - With a zero period, [`NonZeroUsize::MIN`] passes every item through,
    ///   a greater value skips all but the latest of the items that are ready at
    ///   the same time.
    #[derive(Debug)]
    #[project = IntervalThrottlerProjection]
    pub struct IntervalThrottler<S> {
        period: Duration,
        edge: IntervalEdge,
        // Created on demand and reused afterwards.
        #[pin]
        sleep: Option<S>,
        state: IntervalThrottlerState,
    }
}

impl<S: Sleep> IntervalThrottler<S> {
    #[must_use]
    pub const fn new(period: Duration, edge: IntervalEdge) -> Self {
        Self {
            period,
            edge,
            sleep: None,
            state: IntervalThrottlerState::Idle,
        }
    }
}

/// Starts the first or the next interval.
fn start_interval<S: Sleep>(
    sleep: Pin<&mut Option<S>>,
    period: Duration,
) -> IntervalThrottlerState {
    if period.is_zero() {
        // No throttling.
        return IntervalThrottlerState::TickReady;
    }
    reset_or_sleep(sleep, period);
    IntervalThrottlerState::Sleeping
}

impl<S: Sleep> Throttler for IntervalThrottler<S> {
    fn poll_tick(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let IntervalThrottlerProjection { sleep, state, .. } = self.project();
        match state {
            IntervalThrottlerState::Idle => Poll::Pending,
            // The first tick or no throttling.
            IntervalThrottlerState::TickReady => Poll::Ready(()),
            // The next interval is started by `on_tick()`.
            IntervalThrottlerState::Sleeping => sleep
                .as_pin_mut()
                .expect("sleep must exist while waiting for it")
                .poll(cx),
        }
    }

    fn on_first_item(self: Pin<&mut Self>) {
        let IntervalThrottlerProjection {
            period,
            edge,
            sleep,
            state,
        } = self.project();
        debug_assert_matches!(state, IntervalThrottlerState::Idle);
        *state = match edge {
            // The first tick is ready immediately.
            IntervalEdge::Leading => IntervalThrottlerState::TickReady,
            IntervalEdge::Trailing => start_interval(sleep, *period),
        };
    }

    fn on_tick(self: Pin<&mut Self>, item_yielded: bool) {
        let IntervalThrottlerProjection {
            period,
            sleep,
            state,
            ..
        } = self.project();
        if !item_yielded {
            // Leave the elapsed sleep unarmed until items are pending again.
            *state = IntervalThrottlerState::Idle;
            return;
        }
        match state {
            IntervalThrottlerState::Idle => panic!("on_tick called while idle"),
            IntervalThrottlerState::TickReady => *state = start_interval(sleep, *period),
            IntervalThrottlerState::Sleeping => {
                // Continue on a fixed schedule.
                sleep
                    .as_pin_mut()
                    .expect("sleep must exist while waiting for it")
                    .reset_next_period(*period);
            }
        }
    }

    fn skip_ready_items(&self) -> bool {
        // The end of an interval might be noticed late. The first tick and
        // the ticks without throttling are ready immediately.
        matches!(self.state, IntervalThrottlerState::Sleeping)
    }
}

#[cfg(test)]
mod tests;
