// SPDX-FileCopyrightText: The futures-stream-ext authors
// SPDX-License-Identifier: MPL-2.0

//! Extensions of the [`Stream`] trait and utilities for
//! transforming or shaping streams.

#![cfg_attr(docsrs, feature(doc_cfg))]

use std::{
    num::NonZeroUsize,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use futures_util::{Stream, stream::Fuse};

mod combine_latest;
pub use self::combine_latest::CombineLatest;

mod debounce;
pub use self::debounce::Debounce;

mod dedup;
pub use self::dedup::{Dedup, DedupBy, DedupByKey, DedupBySomeKey};

mod end_with;
pub use self::end_with::EndWith;

mod make_item;
pub use self::make_item::{DefaultItem, MakeItem};

mod switch_map;
pub use self::switch_map::SwitchMap;

mod throttle;
pub use self::throttle::{IntervalThrottler, Throttle, Throttler};

#[cfg(feature = "tokio")]
#[cfg_attr(docsrs, doc(cfg(feature = "tokio")))]
pub mod tokio;

/// Interval edge trigger variants
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum IntervalEdge {
    Leading,
    Trailing,
}

pub trait Sleep: Future<Output = ()> + Sized {
    /// Suspends the task for the given duration.
    fn sleep(duration: Duration) -> Self;

    /// Restarts the sleep to elapse after the given duration from now.
    ///
    /// Might be invoked both before and after the sleep has elapsed.
    ///
    /// The default implementation replaces `self` with a new sleep.
    /// Override it if the sleep could be reset more efficiently,
    /// e.g. by reusing an already registered timer.
    fn reset(mut self: Pin<&mut Self>, duration: Duration) {
        self.set(Self::sleep(duration));
    }

    /// Restarts the elapsed sleep for the next period of a fixed schedule.
    ///
    /// The next deadline should be the previous deadline plus `period`,
    /// independent of when the sleep has been polled. Missed periods
    /// should be skipped.
    ///
    /// The default implementation invokes [`reset()`](Self::reset) and
    /// starts the next period from now, i.e. the schedule may drift.
    /// Implementations that know their deadline should override it
    /// by using [`next_period_delay()`].
    fn reset_next_period(self: Pin<&mut Self>, period: Duration) {
        self.reset(period);
    }
}

/// Delay until the next deadline on a fixed schedule with missed periods skipped.
///
/// The `elapsed` argument is the time that has passed since the previous
/// deadline.
///
/// Similar to `tokio::time::MissedTickBehavior::Skip`, but without
/// any tolerance for slightly delayed ticks.
///
/// # Panics
///
/// Panics if `period` is zero.
#[must_use]
pub fn next_period_delay(elapsed: Duration, period: Duration) -> Duration {
    assert!(!period.is_zero());
    if elapsed < period {
        return period.saturating_sub(elapsed);
    }
    // Skip missed periods and align with the schedule.
    let behind_nanos = elapsed.as_nanos() % period.as_nanos();
    let behind =
        Duration::from_nanos(u64::try_from(behind_nanos).expect("remainder is less than period"));
    period.saturating_sub(behind)
}

/// Resets the sleep or creates a new one if none exists yet.
fn reset_or_sleep<S: Sleep>(mut sleep: Pin<&mut Option<S>>, duration: Duration) {
    if let Some(sleep) = sleep.as_mut().as_pin_mut() {
        sleep.reset(duration);
    } else {
        sleep.set(Some(S::sleep(duration)));
    }
}

/// Polls the latest ready item from the stream.
///
/// Continues polling the stream while ready, but at most `max_ready_count`
/// times in a row to prevent endless loops for streams that are always ready.
/// The fused stream is never polled again after it has finished.
///
/// Returns the last ready item, if any, and whether the stream might still
/// be ready.
fn poll_latest_ready<St: Stream>(
    mut stream: Pin<&mut Fuse<St>>,
    cx: &mut Context<'_>,
    max_ready_count: NonZeroUsize,
) -> (Option<St::Item>, bool) {
    let mut latest_item = None;
    let mut ready_count = 0;
    while let Poll::Ready(Some(next_item)) = stream.as_mut().poll_next(cx) {
        latest_item = Some(next_item);
        ready_count += 1;
        if ready_count >= max_ready_count.get() {
            return (latest_item, true);
        }
    }
    (latest_item, false)
}

/// Returns `Pending` and wakes the task if the stream might still be ready.
///
/// The self-wake ensures that polling the stream continues. It is not needed
/// when returning `Ready`, because the consumer will poll again anyway.
fn pending_and_wake_if<T>(cx: &mut Context<'_>, stream_maybe_ready: bool) -> Poll<T> {
    if stream_maybe_ready {
        cx.waker().wake_by_ref();
    }
    Poll::Pending
}

/// Extension trait for [`Stream`].
///
/// Runtime-agnostic. Methods that use the Tokio runtime require the `tokio`
/// feature.
///
/// # Polling ready items
///
/// The streams returned by some combinators have a `yield_after(max_ready_count)`
/// method. It limits how many ready items of the input stream are consumed
/// consecutively during a single invocation of [`Stream::poll_next()`]. After
/// reaching the limit, the stream wakes itself up and continues during the next
/// invocation. This prevents an endless loop for input streams that are always
/// ready.
///
/// - [`Debounce`], [`Throttle`], [`SwitchMap`] and [`CombineLatest`] default to
///   [`NonZeroUsize::MIN`]. They consume the items that are ready at the same
///   time, but only act on the latest one.
/// - The `dedup` streams, e.g. [`Dedup`], have no limit by default. Like
///   [`filter()`](futures_util::StreamExt::filter), they never wake themselves
///   up: polling an input stream that is always ready and yields only items
///   that are discarded never returns.
///
/// Choosing the value:
///
/// - [`NonZeroUsize::MIN`] is a safe default.
/// - A greater value skips more items at once and needs fewer self-wakeups.
///   A good choice is the expected burst size, e.g. the capacity of the
///   channel that feeds the input stream.
/// - Use [`NonZeroUsize::MAX`] only if the input stream is guaranteed to become
///   pending eventually. Otherwise, polling an input stream that is always
///   ready never returns.
///
/// Whether the value also affects which items are yielded is documented for
/// each combinator.
pub trait StreamExt: Stream {
    /// Filters out subsequent/adjacent stream items.
    ///
    /// Equivalent to `distinctUntilChanged` in RxJS.
    ///
    /// By default, never yields to the executor while discarding items.
    /// Use [`Dedup::yield_after()`] if the input stream might be always ready,
    /// see [Polling ready items](StreamExt#polling-ready-items).
    fn dedup(self) -> Dedup<Self>
    where
        Self: Sized,
        Self::Item: Clone + PartialEq,
    {
        Dedup::new(self)
    }

    /// Filters out subsequent/adjacent stream items that are equal according to `eq_fn`.
    ///
    /// `eq_fn` is invoked with the last passed through item and the next item,
    /// in this order. The next item is discarded if `eq_fn` returns `true`.
    /// The order matches `Itertools::dedup_by()`, but is the opposite of
    /// [`Vec::dedup_by()`], which passes the next element first.
    /// Each passed through item is cloned once and stored until it is replaced
    /// by the next item that is not equal.
    ///
    /// See also: [`dedup()`](Self::dedup)
    fn dedup_by<F>(self, eq_fn: F) -> DedupBy<Self, F>
    where
        Self: Sized,
        Self::Item: Clone,
        F: FnMut(&Self::Item, &Self::Item) -> bool,
    {
        DedupBy::new(self, eq_fn)
    }

    /// Filters out subsequent/adjacent stream items with the same key.
    ///
    /// Compares the keys of stream items that are extracted by `key_fn`.
    /// The key of each stream item is extracted once and the items are
    /// passed through unmodified.
    /// The last key is stored until a different key occurs.
    /// The first item is always passed through, like [`Vec::dedup_by_key()`].
    ///
    /// See also: [`dedup()`](Self::dedup)
    fn dedup_by_key<K, F>(self, key_fn: F) -> DedupByKey<Self, K, F>
    where
        Self: Sized,
        K: PartialEq,
        F: FnMut(&Self::Item) -> K,
    {
        DedupByKey::new(self, key_fn)
    }

    /// Filters out subsequent/adjacent stream items with the same key, if any.
    ///
    /// Like [`dedup_by_key()`](Self::dedup_by_key), but `key_fn` borrows the
    /// key from the item and may return `None`. Items without a key are passed
    /// through and interrupt the sequence: the next item with a key is passed
    /// through, even if its key equals the last one. Each passed through key is
    /// cloned once and stored until it is replaced by the next different key.
    ///
    /// Filters a [`Result`] stream by its `Ok` or `Err` values:
    ///
    /// ```
    /// use futures_stream_ext::StreamExt as _;
    /// use futures_util::{FutureExt as _, StreamExt as _, stream};
    ///
    /// let results = [Ok(1), Ok(1), Err("a"), Err("a"), Ok(1), Ok(2)];
    /// let dedup_ok = stream::iter(results)
    ///     .dedup_by_some_key(|result| result.as_ref().ok())
    ///     .collect::<Vec<_>>()
    ///     .now_or_never()
    ///     .unwrap();
    /// assert_eq!(dedup_ok, [Ok(1), Err("a"), Err("a"), Ok(1), Ok(2)]);
    /// let dedup_err = stream::iter(results)
    ///     .dedup_by_some_key(|result| result.as_ref().err())
    ///     .collect::<Vec<_>>()
    ///     .now_or_never()
    ///     .unwrap();
    /// assert_eq!(dedup_err, [Ok(1), Ok(1), Err("a"), Ok(1), Ok(2)]);
    /// ```
    ///
    /// See also: [`dedup()`](Self::dedup)
    fn dedup_by_some_key<K, F>(self, key_fn: F) -> DedupBySomeKey<Self, K, F>
    where
        Self: Sized,
        K: Clone + PartialEq,
        F: FnMut(&Self::Item) -> Option<&K>,
    {
        DedupBySomeKey::new(self, key_fn)
    }

    /// Debounces an input stream.
    ///
    /// Delays items until no more new items have arrived during the delay window.
    ///
    /// Filters out items that arrive in quick succession. Only the last item from
    /// each sequence is emitted. All preceding items are discarded.
    ///
    /// Equivalent to `debounceTime` in RxJS. In the following marble diagram,
    /// time passes from left to right, `|` marks the end of a stream, and the
    /// delay spans 3 columns:
    ///
    /// ```text
    /// input:   -ab-c-d-e----------f-g-|
    /// result:  -----------e-----------g|
    /// ```
    ///
    /// Each item restarts the delay. `e` is yielded 3 columns after it arrived,
    /// because no further item arrived in the meantime. `f` is discarded,
    /// because `g` arrived before the delay elapsed. `g` is yielded as soon as
    /// the input stream ended, without waiting for the delay to elapse, because
    /// no newer item can arrive anymore. The result ends immediately afterwards.
    ///
    /// The delay is implemented by the given [`Sleep`] type.
    ///
    /// See [Polling ready items](StreamExt#polling-ready-items) for choosing
    /// the `max_ready_count` of [`Debounce::yield_after()`]. Its value usually
    /// does not affect which items are emitted, because items that are ready at the same time fall into the
    /// same delay window anyway. Only with a zero delay, [`NonZeroUsize::MIN`]
    /// emits every item, while a greater value emits only the latest of up to
    /// `max_ready_count` items that are ready at the same time.
    ///
    /// See also: [`throttle()`](Self::throttle)
    fn debounce_with_sleep<S: Sleep>(self, delay: Duration) -> Debounce<Self, S>
    where
        Self: Sized,
    {
        Debounce::new(self, delay)
    }

    /// Debounces an input stream using [`tokio::time::Sleep`](::tokio::time::Sleep).
    ///
    /// See [`debounce_with_sleep()`](Self::debounce_with_sleep) for details.
    #[cfg(feature = "tokio")]
    #[cfg_attr(docsrs, doc(cfg(feature = "tokio")))]
    fn debounce(self, delay: Duration) -> Debounce<Self, ::tokio::time::Sleep>
    where
        Self: Sized,
    {
        self.debounce_with_sleep(delay)
    }

    /// Throttles an input stream.
    ///
    /// The throttler defines the throttling strategy.
    ///
    /// See [Polling ready items](StreamExt#polling-ready-items) for choosing
    /// the `max_ready_count` of [`Throttle::yield_after()`]. Its value only
    /// affects which items are yielded if the throttler is ready while multiple items are ready at the
    /// same time: [`NonZeroUsize::MIN`] yields the first one, a greater value the
    /// latest of up to `max_ready_count` items. See [`IntervalThrottler`]
    /// for the impact on interval throttling and a marble diagram.
    ///
    /// # Difference to tokio-stream's `throttle()`
    ///
    /// `tokio_stream::StreamExt::throttle()` delays polling the input stream
    /// for the given duration after each item. It never discards items, but
    /// applies backpressure to the input stream instead. This method keeps
    /// consuming the input stream and discards all but the latest pending item,
    /// which is yielded when the throttler ticks. With [`IntervalThrottler`],
    /// this corresponds to `auditTime` ([`IntervalEdge::Trailing`]) or to
    /// `throttleTime` with both `leading` and `trailing` enabled
    /// ([`IntervalEdge::Leading`]) in RxJS.
    ///
    /// Use this method if only the latest item is relevant, e.g. for status
    /// updates, and the input stream should not be slowed down.
    fn throttle<Th>(self, throttler: Th) -> Throttle<Self, Th>
    where
        Self: Sized,
        Th: Throttler,
    {
        Throttle::new(self, throttler)
    }

    /// Switches to a new inner stream for each item of the outer stream.
    ///
    /// Maps each item of this outer stream to an inner stream with `switch_to` and
    /// yields the items of the current inner stream. The previous inner stream is
    /// dropped when the outer stream yields the next item, i.e. its pending items
    /// are discarded as stale.
    ///
    /// The outer stream is polled first. Items of an inner stream are only yielded
    /// while no new outer item is ready.
    ///
    /// Ends after both the outer stream and the current inner stream ended. An inner
    /// stream that ended is not considered as stale, i.e. its last item remains valid
    /// until the next outer item arrives.
    ///
    /// Equivalent to `switchMap` in RxJS. In the following marble diagram, time
    /// passes from left to right, `|` marks the end of a stream, and `!` marks
    /// where an inner stream is dropped. The outer items `a`, `b`, and `c` are
    /// mapped to the inner streams in the lines below them, which start in the
    /// same column.
    ///
    /// ```text
    /// outer:   --a---------b-------c--|
    /// inner a:   --1---2---!
    /// inner b:             ----4-|
    /// inner c:                     --5---6-|
    /// result:  ----1---2-------4-----5---6-|
    /// ```
    ///
    /// Inner stream `a` would have yielded `3` later, but is dropped when `b`
    /// arrives. The result does not end when inner stream `b` ends, but only after
    /// both the outer stream and inner stream `c` ended.
    ///
    /// # Choosing `max_ready_count`
    ///
    /// See [Polling ready items](StreamExt#polling-ready-items) and
    /// [`SwitchMap::yield_after()`]. Unlike for the other combinators, the value affects the result whenever the outer stream
    /// yields multiple items at the same time. Only the inner stream of the
    /// latest of up to `max_ready_count` ready outer items is created.
    /// With [`NonZeroUsize::MIN`], an inner stream is created for every outer
    /// item and polled once before switching to the next one. It may yield
    /// items, although a newer outer item is already ready:
    ///
    /// ```
    /// use std::num::NonZeroUsize;
    ///
    /// use futures_stream_ext::StreamExt as _;
    /// use futures_util::{FutureExt as _, StreamExt as _, stream};
    ///
    /// let switch_map = |max_ready_count| {
    ///     stream::iter([1, 2])
    ///         .switch_map(|n| stream::iter([n * 10, n * 10 + 1]))
    ///         .yield_after(max_ready_count)
    ///         .collect::<Vec<_>>()
    ///         .now_or_never()
    ///         .unwrap()
    /// };
    /// assert_eq!(switch_map(NonZeroUsize::MIN), [10, 20, 21]);
    /// assert_eq!(switch_map(NonZeroUsize::new(2).unwrap()), [20, 21]);
    /// ```
    ///
    /// Choose a value that is at least as large as the expected burst size of
    /// the outer stream, so that a burst creates only a single inner stream.
    /// This matters if creating an inner stream is expensive or has side
    /// effects, e.g. when it subscribes to a resource.
    ///
    /// # Difference to `flat_map()`
    ///
    /// [`flat_map()`](futures_util::StreamExt::flat_map) also maps each outer item
    /// to an inner stream, but drains each inner stream completely before it polls
    /// the outer stream for the next item. No item is discarded, but new outer items
    /// wait until the current inner stream ended. With an inner stream `a` that
    /// yields `1`, `2`, `3` and then ends, `flat_map()` yields `1 2 3 4 5 6` instead
    /// of `1 2 4 5 6`, and an inner stream that never ends blocks all further outer
    /// items. This corresponds to `concatMap` in RxJS, not to RxJS' `flatMap`,
    /// which is an alias of `mergeMap` and polls all inner streams concurrently.
    ///
    /// Use `switch_map()` if only the inner stream of the latest outer item is
    /// relevant, e.g. when the outer stream yields the current configuration and
    /// the inner stream observes data that depends on it.
    ///
    /// See also: [`switch_map_scoped()`](Self::switch_map_scoped)
    fn switch_map<U, F>(self, switch_to: F) -> SwitchMap<Self, U, F>
    where
        Self: Sized,
        U: Stream,
        F: FnMut(Self::Item) -> U,
    {
        SwitchMap::new(self, switch_to)
    }

    /// Switches to a new inner stream for each item of the outer stream until the outer
    /// stream ends.
    ///
    /// Like [`switch_map()`](Self::switch_map), but ends as soon as the outer stream
    /// ended. The current inner stream is dropped at that point, i.e. its pending items
    /// are discarded and no inner stream outlives the outer stream. Use this variant if
    /// the outer stream controls the lifetime of the inner streams, e.g. when the outer
    /// stream yields the current configuration of a session and the inner streams
    /// observe data that is only valid during the session.
    ///
    /// The marble diagram uses the same input as the one of
    /// [`switch_map()`](Self::switch_map):
    ///
    /// ```text
    /// outer:   --a---------b-------c--|
    /// inner a:   --1---2---!
    /// inner b:             ----4-|
    /// inner c:                     --5!
    /// result:  ----1---2-------4-----5|
    /// ```
    ///
    /// Inner stream `c` would have yielded `6` later, but is dropped when the outer
    /// stream ends.
    ///
    /// The outer stream is polled before the inner stream, so its end is observed before
    /// the inner stream is polled again. If the outer stream yields its last item and
    /// ends at the same time, the inner stream of that item is not even created. This
    /// depends on `max_ready_count`, see [`SwitchMap::yield_after()`]: with
    /// [`NonZeroUsize::MIN`], the end of the outer stream is observed only during the
    /// next invocation, after the inner stream of the last item has been polled once.
    ///
    /// Remaining items of the inner stream are discarded as soon as the end of the outer
    /// stream is observed, even if they are ready without delay. For an outer stream that
    /// is synchronously finite, e.g. [`stream::iter()`](futures_util::stream::iter), the
    /// inner stream of the last item yields at most a single item with the default
    /// `max_ready_count`. In the example below, `21` is discarded although it is ready
    /// together with `20`.
    ///
    /// ```
    /// use std::num::NonZeroUsize;
    ///
    /// use futures_stream_ext::StreamExt as _;
    /// use futures_util::{FutureExt as _, StreamExt as _, stream};
    ///
    /// let switch_map = |max_ready_count| {
    ///     stream::iter([1, 2])
    ///         .switch_map_scoped(|n| stream::iter([n * 10, n * 10 + 1]))
    ///         .yield_after(max_ready_count)
    ///         .collect::<Vec<_>>()
    ///         .now_or_never()
    ///         .unwrap()
    /// };
    /// assert_eq!(switch_map(NonZeroUsize::MIN), [10, 20]);
    /// assert_eq!(switch_map(NonZeroUsize::MAX), []);
    /// ```
    ///
    /// Equivalent to `switch_map()` with an outer stream that yields an additional item
    /// that is mapped to an empty inner stream, but without the extra item:
    ///
    /// ```
    /// use futures_stream_ext::StreamExt as _;
    /// use futures_util::{StreamExt as _, future::Either, stream};
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let outer = stream::iter([1, 2]).map(Some).chain(stream::iter([None]));
    /// let result = outer
    ///     .switch_map(|n| match n {
    ///         Some(n) => Either::Left(stream::iter([n * 10, n * 10 + 1])),
    ///         None => Either::Right(stream::empty()),
    ///     })
    ///     .collect::<Vec<_>>()
    ///     .await;
    /// assert_eq!(result, [10, 20]);
    /// # }
    /// ```
    fn switch_map_scoped<U, F>(self, switch_to: F) -> SwitchMap<Self, U, F>
    where
        Self: Sized,
        U: Stream,
        F: FnMut(Self::Item) -> U,
    {
        SwitchMap::new_scoped(self, switch_to)
    }

    /// Combines the latest items of this stream and another stream.
    ///
    /// Yields a pair of clones of the latest items of both input streams whenever
    /// either of them yields a new item, but only after both of them yielded their
    /// first item. Equivalent to `combineLatest` in RxJS.
    ///
    /// Ends after both input streams ended. An input stream that ended is not
    /// considered as stale, i.e. its last item remains in effect and is combined with
    /// the new items of the other input stream. Ends immediately if an input stream
    /// ended without yielding any items, because no pair could be created anymore.
    ///
    /// In the following marble diagram, time passes from left to right and `|` marks
    /// the end of a stream. The result items `A` to `E` are the pairs `(a, 1)`,
    /// `(b, 1)`, `(b, 2)`, `(c, 2)`, and `(c, 3)`:
    ///
    /// ```text
    /// first:   --a-----b-----c--|
    /// second:  -----1-----2--------3--|
    /// result:  -----A--B--C--D-----E--|
    /// ```
    ///
    /// The item `a` is not yielded on its own, because `second` has not yielded an
    /// item yet. The item `c` remains in effect after `first` ended and is combined
    /// with `3`.
    ///
    /// Use `combine_latest()` to derive a state from multiple input streams that each
    /// yield the current value of some state, e.g. configuration and status updates.
    /// Wrap the items in an [`Arc`](std::sync::Arc) if cloning them is expensive.
    ///
    /// # Choosing `max_ready_count`
    ///
    /// See [Polling ready items](StreamExt#polling-ready-items) and
    /// [`CombineLatest::yield_after()`]. The value affects the result whenever an
    /// input stream yields multiple items at the same time. Only the latest of up to
    /// `max_ready_count` ready items of each input stream is combined. Items that are
    /// ready on both input streams at the same time are combined into a single pair,
    /// not into one pair per item like in RxJS:
    ///
    /// ```
    /// use std::num::NonZeroUsize;
    ///
    /// use futures_stream_ext::StreamExt as _;
    /// use futures_util::{FutureExt as _, StreamExt as _, stream};
    ///
    /// let combine_latest = |max_ready_count| {
    ///     stream::iter([1, 2])
    ///         .combine_latest(stream::iter(['a', 'b']))
    ///         .yield_after(max_ready_count)
    ///         .collect::<Vec<_>>()
    ///         .now_or_never()
    ///         .unwrap()
    /// };
    /// assert_eq!(combine_latest(NonZeroUsize::MIN), [(1, 'a'), (2, 'b')]);
    /// assert_eq!(combine_latest(NonZeroUsize::MAX), [(2, 'b')]);
    /// ```
    ///
    /// # Difference to `zip()`
    ///
    /// [`zip()`](futures_util::StreamExt::zip) also yields pairs, but combines the
    /// n-th items of both input streams. It waits for a new item of each input stream
    /// before yielding the next pair, and ends as soon as either input stream ended.
    /// `combine_latest()` yields a new pair as soon as either input stream yields a new
    /// item and reuses the latest item of the other one.
    ///
    /// See also: [`combine_latest_scoped()`](Self::combine_latest_scoped)
    fn combine_latest<St>(self, other: St) -> CombineLatest<Self, St>
    where
        Self: Sized,
        Self::Item: Clone,
        St: Stream,
        St::Item: Clone,
    {
        CombineLatest::new(self, other)
    }

    /// Combines the latest items of this stream and another stream until either of them
    /// ends.
    ///
    /// Like [`combine_latest()`](Self::combine_latest), but ends as soon as either input
    /// stream ended. Use this variant if each input stream controls the lifetime of the
    /// combined state, i.e. if the last item of an input stream becomes invalid when the
    /// stream ends.
    ///
    /// The marble diagram uses the same input as the one of
    /// [`combine_latest()`](Self::combine_latest):
    ///
    /// ```text
    /// first:   --a-----b-----c--|
    /// second:  -----1-----2--------3--|
    /// result:  -----A--B--C--D--|
    /// ```
    ///
    /// The result ends together with `first`, and `3` is not combined anymore.
    ///
    /// An update that is ready together with the end of an input stream is discarded,
    /// because the end is observed during the same invocation. Like for
    /// [`switch_map_scoped()`](Self::switch_map_scoped), this depends on
    /// `max_ready_count`, see [`CombineLatest::yield_after()`]:
    ///
    /// ```
    /// use std::num::NonZeroUsize;
    ///
    /// use futures_stream_ext::StreamExt as _;
    /// use futures_util::{FutureExt as _, StreamExt as _, stream};
    ///
    /// let combine_latest = |max_ready_count| {
    ///     stream::iter([1, 2])
    ///         .combine_latest_scoped(stream::iter(['a', 'b']))
    ///         .yield_after(max_ready_count)
    ///         .collect::<Vec<_>>()
    ///         .now_or_never()
    ///         .unwrap()
    /// };
    /// assert_eq!(combine_latest(NonZeroUsize::MIN), [(1, 'a'), (2, 'b')]);
    /// assert_eq!(combine_latest(NonZeroUsize::MAX), []);
    /// ```
    fn combine_latest_scoped<St>(self, other: St) -> CombineLatest<Self, St>
    where
        Self: Sized,
        Self::Item: Clone,
        St: Stream,
        St::Item: Clone,
    {
        CombineLatest::new_scoped(self, other)
    }

    /// Yields a final item after this stream ended.
    ///
    /// The item is created by `make_item` only after the stream ended.
    /// Equivalent to `endWith` in RxJS.
    ///
    /// Intended for finite streams whose last item becomes invalid when they
    /// end, e.g. by yielding an error as the final item. Consumers consider the
    /// last item of a finite stream as valid indefinitely otherwise.
    ///
    /// `make_item` is usually a closure, but can be any [`MakeItem`], e.g.
    /// [`DefaultItem`].
    ///
    /// The following marble diagram compares the variants for a non-empty and
    /// an empty input stream. Time passes from left to right, `|` marks the end
    /// of a stream, and `z` is the final item created by `make_item`. It is
    /// yielded as soon as the input stream ended, immediately followed by the
    /// end of the result:
    ///
    /// ```text
    /// input:                   -a--b--|    ---|
    /// end_with:                -a--b--z|   ---z|
    /// end_with_if_nonempty:    -a--b--z|   ---|
    /// default_if_empty_with:   -a--b--|    ---z|
    /// ```
    ///
    /// Equivalent to `chain(stream::once(future::lazy(|_| make_item())))`
    /// with [`futures_util`], but available in variants that depend on whether
    /// the stream was empty.
    ///
    /// See also: [`end_with_if_nonempty()`](Self::end_with_if_nonempty)
    fn end_with<F>(self, make_item: F) -> EndWith<Self, F>
    where
        Self: Sized,
        F: MakeItem<Self::Item>,
    {
        EndWith::new(self, make_item)
    }

    /// Yields a final item after this stream ended, unless it ended without yielding any items.
    ///
    /// Like [`end_with()`](Self::end_with), but an empty stream stays empty, because there
    /// is no last item that could become invalid. See the marble diagram of
    /// [`end_with()`](Self::end_with).
    ///
    /// The item is created by `make_item` only after a non-empty stream ended.
    /// `make_item` is dropped without being invoked if the stream ended empty.
    ///
    /// ```
    /// use futures_stream_ext::StreamExt as _;
    /// use futures_util::{FutureExt as _, StreamExt as _, stream};
    ///
    /// let end_with_if_nonempty = |items: Vec<u32>| {
    ///     stream::iter(items)
    ///         .end_with_if_nonempty(|| 0)
    ///         .collect::<Vec<_>>()
    ///         .now_or_never()
    ///         .unwrap()
    /// };
    /// assert_eq!(end_with_if_nonempty(vec![1, 2]), [1, 2, 0]);
    /// assert_eq!(end_with_if_nonempty(vec![]), []);
    /// ```
    fn end_with_if_nonempty<F>(self, make_item: F) -> EndWith<Self, F>
    where
        Self: Sized,
        F: MakeItem<Self::Item>,
    {
        EndWith::new_if_nonempty(self, make_item)
    }

    /// Yields the default item if this stream ends without yielding any items.
    ///
    /// Yields [`Default::default()`] as a final item if the stream ended before
    /// yielding its first item. Otherwise, the stream is passed through unchanged.
    /// Equivalent to `defaultIfEmpty` in RxJS. See the marble diagram of
    /// [`end_with()`](Self::end_with).
    ///
    /// See also: [`default_if_empty_with()`](Self::default_if_empty_with)
    fn default_if_empty(self) -> EndWith<Self, DefaultItem<Self::Item>>
    where
        Self: Sized,
        Self::Item: Default,
    {
        EndWith::new_if_empty(self, DefaultItem::new())
    }

    /// Yields a single item if this stream ends without yielding any items.
    ///
    /// Yields a final item created by `make_item` if the stream ended before
    /// yielding its first item. Otherwise, the stream is passed through unchanged.
    /// Equivalent to `defaultIfEmpty` in RxJS. See the marble diagram of
    /// [`end_with()`](Self::end_with).
    ///
    /// `make_item` is usually a closure, but can be any [`MakeItem`].
    ///
    /// See also: [`default_if_empty()`](Self::default_if_empty)
    fn default_if_empty_with<F>(self, make_item: F) -> EndWith<Self, F>
    where
        Self: Sized,
        F: MakeItem<Self::Item>,
    {
        EndWith::new_if_empty(self, make_item)
    }
}

impl<St: Stream> StreamExt for St {}

#[cfg(test)]
mod tests;
