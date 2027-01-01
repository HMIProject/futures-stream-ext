// SPDX-FileCopyrightText: The futures-stream-ext authors
// SPDX-License-Identifier: MPL-2.0

use std::{num::NonZeroUsize, pin::pin, task::Poll, time::Duration};

use futures_util::{StreamExt as _, stream};
use tokio::time::{Instant, advance};

use super::test_util::{DefaultResetSleep, collect_with_millis, ms, scheduled_stream};
use crate::{
    Sleep, StreamExt as _,
    test_util::{new_queue, poll_next, queued_stream},
};

#[tokio::test(start_paused = true)]
async fn should_debounce_a_periodic_input_stream() {
    let expected = [
        (10, 0),
        (27, 1),
        (44, 2),
        (61, 3),
        (78, 4),
        (95, 5),
        (112, 6),
        (129, 7),
        (146, 8),
        (163, 9),
    ];
    // Yields an item every 17 ms, i.e. slower than the delay.
    let schedule = (0..).step_by(17).zip(0..expected.len());
    let actual = debounce_schedule(ms(10), schedule, 200).await;
    assert_eq!(expected, actual.as_slice());
}

/// Debounces a finite stream with items that arrive at the given
/// points in time (milliseconds since start) and that ends at
/// `finished_at_millis`.
///
/// Returns the emitted items with their emission time.
async fn debounce_schedule(
    debounce_delay: Duration,
    schedule: impl IntoIterator<Item = (u64, usize)> + Clone,
    finished_at_millis: u64,
) -> Vec<(u128, usize)> {
    debounce_schedule_with_max_ready_count(
        debounce_delay,
        schedule,
        finished_at_millis,
        NonZeroUsize::MIN,
    )
    .await
}

/// Like [`debounce_schedule()`], but with a custom `max_ready_count`.
///
/// Runs both with [`tokio::time::Sleep`] and [`DefaultResetSleep`], which
/// must produce the same results. Debouncing always restarts the delay from
/// now, so both sleeps behave identically regardless of when they are polled.
async fn debounce_schedule_with_max_ready_count(
    debounce_delay: Duration,
    schedule: impl IntoIterator<Item = (u64, usize)> + Clone,
    finished_at_millis: u64,
    max_ready_count: NonZeroUsize,
) -> Vec<(u128, usize)> {
    let collected = debounce_schedule_with_sleep::<tokio::time::Sleep>(
        debounce_delay,
        schedule.clone(),
        finished_at_millis,
        max_ready_count,
    )
    .await;
    assert_eq!(
        collected,
        debounce_schedule_with_sleep::<DefaultResetSleep>(
            debounce_delay,
            schedule,
            finished_at_millis,
            max_ready_count,
        )
        .await
    );
    collected
}

async fn debounce_schedule_with_sleep<S: Sleep>(
    debounce_delay: Duration,
    schedule: impl IntoIterator<Item = (u64, usize)>,
    finished_at_millis: u64,
    max_ready_count: NonZeroUsize,
) -> Vec<(u128, usize)> {
    let started_at = Instant::now();
    let debounced = scheduled_stream(started_at, schedule, finished_at_millis)
        .debounce_with_sleep::<S>(debounce_delay)
        .yield_after(max_ready_count);
    collect_with_millis(started_at, debounced).await
}

#[tokio::test(start_paused = true)]
async fn should_finish_on_empty_input_stream() {
    let actual = debounce_schedule(ms(10), [], 0).await;
    assert_eq!(Vec::<(u128, usize)>::new(), actual);
}

#[tokio::test(start_paused = true)]
async fn should_emit_single_item_after_delay() {
    let actual = debounce_schedule(ms(10), [(5, 0)], 100).await;
    assert_eq!(vec![(15, 0)], actual);
}

#[tokio::test(start_paused = true)]
async fn should_only_emit_the_last_item_of_a_burst() {
    // All items arrive within the delay window of their predecessor.
    // The delay restarts with each item.
    let actual = debounce_schedule(ms(10), [(0, 0), (5, 1), (10, 2), (19, 3)], 100).await;
    assert_eq!(vec![(29, 3)], actual);
}

#[tokio::test(start_paused = true)]
async fn should_only_emit_the_last_item_of_each_burst() {
    let actual = debounce_schedule(
        ms(10),
        [(0, 0), (5, 1), (30, 2), (35, 3), (39, 4), (100, 5)],
        200,
    )
    .await;
    assert_eq!(vec![(15, 1), (49, 4), (110, 5)], actual);
}

#[tokio::test(start_paused = true)]
async fn should_emit_all_items_that_arrive_slower_than_the_delay() {
    let actual = debounce_schedule(ms(10), [(0, 0), (11, 1), (30, 2)], 100).await;
    assert_eq!(vec![(10, 0), (21, 1), (40, 2)], actual);
}

#[tokio::test(start_paused = true)]
async fn should_discard_items_that_are_ready_at_the_same_time() {
    let actual = debounce_schedule(ms(10), [(0, 0), (0, 1), (0, 2), (20, 3), (20, 4)], 100).await;
    assert_eq!(vec![(10, 2), (30, 4)], actual);
}

#[tokio::test(start_paused = true)]
async fn should_emit_the_pending_item_immediately_when_the_input_stream_finishes() {
    // The input stream finishes while the last item is still pending.
    let actual = debounce_schedule(ms(10), [(0, 0), (3, 1)], 6).await;
    assert_eq!(vec![(6, 1)], actual);
}

#[tokio::test(start_paused = true)]
async fn should_emit_the_last_item_immediately_when_the_input_stream_finishes_with_it() {
    // The input stream finishes immediately after the last item.
    let actual = debounce_schedule(ms(10), [(0, 0), (3, 1)], 0).await;
    assert_eq!(vec![(3, 1)], actual);
}

#[tokio::test(start_paused = true)]
async fn should_emit_the_pending_item_after_the_delay_before_the_input_stream_finishes() {
    // The delay of the last item elapses before the input stream finishes.
    let actual = debounce_schedule(ms(10), [(0, 0), (3, 1)], 50).await;
    assert_eq!(vec![(13, 1)], actual);
}

#[tokio::test(start_paused = true)]
async fn should_emit_items_immediately_with_zero_delay() {
    let schedule = [(0, 0), (5, 1), (5, 2), (7, 3)];
    // Items that are ready at the same time are still debounced
    // if they are polled together.
    assert_eq!(
        vec![(0, 0), (5, 2), (7, 3)],
        debounce_schedule_with_max_ready_count(Duration::ZERO, schedule, 100, NonZeroUsize::MAX)
            .await
    );
    // Otherwise each of them is emitted.
    assert_eq!(
        vec![(0, 0), (5, 1), (5, 2), (7, 3)],
        debounce_schedule_with_max_ready_count(Duration::ZERO, schedule, 100, NonZeroUsize::MIN)
            .await
    );
}

/// Uses the real clock. With a paused clock, a sleep with a zero duration is
/// usually ready when polled for the first time.
#[tokio::test]
async fn should_emit_every_ready_item_with_zero_delay_and_a_running_clock() {
    let expected = (0..1000).collect::<Vec<_>>();
    let actual = stream::iter(0..1000)
        .debounce(Duration::ZERO)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(expected, actual);
}

async fn should_emit_an_elapsed_item_if_polled_late_with_sleep<S: Sleep>() {
    let started_at = Instant::now();
    let mut debounced =
        pin!(scheduled_stream(started_at, [(0, 0), (12, 1)], 100).debounce_with_sleep::<S>(ms(10)));
    assert_eq!(Poll::Pending, poll_next(&mut debounced));
    // Both the delay of the first item has elapsed and the second item is ready.
    advance(ms(13)).await;
    assert_eq!(Poll::Ready(Some(0)), poll_next(&mut debounced));
    // The delay of the second item starts when it is received.
    let actual = collect_with_millis(started_at, debounced).await;
    assert_eq!(vec![(23, 1)], actual);
}

#[tokio::test(start_paused = true)]
async fn should_emit_an_elapsed_item_if_polled_late() {
    should_emit_an_elapsed_item_if_polled_late_with_sleep::<tokio::time::Sleep>().await;
    should_emit_an_elapsed_item_if_polled_late_with_sleep::<DefaultResetSleep>().await;
}

/// Uses the real clock. Tokio processes its timers only after the test yields
/// to the runtime.
#[tokio::test]
async fn should_emit_an_elapsed_item_if_the_executor_is_blocked() {
    let queue = new_queue([0]);
    let mut debounced = pin!(queued_stream(&queue).debounce(ms(1)));
    assert_eq!(Poll::Pending, poll_next(&mut debounced));
    std::thread::sleep(ms(2));
    queue.borrow_mut().push_back(1);
    assert_eq!(Poll::Ready(Some(0)), poll_next(&mut debounced));
}

#[tokio::test(start_paused = true)]
async fn should_not_panic_on_overflow_with_a_huge_delay() {
    // The second item restarts the delay.
    let actual = debounce_schedule(Duration::MAX, [(0, 0), (5, 1)], 100).await;
    assert_eq!(vec![(100, 1)], actual);
}
