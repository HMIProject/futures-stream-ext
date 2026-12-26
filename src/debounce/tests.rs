// SPDX-FileCopyrightText: The futures-stream-ext authors
// SPDX-License-Identifier: MPL-2.0

use std::{
    num::NonZeroUsize,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use futures_util::{StreamExt as _, stream};

use crate::{Sleep, StreamExt as _, test_util::poll_next};

/// A [`Sleep`] that is ready immediately.
#[derive(Debug)]
struct NoSleep;

impl Future for NoSleep {
    type Output = ();

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        Poll::Ready(())
    }
}

impl Sleep for NoSleep {
    fn sleep(_duration: Duration) -> Self {
        Self
    }
}

#[tokio::test]
async fn debounce_with_sleep_should_only_emit_last_of_ready_items() {
    let actual = stream::iter([1, 2, 3])
        .debounce_with_sleep::<NoSleep>(Duration::ZERO)
        .yield_after(NonZeroUsize::MAX)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(vec![3], actual);
}

#[tokio::test]
async fn debounce_with_sleep_should_limit_polling_of_ready_items() {
    // The input stream is always ready and never finishes.
    let actual = stream::iter(0..)
        .debounce_with_sleep::<NoSleep>(Duration::ZERO)
        .yield_after(NonZeroUsize::new(3).unwrap())
        .take(2)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(vec![2, 5], actual);
}

#[tokio::test]
async fn debounce_with_sleep_should_emit_every_item_with_zero_delay_and_min_ready_count() {
    let actual = stream::iter([1, 2, 3])
        .debounce_with_sleep::<NoSleep>(Duration::ZERO)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(vec![1, 2, 3], actual);
}

#[test]
fn debounce_with_sleep_should_drop_sleep_after_stream_ended() {
    let mut stream = stream::iter([1]).debounce_with_sleep::<NoSleep>(Duration::ZERO);
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(1)));
    assert!(format!("{stream:?}").contains("sleep: Some("));
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
    assert!(format!("{stream:?}").contains("sleep: None"));
}
