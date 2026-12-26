// SPDX-FileCopyrightText: The futures-stream-ext authors
// SPDX-License-Identifier: MPL-2.0

use std::{
    num::NonZeroUsize,
    pin::Pin,
    task::{Context, Poll},
};

use futures_util::{StreamExt as _, stream};

use crate::{StreamExt as _, Throttler};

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
