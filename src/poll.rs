// SPDX-FileCopyrightText: The futures-stream-ext authors
// SPDX-License-Identifier: MPL-2.0

//! Helpers for polling streams that might be always ready.

use std::{
    num::NonZeroUsize,
    pin::Pin,
    task::{Context, Poll},
};

use futures_util::{Stream, stream::Fuse};

/// Polls the latest ready item from the stream.
///
/// Continues polling the stream while ready, but at most `max_ready_count`
/// times in a row to prevent endless loops for streams that are always ready.
/// The fused stream is never polled again after it has finished.
///
/// Returns the last ready item, if any, and whether the stream might still
/// be ready.
pub(crate) fn poll_latest_ready<St: Stream>(
    mut stream: Pin<&mut Fuse<St>>,
    cx: &mut Context<'_>,
    max_ready_count: NonZeroUsize,
) -> (Option<St::Item>, bool) {
    let mut latest_item = None;
    for _ in 0..max_ready_count.get() {
        let Poll::Ready(Some(next_item)) = stream.as_mut().poll_next(cx) else {
            return (latest_item, false);
        };
        latest_item = Some(next_item);
    }
    (latest_item, true)
}

/// Returns `Pending` and wakes the task if the stream might still be ready.
///
/// The self-wake ensures that polling the stream continues. It is not needed
/// when returning `Ready`, because the consumer will poll again anyway.
pub(crate) fn pending_and_wake_if<T>(cx: &mut Context<'_>, stream_maybe_ready: bool) -> Poll<T> {
    if stream_maybe_ready {
        cx.waker().wake_by_ref();
    }
    Poll::Pending
}
