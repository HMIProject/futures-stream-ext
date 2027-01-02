// SPDX-FileCopyrightText: The futures-stream-ext authors
// SPDX-License-Identifier: MPL-2.0

//! Helpers for polling streams that might be always ready.

use std::{
    num::NonZeroUsize,
    pin::Pin,
    task::{Context, Poll},
};

use futures_util::Stream;

/// Polls the latest ready item from an input stream, and drops the stream as
/// soon as it ended.
///
/// Continues polling the stream while ready, but at most `max_ready_count`
/// times in a row to prevent endless loops for streams that are always ready.
///
/// The input is `None` after the stream ended, i.e. the stream is never polled
/// again after it has finished.
///
/// Returns the last ready item, if any, and whether the stream might still
/// be ready.
pub(crate) fn poll_input<St: Stream>(
    mut input: Pin<&mut Option<St>>,
    cx: &mut Context<'_>,
    max_ready_count: NonZeroUsize,
) -> (Option<St::Item>, bool) {
    let Some(mut stream) = input.as_mut().as_pin_mut() else {
        return (None, false);
    };
    let mut latest_item = None;
    for _ in 0..max_ready_count.get() {
        match stream.as_mut().poll_next(cx) {
            Poll::Ready(Some(next_item)) => latest_item = Some(next_item),
            Poll::Ready(None) => {
                input.set(None);
                return (latest_item, false);
            }
            Poll::Pending => return (latest_item, false),
        }
    }
    (latest_item, true)
}

/// The size hint of an input stream, which is empty after it ended.
///
/// The input is `None` after the stream ended.
pub(crate) fn input_size_hint<St: Stream>(input: Option<&St>) -> (usize, Option<usize>) {
    input.map_or((0, Some(0)), Stream::size_hint)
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
