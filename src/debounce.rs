// SPDX-FileCopyrightText: The futures-stream-ext authors
// SPDX-License-Identifier: MPL-2.0

use std::{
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

pin_project! {
    /// Result of [`StreamExt::debounce_with_sleep()`](crate::StreamExt::debounce_with_sleep).
    #[cfg_attr(
        feature = "tokio",
        doc = "",
        doc = "Also returned by [`StreamExt::debounce()`](crate::StreamExt::debounce)."
    )]
    #[derive(Debug)]
    #[must_use = "streams do nothing unless polled"]
    #[project = DebounceProjection]
    pub struct Debounce<St: Stream, S> {
        // `None` after the input stream ended to release its resources early.
        #[pin]
        stream: Option<St>,

        delay: Duration,

        max_ready_count: NonZeroUsize,

        pending_item: Option<St::Item>,

        // Created on demand and reused afterwards.
        // Always `Some` while `pending_item` is `Some` and `None` after `stream`
        // has finished.
        #[pin]
        sleep: Option<S>,
    }
}

impl<St: Stream, S> Debounce<St, S> {
    pub(crate) const fn new(stream: St, delay: Duration) -> Self {
        Self {
            stream: Some(stream),
            delay,
            max_ready_count: NonZeroUsize::MIN,
            pending_item: None,
            sleep: None,
        }
    }

    /// Yields to the executor after consuming `max_ready_count` consecutive
    /// ready items of the input stream.
    ///
    /// Defaults to [`NonZeroUsize::MIN`]. See
    /// [Polling ready items](crate::StreamExt#polling-ready-items) for how to
    /// choose `max_ready_count`. See
    /// [`StreamExt::debounce_with_sleep()`](crate::StreamExt::debounce_with_sleep)
    /// for how it affects which items are yielded.
    pub const fn yield_after(mut self, max_ready_count: NonZeroUsize) -> Self {
        self.max_ready_count = max_ready_count;
        self
    }
}

impl<St, S> Stream for Debounce<St, S>
where
    St: Stream,
    S: Sleep,
{
    type Item = St::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let DebounceProjection {
            mut stream,
            delay,
            max_ready_count,
            pending_item,
            mut sleep,
        } = self.project();

        // If polled late, a newer item might already be ready after the delay has
        // elapsed. It must not replace the pending item.
        if pending_item.is_some() && poll_delay(sleep.as_mut(), cx).is_ready() {
            return Poll::Ready(pending_item.take());
        }

        let (latest_item, stream_maybe_ready) = poll_input(stream.as_mut(), cx, *max_ready_count);

        // Replace the pending item.
        let restart_delay = latest_item.is_some();
        if restart_delay {
            *pending_item = latest_item;
        }

        if stream.is_none() {
            // Stream has finished. No newer item can arrive that would replace
            // the pending item, so yield it immediately without waiting for the
            // delay to elapse. Ends the stream if no item is pending.
            // Drop the sleep to not wake up the task needlessly later.
            sleep.set(None);
            return Poll::Ready(pending_item.take());
        }

        if restart_delay {
            if delay.is_zero() {
                // No debouncing. Even a sleep with a zero duration might not be
                // ready when polled for the first time.
                return Poll::Ready(pending_item.take());
            }
            reset_or_sleep(sleep.as_mut(), *delay);
        }

        if pending_item.is_none() {
            // New stream items may arrive later.
            return Poll::Pending;
        }

        if poll_delay(sleep, cx).is_ready() {
            return Poll::Ready(pending_item.take());
        }
        pending_and_wake_if(cx, stream_maybe_ready)
    }
}

/// Polls the delay of the pending item.
fn poll_delay<S: Sleep>(sleep: Pin<&mut Option<S>>, cx: &mut Context<'_>) -> Poll<()> {
    let sleep = sleep
        .as_pin_mut()
        .expect("sleep must exist while an item is pending");
    if sleep.is_overdue() {
        return Poll::Ready(());
    }
    sleep.poll(cx)
}

#[cfg(test)]
mod tests;
