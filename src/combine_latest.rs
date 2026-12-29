// SPDX-FileCopyrightText: The futures-stream-ext authors
// SPDX-License-Identifier: MPL-2.0

use std::{
    num::NonZeroUsize,
    pin::Pin,
    task::{Context, Poll},
};

use futures_util::{
    Stream, StreamExt as _,
    stream::{Fuse, FusedStream},
};
use pin_project_lite::pin_project;

use crate::poll::{pending_and_wake_if, poll_input};

#[cfg(doc)]
use super::StreamExt;

/// When the stream ends.
#[derive(Debug, Clone, Copy)]
enum Mode {
    /// After both input streams ended, i.e. the latest item of an input stream
    /// that ended remains in effect while the other one continues.
    Latched,
    /// As soon as either input stream ended.
    Scoped,
}

pin_project! {
    /// Stream returned by [`StreamExt::combine_latest()`] and
    /// [`StreamExt::combine_latest_scoped()`].
    #[derive(Debug)]
    #[must_use = "streams do nothing unless polled"]
    pub struct CombineLatest<St1: Stream, St2: Stream> {
        // `None` after the input stream ended, or after the combined stream ended,
        // to release its resources early.
        #[pin]
        first: Option<Fuse<St1>>,
        #[pin]
        second: Option<Fuse<St2>>,

        // `None` until the input stream yielded its first item.
        latest_first: Option<St1::Item>,
        latest_second: Option<St2::Item>,

        mode: Mode,

        max_ready_count: NonZeroUsize,
    }
}

impl<St1: Stream, St2: Stream> CombineLatest<St1, St2> {
    pub(super) fn new(first: St1, second: St2) -> Self {
        Self::with_mode(first, second, Mode::Latched)
    }

    pub(super) fn new_scoped(first: St1, second: St2) -> Self {
        Self::with_mode(first, second, Mode::Scoped)
    }

    fn with_mode(first: St1, second: St2, mode: Mode) -> Self {
        Self {
            first: Some(first.fuse()),
            second: Some(second.fuse()),
            latest_first: None,
            latest_second: None,
            mode,
            max_ready_count: NonZeroUsize::MIN,
        }
    }

    /// Yields to the executor after consuming `max_ready_count` consecutive
    /// ready items of an input stream.
    ///
    /// Defaults to [`NonZeroUsize::MIN`]. See
    /// [Polling ready items](crate::StreamExt#polling-ready-items) for how to
    /// choose `max_ready_count`. See
    /// [`StreamExt::combine_latest()`](crate::StreamExt::combine_latest)
    /// for how it affects which items are yielded. For
    /// [`StreamExt::combine_latest_scoped()`](crate::StreamExt::combine_latest_scoped)
    /// it also affects when the end of an input stream is observed, and thereby
    /// whether the last items are still combined and yielded.
    pub const fn yield_after(mut self, max_ready_count: NonZeroUsize) -> Self {
        self.max_ready_count = max_ready_count;
        self
    }

    /// Whether the combined stream ended or will end without yielding
    /// further items.
    const fn is_done(&self) -> bool {
        let first_ended = self.first.is_none();
        let second_ended = self.second.is_none();
        match self.mode {
            Mode::Latched => {
                // An input stream that ended empty never provides an item to combine.
                let first_done = first_ended && (second_ended || self.latest_first.is_none());
                let second_done = second_ended && self.latest_second.is_none();
                first_done || second_done
            }
            Mode::Scoped => first_ended || second_ended,
        }
    }

    /// Drops both input streams and their latest items after the combined
    /// stream ended.
    fn release(self: Pin<&mut Self>) {
        let mut this = self.project();
        this.first.set(None);
        this.second.set(None);
        *this.latest_first = None;
        *this.latest_second = None;
    }
}

/// The size hint of an input stream, which is empty after it ended.
fn input_size_hint<St: Stream>(input: Option<&Fuse<St>>) -> (usize, Option<usize>) {
    input.map_or((0, Some(0)), Stream::size_hint)
}

impl<St1, St2> Stream for CombineLatest<St1, St2>
where
    St1: Stream,
    St1::Item: Clone,
    St2: Stream,
    St2::Item: Clone,
{
    type Item = (St1::Item, St2::Item);

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.as_mut().project();

        // Consume the ready items of both input streams, but at most
        // `max_ready_count` each, to prevent an endless loop for an input
        // stream that is always ready. Only the latest ones are combined.
        let max_ready_count = *this.max_ready_count;
        let (first_item, first_maybe_ready) = poll_input(this.first, cx, max_ready_count);
        let (second_item, second_maybe_ready) = poll_input(this.second, cx, max_ready_count);
        let maybe_ready = first_maybe_ready || second_maybe_ready;
        let updated = first_item.is_some() || second_item.is_some();
        if let Some(item) = first_item {
            *this.latest_first = Some(item);
        }
        if let Some(item) = second_item {
            *this.latest_second = Some(item);
        }

        let is_done = self.is_done();
        // In `Mode::Scoped` an update that arrived together with the end of an
        // input stream is discarded.
        let discard_update = is_done && matches!(self.mode, Mode::Scoped);
        let next_item = if updated && !discard_update {
            self.latest_first
                .as_ref()
                .zip(self.latest_second.as_ref())
                .map(|(first, second)| (first.clone(), second.clone()))
        } else {
            None
        };
        if is_done {
            // Neither the input streams nor the latest items are needed anymore.
            self.release();
            // Yield the final update, if any. The stream ends afterwards.
            return Poll::Ready(next_item);
        }
        if next_item.is_some() {
            return Poll::Ready(next_item);
        }
        // Woken up by the input streams, or by ourselves if they might still be ready.
        pending_and_wake_if(cx, maybe_ready)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        // Both input streams have been released if the combined stream ended.
        // Every item requires at least one new item of an input stream.
        let (_, first_upper) = input_size_hint(self.first.as_ref());
        let (_, second_upper) = input_size_hint(self.second.as_ref());
        let upper = first_upper
            .zip(second_upper)
            .and_then(|(first, second)| first.checked_add(second));
        (0, upper)
    }
}

impl<St1, St2> FusedStream for CombineLatest<St1, St2>
where
    St1: Stream,
    St1::Item: Clone,
    St2: Stream,
    St2::Item: Clone,
{
    fn is_terminated(&self) -> bool {
        self.is_done()
    }
}

#[cfg(test)]
mod tests;
