// SPDX-FileCopyrightText: The futures-stream-ext authors
// SPDX-License-Identifier: MPL-2.0

use std::{
    future::Ready,
    pin::Pin,
    task::{Context, Poll},
};

use futures_util::{
    Stream, StreamExt as _,
    future::Either,
    stream::{self, Empty, FusedStream, Map, Once, Pending},
};
use pin_project_lite::pin_project;

use crate::{CombineLatest, Dedup, DedupBySomeKey, EndWith, MakeItem, StreamExt as _, SwitchMap};

pin_project! {
    /// Stream whose last item remains valid after the stream ended.
    ///
    /// Marks streams at API boundaries, e.g. those returned by data connectors.
    /// Consumers keep the last item of the stream after it ended. A stream whose
    /// last item becomes invalid when it ends, e.g. after the connection has been
    /// lost or after a publisher has been dropped, must yield an invalidating item
    /// before it ends.
    ///
    /// The marker can only be obtained through one of the constructors. Each of them
    /// states why the last item remains valid:
    ///
    /// - [`end_with()`](Self::end_with) and [`end_with_if_nonempty()`](Self::end_with_if_nonempty)
    ///   append an invalidating item, e.g. an error.
    /// - [`ready()`](Self::ready) yields a single item that does not depend on any
    ///   resource that could disappear.
    /// - [`empty()`](Self::empty) and [`pending()`](Self::pending) yield no items.
    /// - [`new()`](Self::new) asserts that the
    ///   last item remains valid. Its call site needs a comment that states why.
    ///
    /// The marker is not preserved by combinators of [`futures_util::StreamExt`].
    /// Combinators that end their result before the input ended or that drop items,
    /// e.g. [`switch_map_scoped()`](crate::StreamExt::switch_map_scoped),
    /// [`combine_latest_scoped()`](crate::StreamExt::combine_latest_scoped),
    /// `take_until()`, or `filter()`, might end the result with an item that does
    /// not remain valid.
    #[derive(Debug)]
    #[must_use = "streams do nothing unless polled"]
    pub struct Latched<St> {
        #[pin]
        stream: St,
    }
}

/// Boxed [`Latched`] stream.
pub type BoxLatched<'a, T> = Latched<Pin<Box<dyn Stream<Item = T> + Send + 'a>>>;

impl<St> Latched<St> {
    /// Marks a stream whose last item remains valid after the stream ended.
    ///
    /// Asserts that either the stream never ends or that its last item remains valid
    /// indefinitely, e.g. because the stream already yields an invalidating item before
    /// it ends. Prefer one of the other constructors, which do not depend on such an
    /// assertion.
    pub const fn new(stream: St) -> Self {
        Self { stream }
    }

    /// Unwraps the inner stream.
    ///
    /// Only needed if the consumer requires a concrete stream type. The marker itself
    /// implements [`Stream`].
    #[must_use]
    pub fn into_inner(self) -> St {
        let Self { stream } = self;
        stream
    }
}

impl<St> Latched<St>
where
    St: Stream,
{
    /// Maps each item without dropping the marker.
    ///
    /// Mapping items one-to-one does not affect the end of the stream. `f` must
    /// map an invalidating item to an invalidating item, e.g. an error to an error.
    pub fn map<T, F>(self, f: F) -> Latched<Map<St, F>>
    where
        F: FnMut(St::Item) -> T,
    {
        let Self { stream } = self;
        Latched {
            stream: stream.map(f),
        }
    }

    /// Boxes the inner stream without dropping the marker.
    pub fn boxed<'a>(self) -> BoxLatched<'a, St::Item>
    where
        St: Send + 'a,
    {
        let Self { stream } = self;
        Latched {
            stream: Box::pin(stream),
        }
    }

    /// Switches to a new latched inner stream for each item without dropping the marker.
    ///
    /// The result ends only after both this stream and the last inner stream ended. Its last
    /// item is then the last item of an inner stream that has been derived from the last item
    /// of this stream, and both remain valid.
    ///
    /// This only holds if each inner stream yields at least one item. Otherwise, the last item
    /// of the result would still be the last item of the previous inner stream, which has been
    /// discarded and might not remain valid. Therefore, `switch_to` returns each inner stream
    /// together with the item that is yielded instead, if the inner stream ends without
    /// yielding any items. The item must invalidate the last item of the previous inner
    /// stream, e.g. an error.
    ///
    /// See also: [`switch_map()`](crate::StreamExt::switch_map),
    /// [`default_if_empty_with()`](crate::StreamExt::default_if_empty_with)
    #[expect(clippy::type_complexity, reason = "only the closure type is opaque")]
    pub fn switch_map<U, E, F>(
        self,
        mut switch_to: F,
    ) -> Latched<SwitchMap<St, EndWith<U, E>, impl FnMut(St::Item) -> EndWith<U, E>>>
    where
        U: Stream,
        E: MakeItem<U::Item>,
        F: FnMut(St::Item) -> (Latched<U>, E),
    {
        let Self { stream } = self;
        Latched {
            stream: stream.switch_map(move |item| {
                let (Latched { stream: inner }, make_item_if_empty) = switch_to(item);
                inner.default_if_empty_with(make_item_if_empty)
            }),
        }
    }

    /// Combines the latest items of this stream and another latched stream without dropping
    /// the marker.
    ///
    /// The result ends only after both input streams ended, or without yielding any items if
    /// either of them ended empty. Its last item is then the pair of the last items of both
    /// input streams, and both remain valid.
    ///
    /// An invalidating item of either input stream, e.g. an error, only invalidates its own
    /// part of the pair.
    ///
    /// See also: [`combine_latest()`](crate::StreamExt::combine_latest)
    pub fn combine_latest<U>(self, other: Latched<U>) -> Latched<CombineLatest<St, U>>
    where
        St::Item: Clone,
        U: Stream,
        U::Item: Clone,
    {
        let Self { stream: first } = self;
        let Latched { stream: second } = other;
        Latched {
            stream: first.combine_latest(second),
        }
    }

    /// Skips subsequent items that are equal without dropping the marker.
    ///
    /// The last item that is yielded equals the last item of this stream.
    ///
    /// See also: [`dedup()`](crate::StreamExt::dedup)
    pub fn dedup(self) -> Latched<Dedup<St>>
    where
        St::Item: Clone + PartialEq,
    {
        let Self { stream } = self;
        Latched {
            stream: stream.dedup(),
        }
    }

    /// Skips subsequent items with equal keys without dropping the marker.
    ///
    /// `key_fn` must only return equal keys for items that are interchangeable, e.g.
    /// equal errors. Then the last item that is yielded can replace the last item of
    /// this stream.
    ///
    /// See also: [`dedup_by_some_key()`](crate::StreamExt::dedup_by_some_key)
    pub fn dedup_by_some_key<K, F>(self, key_fn: F) -> Latched<DedupBySomeKey<St, K, F>>
    where
        K: Clone + PartialEq,
        F: FnMut(&St::Item) -> Option<&K>,
    {
        let Self { stream } = self;
        Latched {
            stream: stream.dedup_by_some_key(key_fn),
        }
    }

    /// Wraps the inner stream into the left variant of [`Either`] without dropping the marker.
    ///
    /// Combine with [`right_stream()`](Self::right_stream) of another latched stream to
    /// return either of two latched stream types.
    pub fn left_stream<B>(self) -> Latched<Either<St, B>>
    where
        B: Stream<Item = St::Item>,
    {
        let Self { stream } = self;
        Latched {
            stream: stream.left_stream(),
        }
    }

    /// Wraps the inner stream into the right variant of [`Either`] without dropping the marker.
    ///
    /// See also: [`left_stream()`](Self::left_stream)
    pub fn right_stream<A>(self) -> Latched<Either<A, St>>
    where
        A: Stream<Item = St::Item>,
    {
        let Self { stream } = self;
        Latched {
            stream: stream.right_stream(),
        }
    }
}

impl<St> Latched<Either<St, St>> {
    /// Unwraps either variant of the same stream type without dropping the marker.
    ///
    /// See also: [`Either::into_inner()`]
    pub fn either_into_inner(self) -> Latched<St> {
        let Self { stream } = self;
        Latched {
            stream: stream.into_inner(),
        }
    }
}

impl<St, F> Latched<EndWith<St, F>>
where
    St: Stream,
    F: MakeItem<St::Item>,
{
    /// Marks a stream whose last item becomes invalid when the stream ends.
    ///
    /// Yields the item created by `make_item` after `stream` ended, which
    /// invalidates the last item of `stream`.
    ///
    /// See also: [`end_with()`](crate::StreamExt::end_with)
    pub fn end_with(stream: St, make_item: F) -> Self {
        Self {
            stream: stream.end_with(make_item),
        }
    }

    /// Like [`end_with()`](Self::end_with), but an empty stream stays empty.
    ///
    /// Without a last item, there is nothing that could become invalid.
    ///
    /// See also: [`end_with_if_nonempty()`](crate::StreamExt::end_with_if_nonempty)
    pub fn end_with_if_nonempty(stream: St, make_item: F) -> Self {
        Self {
            stream: stream.end_with_if_nonempty(make_item),
        }
    }
}

impl<T> Latched<Once<Ready<T>>> {
    /// Yields a single item that remains valid after the stream ended.
    ///
    /// Intended for items that do not depend on any resource that could disappear,
    /// e.g. a constant state, a snapshot, or an error that will not resolve itself.
    pub fn ready(item: T) -> Self {
        Self {
            stream: stream::once(std::future::ready(item)),
        }
    }
}

impl<T> Latched<Empty<T>> {
    /// Ends without yielding any items.
    ///
    /// Without a last item, there is nothing that could become invalid.
    pub fn empty() -> Self {
        Self {
            stream: stream::empty(),
        }
    }
}

impl<T> Latched<Pending<T>> {
    /// Never yields any items and never ends.
    pub fn pending() -> Self {
        Self {
            stream: stream::pending(),
        }
    }
}

impl<St> Stream for Latched<St>
where
    St: Stream,
{
    type Item = St::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.project().stream.poll_next(cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.stream.size_hint()
    }
}

impl<St> FusedStream for Latched<St>
where
    St: FusedStream,
{
    fn is_terminated(&self) -> bool {
        self.stream.is_terminated()
    }
}

#[cfg(test)]
mod tests;
