// SPDX-FileCopyrightText: The futures-stream-ext authors
// SPDX-License-Identifier: MPL-2.0

use std::{num::NonZeroUsize, task::Poll};

use futures_util::{
    FutureExt as _, Stream, StreamExt as _,
    stream::{self, FusedStream as _},
};

use crate::{Latched, test_util::poll_next};

fn collect<St: Stream>(stream: St) -> Vec<St::Item> {
    stream.collect::<Vec<_>>().now_or_never().unwrap()
}

#[test]
fn end_with_yields_invalidating_item_after_stream_ended() {
    let items = collect(Latched::end_with(stream::iter([1, 2]), || 0));
    assert_eq!([1, 2, 0], *items);
}

#[test]
fn end_with_if_nonempty_keeps_empty_stream_empty() {
    let items = collect(Latched::end_with_if_nonempty(stream::empty::<i32>(), || 0));
    assert_eq!(Vec::<i32>::new(), items);
}

#[test]
fn switch_map_yields_items_of_last_inner_stream() {
    let items = collect(
        Latched::new(stream::iter([1, 2]))
            .switch_map(|n| (Latched::new(stream::iter([n * 10, n * 10 + 1])), || 0)),
    );
    assert_eq!([10, 20, 21], *items);
}

#[test]
fn switch_map_invalidates_last_item_of_previous_inner_stream_if_inner_stream_is_empty() {
    let items = collect(Latched::new(stream::iter([1, 2])).switch_map(|n| {
        let inner = if n == 1 {
            Latched::new(stream::iter(vec![10]))
        } else {
            Latched::new(stream::iter(vec![]))
        };
        (inner, || 0)
    }));
    assert_eq!([10, 0], *items);
}

#[test]
fn switch_map_exposes_inner_stream_type() {
    let mut stream =
        Latched::<stream::Empty<u32>>::empty().switch_map(|n| (Latched::ready(n), || 0));
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
    assert!(stream.is_terminated());
    let _unused = stream.into_inner().yield_after(NonZeroUsize::MIN);
}

#[test]
fn combine_latest_keeps_marker_and_yields_last_items_of_both_streams() {
    let first = Latched::end_with(stream::iter([1]), || 0);
    let second = Latched::new(stream::iter([10, 20, 30]));
    let combined: Latched<_> = first.combine_latest(second);
    // The last item of the first stream remains in effect after it ended.
    assert_eq!([(1, 10), (0, 20), (0, 30)], *collect(combined));
}

#[test]
fn combine_latest_yields_no_items_if_a_stream_is_empty() {
    let combined = Latched::ready(1).combine_latest(Latched::<stream::Empty<u32>>::empty());
    assert_eq!(Vec::<(i32, u32)>::new(), collect(combined));
}

#[test]
fn dedup_yields_last_item() {
    let items = collect(Latched::new(stream::iter([1, 1, 2, 2])).dedup());
    assert_eq!([1, 2], *items);
}

#[test]
fn either_into_inner_keeps_items_of_both_variants() {
    let left = Latched::ready(1).left_stream().either_into_inner();
    let right = Latched::ready(2).right_stream().either_into_inner();
    let items = collect(left.chain(right));
    assert_eq!([1, 2], *items);
}

#[test]
fn boxed_keeps_items() {
    let items = collect(Latched::ready(1).boxed());
    assert_eq!([1], *items);
}

#[test]
fn map_keeps_marker_and_maps_all_items() {
    let latched: Latched<_> = Latched::end_with(stream::iter([1, 2]), || 0).map(|n| n * 10);
    let items = collect(latched);
    assert_eq!([10, 20, 0], *items);
}

#[test]
fn dedup_by_some_key_yields_equivalent_last_item() {
    let items = collect(
        Latched::new(stream::iter([Ok(1), Ok(1), Err("a"), Err("a")]))
            .dedup_by_some_key(|result| result.as_ref().err()),
    );
    assert_eq!([Ok(1), Ok(1), Err("a")], *items);
}

#[test]
fn ready_yields_single_item_and_is_terminated() {
    let mut stream = Latched::ready(1);
    assert_eq!(stream.size_hint(), (1, Some(1)));
    assert!(!stream.is_terminated());
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(1)));
    assert!(stream.is_terminated());
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
}

#[test]
fn empty_ends_without_items() {
    assert_eq!(
        poll_next(&mut Latched::<stream::Empty<u32>>::empty()),
        Poll::Ready(None)
    );
}

#[test]
fn pending_never_ends() {
    assert_eq!(
        poll_next(&mut Latched::<stream::Pending<u32>>::pending()),
        Poll::Pending
    );
}
