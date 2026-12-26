// SPDX-FileCopyrightText: The futures-stream-ext authors
// SPDX-License-Identifier: MPL-2.0

use std::{
    num::NonZeroUsize,
    task::{Context, Poll},
};

use futures_util::{
    StreamExt as _,
    stream::{self, FusedStream},
};

use crate::{
    StreamExt as _,
    test_util::{WakeFlag, poll_next},
};

#[tokio::test]
async fn should_filter_out_adjacent_duplicates() {
    let input = stream::iter([1, 1, 2, 1, 2, 2, 2, 3, 3]);
    let expected = vec![1, 2, 1, 2, 3];
    let actual = input.dedup().collect::<Vec<_>>().await;
    assert_eq!(expected, actual);
}

#[tokio::test]
async fn should_filter_out_adjacent_items_that_are_equal_by_comparison() {
    let input = stream::iter([1, 2, 3, 5, 6, 6, 8, 1, 2]);
    let expected = vec![1, 3, 5, 8, 1];
    // Compares with the last passed through item, not the last input item.
    let actual = input
        .dedup_by(|last, next: &i32| last.abs_diff(*next) <= 1)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(expected, actual);
}

#[tokio::test]
async fn should_compare_the_last_passed_through_item_with_the_next_item() {
    let input = stream::iter([3, 1, 4, 1, 5, 9, 2, 6]);
    // Discards each item that is less than the last passed through item.
    let expected = vec![3, 4, 5, 9];
    let actual = input
        .dedup_by(|last, next: &i32| next < last)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(expected, actual);
}

#[tokio::test]
async fn should_filter_out_adjacent_items_with_the_same_key() {
    let input = stream::iter([1, 1, 2, 1, 2, 2, 4, 5, 2, 3, 3, 7]);
    let expected = vec![1, 2, 1, 2, 4, 2, 7];
    let actual = input
        .dedup_by_key(|item| item / 2)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(expected, actual);
}

#[tokio::test]
async fn should_pass_through_the_first_item_regardless_of_its_key() {
    let input = stream::iter([0, 0, 1]);
    let expected = vec![0, 1];
    let actual = input.dedup_by_key(|item| *item).collect::<Vec<_>>().await;
    assert_eq!(expected, actual);
}

#[tokio::test]
async fn should_filter_out_adjacent_duplicate_ok_items_by_some_key() {
    let input = stream::iter([
        Ok(1),
        Ok(1),
        Ok(2),
        Err(1),
        Ok(2),
        Err(2),
        Err(2),
        Ok(3),
        Ok(3),
    ]);
    let expected = vec![Ok(1), Ok(2), Err(1), Ok(2), Err(2), Err(2), Ok(3)];
    let actual = input
        .dedup_by_some_key(|result| result.as_ref().ok())
        .collect::<Vec<_>>()
        .await;
    assert_eq!(expected, actual);
}

#[tokio::test]
async fn should_filter_out_adjacent_duplicate_err_items_by_some_key() {
    let input = stream::iter([
        Err(1),
        Err(1),
        Err(2),
        Ok(1),
        Err(2),
        Ok(2),
        Ok(2),
        Err(3),
        Err(3),
    ]);
    let expected = vec![Err(1), Err(2), Ok(1), Err(2), Ok(2), Ok(2), Err(3)];
    let actual = input
        .dedup_by_some_key(|result| result.as_ref().err())
        .collect::<Vec<_>>()
        .await;
    assert_eq!(expected, actual);
}

#[tokio::test]
async fn should_be_terminated_after_a_fused_input_stream_has_finished() {
    async fn assert_terminated_after_finished(mut stream: impl FusedStream + Unpin) {
        assert!(!stream.is_terminated());
        while stream.next().await.is_some() {}
        assert!(stream.is_terminated());
    }
    let items = || stream::iter([1, 1, 2]).fuse();
    let results = || stream::iter([Ok::<_, ()>(1), Err(()), Ok(1)]).fuse();
    assert_terminated_after_finished(items().dedup()).await;
    assert_terminated_after_finished(items().dedup_by(|lhs, rhs| lhs == rhs)).await;
    assert_terminated_after_finished(items().dedup_by_key(|item| *item)).await;
    assert_terminated_after_finished(results().dedup_by_some_key(|result| result.as_ref().ok()))
        .await;
}

#[test]
fn dedup_should_not_yield_to_the_executor_by_default() {
    // Discards 100 duplicates during a single invocation.
    let mut stream = stream::repeat(1).take(100).chain(stream::iter([2])).dedup();
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(1)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(2)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
}

#[test]
fn dedup_should_yield_to_the_executor_after_discarding_items() {
    let (wake_flag, waker) = WakeFlag::new_waker();
    let mut cx = Context::from_waker(&waker);

    // Always ready and yields 100 duplicates. Continues after yielding to the
    // executor.
    let mut stream = stream::repeat(1)
        .take(100)
        .chain(stream::iter([2]))
        .dedup()
        .yield_after(NonZeroUsize::new(32).unwrap());
    assert_eq!(stream.poll_next_unpin(&mut cx), Poll::Ready(Some(1)));
    let mut pending_count = 0;
    let next_item = loop {
        match stream.poll_next_unpin(&mut cx) {
            Poll::Ready(next_item) => break next_item,
            Poll::Pending => {
                assert!(wake_flag.take());
                pending_count += 1;
            }
        }
    };
    assert_eq!(next_item, Some(2));
    assert_eq!(pending_count, 3);
}

#[test]
fn dedup_by_some_key_should_yield_to_the_executor_after_discarding_items() {
    let (wake_flag, waker) = WakeFlag::new_waker();
    let mut cx = Context::from_waker(&waker);

    // Always ready and yields only duplicates after the first item.
    let mut stream = stream::repeat(Ok::<_, ()>(1))
        .dedup_by_some_key(|result| result.as_ref().ok())
        .yield_after(NonZeroUsize::MIN);
    assert_eq!(stream.poll_next_unpin(&mut cx), Poll::Ready(Some(Ok(1))));
    assert_eq!(stream.poll_next_unpin(&mut cx), Poll::Pending);
    assert!(wake_flag.take());
}
