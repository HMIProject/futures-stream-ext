// SPDX-FileCopyrightText: The futures-stream-ext authors
// SPDX-License-Identifier: MPL-2.0

use std::{
    num::NonZeroUsize,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll},
    time::Duration,
};

use futures_util::{StreamExt as _, stream};

use crate::{
    Sleep, StreamExt as _,
    test_util::{new_queue, poll_next, queued_stream},
};

/// A [`Sleep`] that is ready immediately.
type NoSleep = std::future::Ready<()>;

impl Sleep for NoSleep {
    fn sleep(_duration: Duration) -> Self {
        std::future::ready(())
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
fn debounce_with_sleep_should_not_sleep_with_zero_delay() {
    /// A [`Sleep`] that must not be used.
    #[derive(Debug)]
    enum NeverSleep {}

    impl Future for NeverSleep {
        type Output = ();

        fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
            match *self {}
        }
    }

    impl Sleep for NeverSleep {
        fn sleep(duration: Duration) -> Self {
            panic!("should not sleep for {duration:?}");
        }
    }

    let queue = new_queue([1, 2]);
    let mut stream = queued_stream(&queue).debounce_with_sleep::<NeverSleep>(Duration::ZERO);
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(1)));
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(2)));
    assert_eq!(poll_next(&mut stream), Poll::Pending);
}

#[test]
fn debounce_with_sleep_should_drop_sleep_after_stream_ended() {
    let mut stream = stream::iter([1]).debounce_with_sleep::<NoSleep>(Duration::from_millis(1));
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(1)));
    assert!(format!("{stream:?}").contains("sleep: Some("));
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
    assert!(format!("{stream:?}").contains("sleep: None"));
}

#[test]
fn debounce_with_sleep_should_drop_input_stream_when_yielding_last_item() {
    let queue = new_queue([Some(1), None]);
    let mut stream = queued_stream(&queue)
        .debounce_with_sleep::<NoSleep>(Duration::ZERO)
        .yield_after(NonZeroUsize::MAX);
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(1)));
    assert_eq!(Rc::strong_count(&queue), 1);
    assert_eq!(poll_next(&mut stream), Poll::Ready(None));
}
