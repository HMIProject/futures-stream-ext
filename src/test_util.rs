// SPDX-FileCopyrightText: The futures-stream-ext authors
// SPDX-License-Identifier: MPL-2.0

//! Shared, runtime-agnostic test utilities.

use std::{
    cell::RefCell,
    collections::VecDeque,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
};

use futures_util::{StreamExt as _, stream};

pub(crate) fn assert_not_unpin<S>(_future_or_stream: &S) {
    struct Check<T: ?Sized>(std::marker::PhantomData<T>);

    #[expect(dead_code)]
    trait AmbiguousIfUnpin {
        fn assert() {}
    }
    impl<T: ?Sized + Unpin> AmbiguousIfUnpin for Check<T> {}

    trait AmbiguousAlways {
        fn assert() {}
    }
    impl<T: ?Sized> AmbiguousAlways for Check<T> {}

    // Triggers a "multiple applicable items in scope" error ONLY if S: Unpin
    <Check<S>>::assert();
}

pub(crate) struct WakeFlag(AtomicBool);

impl WakeFlag {
    /// Returns the flag and a waker that sets it.
    pub(crate) fn new_waker() -> (Arc<Self>, Waker) {
        let wake_flag = Arc::new(Self(AtomicBool::new(false)));
        let waker = Waker::from(Arc::clone(&wake_flag));
        (wake_flag, waker)
    }

    /// Returns `true` if the waker has been woken, and resets the flag.
    pub(crate) fn take(&self) -> bool {
        self.0.swap(false, Ordering::Relaxed)
    }
}

impl Wake for WakeFlag {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// Stream that yields the items pushed into the queue.
///
/// Never ends for a queue of `u32`. For a queue of `Option<u32>`, `None` ends the stream.
pub(crate) fn queued_stream<T: Into<Option<u32>>>(
    queue: &Rc<RefCell<VecDeque<T>>>,
) -> impl stream::Stream<Item = u32> + Unpin + use<T> {
    let queue = Rc::clone(queue);
    stream::poll_fn(move |_cx| {
        queue
            .borrow_mut()
            .pop_front()
            .map_or(Poll::Pending, |item| Poll::Ready(item.into()))
    })
}

/// Polls the stream once with a no-op waker, distinguishing a pending stream
/// (`Poll::Pending`) from an ended stream (`Poll::Ready(None)`).
pub(crate) fn poll_next<S: stream::Stream + Unpin>(stream: &mut S) -> Poll<Option<S::Item>> {
    stream.poll_next_unpin(&mut Context::from_waker(Waker::noop()))
}
