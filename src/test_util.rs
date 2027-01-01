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

/// Fails to compile if the type of the given value is `Unpin`.
///
/// Must be a macro, because the bounds of a generic function would hide whether
/// the concrete type is `Unpin`.
macro_rules! assert_not_unpin {
    ($value:expr) => {{
        trait AmbiguousIfUnpin<A> {
            fn check(&self) {}
        }
        impl<T> AmbiguousIfUnpin<()> for T {}
        impl<T: Unpin> AmbiguousIfUnpin<u8> for T {}

        // The type parameter of the trait can only be inferred if a single impl applies.
        <_ as AmbiguousIfUnpin<_>>::check(&$value);
    }};
}
pub(crate) use assert_not_unpin;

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

/// Shared queue that feeds a [`queued_stream()`].
pub(crate) fn new_queue<T>(items: impl IntoIterator<Item = T>) -> Rc<RefCell<VecDeque<T>>> {
    Rc::new(RefCell::new(items.into_iter().collect()))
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
