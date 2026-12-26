// SPDX-FileCopyrightText: The futures-stream-ext authors
// SPDX-License-Identifier: MPL-2.0

use std::{pin::pin, time::Duration};

use futures_util::FutureExt as _;

use crate::Sleep;

#[tokio::test(start_paused = true)]
async fn reset_should_not_panic_on_overflow() {
    let mut sleep = pin!(<tokio::time::Sleep as Sleep>::sleep(Duration::ZERO));
    Sleep::reset(sleep.as_mut(), Duration::MAX);
    assert!(sleep.now_or_never().is_none());
}

#[tokio::test(start_paused = true)]
async fn reset_next_period_should_not_panic_on_overflow() {
    let mut sleep = pin!(<tokio::time::Sleep as Sleep>::sleep(Duration::ZERO));
    sleep.as_mut().reset_next_period(Duration::MAX);
    assert!(sleep.now_or_never().is_none());
}
