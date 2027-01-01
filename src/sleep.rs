// SPDX-FileCopyrightText: The futures-stream-ext authors
// SPDX-License-Identifier: MPL-2.0

use std::{pin::Pin, time::Duration};

const NANOS_PER_SEC: u128 = Duration::from_secs(1).as_nanos();

pub trait Sleep: Future<Output = ()> + Sized {
    /// Suspends the task for the given duration.
    fn sleep(duration: Duration) -> Self;

    /// Restarts the sleep to elapse after the given duration from now.
    ///
    /// Might be invoked both before and after the sleep has elapsed.
    ///
    /// The default implementation replaces `self` with a new sleep.
    /// Override it if the sleep could be reset more efficiently,
    /// e.g. by reusing an already registered timer.
    fn reset(mut self: Pin<&mut Self>, duration: Duration) {
        self.set(Self::sleep(duration));
    }

    /// Restarts the elapsed sleep for the next period of a fixed schedule.
    ///
    /// The next deadline should be the previous deadline plus `period`,
    /// independent of when the sleep has been polled. Missed periods
    /// should be skipped.
    ///
    /// The default implementation invokes [`reset()`](Self::reset) and
    /// starts the next period from now, i.e. the schedule may drift.
    /// Implementations that know their deadline should override it
    /// by using [`next_period_delay()`].
    fn reset_next_period(self: Pin<&mut Self>, period: Duration) {
        self.reset(period);
    }
}

/// Delay until the next deadline on a fixed schedule with missed periods skipped.
///
/// The `elapsed` argument is the time that has passed since the previous
/// deadline.
///
/// Similar to `tokio::time::MissedTickBehavior::Skip`, but without
/// any tolerance for slightly delayed ticks.
///
/// # Panics
///
/// Panics if `period` is zero.
#[must_use]
pub fn next_period_delay(elapsed: Duration, period: Duration) -> Duration {
    assert!(!period.is_zero());
    if elapsed < period {
        return period.saturating_sub(elapsed);
    }
    // Skip missed periods and align with the schedule.
    let behind_nanos = elapsed.as_nanos() % period.as_nanos();
    // The total nanoseconds of a huge remainder might not fit into `u64`,
    // but its seconds always do.
    let behind = Duration::new(
        u64::try_from(behind_nanos / NANOS_PER_SEC).expect("remainder is less than period"),
        u32::try_from(behind_nanos % NANOS_PER_SEC).expect("less than a second"),
    );
    period.saturating_sub(behind)
}

/// Resets the sleep or creates a new one if none exists yet.
pub(crate) fn reset_or_sleep<S: Sleep>(mut sleep: Pin<&mut Option<S>>, duration: Duration) {
    if let Some(sleep) = sleep.as_mut().as_pin_mut() {
        sleep.reset(duration);
    } else {
        sleep.set(Some(S::sleep(duration)));
    }
}

#[cfg(test)]
mod tests;
