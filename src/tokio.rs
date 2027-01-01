// SPDX-FileCopyrightText: The futures-stream-ext authors
// SPDX-License-Identifier: MPL-2.0

//! [`Sleep`](crate::Sleep) implementation for the Tokio runtime.

use std::{pin::Pin, time::Duration};

use tokio::time::Instant;

/// [`IntervalThrottler`](crate::IntervalThrottler) using [`tokio::time::Sleep`].
pub type TokioIntervalThrottler = crate::IntervalThrottler<tokio::time::Sleep>;

/// The deadline after the given delay from `now`.
///
/// Falls back to a deadline in the far future on overflow, roughly 30 years
/// from `now` like [`tokio::time::sleep()`].
fn deadline_after(now: Instant, delay: Duration) -> Instant {
    const FAR_FUTURE: Duration = Duration::from_hours(24 * 365 * 30);
    now.checked_add(delay).unwrap_or_else(|| now + FAR_FUTURE)
}

impl crate::Sleep for tokio::time::Sleep {
    fn sleep(duration: Duration) -> Self {
        tokio::time::sleep(duration)
    }

    fn reset(self: Pin<&mut Self>, duration: Duration) {
        // Reuses the registered timer.
        tokio::time::Sleep::reset(self, deadline_after(Instant::now(), duration));
    }

    fn reset_next_period(self: Pin<&mut Self>, period: Duration) {
        let now = Instant::now();
        let delay =
            crate::next_period_delay(now.saturating_duration_since(self.deadline()), period);
        tokio::time::Sleep::reset(self, deadline_after(now, delay));
    }

    fn is_overdue(&self) -> bool {
        self.deadline() <= Instant::now()
    }
}

#[cfg(test)]
mod tests;
