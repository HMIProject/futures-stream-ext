// SPDX-FileCopyrightText: The futures-stream-ext authors
// SPDX-License-Identifier: MPL-2.0

use std::time::Duration;

use crate::next_period_delay;

#[test]
fn next_period_delay_should_stay_on_schedule() {
    let period = Duration::from_millis(10);
    // Polled immediately or late, but within the next period.
    for (elapsed_millis, expected_millis) in [(0, 10), (1, 9), (9, 1)] {
        assert_eq!(
            Duration::from_millis(expected_millis),
            next_period_delay(Duration::from_millis(elapsed_millis), period)
        );
    }
}

#[test]
fn next_period_delay_should_skip_missed_periods() {
    let period = Duration::from_millis(10);
    for (elapsed_millis, expected_millis) in [(10, 10), (15, 5), (25, 5), (30, 10)] {
        assert_eq!(
            Duration::from_millis(expected_millis),
            next_period_delay(Duration::from_millis(elapsed_millis), period)
        );
    }
}
