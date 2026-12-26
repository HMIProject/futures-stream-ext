// SPDX-FileCopyrightText: The futures-stream-ext authors
// SPDX-License-Identifier: MPL-2.0

use std::task::Poll;

use futures_util::stream;

use crate::{DefaultItem, StreamExt as _, test_util::poll_next};

#[test]
fn default_if_empty_does_not_store_a_function_pointer() {
    assert_eq!(size_of::<DefaultItem<u32>>(), 0);
}

#[test]
fn default_item_can_be_created_and_copied() {
    // `NoDefault` implements neither `Clone` nor `Default`.
    struct NoDefault;

    // Compiles only if `DefaultItem<NoDefault>` is `Copy` and `Default`.
    let default_item = DefaultItem::<NoDefault>::new();
    let default_items = [default_item, default_item, Default::default()];
    assert_eq!(default_items.len(), 3);

    let make_item = DefaultItem::<u32>::default();
    let mut stream = stream::empty().default_if_empty_with(make_item);
    assert_eq!(poll_next(&mut stream), Poll::Ready(Some(0)));
}
