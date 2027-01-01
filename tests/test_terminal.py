"""Tests for eager terminal stream operations."""

import pytest

from streams import NoSuchElementError, Stream


def test_to_list_and_to_set():
    """Collect elements into lists and sets."""
    assert Stream.of(1, 2, 2, 3).to_list() == [1, 2, 2, 3]
    assert Stream.of(1, 2, 2, 3).to_set() == {1, 2, 3}


def test_to_dict():
    """Collect elements into a dictionary with computed keys and values."""
    words = Stream.of("a", "bb", "cc")
    assert words.to_dict(len) == {1: "a", 2: "cc"}
    assert Stream.of("a", "bb").to_dict(lambda w: w, str.upper) == {
        "a": "A",
        "bb": "BB",
    }
    assert Stream.of(1, 1).to_dict(lambda _: "key", lambda x: x + 1) == {"key": 2}
    assert Stream.of().to_dict(lambda x: x) == {}


def test_reduce_with_and_without_initial():
    """Reduce with and without an explicit initial value."""
    assert Stream.of(1, 2, 3, 4).reduce(lambda a, b: a + b) == 10
    assert Stream.of(5).reduce(lambda a, b: a + b) == 5
    assert Stream.of(1, 2, 3).reduce(lambda acc, x: acc + str(x), "") == "123"
    assert Stream.of(1, 2, 3).reduce(lambda acc, x: acc + x, 10) == 16
    assert Stream.of().reduce(lambda acc, x: acc + [x], []) == []
    seen: list[tuple[None, int]] = []
    assert Stream.of(1, 2).reduce(lambda acc, x: seen.append((acc, x)) or acc, None) is None
    assert seen == [(None, 1), (None, 2)]


def test_reduce_without_initial_on_empty_raises():
    """Raise NoSuchElementError when reducing an empty stream without an initial value."""
    with pytest.raises(NoSuchElementError):
        Stream.of().reduce(lambda a, b: a + b)


def test_count():
    """Count the elements in a stream."""
    assert Stream.range(5).count() == 5
    assert Stream.of().count() == 0
    assert Stream.of(1, 2, 2).count() == 3


def test_first():
    """Return the first element or raise on an empty stream."""
    assert Stream.of(1, 2).first() == 1
    with pytest.raises(NoSuchElementError):
        Stream.of().first()


def test_find_first_and_find_any():
    """Return the first or any element, or None when empty."""
    assert Stream.of(1, 2, 3).find_first() == 1
    assert Stream.of(1, 2, 3).find_any() == 1
    assert Stream.of().find_first() is None
    assert Stream.of().find_any() is None


def test_match_operations():
    """Test any, all, and none match operations."""
    numbers = Stream.of(1, 2, 3)
    assert numbers.any_match(lambda x: x == 2)
    assert not numbers.any_match(lambda x: x > 3)
    assert numbers.all_match(lambda x: x > 0)
    assert not numbers.all_match(lambda x: x > 1)
    assert numbers.none_match(lambda x: x > 3)
    assert not numbers.none_match(lambda x: x == 1)


def test_match_operations_on_empty_stream():
    """Apply vacuous truth semantics to match operations on empty streams."""
    assert not Stream.of().any_match(lambda _: True)
    assert Stream.of().all_match(lambda _: False)
    assert Stream.of().none_match(lambda _: True)


def test_for_each():
    """Run an action for every element and return None."""
    seen: list[int] = []
    result = Stream.of(1, 2, 3).for_each(seen.append)
    assert result is None
    assert seen == [1, 2, 3]


def test_min_and_max():
    """Return minimum and maximum elements with optional keys."""
    numbers = Stream.of(3, 1, 2)
    assert numbers.min() == 1
    assert numbers.max() == 3
    words = Stream.of("bbb", "a", "cc")
    assert words.min(key=len) == "a"
    assert words.max(key=len) == "bbb"
    assert Stream.of().min() is None
    assert Stream.of().max() is None


def test_sum():
    """Sum numeric elements, returning zero for an empty stream."""
    assert Stream.of(1, 2, 3).sum() == 6
    assert Stream.of(1.5, 2.5).sum() == 4.0
    assert Stream.of().sum() == 0
    assert Stream.of(1, 2.5).sum() == 3.5


def test_join():
    """Join string elements with a separator."""
    assert Stream.of("a", "b", "c").join() == "a, b, c"
    assert Stream.of("a", "b", "c").join("-") == "a-b-c"
    assert Stream.of().join() == ""
