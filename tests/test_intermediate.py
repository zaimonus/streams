"""Tests for lazy intermediate stream operations."""

import pytest

from streams import Stream


def test_filter():
    """Filter elements with a predicate."""
    assert Stream.range(10).filter(lambda x: x % 2 == 0).to_list() == [0, 2, 4, 6, 8]
    assert Stream.of(1, 2, 3).filter(lambda _: False).to_list() == []


def test_map():
    """Transform each element with a function."""
    assert Stream.of(1, 2, 3).map(lambda x: x * x).to_list() == [1, 4, 9]
    assert Stream.of(1, 2, 3).map(str).to_list() == ["1", "2", "3"]


def test_flat_map():
    """Flatten iterables returned by a mapping function."""
    assert Stream.of("ab", "cd").flat_map(list).to_list() == ["a", "b", "c", "d"]
    assert Stream.of([1, 2], [], [3]).flat_map(lambda xs: xs).to_list() == [1, 2, 3]


def test_distinct():
    """Remove duplicate elements, optionally compared by key."""
    assert Stream.of(1, 2, 1, 3, 2).distinct().to_list() == [1, 2, 3]
    words = ["a", "bb", "cc", "ddd", "e"]
    assert Stream.of(*words).distinct(key=len).to_list() == ["a", "bb", "ddd"]


def test_sorted():
    """Sort elements ascending or descending with an optional key."""
    assert Stream.of(3, 1, 2).sorted().to_list() == [1, 2, 3]
    assert Stream.of(3, 1, 2).sorted(reverse=True).to_list() == [3, 2, 1]
    words = ["bbb", "a", "cc"]
    assert Stream.of(*words).sorted(key=len).to_list() == ["a", "cc", "bbb"]
    source = [3, 1, 2]
    assert Stream.from_iterable(source).sorted().to_list() == [1, 2, 3]
    assert source == [3, 1, 2]


def test_peek_passes_elements_through_and_runs_action():
    """Run a side effect for each element without changing the stream."""
    seen: list[int] = []
    assert Stream.of(1, 2, 3).peek(seen.append).map(lambda x: x + 1).to_list() == [
        2,
        3,
        4,
    ]
    assert seen == [1, 2, 3]


def test_limit():
    """Truncate a stream to at most the requested number of elements."""
    assert Stream.range(10).limit(3).to_list() == [0, 1, 2]
    assert Stream.range(3).limit(10).to_list() == [0, 1, 2]
    assert Stream.range(3).limit(0).to_list() == []


def test_skip():
    """Discard the requested number of leading elements."""
    assert Stream.range(5).skip(2).to_list() == [2, 3, 4]
    assert Stream.range(3).skip(10).to_list() == []
    assert Stream.range(3).skip(0).to_list() == [0, 1, 2]


def test_limit_and_skip_reject_negative_values():
    """Reject negative arguments to limit and skip."""
    with pytest.raises(ValueError, match="limit must be non-negative"):
        Stream.of(1).limit(-1)
    with pytest.raises(ValueError, match="skip must be non-negative"):
        Stream.of(1).skip(-1)


def test_take_while():
    """Yield leading elements while a predicate holds."""
    assert Stream.of(1, 2, 5, 1, 2).take_while(lambda x: x < 4).to_list() == [1, 2]
    assert Stream.of(5, 1).take_while(lambda x: x < 4).to_list() == []


def test_drop_while():
    """Discard leading elements while a predicate holds."""
    assert Stream.of(1, 2, 5, 1, 2).drop_while(lambda x: x < 4).to_list() == [5, 1, 2]
    assert Stream.of(1, 2).drop_while(lambda x: x < 4).to_list() == []


def test_concat_with_stream_and_iterable():
    """Concatenate another stream or iterable."""
    assert Stream.of(1, 2).concat(Stream.of(3, 4)).to_list() == [1, 2, 3, 4]
    assert Stream.of(1, 2).concat([3, 4]).to_list() == [1, 2, 3, 4]
    assert Stream.of(1).concat([]).to_list() == [1]


def test_concat_preserves_order():
    """Preserve order when concatenating streams."""
    assert Stream.of(1, 2).concat(Stream.of(3)).to_list() == [1, 2, 3]


def test_enumerate():
    """Pair elements with indices starting from the given offset."""
    assert Stream.of("a", "b", "c").enumerate().to_list() == [
        (0, "a"),
        (1, "b"),
        (2, "c"),
    ]
    assert Stream.of("a", "b").enumerate(start=10).to_list() == [(10, "a"), (11, "b")]


def test_reversed():
    """Iterate elements in reverse order."""
    assert Stream.of(1, 2, 3).reversed().to_list() == [3, 2, 1]
    assert Stream.of(1, 2, 3).reversed().reversed().to_list() == [1, 2, 3]


def test_chaining_and_original_stream_is_unchanged():
    """Chain intermediate operations without mutating the original stream."""
    numbers = Stream.range(10)
    result = numbers.filter(lambda x: x % 2 == 0).map(lambda x: x * x).skip(1).limit(3).to_list()
    assert result == [4, 16, 36]
    assert numbers.to_list() == list(range(10))


def test_intermediate_operations_run_in_order():
    """Run chained intermediate operations in pipeline order."""
    events: list[str] = []
    result = (
        Stream.of(1, 2, 3)
        .peek(lambda x: events.append(f"a{x}"))
        .filter(lambda x: x > 1)
        .peek(lambda x: events.append(f"b{x}"))
        .map(lambda x: x * 10)
        .to_list()
    )
    assert result == [20, 30]
    assert events == ["a1", "a2", "b2", "a3", "b3"]
