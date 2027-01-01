"""Tests for stream creation methods."""

import itertools

import pytest

from streams import Stream


def test_of():
    """Create streams from explicit items."""
    assert Stream.of(1, 2, 3).to_list() == [1, 2, 3]
    assert Stream.of().to_list() == []
    assert Stream.of("a").to_list() == ["a"]


def test_from_iterable_reiterable():
    """Iterate re-iterable inputs afresh on every run."""
    stream = Stream.from_iterable([1, 2, 3])
    assert stream.to_list() == [1, 2, 3]
    assert stream.to_list() == [1, 2, 3]
    assert list(stream) == [1, 2, 3]
    assert stream.map(lambda x: x * 2).to_list() == [2, 4, 6]


def test_from_iterable_one_shot_iterator_is_reusable():
    """Memoize one-shot iterators so streams remain reusable."""
    stream = Stream.from_iterable(iter([1, 2, 3]))
    assert stream.to_list() == [1, 2, 3]
    assert stream.to_list() == [1, 2, 3]
    assert list(stream) == [1, 2, 3]


def test_one_shot_iterator_is_memoized_lazily():
    """Pull and cache items from one-shot iterators only as needed."""
    produced: list[int] = []

    def numbers():
        for i in range(5):
            produced.append(i)
            yield i

    stream = Stream.from_iterable(numbers())
    assert produced == []
    assert stream.limit(2).to_list() == [0, 1]
    assert produced == [0, 1]
    assert stream.to_list() == [0, 1, 2, 3, 4]
    assert produced == [0, 1, 2, 3, 4]
    assert stream.to_list() == [0, 1, 2, 3, 4]


def test_range_variants():
    """Support start, stop, and step arguments like range."""
    assert Stream.range(5).to_list() == [0, 1, 2, 3, 4]
    assert Stream.range(2, 5).to_list() == [2, 3, 4]
    assert Stream.range(1, 10, 3).to_list() == [1, 4, 7]
    assert Stream.range(5, 0, -1).to_list() == [5, 4, 3, 2, 1]
    assert Stream.range(0).to_list() == []
    assert Stream.range(5, 5).to_list() == []
    assert Stream.range(3).to_list() == [0, 1, 2]


def test_range_step_zero_raises():
    """Reject a zero step in range streams."""
    with pytest.raises(ValueError, match=r"must not be zero"):
        Stream.range(0, 5, 0)


def test_generate_is_infinite_and_restarts_supplier_each_run():
    """Generate infinite streams by repeatedly calling the supplier."""
    counter = itertools.count()
    stream = Stream.generate(lambda: next(counter))
    assert stream.limit(3).to_list() == [0, 1, 2]
    assert stream.limit(2).to_list() == [3, 4]


def test_iterate_is_infinite_and_restarts_each_run():
    """Generate infinite streams by repeatedly applying the next function."""
    stream = Stream.iterate(1, lambda x: x * 2)
    assert stream.limit(5).to_list() == [1, 2, 4, 8, 16]
    assert stream.limit(5).to_list() == [1, 2, 4, 8, 16]


def test_stream_is_iterable():
    """Allow direct iteration over a stream."""
    stream = Stream.of(1, 2, 3)
    iterator = iter(stream)
    assert next(iterator) == 1
    assert next(iterator) == 2
    assert list(stream) == [1, 2, 3]
