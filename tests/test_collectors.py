"""Tests for stream collectors."""

from streams import Collector, Stream
from streams import collectors as c


def _product_collector():
    return Collector(
        lambda: 1,
        lambda state, item: state * item,
        lambda state: state,
    )


def test_to_list_and_to_set():
    """Collect elements into lists and sets."""
    assert Stream.of(1, 2, 3).collect(c.to_list()) == [1, 2, 3]
    assert Stream.of(1, 2, 2, 3).collect(c.to_set()) == {1, 2, 3}


def test_to_dict():
    """Collect elements into a dictionary with computed keys and values."""
    words = Stream.of("a", "bb", "cc")
    assert Stream.of(1, 2, 3).collect(c.to_dict(lambda x: x * 10)) == {
        10: 1,
        20: 2,
        30: 3,
    }
    assert words.collect(c.to_dict(lambda w: w, str.upper)) == {
        "a": "A",
        "bb": "BB",
        "cc": "CC",
    }


def test_joining():
    """Join elements with configurable separators, prefixes, and suffixes."""
    assert Stream.of("a", "b", "c").collect(c.joining()) == "a, b, c"
    assert Stream.of("a", "b").collect(c.joining("-")) == "a-b"
    assert Stream.of("a", "b").collect(c.joining(", ", "[", "]")) == "[a, b]"
    assert Stream.of().collect(c.joining(", ", "[", "]")) == "[]"


def test_grouping_by():
    """Group elements by a classifier into lists."""
    words = Stream.of("apple", "avocado", "banana", "blueberry", "cherry")
    assert words.collect(c.grouping_by(lambda w: w[0])) == {
        "a": ["apple", "avocado"],
        "b": ["banana", "blueberry"],
        "c": ["cherry"],
    }
    assert Stream.of().collect(c.grouping_by(lambda x: x)) == {}


def test_grouping_by_with_downstream():
    """Group elements and apply a downstream collector to each group."""
    numbers = Stream.of(1, 2, 3, 4, 5, 6)
    assert numbers.collect(c.grouping_by(lambda x: x % 2, c.summing(lambda x: x))) == {
        1: 9,
        0: 12,
    }
    assert numbers.collect(c.grouping_by(lambda x: x % 2, c.counting())) == {
        1: 3,
        0: 3,
    }
    assert Stream.of("a", "ab", "b").collect(
        c.grouping_by(lambda w: w[0], c.mapping(str.upper, c.joining(",")))
    ) == {"a": "A,AB", "b": "B"}


def test_partitioning_by():
    """Partition elements into matching and non-matching lists."""
    numbers = Stream.of(1, 2, 3, 4, 5)
    assert numbers.collect(c.partitioning_by(lambda x: x % 2 == 0)) == (
        [1, 3, 5],
        [2, 4],
    )
    assert Stream.of().collect(c.partitioning_by(lambda x: x)) == ([], [])


def test_counting():
    """Count elements with a collector."""
    assert Stream.of(1, 2, 3).collect(c.counting()) == 3
    assert Stream.of().collect(c.counting()) == 0


def test_summing():
    """Sum mapped numeric elements with a collector."""
    assert Stream.of(1, 2, 3).collect(c.summing(lambda x: x)) == 6
    assert Stream.of(1, 2).collect(c.summing(lambda x: x * 0.5)) == 1.5
    assert Stream.of().collect(c.summing(lambda x: x)) == 0


def test_mapping():
    """Apply a mapping before a downstream collector."""
    assert Stream.of(1, 2, 3).collect(c.mapping(str, c.joining("|"))) == "1|2|3"
    assert Stream.of(1, 2, 3).collect(c.mapping(lambda x: x * 2, c.to_list())) == [
        2,
        4,
        6,
    ]


def test_custom_collector():
    """Support user-defined collectors."""
    assert Stream.of(2, 3, 4).collect(_product_collector()) == 24
    assert Stream.of().collect(_product_collector()) == 1


def test_collector_state_is_fresh_per_collect():
    """Create fresh collector state for each collect invocation."""
    collector = c.to_list()
    stream = Stream.of(1, 2)
    first = stream.collect(collector)
    second = stream.collect(collector)
    assert first == second == [1, 2]
    assert first is not second
