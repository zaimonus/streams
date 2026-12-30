from streams import Collector, Stream
from streams import collectors as c


def _product_collector():
    return Collector(
        lambda: 1,
        lambda state, item: state * item,
        lambda state: state,
    )


def test_to_list_and_to_set():
    assert Stream.of(1, 2, 3).collect(c.to_list()) == [1, 2, 3]
    assert Stream.of(1, 2, 2, 3).collect(c.to_set()) == {1, 2, 3}


def test_to_dict():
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
    assert Stream.of("a", "b", "c").collect(c.joining()) == "a, b, c"
    assert Stream.of("a", "b").collect(c.joining("-")) == "a-b"
    assert Stream.of("a", "b").collect(c.joining(", ", "[", "]")) == "[a, b]"
    assert Stream.of().collect(c.joining(", ", "[", "]")) == "[]"


def test_grouping_by():
    words = Stream.of("apple", "avocado", "banana", "blueberry", "cherry")
    assert words.collect(c.grouping_by(lambda w: w[0])) == {
        "a": ["apple", "avocado"],
        "b": ["banana", "blueberry"],
        "c": ["cherry"],
    }
    assert Stream.of().collect(c.grouping_by(lambda x: x)) == {}


def test_grouping_by_with_downstream():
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
    numbers = Stream.of(1, 2, 3, 4, 5)
    assert numbers.collect(c.partitioning_by(lambda x: x % 2 == 0)) == (
        [1, 3, 5],
        [2, 4],
    )
    assert Stream.of().collect(c.partitioning_by(lambda x: x)) == ([], [])


def test_counting():
    assert Stream.of(1, 2, 3).collect(c.counting()) == 3
    assert Stream.of().collect(c.counting()) == 0


def test_summing():
    assert Stream.of(1, 2, 3).collect(c.summing(lambda x: x)) == 6
    assert Stream.of(1, 2).collect(c.summing(lambda x: x * 0.5)) == 1.5
    assert Stream.of().collect(c.summing(lambda x: x)) == 0


def test_mapping():
    assert Stream.of(1, 2, 3).collect(c.mapping(str, c.joining("|"))) == "1|2|3"
    assert Stream.of(1, 2, 3).collect(c.mapping(lambda x: x * 2, c.to_list())) == [
        2,
        4,
        6,
    ]


def test_custom_collector():
    assert Stream.of(2, 3, 4).collect(_product_collector()) == 24
    assert Stream.of().collect(_product_collector()) == 1


def test_collector_state_is_fresh_per_collect():
    collector = c.to_list()
    stream = Stream.of(1, 2)
    first = stream.collect(collector)
    second = stream.collect(collector)
    assert first == second == [1, 2]
    assert first is not second
