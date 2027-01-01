"""Tests for lazy stream evaluation."""

from streams import Stream


def test_creating_pipeline_does_not_iterate_source():
    """Creating a pipeline does not consume the underlying source."""
    calls: list[int] = []

    def source():
        for i in range(5):
            calls.append(i)
            yield i

    pipeline = (
        Stream.from_iterable(source())
        .filter(lambda x: x % 2 == 0)
        .map(lambda x: x * 10)
        .peek(lambda _: None)
    )
    assert calls == []
    assert pipeline.to_list() == [0, 20, 40]
    assert calls == [0, 1, 2, 3, 4]


def test_each_terminal_reruns_the_pipeline():
    """Each terminal operation runs the pipeline from the start."""
    calls: list[int] = []
    stream = Stream.range(3).peek(calls.append)
    assert calls == []
    assert stream.to_list() == [0, 1, 2]
    assert stream.to_list() == [0, 1, 2]
    assert calls == [0, 1, 2, 0, 1, 2]


def test_limit_stops_pulling_from_upstream():
    """Limit stops consuming upstream elements once satisfied."""
    seen: list[int] = []
    result = Stream.range(100).peek(seen.append).limit(3).to_list()
    assert result == [0, 1, 2]
    assert seen == [0, 1, 2]


def test_take_while_stops_at_first_failure():
    """Take-while stops after the first element failing the predicate."""
    seen: list[int] = []
    result = Stream.range(100).peek(seen.append).take_while(lambda x: x < 3).to_list()
    assert result == [0, 1, 2]
    assert seen == [0, 1, 2, 3]


def test_infinite_stream_with_limit():
    """Limit and skip make infinite streams finite to consume."""
    assert Stream.generate(lambda: 7).limit(4).to_list() == [7, 7, 7, 7]
    assert Stream.iterate(1, lambda x: x + 1).skip(5).limit(3).to_list() == [6, 7, 8]


def test_short_circuit_terminals_on_infinite_stream():
    """Short-circuit terminal operations work on infinite streams."""
    pulled: list[int] = []
    naturals = Stream.generate(lambda: len(pulled)).peek(pulled.append)

    assert naturals.any_match(lambda x: x == 3)
    assert pulled == [0, 1, 2, 3]

    pulled.clear()
    assert not naturals.all_match(lambda x: x < 3)
    assert pulled == [0, 1, 2, 3]

    pulled.clear()
    assert naturals.find_first() == 0
    assert pulled == [0]


def test_lazy_concat_does_not_touch_second_stream_until_needed():
    """Concat does not consume the second stream before the first is exhausted."""
    first_seen: list[int] = []
    second_seen: list[int] = []
    first = Stream.range(3).peek(first_seen.append)
    second = Stream.range(3, 6).peek(second_seen.append)
    combined = first.concat(second)

    assert combined.limit(2).to_list() == [0, 1]
    assert first_seen == [0, 1]
    assert second_seen == []

    first_seen.clear()
    second_seen.clear()
    assert combined.to_list() == [0, 1, 2, 3, 4, 5]
    assert first_seen == [0, 1, 2]
    assert second_seen == [3, 4, 5]


def test_interleaved_iterators_over_memoized_source():
    """Independent iterators over a memoized source do not interfere."""
    stream = Stream.from_iterable(iter([1, 2, 3]))
    first = iter(stream)
    second = iter(stream)

    assert next(first) == 1
    assert next(second) == 1
    assert next(first) == 2
    assert list(second) == [2, 3]
    assert list(stream) == [1, 2, 3]
