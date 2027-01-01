"""A lazy, reusable, Java-style Stream API for Python."""

from collections.abc import Callable, Hashable, Iterable, Iterator
from functools import reduce as _reduce
from itertools import dropwhile, islice
from typing import Any, cast, overload

from streams.collectors import Collector
from streams.exceptions import (
    EmptyReductionError,
    EmptyStreamError,
    NegativeArgumentError,
)

_MISSING = sentinel("_MISSING")


def _memoized_source[T](iterator: Iterator[T]) -> Callable[[], Iterator[T]]:
    """Turn a one-shot iterator into a source that can be iterated repeatedly.

    Items are pulled lazily and cached as they are consumed, so re-iterating
    replays already-seen items before pulling new ones from the underlying
    iterator.
    """
    cache: list[T] = []

    def source() -> Iterator[T]:
        index = 0
        while True:
            if index < len(cache):
                yield cache[index]
                index += 1
                continue
            try:
                item = next(iterator)
            except StopIteration:
                return
            cache.append(item)
            yield item
            index += 1

    return source


class Stream[T]:
    """A lazy sequence of elements with Java-style fluent operations.

    A ``Stream`` is a reusable description of a pipeline: intermediate
    operations are lazy and return a new ``Stream``, and terminal operations
    iterate over a fresh run of the pipeline. Use the classmethods
    :meth:`of`, :meth:`from_iterable`, :meth:`range`, :meth:`generate` and
    :meth:`iterate` to create one.

    One-shot iterators passed to :meth:`from_iterable` are memoized lazily, so
    the resulting stream can still be iterated more than once (at the cost of
    retaining the consumed elements in memory).
    """

    __slots__ = ("_source",)

    def __init__(self, source: Callable[[], Iterator[T]]) -> None:
        """Initialize the stream with a source iterator factory."""
        self._source = source

    # ------------------------------------------------------------------
    # Sources
    # ------------------------------------------------------------------

    @classmethod
    def of[U](cls, *items: U) -> Stream[U]:
        """Create a stream of the given items."""
        return Stream.from_iterable(items)

    @classmethod
    def from_iterable[U](cls, iterable: Iterable[U]) -> Stream[U]:
        """Create a stream from any iterable.

        Re-iterable inputs (lists, tuples, ranges, sets, ...) are iterated
        afresh each time. One-shot iterators and generators are memoized
        lazily so the stream remains reusable.
        """
        if isinstance(iterable, Iterator):
            return Stream(_memoized_source(iterable))
        return Stream(lambda: iter(iterable))

    @classmethod
    def range(cls, start: int, stop: int | None = None, step: int = 1) -> Stream[int]:
        """Create a stream of integers like :class:`range`.

        ``Stream.range(5)`` yields ``0..4``; ``Stream.range(2, 5)`` yields
        ``2, 3, 4``; ``Stream.range(5, 0, -1)`` counts down.
        """
        if stop is None:
            stop = start
            start = 0
        return Stream.from_iterable(range(start, stop, step))

    @classmethod
    def generate[U](cls, supplier: Callable[[], U]) -> Stream[U]:
        """Create an infinite stream by calling ``supplier`` for each element."""

        def source() -> Iterator[U]:
            while True:
                yield supplier()

        return Stream(source)

    @classmethod
    def iterate[U](cls, seed: U, next_fn: Callable[[U], U]) -> Stream[U]:
        """Create an infinite stream: ``seed, next_fn(seed), ...``."""

        def source() -> Iterator[U]:
            current = seed
            while True:
                yield current
                current = next_fn(current)

        return Stream(source)

    # ------------------------------------------------------------------
    # Intermediate operations (lazy)
    # ------------------------------------------------------------------

    def filter(self, predicate: Callable[[T], bool]) -> Stream[T]:
        """Keep only elements for which ``predicate`` is true."""

        def source() -> Iterator[T]:
            for item in self._source():
                if predicate(item):
                    yield item

        return Stream(source)

    def map[U](self, function: Callable[[T], U]) -> Stream[U]:
        """Apply ``function`` to every element."""

        def source() -> Iterator[U]:
            for item in self._source():
                yield function(item)

        return Stream(source)

    def flat_map[U](self, function: Callable[[T], Iterable[U]]) -> Stream[U]:
        """Replace each element with the contents of the iterable it maps to."""

        def source() -> Iterator[U]:
            for item in self._source():
                yield from function(item)

        return Stream(source)

    def distinct(self, key: Callable[[T], Hashable] | None = None) -> Stream[T]:
        """Drop duplicate elements, comparing by ``key`` if given."""

        def source() -> Iterator[T]:
            seen: set[object] = set()
            for item in self._source():
                marker: object = key(item) if key is not None else item
                if marker not in seen:
                    seen.add(marker)
                    yield item

        return Stream(source)

    def sorted(
        self,
        key: Callable[[T], Any] | None = None,
        reverse: bool = False,
    ) -> Stream[T]:
        """Sort elements in ascending order (or descending with ``reverse``).

        Sorting consumes the entire upstream when the pipeline is run, so it
        does not work on infinite streams.
        """

        def source() -> Iterator[T]:
            yield from cast(Any, sorted)(
                cast(Iterable[Any], self._source()), key=key, reverse=reverse
            )

        return Stream(source)

    def peek(self, action: Callable[[T], object]) -> Stream[T]:
        """Run ``action`` on each element as it passes through, returning it."""

        def source() -> Iterator[T]:
            for item in self._source():
                action(item)
                yield item

        return Stream(source)

    def limit(self, max_size: int) -> Stream[T]:
        """Truncate the stream to at most ``max_size`` elements."""
        if max_size < 0:
            raise NegativeArgumentError("limit")

        def source() -> Iterator[T]:
            yield from islice(self._source(), max_size)

        return Stream(source)

    def skip(self, n: int) -> Stream[T]:
        """Discard the first ``n`` elements."""
        if n < 0:
            raise NegativeArgumentError("skip")

        def source() -> Iterator[T]:
            yield from islice(self._source(), n, None)

        return Stream(source)

    def take_while(self, predicate: Callable[[T], bool]) -> Stream[T]:
        """Yield elements until ``predicate`` first returns false."""

        def source() -> Iterator[T]:
            for item in self._source():
                if not predicate(item):
                    return
                yield item

        return Stream(source)

    def drop_while(self, predicate: Callable[[T], bool]) -> Stream[T]:
        """Discard the leading elements for which ``predicate`` is true."""

        def source() -> Iterator[T]:
            yield from dropwhile(predicate, self._source())

        return Stream(source)

    def concat[U](self, other: Stream[U] | Iterable[U]) -> Stream[T | U]:
        """Append the elements of ``other`` after this stream's elements."""
        other_stream: Stream[Any] = (
            other if isinstance(other, Stream) else Stream.from_iterable(other)
        )

        def source() -> Iterator[T | U]:
            yield from self._source()
            yield from other_stream._source()

        return Stream(source)

    def enumerate(self, start: int = 0) -> Stream[tuple[int, T]]:
        """Pair each element with its index, starting at ``start``."""

        def source() -> Iterator[tuple[int, T]]:
            yield from enumerate(self._source(), start)

        return Stream(source)

    def reversed(self) -> Stream[T]:
        """Iterate elements in reverse order.

        Materializes the entire upstream when the pipeline is run.
        """

        def source() -> Iterator[T]:
            yield from reversed(list(self._source()))

        return Stream(source)

    # ------------------------------------------------------------------
    # Terminal operations (eager)
    # ------------------------------------------------------------------

    def to_list(self) -> list[T]:
        """Collect elements into a list."""
        return list(self._source())

    def to_set(self) -> set[T]:
        """Collect elements into a set."""
        return set(self._source())

    @overload
    def to_dict[K](self, key: Callable[[T], K], value: None = None) -> dict[K, T]: ...

    @overload
    def to_dict[K, V](self, key: Callable[[T], K], value: Callable[[T], V]) -> dict[K, V]: ...

    def to_dict[K, V](
        self,
        key: Callable[[T], K],
        value: Callable[[T], V] | None = None,
    ) -> dict[K, Any]:
        """Collect elements into a dict keyed by ``key``.

        Values default to the elements themselves. Later elements overwrite
        earlier ones with the same key.
        """
        if value is None:
            return {key(item): item for item in self._source()}
        return {key(item): value(item) for item in self._source()}

    @overload
    def reduce(self, function: Callable[[T, T], T]) -> T: ...

    @overload
    def reduce[A](self, function: Callable[[A, T], A], initial: A) -> A: ...

    def reduce[A](
        self,
        function: Callable[[Any, T], Any],
        initial: Any = _MISSING,
    ) -> Any:
        """Combine elements with a binary ``function`` (left fold).

        Without ``initial``, the first element seeds the fold and an empty
        stream raises :class:`~streams.exceptions.NoSuchElementError`.
        """
        if initial is _MISSING:
            iterator = self._source()
            try:
                first_item = next(iterator)
            except StopIteration:
                raise EmptyReductionError from None
            return _reduce(function, iterator, first_item)
        return _reduce(function, self._source(), initial)

    def collect[A, R](self, collector: Collector[T, A, R]) -> R:
        """Run ``collector`` over the elements of this stream."""
        return collector.collect(self._source())

    def count(self) -> int:
        """Return the number of elements."""
        return sum(1 for _ in self._source())

    def first(self) -> T:
        """Return the first element, raising if the stream is empty."""
        iterator = self._source()
        try:
            return next(iterator)
        except StopIteration:
            raise EmptyStreamError from None

    def find_first(self) -> T | None:
        """Return the first element, or ``None`` if the stream is empty."""
        return next(self._source(), None)

    def find_any(self) -> T | None:
        """Return any element, or ``None`` if the stream is empty.

        Alias of :meth:`find_first`; there is no parallelism to exploit.
        """
        return self.find_first()

    def any_match(self, predicate: Callable[[T], bool]) -> bool:
        """Whether any element matches ``predicate`` (short-circuits)."""
        return any(predicate(item) for item in self._source())

    def all_match(self, predicate: Callable[[T], bool]) -> bool:
        """Whether all elements match ``predicate`` (short-circuits)."""
        return all(predicate(item) for item in self._source())

    def none_match(self, predicate: Callable[[T], bool]) -> bool:
        """Whether no element matches ``predicate`` (short-circuits)."""
        return not self.any_match(predicate)

    def for_each(self, action: Callable[[T], object]) -> None:
        """Run ``action`` on every element."""
        for item in self._source():
            action(item)

    def min(self, key: Callable[[T], Any] | None = None) -> T | None:
        """Return the minimum element, or ``None`` if the stream is empty."""
        return cast(T | None, cast(Any, min)(self._source(), key=key, default=None))

    def max(self, key: Callable[[T], Any] | None = None) -> T | None:
        """Return the maximum element, or ``None`` if the stream is empty."""
        return cast(T | None, cast(Any, max)(self._source(), key=key, default=None))

    def sum(self) -> float:
        """Sum numeric elements (``0`` for an empty stream)."""
        total: float = 0
        for item in self._source():
            total = total + cast(float, item)
        return total

    def join(self, separator: str = ", ") -> str:
        """Join string elements with ``separator``."""
        return separator.join(cast(Iterable[str], self._source()))

    # ------------------------------------------------------------------
    # Python protocol
    # ------------------------------------------------------------------

    def __iter__(self) -> Iterator[T]:
        """Return a fresh iterator over the stream's elements."""
        return self._source()
