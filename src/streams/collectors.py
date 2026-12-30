"""Reusable collectors for :meth:`streams.Stream.collect`."""

from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import Any, overload


@dataclass(frozen=True)
class Collector[T, A, R]:
    """Describes how to accumulate stream elements into a final result.

    ``supplier`` creates a fresh mutable accumulator, ``accumulator`` folds one
    element into it (returning the updated accumulator), and ``finisher`` turns
    the accumulator into the final result.
    """

    supplier: Callable[[], A]
    accumulator: Callable[[A, T], A]
    finisher: Callable[[A], R]

    def collect(self, iterable: Iterable[T]) -> R:
        """Run this collector over ``iterable``."""
        state = self.supplier()
        for item in iterable:
            state = self.accumulator(state, item)
        return self.finisher(state)


def _identity[U](value: U) -> U:
    return value


def _append[T](state: list[T], item: T) -> list[T]:
    state.append(item)
    return state


def to_list[T]() -> Collector[T, list[T], list[T]]:
    """Collect elements into a list."""
    return Collector(list, _append, _identity)


def to_set[T]() -> Collector[T, set[T], set[T]]:
    """Collect elements into a set."""

    def add(state: set[T], item: T) -> set[T]:
        state.add(item)
        return state

    return Collector(set, add, _identity)


@overload
def to_dict[T, K](
    key_fn: Callable[[T], K], value_fn: None = None
) -> Collector[T, dict[K, T], dict[K, T]]: ...


@overload
def to_dict[T, K, V](
    key_fn: Callable[[T], K], value_fn: Callable[[T], V]
) -> Collector[T, dict[K, V], dict[K, V]]: ...


def to_dict[T, K](
    key_fn: Callable[[T], K], value_fn: Callable[[T], Any] | None = None
) -> Collector[T, dict[K, Any], dict[K, Any]]:
    """Collect elements into a dict keyed by ``key_fn``.

    Values default to the element itself; later elements overwrite earlier ones
    with the same key.
    """

    def accumulate(state: dict[K, Any], item: T) -> dict[K, Any]:
        state[key_fn(item)] = item if value_fn is None else value_fn(item)
        return state

    return Collector(dict, accumulate, _identity)


def joining(
    separator: str = ", ", prefix: str = "", suffix: str = ""
) -> Collector[str, list[str], str]:
    """Concatenate string elements with ``separator`` and optional affixes."""

    def finish(state: list[str]) -> str:
        return f"{prefix}{separator.join(state)}{suffix}"

    return Collector(list, _append, finish)


@overload
def grouping_by[T, K](
    key_fn: Callable[[T], K],
) -> Collector[T, dict[K, list[T]], dict[K, list[T]]]: ...


@overload
def grouping_by[T, K, A, R](
    key_fn: Callable[[T], K], downstream: Collector[T, A, R]
) -> Collector[T, dict[K, A], dict[K, R]]: ...


def grouping_by[T, K](
    key_fn: Callable[[T], K],
    downstream: Collector[T, Any, Any] | None = None,
) -> Collector[T, dict[K, Any], dict[K, Any]]:
    """Group elements by ``key_fn`` into a dict.

    Without ``downstream`` each bucket is a list. With a ``downstream``
    collector, each bucket is reduced by that collector instead.
    """
    if downstream is None:

        def accumulate_list(state: dict[K, list[T]], item: T) -> dict[K, list[T]]:
            state.setdefault(key_fn(item), []).append(item)
            return state

        return Collector(dict, accumulate_list, _identity)

    collector = downstream

    def accumulate_grouped(state: dict[K, Any], item: T) -> dict[K, Any]:
        key = key_fn(item)
        if key not in state:
            state[key] = collector.supplier()
        state[key] = collector.accumulator(state[key], item)
        return state

    def finish_grouped(state: dict[K, Any]) -> dict[K, Any]:
        return {key: collector.finisher(bucket) for key, bucket in state.items()}

    return Collector(dict, accumulate_grouped, finish_grouped)


def partitioning_by[T](
    predicate: Callable[[T], bool],
) -> Collector[T, tuple[list[T], list[T]], tuple[list[T], list[T]]]:
    """Split elements into ``(falses, trues)`` according to ``predicate``."""

    def supplier() -> tuple[list[T], list[T]]:
        return [], []

    def accumulate(state: tuple[list[T], list[T]], item: T) -> tuple[list[T], list[T]]:
        state[1 if predicate(item) else 0].append(item)
        return state

    return Collector(supplier, accumulate, _identity)


def counting() -> Collector[Any, int, int]:
    """Count elements."""
    return Collector(lambda: 0, lambda state, _item: state + 1, _identity)


def summing[T](fn: Callable[[T], float]) -> Collector[T, float, float]:
    """Sum ``fn(item)`` over all elements."""

    def accumulate(state: float, item: T) -> float:
        return state + fn(item)

    return Collector(lambda: 0, accumulate, _identity)


def mapping[T, U, A, R](
    fn: Callable[[T], U], downstream: Collector[U, A, R]
) -> Collector[T, A, R]:
    """Apply ``fn`` to each element before passing it to ``downstream``."""

    def accumulate(state: A, item: T) -> A:
        return downstream.accumulator(state, fn(item))

    return Collector(downstream.supplier, accumulate, downstream.finisher)
