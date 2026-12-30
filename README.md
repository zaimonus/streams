# streams

A lazy, reusable, Java-style Stream API for Python 3.15, with no runtime
dependencies.

```python
from streams import Stream, collectors as c

result = (
    Stream.of(1, 2, 3, 4, 5, 6)
    .filter(lambda n: n % 2 == 0)
    .map(lambda n: n * n)
    .to_list()
)  # [4, 16, 36]

Stream.range(0, 100).filter(lambda n: n % 7 == 0).limit(5).collect(c.to_list())
Stream.iterate(1, lambda x: x * 2).limit(10).to_list()
Stream.generate(lambda: "tick").limit(3).to_list()
```

## Design

- **Lazy pipelines.** Intermediate operations (`filter`, `map`, `flat_map`,
  `distinct`, `sorted`, `peek`, `limit`, `skip`, `take_while`, `drop_while`,
  `concat`, `enumerate`, `reversed`) build a new `Stream` and do no work until
  a terminal operation runs.
- **Reusable streams.** A `Stream` is a description of a pipeline, not a
  cursor. Every terminal operation (or `for` loop) starts a fresh run. Streams
  can also be iterated directly with `iter(stream)` / `for x in stream`.
- **Memoized one-shot sources.** Re-iterable inputs to `Stream.from_iterable`
  are iterated afresh each time. Generators and iterators are wrapped in a
  lazy cache so the stream stays reusable; cached items stay in memory, so
  avoid repeatedly re-running a long/infinite one-shot source from the start.
- **Collectors.** `.collect(...)` accepts a `Collector` from `streams.collectors`:
  `to_list`, `to_set`, `to_dict`, `joining`, `grouping_by`, `partitioning_by`,
  `counting`, `summing`, and `mapping`. They compose:

```python
words = Stream.of("apple", "avocado", "banana", "blueberry")

words.collect(c.grouping_by(lambda w: w[0]))
# {'a': ['apple', 'avocado'], 'b': ['banana', 'blueberry']}

words.collect(c.grouping_by(lambda w: w[0], c.joining(", ")))
# {'a': 'apple, avocado', 'b': 'banana, blueberry'}
```

## Sources

| Source | Description |
| --- | --- |
| `Stream.of(*items)` | Stream of the given items |
| `Stream.from_iterable(iterable)` | Stream from any iterable |
| `Stream.range(start, stop=None, step=1)` | Integers, like `range` (stop exclusive) |
| `Stream.generate(supplier)` | Infinite stream by calling `supplier` repeatedly |
| `Stream.iterate(seed, next_fn)` | Infinite stream `seed, next_fn(seed), ...` |

## Terminal operations

`to_list`, `to_set`, `to_dict`, `reduce`, `collect`, `count`, `first`,
`find_first`, `find_any`, `any_match`, `all_match`, `none_match`, `for_each`,
`min`, `max`, `sum`, `join`.

`first()` and `reduce()` without an initial value raise
`NoSuchElementError` on an empty stream. `find_first()`, `min()` and `max()`
return `None` when there is no element.

## Development

Dependencies and the virtual environment are managed with
[uv](https://docs.astral.sh/uv/):

```bash
uv sync              # install runtime + dev dependencies
uv run pytest        # run tests
just                 # list recipes
just check           # lint + typecheck + test
```

`justfile` recipes: `install`, `test`, `lint`, `format`, `typecheck`, `check`,
`build`, `clean`.
