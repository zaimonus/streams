"""Java-style Stream API for Python."""

from streams import collectors
from streams.collectors import Collector
from streams.exceptions import NoSuchElementError
from streams.stream import Stream

__all__ = ["Collector", "NoSuchElementError", "Stream", "collectors"]
