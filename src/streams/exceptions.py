"""Exceptions raised by the streams package."""


class NoSuchElementError(Exception):
    """Raised when a terminal operation requires an element but the stream is empty."""
