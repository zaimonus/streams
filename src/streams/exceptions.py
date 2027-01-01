"""Exceptions raised by the streams package."""


class NoSuchElementError(Exception):
    """Raised when a terminal operation requires an element but the stream is empty."""


class EmptyStreamError(NoSuchElementError):
    """Raised when a terminal operation requires an element from an empty stream."""

    def __init__(self) -> None:
        """Initialize the error with the standard empty-stream message."""
        super().__init__("stream is empty")


class EmptyReductionError(NoSuchElementError):
    """Raised when reducing an empty stream without an initial value."""

    def __init__(self) -> None:
        """Initialize the error with the standard empty-reduction message."""
        super().__init__("cannot reduce an empty stream without an initial value")


class InvalidArgumentError(ValueError):
    """Raised when an operation receives an invalid argument."""


class NegativeArgumentError(InvalidArgumentError):
    """Raised when a non-negative integer argument receives a negative value."""

    def __init__(self, name: str) -> None:
        """Initialize the error with the argument name and its constraint."""
        super().__init__(f"{name} must be non-negative")
