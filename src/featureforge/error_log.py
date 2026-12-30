"""Log the failures that the serving service answers with a status (ADR-016)."""

import logging
import threading
import time

INTERVAL_SECONDS = 10.0

_lock = threading.Lock()
# per place and exception class: the time of the last line and the failures left out since
_seen: dict[tuple[str, type[BaseException]], tuple[float, int]] = {}


def log_failure(logger: logging.Logger, place: str, error: BaseException) -> None:
    """Log an error with its traceback, at most once per interval for its place and class.

    A store that is down fails every request. One line per interval states how many
    failures were left out, so the log stays readable.
    """
    key = (place, type(error))
    now = time.monotonic()
    with _lock:
        last, left_out = _seen.get(key, (float("-inf"), 0))
        if now - last < INTERVAL_SECONDS:
            _seen[key] = (last, left_out + 1)
            return
        _seen[key] = (now, 0)
    logger.error(
        "%s failed with %s (%d more since the last line)",
        place,
        type(error).__name__,
        left_out,
        exc_info=(type(error), error, error.__traceback__),
    )
