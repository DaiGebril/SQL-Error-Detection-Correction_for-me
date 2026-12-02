"""Retry policy: exponential backoff, maximum attempts, then give up (caller sends to DLQ).

Owner: member 2

Only TransientError is retried (e.g. a database or network hiccup).
A bad event (PermanentError or any other exception) is never retried: retrying it gives the same failure.
"""
import random
import time

from . import settings


class TransientError(Exception):
    """Something that may work if we try again."""


class PermanentError(Exception):
    """Something that will never work; send it to the DLQ right away."""


class RetryExhausted(Exception):
    def __init__(self, last_error, attempts):
        super().__init__(f"gave up after {attempts} attempts: {last_error}")
        self.last_error = last_error
        self.attempts = attempts


def backoff_delay(attempt, base=None, cap=None):
    """attempt 1 -> base, 2 -> 2*base, 3 -> 4*base ... capped, with +-20% jitter."""
    base = settings.RETRY_BASE_DELAY_S if base is None else base
    cap = settings.RETRY_MAX_DELAY_S if cap is None else cap
    delay = min(cap, base * 2 ** (attempt - 1))
    return delay * random.uniform(0.8, 1.2)


def call_with_retry(fn, *args, attempts=None, sleep=time.sleep, **kwargs):
    """Runs fn. Retries TransientError up to `attempts` times. Returns (result, attempts_used)."""
    attempts = settings.RETRY_ATTEMPTS if attempts is None else attempts
    for attempt in range(1, attempts + 1):
        try:
            return fn(*args, **kwargs), attempt
        except TransientError as err:
            if attempt == attempts:
                raise RetryExhausted(err, attempt) from err
            sleep(backoff_delay(attempt))
