"""Failures the pipeline is allowed to name. Unexpected bugs stay exceptions."""


class MeridianError(Exception):
    """Base type for expected pipeline failures."""


class RecordError(MeridianError):
    """A record is present but cannot be stored without inventing fields."""


class CursorRegression(MeridianError):
    """A source cursor moved backwards. The page is not applied."""


class SchemaError(MeridianError):
    """The database schema is not the one this code knows how to read."""


class Retryable(MeridianError):
    """A request may be tried again."""


class RateLimited(Retryable):
    pass


class Unavailable(Retryable):
    pass


class RetriesExhausted(MeridianError):
    def __init__(self, last: BaseException, attempts: int):
        super().__init__(f"retries_exhausted after {attempts}: {last}")
        self.last = last
        self.attempts = attempts


class FatalRequest(MeridianError):
    """A request must not be retried."""


class NotAuthorized(FatalRequest):
    pass


class BadRequest(FatalRequest):
    pass


class MissingCredential(FatalRequest):
    pass


def classify_http_status(status: int) -> MeridianError:
    if status == 429:
        return RateLimited(str(status))
    if status >= 500:
        return Unavailable(str(status))
    if status in (401, 403):
        return NotAuthorized(str(status))
    if status >= 400:
        return BadRequest(str(status))
    return Unavailable(str(status))
