"""`FileTimestamp`: one of the two dates on a `FileMetadata`, parsed on demand."""

from __future__ import annotations

import datetime as _dt
import re
from typing import Tuple, Union

from rociadb_sdk.errors import RociaDbDecodeError

_CONTEXT = "file timestamp"
_MAX_QUOTED_CHARS = 64
_MISSHAPEN = "expected YYYY-MM-DDThh:mm:ss with a Z or +hh:mm offset"
_OFFSET = "expected a Z or +hh:mm offset at the end"
_DIGITS = re.compile(r"[0-9]+")
_EPOCH = _dt.datetime(1970, 1, 1, tzinfo=_dt.UTC)


class FileTimestamp:
    """The raw date string the server sent, with accessors that parse it on demand.

    Both dates are ``string`` on the wire and **nothing in the contract states their
    format**, so `stat_file` never parses them: a server writing another format costs a
    caller one accessor, never the whole call. `as_str` (and ``str()``) hand the raw
    string back verbatim, whatever it is.

    `to_datetime` and `unix_nanos` parse it as **RFC 3339** - a four-digit date, a
    ``T`` (either case) or a single space, a 24-hour time, optional fractional seconds
    of any length (the first nine kept, the rest truncated), and a ``Z``, ``z`` or
    ``+hh:mm`` offset - with every field range-checked against the proleptic Gregorian
    calendar. Anything else, **a missing offset included**, raises
    `RociaDbDecodeError` with ``context == "file timestamp"``. A leap second (``:60``)
    is rejected, because Unix time has no separate instant for it; an instant before
    1970 is supported. Both accessors parse on every call and share one parser.
    """

    __slots__ = ("_raw",)

    def __init__(self, raw: str) -> None:
        self._raw = raw

    def as_str(self) -> str:
        """The raw string the server sent, verbatim."""
        return self._raw

    def __str__(self) -> str:
        return self._raw

    def __repr__(self) -> str:
        return f"FileTimestamp({self._raw!r})"

    def __eq__(self, other: object) -> bool:
        return isinstance(other, FileTimestamp) and other._raw == self._raw

    def __hash__(self) -> int:
        return hash(self._raw)

    def to_datetime(self) -> _dt.datetime:
        """Parse into a timezone-aware UTC `datetime` (microsecond precision, as
        `datetime` allows; `unix_nanos` keeps all nine digits)."""
        seconds, nanos = self._parse()
        try:
            return _EPOCH + _dt.timedelta(seconds=seconds, microseconds=nanos // 1000)
        except OverflowError as exc:
            raise self._error("the instant is outside the range a datetime can represent") from exc

    def unix_nanos(self) -> int:
        """Parse into nanoseconds since the Unix epoch (negative before 1970)."""
        seconds, nanos = self._parse()
        return seconds * 1_000_000_000 + nanos

    def _parse(self) -> Tuple[int, int]:
        parsed = _parse_rfc3339(self._raw)
        if isinstance(parsed, str):
            raise self._error(parsed)
        return parsed

    def _error(self, problem: str) -> RociaDbDecodeError:
        quoted = self._raw[:_MAX_QUOTED_CHARS]
        truncated = " (truncated)" if len(self._raw) > _MAX_QUOTED_CHARS else ""
        return RociaDbDecodeError(_CONTEXT, f"{quoted!r}{truncated}: {problem}")


#: A timestamp accepted where the SDK sends one: a raw string, or a `FileTimestamp`.
TimestampInput = Union[str, FileTimestamp]


def _timestamp_string(value: TimestampInput) -> str:
    return value.as_str() if isinstance(value, FileTimestamp) else value


def _digits(text: str) -> Union[int, None]:
    return int(text) if _DIGITS.fullmatch(text) else None


def _parse_rfc3339(raw: str) -> Union[Tuple[int, int], str]:
    """Parse an RFC 3339 timestamp into (seconds since the epoch, nanoseconds), or
    return what is wrong with it."""
    if not raw.isascii() or len(raw) < 19:
        return _MISSHAPEN
    if raw[4] != "-" or raw[7] != "-" or raw[13] != ":" or raw[16] != ":":
        return _MISSHAPEN
    if raw[10] not in ("T", "t", " "):
        return _MISSHAPEN
    fields = [_digits(raw[0:4]), _digits(raw[5:7]), _digits(raw[8:10])]
    fields += [_digits(raw[11:13]), _digits(raw[14:16]), _digits(raw[17:19])]
    if any(value is None for value in fields):
        return _MISSHAPEN
    year, month, day, hour, minute, second = (int(value) for value in fields if value is not None)

    rest = raw[19:]
    nanos = 0
    if rest.startswith("."):
        tail = rest[1:]
        count = len(tail) - len(tail.lstrip("0123456789"))
        if count == 0:
            return "a decimal point must be followed by at least one digit"
        nanos = int(tail[: min(count, 9)].ljust(9, "0"))
        rest = tail[count:]

    if rest in ("Z", "z"):
        offset = 0
    elif len(rest) == 6 and rest[0] in "+-" and rest[3] == ":":
        hours, minutes = _digits(rest[1:3]), _digits(rest[4:6])
        if hours is None or minutes is None:
            return _OFFSET
        if hours > 23:
            return "offset hour is out of range"
        if minutes > 59:
            return "offset minute is out of range"
        offset = (1 if rest[0] == "+" else -1) * (hours * 3600 + minutes * 60)
    else:
        return _OFFSET

    if not 1 <= month <= 12:
        return "month is out of range"
    if not 1 <= day <= _days_in_month(year, month):
        return "day is out of range for that month"
    if hour > 23:
        return "hour is out of range"
    if minute > 59:
        return "minute is out of range"
    if second > 59:
        return "second is out of range (a leap second is not accepted)"

    seconds = _days_from_civil(year, month, day) * 86_400 + hour * 3600 + minute * 60 + second
    return seconds - offset, nanos


def _days_in_month(year: int, month: int) -> int:
    if month in (1, 3, 5, 7, 8, 10, 12):
        return 31
    if month in (4, 6, 9, 11):
        return 30
    leap = year % 4 == 0 and (year % 100 != 0 or year % 400 == 0)
    return 29 if leap else 28


def _days_from_civil(year: int, month: int, day: int) -> int:
    """Days since 1970-01-01 for a proleptic Gregorian date (Howard Hinnant)."""
    year -= month <= 2
    era = (year if year >= 0 else year - 399) // 400
    year_of_era = year - era * 400
    day_of_year = (153 * (month - 3 if month > 2 else month + 9) + 2) // 5 + day - 1
    day_of_era = year_of_era * 365 + year_of_era // 4 - year_of_era // 100 + day_of_year
    return era * 146_097 + day_of_era - 719_468
