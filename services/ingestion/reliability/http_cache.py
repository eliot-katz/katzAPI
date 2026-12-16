from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from enum import StrEnum

# Defensive upper bound for HTTP delta-seconds.
MAX_DELTA_SECONDS = 2**31 - 1


class CacheFreshnessSource(StrEnum):
    """Origin of the HTTP cache freshness lifetime."""

    SHARED_MAX_AGE = "s-maxage"
    MAX_AGE = "max-age"
    EXPIRES = "expires"


@dataclass(frozen=True, slots=True)
class HttpCacheInfo:
    """Estimated HTTP cache freshness at response reception."""

    age_seconds: float
    freshness_lifetime_seconds: float
    remaining_seconds: float
    expires_at: datetime
    source: CacheFreshnessSource

    @property
    def is_fresh(self) -> bool:
        """Return whether the response is estimated to remain fresh."""

        return self.remaining_seconds > 0


def _parse_delta_seconds(value: str | None) -> int | None:
    """Parse a non-negative HTTP delta-seconds value."""

    if value is None:
        return None

    value = value.strip()

    if not value or not value.isascii() or not value.isdecimal():
        return None

    # Avoid converting arbitrarily large integers.
    normalized = value.lstrip("0") or "0"

    if len(normalized) > 10:
        return MAX_DELTA_SECONDS

    return min(int(normalized), MAX_DELTA_SECONDS)


def _parse_http_date(value: str | None) -> datetime | None:
    """Parse an HTTP date and normalize it to UTC."""

    if not value:
        return None

    try:
        parsed = parsedate_to_datetime(value)

        if parsed.utcoffset() is None:
            return None

        return parsed.astimezone(UTC)

    except (ValueError, TypeError, OverflowError):
        return None


def _parse_cache_control(
    value: str,
) -> dict[str, list[str | None]] | None:
    """Parse cache directives while preserving duplicate values."""

    directives: dict[str, list[str | None]] = {}

    # Split directives without splitting commas inside quoted values.
    parts: list[str] = []
    current: list[str] = []
    quoted = False
    escaped = False

    for character in value:
        if escaped:
            current.append(character)
            escaped = False
            continue

        if quoted and character == "\\":
            current.append(character)
            escaped = True
            continue

        if character == '"':
            quoted = not quoted

        if character == "," and not quoted:
            parts.append("".join(current))
            current = []
        else:
            current.append(character)

    if quoted or escaped:
        return None

    parts.append("".join(current))

    for part in parts:
        name, separator, raw_value = part.strip().partition("=")
        name = name.strip().lower()

        if not name:
            continue

        directive_value = None

        if separator:
            directive_value = raw_value.strip()

            if (
                len(directive_value) >= 2
                and directive_value.startswith('"')
                and directive_value.endswith('"')
            ):
                directive_value = directive_value[1:-1]

        directives.setdefault(name, []).append(directive_value)

    return directives


def _get_freshness_lifetime(
    directives: dict[str, list[str | None]],
    *,
    response_date: datetime | None,
    expires: datetime | None,
) -> tuple[float, CacheFreshnessSource] | None:
    """Determine the advertised shared-cache freshness lifetime."""

    for source in (
        CacheFreshnessSource.SHARED_MAX_AGE,
        CacheFreshnessSource.MAX_AGE,
    ):
        values = directives.get(source.value)

        if values is None:
            continue

        # Ambiguous or invalid freshness directives are not trusted.
        if len(values) != 1:
            return None

        lifetime = _parse_delta_seconds(values[0])

        if lifetime is None:
            return None

        return float(lifetime), source

    if response_date is not None and expires is not None:
        lifetime = max(
            0.0,
            (expires - response_date).total_seconds(),
        )

        return lifetime, CacheFreshnessSource.EXPIRES

    return None


def parse_http_cache(
    headers: Mapping[str, str],
    *,
    received_at: datetime,
) -> HttpCacheInfo | None:
    """Estimate the remaining freshness of a shared HTTP cache.

    Return None when the available cache metadata is insufficient,
    ambiguous, invalid, or requires revalidation.

    This function estimates freshness at reception time. It does not
    guarantee that the upstream cache will serve the response until
    the calculated expiration timestamp.
    """

    if received_at.utcoffset() is None:
        raise ValueError("Response reception timestamp must be timezone-aware")

    received_at = received_at.astimezone(UTC)

    normalized_headers = {name.lower(): value for name, value in headers.items()}

    directives = _parse_cache_control(
        normalized_headers.get("cache-control", ""),
    )

    if directives is None:
        return None

    if any(name in directives for name in ("no-cache", "no-store", "private")):
        return None

    response_date = _parse_http_date(
        normalized_headers.get("date"),
    )

    expires = _parse_http_date(
        normalized_headers.get("expires"),
    )

    freshness = _get_freshness_lifetime(
        directives,
        response_date=response_date,
        expires=expires,
    )

    if freshness is None:
        return None

    lifetime, source = freshness

    age_header = normalized_headers.get("age")
    advertised_age = _parse_delta_seconds(age_header)

    if age_header is not None and advertised_age is None:
        return None

    if advertised_age is None and response_date is None:
        return None

    apparent_age = 0.0

    if response_date is not None:
        apparent_age = max(
            0.0,
            (received_at - response_date).total_seconds(),
        )

    age = max(
        float(advertised_age or 0),
        apparent_age,
    )

    remaining = max(0.0, lifetime - age)

    try:
        expires_at = received_at + timedelta(seconds=remaining)
    except OverflowError:
        return None

    return HttpCacheInfo(
        age_seconds=age,
        freshness_lifetime_seconds=lifetime,
        remaining_seconds=remaining,
        expires_at=expires_at,
        source=source,
    )
