from datetime import UTC, datetime, timedelta, timezone

import pytest

from services.ingestion.reliability.http_cache import (
    MAX_DELTA_SECONDS,
    CacheFreshnessSource,
    parse_http_cache,
)

NOW = datetime(2026, 12, 15, 22, 58, 53, tzinfo=UTC)


def test_parse_real_gdelt_cache_headers():
    headers = {
        "Cache-Control": "public, max-age=3600",
        "Age": "1729",
        "Date": "Tue, 15 Dec 2026 22:30:04 GMT",
        "Expires": "Tue, 15 Dec 2026 23:30:04 GMT",
    }

    result = parse_http_cache(headers, received_at=NOW)

    assert result is not None
    assert result.age_seconds == 1729
    assert result.freshness_lifetime_seconds == 3600
    assert result.remaining_seconds == 1871
    assert result.expires_at == datetime(2026, 12, 15, 23, 30, 4, tzinfo=UTC)
    assert result.source == CacheFreshnessSource.MAX_AGE
    assert result.is_fresh


@pytest.mark.parametrize(
    ("age", "remaining"),
    [
        ("0", 3600),
        ("3494", 106),
        ("2400", 1200),
        ("1729", 1871),
        ("3600", 0),
        ("4000", 0),
    ],
)
def test_remaining_cache_freshness(age, remaining):
    result = parse_http_cache(
        {
            "Cache-Control": "public, max-age=3600",
            "Age": age,
        },
        received_at=NOW,
    )

    assert result is not None
    assert result.remaining_seconds == remaining
    assert result.expires_at == NOW + timedelta(seconds=remaining)
    assert result.is_fresh == (remaining > 0)


def test_shared_max_age_takes_precedence():
    result = parse_http_cache(
        {
            "Cache-Control": "max-age=3600, s-maxage=1800",
            "Age": "300",
        },
        received_at=NOW,
    )

    assert result is not None
    assert result.source == CacheFreshnessSource.SHARED_MAX_AGE
    assert result.freshness_lifetime_seconds == 1800
    assert result.remaining_seconds == 1500


def test_zero_shared_max_age_takes_precedence():
    result = parse_http_cache(
        {
            "Cache-Control": "max-age=3600, s-maxage=0",
            "Age": "0",
        },
        received_at=NOW,
    )

    assert result is not None
    assert result.remaining_seconds == 0
    assert not result.is_fresh


def test_expires_and_date_fallback():
    result = parse_http_cache(
        {
            "Date": "Tue, 15 Dec 2026 22:30:04 GMT",
            "Expires": "Tue, 15 Dec 2026 23:30:04 GMT",
        },
        received_at=NOW,
    )

    assert result is not None
    assert result.source == CacheFreshnessSource.EXPIRES
    assert result.freshness_lifetime_seconds == 3600
    assert result.remaining_seconds == 1871


def test_max_age_takes_precedence_over_expires():
    result = parse_http_cache(
        {
            "Cache-Control": "max-age=7200",
            "Age": "1729",
            "Date": "Tue, 15 Dec 2026 22:30:04 GMT",
            "Expires": "Tue, 15 Dec 2026 23:30:04 GMT",
        },
        received_at=NOW,
    )

    assert result is not None
    assert result.source == CacheFreshnessSource.MAX_AGE
    assert result.remaining_seconds == 5471


def test_apparent_age_takes_precedence_over_age_header():
    result = parse_http_cache(
        {
            "Cache-Control": "max-age=3600",
            "Age": "100",
            "Date": "Tue, 15 Dec 2026 22:30:04 GMT",
        },
        received_at=NOW,
    )

    assert result is not None
    assert result.age_seconds == 1729
    assert result.remaining_seconds == 1871


def test_age_header_takes_precedence_over_apparent_age():
    result = parse_http_cache(
        {
            "Cache-Control": "max-age=3600",
            "Age": "2000",
            "Date": "Tue, 15 Dec 2026 22:30:04 GMT",
        },
        received_at=NOW,
    )

    assert result is not None
    assert result.age_seconds == 2000
    assert result.remaining_seconds == 1600


def test_future_response_date_does_not_create_negative_age():
    result = parse_http_cache(
        {
            "Cache-Control": "max-age=3600",
            "Date": "Tue, 15 Dec 2026 23:00:00 GMT",
        },
        received_at=NOW,
    )

    assert result is not None
    assert result.age_seconds == 0
    assert result.remaining_seconds == 3600


def test_case_insensitive_headers_and_directives():
    result = parse_http_cache(
        {
            "CACHE-CONTROL": "PUBLIC, MAX-AGE=3600",
            "aGe": "600",
        },
        received_at=NOW,
    )

    assert result is not None
    assert result.remaining_seconds == 3000


def test_quoted_max_age():
    result = parse_http_cache(
        {
            "Cache-Control": 'public, max-age="3600"',
            "Age": "600",
        },
        received_at=NOW,
    )

    assert result is not None
    assert result.remaining_seconds == 3000


def test_quoted_extension_with_comma():
    result = parse_http_cache(
        {
            "Cache-Control": 'extension="value,another", max-age=3600',
            "Age": "600",
        },
        received_at=NOW,
    )

    assert result is not None
    assert result.remaining_seconds == 3000


def test_quoted_extension_with_escaped_quote():
    result = parse_http_cache(
        {
            "Cache-Control": 'extension="a\\"b,c", max-age=3600',
            "Age": "600",
        },
        received_at=NOW,
    )

    assert result is not None
    assert result.remaining_seconds == 3000


@pytest.mark.parametrize(
    "directive",
    [
        "no-cache",
        "no-store",
        "private",
        'no-cache="Content-Type"',
        'private="Content-Type"',
    ],
)
def test_cache_directives_requiring_conservative_handling(directive):
    result = parse_http_cache(
        {
            "Cache-Control": f"max-age=3600, {directive}",
            "Age": "600",
        },
        received_at=NOW,
    )

    assert result is None


@pytest.mark.parametrize(
    "value",
    [
        "",
        "-1",
        "+100",
        "abc",
        "1.5",
        "1e3",
        "NaN",
        "Infinity",
        "１２３",
    ],
)
def test_invalid_max_age(value):
    result = parse_http_cache(
        {
            "Cache-Control": f"max-age={value}",
            "Age": "0",
        },
        received_at=NOW,
    )

    assert result is None


@pytest.mark.parametrize(
    "value",
    [
        "",
        "-1",
        "+100",
        "invalid",
        "1.5",
        "NaN",
        "100, 200",
    ],
)
def test_invalid_age(value):
    result = parse_http_cache(
        {
            "Cache-Control": "max-age=3600",
            "Age": value,
        },
        received_at=NOW,
    )

    assert result is None


@pytest.mark.parametrize(
    "cache_control",
    [
        "max-age=3600, max-age=1800",
        "max-age=3600, max-age=3600",
        "s-maxage=1800, s-maxage=900",
        "s-maxage=invalid, max-age=3600",
        "max-age",
        'max-age="3600',
        'extension="unfinished\\',
    ],
)
def test_ambiguous_or_malformed_directives(cache_control):
    result = parse_http_cache(
        {
            "Cache-Control": cache_control,
            "Age": "0",
        },
        received_at=NOW,
    )

    assert result is None


@pytest.mark.parametrize(
    "headers",
    [
        {},
        {"Age": "600"},
        {"Cache-Control": "public"},
        {"Cache-Control": "max-age=3600"},
        {"Cache-Control": "max-age=3600", "Date": "invalid"},
        {"Expires": "Tue, 15 Dec 2026 23:30:04 GMT"},
        {
            "Date": "invalid",
            "Expires": "Tue, 15 Dec 2026 23:30:04 GMT",
        },
        {
            "Date": "Tue, 15 Dec 2026 22:30:04 GMT",
            "Expires": "invalid",
        },
        {
            "Date": "Tue, 15 Dec 2026 22:30:04",
            "Expires": "Tue, 15 Dec 2026 23:30:04 GMT",
        },
    ],
)
def test_insufficient_cache_metadata(headers):
    assert parse_http_cache(headers, received_at=NOW) is None


def test_expires_before_date():
    result = parse_http_cache(
        {
            "Date": "Tue, 15 Dec 2026 22:30:04 GMT",
            "Expires": "Tue, 15 Dec 2026 22:00:00 GMT",
        },
        received_at=NOW,
    )

    assert result is not None
    assert result.freshness_lifetime_seconds == 0
    assert result.remaining_seconds == 0
    assert not result.is_fresh


@pytest.mark.parametrize(
    "value",
    [
        "2147483648",
        "999999999999999999999999999999999",
        "9" * 5000,
    ],
)
def test_excessive_delta_seconds_are_bounded(value):
    result = parse_http_cache(
        {
            "Cache-Control": f"max-age={value}",
            "Age": "0",
        },
        received_at=NOW,
    )

    assert result is not None
    assert result.freshness_lifetime_seconds == MAX_DELTA_SECONDS


def test_delta_seconds_with_leading_zeros():
    result = parse_http_cache(
        {
            "Cache-Control": "max-age=000000000000000003600",
            "Age": "000600",
        },
        received_at=NOW,
    )

    assert result is not None
    assert result.remaining_seconds == 3000


def test_excessive_age_expires_cache():
    result = parse_http_cache(
        {
            "Cache-Control": "max-age=3600",
            "Age": "9" * 5000,
        },
        received_at=NOW,
    )

    assert result is not None
    assert result.age_seconds == MAX_DELTA_SECONDS
    assert result.remaining_seconds == 0


def test_naive_reception_timestamp_is_rejected():
    with pytest.raises(ValueError, match="timezone-aware"):
        parse_http_cache(
            {},
            received_at=datetime(2026, 12, 15, 23, 0),
        )


def test_reception_timestamp_is_normalized_to_utc():
    local_timezone = timezone(timedelta(hours=1))

    result = parse_http_cache(
        {
            "Cache-Control": "max-age=3600",
            "Age": "1729",
        },
        received_at=NOW.astimezone(local_timezone),
    )

    assert result is not None
    assert result.expires_at.tzinfo == UTC
    assert result.expires_at == NOW + timedelta(seconds=1871)


def test_expiration_timestamp_overflow():
    result = parse_http_cache(
        {
            "Cache-Control": "max-age=3600",
            "Age": "0",
        },
        received_at=datetime.max.replace(tzinfo=UTC),
    )

    assert result is None
