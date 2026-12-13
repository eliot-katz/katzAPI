import httpx
import pytest

from services.ingestion.collectors.gdelt import GdeltCollector
from services.ingestion.config import IngestionSettings
from services.ingestion.exceptions import (
    DiscoveryError,
    ManifestParseError,
)
from shared.contracts.ingestion import DatasetType

BASE_URL = "http://data.gdeltproject.org/gdeltv2"

MANIFEST = "\n".join(
    [
        f"1000 {'a' * 32} {BASE_URL}/20261210154500.export.CSV.zip",
        f"2000 {'b' * 32} {BASE_URL}/20261210154500.mentions.CSV.zip",
        f"3000 {'c' * 32} {BASE_URL}/20261210154500.gkg.csv.zip",
    ]
)


@pytest.fixture
def collector():
    with httpx.Client() as client:
        yield GdeltCollector(
            client,
            IngestionSettings(),
        )


def test_parse_complete_manifest(collector):
    batches = collector.parse_manifest(MANIFEST)

    assert len(batches) == 1

    batch = batches[0]

    assert batch.is_manifest_complete
    assert len(batch.files) == 3
    assert batch.files[0].dataset == DatasetType.EVENTS
    assert batch.files[0].expected_size == 1000

    assert str(batch.files[0].url).startswith("https://")


def test_parse_partial_manifest(collector):
    content = MANIFEST.splitlines()[0]

    batch = collector.parse_manifest(content)[0]

    assert not batch.is_manifest_complete
    assert batch.missing_datasets == {
        DatasetType.MENTIONS,
        DatasetType.GKG,
    }


def test_multiple_publication_timestamps(collector):
    lines = MANIFEST.splitlines()

    lines[1] = lines[1].replace(
        "20261210154500",
        "20261210160000",
    )

    batches = collector.parse_manifest("\n".join(lines))

    assert len(batches) == 2


@pytest.mark.parametrize(
    "content",
    [
        "",
        "invalid line",
        MANIFEST.replace("1000", "-1", 1),
        MANIFEST.replace(
            "data.gdeltproject.org",
            "example.com",
        ),
        MANIFEST.replace(
            "export.CSV.zip",
            "unknown.zip",
        ),
        MANIFEST.replace(
            "20261210154500",
            "20261310154500",
        ),
    ],
)
def test_invalid_manifest(collector, content):
    with pytest.raises(ManifestParseError):
        collector.parse_manifest(content)


def test_duplicate_dataset(collector):
    line = MANIFEST.splitlines()[0]

    with pytest.raises(ManifestParseError):
        collector.parse_manifest(f"{line}\n{line}")


def test_discover_latest():
    def handler(request):
        assert request.url.path.endswith("/lastupdate.txt")

        return httpx.Response(
            200,
            text=MANIFEST,
        )

    transport = httpx.MockTransport(handler)

    with httpx.Client(transport=transport) as client:
        collector = GdeltCollector(
            client,
            IngestionSettings(),
        )

        batches = collector.discover_latest()

    assert len(batches) == 1
    assert batches[0].is_manifest_complete


def test_discovery_failure():
    def handler(request):
        return httpx.Response(503)

    transport = httpx.MockTransport(handler)

    with httpx.Client(transport=transport) as client:
        collector = GdeltCollector(
            client,
            IngestionSettings(),
        )

        with pytest.raises(DiscoveryError):
            collector.discover_latest()
