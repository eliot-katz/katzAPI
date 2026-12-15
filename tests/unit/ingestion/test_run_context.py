from uuid import uuid4

import pytest

from services.ingestion.orchestration.context import RunContext
from services.ingestion.orchestration.outcomes import (
    FileProcessingOutcome,
)
from shared.contracts.persistence import RunStatus


@pytest.fixture
def context():
    return RunContext(
        run_id=uuid4(),
        target_id="local:dev:bronze",
    )


def test_initial_context(context):
    assert context.discovered_count == 0
    assert context.processed_count == 0
    assert context.successful_count == 0
    assert context.unresolved_count == 0


def test_completed_run(context):
    context.discovered_count = 3
    context.stored_count = 3

    assert context.final_status() == RunStatus.COMPLETED


def test_completed_run_with_skipped_files(context):
    context.discovered_count = 3
    context.skipped_count = 3

    assert context.final_status() == RunStatus.COMPLETED


def test_completed_run_with_mixed_success(context):
    context.discovered_count = 3
    context.stored_count = 2
    context.skipped_count = 1

    assert context.final_status() == RunStatus.COMPLETED


def test_partial_run(context):
    context.discovered_count = 3
    context.stored_count = 2
    context.failed_count = 1

    assert context.final_status() == RunStatus.PARTIAL


def test_partial_manifest(context):
    context.discovered_count = 2
    context.stored_count = 2
    context.missing_count = 1

    assert context.final_status() == RunStatus.PARTIAL


def test_partial_run_with_deferred_file(context):
    context.discovered_count = 3
    context.stored_count = 2
    context.deferred_count = 1

    assert context.final_status() == RunStatus.PARTIAL


def test_failed_run(context):
    context.discovered_count = 3
    context.failed_count = 3

    assert context.final_status() == RunStatus.FAILED


def test_all_files_deferred(context):
    context.discovered_count = 3
    context.deferred_count = 3

    assert context.final_status() == RunStatus.FAILED


def test_discovery_failure(context):
    context.discovery_failed = True
    context.error_message = "Manifest unavailable"

    assert context.final_status() == RunStatus.FAILED


def test_empty_run(context):
    assert context.final_status() == RunStatus.FAILED


def test_unprocessed_files(context):
    context.discovered_count = 3
    context.stored_count = 1

    with pytest.raises(ValueError, match="unprocessed"):
        context.final_status()


def test_inconsistent_counters(context):
    context.discovered_count = 1
    context.stored_count = 2

    with pytest.raises(ValueError, match="unprocessed"):
        context.final_status()


def test_success_with_execution_error(context):
    context.discovered_count = 1
    context.stored_count = 1
    context.error_message = "Unexpected execution error"

    assert context.final_status() == RunStatus.PARTIAL


@pytest.mark.parametrize(
    ("outcome", "counter"),
    [
        (FileProcessingOutcome.STORED, "stored_count"),
        (FileProcessingOutcome.SKIPPED, "skipped_count"),
        (FileProcessingOutcome.FAILED, "failed_count"),
        (FileProcessingOutcome.DEFERRED, "deferred_count"),
    ],
)
def test_record_outcome(context, outcome, counter):
    context.discovered_count = 1

    context.record_outcome(outcome)

    assert getattr(context, counter) == 1
    assert context.processed_count == 1


def test_record_too_many_outcomes(context):
    context.discovered_count = 1

    context.record_outcome(FileProcessingOutcome.STORED)

    with pytest.raises(ValueError, match="more outcomes"):
        context.record_outcome(FileProcessingOutcome.SKIPPED)


def test_discovery_failure_with_backlog_success(context):
    context.discovery_failed = True
    context.error_message = "Manifest unavailable"

    context.discovered_count = 2
    context.stored_count = 1
    context.skipped_count = 1

    assert context.final_status() == RunStatus.PARTIAL
