from unittest.mock import MagicMock, patch

import pytest

from services.ingestion.config import IngestionSettings
from services.ingestion.main import (
    ExitCode,
    build_s3_client,
    build_target,
    main,
    run_ingestion,
    validate_runtime_configuration,
)
from shared.contracts.ingestion import DataSource

MODULE = "services.ingestion.main"


@pytest.fixture
def settings(tmp_path):
    return IngestionSettings(
        _env_file=None,
        environment="test",
        storage_backend="local",
        s3_endpoint_url="http://localhost:9000",
        s3_region="eu-north-1",
        s3_access_key="test-access-key",
        s3_secret_key="test-secret-key",
        s3_bucket_bronze="test-bronze",
        aws_profile=None,
        postgres_host="localhost",
        postgres_port=5432,
        postgres_db="industriascope_test",
        postgres_user="test-user",
        postgres_password="test-password",
        postgres_connect_timeout=5,
        download_directory=tmp_path,
    )


@pytest.fixture
def dependencies():
    with (
        patch(f"{MODULE}.create_s3_client") as s3_factory,
        patch(f"{MODULE}.S3StorageBackend") as storage_factory,
        patch(f"{MODULE}.httpx.Client") as http_factory,
        patch(f"{MODULE}.GdeltCollector") as collector_factory,
        patch(f"{MODULE}.PostgresIngestionRepository") as repository_factory,
        patch(f"{MODULE}.IngestionOrchestrator") as orchestrator_factory,
    ):
        http_client = MagicMock()

        http_factory.return_value.__enter__.return_value = http_client

        yield {
            "s3_factory": s3_factory,
            "s3_client": s3_factory.return_value,
            "storage_factory": storage_factory,
            "storage": storage_factory.return_value,
            "http_factory": http_factory,
            "http_context": http_factory.return_value,
            "http_client": http_client,
            "collector_factory": collector_factory,
            "collector": collector_factory.return_value,
            "repository_factory": repository_factory,
            "repository": repository_factory.return_value,
            "orchestrator_factory": orchestrator_factory,
            "orchestrator": orchestrator_factory.return_value,
        }


def test_valid_runtime_configuration(settings):
    validate_runtime_configuration(settings)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("postgres_host", ""),
        ("postgres_db", ""),
        ("postgres_user", ""),
        ("postgres_port", 0),
        ("postgres_port", 65536),
        ("postgres_connect_timeout", 0),
        ("s3_region", ""),
        ("s3_endpoint_url", ""),
        ("s3_endpoint_url", "ftp://localhost:9000"),
        ("s3_endpoint_url", "http://"),
        (
            "s3_endpoint_url",
            "http://user:password@localhost:9000",
        ),
        (
            "s3_endpoint_url",
            "http://localhost:9000?token=test",
        ),
        (
            "s3_endpoint_url",
            "http://localhost:9000#fragment",
        ),
    ],
)
def test_invalid_runtime_configuration(
    settings,
    field,
    value,
):
    setattr(settings, field, value)

    with pytest.raises(ValueError):
        validate_runtime_configuration(settings)


@pytest.mark.parametrize(
    "field",
    [
        "postgres_password",
        "s3_access_key",
        "s3_secret_key",
    ],
)
def test_missing_credentials(settings, field):
    from pydantic import SecretStr

    setattr(settings, field, SecretStr(""))

    with pytest.raises(ValueError):
        validate_runtime_configuration(settings)


def test_aws_does_not_require_local_credentials(settings):
    from pydantic import SecretStr

    settings.storage_backend = "aws"
    settings.s3_access_key = SecretStr("")
    settings.s3_secret_key = SecretStr("")
    settings.s3_endpoint_url = ""

    validate_runtime_configuration(settings)


def test_build_local_target(settings):
    target = build_target(settings)

    assert target.backend == "local"
    assert target.environment == "test"
    assert target.bucket == "test-bronze"
    assert target.target_id == "local:test:test-bronze"


def test_build_aws_target(settings):
    settings.storage_backend = "aws"
    settings.s3_bucket_bronze = "test-aws-bronze"

    target = build_target(settings)

    assert target.target_id == "aws:test:test-aws-bronze"


def test_local_s3_client_configuration(settings):
    with patch(f"{MODULE}.create_s3_client") as factory:
        result = build_s3_client(settings)

    factory.assert_called_once_with(
        region="eu-north-1",
        endpoint_url="http://localhost:9000",
        access_key="test-access-key",
        secret_key="test-secret-key",
    )

    assert result is factory.return_value


@pytest.mark.parametrize(
    "profile_name",
    ["industriascope", None],
)
def test_aws_s3_client_configuration(
    settings,
    profile_name,
):
    settings.storage_backend = "aws"
    settings.aws_profile = profile_name

    with patch(f"{MODULE}.create_s3_client") as factory:
        result = build_s3_client(settings)

    factory.assert_called_once_with(
        region="eu-north-1",
        profile_name=profile_name,
    )

    assert result is factory.return_value


@pytest.mark.parametrize("exit_code", [0, 1])
def test_run_ingestion_delegates_to_orchestrator(
    settings,
    dependencies,
    exit_code,
):
    dependencies["orchestrator"].run.return_value = exit_code

    assert run_ingestion(settings) == exit_code

    dependencies["orchestrator"].run.assert_called_once_with()

    dependencies["storage_factory"].assert_called_once_with(
        client=dependencies["s3_client"],
        bucket=settings.s3_bucket_bronze,
    )

    dependencies["collector_factory"].assert_called_once_with(
        client=dependencies["http_client"],
        settings=settings,
    )

    dependencies["repository_factory"].assert_called_once_with(
        settings=settings,
    )

    dependencies["orchestrator_factory"].assert_called_once_with(
        collector=dependencies["collector"],
        storage=dependencies["storage"],
        repository=dependencies["repository"],
        settings=settings,
        target=build_target(settings),
        source=DataSource.GDELT,
    )

    dependencies["s3_client"].close.assert_called_once_with()

    dependencies["http_context"].__exit__.assert_called_once_with(
        dependencies["http_context"],
        None,
        None,
        None,
    )


def test_http_client_configuration(settings, dependencies):
    run_ingestion(settings)

    kwargs = dependencies["http_factory"].call_args.kwargs

    assert kwargs["follow_redirects"] is False
    assert kwargs["timeout"].connect == settings.connect_timeout
    assert kwargs["timeout"].read == settings.read_timeout
    assert kwargs["headers"]["User-Agent"] == ("IndustriaScope/0.1.0")


def test_invalid_configuration_prevents_initialization(
    settings,
    dependencies,
):
    settings.postgres_host = ""

    with pytest.raises(ValueError):
        run_ingestion(settings)

    dependencies["s3_factory"].assert_not_called()
    dependencies["http_factory"].assert_not_called()
    dependencies["repository_factory"].assert_not_called()
    dependencies["orchestrator_factory"].assert_not_called()


def test_storage_initialization_failure_closes_s3(
    settings,
    dependencies,
):
    dependencies["storage_factory"].side_effect = RuntimeError("Storage initialization failed")

    with pytest.raises(RuntimeError):
        run_ingestion(settings)

    dependencies["s3_client"].close.assert_called_once_with()
    dependencies["http_factory"].assert_not_called()


def test_http_initialization_failure_closes_s3(
    settings,
    dependencies,
):
    dependencies["http_factory"].side_effect = RuntimeError("HTTP initialization failed")

    with pytest.raises(RuntimeError):
        run_ingestion(settings)

    dependencies["s3_client"].close.assert_called_once_with()


@pytest.mark.parametrize(
    "factory",
    [
        "collector_factory",
        "repository_factory",
        "orchestrator_factory",
    ],
)
def test_dependency_initialization_failure_closes_resources(
    settings,
    dependencies,
    factory,
):
    dependencies[factory].side_effect = RuntimeError("Dependency initialization failed")

    with pytest.raises(RuntimeError):
        run_ingestion(settings)

    dependencies["s3_client"].close.assert_called_once_with()
    dependencies["http_context"].__exit__.assert_called_once()


def test_orchestrator_failure_closes_resources(
    settings,
    dependencies,
):
    dependencies["orchestrator"].run.side_effect = RuntimeError("Unexpected ingestion failure")

    with pytest.raises(RuntimeError):
        run_ingestion(settings)

    dependencies["s3_client"].close.assert_called_once_with()
    dependencies["http_context"].__exit__.assert_called_once()


def test_keyboard_interrupt_closes_resources(
    settings,
    dependencies,
):
    dependencies["orchestrator"].run.side_effect = KeyboardInterrupt()

    with pytest.raises(KeyboardInterrupt):
        run_ingestion(settings)

    dependencies["s3_client"].close.assert_called_once_with()
    dependencies["http_context"].__exit__.assert_called_once()


@pytest.mark.parametrize("exit_code", [0, 1])
def test_main_preserves_ingestion_exit_code(
    settings,
    exit_code,
):
    with (
        patch(
            f"{MODULE}.get_ingestion_settings",
            return_value=settings,
        ),
        patch(
            f"{MODULE}.run_ingestion",
            return_value=exit_code,
        ) as runner,
    ):
        assert main() == exit_code

    runner.assert_called_once_with(settings)


def test_main_handles_execution_error(settings, caplog):
    with (
        patch(
            f"{MODULE}.get_ingestion_settings",
            return_value=settings,
        ),
        patch(
            f"{MODULE}.run_ingestion",
            side_effect=RuntimeError("Sensitive internal error details"),
        ),
    ):
        assert main() == ExitCode.EXECUTION_ERROR

    assert "RuntimeError" in caplog.text
    assert "Sensitive internal error details" not in caplog.text


def test_main_handles_invalid_settings():
    with patch(
        f"{MODULE}.get_ingestion_settings",
        side_effect=lambda: IngestionSettings(
            _env_file=None,
            storage_backend="invalid",
        ),
    ):
        assert main() == ExitCode.EXECUTION_ERROR


def test_main_handles_keyboard_interrupt(settings):
    with (
        patch(
            f"{MODULE}.get_ingestion_settings",
            return_value=settings,
        ),
        patch(
            f"{MODULE}.run_ingestion",
            side_effect=KeyboardInterrupt(),
        ),
    ):
        assert main() == ExitCode.INTERRUPTED
