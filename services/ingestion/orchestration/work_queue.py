from collections.abc import Iterable

from services.ingestion.exceptions import RepositoryError
from shared.contracts.ingestion import SourceFile


def build_work_queue(
    *,
    discovered_files: Iterable[SourceFile],
    pending_files: Iterable[SourceFile],
) -> list[SourceFile]:
    """Merge newly discovered and previously registered files."""
    files_by_id: dict[str, SourceFile] = {}

    for files in (discovered_files, pending_files):
        for source_file in files:
            existing = files_by_id.get(source_file.file_id)

            if existing is None:
                files_by_id[source_file.file_id] = source_file
                continue

            if existing != source_file:
                raise RepositoryError(
                    f"Conflicting file metadata in work queue: {source_file.file_id}"
                )

    return list(files_by_id.values())
