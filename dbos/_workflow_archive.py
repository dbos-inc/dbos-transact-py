"""Workflow archiving (Transact Enterprise): completed workflows are copied out of the
system database, and retention only deletes those already copied."""

from typing import TYPE_CHECKING, Callable, Optional, Protocol

from . import _enterprise
from ._error import DBOSWorkflowArchiveNotConfiguredError

if TYPE_CHECKING:
    import sqlalchemy as sa

    from ._sys_db import SystemDatabase


class WorkflowArchive(Protocol):
    """Where completed workflows are archived, such as dbos_enterprise.archive.ParquetArchive.
    Its archive_id names the location, so it must not change once workflows are in it.
    """

    @property
    def archive_id(self) -> str: ...


def read_archived_workflow(
    sys_db: "SystemDatabase",
    archive: Optional[WorkflowArchive],
    workflow_id: str,
    completed_at: int,
) -> Callable[[Optional["sa.Connection"]], None]:
    """Read the archived snapshot (workflow_id, completed_at); the returned function
    copies it into sys_db, in the given connection's transaction or its own."""
    if archive is None:
        raise DBOSWorkflowArchiveNotConfiguredError()
    return _enterprise.load(
        _enterprise.WORKFLOW_ARCHIVE.description
    ).read_archived_workflow(sys_db, archive, workflow_id, completed_at)


def import_archived_workflow(
    sys_db: "SystemDatabase",
    archive: Optional[WorkflowArchive],
    workflow_id: str,
    completed_at: int,
) -> None:
    """Copy the archived snapshot (workflow_id, completed_at) back into sys_db."""
    read_archived_workflow(sys_db, archive, workflow_id, completed_at)(None)
