"""PostgreSQL as the system of record: candidate lists, outcomes, runs and batches.

Needs the optional dependency: pip install 'cht-purge[postgresql]'.
"""

from .audit_log import PostgresAuditLog
from .candidate_source import PostgresCandidateSource
from .connection import connect
from .errors import RecordKeepingError
from .importer import CandidateImportError, ImportReport, import_candidates
from .migrations import Migration, available_migrations, check_schema, migrate

__all__ = [
    "CandidateImportError",
    "ImportReport",
    "Migration",
    "PostgresAuditLog",
    "PostgresCandidateSource",
    "RecordKeepingError",
    "available_migrations",
    "check_schema",
    "connect",
    "import_candidates",
    "migrate",
]
