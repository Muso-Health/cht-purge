"""PostgreSQL as the system of record: candidate lists, outcomes, runs and batches.

Needs the optional dependency: pip install 'cht-purge[postgresql]'.
"""

from .audit_log import PostgresAuditLog
from .candidate_source import PostgresCandidateSource
from .connection import Connection, connect
from .database import Database
from .errors import DatabaseUnavailableError, LockLostError, RecordKeepingError
from .importer import CandidateImportError, ImportReport, import_candidates
from .migrations import Migration, available_migrations, check_schema, migrate

__all__ = [
    "CandidateImportError",
    "Connection",
    "Database",
    "DatabaseUnavailableError",
    "ImportReport",
    "LockLostError",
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
