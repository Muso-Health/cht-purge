from enum import StrEnum


class OutcomeStatus(StrEnum):
    PENDING = "pending"
    PURGED = "purged"
    ABSENT = "absent"
    SKIPPED = "skipped"
