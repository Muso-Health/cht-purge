from datetime import UTC, datetime, timedelta

from cht_purge.domain.identifiers import SequenceNumber
from cht_purge.domain.indexes import DatabaseInfo, IndexState, WatchedIndex
from cht_purge.domain.space import SizeChange, SpaceReading, StoredSize, space_change

T0 = datetime(2026, 3, 1, 9, 0, tzinfo=UTC)
VIEW = WatchedIndex.view("medic")
NOUVEAU = WatchedIndex.nouveau("medic", "contacts")


def database(file: int | None, active: int | None) -> DatabaseInfo:
    return DatabaseInfo(
        10, 0, SequenceNumber.parse("5-x"), SequenceNumber.parse("0-x"), file, active
    )


def reading(at: datetime, db_file: int, db_active: int, view_file: int) -> SpaceReading:
    return SpaceReading.of(
        at,
        "medic",
        database(db_file, db_active),
        (
            IndexState(VIEW, 0, None, 0, size_bytes=view_file, active_bytes=view_file // 2),
            IndexState(NOUVEAU, None, 5, 0, size_bytes=700),
        ),
    )


class TestSpaceReading:
    def test_names_the_database_and_every_index(self) -> None:
        sizes = reading(T0, 1000, 800, 300).sizes
        assert sizes == (
            StoredSize("database:medic", 1000, 800),
            StoredSize("view:medic", 300, 150),
            StoredSize("nouveau:medic/contacts", 700, None),
        )

    def test_sizes_the_server_did_not_report_stay_unknown(self) -> None:
        unknown = SpaceReading.of(
            T0, "medic", database(None, None), (IndexState(VIEW, 0, None, 0),)
        )
        assert unknown.sizes == (
            StoredSize("database:medic", None, None),
            StoredSize("view:medic", None, None),
        )


class TestSpaceChange:
    def test_difference_between_start_and_end(self) -> None:
        start = reading(T0, 1000, 800, 300)
        end = reading(T0 + timedelta(hours=1), 900, 600, 320)
        changes = space_change(start, end)
        assert changes[0] == SizeChange("database:medic", 1000, 900, 800, 600)
        assert (changes[0].file_change, changes[0].active_change) == (-100, -200)
        assert (changes[1].file_change, changes[1].active_change) == (20, 10)
        assert (changes[2].file_change, changes[2].active_change) == (0, None)

    def test_without_both_readings_there_is_no_change(self) -> None:
        assert space_change(None, reading(T0, 1, 1, 1)) == ()
        assert space_change(reading(T0, 1, 1, 1), None) == ()

    def test_an_object_read_only_once_has_unknown_change(self) -> None:
        start = SpaceReading(T0, (StoredSize("view:medic", 300, 150),))
        end = SpaceReading(T0, (StoredSize("database:medic", 900, 600),))
        assert space_change(start, end) == (
            SizeChange("view:medic", 300, None, 150, None),
            SizeChange("database:medic", None, 900, None, 600),
        )
        assert space_change(start, end)[0].file_change is None
