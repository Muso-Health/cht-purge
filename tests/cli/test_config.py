from datetime import UTC, date, datetime, time
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from cht_purge.application.settings import VerificationSettings
from cht_purge.cli.config import (
    CandidateImportConfig,
    ConfigError,
    JsonlAuditConfig,
    PostgresqlAuditConfig,
    PostgresqlCandidatesConfig,
    PostgresqlConfig,
    VerificationConfig,
    load_config,
    load_config_file,
    parse_config,
    read_credentials,
    read_database_password,
    read_dsn,
)
from cht_purge.domain.batch import BatchSize
from cht_purge.domain.candidate_files import CandidateFields, FileFormat
from cht_purge.domain.compaction import CompactionAction, CompactionPolicy, CompactionRule
from cht_purge.domain.eligibility import DateBefore, DateFormat, FieldEquals, FieldIn
from cht_purge.domain.identifiers import DocumentIdTemplate
from cht_purge.domain.indexes import ForcedUpdatePolicy, PollSchedule, WatchedIndex
from cht_purge.domain.pace import Pace
from cht_purge.domain.retry import RetryPolicy
from cht_purge.domain.schedule import (
    DateExclusion,
    DateRangeExclusion,
    RecurringExclusion,
    TimeRange,
    Weekday,
)
from cht_purge.domain.targets import Target

from .sample_config import config_data, several_targets_data, write_config

EXAMPLE = Path(__file__).resolve().parents[2] / "config" / "example.yaml"


def load(tmp_path: Path, data: dict[str, Any]) -> Any:
    return load_config(write_config(tmp_path, data))


def errors_of(tmp_path: Path, data: dict[str, Any]) -> str:
    with pytest.raises(ConfigError) as caught:
        load(tmp_path, data)
    return str(caught.value)


class TestValidConfig:
    def test_builds_settings_and_adapter_options(self, tmp_path: Path) -> None:
        config = load(tmp_path, config_data())
        settings = config.settings
        assert config.name == "old-reports"
        assert config.instance.hostname == "cht.example.org"
        assert config.instance.environment == "test"
        assert settings.database == "medic"
        assert settings.pace == Pace(BatchSize(2), 30.0, 1)
        assert settings.target == Target("document", "medic", DocumentIdTemplate("{candidate_id}"))
        assert settings.indexes == (
            WatchedIndex.view("medic"),
            WatchedIndex.nouveau("medic", "contacts"),
        )
        assert settings.policy.rules == (
            FieldEquals("type", "data_record"),
            FieldIn("form", ("a", "b")),
            DateBefore("reported_date", datetime(2021, 1, 1, tzinfo=UTC), DateFormat.EPOCH_MILLIS),
        )
        assert settings.health.expected_nodes == 2
        assert config.candidates.path == tmp_path / "candidates.csv"
        assert config.audit_path == tmp_path / "audit" / "example--old-reports.jsonl"

    def test_defaults(self, tmp_path: Path) -> None:
        data = config_data()
        del data["thresholds"]
        del data["health"]
        data["indexes"] = {"views": ["medic"]}
        config = load(tmp_path, data)
        assert config.settings.catch_up.tolerance == 0
        assert config.settings.catch_up.compare_purge_seq is True
        assert config.settings.health.max_sentinel_backlog is None
        assert config.probes.probe_paths == ("/api/info",)
        assert config.instance.request_timeout_seconds == 30.0
        assert config.instance.retries == RetryPolicy()

    def test_yaml_dates_are_accepted(self, tmp_path: Path) -> None:
        data = config_data()
        data["eligibility"]["rules"][2]["before"] = date(2020, 6, 1)
        rule = load(tmp_path, data).settings.policy.rules[2]
        assert rule.boundary == datetime(2020, 6, 1, tzinfo=UTC)

    def test_template_for_related_documents(self, tmp_path: Path) -> None:
        data = config_data(
            target={"database": "medic-sentinel", "document_id_template": "{candidate_id}-info"}
        )
        config = load(tmp_path, data)
        assert config.settings.document_id_template.template == "{candidate_id}-info"
        assert config.settings.database == "medic-sentinel"

    def test_target_name_and_fetch_concurrency(self, tmp_path: Path) -> None:
        data = config_data(target={"name": "info", "database": "medic-sentinel"})
        data["batch"]["fetch_concurrency"] = 4
        config = load(tmp_path, data)
        assert config.settings.target.name == "info"
        assert config.settings.pace.fetch_concurrency == 4

    def test_prerequisite_needs_a_stateful_source(self, tmp_path: Path) -> None:
        data = config_data(target={"name": "info", "database": "m", "requires": "document"})
        assert "target.requires" in errors_of(tmp_path, data)

    def test_fetch_concurrency_is_bounded(self, tmp_path: Path) -> None:
        data = config_data()
        data["batch"]["fetch_concurrency"] = 100
        assert "batch.fetch_concurrency" in errors_of(tmp_path, data)

    def test_shipped_example_is_valid(self) -> None:
        config = load_config(EXAMPLE)
        assert config.settings.pace.batch_size.value <= 100
        assert config.settings.schedule is not None
        assert isinstance(config.candidates, PostgresqlCandidatesConfig)

    def test_shipped_related_example_is_valid(self) -> None:
        config = load_config(EXAMPLE.with_name("example-related.yaml"))
        assert config.settings.target.requires == load_config(EXAMPLE).settings.target.name
        assert config.candidates == load_config(EXAMPLE).candidates


class TestInvalidConfig:
    def test_reports_every_problem_with_its_path(self, tmp_path: Path) -> None:
        data = config_data()
        data["batch"] = {"size": 1001, "pause_seconds": -1}
        data["instance"]["base_url"] = "ftp://x"
        message = errors_of(tmp_path, data)
        assert "batch.size" in message
        assert "batch.pause_seconds" in message
        assert "instance.base_url" in message

    def test_unknown_keys_are_rejected(self, tmp_path: Path) -> None:
        data = config_data()
        data["batch"]["sise"] = 3
        assert "batch.sise: unknown key" in errors_of(tmp_path, data)

    def test_missing_section(self, tmp_path: Path) -> None:
        data = config_data()
        del data["target"]
        assert "target: required" in errors_of(tmp_path, data)

    def test_plain_http_needs_explicit_opt_in(self, tmp_path: Path) -> None:
        data = config_data()
        data["instance"]["base_url"] = "http://localhost:5988"
        assert "allow_insecure_http" in errors_of(tmp_path, data)
        data["instance"]["allow_insecure_http"] = True
        assert load(tmp_path, data).instance.hostname == "localhost"

    def test_url_must_not_embed_credentials(self, tmp_path: Path) -> None:
        data = config_data()
        data["instance"]["base_url"] = "https://user:pw@cht.example.org"
        message = errors_of(tmp_path, data)
        assert "credentials" in message
        assert "pw" not in message

    def test_rule_needs_exactly_one_condition(self, tmp_path: Path) -> None:
        data = config_data()
        data["eligibility"]["rules"] = [{"field": "type", "equals": "x", "in": ["y"]}]
        assert "eligibility.rules[0]" in errors_of(tmp_path, data)

    def test_date_rule_needs_format_and_timezone(self, tmp_path: Path) -> None:
        data = config_data()
        data["eligibility"]["rules"] = [{"field": "d", "before": "2020-01-01T00:00:00"}]
        message = errors_of(tmp_path, data)
        assert "eligibility.rules[0].format" in message
        assert "timezone" in message

    def test_empty_rules(self, tmp_path: Path) -> None:
        data = config_data()
        data["eligibility"]["rules"] = []
        assert "at least one rule" in errors_of(tmp_path, data)

    def test_bad_template(self, tmp_path: Path) -> None:
        data = config_data()
        data["target"]["document_id_template"] = "{uuid}"
        assert "target: document id template" in errors_of(tmp_path, data)

    def test_no_index_watched(self, tmp_path: Path) -> None:
        data = config_data()
        data["indexes"] = {"views": [], "nouveau": []}
        assert "indexes" in errors_of(tmp_path, data)

    def test_names_are_safe_for_file_names(self, tmp_path: Path) -> None:
        assert "name" in errors_of(tmp_path, config_data(name="../etc"))

    def test_credential_variable_names(self, tmp_path: Path) -> None:
        data = config_data()
        data["instance"]["credentials"]["password_env"] = "not valid"
        assert "instance.credentials.password_env" in errors_of(tmp_path, data)

    def test_unreadable_yaml(self, tmp_path: Path) -> None:
        path = tmp_path / "purge.yaml"
        path.write_text("name: [unclosed", encoding="utf-8")
        with pytest.raises(ConfigError, match="YAML"):
            load_config(path)

    def test_missing_file(self, tmp_path: Path) -> None:
        with pytest.raises(ConfigError, match="cannot read"):
            load_config(tmp_path / "absent.yaml")


class TestCredentials:
    def test_read_from_named_variables(self, tmp_path: Path) -> None:
        config = load(tmp_path, config_data())
        assert read_credentials(config.instance, {"PURGE_USER": "u", "PURGE_PASS": "p"}) == (
            "u",
            "p",
        )

    def test_missing_variable_is_named_but_no_value_is_shown(self, tmp_path: Path) -> None:
        config = load(tmp_path, config_data())
        with pytest.raises(ConfigError, match="PURGE_PASS is not set"):
            read_credentials(config.instance, {"PURGE_USER": "u"})


SCHEDULE = {
    "time_zone": "Europe/Paris",
    "max_run_minutes": 360,
    "windows": [
        {
            "name": "night",
            "days": ["mon", "tue", "wed", "thu", "friday"],
            "hours": "22:00-06:00",
            "batch": {"size": 100, "pause_seconds": 5, "fetch_concurrency": 8},
        },
        {"name": "weekend", "days": ["sat", "sun"], "hours": "08:00-18:00"},
    ],
    "exclusions": [
        {"date": date(2026, 12, 25)},
        {"from": "2026-12-28", "to": "2026-12-31"},
        {"days": ["sun"], "hours": "01:00-03:00"},
    ],
}


class TestSchedule:
    def test_windows_exclusions_and_pace(self, tmp_path: Path) -> None:
        settings = load(tmp_path, config_data(schedule=SCHEDULE)).settings
        schedule = settings.schedule
        assert schedule is not None
        assert schedule.zone == ZoneInfo("Europe/Paris")
        night, weekend = schedule.windows
        assert night.days == frozenset(Weekday(d) for d in range(5))
        assert night.hours == TimeRange(time(22), time(6))
        assert night.pace == Pace(BatchSize(100), 5.0, 8)
        assert weekend.pace == settings.pace
        assert schedule.exclusions == (
            DateExclusion(date(2026, 12, 25)),
            DateRangeExclusion(date(2026, 12, 28), date(2026, 12, 31)),
            RecurringExclusion(frozenset({Weekday.SUNDAY}), TimeRange(time(1), time(3))),
        )
        assert settings.max_run_seconds == 360 * 60

    def test_window_pace_keys_fall_back_to_the_batch_section(self, tmp_path: Path) -> None:
        schedule = {
            "time_zone": "UTC",
            "windows": [
                {"name": "w", "days": ["mon"], "hours": "01:00-02:00", "batch": {"size": 7}}
            ],
        }
        loaded = load(tmp_path, config_data(schedule=schedule)).settings.schedule
        assert loaded is not None
        assert loaded.windows[0].pace == Pace(BatchSize(7), 30.0, 1)

    def test_no_schedule_means_always_open(self, tmp_path: Path) -> None:
        settings = load(tmp_path, config_data()).settings
        assert settings.schedule is None
        assert settings.max_run_seconds is None

    @pytest.mark.parametrize(
        ("change", "where"),
        [
            ({"time_zone": "Mars/Olympus"}, "schedule.time_zone"),
            ({"windows": []}, "schedule.windows"),
            ({"max_run_minutes": 0}, "schedule.max_run_minutes"),
        ],
    )
    def test_invalid_schedule(self, tmp_path: Path, change: dict[str, Any], where: str) -> None:
        assert where in errors_of(tmp_path, config_data(schedule={**SCHEDULE, **change}))

    @pytest.mark.parametrize(
        ("window", "where"),
        [
            ({"name": "w", "days": ["someday"], "hours": "01:00-02:00"}, "windows[0].days"),
            ({"name": "w", "days": ["mon"], "hours": "1h-2h"}, "windows[0].hours"),
            (
                {"name": "w", "days": ["mon"], "hours": "01:00-02:00", "batch": {"size": 1001}},
                "windows[0].batch.size",
            ),
        ],
    )
    def test_invalid_window(self, tmp_path: Path, window: dict[str, Any], where: str) -> None:
        schedule = {"time_zone": "UTC", "windows": [window]}
        assert where in errors_of(tmp_path, config_data(schedule=schedule))

    def test_invalid_exclusions(self, tmp_path: Path) -> None:
        schedule = {
            **SCHEDULE,
            "exclusions": [
                {"from": "2026-12-31", "to": "2026-12-01"},
                {"date": "tomorrow"},
                {"x": 1},
            ],
        }
        message = errors_of(tmp_path, config_data(schedule=schedule))
        assert "schedule.exclusions[0]" in message
        assert "schedule.exclusions[1].date" in message
        assert "schedule.exclusions[2]" in message


def postgresql_data(**sections: Any) -> dict[str, Any]:
    data = config_data(
        postgresql={"dsn_env": "PURGE_DATABASE_URL"},
        candidates={"type": "postgresql", "list": "old-reports"},
        audit={"type": "postgresql"},
    )
    data.update(sections)
    return data


class TestPostgresql:
    def test_candidates_and_audit_in_postgresql(self, tmp_path: Path) -> None:
        config = load(tmp_path, postgresql_data())
        assert config.postgresql == PostgresqlConfig("PURGE_DATABASE_URL", "cht_purge")
        assert config.candidates == PostgresqlCandidatesConfig("old-reports")
        assert config.audit == PostgresqlAuditConfig()

    def test_import_defaults_to_the_csv_header_and_the_file_name(self, tmp_path: Path) -> None:
        config = load(tmp_path, postgresql_data())
        assert isinstance(config.candidates, PostgresqlCandidatesConfig)
        assert config.candidates.importing == CandidateImportConfig(CandidateFields(), None)

    def test_import_fields_and_format(self, tmp_path: Path) -> None:
        data = postgresql_data()
        data["candidates"]["import"] = {
            "format": "jsonl",
            "fields": {"id": "uuid", "partition": "reported_year"},
        }
        config = load(tmp_path, data)
        assert isinstance(config.candidates, PostgresqlCandidatesConfig)
        assert config.candidates.importing == CandidateImportConfig(
            CandidateFields("uuid", "form", "reported_year"), FileFormat.JSON_LINES
        )

    @pytest.mark.parametrize(
        ("section", "where"),
        [
            ({"format": "parquet"}, "candidates.import.format"),
            ({"fields": {"id": "x", "partition": "x"}}, "candidates.import.fields"),
            ({"fields": {"uuid": "x"}}, "candidates.import.fields.uuid"),
            ({"fields": {"id": ""}}, "candidates.import.fields.id"),
            ({"other": 1}, "candidates.import.other"),
        ],
    )
    def test_invalid_import(self, tmp_path: Path, section: dict[str, Any], where: str) -> None:
        data = postgresql_data()
        data["candidates"]["import"] = section
        assert where in errors_of(tmp_path, data)

    def test_password_and_reconnection(self, tmp_path: Path) -> None:
        data = postgresql_data()
        data["postgresql"].update(
            password_env="PURGE_DATABASE_PASSWORD",
            reconnect_attempts=8,
            reconnect_delay_seconds=0.5,
        )
        config = load(tmp_path, data)
        assert config.postgresql == PostgresqlConfig(
            "PURGE_DATABASE_URL", "cht_purge", "PURGE_DATABASE_PASSWORD", 8, 0.5
        )
        environ = {"PURGE_DATABASE_PASSWORD": "s3cret"}
        assert read_database_password(config, environ) == "s3cret"
        with pytest.raises(ConfigError, match="PURGE_DATABASE_PASSWORD is not set"):
            read_database_password(config, {})
        assert read_database_password(load(tmp_path, postgresql_data()), {}) is None

    def test_password_variable_name_is_checked(self, tmp_path: Path) -> None:
        data = postgresql_data()
        data["postgresql"]["password_env"] = "not a name"
        with pytest.raises(ConfigError, match="password_env"):
            load(tmp_path, data)

    def test_audit_follows_the_candidates_by_default(self, tmp_path: Path) -> None:
        data = postgresql_data()
        del data["audit"]
        assert load(tmp_path, data).audit == PostgresqlAuditConfig()

    def test_related_target_with_postgresql(self, tmp_path: Path) -> None:
        data = postgresql_data(
            target={"name": "info", "database": "medic-sentinel", "requires": "document"}
        )
        assert load(tmp_path, data).settings.target.requires == "document"

    def test_csv_keeps_its_jsonl_audit(self, tmp_path: Path) -> None:
        config = load(tmp_path, config_data())
        assert config.audit == JsonlAuditConfig(tmp_path / "audit")
        assert config.postgresql is None

    @pytest.mark.parametrize(
        ("change", "where"),
        [
            ({"postgresql": None}, "postgresql: required"),
            ({"postgresql": {"dsn_env": "not a name"}}, "postgresql.dsn_env"),
            ({"postgresql": {"dsn_env": "X", "schema": "Bad-Schema"}}, "postgresql.schema"),
            ({"candidates": {"type": "postgresql"}}, "candidates.list"),
            ({"candidates": {"type": "bigquery"}}, "candidates.type"),
            ({"audit": {"type": "jsonl", "directory": "a"}}, "audit.type"),
            ({"audit": {"type": "postgresql", "directory": "a"}}, "audit.directory"),
        ],
    )
    def test_invalid(self, tmp_path: Path, change: dict[str, Any], where: str) -> None:
        data = postgresql_data()
        for key, value in change.items():
            if value is None:
                del data[key]
            else:
                data[key] = value
        assert where in errors_of(tmp_path, data)

    def test_csv_candidates_cannot_use_a_postgresql_audit(self, tmp_path: Path) -> None:
        data = config_data(postgresql={"dsn_env": "X"}, audit={"type": "postgresql"})
        assert "audit.type" in errors_of(tmp_path, data)

    def test_reads_the_connection_string_from_the_environment(self, tmp_path: Path) -> None:
        config = load(tmp_path, postgresql_data())
        assert read_dsn(config, {"PURGE_DATABASE_URL": "postgresql://x"}) == "postgresql://x"
        with pytest.raises(ConfigError, match="PURGE_DATABASE_URL is not set"):
            read_dsn(config, {})


class TestVerificationSection:
    def test_defaults(self, tmp_path: Path) -> None:
        config = load(tmp_path, config_data())
        assert config.verification == VerificationConfig(VerificationSettings(500, 2.0), "auto")

    def test_values(self, tmp_path: Path) -> None:
        data = config_data()
        data["verification"] = {
            "check_size": 1000,
            "pause_seconds": 0.5,
            "presence_check": "per_document",
        }
        config = load(tmp_path, data)
        assert config.verification == VerificationConfig(
            VerificationSettings(1000, 0.5), "per_document"
        )

    def test_bounds_and_choices(self, tmp_path: Path) -> None:
        data = config_data()
        data["verification"] = {"check_size": 1001, "presence_check": "maybe", "extra": 1}
        with pytest.raises(ConfigError) as raised:
            load(tmp_path, data)
        message = str(raised.value)
        assert "verification.check_size: must be between 1 and 1000" in message
        assert "verification.presence_check: must be one of auto, bulk, per_document" in message
        assert "verification.extra: unknown key" in message


class TestSeveralTargets:
    def test_the_shipped_example_is_valid(self) -> None:
        loaded = load_config_file(EXAMPLE.with_name("example-targets.yaml"))
        assert loaded.names == ("document", "info")
        assert loaded.select("info").settings.target.requires == "document"

    def test_one_configuration_per_target_sharing_every_other_section(self, tmp_path: Path) -> None:
        loaded = load_config_file(write_config(tmp_path, several_targets_data()))
        assert loaded.names == ("document", "info")
        document, info = loaded.configs
        assert document.settings.target == Target(
            "document", "medic", DocumentIdTemplate("{candidate_id}")
        )
        assert info.settings.target == Target(
            "info", "medic-sentinel", DocumentIdTemplate("{candidate_id}-info"), "document"
        )
        assert info.settings.policy.rules == (FieldEquals("type", "info"),)
        assert info.settings.indexes == (WatchedIndex.view("sentinel"),)
        assert info.settings.catch_up_timeout_seconds == 30
        assert document.settings.catch_up_timeout_seconds == 60
        assert (document.name, info.name) == ("old-reports.document", "old-reports.info")
        assert document.instance == info.instance
        assert document.candidates == info.candidates
        assert document.settings.pace == info.settings.pace
        assert document.settings.health == info.settings.health

    def test_a_target_is_chosen_by_name(self, tmp_path: Path) -> None:
        path = write_config(tmp_path, several_targets_data())
        assert load_config(path, "info").settings.database == "medic-sentinel"
        assert load_config_file(path).select("document").settings.database == "medic"

    def test_several_targets_need_a_choice(self, tmp_path: Path) -> None:
        path = write_config(tmp_path, several_targets_data())
        with pytest.raises(ConfigError, match=r"several targets \(document, info\).*--target"):
            load_config(path)

    def test_an_unknown_target_is_refused(self, tmp_path: Path) -> None:
        path = write_config(tmp_path, several_targets_data())
        with pytest.raises(ConfigError, match=r"no target 'other'.*document, info"):
            load_config(path, "other")

    def test_a_single_target_file_answers_to_its_own_name_only(self, tmp_path: Path) -> None:
        path = write_config(tmp_path, config_data())
        assert load_config_file(path).names == ("document",)
        assert load_config(path, "document").settings.database == "medic"
        with pytest.raises(ConfigError, match="no target 'info'"):
            load_config(path, "info")

    def test_every_target_is_checked_whichever_is_chosen(self, tmp_path: Path) -> None:
        data = several_targets_data()
        data["targets"][1]["database"] = ""
        data["targets"][1]["eligibility"] = {"rules": []}
        data["targets"][1]["extra"] = 1
        path = write_config(tmp_path, data)
        with pytest.raises(ConfigError) as raised:
            load_config(path, "document")
        message = str(raised.value)
        assert "targets[1].database: must not be empty" in message
        assert "targets[1].eligibility.rules" in message
        assert "targets[1].extra: unknown key" in message

    def test_targets_and_a_single_target_do_not_mix(self, tmp_path: Path) -> None:
        data = several_targets_data()
        data["target"] = {"database": "medic"}
        data["eligibility"] = data["targets"][0]["eligibility"]
        message = errors_of(tmp_path, data)
        assert "target: not allowed with targets" in message
        assert "eligibility: not allowed with targets" in message

    @pytest.mark.parametrize(
        ("change", "message"),
        [
            (
                lambda t: t.__setitem__(1, {**t[1], "name": "document", "requires": None}),
                "targets[1].name: name 'document' is used by targets[0]",
            ),
            (lambda t: t[1].__setitem__("requires", "absent"), "requires: no target 'absent'"),
            (lambda t: t[1].__setitem__("requires", "info"), "target 'info' cannot require itself"),
            (lambda t: t.clear(), "targets: at least one target is required"),
        ],
    )
    def test_target_names_and_requirements_are_consistent(
        self, tmp_path: Path, change: Any, message: str
    ) -> None:
        data = several_targets_data()
        change(data["targets"])
        assert message in errors_of_file(tmp_path, data)

    def test_requirements_follow_the_order_of_the_file(self, tmp_path: Path) -> None:
        data = several_targets_data()
        data["targets"].reverse()
        assert "targets[0].requires: 'document' must come before" in errors_of_file(tmp_path, data)


def errors_of_file(tmp_path: Path, data: dict[str, Any]) -> str:
    with pytest.raises(ConfigError) as caught:
        load_config_file(write_config(tmp_path, data))
    return str(caught.value)


class TestRetries:
    def test_read_from_the_instance_section(self, tmp_path: Path) -> None:
        data = config_data()
        data["instance"]["retries"] = {
            "max_attempts": 6,
            "max_wait_seconds": 30,
            "first_delay_seconds": 1,
        }
        assert load(tmp_path, data).instance.retries == RetryPolicy(6, 30.0, 1.0)

    def test_one_attempt_turns_retries_off(self, tmp_path: Path) -> None:
        data = config_data()
        data["instance"]["retries"] = {"max_attempts": 1}
        assert load(tmp_path, data).instance.retries.delay_before(2, 0) is None

    def test_invalid_values(self, tmp_path: Path) -> None:
        data = config_data()
        data["instance"]["retries"] = {"max_attempts": 0, "max_wait_seconds": -1, "x": 1}
        with pytest.raises(ConfigError) as error:
            load(tmp_path, data)
        message = str(error.value)
        assert "instance.retries.max_attempts" in message
        assert "instance.retries.max_wait_seconds" in message
        assert "instance.retries.x" in message


class TestPolling:
    def test_defaults_poll_soon_then_every_five_seconds(self, tmp_path: Path) -> None:
        data = config_data()
        data["indexes"] = {"views": ["medic"]}
        assert load(tmp_path, data).settings.polling == PollSchedule(0.5, 5.0, 1.5)

    def test_read_from_the_indexes_section(self, tmp_path: Path) -> None:
        data = config_data()
        data["indexes"].update(
            first_poll_interval_seconds=1, poll_interval_seconds=10, poll_backoff=2
        )
        assert load(tmp_path, data).settings.polling == PollSchedule(1.0, 10.0, 2.0)

    def test_a_short_longest_interval_shortens_the_first(self, tmp_path: Path) -> None:
        data = config_data()
        data["indexes"]["poll_interval_seconds"] = 0.2
        assert load(tmp_path, data).settings.polling == PollSchedule(0.2, 0.2, 1.5)

    def test_invalid_polling(self, tmp_path: Path) -> None:
        data = config_data()
        data["indexes"].update(first_poll_interval_seconds=0.01)
        with pytest.raises(ConfigError, match=r"first_poll_interval_seconds: must be at least"):
            load(tmp_path, data)
        data["indexes"].update(first_poll_interval_seconds=9)
        with pytest.raises(ConfigError, match="must not exceed poll_interval_seconds"):
            load(tmp_path, data)
        data["indexes"].update(first_poll_interval_seconds=1, poll_backoff=0.5)
        with pytest.raises(ConfigError, match=r"indexes.poll_backoff: must be at least 1"):
            load(tmp_path, data)


class TestLargeBatches:
    def test_up_to_one_thousand_documents_and_no_pause(self, tmp_path: Path) -> None:
        data = config_data()
        data["batch"].update(size=1000, pause_seconds=0)
        pace = load(tmp_path, data).settings.pace
        assert (pace.batch_size.value, pace.pause_seconds) == (1000, 0.0)

    def test_revisions_are_fetched_in_bulk_by_default(self, tmp_path: Path) -> None:
        assert load(tmp_path, config_data()).instance.fetch_revisions == "auto"

    @pytest.mark.parametrize("method", ["bulk", "per_document"])
    def test_how_revisions_are_fetched(self, tmp_path: Path, method: str) -> None:
        data = config_data()
        data["instance"]["fetch_revisions"] = method
        assert load(tmp_path, data).instance.fetch_revisions == method

    def test_an_unknown_fetch_method(self, tmp_path: Path) -> None:
        data = config_data()
        data["instance"]["fetch_revisions"] = "magic"
        with pytest.raises(ConfigError, match=r"instance\.fetch_revisions: must be one of"):
            load(tmp_path, data)


class TestCompactionPolicy:
    def test_continue_by_default(self, tmp_path: Path) -> None:
        assert load(tmp_path, config_data()).settings.compaction == CompactionPolicy()

    def test_wait_for_index_and_database_compactions_separately(self, tmp_path: Path) -> None:
        data = config_data()
        data["compaction"] = {
            "poll_interval_seconds": 60,
            "clear_readings": 5,
            "stalled_after_seconds": 1800,
            "index": {"action": "wait", "max_wait_seconds": 7200},
            "database": {"action": "continue"},
        }
        assert load(tmp_path, data).settings.compaction == CompactionPolicy(
            index=CompactionRule(CompactionAction.WAIT, 7200),
            database=CompactionRule(CompactionAction.CONTINUE, 3600),
            poll_seconds=60,
            clear_readings=5,
            stalled_after_seconds=1800,
        )

    @pytest.mark.parametrize("seconds", [0, -600])
    def test_the_stall_duration_must_be_positive(self, tmp_path: Path, seconds: int) -> None:
        data = config_data()
        data["compaction"] = {"stalled_after_seconds": seconds}
        errors = errors_of(tmp_path, data)
        assert "compaction.stalled_after_seconds: must be greater than 0" in errors

    def test_applies_to_every_target(self, tmp_path: Path) -> None:
        data = several_targets_data()
        data["compaction"] = {"database": {"action": "wait"}}
        configs = load_config_file(write_config(tmp_path, data)).configs
        assert {c.settings.compaction.database.action for c in configs} == {CompactionAction.WAIT}

    def test_invalid_policy(self, tmp_path: Path) -> None:
        data = config_data()
        data["compaction"] = {
            "poll_interval_seconds": 0,
            "clear_readings": 0,
            "index": {"action": "pause", "max_wait_seconds": 0},
            "database": {"color": "red"},
        }
        errors = errors_of(tmp_path, data)
        assert "compaction.poll_interval_seconds: must be greater than 0" in errors
        assert "compaction.clear_readings: must be" in errors
        assert "compaction.index.action: must be one of continue, wait" in errors
        assert "compaction.index.max_wait_seconds: must be greater than 0" in errors
        assert "compaction.database.color: unknown key" in errors


class TestForcedUpdate:
    def test_off_by_default(self, tmp_path: Path) -> None:
        settings = parse_config(config_data(), tmp_path).settings
        assert settings.forced_update == ForcedUpdatePolicy()
        assert not settings.forced_update.enabled

    def test_read_from_the_indexes_section(self, tmp_path: Path) -> None:
        data = config_data()
        data["indexes"]["forced_update"] = {
            "enabled": True,
            "after_seconds": 0,
            "concurrency": 3,
            "timeout_seconds": 10,
            "max_attempts": 2,
            "max_pending_changes": 900,
        }
        settings = parse_config(data, tmp_path).settings
        assert settings.forced_update == ForcedUpdatePolicy(True, 0.0, 3, 10.0, 2, 900)

    def test_invalid_values_are_all_reported(self, tmp_path: Path) -> None:
        data = config_data()
        data["indexes"]["forced_update"] = {
            "enabled": "yes",
            "after_seconds": -1,
            "concurrency": 17,
            "timeout_seconds": 0,
            "max_attempts": 0,
            "max_pending_changes": 0,
            "extra": 1,
        }
        with pytest.raises(ConfigError) as caught:
            parse_config(data, tmp_path)
        for key in data["indexes"]["forced_update"]:
            assert f"indexes.forced_update.{key}: " in str(caught.value)

    def test_forcing_must_start_within_the_wait(self, tmp_path: Path) -> None:
        data = config_data()
        data["indexes"]["forced_update"] = {"enabled": True, "after_seconds": 60}
        with pytest.raises(ConfigError, match="after_seconds must be less than"):
            parse_config(data, tmp_path)

    def test_the_wait_limit_is_free_while_the_feature_is_off(self, tmp_path: Path) -> None:
        data = config_data()
        data["indexes"]["catch_up_timeout_seconds"] = 3
        assert not parse_config(data, tmp_path).settings.forced_update.enabled
