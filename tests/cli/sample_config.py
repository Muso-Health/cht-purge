from pathlib import Path
from typing import Any

import yaml


def config_data(**sections: Any) -> dict[str, Any]:
    data: dict[str, Any] = {
        "name": "old-reports",
        "instance": {
            "name": "example",
            "environment": "test",
            "base_url": "https://cht.example.org",
            "credentials": {"username_env": "PURGE_USER", "password_env": "PURGE_PASS"},
        },
        "target": {"database": "medic", "document_id_template": "{candidate_id}"},
        "eligibility": {
            "rules": [
                {"field": "type", "equals": "data_record"},
                {"field": "form", "in": ["a", "b"]},
                {
                    "field": "reported_date",
                    "before": "2021-01-01T00:00:00Z",
                    "format": "epoch_millis",
                },
            ]
        },
        "candidates": {
            "type": "csv",
            "path": "candidates.csv",
            "id_column": "uuid",
            "partition_column": "period",
        },
        "batch": {"size": 2, "pause_seconds": 30},
        "indexes": {
            "views": ["medic"],
            "nouveau": [{"design_doc": "medic", "index": "contacts"}],
            "poll_interval_seconds": 5,
            "catch_up_timeout_seconds": 60,
        },
        "thresholds": {
            "rebuild_pending_changes": 1000,
            "max_response_time_ms": 2000,
            "max_error_rate": 0.0,
            "max_sentinel_backlog": 100,
            "expected_nodes": 2,
        },
        "health": {"probe_paths": ["/api/info"], "probes_per_path": 1},
        "audit": {"directory": "audit"},
    }
    data.update(sections)
    return data


def write_config(directory: Path, data: dict[str, Any]) -> Path:
    path = directory / "purge.yaml"
    path.write_text(yaml.safe_dump(data), encoding="utf-8")
    return path


def several_targets_data(**sections: Any) -> dict[str, Any]:
    """A file holding a document target and a related-document target."""
    data = config_data(**sections)
    data["targets"] = [
        {
            "name": "document",
            "database": "medic",
            "eligibility": data.pop("eligibility"),
            "indexes": data.pop("indexes"),
        },
        {
            "name": "info",
            "database": "medic-sentinel",
            "document_id_template": "{candidate_id}-info",
            "requires": "document",
            "eligibility": {"rules": [{"field": "type", "equals": "info"}]},
            "indexes": {"views": ["sentinel"], "catch_up_timeout_seconds": 30},
        },
    ]
    del data["target"]
    data["candidates"] = {"type": "postgresql", "list": "old-reports"}
    data.setdefault("postgresql", {"dsn_env": "PURGE_DATABASE_URL"})
    data["audit"] = {"type": "postgresql"}
    return data
