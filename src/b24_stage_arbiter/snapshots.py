"""Read bounded live evidence and publish allowlisted, synthetic fixtures."""

import json
import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Any

NAMES = {
    "crm.deal.get": "deal_get",
    "crm.timeline.comment.list": "timeline_comments",
    "crm.activity.list": "deal_activities",
}
FIELDS: dict[str, dict[str, str]] = {
    "deal_get": {
        "ID": "101",
        "TITLE": "Example deal",
        "OPPORTUNITY": "900.00",
        "CURRENCY_ID": "RUB",
        "CATEGORY_ID": "0",
        "STAGE_ID": "PREPARATION",
        "ASSIGNED_BY_ID": "201",
    },
    "timeline_comments": {
        "ID": "301",
        "AUTHOR_ID": "201",
        "COMMENT": "Example comment",
        "CREATED": "2026-01-01T00:00:00+00:00",
    },
    "deal_activities": {
        "ID": "401",
        "TYPE_ID": "6",
        "PROVIDER_ID": "CRM_TASKS_TASK",
        "PROVIDER_TYPE_ID": "TASKS_TASK",
        "SUBJECT": "Example activity",
        "DESCRIPTION": "Example description",
        "COMPLETED": "N",
        "STATUS": "1",
        "RESPONSIBLE_ID": "201",
        "DEADLINE": "2026-01-02T00:00:00+00:00",
    },
}
WEBHOOK = {
    "event": "ONCRMDEALUPDATE",
    "data[FIELDS][ID]": "101",
    "data[FIELDS][CATEGORY_ID]": "0",
    "data[FIELDS][STAGE_ID]": "PREPARATION",
    "ts": "1767225600",
    "event_handler_id": "1",
    "auth[application_token]": "synthetic-token",
    "auth[domain]": "portal.example.invalid",
    "auth[client_endpoint]": "https://portal.example.invalid/rest/",
    "auth[server_endpoint]": "https://oauth.example.invalid/rest/",
    "auth[member_id]": "synthetic-member",
}
VERDICTS = frozenset(
    {
        "approve",
        "rollback",
        "manual_review",
        "ignored_non_target",
        "ignored_self_rollback",
    }
)


def _write(directory: Path, name: str, value: Any) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    (directory / f"{name}.json").write_text(
        json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )


def record(directory: Path, name: str, value: Any) -> None:
    """Retain the first observed payload locally, including its original fields."""
    directory.mkdir(parents=True, exist_ok=True)
    try:
        with (directory / f"{name}.json").open("x", encoding="utf-8") as target:
            json.dump(value, target, ensure_ascii=False, indent=2)
    except FileExistsError:
        pass


def _project(row: dict[str, Any], fields: dict[str, str]) -> dict[str, Any]:
    output: dict[str, Any] = {}
    for key, synthetic in fields.items():
        if key in row:
            original = row[key]
            if type(original) is int and synthetic.isdecimal():
                output[key] = int(synthetic)
            elif original is None:
                output[key] = None
            else:
                output[key] = synthetic
    return output


def export(raw: Path, output: Path, db: Path, deal_ids: list[int]) -> None:
    """Export observed shapes only, with no arbitrary source text in fixtures."""
    for name, fields in FIELDS.items():
        path = raw / f"{name}.json"
        if path.is_file():
            body = json.loads(path.read_text(encoding="utf-8"))
            result = body["result"]
            if isinstance(result, list):
                values = [_project(row, fields) for row in result]
                for index, row in enumerate(values, 1):
                    if row.get("ID") is not None:
                        row["ID"] = type(row["ID"])(index)
                _write(output, name, {"result": values})
            else:
                _write(output, name, {"result": _project(result, fields)})
    webhook = raw / "webhook_on_deal_update.json"
    if webhook.is_file():
        payload = json.loads(webhook.read_text(encoding="utf-8"))
        _write(output, webhook.stem, _project(payload, WEBHOOK))

    synthetic_ids = {
        deal_id: 101 + i for i, deal_id in enumerate(dict.fromkeys(deal_ids))
    }
    placeholders = ", ".join("?" for _ in synthetic_ids)
    with closing(sqlite3.connect(db.resolve().as_uri() + "?mode=ro", uri=True)) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            f"SELECT * FROM audit_log WHERE deal_id IN ({placeholders}) ORDER BY rowid",
            tuple(synthetic_ids),
        ).fetchall()
    hashes: dict[str, str] = {}
    records = []
    for index, row in enumerate(rows, 1):
        verdict = json.loads(row["verdict_json"])["verdict"]
        fingerprint = row["context_sha256"]
        stage = row["stage_id"]
        errors = row["effect_errors"]
        records.append(
            {
                "event_id": f"example-{index}",
                "deal_id": synthetic_ids[row["deal_id"]],
                "category_id": 0,
                "stage_id": stage if stage in {"NEW", "PREPARATION"} else "SYNTHETIC",
                "verdict": verdict if verdict in VERDICTS else "unknown",
                "context_sha256": (
                    hashes.setdefault(fingerprint, f"{len(hashes) + 1:064x}")
                    if fingerprint is not None
                    else None
                ),
                "effect_errors": "[redacted]" if errors else None,
            }
        )
    _write(raw, "audit_records", [dict(row) for row in rows])
    _write(output, "audit_records", records)
