"""Regression checks for export of live CRM evidence."""

import json
from pathlib import Path

from b24_stage_arbiter.snapshots import export, record
from b24_stage_arbiter.storage import Storage


def test_snapshot_export_keeps_only_synthetic_values(tmp_path: Path) -> None:
    private = "Private Person +79990000000 private@real.example secret-token"
    raw = tmp_path / "raw"
    output = tmp_path / "fixtures"
    db = tmp_path / "test.sqlite"
    storage = Storage(db)
    storage.initialize()
    with storage.transaction() as conn:
        conn.execute(
            "INSERT INTO audit_log VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                private,
                987,
                0,
                "NEW",
                json.dumps({"auth": private}),
                "a" * 64,
                json.dumps({"verdict": "rollback", "reasoning": private}),
                private,
                private,
            ),
        )
    record(
        raw,
        "deal_get",
        {"result": {"ID": "987", "TITLE": private, "UF_CRM_PRIVATE": private}},
    )
    record(raw, "deal_get", {"result": {}})
    record(
        raw,
        "webhook_on_deal_update",
        {
            "event": "ONCRMDEALUPDATE",
            "auth[application_token]": private,
            "data[FIELDS][ID]": "987",
            private: private,
        },
    )
    export(raw, output, db, [987])

    assert json.loads((output / "deal_get.json").read_text()) == {
        "result": {"ID": "101", "TITLE": "Example deal"}
    }
    for path in output.iterdir():
        public = path.read_text()
        for value in (private, "987", "secret-token", "real.example", "+79990000000"):
            assert value not in public
    assert private in (raw / "audit_records.json").read_text()
