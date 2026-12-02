"""Guard published snapshots and policies against credentials and contact data."""

import re
from pathlib import Path
from urllib.parse import unquote

import pytest
from conftest import ROOT, TOKEN

from b24_stage_arbiter.policies import index_policies, load_policy

DATA_FILES = sorted(
    path
    for directory in (ROOT / "fixtures" / "live_snapshots", ROOT / "policies")
    for path in directory.rglob("*")
    if path.is_file()
)
PLACEHOLDER_PORTALS = {"portal.example.invalid"}
EMAIL = re.compile(r"[\w.+%-]+@[\w.-]+\.[a-z]{2,}", re.IGNORECASE)
PORTAL = re.compile(r"(?:[\w-]+\.)+bitrix24\.ru\b", re.IGNORECASE)
KEY = re.compile(r"\bsk-[a-z0-9_-]{6,}", re.IGNORECASE)
REST_CREDENTIAL = re.compile(r"/rest/\d+/[^/\s\"']+", re.IGNORECASE)
AUTH_HEADER = re.compile(r"\bBearer\s+[a-z0-9._~-]+", re.IGNORECASE)
CREDENTIAL_FIELD = re.compile(
    r"""(?:[\w-]*(?:token|secret|api[_-]?key|password)(?:\])?|auth\[member_id\]|"""
    r"""member_id)["']?\s*[:=]\s*["']?([^\s"'#,&}\]]+)""",
    re.IGNORECASE,
)
TIMESTAMP = re.compile(r"\b\d{4}-\d{2}-\d{2}T[\d:.]+(?:Z|[+-][\d:]+)")
WEBHOOK_EPOCH = re.compile(r""""ts"\s*:\s*"?\d{10}"?(?=\s*[,}])""")
PHONE = re.compile(r"(?<![\w.+])\+?\(?\d(?:[ ().-]*\d){9,14}(?![\w.])")


def _findings(content: str) -> set[str]:
    text = unquote(content)
    findings = set()
    if KEY.search(text) or REST_CREDENTIAL.search(text) or AUTH_HEADER.search(text):
        findings.add("API credentials")
    if set(CREDENTIAL_FIELD.findall(text)) - {TOKEN, "synthetic-member", "null"}:
        findings.add("credential field")
    if any(host.lower() not in PLACEHOLDER_PORTALS for host in PORTAL.findall(text)):
        findings.add("Bitrix24 portal")
    if EMAIL.search(text):
        findings.add("email")
    if PHONE.search(WEBHOOK_EPOCH.sub("", TIMESTAMP.sub("", text))):
        findings.add("telephone")
    return findings


@pytest.mark.parametrize(
    "path", DATA_FILES, ids=[path.relative_to(ROOT).as_posix() for path in DATA_FILES]
)
def test_published_data_is_sanitized(path: Path) -> None:
    assert not _findings(path.read_text("utf-8"))


@pytest.mark.parametrize(
    ("sample", "kind"),
    [
        ("auth[application_token]=example-credential", "credential field"),
        ('"access_token": "example-credential"', "credential field"),
        ("key: sk-proj-example-only", "API credentials"),
        (
            "https://portal.example.invalid/rest/1/example-credential/",
            "API credentials",
        ),
        ("https://example.bitrix24.ru/rest/", "Bitrix24 portal"),
        ("user@example.invalid", "email"),
        ("+7 (000) 000-00-00", "telephone"),
    ],
)
def test_scanner_detects_synthetic_leak_samples(sample: str, kind: str) -> None:
    assert kind in _findings(sample)


def test_yaml_policy_and_rule_ids_are_unique() -> None:
    paths = [
        path
        for path in DATA_FILES
        if path.is_relative_to(ROOT / "policies") and path.suffix in {".yaml", ".yml"}
    ]
    assert paths
    # The current policy contract identifies each gate by its YAML filename stem.
    policy_ids = [path.stem for path in paths]
    assert len(policy_ids) == len(set(policy_ids))
    policies = [load_policy(path) for path in paths]
    index_policies(policies)
    rule_ids = [rule.rule_id for policy in policies for rule in policy.rules]
    assert len(rule_ids) == len(set(rule_ids))
