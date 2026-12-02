"""FastAPI receiver for Bitrix24 webhook deliveries."""

import hashlib
import hmac
import json
import os
import sqlite3
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal
from urllib.parse import parse_qsl

import httpx
from fastapi import FastAPI, HTTPException, Request
from pydantic import AwareDatetime, Field, ValidationError

from b24_stage_arbiter.arbiter import LiveArbiter
from b24_stage_arbiter.b24_client import B24Client, B24Error
from b24_stage_arbiter.contracts import ArbiterVerdict, Contract, NonEmpty
from b24_stage_arbiter.judge import JudgeProtocol, LLMJudge, MockJudge
from b24_stage_arbiter.policies import load_policies
from b24_stage_arbiter.snapshots import NAMES, record
from b24_stage_arbiter.storage import Storage


class Delivery(Contract):
    """Event fields used to identify and resolve an authenticated delivery."""

    event_id: NonEmpty | None = None
    event_type: Literal["ONCRMDEALUPDATE", "STAGE_CHANGED"]
    deal_id: int = Field(gt=0)
    category_id: int | None = Field(default=None, ge=0)
    stage_id: NonEmpty | None = None
    timestamp: AwareDatetime

    def identity(self, secret: bytes) -> str:
        """Return the explicit or derived idempotency key."""
        if self.event_id is not None:
            return self.event_id
        key = json.dumps(
            [self.event_type, self.deal_id, self.timestamp.astimezone(UTC).isoformat()],
            separators=(",", ":"),
        ).encode("utf-8")
        return hmac.new(secret, key, hashlib.sha256).hexdigest()


def _object(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _first(*values: Any) -> Any:
    return next((value for value in values if value is not None), None)


async def _payload(request: Request) -> dict[str, Any]:
    content_type = request.headers.get("content-type", "").split(";", 1)[0].strip()
    try:
        if content_type == "application/json":
            payload = await request.json()
            if isinstance(payload, dict):
                return dict(payload)
        elif content_type == "application/x-www-form-urlencoded":
            pairs = parse_qsl(
                (await request.body()).decode("utf-8"),
                keep_blank_values=True,
                max_num_fields=1024,
                encoding="utf-8",
                errors="strict",
            )
            if len(dict(pairs)) == len(pairs):
                return dict(pairs)
        else:
            raise HTTPException(status_code=415, detail="Unsupported content type")
    except (ValueError, UnicodeError):
        pass
    raise HTTPException(status_code=422, detail="Invalid webhook body")


def parse_delivery(payload: dict[str, Any]) -> Delivery:
    """Normalize the fields of a decoded webhook form or JSON delivery."""
    nested = _object(payload.get("event"))
    fields = _object(_object(payload.get("data")).get("FIELDS"))
    event_type = _first(
        nested.get("event_type"), payload.get("event_type"), payload.get("event")
    )
    return Delivery.model_validate(
        dict(
            event_id=_first(nested.get("event_id"), payload.get("event_id")),
            event_type=str(event_type).upper(),
            deal_id=_first(
                nested.get("deal_id"),
                payload.get("deal_id"),
                fields.get("ID"),
                payload.get("data[FIELDS][ID]"),
            ),
            category_id=_first(
                nested.get("category_id"),
                payload.get("category_id"),
                fields.get("CATEGORY_ID"),
                payload.get("data[FIELDS][CATEGORY_ID]"),
            ),
            stage_id=_first(
                nested.get("stage_id"),
                payload.get("stage_id"),
                fields.get("STAGE_ID"),
                payload.get("data[FIELDS][STAGE_ID]"),
            ),
            timestamp=_first(
                nested.get("timestamp"),
                payload.get("timestamp"),
                payload.get("ts"),
                datetime.fromtimestamp(0, UTC),
            ),
        )
    )


def judge_from_env(
    client: httpx.AsyncClient, mode: Literal["mock", "llm"]
) -> JudgeProtocol:
    """Bind the selected judge to its configured endpoint."""
    if mode == "mock":
        return MockJudge()
    key = os.environ.get("OPENAI_API_KEY")
    model = os.environ.get("OPENAI_MODEL")
    if not key or not model:
        raise ValueError(
            "OPENAI_API_KEY and OPENAI_MODEL are required for the LLM judge"
        )
    base_url = os.environ.get("OPENAI_BASE_URL") or "https://api.openai.com/v1"
    return LLMJudge(client, key, model, base_url)


def create_app(
    db: Path,
    policies: Path,
    *,
    judge_mode: Literal["mock", "llm"] = "llm",
    b24_transport: httpx.AsyncBaseTransport | None = None,
    llm_transport: httpx.AsyncBaseTransport | None = None,
) -> FastAPI:
    """Create a single-worker webhook application with managed HTTP clients."""
    storage = Storage(db)
    active = load_policies(policies)
    token = os.environ.get("B24_OUTBOUND_TOKEN")
    url = os.environ.get("B24_WEBHOOK_URL")
    if not token or not url:
        raise ValueError("B24_OUTBOUND_TOKEN and B24_WEBHOOK_URL are required")
    secret = token.encode("utf-8")
    rate = float(os.environ.get("B24_RATE_LIMIT_RPS") or "2.0")
    capture_id = int(os.environ.get("B24_SNAPSHOT_DEAL_ID") or "0")
    raw = Path(".env.live_snapshots") / str(capture_id)

    def capture_response(
        method: str, params: dict[str, Any], response: dict[str, Any]
    ) -> None:
        filters = params.get("filter", {})
        if capture_id and capture_id in (
            params.get("id"), filters.get("ENTITY_ID"), filters.get("OWNER_ID")
        ) and method in NAMES:
            record(raw, NAMES[method], response)

    arbiter: LiveArbiter

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        nonlocal arbiter
        storage.initialize()
        async with (
            httpx.AsyncClient(transport=b24_transport) as b24_http,
            httpx.AsyncClient(transport=llm_transport) as llm_http,
        ):
            arbiter = LiveArbiter(
                storage,
                active,
                B24Client(b24_http, url, rate, observe=capture_response),
                judge_from_env(llm_http, judge_mode),
            )
            yield

    app = FastAPI(lifespan=lifespan)

    @app.get("/health")
    def health() -> dict[str, Any]:
        try:
            healthy = storage.healthy()
        except sqlite3.Error:
            healthy = False
        if not healthy or not active:
            raise HTTPException(status_code=503, detail="Arbiter unavailable")
        return {"status": "ok", "journal_mode": "wal", "policies": len(active)}

    @app.post("/webhooks/b24")
    async def webhook(request: Request) -> ArbiterVerdict:
        payload = await _payload(request)
        supplied = _first(
            _object(payload.get("auth")).get("application_token"),
            payload.get("auth[application_token]"),
            payload.get("application_token"),
        )
        if not isinstance(supplied, str) or not hmac.compare_digest(
            supplied.encode("utf-8"), secret
        ):
            raise HTTPException(status_code=401, detail="Invalid application token")
        try:
            delivery = parse_delivery(payload)
        except ValidationError:
            raise HTTPException(
                status_code=422, detail="Invalid event fields"
            ) from None
        if (
            capture_id == delivery.deal_id
            and delivery.event_id is None
            and delivery.event_type == "ONCRMDEALUPDATE"
            and request.headers.get("content-type", "").split(";", 1)[0].strip()
            == "application/x-www-form-urlencoded"
        ):
            record(raw, "webhook_on_deal_update", payload)
        try:
            return await arbiter.handle(
                delivery.identity(secret),
                delivery.event_type,
                delivery.deal_id,
                delivery.timestamp,
                category_id=delivery.category_id,
                stage_id=delivery.stage_id,
            )
        except (B24Error, KeyError, ValidationError):
            raise HTTPException(
                status_code=503, detail="Deal lookup unavailable"
            ) from None

    return app
