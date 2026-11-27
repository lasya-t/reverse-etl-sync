"""A small mock CRM API with the habits of real ones: batch limits, rate limits, per-record validation
errors, occasional 502s after the write already happened, and cursor pagination."""
from __future__ import annotations

import random
import threading
import time

from fastapi import FastAPI, Header, Request
from fastapi.responses import JSONResponse

MAX_BATCH = 100


class CRMState:
    def __init__(self, rate_per_s: float = 40, burst: int = 8, lost_response_rate: float = 0.0, seed: int = 0):
        self.contacts: dict[str, dict] = {}
        self.events: list[dict] = []
        self.idempotency: dict[str, dict] = {}
        self.requests = 0
        self.rejected_429 = 0
        self.rate, self.burst, self.tokens, self.last = rate_per_s, burst, float(burst), time.monotonic()
        self.lost_response_rate = lost_response_rate
        self.rng = random.Random(seed)
        self.lock = threading.Lock()

    def take_token(self) -> float:
        """Token bucket. Returns 0 if the request may go ahead, else seconds until a token is free."""
        now = time.monotonic()
        self.tokens = min(self.burst, self.tokens + (now - self.last) * self.rate)
        self.last = now
        if self.tokens >= 1:
            self.tokens -= 1
            return 0.0
        return (1 - self.tokens) / self.rate


def create_app(state: CRMState) -> FastAPI:
    app = FastAPI(title="mock CRM")

    def gate():
        with state.lock:
            state.requests += 1
            wait = state.take_token()
            if wait:
                state.rejected_429 += 1
                return JSONResponse({"error": "rate limited"}, status_code=429,
                                    headers={"Retry-After": f"{wait:.3f}"})
        return None

    def maybe_lose(body: dict):
        # the write happened, but the response never makes it back
        if state.rng.random() < state.lost_response_rate:
            return JSONResponse({"error": "bad gateway"}, status_code=502)
        return body

    @app.post("/contacts/batch")
    async def upsert_contacts(request: Request):
        if (r := gate()) is not None:
            return r
        body = await request.json()
        if len(body["records"]) > MAX_BATCH:
            return JSONResponse({"error": f"at most {MAX_BATCH} records"}, status_code=413)
        results = []
        for rec in body["records"]:
            # a partial update (such as an archive marker) may leave the email out; only check it when present
            new = rec["external_id"] not in state.contacts
            if (new or "email" in rec) and "@" not in (rec.get("email") or ""):
                results.append({"external_id": rec["external_id"], "status": "error", "error": "invalid email"})
                continue
            state.contacts[rec["external_id"]] = {**state.contacts.get(rec["external_id"], {}), **rec}
            results.append({"external_id": rec["external_id"], "status": "ok"})
        return maybe_lose({"results": results})

    @app.post("/events/batch")
    async def append_events(request: Request, idempotency_key: str | None = Header(default=None)):
        if (r := gate()) is not None:
            return r
        if idempotency_key and idempotency_key in state.idempotency:
            return state.idempotency[idempotency_key]  # replay the original answer, apply nothing
        body = await request.json()
        state.events.extend(body["events"])  # append-only: sending twice records twice
        resp = {"accepted": len(body["events"])}
        if idempotency_key:
            state.idempotency[idempotency_key] = resp
        return maybe_lose(resp)

    @app.get("/contacts")
    def list_contacts(cursor: int = 0, limit: int = 200):
        if (r := gate()) is not None:
            return r
        keys = sorted(state.contacts)
        page = [state.contacts[k] for k in keys[cursor:cursor + limit]]
        nxt = cursor + limit if cursor + limit < len(keys) else None
        return {"data": page, "next_cursor": nxt}

    return app
