"""Sync warehouse rows to the CRM: only what changed, in batches, with retries that are safe to repeat."""
from __future__ import annotations

import hashlib
import json
import random
import time
from dataclasses import dataclass, field

import duckdb
import httpx
import pandas as pd

BATCH = 100


def mapping(row: dict) -> dict:
    """Warehouse columns to CRM fields."""
    return {"external_id": row["customer_id"], "email": row["email"], "plan_tier": row["plan"],
            "churn_risk": row["churn_score"], "ltv_usd": row["lifetime_value"], "archived": False}


def row_hash(payload: dict) -> str:
    return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()[:16]


@dataclass
class Stats:
    requests: int = 0
    retries: int = 0
    rate_limited: int = 0
    server_errors: int = 0
    records_sent: int = 0
    rejected: int = 0
    slept_s: float = 0.0
    extra: dict = field(default_factory=dict)


class Client:
    """POST with retries. 429 waits for Retry-After; 5xx and timeouts back off exponentially with jitter."""

    def __init__(self, http: httpx.Client, stats: Stats, max_attempts: int = 6, honour_retry_after: bool = True,
                 base_delay: float = 0.05, seed: int = 0):
        self.http, self.stats, self.max_attempts = http, stats, max_attempts
        self.honour_retry_after, self.base_delay = honour_retry_after, base_delay
        self.rng = random.Random(seed)

    def _sleep(self, s: float):
        self.stats.slept_s += s
        time.sleep(s)

    def post(self, path: str, body: dict, headers: dict | None = None) -> dict:
        for attempt in range(1, self.max_attempts + 1):
            self.stats.requests += 1
            r = self.http.post(path, json=body, headers=headers or {})
            if r.status_code < 400:
                return r.json()
            if attempt == self.max_attempts:
                break
            self.stats.retries += 1
            if r.status_code == 429:
                self.stats.rate_limited += 1
                wait = float(r.headers.get("Retry-After", "0.1")) if self.honour_retry_after else 0.0
                self._sleep(wait)
            elif r.status_code >= 500:
                self.stats.server_errors += 1
                self._sleep(self.base_delay * 2 ** (attempt - 1) * (0.5 + self.rng.random()))
            else:
                r.raise_for_status()
        raise RuntimeError(f"{path}: gave up after {self.max_attempts} attempts (last status {r.status_code})")


def init_state(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("create table if not exists sync_state (external_id varchar primary key, row_hash varchar, "
                "archived boolean, synced_at timestamp)")
    con.execute("create table if not exists dead_letter (external_id varchar primary key, row_hash varchar, "
                "error varchar, seen_at timestamp)")
    con.execute("create table if not exists events_sent (batch_key varchar primary key, sent_at timestamp)")


def plan(con: duckdb.DuckDBPyConnection, source: pd.DataFrame, full: bool = False) -> list[dict]:
    """Payloads to send: new or changed rows, plus archive markers for rows that left the warehouse."""
    state = dict(con.execute("select external_id, row_hash from sync_state where not archived").fetchall())
    # a row the CRM refused is not resent until it changes; resending it daily would only fail again
    refused = dict(con.execute("select external_id, row_hash from dead_letter").fetchall())
    out = []
    for row in source.to_dict("records"):
        p = mapping(row)
        h = row_hash(p)
        if full or (state.get(p["external_id"]) != h and refused.get(p["external_id"]) != h):
            out.append(p)
    current = set(source.customer_id)
    out += [{"external_id": k, "archived": True} for k in state if k not in current]
    return out


def sync_contacts(con, client: Client, source: pd.DataFrame, full: bool = False,
                  crash_after_batches: int | None = None) -> Stats:
    init_state(con)
    todo = plan(con, source, full)
    for b, start in enumerate(range(0, len(todo), BATCH)):
        if crash_after_batches is not None and b == crash_after_batches:
            raise RuntimeError("simulated crash")
        batch = todo[start:start + BATCH]
        res = client.post("/contacts/batch", {"records": batch})
        client.stats.records_sent += len(batch)
        by_id = {p["external_id"]: p for p in batch}
        ok = [r["external_id"] for r in res["results"] if r["status"] == "ok"]
        bad = [(r["external_id"], r["error"]) for r in res["results"] if r["status"] != "ok"]
        client.stats.rejected += len(bad)
        # state is written per batch, so a crash loses at most one batch of progress
        done = pd.DataFrame({"k": ok, "h": [row_hash(by_id[k]) for k in ok],
                             "a": [bool(by_id[k].get("archived")) for k in ok]})
        con.execute("insert or replace into sync_state select k, h, a, now() from done")
        if bad:
            rej = pd.DataFrame({"k": [k for k, _ in bad], "h": [row_hash(by_id[k]) for k, _ in bad],
                                "e": [e for _, e in bad]})
            con.execute("insert or replace into dead_letter select k, h, e, now() from rej")
    client.stats.extra["planned"] = len(todo)
    return client.stats


def sync_events(con, client: Client, events: pd.DataFrame, use_idempotency_key: bool = True) -> Stats:
    """Events are append-only in the CRM. The idempotency key is derived from the batch's content, so a retry
    (or a rerun of the job) sends the same key and the CRM ignores the repeat."""
    init_state(con)
    rows = events.to_dict("records")
    for start in range(0, len(rows), BATCH):
        batch = rows[start:start + BATCH]
        key = "ev-" + row_hash({"ids": [r["event_id"] for r in batch]})
        if con.execute("select 1 from events_sent where batch_key = ?", [key]).fetchall():
            continue
        headers = {"Idempotency-Key": key} if use_idempotency_key else {}
        client.post("/events/batch", {"events": batch}, headers)
        client.stats.records_sent += len(batch)
        con.execute("insert into events_sent values (?, now())", [key])
    return client.stats


def reconcile(http: httpx.Client, source: pd.DataFrame, con) -> dict:
    """Page through the CRM and compare with the warehouse."""
    crm, cursor = {}, 0
    while cursor is not None:
        r = http.get("/contacts", params={"cursor": cursor})
        if r.status_code == 429:
            time.sleep(float(r.headers["Retry-After"]))
            continue
        page = r.json()
        crm.update({c["external_id"]: c for c in page["data"]})
        cursor = page["next_cursor"]
    dead = {r[0] for r in con.execute("select distinct external_id from dead_letter").fetchall()}
    want = {p["external_id"]: p for p in map(mapping, source.to_dict("records"))}
    live = {k for k, c in crm.items() if not c.get("archived")}
    mismatched = [k for k in want.keys() & live if any(crm[k].get(f) != v for f, v in want[k].items())]
    return {"warehouse_rows": len(want), "crm_live": len(live),
            "missing_in_crm": len(want.keys() - live - dead), "dead_lettered": len(want.keys() & dead),
            "should_be_archived_but_live": len(live - want.keys()), "field_mismatches": len(mismatched)}
