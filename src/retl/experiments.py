from __future__ import annotations

import pandas as pd
from fastapi.testclient import TestClient

from retl.crm import CRMState, create_app
from retl.sync import Client, Stats, reconcile, sync_contacts, sync_events
from retl.warehouse import connect, customers, events, next_day


def setup(**crm_kw):
    st = CRMState(**crm_kw)
    return st, TestClient(create_app(st)), connect()


def full_vs_diff() -> pd.DataFrame:
    rows = []
    for full in (True, False):
        st, http, con = setup()
        day1 = customers()
        sync_contacts(con, Client(http, Stats()), day1)
        day2, changed, new, gone = next_day(day1)
        s = sync_contacts(con, Client(http, Stats()), day2, full=full)
        r = reconcile(http, day2, con)
        rows.append({"day_2_sync": "full" if full else "changes only", "records_sent": s.records_sent,
                     "requests": s.requests, "rejected_again": s.rejected,
                     "missing_in_crm": r["missing_in_crm"], "should_be_archived_but_live": r["should_be_archived_but_live"],
                     "field_mismatches": r["field_mismatches"]})
    rows[-1]["note"] = f"{changed} changed, {new} new, {gone} left"
    return pd.DataFrame(rows).fillna("")


def lost_responses(rate: float = 0.1) -> pd.DataFrame:
    """The CRM applies 10% of batches and then answers 502. The client retries."""
    rows = []
    for key in (False, True):
        st, http, con = setup(lost_response_rate=rate, seed=3)
        ev = events(customers())
        s = sync_events(con, Client(http, Stats()), ev, use_idempotency_key=key)
        ids = pd.Series([e["event_id"] for e in st.events])
        rows.append({"idempotency_key": key, "events_in_warehouse": len(ev), "events_in_crm": len(ids),
                     "duplicated_events": int(ids.duplicated().sum()), "retries_after_502": s.server_errors})
    return pd.DataFrame(rows)


def rate_limits() -> pd.DataFrame:
    rows = []
    for honour in (True, False):
        st, http, con = setup(rate_per_s=40, burst=8)
        stats = Stats()
        try:
            sync_contacts(con, Client(http, stats, honour_retry_after=honour, max_attempts=6), customers())
            outcome = "completed"
        except RuntimeError as e:
            outcome = str(e).split(":")[1].strip()
        synced = con.execute("select count(*) from sync_state").fetchone()[0]
        rows.append({"honours_retry_after": honour, "outcome": outcome, "requests": stats.requests,
                     "got_429": stats.rate_limited, "contacts_synced": synced})
    return pd.DataFrame(rows)


def crash_and_resume() -> pd.DataFrame:
    st, http, con = setup()
    src = customers()
    first = Stats()
    try:
        sync_contacts(con, Client(http, first), src, crash_after_batches=20)
    except RuntimeError:
        pass
    second = sync_contacts(con, Client(http, Stats()), src)
    r = reconcile(http, src, con)
    return pd.DataFrame([{"sent_before_crash": first.records_sent, "sent_on_rerun": second.records_sent,
                          "total_sent": first.records_sent + second.records_sent, "rows": len(src),
                          "missing_in_crm": r["missing_in_crm"], "field_mismatches": r["field_mismatches"]}])
