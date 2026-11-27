import pandas as pd
import pytest

from retl.experiments import setup
from retl.sync import Client, Stats, mapping, plan, reconcile, row_hash, sync_contacts, sync_events
from retl.warehouse import customers, events, next_day


@pytest.fixture
def small():
    return customers(400, seed=5)


def test_hash_ignores_key_order():
    a = {"x": 1, "y": 2}
    assert row_hash(a) == row_hash({"y": 2, "x": 1})


def test_second_run_with_no_changes_sends_nothing(small):
    _, http, con = setup()
    sync_contacts(con, Client(http, Stats()), small)
    assert plan(con, small) == []


def test_changes_new_and_deleted_rows_are_planned(small):
    _, http, con = setup()
    sync_contacts(con, Client(http, Stats()), small)
    day2, changed, new, gone = next_day(small, changed=0.05, new=0.02, deleted=0.02)
    todo = plan(con, day2)
    # a changed row can also be one that left, so count what really differs between the two days
    before = small.set_index("customer_id")
    differs = [c for c, r in day2.set_index("customer_id").iterrows()
               if c not in before.index or not r.equals(before.loc[c])]
    assert len(todo) == len(differs) + gone
    assert len(differs) <= changed + new
    assert sum(p.get("archived") is True for p in todo) == gone


def test_bad_emails_are_dead_lettered_not_resent(small):
    _, http, con = setup()
    s = sync_contacts(con, Client(http, Stats()), small)
    bad = (~small.email.str.contains("@")).sum()
    assert s.rejected == bad
    assert sync_contacts(con, Client(http, Stats()), small).records_sent == 0


def test_reconcile_is_clean_after_two_days(small):
    _, http, con = setup()
    sync_contacts(con, Client(http, Stats()), small)
    day2, *_ = next_day(small)
    sync_contacts(con, Client(http, Stats()), day2)
    r = reconcile(http, day2, con)
    assert r["missing_in_crm"] == 0 and r["should_be_archived_but_live"] == 0 and r["field_mismatches"] == 0


def test_idempotency_key_prevents_duplicates_on_retry(small):
    st, http, con = setup(lost_response_rate=0.3, seed=1)
    ev = events(small)
    sync_events(con, Client(http, Stats()), ev, use_idempotency_key=True)
    ids = pd.Series([e["event_id"] for e in st.events])
    assert len(ids) == len(ev) and not ids.duplicated().any()


def test_resume_after_crash_does_not_resend_done_batches(small):
    _, http, con = setup()
    first = Stats()
    with pytest.raises(RuntimeError):
        sync_contacts(con, Client(http, first), small, crash_after_batches=2)
    second = sync_contacts(con, Client(http, Stats()), small)
    assert first.records_sent + second.records_sent == len(small)


def test_mapping_renames_fields(small):
    p = mapping(small.iloc[0].to_dict())
    assert set(p) == {"external_id", "email", "plan_tier", "churn_risk", "ltv_usd", "archived"}
