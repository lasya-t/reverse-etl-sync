"""The warehouse side: customer scores and product events in DuckDB, changing from day to day."""
from __future__ import annotations

import duckdb
import numpy as np
import pandas as pd


def customers(n: int = 5_000, seed: int = 0) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    ids = [f"C{i:06d}" for i in range(n)]
    email = [f"user{i}@example.com" for i in range(n)]
    for i in rng.choice(n, 25, replace=False):  # a few bad emails the CRM will refuse
        email[i] = f"user{i}-at-example.com"
    return pd.DataFrame({"customer_id": ids, "email": email,
                         "plan": rng.choice(["basic", "plus", "max"], n),
                         "churn_score": rng.random(n).round(3),
                         "lifetime_value": rng.gamma(2, 300, n).round(2)})


def next_day(df: pd.DataFrame, seed: int = 1, changed: float = 0.03, new: float = 0.01, deleted: float = 0.005):
    """Some scores change, some customers join, a few leave."""
    rng = np.random.default_rng(seed)
    df = df.copy()
    idx = rng.choice(len(df), int(changed * len(df)), replace=False)
    df.loc[idx, "churn_score"] = rng.random(len(idx)).round(3)
    gone = set(rng.choice(df.customer_id, int(deleted * len(df)), replace=False))
    df = df[~df.customer_id.isin(gone)]
    start = max(int(c[1:]) for c in df.customer_id) + 1
    k = int(new * len(df))
    add = pd.DataFrame({"customer_id": [f"C{i:06d}" for i in range(start, start + k)],
                        "email": [f"user{i}@example.com" for i in range(start, start + k)],
                        "plan": "basic", "churn_score": rng.random(k).round(3), "lifetime_value": 0.0})
    return pd.concat([df, add], ignore_index=True), len(idx), k, len(gone)


def events(df: pd.DataFrame, per_customer: float = 0.6, seed: int = 2) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    who = rng.choice(df.customer_id, int(per_customer * len(df)))
    return pd.DataFrame({"event_id": [f"E{i:07d}" for i in range(len(who))], "customer_id": who,
                         "type": rng.choice(["plan_viewed", "support_ticket", "upgrade_started"], len(who))})


def connect(path: str = ":memory:") -> duckdb.DuckDBPyConnection:
    return duckdb.connect(path)
