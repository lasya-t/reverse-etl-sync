"""python -m retl"""
import pandas as pd

from retl import experiments as ex

pd.set_option("display.width", 220)


def main() -> None:
    for title, fn in (("day 2: full resync vs changes only", ex.full_vs_diff),
                      ("events when 10% of responses are lost after the write", ex.lost_responses),
                      ("rate limit: 40 requests/s, burst 8", ex.rate_limits),
                      ("crash after 20 batches, then rerun", ex.crash_and_resume)):
        print(f"\n== {title}\n{fn().to_string(index=False)}")


if __name__ == "__main__":
    main()
