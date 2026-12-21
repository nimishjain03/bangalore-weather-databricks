import argparse
import datetime as dt


def parse_args(description: str, extra=None):
    """Every job takes --run-date (Airflow passes {{ ds }}) so re-runs are deterministic and idempotent."""
    p = argparse.ArgumentParser(description=description)
    p.add_argument("--run-date", required=True, type=lambda s: dt.date.fromisoformat(s))
    p.add_argument("--landing-path", default="s3a://landing/cards")
    if extra:
        extra(p)
    return p.parse_args()
