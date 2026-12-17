"""
Creates daily policy files, standing in for a feed from the policy system.

Each file is a full daily SNAPSHOT of all policies (a common vendor-feed style):
    data/incoming/policies_2026-12-12.csv
    data/incoming/policies_2026-12-13.csv  ...
From one day to the next a few deductibles change (Wednesday's dbt models use
that history), and a few broken rows are mixed in to test validation.

Run (project folder, .venv active):
    python -m pipeline.make_policy_files                         # Dec 12, 13, 14
    python -m pipeline.make_policy_files --start 2026-12-15 --days 1   # one more day
"""

import argparse
import csv
import os
import random
from datetime import date, timedelta

OUT_DIR = os.path.join("data", "incoming")
POLICIES = [f"P-{n}" for n in range(1001, 1051)]     # same numbers the producer uses
COLUMNS = ["policy_number", "policy_type", "state", "deductible", "effective_date"]

BROKEN_ROWS = [
    {"policy_number": "", "policy_type": "Auto", "state": "IL", "deductible": "500",
     "effective_date": "2026-01-01"},                                    # missing policy number
    {"policy_number": "P-1099", "policy_type": "Auto", "state": "ZZ", "deductible": "500",
     "effective_date": "2026-01-01"},                                    # invalid state
    {"policy_number": "P-1098", "policy_type": "Boat", "state": "TX", "deductible": "-250",
     "effective_date": "2026-01-01"},                                    # invalid type
]


def base_policies():
    """The starting state of every policy (same every time: fixed random seed)."""
    rng = random.Random(7)
    return {
        p: {
            "policy_number": p,
            "policy_type": rng.choice(["Auto", "Homeowners", "Renters"]),
            "state": rng.choice(["IL", "TX", "NY", "FL", "OH"]),
            "deductible": rng.choice([250, 500, 1000]),
            "effective_date": (date(2025, 1, 1) + timedelta(days=rng.randint(0, 600))).isoformat(),
        }
        for p in POLICIES
    }


def policies_on(day):
    """Policies as they stand on a given day: a few deductibles change each day."""
    policies = base_policies()
    current = date(2026, 12, 12)
    while current < day:
        current += timedelta(days=1)
        rng = random.Random(current.toordinal())
        for p in rng.sample(POLICIES, 3):                  # 3 policies change per day
            policies[p]["deductible"] = rng.choice([250, 500, 1000, 2000])
    return policies


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--start", default="2026-12-12", help="first file date (YYYY-MM-DD)")
    parser.add_argument("--days", type=int, default=3, help="how many daily files")
    args = parser.parse_args()

    os.makedirs(OUT_DIR, exist_ok=True)
    first = date.fromisoformat(args.start)
    for i in range(args.days):
        day = first + timedelta(days=i)
        rows = list(policies_on(day).values())
        rows.append(BROKEN_ROWS[day.toordinal() % len(BROKEN_ROWS)])   # one broken row per file
        path = os.path.join(OUT_DIR, f"policies_{day.isoformat()}.csv")
        with open(path, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=COLUMNS)
            writer.writeheader()
            writer.writerows(rows)
        print(f"Wrote {path} ({len(rows)} rows, 1 deliberately broken)")


if __name__ == "__main__":
    main()
