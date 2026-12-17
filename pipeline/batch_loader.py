"""
Batch loader: daily policy files -> Postgres 'raw_policies'.

Three ideas from Week 1, in one script:
  1. WATERMARK   Remembers the last file date loaded (table load_watermarks), so a
                 normal run loads only NEW files.
  2. IDEMPOTENT  Each day is loaded as: delete that day's rows, then insert, in ONE
                 transaction. Rerunning a day (a retry or a backfill) never duplicates.
  3. QUALITY     Bad rows go to raw_policies_rejected with a reason; good rows load.

Run (project folder, .venv active, `docker compose up -d` running):
    python -m pipeline.batch_loader                      # load files newer than the watermark
    python -m pipeline.batch_loader --date 2026-12-13    # (re)load one day: a safe backfill
Settings from environment variables:
    DATABASE_URL   (default postgresql://claims:claims@localhost:5432/claims)
    POLICY_DIR     (default data/incoming)
"""

import argparse
import csv
import glob
import os
import re
from datetime import date

import psycopg

from pipeline.validation import validate_policy_row

SOURCE = "policies"
FILE_PATTERN = re.compile(r"policies_(\d{4}-\d{2}-\d{2})\.csv$")

CREATE_REJECTS = """
CREATE TABLE IF NOT EXISTS raw_policies_rejected (
    load_date   DATE NOT NULL,
    line_number INT  NOT NULL,
    raw_row     TEXT,
    reason      TEXT NOT NULL,
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (load_date, line_number)
)
"""

INSERT_POLICY = """
INSERT INTO raw_policies (policy_number, policy_type, state, deductible, effective_date, load_date)
VALUES (%(policy_number)s, %(policy_type)s, %(state)s, %(deductible)s, %(effective_date)s, %(load_date)s)
"""

INSERT_REJECT = """
INSERT INTO raw_policies_rejected (load_date, line_number, raw_row, reason)
VALUES (%(load_date)s, %(line_number)s, %(raw_row)s, %(reason)s)
"""

UPDATE_WATERMARK = """
INSERT INTO load_watermarks (source, last_loaded) VALUES (%s, %s)
ON CONFLICT (source) DO UPDATE
SET last_loaded = GREATEST(load_watermarks.last_loaded, EXCLUDED.last_loaded),
    updated_at  = now()
"""


def find_files(folder):
    """Return {date: path} for every policies_YYYY-MM-DD.csv in the folder."""
    files = {}
    for path in glob.glob(os.path.join(folder, "policies_*.csv")):
        match = FILE_PATTERN.search(os.path.basename(path))
        if match:
            files[date.fromisoformat(match.group(1))] = path
    return files


def read_and_validate(path, load_date):
    """Split a file into good rows and rejected rows."""
    good, rejected = [], []
    with open(path, newline="") as f:
        for line_number, row in enumerate(csv.DictReader(f), start=2):   # line 1 = header
            clean, error = validate_policy_row(row)
            if error:
                rejected.append({"load_date": load_date, "line_number": line_number,
                                 "raw_row": ",".join(str(v) for v in row.values()),
                                 "reason": error})
            else:
                clean["load_date"] = load_date
                good.append(clean)
    return good, rejected


def load_day(db, load_date, path):
    good, rejected = read_and_validate(path, load_date)
    with db.transaction():                    # all of this day, or nothing
        db.execute("DELETE FROM raw_policies WHERE load_date = %s", (load_date,))
        db.execute("DELETE FROM raw_policies_rejected WHERE load_date = %s", (load_date,))
        with db.cursor() as cur:
            if good:
                cur.executemany(INSERT_POLICY, good)
            if rejected:
                cur.executemany(INSERT_REJECT, rejected)
        db.execute(UPDATE_WATERMARK, (SOURCE, load_date))
    print(f"  {load_date}: {len(good)} loaded, {len(rejected)} rejected  ({os.path.basename(path)})")
    for r in rejected:
        print(f"      rejected line {r['line_number']}: {r['reason']}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", help="(re)load just this day, YYYY-MM-DD, ignoring the watermark")
    args = parser.parse_args()

    folder = os.getenv("POLICY_DIR", os.path.join("data", "incoming"))
    files = find_files(folder)
    if not files:
        print(f"No policy files in {folder}. Run: python -m pipeline.make_policy_files")
        return

    with psycopg.connect(os.getenv("DATABASE_URL",
                                   "postgresql://claims:claims@localhost:5432/claims"),
                         autocommit=True) as db:
        db.execute(CREATE_REJECTS)
        row = db.execute("SELECT last_loaded FROM load_watermarks WHERE source = %s",
                         (SOURCE,)).fetchone()
        watermark = row[0] if row else None

        if args.date:
            day = date.fromisoformat(args.date)
            if day not in files:
                print(f"No file for {day} in {folder}.")
                return
            to_load = [day]
            print(f"Reloading {day} (backfill). Watermark stays at {watermark}.")
        else:
            to_load = sorted(d for d in files if watermark is None or d > watermark)
            print(f"Watermark: {watermark or 'none yet'}. New files to load: {len(to_load)}")

        for day in to_load:
            load_day(db, day, files[day])

        if not to_load:
            print("Nothing new to load. (Use --date to reload a specific day.)")


if __name__ == "__main__":
    main()
