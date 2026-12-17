"""
Validation rules, kept free of Kafka and database code so they are easy to
unit-test (Thursday: pytest).

  validate_event(raw_bytes)  -> (event, None)  or (None, "reason")   streaming claims
  validate_policy_row(dict)  -> (row, None)    or (None, "reason")   batch policy file
"""

import json
import re
from datetime import date, datetime

# ---------------------------------------------------------------- claim events
REQUIRED_FIELDS = ("event_id", "claim_id", "status", "event_time")
VALID_STATUSES = {"Filed", "Assessed", "Approved", "Paid", "Closed"}
VALID_CLAIM_TYPES = {"auto", "property", "injury"}


def validate_event(raw):
    """Check one raw Kafka message value. Returns (event, error)."""
    # 1. Is it JSON at all?
    try:
        event = json.loads(raw)
    except (json.JSONDecodeError, TypeError, UnicodeDecodeError) as exc:
        return None, f"invalid JSON: {exc}"
    if not isinstance(event, dict):
        return None, "invalid JSON: expected an object"

    # 2. Completeness: required fields present and not empty
    missing = [f for f in REQUIRED_FIELDS if not event.get(f)]
    if missing:
        return None, f"missing required fields: {', '.join(missing)}"

    # 3. Validity: allowed values
    if event["status"] not in VALID_STATUSES:
        return None, f"invalid status: {event['status']!r}"
    claim_type = event.get("claim_type")
    if claim_type is not None and claim_type not in VALID_CLAIM_TYPES:
        return None, f"invalid claim_type: {claim_type!r}"

    amount = event.get("amount")
    if amount is not None:
        if not isinstance(amount, (int, float)) or isinstance(amount, bool):
            return None, f"amount is not a number: {amount!r}"
        if amount <= 0:
            return None, f"amount must be positive: {amount}"

    # 4. Validity: event_time must be a real ISO timestamp
    try:
        datetime.fromisoformat(event["event_time"])
    except (TypeError, ValueError):
        return None, f"invalid event_time: {event['event_time']!r}"

    return event, None


# ---------------------------------------------------------------- policy rows
POLICY_NUMBER_PATTERN = re.compile(r"^P-\d+$")
VALID_POLICY_TYPES = {"Auto", "Homeowners", "Renters"}
VALID_STATES = {"IL", "TX", "NY", "FL", "OH"}


def validate_policy_row(row):
    """Check one row (a dict of strings) from a policy file. Returns (clean_row, error)."""
    policy_number = (row.get("policy_number") or "").strip()
    if not policy_number:
        return None, "missing policy_number"
    if not POLICY_NUMBER_PATTERN.match(policy_number):
        return None, f"invalid policy_number: {policy_number!r}"

    policy_type = (row.get("policy_type") or "").strip()
    if policy_type not in VALID_POLICY_TYPES:
        return None, f"invalid policy_type: {policy_type!r}"

    state = (row.get("state") or "").strip()
    if state not in VALID_STATES:
        return None, f"invalid state: {state!r}"

    try:
        deductible = int(row.get("deductible", ""))
    except ValueError:
        return None, f"deductible is not a whole number: {row.get('deductible')!r}"
    if deductible <= 0:
        return None, f"deductible must be positive: {deductible}"

    try:
        effective_date = date.fromisoformat((row.get("effective_date") or "").strip())
    except ValueError:
        return None, f"invalid effective_date: {row.get('effective_date')!r}"

    return {
        "policy_number": policy_number,
        "policy_type": policy_type,
        "state": state,
        "deductible": deductible,
        "effective_date": effective_date,
    }, None
