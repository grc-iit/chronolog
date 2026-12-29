"""What the agents and the auditor are told, and how the auditor's answer is read."""

import json
import math


def number(value):
    """A finite number, also from text, or None."""
    try:
        found = float(value)
    except (TypeError, ValueError):
        return None
    return found if math.isfinite(found) else None


def auditor_answer(text):
    """The last JSON object with low_k, high_k and runs in the auditor's answer."""
    decoder = json.JSONDecoder()
    start = text.rfind("{")
    while start >= 0:
        try:
            found, _ = decoder.raw_decode(text, start)
        except ValueError:
            found = None
        if isinstance(found, dict) and {"low_k", "high_k", "runs"} <= found.keys():
            low, high, runs = number(found["low_k"]), number(found["high_k"]), found["runs"]
            if low is None or high is None or not isinstance(runs, list):
                return None
            return {"low_k": low, "high_k": high, "runs": [str(run) for run in runs]}
        start = text.rfind("{", 0, start)
    return None
