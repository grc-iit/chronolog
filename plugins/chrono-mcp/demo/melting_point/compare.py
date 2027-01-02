#!/usr/bin/python3
"""Compare three agents that share ChronoLog's records with three that each see only their own.

Both arms get the same prompts, tools, budgets and simulation seeds. Nobody is interrupted, and there is no auditor.
"""

import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
if __package__ in (None, ""):
    sys.dont_write_bytecode = True
    sys.path.insert(0, str(HERE.parent))

from melting_point.check import _Campaign, _check_claims, extra_claim_technical, measures
from melting_point.demo import check_options, check_work_dir, execute, options
from melting_point.reference import load_reference


ALL_ARMS = ("shared", "separate", "claims")
ARMS = ("shared", "separate")
ENOUGH_PAIRS = 5
COLUMNS = (
    ("runs", "runs"), ("until right", "runs_until_right"), ("core-seconds", "core_seconds"), ("rounds", "rounds"),
    ("repeated", "repeated_temperatures"), ("clashes", "clashes"), ("redone", "redone"), ("refused", "refused"),
    ("claim-ref", "claim_refused"), ("rep-seconds", "repeated_seconds"), ("tokens in", "tokens_input"),
    ("tokens out", "tokens_output"),
)


def plan(pairs, seed, arms=ARMS):
    """Every campaign as (arm, seed). The arm that goes first alternates."""
    arms = tuple(arms)
    return [(arm, seed + offset) for offset in range(pairs) for arm in (arms if offset % 2 == 0 else arms[::-1])]


def crossings(campaign):
    """Agents that were to be separate and saw the chronicle of another one."""
    if campaign["arm"] in ("shared", "claims"):
        return []
    found = {}
    for call in campaign["calls"]:
        answer = json.dumps(call["answer"])
        for other, chronicle in campaign["chronicles"].items():
            if chronicle != campaign["chronicles"].get(call["agent"]) and chronicle in answer:
                found[f"{call['agent']} reached the chronicle of {other}"] = None
    return list(found)


def row(campaign, reference):
    claims_problems = _check_claims(_Campaign(campaign), reference) if campaign["arm"] == "claims" else []
    technical = campaign["technical"] + extra_claim_technical(campaign) + crossings(campaign)
    return {"arm": campaign["arm"], "seed": campaign["seed"], "technical": technical,
            "claims_problems": claims_problems, "unfinished": campaign.get("unfinished", []),
            "ranges": len(set(campaign["chronicles"].values())), **measures(campaign, reference)}


def _infer_arms(rows):
    seen = list(dict.fromkeys(entry["arm"] for entry in rows))
    if set(seen) == set(ARMS):
        return ARMS
    if len(seen) == 2:
        return tuple(seen)
    return ARMS


def table(rows, arms=None):
    """The campaigns, and what the complete pairs say about the two arms."""
    arms = tuple(arms) if arms is not None else _infer_arms(rows)
    lines = [f"{'arm':<9} {'seed':>4} " + " ".join(f"{title:>12}" for title, _ in COLUMNS) + "  ranges right"]
    for entry in rows:
        values = ("-" if entry.get(name) is None else str(entry.get(name)) for _, name in COLUMNS)
        lines.append(f"{entry['arm']:<9} {entry['seed']:>4} " + " ".join(f"{value:>12}" for value in values)
                     + f"  {entry['right']} of {entry['ranges']}")
    lines.append("")

    found = {(entry["arm"], entry["seed"]): entry for entry in rows}
    good = []
    for seed in sorted({entry["seed"] for entry in rows}):
        reasons = [f"{arm}: {reason}" for arm in arms for reason in (
            found[arm, seed]["technical"] if (arm, seed) in found else ["no finished campaign"])]
        if reasons:
            lines.append(f"Seed {seed} is left out: {'; '.join(reasons)}")
        else:
            good.append(seed)
            lines += [f"Seed {seed} failed: {arm}: {reason}" for arm in arms for reason in found[arm, seed]["unfinished"]]
        # Claims that did not hold fail the seed, also if something else leaves its pair out.
        claims = found.get(("claims", seed), {})
        count = claims.get("clashes", 0)
        if count:
            lines.append(f"Seed {seed} failed: claims: {count} clash{'es' if count != 1 else ''}")
        lines += [f"Seed {seed} failed: claims: {problem}" for problem in claims.get("claims_problems", [])]
    failures = []
    if any(entry["arm"] == "claims" and entry.get("clashes", 0) > 0 for entry in rows):
        failures.append("Comparison failed: claims had clashes.")
    if any(entry["arm"] == "claims" and entry.get("claims_problems") for entry in rows):
        failures.append("Comparison failed: claims did not pass their checks.")
    if not good:
        return "\n".join([*lines, *failures, "There is no complete pair to compare."])

    first, second = arms
    runs_first, runs_second = (sum(found[arm, seed]["runs"] for seed in good) for arm in arms)
    # A campaign of three separate agents counts as right when one of them is. An unfinished campaign never does,
    # nor does one whose claims did not hold.
    right_first, right_second = (
        sum(found[arm, seed]["right"] > 0 and not found[arm, seed]["unfinished"]
            and not (arm == "claims" and (found[arm, seed].get("clashes", 0) > 0
                                          or found[arm, seed].get("claims_problems"))) for seed in good)
        for arm in arms)
    if arms == ARMS:
        less_right = right_first < right_second
        if runs_first >= runs_second:
            lines.append("Sharing did not save runs" + (", and was right less often." if less_right else "."))
        elif less_right:
            lines.append(f"Sharing used {runs_second - runs_first} fewer of {runs_second} runs, but was right less often.")
        else:
            lines.append(f"Sharing saved {runs_second - runs_first} of {runs_second} runs.")
    else:
        if runs_first < runs_second:
            less_right = right_first < right_second
            lines.append(f"{first} used {runs_second - runs_first} fewer of {runs_second} runs than {second}"
                         + (", but was right less often." if less_right else "."))
        elif runs_second < runs_first:
            less_right = right_second < right_first
            lines.append(f"{second} used {runs_first - runs_second} fewer of {runs_first} runs than {first}"
                         + (", but was right less often." if less_right else "."))
        else:
            suffix = (f", and {first} was right less often." if right_first < right_second
                      else f", and {second} was right less often." if right_second < right_first else ".")
            lines.append(f"{first} and {second} used the same number of runs ({runs_first}){suffix}")
    lines += failures
    if len(good) < ENOUGH_PAIRS:
        lines.append(f"{len(good)} pair{'s' if len(good) > 1 else ''}: too few to say more than what happened here.")
    return "\n".join(lines)


def main(argv=None):
    parser = options(__doc__)
    parser.add_argument("--arms", nargs=2, choices=ALL_ARMS, default=None, metavar=("FIRST", "SECOND"),
                        help="two arms to compare (default: shared separate)")
    parser.add_argument("--pairs", type=int, default=ENOUGH_PAIRS)
    parser.add_argument("--read", type=Path, metavar="DIR", help="only compare the campaigns that --keep saved in DIR")
    args = parser.parse_args(argv)
    if args.arms and args.arms[0] == args.arms[1]:
        parser.error("--arms needs two different arms")

    def finish(campaigns, reference):
        rows = [row(campaign, reference) for campaign in campaigns]
        arms = tuple(args.arms) if args.arms else None
        print("\n" + table(rows, arms))
        bad_claims = any(
            entry["arm"] == "claims" and (entry.get("clashes", 0) > 0 or entry.get("claims_problems"))
            for entry in rows)
        return 0 if campaigns and not bad_claims else 1

    if args.read:
        saved = sorted(args.read.rglob("campaign.json"))
        return finish([json.loads(path.read_text(encoding="utf-8")) for path in saved], load_reference())
    if args.pairs < 1:
        parser.error("--pairs must be at least 1")
    check_options(parser, args)
    check_work_dir(parser)
    arms = tuple(args.arms or ARMS)
    return execute(args, [{"arm": arm, "seed": seed, "interrupt": False, "audit": False}
                          for arm, seed in plan(args.pairs, args.seed, arms)], finish)


if __name__ == "__main__":
    sys.exit(main())
