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

from melting_point.check import measures
from melting_point.demo import check_options, check_work_dir, execute, options
from melting_point.reference import load_reference


ARMS = ("shared", "separate")
ENOUGH_PAIRS = 5
COLUMNS = (
    ("runs", "runs"), ("until right", "runs_until_right"), ("core-seconds", "core_seconds"), ("rounds", "rounds"),
    ("repeated", "repeated_temperatures"), ("tokens in", "tokens_input"), ("tokens out", "tokens_output"),
)


def plan(pairs, seed):
    """Every campaign as (arm, seed). The arm that goes first alternates."""
    return [(arm, seed + offset) for offset in range(pairs) for arm in (ARMS if offset % 2 == 0 else ARMS[::-1])]


def crossings(campaign):
    """Agents that were to be separate and saw the chronicle of another one."""
    if campaign["arm"] == "shared":
        return []
    found = {}
    for call in campaign["calls"]:
        answer = json.dumps(call["answer"])
        for other, chronicle in campaign["chronicles"].items():
            if chronicle != campaign["chronicles"].get(call["agent"]) and chronicle in answer:
                found[f"{call['agent']} reached the chronicle of {other}"] = None
    return list(found)


def row(campaign, reference):
    return {"arm": campaign["arm"], "seed": campaign["seed"], "technical": campaign["technical"] + crossings(campaign),
            "unfinished": campaign.get("unfinished", []),
            "ranges": len(set(campaign["chronicles"].values())), **measures(campaign, reference)}


def table(rows):
    """The campaigns, and what the complete pairs say about sharing."""
    lines = [f"{'arm':<9} {'seed':>4} " + " ".join(f"{title:>12}" for title, _ in COLUMNS) + "  ranges right"]
    for entry in rows:
        values = ("-" if entry[name] is None else str(entry[name]) for _, name in COLUMNS)
        lines.append(f"{entry['arm']:<9} {entry['seed']:>4} " + " ".join(f"{value:>12}" for value in values)
                     + f"  {entry['right']} of {entry['ranges']}")
    lines.append("")

    found = {(entry["arm"], entry["seed"]): entry for entry in rows}
    good = []
    for seed in sorted({entry["seed"] for entry in rows}):
        reasons = [f"{arm}: {reason}" for arm in ARMS for reason in (
            found[arm, seed]["technical"] if (arm, seed) in found else ["no finished campaign"])]
        if reasons:
            lines.append(f"Seed {seed} is left out: {'; '.join(reasons)}")
        else:
            good.append(seed)
            lines += [f"Seed {seed} failed: {arm}: {reason}" for arm in ARMS for reason in found[arm, seed]["unfinished"]]
    if not good:
        return "\n".join([*lines, "There is no complete pair to compare."])

    shared, separate = (sum(found[arm, seed]["runs"] for seed in good) for arm in ARMS)
    # A campaign of three separate agents counts as right when one of them is. An unfinished campaign never does.
    shared_right, separate_right = (sum(found[arm, seed]["right"] > 0 and not found[arm, seed]["unfinished"]
                                        for seed in good) for arm in ARMS)
    less_right = shared_right < separate_right
    if shared >= separate:
        lines.append("Sharing did not save runs" + (", and was right less often." if less_right else "."))
    elif less_right:
        lines.append(f"Sharing used {separate - shared} fewer of {separate} runs, but was right less often.")
    else:
        lines.append(f"Sharing saved {separate - shared} of {separate} runs.")
    if len(good) < ENOUGH_PAIRS:
        lines.append(f"{len(good)} pair{'s' if len(good) > 1 else ''}: too few to say more than what happened here.")
    return "\n".join(lines)


def main(argv=None):
    parser = options(__doc__)
    parser.add_argument("--pairs", type=int, default=ENOUGH_PAIRS)
    parser.add_argument("--read", type=Path, metavar="DIR", help="only compare the campaigns that --keep saved in DIR")
    args = parser.parse_args(argv)

    def finish(campaigns, reference):
        print("\n" + table([row(campaign, reference) for campaign in campaigns]))
        return 0 if campaigns else 1

    if args.read:
        saved = sorted(args.read.rglob("campaign.json"))
        return finish([json.loads(path.read_text(encoding="utf-8")) for path in saved], load_reference())
    if args.pairs < 1:
        parser.error("--pairs must be at least 1")
    check_options(parser, args)
    check_work_dir(parser)
    return execute(args, [{"arm": arm, "seed": seed, "interrupt": False, "audit": False}
                          for arm, seed in plan(args.pairs, args.seed)], finish)


if __name__ == "__main__":
    sys.exit(main())
