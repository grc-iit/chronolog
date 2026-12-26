#!/usr/bin/env python3
"""Generate simulated project records for the failure memory demo."""

import argparse
from collections.abc import Iterator
import json
import random


TOPICS = {
    "field-notes": ("salinity transect", "plankton tow", "surface water survey", "river plume survey"),
    "instrument-checks": ("oxygen probe", "fluorescence sensor", "pressure gauge", "turbidity meter"),
    "analysis-notes": ("coastal mesh", "particle tracks", "chlorophyll series", "tidal harmonics"),
    "run-notes": ("boundary forcing", "monthly hindcast", "grid comparison", "drift ensemble"),
}
SITES = ("north inlet", "outer shelf", "south jetty", "offshore bank", "river mouth", "inner bay")
DEFAULT_SEED = 20261224
DEFAULT_COUNT = 2000
ERROR_ATTRIBUTE = "error.type"

PLOT_NOTES = (
    "The review notebook uses a plotting module shared with the station reports. It draws raw points before "
    "the summary curve. A second panel shows the reference instrument and marks where its calibration was "
    "checked against the bottle samples.",
    "The review notebook overlays the previous survey as a dotted line. Both surveys use the same color for "
    "each depth band. The plotted means are weighted by the number of casts, which is shown beside each panel.",
)
COMPARISON_NOTES = (
    "The data partition for the comparison keeps whole stations together. Replicates from the same cast stay "
    "with their original station so they do not appear on both sides of the comparison. The station table "
    "includes the assignment for each cast.",
    "The comparison includes only stations occupied on both surveys. The station table gives the original "
    "coordinates from each trip and the distance between them. The crew noted the stations that moved after "
    "the navigation markers were replaced.",
)
CLOCK_NOTES = (
    "The instrument memory retained the local clock values from the deck check. The import table keeps those "
    "values beside the converted times. The review plot uses the converted times and puts the deck check on "
    "the same axis as the casts.",
    "The deck log gives the local time of each bottle sample and the ship position at the start of each cast. "
    "The import table uses the UTC times from the bridge log. The position is copied from the GPS report "
    "that the watch saved after the survey.",
)


def _routine_record(seed: int, index: int, rng: random.Random, story: str) -> dict:
    topic = rng.choice(TOPICS[story])
    site = rng.choice(SITES)
    comparison = rng.choice(tuple(other for other in SITES if other != site))
    samples = rng.randint(45, 180)
    missing = rng.randint(1, 9)
    cast = f"{rng.choice(('CTD', 'SUR', 'BOT'))}-{rng.randint(1000, 9999)}"
    content = (
        f"Simulated record. Review {index + 1} covers the {topic} from the {site}. The sampling sheet for "
        f"{cast} lists {samples} observations. The review copy has the station labels in collection order.\n\n"
        f"The comparison from the {comparison} uses the same depth bands. The field sheet includes the direction "
        "of travel so the crew can align stations before comparing profiles. Slopes are recorded only between "
        "stations that have readings at both depths.\n\n"
        f"There are {missing} missing observations at the start or end of the series. The gap table keeps the "
        "original rows and marks the reason beside each one. The daily plot shows these positions as gaps so a "
        "reader can tell them apart from measured zeros.\n\n"
        f"{rng.choice(PLOT_NOTES)}\n\n"
        f"{rng.choice(COMPARISON_NOTES)}\n\n"
        f"{rng.choice(CLOCK_NOTES)}\n\n"
        f"The next review will compare the {topic} with the archived profiles from the {comparison}. The review "
        "copy includes the reference sheet, the station map, and the notes from the instrument operator. The "
        "summary table rounds the plotted values to the precision of the reference sheet. The working table "
        "keeps the original readings and gives their units in the header."
    )
    return {
        "story": story,
        "operation_id": f"sim-note-{seed}-{index + 1}",
        "content": content,
        "kind": "note",
        "attributes": {"topic": topic, "site": site},
        "links": [],
    }


def records(seed: int = DEFAULT_SEED, count: int = DEFAULT_COUNT) -> Iterator[dict]:
    """Yield routine records with the older and newer failures mixed in."""
    if count < 0:
        raise ValueError("simulated record count must be non-negative")
    rng = random.Random(seed)
    stories = tuple(TOPICS)
    old_position = max(1, count // 4)
    new_position = max(1, count * 2 // 5)
    for index in range(count):
        yield _routine_record(seed, index, rng, stories[index % len(stories)])
        if index + 1 == old_position:
            yield _older_failure()
        if index + 1 == new_position:
            yield _newer_failure()

    if count == 0:
        yield _older_failure()
        yield _newer_failure()


def _older_failure() -> dict:
    return {
        "story": "run-notes",
        "operation_id": "sim-plankton-memory-old",
        "kind": "failure",
        "attributes": {
            "app": "plankton", "partition": "standard", ERROR_ATTRIBUTE: "out_of_memory", "fix": "--mem=48G"
        },
        "content": "Simulated record. The full plankton job on standard was killed after it started "
                   "with --mem=32G. A short input check estimated that --mem=48G might be enough; "
                   "that value was never tried on the full job.",
        "links": [],
    }


def _newer_failure() -> dict:
    old_operation_id = "sim-plankton-memory-old"
    return {
        "story": "run-notes",
        "operation_id": "sim-plankton-memory-new",
        "kind": "failure",
        "attributes": {
            "app": "plankton", "partition": "standard", ERROR_ATTRIBUTE: "out_of_memory", "fix": "--mem=64G"
        },
        "content": "Simulated record. The full plankton job on standard was killed after it started "
                   "with --mem=48G. The fix was checked by rerunning the full job with --mem=64G; "
                   "it completed on standard.",
        "links": [],
        # The loader resolves this operation to a full event ID after writing the older record.
        "replaces_operation_id": old_operation_id,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Write simulated project records as JSON lines.")
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--count", type=int, default=DEFAULT_COUNT, help="number of routine records")
    args = parser.parse_args()
    if args.count < 0:
        parser.error("simulated record count must be non-negative")
    for record in records(args.seed, args.count):
        print(json.dumps(record))


if __name__ == "__main__":
    main()
