"""Check how the melting point demo turns its reference runs into a range and a threshold."""

import json
from pathlib import Path
import sys

import pytest


DEMO = Path(__file__).resolve().parents[1] / "demo"
sys.path.insert(0, str(DEMO))

from melting_point import reference
from melting_point.reference import SEEDS, TEMPERATURES, load_reference, make_runs, summarize


def runs(*centres, step=0.002):
    return [{"temperature_k": temperature, "seed": seed, "trend": centre + (seed - 2) * step}
            for temperature, centre in zip(TEMPERATURES, centres) for seed in SEEDS]


def test_range_and_threshold():
    result = summarize(runs(-0.060, -0.022, 0.012, 0.046, 0.082))
    assert (result["low_k"], result["high_k"]) == (1310, 1340)
    assert result["threshold"] == pytest.approx(0.006)  # seeds differ by 0.002, times 2, times 12/8


def test_an_undecided_temperature_widens_the_range():
    result = summarize(runs(-0.060, -0.022, 0.0, 0.046, 0.082))
    assert (result["low_k"], result["high_k"]) == (1310, 1370)


def test_a_melting_run_below_a_freezing_temperature_moves_the_range_down():
    result = summarize(runs(-0.060, 0.0, -0.022, 0.046, 0.082))
    assert (result["low_k"], result["high_k"]) == (1280, 1370)


@pytest.mark.parametrize("centres,missing", [
    ((-0.06, -0.05, -0.04, -0.03, -0.02), "melted"), ((0.02, 0.03, 0.04, 0.05, 0.06), "froze")])
def test_no_range_without_both_sides(centres, missing):
    with pytest.raises(ValueError, match=missing):
        summarize(runs(*centres))


class FakeSimulation:
    started = []

    def __init__(self, lammps, settings, directory):
        assert Path(directory).is_dir()
        self.settings = settings
        self.status = None
        self.stopped = False
        FakeSimulation.started.append(self)

    def samples(self):
        slope = (self.settings.temperature_k - 1340) / 1000 * 144
        yield from ({"time_ps": when, "energy_ev": slope * when} for when in range(0, 101, 2))
        failed = (self.settings.temperature_k, self.settings.seed) == (1310, 2) and self.fails
        self.status, self.error = ("failed", "ERROR: Lost atoms") if failed else ("completed", "")

    def stop(self):
        self.stopped = True


def test_runs_cover_every_temperature_and_seed(monkeypatch, tmp_path):
    monkeypatch.setattr(reference, "Simulation", FakeSimulation)
    FakeSimulation.started, FakeSimulation.fails = [], False
    result = make_runs(None, tmp_path, parallel=4)
    assert [(run["temperature_k"], run["seed"]) for run in result] == [(t, s) for t in TEMPERATURES for s in SEEDS]
    assert result[0]["trend"] == pytest.approx(-0.06)
    assert {(sim.settings.cells, sim.settings.length_ps) for sim in FakeSimulation.started} == {((12, 12, 36), 100)}


def test_a_failed_run_gives_no_reference_and_stops_the_others(monkeypatch, tmp_path):
    monkeypatch.setattr(reference, "Simulation", FakeSimulation)
    FakeSimulation.started, FakeSimulation.fails = [], True
    with pytest.raises(RuntimeError, match="1310 K, seed 2: failed: ERROR: Lost atoms"):
        make_runs(None, tmp_path, parallel=2)
    assert all(sim.stopped for sim in FakeSimulation.started)


def test_the_committed_reference_is_what_its_runs_give():
    stored = load_reference()
    assert {key: stored[key] for key in ("low_k", "high_k", "threshold")} == {
        key: pytest.approx(value) for key, value in summarize(stored["runs"]).items()
        if key in ("low_k", "high_k", "threshold")}
    assert json.loads((DEMO / "melting_point/reference.json").read_text()) == stored
