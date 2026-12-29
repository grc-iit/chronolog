"""Check how the melting point demo runs LAMMPS and reads its output, with a stand-in for the program."""

import os
from pathlib import Path
import sys

import pytest


DEMO = Path(__file__).resolve().parents[1] / "demo"
sys.path.insert(0, str(DEMO))

from melting_point.simulation import Lammps, Settings, Simulation, energy_trend, find_lammps, outcome


FAKE_LAMMPS = f"""#!{sys.executable}
import os, signal, sys, time
arguments = sys.argv[1:]
values = {{arguments[i + 1]: arguments[i + 2] for i, name in enumerate(arguments) if name == "-var"}}
steps, every, temperature = int(values["N"]), int(values["EVERY"]), float(values["T"])
print("LAMMPS (fake)")
print("   Step          Temp          E_pair         E_mol          TotEng         Press     ")
print("         0   1340          -21661.429      0             -20597.408     -55031.522    ")
print("      1500   2169.5622     -20152.201      0             -18429.471      64747.109    ")
print("Loop time of 3.3 on 4 procs for 1500 steps with 6144 atoms", flush=True)
if temperature == 1111:
    print("ERROR: Lost atoms: original 6144 current 6100 (src/thermo.cpp:494)", flush=True)
    sys.exit(1)
print("   Step          Temp          PotEng         Volume          c_f      ")
step = 0
while step <= steps or temperature == 1333:
    print(f"{{step:10d}}   {{temperature}}   {{-20000 - step / 100}}   76548.1   0.7", flush=True)
    step += every
    if temperature == 1222 and step == 3 * every:
        os.kill(os.getpid(), signal.SIGKILL)
    if temperature == 1333:
        time.sleep(0.1)
print("Loop time of 40 on 4 procs for 10000 steps with 6144 atoms")
"""


@pytest.fixture
def lammps(tmp_path):
    binary = tmp_path / "lmp"
    binary.write_text(FAKE_LAMMPS)
    binary.chmod(0o755)
    return Lammps(binary, tmp_path, tmp_path / "Cu_mishin1.eam.alloy", "fake")


def test_samples_come_only_from_the_measured_block(lammps, tmp_path):
    run = Simulation(lammps, Settings(1300, 2, 20, seed=1), tmp_path)
    rows = list(run.samples())
    assert [row["time_ps"] for row in rows] == [0, 2, 4, 6, 8, 10, 12, 14, 16, 18, 20]
    assert rows[1] == {"step": 1000, "time_ps": 2, "temperature_k": 1300, "energy_ev": -20010,
                       "volume_a3": 76548.1, "solid": 0.7}
    assert run.status == "completed" and run.error_type == "" and run.error == ""


def test_a_run_has_no_status_while_it_runs(lammps, tmp_path):
    run = Simulation(lammps, Settings(1333, 2, 20, seed=1), tmp_path)
    next(run.samples())
    assert run.status is None
    run.stop()


@pytest.mark.parametrize("temperature,error_type,error", [
    (1111, "lost_atoms", "ERROR: Lost atoms: original 6144 current 6100"),
    (1222, "lammps_exit", "LAMMPS ended with status -9"),
])
def test_a_run_that_dies_is_failed(lammps, tmp_path, temperature, error_type, error):
    run = Simulation(lammps, Settings(temperature, 2, 20, seed=1), tmp_path)
    list(run.samples())
    assert (run.status, run.error_type) == ("failed", error_type)
    assert error in run.error


def test_stop_ends_the_whole_process_group(lammps, tmp_path):
    run = Simulation(lammps, Settings(1333, 2, 20, seed=1), tmp_path)
    samples = run.samples()
    next(samples), next(samples)
    group = run.process.pid
    run.stop()
    run.stop()
    list(samples)
    assert run.status == "stopped"
    with pytest.raises(ProcessLookupError):
        os.killpg(group, 0)


def test_stop_after_the_end_changes_nothing(lammps, tmp_path):
    run = Simulation(lammps, Settings(1300, 2, 20, seed=1), tmp_path)
    list(run.samples())
    run.stop()
    assert run.status == "completed"


def test_the_settings_reach_lammps(lammps, tmp_path):
    lammps.binary.write_text(f"#!{sys.executable}\nimport json, os, sys\n"
                             "json.dump([sys.argv[1:], dict(os.environ)], open('seen.json', 'w'))\n")
    list(Simulation(lammps, Settings(1300, 5, 100, seed=7, cells=(12, 12, 36), threads=2), tmp_path).samples())
    import json
    arguments, environment = json.loads((tmp_path / "seen.json").read_text())
    given = {arguments[i + 1]: arguments[i + 2] for i, name in enumerate(arguments) if name == "-var"}
    assert given == {"T": "1300", "DT": "0.005", "N": "20000", "SEED": "7", "NX": "12", "NY": "12", "NZ": "36",
                     "EVERY": "400", "POTENTIAL": "Cu_mishin1.eam.alloy"}
    assert environment["LAMMPS_POTENTIALS"] == str(lammps.potential.parent)
    assert environment["OMP_NUM_THREADS"] == "2"
    assert environment["LD_LIBRARY_PATH"].split(":")[0] == str(lammps.library)


def test_trend_is_per_cell_and_ignores_the_first_8_ps():
    rows = [{"time_ps": t, "energy_ev": 999 if t < 8 else 6.4 * t} for t in range(0, 31, 2)]
    assert energy_trend(rows) == pytest.approx(0.1)
    assert energy_trend(rows, (12, 12, 36)) == pytest.approx(6.4 / 144)
    assert energy_trend(rows[:8]) is None


def test_outcome():
    assert [outcome(trend, 0.02) for trend in (-0.03, -0.02, None, float("nan"), 0.02, 0.03)] == [
        "freezes", "undecided", "undecided", "undecided", "undecided", "melts"]


def test_find_lammps_names_what_is_missing(tmp_path):
    with pytest.raises(RuntimeError, match="pip install lammps mpich"):
        find_lammps(Path(sys.executable))
    with pytest.raises(RuntimeError, match="no-python"):
        find_lammps(tmp_path / "no-python")
