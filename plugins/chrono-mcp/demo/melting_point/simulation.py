"""Run LAMMPS on a half solid, half liquid copper box and read whether it freezes or melts."""

from dataclasses import dataclass
import json
import os
from pathlib import Path
import signal
import subprocess
import time


HERE = Path(__file__).resolve().parent
CELLS = (8, 8, 24)
SETTLE_PS = 8.0
SAMPLE_PS = 2.0
MIN_SAMPLES = 5
STOP_SECONDS = 5
FIELDS = ("step", "temperature_k", "energy_ev", "volume_a3", "solid")
HEADER = ["Step", "Temp", "PotEng", "Volume", "c_f"]
LOCATE = """
import importlib.metadata, json, os, sys
import lammps
print(json.dumps([os.path.dirname(lammps.__file__), sys.prefix, importlib.metadata.version("lammps")]))
"""


@dataclass(frozen=True)
class Lammps:
    binary: Path
    library: Path
    potential: Path
    version: str


@dataclass(frozen=True)
class Settings:
    temperature_k: float
    timestep_fs: float
    length_ps: float
    seed: int
    cells: tuple[int, int, int] = CELLS
    threads: int = 4


def find_lammps(python):
    """Find the program and the copper model in the Python environment that holds the LAMMPS package."""
    try:
        found = subprocess.run([python, "-I", "-c", LOCATE], capture_output=True, text=True, timeout=60)
    except (OSError, subprocess.TimeoutExpired) as error:
        raise RuntimeError(f"cannot run {python}: {error}") from error
    if found.returncode:
        raise RuntimeError(f"{python} has no LAMMPS package. Install it there with: pip install lammps mpich")
    package, prefix, version = json.loads(found.stdout)
    # The lmp on the environment's path only starts this program as a child. Stopping it leaves the simulation running.
    lammps = Lammps(Path(package) / "lmp", Path(prefix) / "lib",
                    Path(package) / "share/lammps/potentials/Cu_mishin1.eam.alloy", version)
    if not any(lammps.library.glob("libmpi.so*")):
        raise RuntimeError(f"{lammps.library} has no MPI library. Install it with: pip install lammps mpich")
    for needed in (lammps.binary, lammps.potential):
        if not needed.is_file():
            raise RuntimeError(f"the LAMMPS package has no {needed}. Reinstall it with: pip install lammps mpich")
    return lammps


class Simulation:
    """One LAMMPS run. It starts at once; read samples() to the end to learn its status."""

    def __init__(self, lammps, settings, directory):
        self.status = None
        self.error_type = ""
        self.error = ""
        self.picoseconds = settings.timestep_fs / 1000
        self._stopped = False
        variables = {
            "T": settings.temperature_k, "DT": self.picoseconds, "N": round(settings.length_ps / self.picoseconds),
            "SEED": settings.seed, **dict(zip(("NX", "NY", "NZ"), settings.cells)),
            "EVERY": max(1, round(SAMPLE_PS / self.picoseconds)), "POTENTIAL": lammps.potential.name,
        }
        command = ["stdbuf", "-oL", lammps.binary, "-sf", "omp", "-pk", "omp", str(settings.threads),
                   "-in", HERE / "in.copper", "-log", Path(directory) / "log.lammps"]
        for name, value in variables.items():
            command += ["-var", name, format(value, ".10g") if isinstance(value, float) else str(value)]
        libraries = [str(lammps.library), os.environ.get("LD_LIBRARY_PATH")]
        env = dict(os.environ, OMP_NUM_THREADS=str(settings.threads), LAMMPS_POTENTIALS=str(lammps.potential.parent),
                   LD_LIBRARY_PATH=os.pathsep.join(filter(None, libraries)))
        self.process = subprocess.Popen(command, cwd=directory, env=env, stdin=subprocess.DEVNULL,
                                        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                                        errors="replace", start_new_session=True)

    def samples(self):
        measured = False
        for line in self.process.stdout:
            words = line.split()
            if words == HEADER:
                measured = True
            elif line.startswith("Loop time"):
                measured = False
            elif line.startswith("ERROR"):
                self.error = self.error or line.strip()
            elif measured and len(words) == len(FIELDS):
                try:
                    row = dict(zip(FIELDS, map(float, words)))
                except ValueError:
                    continue
                yield {**row, "step": int(row["step"]), "time_ps": round(row["step"] * self.picoseconds, 6)}
        self._finish(self.process.wait())

    def _finish(self, code):
        if code == 0:
            self.status = "completed"
        elif self._stopped:
            self.status, self.error = "stopped", ""
        else:
            self.error_type = ("lost_atoms" if "Lost atoms" in self.error
                               else "lammps_error" if self.error else "lammps_exit")
            self.error = self.error or f"LAMMPS ended with status {code}"
            self.status = "failed"

    def stop(self):
        """End the run and everything it started."""
        if self.process.poll() is not None:
            return
        self._stopped = True
        self._signal(signal.SIGTERM)
        deadline = time.monotonic() + STOP_SECONDS
        while self._signal(0) and time.monotonic() < deadline:
            self.process.poll()
            time.sleep(0.02)
        self._signal(signal.SIGKILL)
        self.process.wait()

    def _signal(self, number):
        try:
            os.killpg(self.process.pid, number)
        except ProcessLookupError:
            return False
        return True


def energy_trend(samples, cells=CELLS):
    """Slope of the energy after the box has settled, in eV/ps per unit cell of the cross-section."""
    points = [(row["time_ps"], row["energy_ev"]) for row in samples if row["time_ps"] >= SETTLE_PS]
    if len(points) < MIN_SAMPLES:
        return None
    time_mean = sum(when for when, _ in points) / len(points)
    energy_mean = sum(energy for _, energy in points) / len(points)
    slope = (sum((when - time_mean) * (energy - energy_mean) for when, energy in points)
             / sum((when - time_mean) ** 2 for when, _ in points))
    return slope / (cells[0] * cells[1])


def outcome(trend, threshold):
    if trend is None or not abs(trend) > threshold:  # True for a trend that is not a number, too.
        return "undecided"
    return "freezes" if trend < 0 else "melts"
