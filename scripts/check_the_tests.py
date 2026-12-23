"""Can our tests see a bug? We put bugs in the code, one by one, and look if the tests fail.

python -m scripts.check_the_tests

It works on a copy. The real files never change. It takes a few minutes.
"""

import logging
import os
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path

from src.common.kafka_io import setup_logging

log = logging.getLogger("bugs")

# The crash test needs one minute. It runs only for the bugs that no other test can see.
CRASH_TEST = "tests/test_pipeline.py::test_nothing_is_lost_or_counted_twice"
NOT_COPIED = shutil.ignore_patterns(".git", ".env", ".venv", "venv", "__pycache__", ".pytest_cache", ".ruff_cache")


@dataclass(frozen=True)
class Bug:
    name: str
    file: str
    good: str
    bad: str
    slow: bool = False


BUGS = [
    Bug(
        "the traffic is a sum, not an average",
        "src/fl/windows.py",
        "fmean(self._airborne)",
        "float(sum(self._airborne))",
    ),
    Bug(
        "a snapshot is complete after one partition",
        "src/common/snapshots.py",
        'if len(markers) < message["partitions"]:',
        "if len(markers) < 1:",
    ),
    Bug(
        "an unknown altitude becomes zero",
        "src/producers/flight_producer.py",
        '"altitude": state[7],',
        '"altitude": state[7] or 0,',
    ),
    Bug(
        "the time of the position is lost",
        "src/producers/flight_producer.py",
        '"position_time": state[3],',
        '"position_time": snapshot_time,',
    ),
    Bug(
        "messages have no key",
        "src/producers/flight_producer.py",
        'producer.send(RAW, flight, key=flight["icao24"])',
        "producer.send(RAW, flight)",
    ),
    Bug(
        "one client counts twice",
        "src/fl/server/model_aggregator.py",
        'if update["client"] in self.updates:',
        "if False:",
    ),
    Bug(
        "an update from an old model is accepted",
        "src/fl/server/model_aggregator.py",
        'if update.get("base_model") != self.model["model_id"]:',
        "if False:",
    ),
    Bug("the same alert is sent again and again", "src/consumers/alert_consumer.py", "COOLDOWN = 1800", "COOLDOWN = 0"),
    Bug(
        "a window is saved twice",
        "src/fl/windows.py",
        "if window.start in self.windows:\n            return False",
        "if False:\n            return False",
    ),
    Bug(
        "commit before the work",
        "src/common/kafka_io.py",
        "if messages and handle(messages) is not False:\n                consumer.commit(asynchronous=False)",
        "if messages:\n                consumer.commit(asynchronous=False)\n                handle(messages)",
    ),
    Bug(
        "statistics commit half a snapshot",
        "src/consumers/analytics_consumer.py",
        "return self.assembler.is_empty",
        "return True",
    ),
    Bug(
        "one database query per flight",
        "src/db/neo4j_handler.py",
        "self._write(SAVE_AIRCRAFT, list(newest.values()))",
        "[self._write(SAVE_AIRCRAFT, [f]) for f in newest.values()]",
    ),
    Bug(
        "an old state replaces the new one",
        "src/db/neo4j_handler.py",
        "if known is None or flight",
        "if True or flight",
    ),
    Bug(
        "a client commits its open window",
        "src/fl/client/local_trainer.py",
        "flights.commit(offsets=[commit_position(first_offset[snapshot_time])], asynchronous=False)",
        "flights.commit(message=message, asynchronous=False)",
        slow=True,
    ),
    Bug(
        "filter forgets the end markers",
        "src/consumers/filter_consumer.py",
        "            self.producer.send(FILTERED, flight, partition=partition)\n",
        "",
    ),
    Bug("regions overlap", "src/common/areas.py", "Box(-35, 36, -20, 65)", "Box(-35, 40, -20, 65)"),
    Bug(
        "OpenSky is asked too often",
        "src/producers/flight_producer.py",
        "requests_per_day * 1.05",
        "requests_per_day * 0.5",
    ),
    Bug(
        "the training sees the test",
        "src/fl/evaluation/evaluate_models.py",
        "samples.start + gap < cut",
        "samples.start < cut",
    ),
    Bug(
        "inputs look at the future",
        "src/fl/model_utils.py",
        "log - average([log, shift(log, -1), shift(log, -2)])",
        "log - average([log, shift(log, -1), shift(log, 1)])",
    ),
    Bug("a gap becomes zero", "src/fl/model_utils.py", "if s in windows else np.nan", "if s in windows else 0.0"),
    Bug("a score without enough data", "src/fl/evaluation/evaluate_models.py", "MIN_TRAIN = 288", "MIN_TRAIN = 0"),
    Bug(
        "new region cheats with older days",
        "src/fl/evaluation/new_region.py",
        "day - days * DAY <= start",
        "day - 9 * DAY <= start",
    ),
    Bug(
        "every client counts the same",
        "src/fl/model_utils.py",
        "share = samples / samples.sum()",
        "share = np.ones(len(samples)) / len(samples)",
    ),
    Bug("a broken day is accepted", "scripts/import_history.py", "world[:-1] / 2", "world[:-1] / 1000"),
    Bug("unknown live traffic becomes zero", "src/api/app.py", "if values else None", "if values else 0"),
    Bug("aircraft on the ground on the map", "src/api/app.py", 'if not a["on_ground"]', "if True"),
    Bug(
        "a wrong number in the text",
        "web/index.html",
        'average.adapted.0">8.8<',
        'average.adapted.0">5.8<',
    ),
    Bug(
        "a flight without all its fields is accepted",
        "src/common/messages.py",
        "on_ground: bool",
        "on_ground: bool | None = None",
    ),
    Bug(
        "an end marker without partitions is accepted",
        "src/common/messages.py",
        "partitions: int = Field(gt=0)",
        "partitions: int | None = None",
    ),
    Bug("infinite numbers are accepted", "src/common/messages.py", "allow_inf_nan=False", "allow_inf_nan=True"),
    Bug(
        "weights that are not a list crash the server",
        "src/fl/server/model_aggregator.py",
        "if isinstance(weights, list) else []",
        "if weights else []",
    ),
    Bug("half a line stops the client", "src/fl/windows.py", "except (ValueError, TypeError):", "except TypeError:"),
    Bug("half a line stays in the file", "src/fl/windows.py", "        if broken:", "        if False:"),
    Bug(
        "half of the sky disappears and nobody sees it",
        "src/producers/flight_producer.py",
        "len(last.flights) / 2",
        "len(last.flights) / 1000",
    ),
    Bug(
        "a new level of traffic is refused for ever",
        "src/producers/flight_producer.py",
        "snapshot.time - last.time > 3600",
        "False",
    ),
    Bug("the settings are chosen with December", "scripts/november_choices.py", "if start < END", "if start"),
    Bug(
        "a sensor without altitude gives an alert",
        "src/consumers/alert_consumer.py",
        "if altitude and velocity is not None",
        "if altitude is not None and velocity is not None",
    ),
    Bug(
        "a picture from the future is accepted",
        "scripts/smoke_test.py",
        "assert age > -CLOCK_ERROR",
        "assert age > -9e9",
    ),
    Bug(
        "the smoke test does not see a lost flight",
        "scripts/smoke_test.py",
        "return len(good), good -",
        "return len(good), set() and good -",
    ),
]


def tests_pass(project: Path, slow: bool) -> bool:
    command = [sys.executable, "-m", "pytest", "-q", "-x", "-p", "no:cacheprovider"]
    if not slow:
        command += ["--deselect", CRASH_TEST]
    # Without this, Python could use the old version of a file from its cache.
    environment = os.environ | {"PYTHONDONTWRITEBYTECODE": "1"}
    return subprocess.run(command, cwd=project, env=environment, capture_output=True).returncode == 0


def main() -> int:
    with tempfile.TemporaryDirectory() as folder:
        project = Path(folder) / "copy"
        shutil.copytree(Path.cwd(), project, ignore=NOT_COPIED)
        if not tests_pass(project, slow=True):
            log.error("The tests fail without any bug: repair them first")
            return 1
        changed = [b.name for b in BUGS if (project / b.file).read_text(encoding="utf-8").count(b.good) != 1]
        if changed:
            log.error("The code has changed, update these bugs first: %s", changed)
            return 1
        missed = 0
        for bug in BUGS:
            path = project / bug.file
            code = path.read_text(encoding="utf-8")
            path.write_text(code.replace(bug.good, bug.bad), encoding="utf-8")
            seen = not tests_pass(project, bug.slow)
            path.write_text(code, encoding="utf-8")
            missed += not seen
            log.info("%s  %s", "seen  " if seen else "MISSED", bug.name)
    log.info("%d bugs, %d missed", len(BUGS), missed)
    return 1 if missed else 0


if __name__ == "__main__":
    setup_logging()
    sys.exit(main())
