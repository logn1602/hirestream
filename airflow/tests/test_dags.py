"""The DAGs as Airflow loads them, and the image they run in (ADR-0044).

Runs inside the image with Airflow's own Python, which has no pytest: `make airflow-test`.
"""

from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import shlex
import shutil
import subprocess
import unittest
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from airflow.dag_processing.dagbag import BundleDagBag
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk.exceptions import AirflowFailException

DAGS = Path(os.environ.get("AIRFLOW__CORE__DAGS_FOLDER", "/opt/airflow/dags"))
HOME = Path(os.environ["HIRESTREAM_HOME"])
VENV = HOME / "venv"
PYTHON = str(VENV / "bin" / "python")
TEMURIN = 'openjdk version "17.0.21.1"'  # the release airflow/Dockerfile pins


def venv_python(code: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [PYTHON, "-c", code], capture_output=True, text=True, timeout=120, check=False
    )


def dag_bag() -> BundleDagBag:
    # As the DAG processor parses them: the bundle's folder on sys.path, so a DAG file can
    # import hirestream_common beside it.
    return BundleDagBag(dag_folder=DAGS, bundle_path=DAGS, bundle_name="dags-folder")


class Dags(unittest.TestCase):
    bag: BundleDagBag

    @classmethod
    def setUpClass(cls) -> None:
        cls.bag = dag_bag()

    def tasks(self) -> list[tuple[str, BashOperator]]:
        return [(dag.dag_id, task) for dag in self.bag.dags.values() for task in dag.tasks]

    def test_every_file_imports(self) -> None:
        self.assertEqual(self.bag.import_errors, {})

    def test_the_dags(self) -> None:
        expected = [
            "hirestream_backfill", "hirestream_check", "hirestream_daily", "hirestream_live_tail"
        ]  # fmt: skip
        self.assertEqual(sorted(self.bag.dag_ids), expected)

    def test_a_dag_runs_one_run_at_a_time(self) -> None:
        for dag in self.bag.dags.values():
            with self.subTest(dag=dag.dag_id):
                self.assertEqual(dag.max_active_runs, 1)
                self.assertFalse(dag.catchup)

    def test_every_task_retries_twice_with_backoff_and_a_timeout(self) -> None:
        for dag_id, task in self.tasks():
            with self.subTest(task=f"{dag_id}.{task.task_id}"):
                self.assertEqual(task.retries, 2)
                self.assertEqual(task.retry_exponential_backoff, 2.0)
                self.assertEqual(task.retry_delay, timedelta(minutes=1))
                self.assertIsNotNone(task.execution_timeout)
                self.assertGreater(task.execution_timeout, timedelta(0))

    def test_every_task_runs_the_cli_from_hirestream_home(self) -> None:
        for dag_id, task in self.tasks():
            with self.subTest(task=f"{dag_id}.{task.task_id}"):
                self.assertIsInstance(task, BashOperator)
                self.assertTrue(task.bash_command.startswith("hirestream "))
                self.assertEqual(task.cwd, str(HOME))
                self.assertEqual(list(task.skip_on_exit_code), [])


SUMMARY = "publish_run_summary"
AIRFLOW_RUN = "manual__2026-12-03T23:30:00.123456+00:00"
AIRFLOW_HASH = hashlib.sha256(AIRFLOW_RUN.encode()).hexdigest()[:8]


class DayChain:
    """What hirestream_daily and hirestream_backfill share (ADR-0046, ADR-0049): the package's
    chain for one simulated day in the DAG's mode, a task per step, and the run's summary as its
    teardown (ADR-0048). A mixin, so unittest collects only the two DAGs' classes."""

    DAG_ID: str
    KIND: str  # the run id's prefix
    MODE: str
    dag: Any
    chain: list[str]  # the step names of `hirestream run pipeline`, in its order

    @classmethod
    def setUpClass(cls) -> None:
        cls.dag = dag_bag().dags[cls.DAG_ID]
        done = venv_python(
            "import json; from datetime import date; from hirestream import pipeline; "
            f"chain = pipeline.steps(date(2025, 3, 31), {cls.MODE!r}, 'r'); "
            "print(json.dumps([step.name for step in chain]))"
        )
        assert done.returncode == 0, done.stderr
        cls.chain = json.loads(done.stdout)

    @property
    def ours(self) -> str:
        return f"{self.KIND}-20250331-{AIRFLOW_HASH}"

    def task(self, step: str) -> Any:
        return self.dag.get_task(step.replace("-", "_"))

    def render(
        self,
        step: str,
        run_id: str,
        logical_date: datetime | None = datetime(2025, 3, 31, tzinfo=UTC),
        ti: Any = None,
        started: datetime | None = None,
    ) -> list[str]:
        context = {
            "dag": self.dag,
            "dag_run": SimpleNamespace(logical_date=logical_date, start_date=started),
            "run_id": run_id,
            "params": {},
            "ti": ti,
        }
        template = self.dag.get_template_env().from_string(self.task(step).bash_command)
        return shlex.split(template.render(**context))

    def test_it_runs_when_triggered_for_a_day(self) -> None:
        self.assertEqual(type(self.dag.timetable).__name__, "NullTimetable")

    def test_a_task_per_step_of_the_packages_chain_and_the_summary(self) -> None:
        self.assertEqual(len(self.chain), 12)
        expected = sorted([*(name.replace("-", "_") for name in self.chain), SUMMARY])
        self.assertEqual(sorted(self.dag.task_ids), expected)

    def test_each_task_runs_its_step_for_the_runs_logical_date(self) -> None:
        for step in self.chain:
            with self.subTest(step=step):
                self.assertEqual(
                    self.render(step, AIRFLOW_RUN),
                    ["hirestream", "run", "pipeline", "--date", "2025-03-31", "--mode", self.MODE,
                     "--run-id", self.ours, "--step", step],
                )  # fmt: skip

    def test_the_summary_waits_for_every_step_and_runs_whatever_happened(self) -> None:
        summary = self.dag.get_task(SUMMARY)
        self.assertTrue(summary.is_teardown)
        self.assertEqual(summary.trigger_rule, "all_done_setup_success")
        self.assertEqual(summary.upstream_task_ids, {s.replace("-", "_") for s in self.chain})
        self.assertEqual(summary.downstream_task_ids, set())

    def test_the_chains_last_step_decides_the_runs_state(self) -> None:
        # Airflow judges a run by its leaves, a teardown left out unless on_failure_fail_dagrun
        # is set, which would make the summary the only leaf: a failed run would end in success.
        summary = self.dag.get_task(SUMMARY)
        self.assertFalse(summary.on_failure_fail_dagrun)
        leaves = {
            t.task_id for t in self.dag.tasks if t.downstream_task_ids <= {SUMMARY} and t != summary
        }
        self.assertEqual(leaves, {"metrics"})

    def test_the_summary_publishes_the_runs_task_states(self) -> None:
        found = {
            AIRFLOW_RUN: {
                "silver_hris": "failed", "ingest_ats": "success",
                "dq_silver": "upstream_failed", "load": None, SUMMARY: "running",
            }
        }  # fmt: skip

        def get_task_states(dag_id: str, run_ids: list[str]) -> dict[str, Any]:
            self.assertEqual((dag_id, run_ids), (self.DAG_ID, [AIRFLOW_RUN]))
            return found

        ti = SimpleNamespace(task_id=SUMMARY, get_task_states=get_task_states)
        started = datetime(2026, 12, 4, 3, 13, 21, 599672, tzinfo=UTC)
        command = self.render(SUMMARY, AIRFLOW_RUN, ti=ti, started=started)
        states = command[command.index("--states") + 1]
        self.assertEqual(
            json.loads(states),
            {"dq-silver": "upstream_failed", "ingest-ats": "success", "load": None,
             "silver-hris": "failed"},
        )  # fmt: skip
        # The same command as the package's own summary step, but for the states' order.
        done = venv_python(
            "import json; from datetime import date, datetime; from hirestream import pipeline; "
            f"step = pipeline.summary(date(2025, 3, 31), {self.MODE!r}, {self.ours!r}, {{}}, "
            f"datetime.fromisoformat({started.isoformat()!r})); print(json.dumps(step.args))"
        )
        self.assertEqual(done.returncode, 0, done.stderr)
        package = json.loads(done.stdout)
        package[package.index("--states") + 1] = states
        self.assertEqual(command, ["hirestream", *package])

    def test_a_run_without_a_logical_date_fails_without_retrying(self) -> None:
        for step in self.chain:
            with self.subTest(step=step), self.assertRaises(AirflowFailException) as failed:
                self.render(step, "manual__2026-12-03T23:30:00+00:00", logical_date=None)
            self.assertIn("trigger it with a logical date", str(failed.exception))

    def test_the_day_is_the_logical_dates_in_utc(self) -> None:
        late = datetime(2025, 3, 31, 21, tzinfo=timezone(timedelta(hours=-5)))  # 02:00 UTC
        command = self.render("gold", "r", logical_date=late)
        self.assertEqual(command[command.index("--date") + 1], "2025-04-01")
        run_id = command[command.index("--run-id") + 1]
        self.assertTrue(run_id.startswith(f"{self.KIND}-20250401-"), run_id)

    def test_a_run_keeps_its_id_and_two_runs_differ(self) -> None:
        first = self.render("gold", "manual__2026-12-03T23:30:00+00:00")
        again = self.render("dq-gold", "manual__2026-12-03T23:30:00+00:00")
        other = self.render("gold", "manual__2026-12-03T23:31:00+00:00")
        run_id = first.index("--run-id") + 1
        self.assertEqual(first[run_id], again[run_id])
        self.assertNotEqual(first[run_id], other[run_id])

    def test_a_run_later_on_the_day_runs_it_again_under_a_run_id_of_its_own(self) -> None:
        # A rerun (ADR-0055): Airflow takes 06:12:33 as another logical date, the DAG as the
        # same simulated day, so every task runs the same step under a run id of its own.
        later = datetime(2025, 3, 31, 6, 12, 33, tzinfo=UTC)
        for step in self.chain:
            with self.subTest(step=step):
                first = self.render(step, AIRFLOW_RUN)
                again = self.render(step, "rerun__2025-03-31__20261206T061233Z", logical_date=later)
                run_id = first.index("--run-id") + 1
                self.assertEqual(first[run_id], self.ours)
                self.assertTrue(again[run_id].startswith(f"{self.KIND}-20250331-"), again)
                self.assertNotEqual(again[run_id], self.ours)
                self.assertEqual(
                    again[:run_id] + again[run_id + 1 :], first[:run_id] + first[run_id + 1 :]
                )

    def test_every_task_runs_in_the_dags_mode_which_no_param_changes(self) -> None:
        self.assertEqual(len(self.dag.params), 0)
        for step in [*self.chain, SUMMARY]:
            with self.subTest(step=step):
                command = self.render(step, "r", ti=self.no_states(), started=datetime.now(UTC))
                self.assertEqual(command[command.index("--mode") + 1], self.MODE)

    def no_states(self) -> Any:
        return SimpleNamespace(task_id=SUMMARY, get_task_states=lambda dag_id, run_ids: {})

    def test_silver_runs_side_by_side_the_ats_and_hris_after_their_landing(self) -> None:
        silver = [step for step in self.chain if step.startswith("silver-")]
        self.assertEqual(len(silver), 4)
        landed = {"silver-ats": {"ingest_ats"}, "silver-hris": {"ingest_hris"}}
        for step in silver:
            with self.subTest(step=step):
                self.assertEqual(self.task(step).upstream_task_ids, landed.get(step, set()))
        self.assertEqual(
            self.task("dq-silver").upstream_task_ids, {s.replace("-", "_") for s in silver}
        )

    def test_a_gate_stops_every_step_after_it(self) -> None:
        for i, gate in enumerate(self.chain):
            if not gate.startswith("dq-"):
                continue
            with self.subTest(gate=gate):
                after = {t.task_id for t in self.task(gate).get_flat_relatives(upstream=False)}
                after.discard(SUMMARY)  # the teardown, after everything
                before = {t.task_id for t in self.task(gate).get_flat_relatives(upstream=True)}
                self.assertEqual(after, {s.replace("-", "_") for s in self.chain[i + 1 :]})
                self.assertEqual(before, {s.replace("-", "_") for s in self.chain[:i]})
        for task in self.dag.tasks:
            with self.subTest(task=task.task_id):
                if task.task_id != SUMMARY:
                    self.assertEqual(task.trigger_rule, "all_success")


class Daily(DayChain, unittest.TestCase):
    """hirestream_daily (ADR-0046): a simulated day, incrementally."""

    DAG_ID, KIND, MODE = "hirestream_daily", "daily", "incremental"


class Backfill(DayChain, unittest.TestCase):
    """hirestream_backfill (ADR-0049): the lake rebuilt in bulk up to a simulated day."""

    DAG_ID, KIND, MODE = "hirestream_backfill", "backfill", "bulk"

    def test_the_two_dags_run_the_same_chain(self) -> None:
        daily = dag_bag().dags["hirestream_daily"]
        self.assertEqual(sorted(self.dag.task_ids), sorted(daily.task_ids))
        for task in self.dag.tasks:
            with self.subTest(task=task.task_id):
                twin = daily.get_task(task.task_id)
                self.assertEqual(task.upstream_task_ids, twin.upstream_task_ids)
                self.assertEqual(task.execution_timeout, twin.execution_timeout)


class LiveTail(unittest.TestCase):
    """hirestream_live_tail (ADR-0053): the held-back days up to the run's logical date, each
    triggering hirestream_daily."""

    dag: Any

    @classmethod
    def setUpClass(cls) -> None:
        cls.bag = dag_bag()
        cls.dag = cls.bag.dags["hirestream_live_tail"]

    def render(
        self,
        params: dict[str, Any],
        logical_date: datetime | None = datetime(2025, 12, 31, tzinfo=UTC),
    ) -> list[str]:
        context = {
            "dag": self.dag,
            "dag_run": SimpleNamespace(logical_date=logical_date),
            "run_id": AIRFLOW_RUN,
            "params": params,
        }
        task = self.dag.get_task("land")
        template = self.dag.get_template_env().from_string(task.bash_command)
        return shlex.split(template.render(**context))

    def test_one_task_lands_through_the_runs_day_and_triggers_the_daily_dag(self) -> None:
        self.assertEqual(self.dag.task_ids, ["land"])
        self.assertEqual(type(self.dag.timetable).__name__, "NullTimetable")
        self.assertEqual(
            self.render({"seconds_per_day": None}),
            ["hirestream", "generate", "live-tail", "--through", "2025-12-31",
             "--trigger-dag", "hirestream_daily"],
        )  # fmt: skip
        self.assertIn("hirestream_daily", self.bag.dag_ids)

    def test_the_pace_is_the_configs_unless_the_run_gives_one(self) -> None:
        param = self.dag.params.get_param("seconds_per_day")
        self.assertIsNone(param.value)
        self.assertEqual(param.schema["type"], ["null", "number"])
        self.assertEqual(param.schema["minimum"], 0)
        for given, rendered in ((0, "0.0"), (60, "60.0"), (2.5, "2.5")):
            with self.subTest(given=given):
                command = self.render({"seconds_per_day": given})
                self.assertEqual(command[-2:], ["--seconds-per-day", rendered])

    def test_the_task_has_time_for_a_whole_window(self) -> None:
        # dev's window at one simulated day a minute, with full's replay of about 3 minutes
        self.assertGreaterEqual(self.dag.get_task("land").execution_timeout, timedelta(hours=7))

    def test_a_run_without_a_logical_date_fails_without_retrying(self) -> None:
        with self.assertRaises(AirflowFailException) as failed:
            self.render({"seconds_per_day": None}, logical_date=None)
        self.assertIn("trigger it with a logical date", str(failed.exception))


class Image(unittest.TestCase):
    def test_java_is_the_pinned_temurin_17(self) -> None:
        java = Path(os.environ["JAVA_HOME"]) / "bin" / "java"
        done = subprocess.run(
            [str(java), "-version"], capture_output=True, text=True, timeout=60, check=True
        )
        self.assertIn(TEMURIN, done.stderr)
        self.assertIn("Temurin", done.stderr)

    def test_hirestream_on_path_is_the_virtualenvs(self) -> None:
        found = shutil.which("hirestream")
        self.assertIsNotNone(found)
        self.assertEqual(Path(str(found)).resolve(), (VENV / "bin" / "hirestream").resolve())

    def test_the_package_is_installed_from_its_wheel(self) -> None:
        done = venv_python("import hirestream; print(hirestream.__file__)")
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertTrue(done.stdout.strip().startswith(str(VENV)), done.stdout)

    def test_neither_python_sees_the_others_packages(self) -> None:
        self.assertIsNone(importlib.util.find_spec("hirestream"))
        done = venv_python("import airflow")
        self.assertNotEqual(done.returncode, 0)
        self.assertIn("No module named 'airflow'", done.stderr)

    def test_the_virtualenv_has_the_pinned_pyspark(self) -> None:
        done = venv_python(
            "from importlib.metadata import version; from hirestream import versions; "
            "print(version('pyspark'), versions.SPARK_VERSION)"
        )
        self.assertEqual(done.returncode, 0, done.stderr)
        found, pinned = done.stdout.split()
        self.assertEqual(found, pinned)

    def test_doctor_passes_without_the_databases(self) -> None:
        done = subprocess.run(
            ["hirestream", "doctor"],
            cwd=HOME,
            capture_output=True,
            text=True,
            timeout=300,
            check=False,
        )
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertIn("doctor: 6 of 6 checks passed", done.stdout)


if __name__ == "__main__":
    unittest.main(verbosity=2)
