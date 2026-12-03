"""The DAGs as Airflow loads them, and the image they run in (ADR-0044).

Runs inside the image with Airflow's own Python, which has no pytest: `make airflow-test`.
"""

from __future__ import annotations

import importlib.util
import os
import shutil
import subprocess
import unittest
from datetime import timedelta
from pathlib import Path

from airflow.dag_processing.dagbag import BundleDagBag
from airflow.providers.standard.operators.bash import BashOperator

DAGS = Path(os.environ.get("AIRFLOW__CORE__DAGS_FOLDER", "/opt/airflow/dags"))
HOME = Path(os.environ["HIRESTREAM_HOME"])
VENV = HOME / "venv"
PYTHON = str(VENV / "bin" / "python")
TEMURIN = 'openjdk version "17.0.21.1"'  # the release airflow/Dockerfile pins


def venv_python(code: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [PYTHON, "-c", code], capture_output=True, text=True, timeout=120, check=False
    )


class Dags(unittest.TestCase):
    bag: BundleDagBag

    @classmethod
    def setUpClass(cls) -> None:
        # As the DAG processor parses them: the bundle's folder on sys.path, so a DAG file can
        # import hirestream_common beside it.
        cls.bag = BundleDagBag(dag_folder=DAGS, bundle_path=DAGS, bundle_name="dags-folder")

    def tasks(self) -> list[tuple[str, BashOperator]]:
        return [(dag.dag_id, task) for dag in self.bag.dags.values() for task in dag.tasks]

    def test_every_file_imports(self) -> None:
        self.assertEqual(self.bag.import_errors, {})

    def test_the_dags(self) -> None:
        self.assertEqual(sorted(self.bag.dag_ids), ["hirestream_check"])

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
