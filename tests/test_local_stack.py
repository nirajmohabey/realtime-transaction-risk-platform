import runpy
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import yaml

from scripts.setup_local import create_env


class LocalStack(unittest.TestCase):
    services = yaml.safe_load(Path("docker-compose.yml").read_text())["services"]

    def test_private_ports(self):
        for service in self.services.values():
            for port in service.get("ports", []):
                self.assertTrue(port.startswith("127.0.0.1:"))
                self.assertNotIn(port.split(":")[-1], ["2181", "9042", "7077", "5432"])
        self.assertEqual(self.services["postgres"]["networks"], ["metadata"])
        self.assertEqual(self.services["broker"]["environment"]["KAFKA_LOG_MESSAGE_TIMESTAMP_TYPE"], "LogAppendTime")

    def test_fresh_secrets_and_no_default_admin(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / ".env"
            create_env(path)
            env = dict(line.split("=") for line in path.read_text().splitlines())
            self.assertEqual(len(set(env.values())), 4)
            with self.assertRaises(FileExistsError):
                create_env(path)
            compose = Path("docker-compose.yml").read_text()
            for key in env:
                self.assertIn("${" + key + ":?", compose)
        self.assertNotIn("airflow users create", compose)

    def test_every_airflow_part_starts_after_the_database_is_ready(self):
        for name in ("api-server", "dag-processor", "scheduler"):
            self.assertEqual(self.services[name]["depends_on"],
                             {"airflow-init": {"condition": "service_completed_successfully"}})
        self.assertIn("airflow db migrate", self.services["airflow-init"]["command"][-1])

    def test_spark_worker_can_write_state_and_import_the_scorer(self):
        checkpoint = self.services["risk-streaming"]["environment"]["CHECKPOINT_DIR"]
        worker = self.services["spark-worker"]
        self.assertIn(f"./streaming/checkpoint:{checkpoint}", worker["volumes"])
        # Only the driver installs PyYAML. A None entry makes any import of it fail.
        with patch.dict(sys.modules, {"yaml": None}):
            scorer = runpy.run_path("decision_engine/risk_scorer.py")
        self.assertIn("score_window", scorer)

    def test_enabling_the_job_does_not_replay_past_runs(self):
        dag = MagicMock()
        modules = {name: MagicMock() for name in (
            "airflow", "airflow.providers", "airflow.providers.standard",
            "airflow.providers.standard.operators", "airflow.providers.standard.operators.python")}
        with patch.dict(sys.modules, modules | {"airflow.sdk": dag}):
            runpy.run_path("dags/risk_platform_orchestration.py")
        options = dag.DAG.call_args.kwargs
        self.assertIs(options["catchup"], False)
        # Airflow ignores DAG options placed here.
        self.assertNotIn("catchup", options["default_args"])
