import tempfile
import unittest
from pathlib import Path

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
            self.assertEqual(len(set(env.values())), 3)
            with self.assertRaises(FileExistsError):
                create_env(path)
            compose = Path("docker-compose.yml").read_text()
            for key in env:
                self.assertIn("${" + key + ":?", compose)
        self.assertNotIn("airflow users create", Path("script/entrypoint.sh").read_text())
