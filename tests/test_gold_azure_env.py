"""Offline checks. No connection to SQL, storage or Azure."""
import os
import unittest
from unittest.mock import patch

from src.gold.azure_env import configure_azure


class AzureSettings(unittest.TestCase):
    def setUp(self):
        env = patch.dict(os.environ, {
            "GOLD_AZURE_DATABASE": "FixtureDB",
            "GOLD_AZURE_AUTH": "ActiveDirectoryInteractive",
            "AZURE_STORAGE_CONNECTION_STRING": (
                "DefaultEndpointsProtocol=https;AccountName=fixture;AccountKey=offline-only"
            ),
        }, clear=True)
        env.start()
        self.addCleanup(env.stop)

    def test_windows_interactive(self):
        configure_azure()
        self.assertEqual(os.environ["AZURE_STORAGE_CONTAINER"], "manufacturing")
        self.assertEqual(os.environ["STORAGE_MODE"], "azure")
        self.assertEqual(os.environ["GOLD_SQL_CONNECTION_STRING"],
                         "Server=tcp:hcl-carmfg-sql26.database.windows.net,1433;"
                         "Database=FixtureDB;Authentication=ActiveDirectoryInteractive;")

    def test_no_assumed_authentication(self):
        del os.environ["GOLD_AZURE_AUTH"]
        with self.assertRaisesRegex(ValueError, "Choose"):
            configure_azure(require_storage=False)
        self.assertNotIn("GOLD_SQL_CONNECTION_STRING", os.environ)

    def test_schema_only_without_storage(self):
        del os.environ["AZURE_STORAGE_CONNECTION_STRING"]
        configure_azure(require_storage=False)
        self.assertIn("Database=FixtureDB;", os.environ["GOLD_SQL_CONNECTION_STRING"])
        self.assertNotIn("STORAGE_MODE", os.environ)

    def test_host_identity(self):
        os.environ["GOLD_AZURE_AUTH"] = "ActiveDirectoryMsi"
        configure_azure()
        self.assertIn("Authentication=ActiveDirectoryMsi;", os.environ["GOLD_SQL_CONNECTION_STRING"])

    def test_unsafe_or_missing_settings(self):
        for name, value in [
            ("GOLD_AZURE_DATABASE", ""), ("GOLD_AZURE_DATABASE", "master"),
            ("GOLD_AZURE_DATABASE", "db;Encrypt=no"), ("GOLD_LOCAL_DATABASE", "other"),
            ("GOLD_SQL_CONNECTION_STRING", "other"), ("GOLD_AZURE_AUTH", "unknown"),
            ("AZURE_STORAGE_CONNECTION_STRING", ""),
            ("AZURE_STORAGE_CONNECTION_STRING", "UseDevelopmentStorage=true"),
            ("AZURE_STORAGE_CONNECTION_STRING", "BlobEndpoint=http://fixture;AccountKey=dummy"),
        ]:
            with self.subTest(setting=name), patch.dict(os.environ, {name: value}):
                with self.assertRaises(ValueError) as error:
                    configure_azure()
                self.assertNotIn("dummy", str(error.exception))
                self.assertNotIn("offline-only", str(error.exception))
