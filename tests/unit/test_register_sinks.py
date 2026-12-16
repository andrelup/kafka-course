import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "connect"))

from register_sinks import sink_configs  # noqa: E402


class RegisterSinksTest(unittest.TestCase):
    def test_two_sinks_per_participant(self):
        cfg = sink_configs({"org-a": {}, "org-b": {}})
        self.assertEqual(sorted(cfg), ["org-a.cuarentena-file-sink", "org-a.curated-file-sink",
                                       "org-b.cuarentena-file-sink", "org-b.curated-file-sink"])
        self.assertEqual(cfg["org-a.curated-file-sink"]["file"], "/data/output/org-a.curated.jsonl")
        # quarantine bodies are not always JSON: that file is a plain log
        self.assertEqual(cfg["org-b.cuarentena-file-sink"]["file"], "/data/output/org-b.cuarentena.log")

    def test_config_values(self):
        c = sink_configs({"org-b": {}})["org-b.cuarentena-file-sink"]
        self.assertEqual(c["connector.class"], "org.apache.kafka.connect.file.FileStreamSinkConnector")
        self.assertEqual(c["tasks.max"], "1")
        self.assertEqual(c["topics"], "org-b.cuarentena")


if __name__ == "__main__":
    unittest.main()
