import json
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

from sdm.fetch_sdm import SDM_DIR, verify


def load_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def collect_refs(node):
    """Yield every "$ref" value found in a parsed JSON document."""
    if isinstance(node, dict):
        for key, value in node.items():
            if key == "$ref" and isinstance(value, str):
                yield value
            else:
                yield from collect_refs(value)
    elif isinstance(node, list):
        for item in node:
            yield from collect_refs(item)


class FetchSdmTest(unittest.TestCase):
    def test_verify_passes_on_vendored_files(self):
        self.assertEqual(verify(), [])

    def test_verify_detects_a_changed_byte(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "sdm"
            shutil.copytree(SDM_DIR, root, ignore=shutil.ignore_patterns("__pycache__"))
            schema = root / "dataModel.Device" / "DeviceMeasurement" / "schema.json"
            with open(schema, "ab") as handle:
                handle.write(b" ")
            self.assertEqual(len(verify(root=root)), 1)

    def test_every_external_ref_is_vendored(self):
        manifest = load_json(SDM_DIR / "manifest.json")
        known = {url for entry in manifest["files"] for url in entry["ref_urls"]}
        for path in SDM_DIR.rglob("*.json"):
            if path.name == "manifest.json":
                continue
            for ref in collect_refs(load_json(path)):
                if ref.startswith("#"):
                    continue
                url = ref.split("#", 1)[0]
                self.assertIn(url, known, f"{path.name} references {url}")

    def test_manifest_uses_lf_line_endings(self):
        self.assertNotIn(b"\r\n", (SDM_DIR / "manifest.json").read_bytes())

    def test_all_seven_models_in_manifest(self):
        self.assertEqual(sorted(load_json(SDM_DIR / "manifest.json")["models"]), sorted([
            "AirQualityObserved", "DeviceMeasurement", "IndoorEnvironmentObserved", "InventoryItem",
            "ManufacturingMachine", "ManufacturingMachineOperation", "Organization"]))

    def test_sdm_files_are_not_text_converted(self):
        out = subprocess.run(["git", "check-attr", "text", "sdm/data-models/common-schema.json"],
                             capture_output=True, text=True, cwd=SDM_DIR.parent).stdout
        self.assertIn("text: unset", out)


if __name__ == "__main__":
    unittest.main()
