"""setup_flows.py builds one NiFi group per participant, bound to its own Parameter Context.

Needs the docker compose stack and a deployed participant: python nifi/setup_flows.py --participant org-a
"""
import json
import subprocess
import sys
import unittest
from pathlib import Path

from nifi.nifi_api import call, login
from nifi.setup_flows import LEGACY_GROUPS
from sdm.bundle import model_types
from tests.e2e.support import CONF, PARTICIPANT, require_stack

REPO = Path(__file__).resolve().parent.parent.parent
NEVER_AUTO_TERMINATED = {"failure", "invalid", "unmatched"}


def run_setup(*args: str) -> str:
    """Run nifi/setup_flows.py with the same Python and return its output; fail on a non-zero exit."""
    result = subprocess.run([sys.executable, str(REPO / "nifi" / "setup_flows.py"), *args], cwd=REPO,
                            capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=600)
    if result.returncode != 0:
        raise AssertionError(f"setup_flows.py exited with {result.returncode}:\n{result.stdout}{result.stderr}")
    return result.stdout


def refs(node):
    """Yield every "$ref" value of a JSON document."""
    if isinstance(node, dict):
        for key, value in node.items():
            if key == "$ref" and isinstance(value, str):
                yield value
            else:
                yield from refs(value)
    elif isinstance(node, list):
        for item in node:
            yield from refs(item)


class NifiSetupTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        require_stack()
        cls.token = login()

    def root_groups(self) -> list[tuple[str, str]]:
        """Return (name, id) of every process group at the root of the canvas."""
        flow = call("GET", "/flow/process-groups/root", self.token)["processGroupFlow"]["flow"]
        return [(pg["component"]["name"], pg["id"]) for pg in flow["processGroups"]]

    def participant_group(self) -> str:
        ids = [group_id for name, group_id in self.root_groups() if name == PARTICIPANT]
        self.assertEqual(len(ids), 1, f"expected exactly one root group named {PARTICIPANT!r}")
        return ids[0]

    def delete_empty_group(self, group_id: str) -> None:
        version = call("GET", f"/process-groups/{group_id}", self.token)["revision"]["version"]
        call("DELETE", f"/process-groups/{group_id}?version={version}", self.token)

    def test_legacy_groups_removed(self):
        names = {name for name, _ in self.root_groups()}
        self.assertEqual(names & set(LEGACY_GROUPS), set())

    def test_participant_group_has_parameters(self):
        group = call("GET", f"/process-groups/{self.participant_group()}", self.token)["component"]
        self.assertIsNotNone(group.get("parameterContext"), "the group is not bound to a Parameter Context")
        context = call("GET", f"/parameter-contexts/{group['parameterContext']['id']}", self.token)["component"]
        self.assertEqual(context["name"], PARTICIPANT)
        params = {p["parameter"]["name"]: p["parameter"]["value"] for p in context["parameters"]}
        expected = {
            "participant.id": PARTICIPANT,
            "iot.port": str(CONF["iot_port"]),
            "opcua.port": str(CONF["opcua_agent_port"]),
            "erp.database": CONF["erp_database"],
            "inventory.database": CONF["inventory_database"],
        }
        self.assertEqual({name: params.get(name) for name in expected}, expected)

    def test_schema_registry_holds_all_models(self):
        services = call("GET", f"/flow/process-groups/{self.participant_group()}/controller-services"
                               "?includeAncestorGroups=false&includeDescendantGroups=false",
                        self.token)["controllerServices"]
        registries = [s["component"] for s in services
                      if s["component"]["type"].endswith(".StandardJsonSchemaRegistry")]
        self.assertEqual(len(registries), 1)
        registry = registries[0]
        schemas = {name: value for name, value in registry["properties"].items()
                   if registry["descriptors"][name].get("dynamic")}
        self.assertEqual(sorted(schemas), model_types())
        for model_type, text in schemas.items():
            with self.subTest(model=model_type):
                self.assertEqual([r for r in refs(json.loads(text)) if r.startswith("http")], [])

    def test_no_failure_relationship_is_auto_terminated(self):
        processors = call("GET", f"/process-groups/{self.participant_group()}/processors"
                                 "?includeDescendantGroups=true", self.token)["processors"]
        for p in processors:
            c = p["component"]
            forbidden = set(NEVER_AUTO_TERMINATED)
            if c["type"].endswith(".GetMongo"):
                forbidden.discard("failure")   # with no incoming FlowFile, GetMongo's failure carries no data
            with self.subTest(processor=c["name"], group=c["parentGroupId"]):
                self.assertEqual(forbidden & set(c["config"].get("autoTerminatedRelationships") or []), set())

    def test_erp_queries_read_every_column(self):
        # a quarantined row must be the complete row: no "Columns to Return" restricts the query
        processors = call("GET", f"/process-groups/{self.participant_group()}/processors"
                                 "?includeDescendantGroups=true", self.token)["processors"]
        queries = [p["component"] for p in processors if p["component"]["type"].endswith(".QueryDatabaseTableRecord")]
        self.assertEqual(len(queries), 2)
        for c in queries:
            with self.subTest(processor=c["name"]):
                self.assertFalse(c["config"]["properties"].get("Columns to Return"))

    def test_rerun_without_recreate_is_noop(self):
        before = self.participant_group()
        out = run_setup("--participant", PARTICIPANT)
        self.assertIn("already exists: skipped", out)
        self.assertEqual(self.participant_group(), before)

    def test_unrelated_root_groups_untouched(self):
        root_id = call("GET", "/flow/process-groups/root", self.token)["processGroupFlow"]["id"]
        keep = call("POST", f"/process-groups/{root_id}/process-groups", self.token, {
            "revision": {"version": 0}, "component": {"name": "keep-me", "position": {"x": -600, "y": 0}}})
        self.addCleanup(self.delete_empty_group, keep["id"])   # runs even when the test fails
        run_setup("--participant", PARTICIPANT)
        self.assertIn(("keep-me", keep["id"]), self.root_groups())


if __name__ == "__main__":
    unittest.main()
