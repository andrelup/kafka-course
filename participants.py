"""Loads the participants (simulated organizations) from participants.json.

participants.json is the single source of truth: the NiFi setup script, the
simulators and the e2e tests all read it through this module.
"""
import json
from pathlib import Path

PARTICIPANTS_FILE = Path(__file__).resolve().parent / "participants.json"


def load_participants() -> dict[str, dict]:
    """Return every participant, keyed by id (for example "org-a")."""
    with PARTICIPANTS_FILE.open(encoding="utf-8") as f:
        return json.load(f)


def get_participant(pid: str) -> dict:
    """Return one participant; raise KeyError naming the known ids if it is unknown."""
    participants = load_participants()
    if pid not in participants:
        raise KeyError(f"unknown participant {pid!r}, known ids: {sorted(participants)}")
    return participants[pid]
