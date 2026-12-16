"""Vendor the official FIWARE Smart Data Models files, pinned to a commit per repository.

Files are written byte-for-byte (never re-serialized) under sdm/<repo>/<path in repo>,
and sdm/manifest.json records the commit and SHA-256 of each one.

    python sdm/fetch_sdm.py            download the pinned files and write the manifest
    python sdm/fetch_sdm.py --verify   check the vendored files against the manifest (exit 1 on mismatch)
    python sdm/fetch_sdm.py --latest   print the current master commit of every repo (to paste in PINS)
"""
import argparse
import hashlib
import json
import sys
import urllib.request
from pathlib import Path

SDM_DIR = Path(__file__).resolve().parent
ORG = "smart-data-models"
USER_AGENT = "streamstore-sdm-fetch"

# repo -> commit SHA (update with `--latest`)
PINS = {
    "data-models": "0d6a46d80524c2176519509bdbc71d1d7c35379b",
    "dataModel.Environment": "669a44ba1c8cd8104e2fcd7fe4069cfc264813e8",
    "dataModel.Device": "934d10b6eac7d7bebf80d34d5f07ac15f600fb15",
    "dataModel.ManufacturingMachine": "dcf8d55a5643deaeebee467c80dd146830fd8091",
    "dataModel.Organization": "5268ca7966d8172dfd462c1c744fc6fa12f9d065",
    "dataModel.PredictiveMaintenance": "c263c2a6a968b5845c7c3f29946cf1f063edc4b8",
}

# model type -> repo
_MODEL_REPOS = {
    "AirQualityObserved": "dataModel.Environment",
    "IndoorEnvironmentObserved": "dataModel.Environment",
    "DeviceMeasurement": "dataModel.Device",
    "ManufacturingMachine": "dataModel.ManufacturingMachine",
    "ManufacturingMachineOperation": "dataModel.ManufacturingMachine",
    "Organization": "dataModel.Organization",
    "InventoryItem": "dataModel.PredictiveMaintenance",
}

MODELS = {
    name: {"repo": repo, "schema": f"{name}/schema.json", "example": f"{name}/examples/example.json"}
    for name, repo in _MODEL_REPOS.items()
}

# URLs under which other schemas reference a file ("$ref")
FILES = [
    {"repo": "data-models", "path": "common-schema.json",
     "ref_urls": ["https://smart-data-models.github.io/data-models/common-schema.json"]},
    {"repo": "dataModel.Environment", "path": "Environment-schema.json",
     "ref_urls": [
         "https://raw.githubusercontent.com/smart-data-models/dataModel.Environment/master/Environment-schema.json",
         "https://smart-data-models.github.io/dataModel.Environment/Environment-schema.json"]},
]
for _model in MODELS.values():
    FILES.append({"repo": _model["repo"], "path": _model["schema"], "ref_urls": []})
    FILES.append({"repo": _model["repo"], "path": _model["example"], "ref_urls": []})


def _get(url):
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(request, timeout=30) as response:
        return response.read()


def fetch(pins=PINS, root=SDM_DIR):
    root = Path(root)
    files = []
    for entry in FILES:
        repo, path, sha = entry["repo"], entry["path"], pins[entry["repo"]]
        data = _get(f"https://raw.githubusercontent.com/{ORG}/{repo}/{sha}/{path}")
        target = root / repo / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
        files.append({"local": f"{repo}/{path}", "repo": f"{ORG}/{repo}", "path": path, "commit": sha,
                      "sha256": hashlib.sha256(data).hexdigest(), "ref_urls": entry["ref_urls"]})
    models = {
        name: {"schema": f"{m['repo']}/{m['schema']}", "example": f"{m['repo']}/{m['example']}",
               "context": f"https://raw.githubusercontent.com/{ORG}/{m['repo']}/{pins[m['repo']]}/context.jsonld"}
        for name, m in MODELS.items()
    }
    (root / "manifest.json").write_text(json.dumps({"files": files, "models": models}, indent=2) + "\n",
                                        encoding="utf-8", newline="\n")
    print(f"{len(files)} files written under {root}")


def verify(root=SDM_DIR):
    """One message per missing or changed file; empty list if everything matches the manifest."""
    root = Path(root)
    manifest = json.loads((root / "manifest.json").read_text(encoding="utf-8"))
    problems = []
    for entry in manifest["files"]:
        path = root / entry["local"]
        if not path.is_file():
            problems.append(f"missing: {entry['local']}")
        elif hashlib.sha256(path.read_bytes()).hexdigest() != entry["sha256"]:
            problems.append(f"changed: {entry['local']}")
    return problems


def latest_commits():
    commits = {}
    for repo in PINS:
        data = _get(f"https://api.github.com/repos/{ORG}/{repo}/commits/master")
        commits[repo] = json.loads(data)["sha"]
    return commits


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--verify", action="store_true", help="check vendored files against the manifest")
    parser.add_argument("--latest", action="store_true", help="print the current master SHA of every repo")
    args = parser.parse_args()
    if args.latest:
        for repo, sha in latest_commits().items():
            print(f'    "{repo}": "{sha}",')
    elif args.verify:
        problems = verify()
        print("\n".join(problems) if problems else "all files match the manifest")
        sys.exit(1 if problems else 0)
    else:
        fetch()


if __name__ == "__main__":
    main()
