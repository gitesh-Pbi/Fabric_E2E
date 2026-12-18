from pathlib import Path
import sys

repo_dir = Path("./fabric_items")
if not repo_dir.exists():
    sys.exit("ERROR: ./fabric_items directory not found.")

if not (repo_dir / "parameter.yml").exists():
    sys.exit("ERROR: ./fabric_items/parameter.yml is missing.")

item_folders = [p for p in repo_dir.iterdir() if p.is_dir() and "." in p.name]
missing = [p.name for p in item_folders if not (p / ".platform").exists()]
if missing:
    sys.exit(f"ERROR: Missing .platform file in: {missing}")

print(f"OK: Validated {len(item_folders)} Fabric items and parameter.yml.")
