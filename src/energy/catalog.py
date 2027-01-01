"""Load and validate the curated, versioned data catalog."""
import json
from pathlib import Path
import re

CATALOG_PATH = Path(__file__).with_name("catalog.json")
ID_PATTERN = re.compile(r"[a-z][a-z0-9_]*\Z")


def load_catalog(path=CATALOG_PATH):
    catalog = json.loads(path.read_text(encoding="utf-8"))
    if catalog.get("version") != 1 or not isinstance(catalog.get("description"), str):
        raise ValueError("unsupported catalog version or description")
    assets = catalog.get("assets")
    if not isinstance(assets, list) or not assets:
        raise ValueError("catalog must contain assets")
    by_id = {}
    for asset in assets:
        identifier = asset.get("id", "")
        if not isinstance(identifier, str) or not ID_PATTERN.fullmatch(identifier) or identifier in by_id:
            raise ValueError("invalid or duplicate asset id")
        for key in ("name", "layer", "technology", "location", "grain", "description", "update"):
            if not isinstance(asset.get(key), str) or not asset[key].strip():
                raise ValueError(f"asset {identifier} lacks {key}")
        if not isinstance(asset.get("inputs"), list) or not isinstance(asset.get("fields"), list):
            raise ValueError(f"asset {identifier} requires input and field lists")
        names = set()
        for field in asset["fields"]:
            for key in ("name", "type", "meaning", "unit"):
                if not isinstance(field.get(key), str) or not field[key].strip():
                    raise ValueError(f"asset {identifier} has an invalid field")
            if field["name"] in names:
                raise ValueError(f"asset {identifier} has duplicate fields")
            names.add(field["name"])
        by_id[identifier] = asset
    for asset in assets:
        for item in asset["inputs"]:
            if not isinstance(item, dict) or item.get("asset") not in by_id or not isinstance(item.get("relation"), str) or not item["relation"].strip():
                raise ValueError(f"asset {asset['id']} has an invalid input")
    visiting, visited = set(), set()

    def visit(identifier):
        if identifier in visiting:
            raise ValueError("catalog lineage contains a cycle")
        if identifier in visited:
            return
        visiting.add(identifier)
        for item in by_id[identifier]["inputs"]:
            visit(item["asset"])
        visiting.remove(identifier)
        visited.add(identifier)

    for identifier in by_id:
        visit(identifier)
    return catalog
