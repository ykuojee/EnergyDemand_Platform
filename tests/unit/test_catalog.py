import copy
import json

import pytest

from energy.catalog import load_catalog


def write_catalog(tmp_path, value):
    path = tmp_path / "catalog.json"
    path.write_text(json.dumps(value), encoding="utf-8")
    return path


def test_catalog_lineage_and_contract():
    catalog = load_catalog()
    assets = {asset["id"]: asset for asset in catalog["assets"]}
    assert {"elexon_atl", "silver_delta", "gold_delta", "warehouse_demand", "demand_cube"} <= assets.keys()
    assert assets["demand_cube"]["inputs"] == [{"asset": "warehouse_demand", "relation": "input"}]
    assert "does not mean" in assets["warehouse_forecast"]["description"]


def test_catalog_rejects_dangling_references_cycles_and_duplicate_fields(tmp_path):
    catalog = load_catalog()
    dangling = copy.deepcopy(catalog)
    dangling["assets"][0]["inputs"] = [{"asset": "unknown", "relation": "input"}]
    with pytest.raises(ValueError, match="invalid input"):
        load_catalog(write_catalog(tmp_path, dangling))
    cyclic = copy.deepcopy(catalog)
    cyclic["assets"][0]["inputs"] = [{"asset": "bronze_batch", "relation": "input"}]
    with pytest.raises(ValueError, match="cycle"):
        load_catalog(write_catalog(tmp_path, cyclic))
    duplicate = copy.deepcopy(catalog)
    duplicate["assets"][0]["fields"].append(duplicate["assets"][0]["fields"][0])
    with pytest.raises(ValueError, match="duplicate fields"):
        load_catalog(write_catalog(tmp_path, duplicate))
