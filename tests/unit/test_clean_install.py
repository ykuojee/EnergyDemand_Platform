import importlib.util
from pathlib import Path

import pytest

spec = importlib.util.spec_from_file_location("clean_install", Path(__file__).resolve().parents[2] / "scripts/clean_install.py")
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


@pytest.mark.parametrize("name", ["bigdata_project", "energy-clean-../bad", "energy-clean-", "ENERGY-CLEAN-test"])
def test_rejects_unsafe_or_existing_project_namespace(name):
    with pytest.raises(ValueError):
        module.validate_project(name)


def test_accepts_separate_namespace_and_parses_last_json_only():
    assert module.validate_project("energy-clean-20261227-test") == "energy-clean-20261227-test"
    assert module.last_json('progress\n{"status":"initialized"}\n') == {"status": "initialized"}
    with pytest.raises(ValueError):
        module.last_json("no structured result")
