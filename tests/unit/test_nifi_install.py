import importlib.util
from pathlib import Path

import pytest

spec = importlib.util.spec_from_file_location("nifi_install", Path(__file__).resolve().parents[2] / "scripts/inspect_nifi_install.py")
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


def processors():
    return [{"component": {"id": str(index), "name": name, "type": "Processor", "state": "STOPPED",
                           "validationStatus": "VALID", "config": {"properties": {"setting": "value"}}}}
            for index, name in enumerate(sorted(module.EXPECTED))]


def test_definition_fingerprint_is_stable_and_detects_configuration_change():
    items = processors()
    before = module.summarize("group", items)
    assert module.summarize("group", list(reversed(items))) == before
    items[0]["component"]["config"]["properties"]["setting"] = "changed"
    assert module.summarize("group", items)["definition_sha256"] != before["definition_sha256"]


@pytest.mark.parametrize("state,validation", [("RUNNING", "VALID"), ("STOPPED", "INVALID")])
def test_does_not_accept_running_or_invalid_processors(state, validation):
    items = processors()
    items[0]["component"].update(state=state, validationStatus=validation)
    with pytest.raises(ValueError, match="stopped and valid"):
        module.summarize("group", items)


def test_connections_are_included_in_persistence_fingerprint():
    edges = [{"component": {"id": str(i), "source": {"id": "a"}, "destination": {"id": "b"},
                            "selectedRelationships": ["success"]}} for i in range(4)]
    before = module.summarize("group", processors(), edges)
    assert module.summarize("group", processors(), list(reversed(edges))) == before
    edges[0]["component"]["selectedRelationships"] = ["failure"]
    assert module.summarize("group", processors(), edges)["definition_sha256"] != before["definition_sha256"]
    with pytest.raises(ValueError, match="connections"):
        module.summarize("group", processors(), edges[:3])
