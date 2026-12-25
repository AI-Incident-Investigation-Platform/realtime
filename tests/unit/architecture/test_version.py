import json
import logging
import tomllib
from pathlib import Path

import pytest

from src.core.config import cfg
from src.core.observability import JsonFormatter
from src.main import app


@pytest.mark.case(id="RELEASE-001")
def test_release_version() -> None:
    root = Path(__file__).resolve().parents[3]
    with (root / "pyproject.toml").open("rb") as source:
        version = tomllib.load(source)["project"]["version"]
    assert cfg.service.version == version
    assert app.openapi()["info"]["version"] == version
    record = logging.LogRecord("test", logging.INFO, __file__, 1, "test", (), None)
    assert json.loads(JsonFormatter().format(record))["service_version"] == version
