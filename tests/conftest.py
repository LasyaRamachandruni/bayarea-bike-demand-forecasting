import os
from pathlib import Path

import pytest

from bikedemand import cli
from bikedemand.config import paths


@pytest.fixture(scope="session")
def demo(tmp_path_factory) -> dict:
    """The whole pipeline once, on 5 synthetic months: 3 to train, 1 to test, 1 for history."""
    home = tmp_path_factory.mktemp("home")
    results = tmp_path_factory.mktemp("results")
    os.environ["BIKEDEMAND_HOME"] = str(home)
    cli.main(["--home", str(home), "demo", "--months", "5", "--last", "1", "--train-months", "3", "--results", str(results)])
    return {"home": Path(home), "paths": paths(home), "results": Path(results)}
