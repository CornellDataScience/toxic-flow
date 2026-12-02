"""Repo-wide pytest options.

Tests that read the recordings under data/raw/ carry the `realdata` marker. They are skipped
unless `--realdata` is given, so a plain `pytest` is fast and needs no data:

    pytest              # unit tests only
    pytest --realdata   # plus every test that replays data/raw/ (several minutes)
"""

import pytest


def pytest_addoption(parser):
    parser.addoption("--realdata", action="store_true", default=False,
                     help="also run tests that read the recordings under data/raw/")


def pytest_configure(config):
    config.addinivalue_line("markers", "realdata: reads data/raw/; skipped unless --realdata is given")


def pytest_collection_modifyitems(config, items):
    if config.getoption("--realdata"):
        return
    skip = pytest.mark.skip(reason="reads data/raw/; pass --realdata to run")
    for item in items:
        if "realdata" in item.keywords:
            item.add_marker(skip)
