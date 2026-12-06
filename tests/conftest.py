"""Shared test session cleanup."""

from __future__ import annotations

import shutil
from pathlib import Path

import pytest

ARTIFACT_DIR = Path(__file__).resolve().parent / ".artifacts"


@pytest.fixture(scope="session", autouse=True)
def cleanup_test_artifacts():
    shutil.rmtree(ARTIFACT_DIR, ignore_errors=True)
    yield
    shutil.rmtree(ARTIFACT_DIR, ignore_errors=True)
