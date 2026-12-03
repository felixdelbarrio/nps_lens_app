"""Run the Apps Script newsletter contracts in Node without Google services."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest


def test_newsletter_engagement_runtime() -> None:
    node = shutil.which("node")
    if node is None:
        pytest.skip("Node.js is required for Apps Script runtime contract tests")
    script = Path(__file__).with_name("webapp_newsletter_engagement.test.cjs")
    result = subprocess.run(  # noqa: S603
        [node, "--test", str(script)],
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr
