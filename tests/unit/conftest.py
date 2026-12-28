# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""Shared fixtures for the unit tests (run by CI: .github/workflows/ci.yml).

The tests run outside Databricks: pure-Python tests need nothing, Spark tests use a local SparkSession
(pyspark, no Delta) and are skipped when Java / pyspark are not available."""
import os
import shutil
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "src"))
sys.path.insert(0, ROOT)


@pytest.fixture(scope="session")
def repo_root():
    return ROOT


@pytest.fixture(scope="session")
def spark():
    pyspark = pytest.importorskip("pyspark")
    if not shutil.which("java"):
        pytest.skip("Java is not installed - Spark tests skipped")
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[1]").appName("retail-insights-unit-tests")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()
    del pyspark
