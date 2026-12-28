# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""The five Lakeflow job files are valid before they are deployed (CD: databricks bundle deploy)."""
import glob
import os

import pytest
import yaml

JOB_FILES = sorted(glob.glob(os.path.join(os.path.dirname(__file__), "..", "..", "jobs", "*.yml")))
EXPECTED = {"landing_load", "stage_load", "bronze_load", "silver_load", "gold_load"}


def load(path):
    with open(path, encoding="utf-8") as f:
        doc = yaml.safe_load(f)
    (name, job), = doc["resources"]["jobs"].items()
    return name, job


def test_all_five_jobs_exist():
    assert {load(p)[0] for p in JOB_FILES} == EXPECTED


@pytest.mark.parametrize("path", JOB_FILES, ids=os.path.basename)
def test_job_settings(path, repo_root):
    name, job = load(path)
    assert job["name"] == name
    assert job["max_concurrent_runs"] == 1 and job["queue"]["enabled"] is True
    assert job["schedule"]["timezone_id"] == "America/Chicago"
    assert job["git_source"]["git_url"].endswith("/retail-insights-data-platform")
    assert job["git_source"]["git_branch"] in ("dev", "main")
    assert any(r["metric"] == "RUN_DURATION_SECONDS" for r in job["health"]["rules"])
    assert "email_notifications" not in job          # emails are personal: set in databricks.yml variables / the UI
    keys = {t["task_key"] for t in job["tasks"]}
    for t in job["tasks"]:
        for d in t.get("depends_on", []):
            assert d["task_key"] in keys, f"{name}.{t['task_key']} depends on unknown task {d['task_key']}"
        assert t.get("max_retries") == 0 and t.get("disable_auto_optimization") is True, t["task_key"]
        nb = t["notebook_task"]["notebook_path"]
        assert os.path.exists(os.path.join(repo_root, nb + ".py")), f"{name}.{t['task_key']}: {nb}.py not found"


def test_parents_run_before_children():
    _, job = load([p for p in JOB_FILES if p.endswith("stage_load.yml")][0])
    deps = {t["task_key"]: {d["task_key"] for d in t.get("depends_on", [])} for t in job["tasks"]}
    assert "stage_customers" in deps["stage_orders"] and "stage_orders" in deps["stage_order_items"]


def test_bundle_deploys_all_jobs_from_main(repo_root):
    with open(os.path.join(repo_root, "databricks.yml"), encoding="utf-8") as f:
        bundle = yaml.safe_load(f)
    assert "jobs/*.yml" in bundle["include"]
    assert bundle["variables"]["git_branch"]["default"] == "main"
    prod = bundle["targets"]["prod"]
    assert prod["default"] is True and prod["mode"] == "production"
    jobs = prod["resources"]["jobs"]
    assert set(jobs) == EXPECTED
    for name, job in jobs.items():
        assert job["git_source"]["git_branch"] == "${var.git_branch}", name
        assert job["email_notifications"]["on_failure"] == ["${var.notification_email}"], name
        assert "@" not in str(job), f"{name}: no literal email address in the bundle"
