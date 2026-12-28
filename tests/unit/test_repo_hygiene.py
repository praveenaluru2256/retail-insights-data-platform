# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""Repository rules: no credentials committed, ownership notice on every source file."""
import re
import subprocess

import pytest

SECRET_PATTERNS = {
    "AWS access key": re.compile(r"AKIA[0-9A-Z]{16}"),
    "AWS secret key": re.compile(r"(?i)aws_secret_access_key\s*[:=]\s*['\"]?[A-Za-z0-9/+]{40}"),
    "Databricks token": re.compile(r"dapi[0-9a-f]{32}"),
    "GitHub token": re.compile(r"gh[pousr]_[A-Za-z0-9]{36}"),
    "Private key": re.compile(r"-----BEGIN (RSA |EC |OPENSSH )?PRIVATE KEY-----"),
}


def tracked(repo_root, *patterns):
    out = subprocess.run(["git", "ls-files", *patterns], cwd=repo_root, capture_output=True, text=True)
    if out.returncode != 0:
        pytest.skip("not a git checkout")
    return [p for p in out.stdout.splitlines() if p]


def test_no_credentials_committed(repo_root):
    hits = []
    for path in tracked(repo_root):
        if path.endswith((".pbix", ".png", ".docx", ".pdf", ".parquet", ".zip")):
            continue
        with open(f"{repo_root}/{path}", encoding="utf-8", errors="ignore") as f:
            text = f.read()
        hits += [f"{path}: {name}" for name, rx in SECRET_PATTERNS.items() if rx.search(text)]
    assert not hits, "possible credentials committed:\n" + "\n".join(hits)


def test_copyright_notice_on_source_files(repo_root):
    missing = []
    for path in tracked(repo_root, "*.py", "*.sql", "*.yml"):
        with open(f"{repo_root}/{path}", encoding="utf-8") as f:
            head = f.read()
        if "Praveen Aluru" not in head:
            missing.append(path)
    assert not missing, "files without the copyright notice:\n" + "\n".join(missing)
