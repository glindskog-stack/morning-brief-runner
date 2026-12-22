"""Minimal stand-in for scripts/universe_workbook.py, used only by the public backup runner.

The overnight brief needs four helpers from the full workbook module. The backup repo ships these instead, so the
workbook code, the coverage sheet and the company list never leave the private repo. The brief reads the covered
company ids from data/ecosystem/covered_uids.txt rather than from the CSV files named below.
"""
import csv
import os
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parent.parent
UNIVERSE_CSV = ROOT / "data" / "universe_workbook" / "universe.csv"      # not shipped; the brief does not need it
COVERAGE_CSV = ROOT / "data" / "universe_workbook" / "coverage.csv"      # not shipped


def load_env():
    """Environment with pasted-secret slips removed: spaces, quotes, a pasted "NAME=" prefix, a missing https://."""
    env = dict(os.environ)
    for k in ("SUPABASE_URL", "SUPABASE_SECRET_KEY", "ANTHROPIC_API_KEY"):
        v = env.get(k, "").strip().strip("\"'").strip()
        if v.startswith(k + "="):
            v = v[len(k) + 1:].strip().strip("\"'").strip()
        if k == "SUPABASE_URL" and v and not v.startswith("http"):
            v = "https://" + v
        if v:
            env[k] = v.rstrip("/") if k == "SUPABASE_URL" else v
            os.environ[k] = env[k]          # the Anthropic client reads the key straight from the environment
    return env


def fetch_all(env, table, select):
    h = {"apikey": env["SUPABASE_SECRET_KEY"], "Authorization": "Bearer " + env["SUPABASE_SECRET_KEY"]}
    rows, off = [], 0
    while True:
        r = requests.get(f"{env['SUPABASE_URL']}/rest/v1/{table}?select={select}",
                         headers={**h, "Range": f"{off}-{off + 999}"}, timeout=60)
        r.raise_for_status()
        page = r.json()
        rows += page
        if len(page) < 1000:
            return rows
        off += 1000


def read_csv(path):
    if not path.exists():
        return []
    with open(path, encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))
