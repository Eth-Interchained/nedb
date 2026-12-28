# SPDX-FileCopyrightText: 2026 INTERCHAINED LLC
# SPDX-License-Identifier: MIT
"""Build a candidate-vs-baseline matrix from matched compare.py reports.

Give each pair in baseline/candidate order using --pair. Use SQLite from
the same trial as a runner control. Normalized speedup is the ratio of
NEDB/SQLite throughputs, or of SQLite/NEDB latencies, after vs before.
For each phase the summary is the median of paired ratios, computed only
when all selected pairs have valid evidence and the same workload.
"""
from __future__ import annotations

import argparse
import json
import statistics
import sys
from pathlib import Path


PHASE_FIELDS = ("ops_per_s", "p50_us", "p95_us", "p99_us")
CONFIG_FIELDS = (
    "runner", "orders", "ops", "batch", "rows", "refund_wave",
    "legacy_refund_warmup", "nedb_flush_contract", "nedb_dag_v3", "nedb_hydration", "nedb_flush_ms",
)
DEFAULTS = {"legacy_refund_warmup": True}


def settings(report):
    return {
        key: report["meta"].get(key, DEFAULTS.get(key))
        for key in CONFIG_FIELDS
    }


def paired_changes(baseline, candidate, profile, phase, field):
    legs = [
        report["results"].get(profile, {}).get(engine, {})
        for report in (baseline, candidate) for engine in ("nedb", "sqlite")
    ]
    if any(leg.get("status") != "ok" for leg in legs):
        return None
    values = [leg["phases"].get(phase, {}).get(field) for leg in legs]
    if any(value is None or value <= 0 for value in values):
        return None
    before, sqlite_before, after, sqlite_after = values
    if field == "ops_per_s":
        raw, control = after / before, sqlite_after / sqlite_before
    else:
        raw, control = before / after, sqlite_before / sqlite_after
    return {
        "baseline_nedb": before, "candidate_nedb": after,
        "baseline_sqlite": sqlite_before, "candidate_sqlite": sqlite_after,
        "raw_improvement": raw, "normalized_improvement": raw / control,
    }


def build_matrix(pairs):
    reference, _ = pairs[0]
    matching = settings(reference)
    if any(settings(report) != matching for pair in pairs for report in pair):
        raise ValueError("paired comparisons require identical benchmark workload and runner settings")
    out = {}
    for profile, legs in reference["results"].items():
        phases = legs.get("nedb", {}).get("phases", {})
        out[profile] = {}
        for phase, metrics in phases.items():
            fields = out[profile][phase] = {}
            for field in PHASE_FIELDS:
                if field not in metrics:
                    continue
                evidence = [paired_changes(b, c, profile, phase, field) for b, c in pairs]
                if not all(entry is not None for entry in evidence):
                    fields[field] = {"verdict": "INVALID", "paired_trials": evidence}
                    continue
                fields[field] = {
                    "verdict": "PASS",
                    "median": {key: statistics.median(trial[key] for trial in evidence)
                               for key in evidence[0]},
                    "paired_trials": evidence,
                }
    return out


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pair", required=True, action="append", nargs=2, type=Path,
                        metavar=("BASELINE_JSON", "CANDIDATE_JSON"))
    args = parser.parse_args(argv)
    try:
        pairs = [tuple(json.loads(path.read_text()) for path in pair) for pair in args.pair]
        results = build_matrix(pairs)
    except (OSError, KeyError, ValueError) as exc:
        print(json.dumps({"verdict": "INVALID", "reason": str(exc)}))
        return 2
    print(json.dumps(results, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
