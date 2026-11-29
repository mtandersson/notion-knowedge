#!/usr/bin/env python3
"""Collect complete fictional-corpus evidence; judgments stay in this harness."""
import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess

ROOT = Path(__file__).resolve().parent.parent


def module(name, filename):
    spec = importlib.util.spec_from_file_location(name, ROOT / "scripts" / filename)
    result = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


harness = module("quality_harness", "retrieval-eval.py")
coverage = module("quality_coverage", "lexical-coverage.py")
exact_gate = module("quality_exact", "exact-identifier-gate.py")


def digest(path):
    result = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            result.update(block)
    return result.hexdigest()


def write(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def cohorts(report):
    return {mode: {
        field: {key: harness.macro_metrics([
            row["metrics"] for row in report["results"]
            if row["mode"] == mode and row[field] == key
        ]) for key in sorted({row[field] for row in report["results"] if row["mode"] == mode})}
        for field in ("language", "category")
    } for mode in report["modes"]}


def policies(dataset, report):
    """Historical proposed floors for comparison, not current launch blockers."""
    grouped = cohorts(report)
    checks = {}
    for mode in ("fts", "hybrid"):
        metrics = report["summary"][mode]["metrics"]
        checks[mode] = {
            "recall_at_5": metrics["recall_at_5"] >= .95,
            "mrr": metrics["mrr"] >= .90,
            "ndcg_at_5": metrics["ndcg_at_5"] >= .90,
            "language_recall_at_5": all(v["recall_at_5"] >= .90 for v in grouped[mode]["language"].values()),
            "category_recall_at_5": all(v["recall_at_5"] >= .90 for v in grouped[mode]["category"].values()),
        }
    by_id = {q["id"]: q for q in dataset["queries"]}
    exact = {mode: all(
        any(j["grade"] == 3 and j["source_id"] in row["ranked_source_ids"][:3]
            for j in by_id[row["query_id"]]["relevant"])
        for row in report["results"]
        if row["mode"] == mode and row["category"] == "exact_name"
    ) for mode in ("fts", "hybrid")}
    hybrid = report["summary"]["hybrid"]["metrics"]
    g1 = {name: hybrid[name] >= .80 for name in ("recall_at_5", "mrr", "ndcg_at_5")}
    g1["exact_name_top3"] = exact["fts"] and exact["hybrid"]
    return {
        "g1": {"checks": g1, "passed": all(g1.values())},
        "cutover_offline": {"checks": checks, "exact_name_top3": exact,
                            "passed": all(all(c.values()) for c in checks.values()) and all(exact.values())},
        "live_pilot_and_cutover": "unmeasured; offline results cannot establish acceptance",
    }


def availability_split(dataset, report, candidates=None):
    """Classify each judged source missing from top 5 as ordered too low or absent.

    A missing source is `ordered_low` when it appears later in the same ranked
    list (or, for FTS, in the top-100 candidate diagnostic); otherwise it is
    `absent` within the inspected depth. Offline accounting only: nothing here
    reaches runtime ranking.
    """
    by_id = {q["id"]: q for q in dataset["queries"]}
    deeper = {}
    if candidates is not None:
        deeper = {row["query_id"]: row["ranked_source_ids"]
                  for row in candidates["results"] if row["mode"] == "fts"}
    split = {}
    for row in report["results"]:
        mode, query = row["mode"], by_id[row["query_id"]]
        ranked = row["ranked_source_ids"]
        if mode == "fts" and deeper:
            if row["query_id"] not in deeper:
                raise ValueError("candidate diagnostic is missing a measured query")
            inspected = deeper[row["query_id"]]
        else:
            inspected = ranked
        for judged in query["relevant"]:
            if judged["source_id"] in ranked[:5]:
                continue
            kind = "ordered_low" if judged["source_id"] in inspected else "absent"
            bucket = split.setdefault(mode, {}).setdefault(row["category"], {"ordered_low": 0, "absent": 0, "missing": []})
            bucket[kind] += 1
            bucket["missing"].append({"query_id": row["query_id"], "source_id": judged["source_id"],
                                      "grade": judged["grade"], "kind": kind})
    return {"inspected_depth": {"vector": 10, "hybrid": 10, "fts": 100 if deeper else 10},
            "split": split}


def preserve_adapter(state, destination):
    destination.mkdir()
    for pattern in ("manifest.json", "snapshot.json", "input-*.json", "adapter-*.json"):
        for path in state.glob(pattern):
            shutil.copyfile(path, destination / path.name)


def measure(binary, assets, bundle_info, output, expansion=True):
    if expansion:
        if os.environ.get("NK_LEXICAL_EXPANSION") != "true":
            raise ValueError("explicit lexical enablement required")
        bundle = Path(os.environ["NK_LEXICAL_ASSET_BUNDLE"])
        if digest(bundle) != os.environ["NK_LEXICAL_ASSET_SHA256"]:
            raise ValueError("configured lexical digest differs")
    elif any(os.environ.get(name) for name in ("NK_LEXICAL_EXPANSION", "NK_LEXICAL_ASSET_BUNDLE", "NK_LEXICAL_ASSET_SHA256")):
        raise ValueError("expansion-off measurement must not inherit lexical settings")
    output.mkdir(parents=True, exist_ok=False)
    write(output / "run-state.json", {"complete": False})
    provenance = {
        "source_revision": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
        "compiler": subprocess.check_output(["rustc", "--version", "--verbose"], text=True).strip(),
        "build_profile": "release", "graph": "OFF", "quality_top_k": 10,
        "lexical_expansion": "ON" if expansion else "OFF",
        "binary_sha256": digest(binary), "lock_sha256": digest(ROOT / "Cargo.lock"),
        "bundle": json.loads(bundle_info.read_text(encoding="utf-8")) if expansion else None,
        "model_assets": [{"file": name, "sha256": digest(assets / name)} for name in ("config.json", "tokenizer.json", "model.safetensors")],
        "datasets": {}, "repeats": {},
    }
    verdicts = {}
    for corpus in ("personal", "exact"):
        filename = "personal-knowledge-v1.json" if corpus == "personal" else "exact-identifiers-v1.json"
        source = ROOT / "eval/retrieval" / filename
        dataset, _ = harness.load_dataset(source)
        shutil.copyfile(source, output / filename)
        provenance["datasets"][corpus] = digest(source)
        state = output / f"{corpus}-state"
        command = [str(binary), str(assets), str(state)]
        reports = []
        for repeat in (1, 2):
            report = harness.evaluate(dataset, command, ["vector", "fts", "hybrid"], 10, 3600)
            path = output / f"{corpus}-ranking-{repeat}.json"
            write(path, report)
            preserve_adapter(state, output / f"{corpus}-adapter-{repeat}")
            reports.append(report)
        first, second = [output / f"{corpus}-ranking-{repeat}.json" for repeat in (1, 2)]
        if first.read_bytes() != second.read_bytes():
            raise ValueError("complete ranking reports changed on repeat")
        identities = {}
        for mode in ("vector", "fts", "hybrid"):
            name = f"adapter-{mode}.json"
            a, b = [output / f"{corpus}-adapter-{repeat}" / name for repeat in (1, 2)]
            if a.exists() != b.exists():
                raise ValueError("adapter evidence present in only one repeat")
            if not a.exists():
                # The disabled path writes no native evidence file; its
                # determinism is the byte-identical ranking report above.
                if expansion:
                    raise ValueError("enabled measurement must retain adapter evidence")
                identities[mode] = None
                continue
            if a.read_bytes() != b.read_bytes():
                raise ValueError("complete adapter evidence changed on repeat")
            identities[mode] = digest(a)
        provenance["repeats"][corpus] = {"ranking_sha256": digest(first), "byte_identical": True,
                                           "adapter_sha256": identities}
        write(output / f"{corpus}-cohorts.json", cohorts(reports[0]))
        verdicts[corpus] = policies(dataset, reports[0])
        if corpus == "exact":
            write(output / "exact-regression-gate.json", exact_gate.evaluate_gate(dataset, reports[0]))
        candidates = harness.evaluate(dataset, command, ["fts"], 100, 3600)
        write(output / f"{corpus}-candidates.json", candidates)
        diagnostic = coverage.analyze(dataset, candidates)
        diagnostic["execution_scope"] = "Complete tiny-corpus candidate list for the bounded installed plan; not complete linguistic coverage."
        write(output / f"{corpus}-coverage.json", diagnostic)
        write(output / f"{corpus}-availability.json", availability_split(dataset, reports[0], candidates))
        baseline = ROOT / "eval/retrieval/results" / f"lexical-coverage-2026-10-20-{corpus}-analysis.json"
        shutil.copyfile(baseline, output / f"{corpus}-baseline-coverage.json")
        write(output / f"{corpus}-coverage-comparison.json", {
            "baseline_sha256": digest(baseline),
            "baseline": json.loads(baseline.read_text(encoding="utf-8"))["overall"],
            "measured": diagnostic["overall"],
            "lexical_expansion": "ON" if expansion else "OFF",
            "interpretation": "Candidate availability diagnostic, not relevance or policy acceptance.",
        })
    write(output / "quality-policies.json", verdicts)
    write(output / "provenance.json", provenance)
    write(output / "run-state.json", {"complete": True, "quality_passed": all(
        v["g1"]["passed"] and v["cutover_offline"]["passed"] for v in verdicts.values())})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("binary", "assets", "output"):
        parser.add_argument(f"--{name}", required=True, type=Path)
    parser.add_argument("--bundle-info", type=Path)
    parser.add_argument("--expansion", choices=("on", "off"), default="on")
    args = parser.parse_args()
    expansion = args.expansion == "on"
    if expansion and args.bundle_info is None:
        parser.error("--bundle-info is required with --expansion on")
    measure(args.binary.resolve(), args.assets.resolve(),
            args.bundle_info.resolve() if expansion else None, args.output.resolve(), expansion)


if __name__ == "__main__":
    main()
