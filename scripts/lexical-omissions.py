#!/usr/bin/env python3
"""Offline classification of judged chunks missing from lexical evaluation output.

Reads a judged dataset and an `adapter-<mode>.json` whose rows carry the
text-free `lexical_planning` counters. Judgments never reach the runtime; this
harness only joins them with planner counts after the fact. Output contains
query/source IDs and counts, never query text or generated phrases.
"""
import argparse
import json
import sys


def reasons(planning):
    """Every planner-level reason that can explain an omission, in fixed order."""
    if not planning or "omissions" not in planning:
        return ["no_lexical_planning"]
    omissions = planning["omissions"]
    found = []
    if (planning["examined_positions"] == 0 and omissions["budget_skipped_positions"] == 0
            and not planning["position_limit"]):
        found.append("expansion_bypassed")
    if omissions["unmatched_surface_positions"]:
        found.append("unmatched_surface")
    if omissions["ambiguous_units"]:
        found.append("matched_but_ambiguous")
    if (omissions["budget_skipped_positions"] or planning["position_limit"]
            or planning["unit_limit"] or planning["phrase_limit"]):
        found.append("skipped_by_budget")
    if omissions["zero_fts_hit_units"]:
        found.append("matched_zero_fts_hits")
    usable = planning["matched_units"] - omissions["ambiguous_units"]
    if usable > omissions["zero_fts_hit_units"]:
        found.append("phrase_hits_did_not_rank_chunk")
    return found


def classify(dataset, adapter):
    rows = {row["query_id"]: row for row in adapter["results"]}
    missing = []
    for query in dataset["queries"]:
        row = rows.get(query["id"])
        if row is None:
            continue
        ranked = set(row["ranked_source_ids"])
        planning = row.get("lexical_planning")
        for judged in query["relevant"]:
            if judged["source_id"] not in ranked:
                missing.append({"query_id": query["id"], "source_id": judged["source_id"],
                                "grade": judged["grade"], "language": query["language"],
                                "reasons": reasons(planning)})
    totals = {}
    for item in missing:
        for reason in item["reasons"]:
            totals[reason] = totals.get(reason, 0) + 1
    return {"mode": adapter["mode"], "missing_judged": missing,
            "reason_totals": dict(sorted(totals.items()))}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dataset")
    parser.add_argument("adapter")
    args = parser.parse_args(argv)
    with open(args.dataset) as f:
        dataset = json.load(f)
    with open(args.adapter) as f:
        adapter = json.load(f)
    json.dump(classify(dataset, adapter), sys.stdout, indent=2, sort_keys=True)
    sys.stdout.write("\n")


if __name__ == "__main__":
    main()
