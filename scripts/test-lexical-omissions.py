#!/usr/bin/env python3
"""Synthetic tests of the offline omission classifier; no search backend."""
import importlib.util
from pathlib import Path
import unittest

SPEC = importlib.util.spec_from_file_location(
    "lexical_omissions", Path(__file__).resolve().parent / "lexical-omissions.py")
omissions = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(omissions)


def planning(examined=2, matched=1, unmatched=1, ambiguous=0, budget=0, zero=0):
    return {"examined_positions": examined, "matched_units": matched,
            "position_limit": False, "unit_limit": False, "phrase_limit": False,
            "omissions": {"unmatched_surface_positions": unmatched,
                          "ambiguous_units": ambiguous, "budget_skipped_positions": budget,
                          "zero_fts_hit_units": zero}}


class Classify(unittest.TestCase):
    def test_missing_judged_chunks_carry_planner_reasons_and_no_text(self):
        dataset = {"queries": [
            {"id": "q1", "language": "sv", "text": "secret words",
             "relevant": [{"source_id": "a", "grade": 3}, {"source_id": "b", "grade": 1}]},
            {"id": "q2", "language": "en", "text": "other secret",
             "relevant": [{"source_id": "c", "grade": 2}]},
        ]}
        adapter = {"mode": "fts", "results": [
            {"query_id": "q1", "ranked_source_ids": ["a"],
             "lexical_planning": planning(matched=2, ambiguous=1, zero=1)},
            {"query_id": "q2", "ranked_source_ids": [], "lexical_planning": None},
        ]}
        report = omissions.classify(dataset, adapter)
        self.assertEqual(
            [(m["query_id"], m["source_id"], m["reasons"]) for m in report["missing_judged"]],
            [("q1", "b", ["unmatched_surface", "matched_but_ambiguous", "matched_zero_fts_hits"]),
             ("q2", "c", ["no_lexical_planning"])])
        self.assertNotIn("secret", repr(report))

    def test_hits_beyond_zero_hit_units_point_at_ranking_not_planning(self):
        self.assertEqual(omissions.reasons(planning(unmatched=0)),
                         ["phrase_hits_did_not_rank_chunk"])
        self.assertEqual(omissions.reasons(planning(examined=0, matched=0, unmatched=0)),
                         ["expansion_bypassed"])
        self.assertIn("skipped_by_budget", omissions.reasons(planning(budget=3)))
        overlong = planning(examined=0, matched=0, unmatched=0)
        overlong["position_limit"] = True
        self.assertEqual(omissions.reasons(overlong), ["skipped_by_budget"])


if __name__ == "__main__":
    unittest.main()
