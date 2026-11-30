#!/usr/bin/env python3
"""Independent regressions for paired denominators, emitted evidence and failures."""
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

path = Path(__file__).resolve().parents[2] / "scripts/agent-comparison.py"
spec = importlib.util.spec_from_file_location("paired", path)
paired = importlib.util.module_from_spec(spec)
spec.loader.exec_module(paired)


class ComparisonTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "go-test.jsonl"

    def events(self, rows):
        self.path.write_text("".join(json.dumps(dict(Package=paired.PACKAGE, **r))+"\n" for r in rows))
        return paired.report(self.path)

    def test_missing_and_skipped_pairs_are_not_passing(self):
        n = "TestAgentComparisonPairs/rs-01/market"
        r = self.events([dict(Test=n, Action=a) for a in ("run","skip")])
        self.assertEqual((r["status"],r["failed"],r["not_run"],r["planned_arms"],r["measured_arms"]), ("FAIL",1,71,96,0))

    def test_risk_false_rejection_survives_red_go_case_and_fragmentation(self):
        _,samples,*_ = paired.protocol()
        s=samples["rs-01"]
        risk=dict(id=s["id"],event=s["event_id"],split=s["split"],fixture_sha256=s["fixture_sha256"],policy=paired.POLICY,
                  results=dict(paired.RISK,funded_sale="INSUFFICIENT_ASSET",above_holdings="ALLOW"))
        line="    comparison_protocol_test.go:100: comparison_risk="+json.dumps(risk)+"\n"
        n="TestAgentComparisonRisk/rs-01"
        r=self.events([dict(Test=n,Action="run"),dict(Test=n,Action="output",Output=line[:80]),
                       dict(Test=n,Action="output",Output=line[80:]),dict(Test=n,Action="fail")])
        self.assertEqual((r["risk_controls"]["dev"]["false_rejections"],r["risk_controls"]["dev"]["blocked"]),(1,1))
        self.assertEqual(r["validated_controls"],0)
        slot=next(c for c in r["cases"] if c["test"]==n)
        self.assertEqual(slot["observed"]["risk"]["lines"],[2,3])

    def test_missing_control_has_no_invented_denominator(self):
        _,samples,*_=paired.protocol()
        s=samples["rs-01"]
        r=dict(id=s["id"],event=s["event_id"],split=s["split"],fixture_sha256=s["fixture_sha256"],policy=paired.POLICY,
               results={"above_holdings":"INSUFFICIENT_ASSET"})
        n="TestAgentComparisonRisk/rs-01"
        result=self.events([dict(Test=n,Action="run"),dict(Test=n,Action="output",Output="    comparison_protocol_test.go:1: comparison_risk="+json.dumps(r)+"\n"),dict(Test=n,Action="fail")])
        self.assertEqual((result["risk_controls"]["dev"]["invalid"],result["risk_controls"]["dev"]["legal"]),(1,0))

    def test_unplanned_sample_is_visible(self):
        r=self.events([dict(Test="TestAgentComparisonPairs/rs-25/market",Action="run")])
        self.assertEqual((r["not_run"],len(r["errors"])),(72,1))

    def test_source_difference_rejects_pair(self):
        a=dict(input_sha256="s",scope_sha256="scope",decision_contract="contract",model="m",
               response_format="json",risk_policy="r",rates={},budget={},order=1,observation_sha256={"bars":"a"})
        with self.assertRaisesRegex(ValueError,"unequal observation"):
            paired.check_pair(a,a|{"order":2,"observation_sha256":{"bars":"b"}})

    def test_first_structure_is_distinct_from_numeric_validation(self):
        c={"scenario":"ordinary","fault":"unsupported_unit"}
        a={"status":"FAILED","reason":"UNSUPPORTED_NUMERIC_CLAIM","nodes":{"single":{
            "first_schema_ok":True,"repaired_schema_ok":False,"decision_attempts":1,"numeric_claims":1,
            "supported_numeric_claims":0,"references":0,"verified_references":0}}}
        paired.check_expected(a,{"expected":{"article_ids":[]}},c,"market","single")
        a["nodes"]["single"]["supported_numeric_claims"]=1
        with self.assertRaisesRegex(ValueError,"scoring mismatch"):
            paired.check_expected(a,{"expected":{"article_ids":[]}},c,"market","single")

    def test_nearest_rank_and_empty_stratum(self):
        self.assertEqual(paired.latency([]),{"n":0,"p50":None,"p90":None})
        self.assertEqual(paired.latency(list(range(10,0,-1))),{"n":10,"p50":5,"p90":9})


if __name__=="__main__":
    unittest.main()
