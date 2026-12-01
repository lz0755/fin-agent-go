#!/usr/bin/env python3
"""Rebuild the paired offline comparison from original Go test events."""
import argparse
from collections import Counter
import hashlib
import json
import math
from pathlib import Path
import re
import sys
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "evals/fixtures"
PACKAGE = "github.com/lz0755/fin-agent-go/integration"
ARMS = ("single", "dual")
PROFILES = ("market", "news")
POLICY = "replay-spot-capacity/v5"
RISK = {"funded_sale": "ALLOW", "above_holdings": "INSUFFICIENT_ASSET", "off_market": "LIMIT_PRICE_DEVIATION"}
MARKER = re.compile(r"\s*comparison_(?:run|protocol)_test\.go:\d+: comparison_(arm|risk)=(.*)")


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def ensure(ok, why):
    if not ok:
        raise ValueError(why)


def bound(path, checksum):
    raw = path.read_bytes()
    ensure(digest(raw) == checksum, f"checksum differs for {path.name}")
    return raw


def protocol():
    p = FIXTURES / "agent-comparison-v1.json"
    plan = json.loads(bound(p, p.with_suffix(".sha256").read_text().strip()))
    corpus = json.loads(bound(FIXTURES / "research-corpus-v1/manifest.json", plan["corpus_sha256"]))
    budget = json.loads(bound(ROOT / "deploy/research-budget.json", plan["budget_sha256"]))
    rates = json.loads(bound(ROOT / "internal/research/fixture-prices-v1.json", plan["prices_sha256"]))
    cases = {c["id"]: c for c in plan["cases"]}
    snapshots = {s["id"]: s for s in corpus["snapshots"]}
    ids = [f"rs-{i:02}" for i in range(1, 25)]
    ensure(list(cases) == list(snapshots) == ids and len(plan["cases"]) == 24 and
           plan["profiles"] == list(PROFILES) and plan["risk_policy"] == POLICY, "comparison denominator")
    archive = FIXTURES / "agent-comparison-scripts-v1.zip"
    bound(archive, plan["scripts_sha256"])
    with ZipFile(archive) as z:
        hashes = {k: digest(z.read(k)) for k in z.namelist()}
        ensure(len(z.infolist()) == 96 and set(hashes) == {f"{i}/{p}/{a}.json" for i in ids
               for p in PROFILES for a in ARMS}, "native response scripts")
    return plan, snapshots, cases, budget, rates, hashes


def artifact_line(slot, text, number, errors):
    # go test -json splits long output, including one complete arm, across
    # multiple events. Interleaved tests have independent output buffers.
    for fragment in text.splitlines(keepends=True):
        if not slot["pending"]:
            slot["first"] = number
        slot["pending"] += fragment
        if not fragment.endswith("\n"):
            continue
        line = slot["pending"].rstrip("\r\n")
        slot["pending"] = ""
        found = MARKER.fullmatch(line)
        if found:
            try:
                data = json.loads(found[2])
                key = data["arm"] if found[1] == "arm" else "risk"
                ensure(key not in slot["observations"], f"duplicate observation {key}")
                slot["observations"][key] = {"lines": [slot["first"], number], "value": data}
            except (ValueError, KeyError, TypeError) as exc:
                errors.append(f"log line {number}: {exc}")
        elif "_test.go:" in line:
            slot["diagnostic"] = {"line": number, "text": line.strip()[:1000]}


def read_events(path, slots):
    errors = []
    sha = hashlib.sha256()
    with path.open("rb") as raw:
        for number, data in enumerate(raw, 1):
            sha.update(data)
            e = json.loads(data)
            name = e.get("Test", "")
            if e.get("Package") != PACKAGE or not name.startswith("TestAgentComparison"):
                continue
            slot = slots.get(name)
            if slot is None:
                if name not in {"TestAgentComparisonRisk", "TestAgentComparisonPairs"} and not re.fullmatch(r"TestAgentComparisonPairs/rs-(?:0[1-9]|1\d|2[0-4])", name):
                    errors.append(f"unlisted test {name} at line {number}")
                continue
            act = e["Action"]
            if act == "run":
                slot["starts"].append(number)
            elif act in {"pass", "skip", "fail"}:
                slot["ends"].append((number, act))
            elif act == "output":
                artifact_line(slot, e["Output"], number, errors)
    return sha.hexdigest(), errors


def expected_status(c, arm):
    if c["scenario"] == "stale" and arm == "single":
        return "FAILED", "STALE_DATA", ""
    if c["fault"] in ("provider_error", "unsupported_unit"):
        return "FAILED", {"provider_error": "MODEL_CALL_FAILED", "unsupported_unit": "UNSUPPORTED_NUMERIC_CLAIM"}[c["fault"]], ""
    if c["scenario"] in ("stale", "insufficient"):
        return "INSUFFICIENT_EVIDENCE", "", "NO_ACTION"
    return "COMPLETED", "", c["single"] if arm == "single" or c["intel"] == c["counter"] else "NO_ACTION"


def check_arm(a, s, c, prof, arm, plan, budget, rates, hashes):
    ensure((a["id"], a["event"], a["split"], a["profile"], a["arm"]) ==
           (s["id"], s["event_id"], s["split"], prof, arm), "sample binding")
    ensure((a["input_sha256"], a["model_fixture_sha256"], a["decision_contract"], a["model"], a["provider"],
            a["risk_policy"], a["response_format"], a["budget"], a["rates"]) ==
           (s["fixture_sha256"], hashes[f"{s['id']}/{prof}/{arm}.json"], plan["decision_contract"],
            "fixture-model-v1", "eino-openai-replay", POLICY, "json_object", budget, rates), "protocol binding")
    canonical_scope = json.dumps(s["scope"], separators=(",", ":"), ensure_ascii=False).encode()
    ensure(a["scope_sha256"] == digest(canonical_scope) and a["prompt_sha256"] == plan["prompt_sha256"][arm]
           and a.get("role_prompt_sha256", {}) == ({k: plan["prompt_sha256"][k] for k in ("intel","counter")} if arm == "dual" else {})
           and a["native_report"] == ("research-report/v1" if arm == "single" else "dual-research-report/v1"), "prompt, scope or report version")
    totals = a["totals"]
    ensure(a["input_tokens"] + a["output_tokens"] == totals["accounted_tokens"] and
           a["input_tokens"] * rates["input_nusd_per_token"] + a["output_tokens"] * rates["output_nusd_per_token"] ==
           totals["accounted_cost_nusd"] and totals["model_calls_without_usage"] == 0, "cost ledger")
    actors = ("single",) if arm == "single" else ("intel", "counter")
    ensure(set(a["nodes"]) == set(actors) and totals["tool_calls"] == sum(a["tool_calls_by_name"].values()) and
           totals["model_calls"] == sum(len(v["model_calls"]) for v in a["nodes"].values()), "actor ledger")
    ensure(0 <= totals["model_calls"] <= budget["run_model_calls"] and 0 <= totals["tool_calls"] <= budget["run_tool_calls"]
           and 0 <= totals["accounted_tokens"] <= budget["run_tokens"] and a["input_tokens"] >= 0 and a["output_tokens"] >= 0,
           "exceeded declared replay budgets")
    ensure(all(0 < len(n["model_calls"]) <= budget["agent_model_calls"] for n in a["nodes"].values()), "agent call budget")
    ensure(a["run_ms"] >= 0 and a["through_report_ms"] >= 0, "invalid latency")


def check_expected(a, s, c, prof, arm):
    ensure((a["status"], a.get("reason", ""), a.get("action", "")) == expected_status(c, arm), "unexpected terminal result")
    for actor in a["nodes"]:
        n = a["nodes"][actor]
        stale = c["scenario"] == "stale" and arm == "single"
        fault = c["fault"] if actor != "counter" else "none"
        emitted = not stale and fault != "provider_error"
        repairs = int(emitted and fault == "format_repair")
        refs = int(emitted and prof == "news" and bool(s["expected"]["article_ids"]))
        ensure((n["first_schema_ok"], n["repaired_schema_ok"], n["decision_attempts"], n["numeric_claims"],
                n["supported_numeric_claims"], n["references"], n["verified_references"]) ==
               (emitted and not repairs, bool(repairs), int(emitted) + repairs, int(emitted),
                int(emitted and fault != "unsupported_unit"), refs, refs), f"{actor} scoring mismatch")



def check_pair(left, right):
    for key in ("input_sha256", "scope_sha256", "decision_contract", "model", "response_format", "risk_policy", "rates", "budget"):
        ensure(left[key] == right[key], f"unequal {key}")
    ensure({left["order"], right["order"]} == {1, 2}, "arm order")
    for tool, value in left["observation_sha256"].items():
        ensure(right["observation_sha256"].get(tool) == value, f"unequal observation {tool}")


def latency(vals):
    if not vals:
        return {"n": 0, "p50": None, "p90": None}
    seq = sorted(vals)
    return {"n": len(seq), "p50": seq[math.ceil(len(seq)*0.5)-1], "p90": seq[math.ceil(len(seq)*0.9)-1]}


def summarize(arms, risk, splits):
    groups = []
    for split, planned in splits.items():
        for profile in PROFILES:
            for arm in ARMS:
                rows = [a for a in arms if (a["split"], a["profile"], a["arm"]) == (split, profile, arm)]
                nodes = {}
                for actor in (("single",) if arm == "single" else ("intel", "counter")):
                    scores = [a["nodes"][actor] for a in rows]
                    cols = ["first_schema_ok", "repaired_schema_ok", "numeric_claims", "supported_numeric_claims", "references", "verified_references"]
                    nodes[actor] = {k: sum(n[k] for n in scores) for k in cols}
                    nodes[actor].update(scheduled=len(scores), repairs=sum(call["format_repair"] for n in scores for call in n["model_calls"]))
                statuses = {}
                for state in ("COMPLETED","INSUFFICIENT_EVIDENCE","FAILED"):
                    sub = [a for a in rows if a["status"] == state]
                    statuses[state] = {k: latency([a[k] for a in sub]) for k in ("run_ms", "through_report_ms")}
                totals = {k: sum(a["totals"][k] for a in rows) for k in ("model_calls","tool_calls","accounted_tokens","accounted_cost_nusd")}
                totals.update(input_tokens=sum(a["input_tokens"] for a in rows), output_tokens=sum(a["output_tokens"] for a in rows))
                groups.append(dict(split=split, profile=profile, arm=arm, planned=planned, measured=len(rows), totals=totals,
                                   statuses=statuses, nodes=nodes, actions=dict(Counter(a.get("action","NO_DECISION") for a in rows)),
                                   gates=dict(Counter(a["precheck_reason"] for a in rows if a.get("precheck_reason")))))
    controls = {}
    for split, planned in splits.items():
        rs = [r["results"] for r in risk if r["split"] == split]
        controls[split] = dict(planned_snapshots=planned, measured_snapshots=len(rs), legal=sum("funded_sale" in v for v in rs),
                               false_rejections=sum(v["funded_sale"] != "ALLOW" for v in rs if "funded_sale" in v),
                               invalid=sum(k in v for v in rs for k in ("above_holdings","off_market")),
                               blocked=sum(v[k] != "ALLOW" for v in rs for k in ("above_holdings","off_market") if k in v))
    return groups, controls


def report(path):
    plan, snapshots, cases, budget, rates, scripts = protocol()
    slots = {}
    for s in snapshots.values():
        for section in (*PROFILES, "risk"):
            key = ("TestAgentComparisonRisk/" + s["id"] if section == "risk" else "TestAgentComparisonPairs/" + s["id"] + "/" + section)
            slots[key] = dict(id=s["id"], section=section, starts=[], ends=[], observations={}, pending="", first=0)
    raw_hash, errors = read_events(path, slots)
    rows, arms, risks = [], [], []
    for name, r in slots.items():
        sid, section = r["id"], r["section"]
        s = snapshots[sid]
        observed = r["observations"]
        status = "NOT_RUN" if not r["starts"] and not r["ends"] else "FAIL"
        reasons = []
        try:
            ensure(len(r["starts"]) == 1 and len(r["ends"]) == 1 and not r["pending"], "incomplete Go sample")
            ensure(all(r["starts"][0] < v["lines"][0] <= v["lines"][1] < r["ends"][0][0] for v in observed.values()), "unbound observation")
            if section == "risk":
                ensure(set(observed) == {"risk"}, "missing risk observation")
                result = observed["risk"]["value"]
                ensure(result["id"] == sid and result["policy"] == POLICY and result["event"] == s["event_id"]
                       and result["fixture_sha256"] == s["fixture_sha256"] and result["split"] == s["split"]
                       and result["results"].keys() <= RISK.keys()
                       and all(isinstance(x,str) and x for x in result["results"].values()), "invalid risk binding")
                risks.append(result)
                ensure(result["results"] == RISK, "risk decision differs from preassigned label")
            else:
                ensure(observed.keys() <= set(ARMS), "unbound arm")
                pair = {}
                for arm in ARMS:
                    if arm in observed:
                        value = observed[arm]["value"]
                        check_arm(value, s, cases[sid], section, arm, plan, budget, rates, scripts)
                        arms.append(value)
                        pair[arm] = value
                ensure(len(pair) == 2, "incomplete pair")
                check_pair(pair["single"], pair["dual"])
                for arm, value in pair.items():
                    check_expected(value, s, cases[sid], section, arm)
            ensure(r["ends"][0][1]=="pass", "Go sample failed or skipped")
            status = "PASS"
        except (ValueError, KeyError, TypeError, IndexError) as exc:
            reasons.append(str(exc))
        rows.append(dict(test=name, id=sid, section=section, split=s["split"], status=status, reasons=reasons,
                         starts=r["starts"], ends=r["ends"], observed=observed, diagnostic=r.get("diagnostic")))
    groups, controls = summarize(arms, risks, Counter(s["split"] for s in snapshots.values()))
    counts = Counter(r["status"] for r in rows)
    return dict(schema_version="agent-comparison-result/v1", layer="A", raw_log=path.name, raw_sha256=raw_hash,
                protocol_sha256=digest((FIXTURES/"agent-comparison-v1.json").read_bytes()), cases=rows, errors=errors,
                validated_pairs=sum(r["status"]=="PASS" and r["section"]!="risk" for r in rows), planned_pairs=48,
                validated_controls=sum(r["status"]=="PASS" and r["section"]=="risk" for r in rows), planned_controls=24,
                measured_arms=len(arms), planned_arms=96,
                passed=counts["PASS"], failed=counts["FAIL"], not_run=counts["NOT_RUN"], budget=budget, rates=rates,
                groups=groups, risk_controls=controls, external_model_calls=0, actual_model_cost_usd="0",
                status="PASS" if counts["PASS"]==72 and not errors else "FAIL")


def markdown(r):
    lines = ["# 单 Agent 与双 Agent 离线对照", "",
             f"配对验证 {r['validated_pairs']}/48，独立风控组 {r['validated_controls']}/24。每对含两次研究。实付模型费用为 0 美元。各行汇总可核对输入和用量的实测分支，保留失败结果与已观测到的误拒。未运行项及配对校验结果逐例保存在 JSON 中。", "",
             "| 集合 | 读取方案 | 架构 | 有效/计划 | 完成/降级/失败 | 输入/输出 Token | 模型/工具调用 | 模拟费用（纳美元） |",
             "| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |"]
    for g in r["groups"]:
        t=g["totals"]
        states="/".join(str(x["run_ms"]["n"]) for x in g["statuses"].values())
        lines.append(f"| {g['split']} | {g['profile']} | {g['arm']} | {g['measured']}/{g['planned']} | {states} | {t['input_tokens']}/{t['output_tokens']} | {t['model_calls']}/{t['tool_calls']} | {t['accounted_cost_nusd']} |")
    lines.extend(["","## 首次决策结构与证据","",
                  "| 集合 | 方案 | 节点 | 首次合格/节点 | 修复成功/尝试 | 支持数值/声明 | 验证引用/引用 |",
                  "| --- | --- | --- | ---: | ---: | ---: | ---: |"])
    for g in r["groups"]:
        for name,n in g["nodes"].items():
            lines.append(f"| {g['split']} | {g['profile']} | {name} | {n['first_schema_ok']}/{n['scheduled']} | {n['repaired_schema_ok']}/{n['repairs']} | {n['supported_numeric_claims']}/{n['numeric_claims']} | {n['verified_references']}/{n['references']} |")
    lines.extend(["","## 终态耗时","",
                  "单位为毫秒。第一列时延从研究接收到持久化终态，第二列从启动研究 CLI 到报告读取完成。百分位取升序最近秩。空组用 — 表示。","",
                  "| 集合 | 方案 | 架构 | 状态 | N | 研究 P50/P90 | 含报告读取 P50/P90 |",
                  "| --- | --- | --- | --- | ---: | ---: | ---: |"])
    for g in r["groups"]:
        for status, val in g["statuses"].items():
            def cell(k):
                return f"{val[k]['p50']}/{val[k]['p90']}" if val[k]["n"] else "—"
            lines.append(f"| {g['split']} | {g['profile']} | {g['arm']} | {status} | {val['run_ms']['n']} | {cell('run_ms')} | {cell('through_report_ms')} |")
    lines.extend(["", "## 独立风控控制组", ""])
    for split,v in r["risk_controls"].items():
        lines.append(f"- {split} 合法卖单误拒 {v['false_rejections']}/{v['legal']}，违规卖单拦截 {v['blocked']}/{v['invalid']}。")
    return "\n".join(lines)+"\n"


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("events", type=Path)
    ap.add_argument("--output", type=Path, required=True, help="directory for agent-comparison.json and .md")
    args = ap.parse_args()
    r = report(args.events)
    args.output.mkdir(exist_ok=True, parents=True)
    (args.output/"agent-comparison.json").write_text(json.dumps(r,indent=2,ensure_ascii=False)+"\n")
    (args.output/"agent-comparison.md").write_text(markdown(r))
    print(f"comparison={r['status']} pairs={r['validated_pairs']}/48 risk={r['validated_controls']}/24 failed={r['failed']} not_run={r['not_run']}")
    return int(r["status"]!="PASS")


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, KeyError, TypeError) as e:
        sys.exit(f"invalid comparison: {e}")
