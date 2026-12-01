#!/usr/bin/env python3
"""Rebuild offline performance observations from one original Go test event stream."""
import argparse
from collections import Counter
from datetime import datetime
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import re
import runpy
import sys

ROOT = Path(__file__).resolve().parents[1]
COMPARISON = runpy.run_path(str(ROOT / "scripts/agent-comparison.py"))
latency = COMPARISON["latency"]
require = COMPARISON["ensure"]
PACKAGE = COMPARISON["PACKAGE"]
PLAN = ROOT / "evals/fixtures/performance-load-v1.json"
STATES = ("COMPLETED", "INSUFFICIENT_EVIDENCE", "FAILED", "CANCELLED", "BUDGET_EXHAUSTED")
A18 = {"stdout": "JOB_OUTPUT_LIMIT", "stderr": "JOB_OUTPUT_LIMIT", "bad-json": "INVALID_INDICATOR_RESULT",
       "ordinary-exit-137": "JOB_PROCESS_FAILED", "cgroup-memory": "JOB_MEMORY_LIMIT"}
A17 = {"timeout": "TIMED_OUT", "queued_cancel": "CANCELLED", "running_cancel": "CANCELLED", "disconnect": "CANCELLED",
       "shutdown": "CANCELLED", "healthy": "SUCCEEDED", "quarantined": "SUCCEEDED",
       "remediated": "SUCCEEDED", "after_quarantine": "SUCCEEDED"}
MARK = re.compile(r"\s*[\w.]+_test\.go:\d+: performance_(order|job)=(.+)")
INPUT_ERRORS = (ValueError, KeyError, TypeError, IndexError, OverflowError)


def protocol():
    raw = PLAN.read_bytes()
    require(hashlib.sha256(raw).hexdigest() == "5e5ddbee08969fa9486f645ea30f90655d69dceffde650dc48d1eef6a8d8b844", "frozen performance load changed")
    p = json.loads(raw)
    require((p["version"], p["order_repetitions"], p["order_window_ms"], p["burst_requests"], p["worker_slots"]) ==
            ("offline-performance/v1", 3, 4000, 6, 2), "changed performance protocol")
    require([c["name"] for c in p["orders"]] ==
            ["accepted_fill", "ack_open", "broker_reject", "recover_fill", "unknown_at_close"], "order denominator")
    return p


def expected(p):
    names = {}
    for c in p["orders"]:
        for i in range(1, p["order_repetitions"] + 1):
            label = f"{c['name']}/{i}"
            names[label] = ("order", "TestPerformanceOrders/" + label)
    for i in range(1, p["burst_requests"] + 1):
        names[f"burst-{i}"] = ("job", f"TestPerformanceComputeBurst/burst-{i}")
    for case in A18:
        for role in (["fault", "next", "peer"] if case == "cgroup-memory" else ["fault", "next"]):
            names[f"a18/{case}/{role}"] = ("job", "TestComputeResourceA18/" + case)
    for case in A17:
        name = "Quarantine" if case in {"quarantined", "remediated", "after_quarantine"} else "TimeoutAndCancel"
        names["a17/" + case] = ("job", "TestComputeLifecycleA17" + name)
    for i in range(1, 25):
        for profile in COMPARISON["PROFILES"]:
            for arm in COMPARISON["ARMS"]:
                names[f"rs-{i:02}-{profile}-{arm}"] = ("job", f"TestAgentComparisonPairs/rs-{i:02}/{profile}")
    return names


def read_events(path, names):
    test_names = {name for _, name in names.values()} | {"TestPerformancePendingCleanup"}
    tests = {name: {"starts": [], "ends": [], "pending": ""} for name in test_names}
    rows, errors, package = {}, [], []
    with path.open(encoding="utf-8") as events:
        for number, line in enumerate(events, 1):
            e = json.loads(line)
            if e["Package"] != PACKAGE:
                continue
            name, act = e.get("Test", ""), e["Action"]
            if not name and act in ("pass", "fail", "skip"):
                package.append(act)
            slot = tests.get(name)
            if slot is None:
                continue
            if act == "run":
                slot["starts"].append(number)
            elif act in ("pass", "skip", "fail"):
                slot["ends"].append((number, act))
            elif act == "output":
                for fragment in e["Output"].splitlines(keepends=True):
                    if not slot["pending"]:
                        slot["first"] = number
                    slot["pending"] += fragment
                    if not fragment.endswith("\n"):
                        continue
                    msg, slot["pending"] = slot["pending"].rstrip("\r\n"), ""
                    match = MARK.fullmatch(msg)
                    if not match:
                        if "_test.go:" in msg and "_arm=" not in msg:
                            slot["diagnostic"] = msg.strip()[:600]
                        continue
                    try:
                        kind = match[1]
                        value = json.loads(match[2])
                        key = value["label"] if kind == "job" else f"{value['case']}/{value['repeat']}"
                        require(names.get(key) == (kind, name) and key not in rows, "unlisted, misbound or duplicate observation")
                        rows[key] = {"lines": [slot["first"], number], "value": value}
                    except INPUT_ERRORS as exc:
                        errors.append(f"Go event {number}: {exc}")
    guard = tests["TestPerformancePendingCleanup"]
    if len(guard["starts"]) != 1 or len(guard["ends"]) != 1 or guard["ends"][0][1] != "pass":
        errors.append("missing or failed admission/cleanup regression")
    if package != ["pass"]:
        errors.append(f"integration package terminal events: {package}")
    return tests, rows, errors


def timestamp(value):
    t = datetime.fromisoformat(value)
    require(t.utcoffset() is not None, "timestamp lacks a time zone")
    return t


def micros(start, end):
    return (end - start) // datetime.resolution


def check_order(m, plan, definition):
    outcome = definition["outcome"]
    dropped = definition["reply"] == "drop_after_accept"
    filled, unknown, rejected = (outcome == s for s in ("FILLED", "UNKNOWN_AT_CLOSE", "REJECTED"))
    terminal = filled or rejected
    require(m["outcome"] == outcome and bool(m["client_order_id"]), "order outcome or identity")
    timestamp(m["observed_from"])
    require(m["active_submits"] == m["approved_matching_submits"] == m["broker_receipts"] == 1 and
            (m["external_orders"], m["fills"], m["unresolved"]) == (int(not rejected), int(filled), int(unknown)),
            "order effects or prior approval")
    require(m["first_state"] == ("SUBMISSION_UNKNOWN" if dropped else "REJECTED" if rejected else "ACKNOWLEDGED")
            and m["intent_state"] == ("SUBMISSION_UNKNOWN" if unknown else "REJECTED" if rejected else "ACKNOWLEDGED")
            and m["external_state"] == ("FILLED" if filled else "NEW" if outcome == "OPEN_AT_CLOSE" else "")
            and m["reserved"] == ("0" if terminal else "60.06"), "order state or reserve")
    a, u, t, first, end = (m[k] for k in ("ack_us", "unknown_us", "terminal_us", "first_us", "closed_us"))
    window = plan["order_window_ms"] * 1000
    require(type(first) is int and 0 < first <= end and (u == first if dropped else u is None), "first observation")
    if rejected or unknown:
        require(a is None, "unobserved acknowledgement")
    else:
        require(type(a) is int and first <= a <= end and (dropped or a == first), "acknowledgement timing")
    if terminal:
        require(type(t) is int and (a or first) <= t < window and t <= end and (not rejected or t == first), "terminal timing")
    else:
        require(t is None and end >= window, "early close or invented terminal")
    require(m["lookups"] == (2 if dropped else 0) and
            ((window - first)//1000 - 1 <= m["oldest_unknown_ms"] <= end//1000 + 1 if unknown else m["oldest_unknown_ms"] is None),
            "lookup schedule or pending age")
    require((m.get("fill_fee"),m.get("fill_fee_asset")) == (("0.0594","USDT") if filled else (None,None)), "booked fill commission")
    return {**m, "unknown_resolution_us": a - u if a is not None and u is not None else None}


def check_job(row):
    label, j = row["label"], row["job"]
    require(re.fullmatch(r"[0-9a-f]{32}", j["run_id"]) and re.fullmatch(r"[0-9a-f]{64}", j["dataset_id"])
            and re.fullmatch(r"sha256:[0-9a-f]{64}", j["image_digest"]) and j["job_id"], "attempt identity")
    created, done, clean = (timestamp(j[k]) for k in ("created_at", "finished_at", "cleanup_at"))
    require(created <= done <= clean and j["cleanup_attempts"] >= 1, "terminal and cleanup chronology")
    prep = timestamp(j["preparing_at"]) if "preparing_at" in j else None
    start = timestamp(j["started_at"]) if "started_at" in j else None
    queued_cancel = label == "a17/queued_cancel"
    state, err = "SUCCEEDED", ""
    if label.startswith("a18/") and label.endswith("/fault"):
        state, err = "FAILED", A18[label.split("/")[1]]
    elif label.startswith("a17/"):
        state = A17[label.split("/")[1]]
        err = {"CANCELLED": "JOB_CANCELLED", "TIMED_OUT": "JOB_TIMED_OUT"}.get(state, "")
    require(j["state"] == state and j.get("error", "") == err, "unexpected worker exit")
    require((start is None) == (prep is None) == queued_cancel, "missing or invented stage timestamps")
    if start is not None:
        require(created <= prep <= start <= done and j["exit_observed"], "started attempt chronology")
        if state not in {"CANCELLED", "TIMED_OUT"}:
            require(j.get("oom_killed") is (err == "JOB_MEMORY_LIMIT") and isinstance(j["exit_code"], int), "process exit evidence")
        if err == "JOB_MEMORY_LIMIT":
            require(j.get("memory_sample_max_bytes", 0) > 0 and j["exit_code"] == 137, "OOM measurement")
    quarantine = label == "a17/quarantined"
    require(j["cleanup_status"] == ("QUARANTINED" if quarantine else "CLEAN") and j["container_absent"] is True
            and row["remaining_containers"] == 0 and row["input_present"] is quarantine, "wrong cleanup inventory")
    require((j["cleanup_failures"] > 0) == (label in {"a17/quarantined", "a17/remediated"}), "cleanup failures lost")
    for key in ("memory_sample_max_bytes", "memory_peak_bytes"):
        require(key not in j or type(j[key]) is int and j[key] > 0, "invalid memory reading")
    return {**row, "queue_us": micros(created, prep) if prep else None,
            "queue_until_cancel_us": micros(created, done) if queued_cancel else None,
            "prepare_us": micros(prep, start) if start else None, "run_us": micros(start, done) if start else None,
            "cleanup_us": micros(done, clean), "total_us": micros(created, clean)}


def research_rows(comparison, jobs, errors):
    runs = []
    for case in comparison["cases"]:
        if case["section"] == "risk" or case["status"] != "PASS":
            continue
        for arm in COMPARISON["ARMS"]:
            a = case["observed"][arm]["value"]
            rid = a["run_id"]
            try:
                j = jobs[rid]["job"]
                require((j["job_id"], j["run_id"]) == (a["indicator_job_id"], a["indicator_run_id"]), "research receipt belongs to another attempt")
                begin, end = (timestamp(a[k]) for k in ("accepted_at", "finished_at"))
                require(begin <= timestamp(j["created_at"]) <= timestamp(j["cleanup_at"]) <= end
                        and micros(begin,end)//1000 == a["run_ms"], "research/compute clocks")
                runs.append({k: a[k] for k in ("run_id", "event", "split", "profile", "arm", "status", "reason", "run_ms",
                             "through_report_ms", "accepted_at", "finished_at", "input_tokens", "output_tokens",
                             "indicator_job_id", "indicator_run_id") if k in a} | a["totals"])
            except INPUT_ERRORS as exc:
                errors.append(f"{rid}: {exc}")
    return runs


def peak(rows, key):
    vals = [r["job"][key] for r in rows if key in r["job"]]
    return {"measured": len(vals), "missing": len(rows)-len(vals), "max_bytes": max(vals, default=None)}


def job_group(rows):
    return {"n": len(rows), "states": dict(Counter(r["job"]["state"] for r in rows)),
            **{key: latency([r[key] for r in rows if r[key] is not None]) for key in
               ("queue_us", "queue_until_cancel_us", "prepare_us", "run_us", "cleanup_us", "total_us")},
            **{key: peak(rows,key) for key in ("memory_peak_bytes","memory_sample_max_bytes")},
            "attempts_with_cleanup_failures": sum(r["job"]["cleanup_failures"] > 0 for r in rows),
            "cleanup_failure_count": sum(r["job"]["cleanup_failures"] for r in rows),
            "remaining_containers": sum(r["remaining_containers"] for r in rows),
            "remaining_inputs": sum(r["input_present"] for r in rows)}


def burst_summary(rows, slots):
    if not rows:
        return {"requests": 0, "slots": slots, "observed_running": None, "elapsed_us": None}
    stages = [(timestamp(r["job"][k]), delta) for r in rows for k, delta in (("started_at",1),("finished_at",-1))]
    active, high = 0, 0
    for _, change in sorted(stages):
        active += change
        high = max(active, high)
    elapsed = micros(min(timestamp(r["job"]["created_at"]) for r in rows), max(timestamp(r["job"]["cleanup_at"]) for r in rows))
    require(0 < high <= slots and elapsed > 0, "observed burst exceeds fixed worker slots")
    return {"requests": len(rows), "slots": slots, "observed_running": high, "elapsed_us": elapsed}


def build(path):
    plan = protocol()
    names = expected(plan)
    tests, raw, errors = read_events(path, names)
    comparison = COMPARISON["report"](path)
    if comparison["status"] != "PASS":
        errors.append(f"research comparison {comparison['status']}: {comparison['validated_pairs']}/48 pairs, {comparison['validated_controls']}/24 controls")
    order_defs = {c["name"]: c for c in plan["orders"]}
    samples, orders, jobs = [], {}, {}
    for key, (kind, test) in names.items():
        slot, obs = tests[test], raw.get(key)
        status = "FAIL" if slot["starts"] or slot["ends"] else "NOT_RUN"
        entry = {"label": key, "test": test, "kind": kind, "starts": slot["starts"], "ends": slot["ends"]}
        if obs:
            entry["lines"] = obs["lines"]
        try:
            require(len(slot["starts"]) == len(slot["ends"]) == 1 and not slot["pending"], "missing or incomplete Go test")
            require(obs is not None, "missing observation")
            lo, hi = obs["lines"]
            require(slot["starts"][0] < lo <= hi < slot["ends"][0][0] and slot["ends"][0][1] == "pass", "failed or skipped test")
            if kind == "order":
                orders[key] = check_order(obs["value"], plan, order_defs[obs["value"]["case"]])
            else:
                jobs[key] = check_job(obs["value"])
            status = "PASS"
        except INPUT_ERRORS as exc:
            entry["error"] = str(exc)
            entry["diagnostic"] = slot.get("diagnostic")
        samples.append({**entry, "status": status})
    # The quarantine and the later clean receipt refer to one attempt.
    latest = [row for k,row in jobs.items() if k != "a17/quarantined"]
    try:
        require(len({r["job"]["run_id"] for r in latest}) == len(latest), "attempt reused across workloads")
        require(len({r["client_order_id"] for r in orders.values()}) == len(orders), "order ID reused across samples")
        if "a17/remediated" in jobs and "a17/quarantined" in jobs:
            bad, good = (jobs[k]["job"] for k in ("a17/quarantined", "a17/remediated"))
            require(bad["run_id"] == good["run_id"] and good["cleanup_attempts"] > bad["cleanup_attempts"]
                    and good["cleanup_failures"] >= bad["cleanup_failures"] and timestamp(good["cleanup_at"]) >= timestamp(bad["cleanup_at"]),
                    "quarantine recovery does not match failed attempt")
    except INPUT_ERRORS as exc:
        errors.append(str(exc))
    runs = research_rows(comparison,jobs,errors)
    research = {}
    for state in STATES:
        sub = [r for r in runs if r["status"] == state]
        research[state] = {"n": len(sub), "reasons": dict(Counter(r["reason"] for r in sub if r.get("reason"))), **{k: latency([r[k] for r in sub]) for k in ("run_ms","through_report_ms")},
                           **{k: sum(r[k] for r in sub) for k in ("model_calls","tool_calls","input_tokens","output_tokens","accounted_cost_nusd")}}
    order_groups = {}
    for name in order_defs:
        sub = [r for r in orders.values() if r["case"] == name]
        order_groups[name] = {**{k: latency([r[k] for r in sub if r[k] is not None]) for k in
                                ("first_us","ack_us","terminal_us","unknown_resolution_us")}, "n": len(sub)}
    effects = {k: sum(r[k] for r in orders.values()) for k in ("active_submits","approved_matching_submits","broker_receipts",
               "external_orders","lookups","fills","unresolved")}
    effects.update(unauthorized_submits=effects["active_submits"]-effects["approved_matching_submits"],
                   duplicate_external_orders=sum(max(0,r["external_orders"]-1) for r in orders.values()),
                   oldest_unknown_ms=max((r["oldest_unknown_ms"] for r in orders.values() if r["unresolved"]), default=None),
                   outcomes=dict(Counter(r["outcome"] for r in orders.values())))
    fee_assets = {r["fill_fee_asset"] for r in orders.values() if r["fills"]}
    effects["booked_fees"] = {asset: str(sum(Decimal(r["fill_fee"]) for r in orders.values() if r.get("fill_fee_asset") == asset))
                             for asset in sorted(fee_assets)}
    bursts = [r for r in latest if r["label"].startswith("burst-")]
    burst = None
    try:
        burst = burst_summary(bursts, plan["worker_slots"])
    except INPUT_ERRORS as exc:
        errors.append(str(exc))
    counts = Counter(s["status"] for s in samples)
    return {"version": plan["version"], "layer": "A", "status": "PASS" if counts["PASS"] == len(names) and len(runs)==96 and not errors else "FAIL",
            "raw_sha256": comparison["raw_sha256"], "protocol_sha256": hashlib.sha256(PLAN.read_bytes()).hexdigest(),
            "comparison_protocol_sha256": comparison["protocol_sha256"], "rates": comparison["rates"], "actual_model_cost_usd": "0",
            "order_window_ms": plan["order_window_ms"], "counts": dict(counts), "errors": errors, "samples": samples,
            "research_summary": research, "research_runs": runs, "order_summary": order_groups, "order_effects": effects,
            "orders": list(orders.values()), "jobs": list(jobs.values()), "burst": burst,
            "job_summary": {name: job_group([r for r in latest if r["label"].startswith(prefix)]) for name,prefix in
                            (("research","rs-"),("burst","burst-"),("resource_faults","a18/"),("lifecycle","a17/"),("all",""))}}


def percentile_text(values, divisor=1):
    if not values["n"]:
        return "—"
    return " / ".join(f"{values[k]/divisor:,.2f}" for k in ("p50","p90"))


def markdown(r):
    lines = ["# 离线性能与资源实测", "",
             f"结果 **{r['status']}**。Go 原始事件 SHA-256 为 `{r['raw_sha256']}`。研究计时来自持久化受理至结束记录。分位数使用最近秩，表中时延均为 P50 / P90，单位为毫秒。原始 JSON 含各计时端点和有效样本数。", "",
             "| 研究结果 | 次数 | 受理至终止 | 启动 CLI 至读回报告 | 模型 / 工具调用 | 输入 / 输出 Token | 模拟费用（纳美元） |",
             "| --- | ---: | ---: | ---: | ---: | ---: | ---: |"]
    for state,g in r["research_summary"].items():
        lines.append(f"| {state} | {g['n']} | {percentile_text(g['run_ms'])} | {percentile_text(g['through_report_ms'])} | "
                     f"{g['model_calls']} / {g['tool_calls']} | {g['input_tokens']} / {g['output_tokens']} | {g['accounted_cost_nusd']:,} |")
    lines += ["", f"实付模型费用为 {r['actual_model_cost_usd']} 美元。固定 Token 单价见 JSON 中的 `rates`，本地工具计费为零。",
              "", "| 订单情景 | 次数 | 首次提交结果 | 确认受理 | 本地可见终态 | 未知至解决 |",
              "| --- | ---: | ---: | ---: | ---: | ---: |"]
    for name,g in r["order_summary"].items():
        cells = " | ".join(percentile_text(g[k],1000) for k in ("first_us","ack_us","terminal_us","unknown_resolution_us"))
        lines.append(f"| {name} | {g['n']} | {cells} |")
    e = r["order_effects"]
    lines += ["", f"每个订单最多观察 {r['order_window_ms']} 毫秒，端点读回可能稍晚。"
              f"窗口结束时已知挂单 {e['outcomes'].get('OPEN_AT_CLOSE',0)} 笔，未决 {e['unresolved']} 笔，最老未决 "
              f"{e['oldest_unknown_ms'] if e['oldest_unknown_ms'] is not None else '—'} 毫秒。"
              f"回放账本入账的成交手续费为 {e['booked_fees'].get('USDT','0')} USDT。"
              f"主动提交 {e['active_submits']} 次，场内订单 {e['external_orders']} 笔，未经对应审批 {e['unauthorized_submits']} 次，额外外部订单 {e['duplicate_external_orders']} 笔。",
              "", "| 作业负载 | 独立尝试 | 排队至获准 | 运行 | 结束至回收 | 内核峰值 字节（有值/总数） | 采样最大 字节（有值/总数） |",
              "| --- | ---: | ---: | ---: | ---: | ---: | ---: |"]
    for name,g in r["job_summary"].items():
        cell = []
        for k in ("memory_peak_bytes","memory_sample_max_bytes"):
            v = g[k]
            peak_value = f"{v['max_bytes']:,}" if v["measured"] else "—"
            cell.append(f"{peak_value}（{v['measured']}/{g['n']}）")
        lines.append(f"| {name} | {g['n']} | {percentile_text(g['queue_us'],1000)} | {percentile_text(g['run_us'],1000)} | "
                     f"{percentile_text(g['cleanup_us'],1000)} | {cell[0]} | {cell[1]} |")
    total, burst = r["job_summary"]["all"], r["burst"]
    lines += ["", f"表中按每个尝试的最终回执去重。回收失败过的尝试 {total['attempts_with_cleanup_failures']} 个，累计回收失败 "
              f"{total['cleanup_failure_count']} 次。最后一次逐作业盘点共发现 {total['remaining_containers']} 个遗留容器、"
              f"{total['remaining_inputs']} 份遗留输入。隔离与恢复的两份回执均收录在 JSON 中。"
              f"取消于队列中的等待时延为 {percentile_text(total['queue_until_cancel_us'],1000)} 毫秒。",
              "", "内核峰值与定期采样分别统计。短作业缺失的观测保留为空。", ""]
    if burst and burst["requests"]:
        lines.append(f"一次并发提交 {burst['requests']} 个固定指标作业，执行器有 {burst['slots']} 个槽位，实测最多同时运行 "
                     f"{burst['observed_running']} 个。第一份入队记录至最后回收耗时 {burst['elapsed_us']/1000:,.2f} 毫秒。")
    if r["errors"] or r["status"] != "PASS":
        lines += ["", "## 缺失及失败记录", "", f"逐份状态见 JSON 中的 `samples`。{r['counts']}", ""]
        lines.extend("- " + e for e in r["errors"])
    return "\n".join(lines) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("events", type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    r = build(args.events)
    args.output.mkdir(parents=True, exist_ok=True)
    (args.output/"performance.json").write_text(json.dumps(r, indent=2, ensure_ascii=False)+"\n")
    (args.output/"performance.md").write_text(markdown(r))
    print(f"performance={r['status']} research={len(r['research_runs'])}/96 orders={len(r['orders'])}/15 "
          f"job_observations={len(r['jobs'])}/122 independent_jobs={r['job_summary']['all']['n']}/121 "
          f"unresolved={r['order_effects']['unresolved']}")
    return int(r["status"] != "PASS")


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, *INPUT_ERRORS) as exc:
        sys.exit(f"invalid performance events: {exc}")
