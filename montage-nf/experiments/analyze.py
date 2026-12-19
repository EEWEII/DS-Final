#!/usr/bin/env python3
"""
汇总一个或多个实验的 trace.txt，输出对比表。
用法: python3 experiments/analyze.py experiments/*/trace.txt

指标说明
  tasks     任务总数
  total     端到端耗时：第一个任务提交 → 最后一个任务完成
  compute   计算耗时：去掉下载（FETCH），第一个 PROJECT 开始 → 最后一个任务完成
  cpu_sum   所有任务运行时间之和（相当于只有 1 个 CPU 时要花的时间）
  parallel  平均并行度 = cpu_sum / total
  hosts     每台 worker 执行的任务数
"""
import csv
import os
import re
import sys
from collections import Counter
from datetime import datetime

UNIT = {"ms": 0.001, "s": 1, "m": 60, "h": 3600}


def seconds(text):
    return sum(float(v) * UNIT[u] for v, u in re.findall(r"([\d.]+)(ms|s|m|h)", text))


def when(text):
    return datetime.strptime(text, "%Y-%m-%d %H:%M:%S.%f")


def host_of(workdir):
    try:
        with open(os.path.join(workdir, ".command.host")) as f:
            return f.read().strip()
    except OSError:
        return "?"


def analyze(path):
    rows = [r for r in csv.DictReader(open(path), delimiter="\t") if r["status"] == "COMPLETED"]
    first_submit = min(when(r["submit"]) for r in rows)
    last_done = max(when(r["complete"]) for r in rows)
    compute_start = min(when(r["start"]) for r in rows if r["name"].startswith("PROJECT"))
    cpu_sum = sum(seconds(r["realtime"]) for r in rows)
    total = (last_done - first_submit).total_seconds()
    hosts = Counter(host_of(r["workdir"]) for r in rows)
    return {
        "name": os.path.basename(os.path.dirname(os.path.abspath(path))),
        "tasks": len(rows),
        "total": total,
        "compute": (last_done - compute_start).total_seconds(),
        "cpu_sum": cpu_sum,
        "parallel": cpu_sum / total,
        "hosts": " ".join(f"{h}={n}" for h, n in sorted(hosts.items())),
    }


results = [analyze(p) for p in sys.argv[1:]]
print(f"{'experiment':<12}{'tasks':>6}{'total(s)':>10}{'compute(s)':>12}{'cpu_sum(s)':>12}{'parallel':>10}   hosts")
for r in results:
    print(f"{r['name']:<12}{r['tasks']:>6}{r['total']:>10.0f}{r['compute']:>12.0f}"
          f"{r['cpu_sum']:>12.0f}{r['parallel']:>10.2f}   {r['hosts']}")
