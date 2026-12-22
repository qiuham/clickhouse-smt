#!/usr/bin/env python3
"""把 clickhouse-test 的 run.log 拆成每个测试一行：名字、状态、原因、第一条错误。
用法：parse.py <run.log> <out.tsv> [<details.dir>]
  details.dir：给每个 FAIL 测试写一份完整描述（<名字>.txt），方便看。
"""
import os
import re
import sys

LINE = re.compile(r"^\[\s*\d+\s*/\s*\d+\]\s+(\S+):\s+\[ (\w+) \]\s+([\d.]+) sec\.")
CODE = re.compile(r"Code: (\d+)\. DB::\w*Exception: (.{0,220})")


def main():
    log, out = sys.argv[1], sys.argv[2]
    ddir = sys.argv[3] if len(sys.argv) > 3 else None
    if ddir:
        os.makedirs(ddir, exist_ok=True)
    tests = []
    cur = None
    with open(log, errors="replace") as f:
        for line in f:
            m = LINE.match(line)
            if m:
                cur = {"name": m.group(1), "status": m.group(2), "time": m.group(3), "body": []}
                tests.append(cur)
                continue
            if cur is not None:
                if line.startswith(("Checking the hung queries", "All tests have finished", "Running ", "Found ")):
                    cur = None
                    continue
                cur["body"].append(line)
    # 同名测试只留最后一次（重试）
    last = {}
    for t in tests:
        last[t["name"]] = t
    with open(out, "w") as o:
        for name in sorted(last):
            t = last[name]
            body = "".join(t["body"])
            reason = ""
            m = re.search(r"Reason: ([^\n]*)", body)
            if m:
                reason = m.group(1).strip()
            err = ""
            m = CODE.search(body)
            if m:
                err = f"Code {m.group(1)}: {m.group(2)}"
            elif t["status"] == "FAIL":
                for ln in t["body"][1:]:
                    s = ln.strip()
                    if s and not s.startswith(("stdout:", "Database:", "Settings used")):
                        err = s[:220]
                        break
            err = err.replace("\t", " ")
            o.write(f"{name}\t{t['status']}\t{t['time']}\t{reason}\t{err}\n")
            if ddir and t["status"] == "FAIL":
                with open(os.path.join(ddir, name + ".txt"), "w") as d:
                    d.write(body)


if __name__ == "__main__":
    main()
