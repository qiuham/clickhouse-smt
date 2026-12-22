#!/usr/bin/env python3
"""两轮 SMT 全量对比（parse.py 的输出）。
用法：compare.py <old.tsv> <new.tsv> <old-class.tsv> <out-prefix>
输出：<prefix>-fixed.tsv（上次失败、这次通过）、<prefix>-regressed.tsv（上次通过、这次失败）、
      <prefix>-still.tsv（两次都失败，带上次的初分）、<prefix>-other.tsv（跳过状态变化等）
"""
import sys


def load(p, n=5):
    d = {}
    with open(p, errors="replace") as f:
        for line in f:
            parts = line.rstrip("\n").split("\t")
            parts += [""] * (n - len(parts))
            d[parts[0]] = parts
    return d


old, new, cls = load(sys.argv[1]), load(sys.argv[2]), load(sys.argv[3], 6)
pre = sys.argv[4]
outs = {k: open(f"{pre}-{k}.tsv", "w") for k in ("fixed", "regressed", "still", "other")}
for name in sorted(set(old) | set(new)):
    o = old.get(name, [name, "NONE", "", "", ""])
    n = new.get(name, [name, "NONE", "", "", ""])
    c = cls.get(name, [name, ""])[1]
    if o[1] == "FAIL" and n[1] == "OK":
        k = "fixed"
    elif o[1] == "OK" and n[1] == "FAIL":
        k = "regressed"
    elif o[1] == "FAIL" and n[1] == "FAIL":
        k = "still"
    elif o[1] != n[1]:
        k = "other"
    else:
        continue
    outs[k].write(f"{name}\t{o[1]}->{n[1]}\t{c}\t{n[3]}\t{n[4]}\n")
