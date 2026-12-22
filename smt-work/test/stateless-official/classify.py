#!/usr/bin/env python3
"""把三组结果对起来，给 smt 组的每个失败分一个初步类别。
用法：classify.py <smt.tsv> <rmt.tsv> <plain.tsv> <out.tsv>
  *.tsv 是 parse.py 的输出（名字、状态、秒数、原因、第一条错误）。
初步类别（之后人工复核）：
  env       ：plain 组（不换引擎）也失败 —— 环境、配置问题，和 SMT 无关
  rewrite   ：plain 通过，rmt 组（同样的文字改写，目标换成 Replicated*）也失败 —— 改写本身造成的
  smt       ：plain、rmt 都通过，只有 smt 失败 —— SMT 相关，要逐个看
  smt?      ：rmt 或 plain 没跑到（跳过、没结果），smt 失败
"""
import sys


def load(p):
    d = {}
    with open(p, errors="replace") as f:
        for line in f:
            parts = line.rstrip("\n").split("\t")
            while len(parts) < 5:
                parts.append("")
            d[parts[0]] = parts
    return d


def main():
    smt, rmt, plain = (load(p) for p in sys.argv[1:4])
    out = open(sys.argv[4], "w")
    for name in sorted(smt):
        s = smt[name]
        if s[1] != "FAIL":
            continue
        r = rmt.get(name, [name, "NONE"])[1]
        p = plain.get(name, [name, "NONE"])[1]
        if p == "FAIL":
            cat = "env"
        elif r == "FAIL":
            cat = "rewrite"
        elif r == "OK" and p == "OK":
            cat = "smt"
        else:
            cat = "smt?"
        out.write(f"{name}\t{cat}\trmt={r}\tplain={p}\t{s[3]}\t{s[4]}\n")


if __name__ == "__main__":
    main()
