#!/usr/bin/env python3
"""按第一条错误的特征给 classify.py 的结果再细分，输出每类的计数和测试名。
用法：summarize.py <class.tsv> [类别...]
"""
import re
import sys
from collections import defaultdict

RULES = [
    ("改写：语法错误（引擎参数拼进带参数的引擎、.sh 里引号）", r"Code 62:|Syntax error"),
    ("改写：同一路径建第二张表（REPLICA_ALREADY_EXISTS）", r"Code 253:"),
    ("改写：路径里有 //（测试名含 __）", r"Code 999: .*Bad arguments, path"),
    ("改写：同一路径不同结构（Code 122）", r"Code 122:"),
    ("改写：临时表不能用 Replicated/Shared", r"Temporary tables cannot be created"),
    ("改写：显式路径和副本名（04027 一类）", r"Explicit zookeeper_path"),
    ("事务：Replicated/Shared 不支持事务", r"does not support transactions"),
    ("clickhouse-local 里建 Shared 表（Placement info）", r"Placement info has not been loaded"),
    ("Ordinary 库", r"without table UUIDs|Ordinary"),
    ("CHECK TABLE 未实现", r"Check query is not supported"),
    ("STREAM 读未实现", r"doesn't support STREAM"),
    ("表指定了非 s3_with_keeper 的盘或多盘策略", r"needs a disk with its metadata in Keeper|needs exactly one disk"),
    ("Packed 分片不能按文件硬链接", r"Packed part .* cannot be hardlinked"),
    ("WEKA S3 上传后 HEAD 立即 404", r"suddenly disappeared|HTTP response code: 404"),
    ("tpch 库没建", r"Database tpch does not exist|tpch"),
    ("缺 expect/hexdump 等工具", r"\.expect: cannot execute|hexdump|command not found|No such file or directory: '"),
    ("端口 9000/8123 写死", r"port 9000|:9000\b|8123"),
    ("超时", r"Timeout|TimeoutError|timed out"),
    ("结果和参考不同", r"^---|result differs"),
]


def main():
    path = sys.argv[1]
    cats = set(sys.argv[2:])
    groups = defaultdict(list)
    with open(path) as f:
        for line in f:
            p = line.rstrip("\n").split("\t")
            name, cat, reason, err = p[0], p[1], p[4], p[5]
            if cats and cat not in cats:
                continue
            text = err + " " + reason
            for title, rx in RULES:
                if re.search(rx, text):
                    groups[(cat, title)].append(name)
                    break
            else:
                groups[(cat, "其它：" + (err[:60] or reason[:60]))].append(name)
    for (cat, title), names in sorted(groups.items(), key=lambda kv: (kv[0][0], -len(kv[1]))):
        print(f"{cat}\t{len(names)}\t{title}\t{' '.join(names[:400])}")


if __name__ == "__main__":
    main()
