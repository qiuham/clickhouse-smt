#!/usr/bin/env python3
"""Selects the official stateless .sql tests that can check SharedMergeTree against MergeTree.

    select_tests.py [--src /work/ClickHouse-v1] [--out DIR]

Writes to DIR (default: the current directory):
    selected.txt   one test per line: <name><TAB><origin>
                   origin = plain       all rewritten tables were MergeTree / ReplacingMergeTree: the runner disables
                                        insert deduplication (MergeTree does not deduplicate, Shared does by default)
                   origin = replicated  at least one Replicated* table, or the test sets a deduplication window:
                                        deduplication stays on
    excluded.tsv   <name><TAB><first reason><TAB><all reasons>
    counts.txt     how many tests were kept and how many were excluded for each reason
A test is kept when it creates a table with ENGINE = [Replicated][Replacing]MergeTree (or sets default_table_engine
to one of them) and no exclusion rule matches. The rules are in RULES below, in the order they are checked.
"""
import argparse
import collections
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from rewrite import COMMENT, DEFAULT_ENGINE_VALUES, ENGINE_RE, OTHER_MT_RE, code_view, rewrite_sql, segments, statements  # noqa: E402

# Tags that exclude a test. Kept on purpose:
#   no-replicated-database  the runner uses an Atomic database, as plain clickhouse-test does
#   zookeeper, replica      the runner starts a Keeper
#   no-parallel, long, ...  the runner runs one test at a time with a 120 s limit
EXCLUDED_TAGS = {
    "no-shared-merge-tree": "the test says it does not work with SharedMergeTree",
    "no-object-storage": "our tables are on S3",
    "no-s3-storage": "our tables are on S3",
    "stateful": "needs the stateful datasets",
    "disabled": "disabled",
}

I = re.I | re.S


def stmt_rule(pattern):
    """Matches when one statement (code only) matches the pattern."""
    rx = re.compile(pattern, I)
    return lambda stmts, code, text: any(rx.search(s) for s in stmts)


def code_rule(pattern):
    """Matches in the code (string literals emptied, comments removed)."""
    rx = re.compile(pattern, I)
    return lambda stmts, code, text: rx.search(code) is not None


def text_rule(pattern):
    """Matches in the text without comments (string literals kept: for setting values)."""
    rx = re.compile(pattern, I)
    return lambda stmts, code, text: rx.search(text) is not None


ALTER_TABLE = re.compile(r"^\s*ALTER\s+(?:TEMPORARY\s+)?TABLE\b", I)
ALTER_MUTATION = re.compile(r"\b(?:UPDATE|DELETE)\b", I)
ALTER_PARTITION = re.compile(
    r"\b(?:(?:ATTACH|DETACH|MOVE|REPLACE|FREEZE|UNFREEZE|FETCH|FORGET)\s+(?:PARTITION|PART)\b|DROP\s+DETACHED\b|"
    r"\bFREEZE\b|\bUNFREEZE\b)", I)
ALTER_DROP_PART = re.compile(r"\bDROP\s+PART(?:ITION)?\b", I)
# Any ALTER command keyword other than DROP PARTITION / DROP PART.
ALTER_OTHER = re.compile(
    r"\b(?:ADD|MODIFY|RENAME|CLEAR|COMMENT|MATERIALIZE|REMOVE|RESET|APPLY|"
    r"DROP\s+(?:COLUMN|INDEX|PROJECTION|CONSTRAINT|STATISTICS?|TTL))\b", I)


def alter_kind(stmts):
    kinds = set()
    for s in stmts:
        if not ALTER_TABLE.search(s):
            continue
        if ALTER_MUTATION.search(s):
            kinds.add("mutation")
        elif ALTER_PARTITION.search(s):
            kinds.add("partition_command")
        elif not ALTER_DROP_PART.search(s) or ALTER_OTHER.search(s):
            kinds.add("alter")
    return kinds


ENGINE_CALL_RE = re.compile(r"\bENGINE\s*=?\s*(Replicated)?(Replacing)?MergeTree\s*\(", I)


def call_args(code, open_pos):
    """The text between the parenthesis at open_pos and its matching one (any nesting)."""
    depth = 0
    for i in range(open_pos, len(code)):
        if code[i] == "(":
            depth += 1
        elif code[i] == ")":
            depth -= 1
            if depth == 0:
                return code[open_pos + 1:i]
    return code[open_pos + 1:]


def top_level_args(args):
    depth, n, has = 0, 1, False
    for ch in args:
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        elif ch == "," and depth == 0:
            n += 1
        if not ch.isspace():
            has = True
    return n if has else 0


def old_syntax(st, code, text):
    """The deprecated syntax: MergeTree(date, key, 8192), ReplacingMergeTree(date, key, 8192, ver), and the Replicated forms with
    two more arguments. The engine names change, but these arguments do not fit SharedMergeTree; clickhouse-test skips them too."""
    for m in ENGINE_CALL_RE.finditer(code):
        n = top_level_args(call_args(code, m.end() - 1)) - (2 if m.group(1) else 0)
        if n > (2 if m.group(2) else 0):
            return True
    return False


# (reason, rule). Each rule gets the statements (code only), the whole code and the text without comments.
RULES = [
    ("old_syntax", old_syntax),
    ("other_mergetree_engine", lambda st, code, text: OTHER_MT_RE.search(code) is not None),
    ("alter", lambda st, code, text: "alter" in alter_kind(st)),
    ("mutation", lambda st, code, text: "mutation" in alter_kind(st)),
    ("lightweight_delete_update", stmt_rule(r"^\s*(?:DELETE\s+FROM\b|UPDATE\s+\S+\s+SET\b)")),
    ("lightweight_delete_update", code_rule(r"\b(?:lightweight_delete|lightweight_update|enable_lightweight_update|apply_patch_parts|apply_mutations_on_fly)\w*")),
    ("partition_command", lambda st, code, text: "partition_command" in alter_kind(st)),
    ("projection", code_rule(r"\bPROJECTION\b")),
    # CREATE/DROP INDEX are ALTER ADD/DROP INDEX; CLONE AS attaches the partitions of the source table.
    ("alter", stmt_rule(r"^\s*(?:CREATE|DROP)\s+INDEX\b")),
    ("partition_command", stmt_rule(r"\bCLONE\s+AS\b")),
    ("backup_restore", stmt_rule(r"^\s*(?:BACKUP|RESTORE)\b")),
    ("transaction", stmt_rule(r"^\s*(?:BEGIN|START)\s+TRANSACTION\b|^\s*(?:COMMIT|ROLLBACK)\b")),
    ("transaction", code_rule(r"\bimplicit_transaction\b")),
    ("select_sequential_consistency", code_rule(r"\bselect_sequential_consistency\b")),
    # Only settings that turn the feature on: many tests set enable_parallel_replicas = 0 explicitly.
    ("parallel_replicas", text_rule(
        r"\b(?:enable_parallel_replicas|allow_experimental_parallel_reading_from_replicas|automatic_parallel_replicas_mode)"
        r"\s*=\s*'?(?:[1-9]|true)|\bparallel_replicas_custom_key\s*=\s*'[^']|\bparallel_replicas_mode\s*=\s*'custom_key"
        r"|\bmake_distributed_plan\s*=\s*'?(?:1|true)")),
    ("move_ttl", stmt_rule(r"\bTTL\b.*\bTO\s+(?:DISK|VOLUME)\b")),
    ("custom_storage", code_rule(r"\bstorage_policy\b|\bdisk\s*=|\bdisk\s*\(")),
]

DEFAULT_ENGINE_SET_RE = re.compile(r"(?i:\bdefault_table_engine\b)\s*=\s*'(" + "|".join(DEFAULT_ENGINE_VALUES) + r")'")
DEDUP_WINDOW_RE = re.compile(r"\bnon_replicated_deduplication_window\b", re.I)


def read_tags(lines):
    for line in lines:
        if line.startswith("--") and line[2:].lstrip().startswith("Tags:"):
            return {t.strip() for t in line[2:].lstrip()[len("Tags:"):].split(",")}
    return set()


def classify(path):
    """Returns (origin, reasons). origin is None when the test has no table to rewrite."""
    with open(path, encoding="latin-1") as f:
        text = f.read()
    segs = segments(text)
    code = code_view(segs)
    stmts = [code_view(s) for s in statements(segs)]
    text_nc = "".join(s if k != COMMENT else " " for k, s in segs)

    # Kept only if the rewrite changes a table (CREATE TEMPORARY TABLE ... ENGINE = MergeTree is not rewritten).
    if rewrite_sql(text, databases=False) == text:
        return None, []
    engines = [m for m in ENGINE_RE.finditer(code)]
    replicated = any(m.group(2) for m in engines) or DEDUP_WINDOW_RE.search(code) is not None \
        or "Replicated" in "".join(DEFAULT_ENGINE_SET_RE.findall(text))
    origin = "replicated" if replicated else "plain"

    reasons = []
    tags = read_tags(text.splitlines()[:10])
    for tag in sorted(tags & EXCLUDED_TAGS.keys()):
        reasons.append("tag:" + tag)
    base = path[: -len(".sql")]
    if os.path.exists(base + ".disabled"):
        reasons.append("disabled")
    if not os.path.exists(base + ".reference"):
        reasons.append("no_reference")
    for reason, rule in RULES:
        if reason not in reasons and rule(stmts, code, text_nc):
            reasons.append(reason)
    return origin, reasons


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--src", default="/work/ClickHouse-v1")
    ap.add_argument("--out", default=".")
    args = ap.parse_args()

    qdir = os.path.join(args.src, "tests/queries/0_stateless")
    names = sorted(os.listdir(qdir))
    sql = [n for n in names if n.endswith(".sql")]
    other = [n for n in names if re.search(r"\.(sh|py|expect|sql\.j2)$", n)]

    selected, excluded = [], []
    no_table = 0
    first = collections.Counter()
    anyr = collections.Counter()
    for n in sql:
        origin, reasons = classify(os.path.join(qdir, n))
        name = n[: -len(".sql")]
        if origin is None:
            no_table += 1
        elif reasons:
            excluded.append((name, reasons))
            first[reasons[0]] += 1
            anyr.update(reasons)
        else:
            selected.append((name, origin))

    os.makedirs(args.out, exist_ok=True)
    with open(os.path.join(args.out, "selected.txt"), "w") as f:
        f.writelines(f"{n}\t{o}\n" for n, o in selected)
    with open(os.path.join(args.out, "excluded.tsv"), "w") as f:
        f.writelines(f"{n}\t{r[0]}\t{','.join(r)}\n" for n, r in excluded)

    lines = [
        f"source: {qdir}",
        f"not .sql (.sh, .py, .expect, .sql.j2), not considered: {len(other)}",
        f".sql tests: {len(sql)}",
        f"  nothing to rewrite (no [Replicated][Replacing]MergeTree table outside CREATE TEMPORARY TABLE): {no_table}",
        f"  with such a table: {len(selected) + len(excluded)}",
        f"    excluded: {len(excluded)}",
        f"    selected: {len(selected)} (plain {sum(o == 'plain' for _, o in selected)}, "
        f"replicated {sum(o == 'replicated' for _, o in selected)})",
        "",
        "excluded, by first reason (by any reason):",
    ]
    for reason, c in sorted(first.items(), key=lambda x: -x[1]):
        lines.append(f"  {reason:32} {c:5} ({anyr[reason]})")
    for reason in sorted(anyr.keys() - first.keys()):
        lines.append(f"  {reason:32} {0:5} ({anyr[reason]})")
    report = "\n".join(lines) + "\n"
    with open(os.path.join(args.out, "counts.txt"), "w") as f:
        f.write(report)
    sys.stdout.write(report)


if __name__ == "__main__":
    main()
