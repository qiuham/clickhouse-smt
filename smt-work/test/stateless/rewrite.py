#!/usr/bin/env python3
"""MergeTree -> SharedMergeTree rewriting of a stateless .sql test, and comparison of its output.

The engine mapping is defined here only; select_tests.py imports the lexer and the regexes from this file.

    rewrite.py rewrite <in.sql>                       rewritten SQL to stdout
    rewrite.py compare <stdout> <reference> <diff_out> <database> <port> <server_path>
        First does in <stdout> (in place) the replacements clickhouse-test does: the test database name -> default,
        the host name -> localhost, "PORT <port>" -> "PORT 9000", <server_path> -> /var/lib/clickhouse. Then:
        exit 0: equal byte for byte
        exit 3: equal after the engine names are normalized (Shared/Replicated prefix, Keeper path and replica name removed)
        exit 1: different; <diff_out> gets a unified diff of the normalized texts

Rewriting rules (only in SQL code: not in string literals, quoted identifiers or comments):
    ENGINE = MergeTree[(...)]                    -> ENGINE = SharedMergeTree[(...)]
    ENGINE = ReplacingMergeTree[(...)]           -> ENGINE = SharedReplacingMergeTree[(...)]
    ENGINE = ReplicatedMergeTree('p', 'r'[, ..]) -> ENGINE = SharedMergeTree('p', 'r'[, ..])
    ENGINE = ReplicatedReplacingMergeTree(...)   -> ENGINE = SharedReplacingMergeTree(...)
    default_table_engine = '<one of the above>'  -> the Shared name
The arguments are kept. A Shared engine without a string literal as first argument gets the server's
default_replica_path / default_replica_name (/clickhouse/tables/{uuid}/{shard}, {replica}; the test databases are Replicated, see run_stateless.sh), as Replicated does.
CREATE TEMPORARY TABLE is not rewritten: temporary tables cannot use Shared engines.
"""
import difflib
import re
import uuid
import socket
import sys

# ---- lexer: splits SQL into code, string, quoted identifier and comment segments ----

CODE, STRING, IDENT, COMMENT = "code", "string", "ident", "comment"


def segments(text):
    """List of (kind, text). Concatenating the texts gives the input back."""
    out = []
    i, n, start = 0, len(text), 0

    def flush(end):
        if end > start:
            out.append((CODE, text[start:end]))

    while i < n:
        c = text[i]
        if c == "-" and text.startswith("--", i):
            flush(i)
            j = text.find("\n", i)
            j = n if j < 0 else j
            out.append((COMMENT, text[i:j]))
            i = start = j
        elif c == "/" and text.startswith("/*", i):
            flush(i)
            depth, j = 1, i + 2
            while j < n and depth:
                if text.startswith("/*", j):
                    depth, j = depth + 1, j + 2
                elif text.startswith("*/", j):
                    depth, j = depth - 1, j + 2
                else:
                    j += 1
            out.append((COMMENT, text[i:j]))
            i = start = j
        elif c in "'\"`":
            flush(i)
            j = i + 1
            while j < n:
                if text[j] == "\\":
                    j += 2
                elif text[j] == c:
                    if j + 1 < n and text[j + 1] == c:  # doubled quote
                        j += 2
                    else:
                        j += 1
                        break
                else:
                    j += 1
            out.append((STRING if c == "'" else IDENT, text[i:j]))
            i = start = j
        else:
            i += 1
    flush(n)
    return out


def statements(segs):
    """Splits segments into statements at ';' in code. Each statement is a list of segments (the ';' stays with it)."""
    stmts, cur = [], []
    for kind, s in segs:
        if kind != CODE or ";" not in s:
            cur.append((kind, s))
            continue
        parts = s.split(";")
        for p in parts[:-1]:
            cur.append((CODE, p + ";"))
            stmts.append(cur)
            cur = []
        if parts[-1]:
            cur.append((CODE, parts[-1]))
    if cur:
        stmts.append(cur)
    return stmts


def code_view(segs):
    """The code with strings replaced by '' and comments by a space: for keyword searches."""
    return "".join(s if k == CODE else ("''" if k == STRING else (s if k == IDENT else " ")) for k, s in segs)


# ---- engine mapping ----

# Engines that are rewritten. Group 1: Replicated prefix, group 2: Replacing.
ENGINE_RE = re.compile(r"(?i:\bENGINE\b)(\s*=?\s*)(Replicated)?(Replacing)?MergeTree\b")
# MergeTree variants that have no Shared engine in our build (any prefix).
OTHER_MT_RE = re.compile(r"\b(?:Replicated|Shared)?(?:Summing|Aggregating|Collapsing|VersionedCollapsing|Graphite|Coalescing)MergeTree\b")
DEFAULT_ENGINE_RE = re.compile(r"(?i:\bdefault_table_engine\b)\s*=\s*$")
DEFAULT_ENGINE_VALUES = {"MergeTree", "ReplacingMergeTree", "ReplicatedMergeTree", "ReplicatedReplacingMergeTree"}
TEMP_TABLE_RE = re.compile(r"^\s*CREATE\s+(?:OR\s+REPLACE\s+)?TEMPORARY\s+TABLE\b", re.I)


def shared_name(replacing):
    return "Shared" + ("Replacing" if replacing else "") + "MergeTree"


# CREATE DATABASE: as clickhouse-test does in the cloud (every database is a Shared one there), the engine of the test is
# replaced by a Replicated database with its own path, so that tables without arguments get {uuid} paths as in the cloud.
CREATE_DB_RE = re.compile(r"^(\s*CREATE\s+DATABASE\s+(?:IF\s+NOT\s+EXISTS\s+)?(?:`[^`]*`|\{[^}]*\}|[^\s;]+))"
                          r"(\s+ENGINE\s*=?\s*\w+\s*(?:\((?:[^()]|\([^()]*\))*\))?)?", re.I)


def rewrite_create_database(stmt_text):
    m = CREATE_DB_RE.match(stmt_text)
    if not m:
        return None
    engine = f" ENGINE = Replicated('/test/clickhouse/db/{uuid.uuid4()}', '{{shard}}', '{{replica}}')"
    rest = stmt_text[m.end():]
    return m.group(1) + engine + (" " if rest[:1] and not rest[:1].isspace() and rest[:1] != ";" else "") + rest


SHARED_CALL_RE = re.compile(r"\bShared(?:Replacing)?MergeTree\s*\(")


def split_top_level_args(text, start):
    """Parses the arguments of the call whose '(' is at `start`: returns ([(arg_start, arg_end)], index of ')') or None."""
    args, depth, quote, i, arg_start = [], 0, None, start, start + 1
    while i < len(text):
        c = text[i]
        if quote:
            if c == "\\":
                i += 2
                continue
            if c == quote:
                quote = None
        elif c in "'`\"":
            quote = c
        elif c == "(":
            depth += 1
        elif c == ")":
            depth -= 1
            if depth == 0:
                if text[arg_start:i].strip():
                    args.append((arg_start, i))
                return args, i
        elif c == "," and depth == 1:
            args.append((arg_start, i))
            arg_start = i + 1
        i += 1
    return None


def strip_shared_zk_args(text):
    """As `_remove_rmt_parameters` of clickhouse-test: Shared...MergeTree('path', 'replica'[, args]) -> Shared...MergeTree([args]),
    so that the table gets the default path of its database (a Replicated one: {uuid} paths), as in the cloud."""
    out, pos = [], 0
    for m in SHARED_CALL_RE.finditer(text):
        if m.start() < pos:
            continue
        parsed = split_top_level_args(text, m.end() - 1)
        if not parsed:
            continue
        args, close = parsed
        literals = [text[a:b].strip() for a, b in args[:2]]
        if len(literals) == 2 and all(x[:1] in ("'", "\\") for x in literals):
            rest = [text[a:b].strip() for a, b in args[2:]]
            out.append(text[pos:m.end()] + ", ".join(rest) + ")")
            pos = close + 1
    out.append(text[pos:])
    return "".join(out)


def rewrite_sql(text, databases=True):
    """Rewrites the engines of the tables, and (if `databases`) the engines of the databases that the test creates."""
    out = []
    for stmt in statements(segments(text)):
        if databases and re.match(r"\s*CREATE\s+DATABASE\b", code_view(stmt), re.I):
            rewritten = rewrite_create_database("".join(s for _, s in stmt))
            if rewritten is not None:
                out.append(rewritten)
                continue
        if TEMP_TABLE_RE.search(code_view(stmt)):
            out.extend(s for _, s in stmt)
            continue
        prev_code = ""
        stmt_out = []
        for kind, s in stmt:
            if kind == CODE:
                s = ENGINE_RE.sub(lambda m: m.string[m.start():m.start(1)] + m.group(1) + shared_name(m.group(3)), s)
                prev_code = s
            elif kind == STRING and DEFAULT_ENGINE_RE.search(prev_code) and s[1:-1] in DEFAULT_ENGINE_VALUES:
                s = "'" + shared_name("Replacing" in s) + "'"
            stmt_out.append(s)
        out.append(strip_shared_zk_args("".join(stmt_out)) if databases else "".join(stmt_out))
    return "".join(out)


# ---- output normalization (inverse of the rewrite, applied to both the output and the reference) ----

_Q = r"\\*'"  # a quote, possibly escaped (TSV output escapes ' as \')
_ZK_ARGS_RE = re.compile(r"\b(?:Shared|Replicated)((?:Replacing)?MergeTree)\(" + _Q + r"[^']*?" + _Q + r",\s*" + _Q + r"[^']*?" + _Q + r"(?:,\s*)?")
_PREFIX_RE = re.compile(r"\b(?:Shared|Replicated)((?:Replacing)?MergeTree)\b")
_EMPTY_ARGS_RE = re.compile(r"\b((?:Replacing)?MergeTree)\(\)")


def normalize(text):
    text = _ZK_ARGS_RE.sub(r"\1(", text)
    text = _PREFIX_RE.sub(r"\1", text)
    return _EMPTY_ARGS_RE.sub(r"\1", text)


def clickhouse_test_replacements(data, database, port, server_path):
    """The replacements clickhouse-test does in the stdout of every test (run_single_test)."""
    pairs = [
        (database, "default"),
        (socket.gethostname(), "localhost"),
        (f"PORT {port}", "PORT 9000"),
        (f"localhost\t{port}", "localhost\t9000"),
        (server_path.rstrip("/"), "/var/lib/clickhouse"),
    ]
    for a, b in pairs:
        if a:
            data = data.replace(a.encode(), b.encode())
    return data


def compare(stdout_path, reference_path, diff_path, database, port, server_path):
    with open(stdout_path, "rb") as f:
        got_b = clickhouse_test_replacements(f.read(), database, port, server_path)
    with open(stdout_path, "wb") as f:
        f.write(got_b)
    with open(reference_path, "rb") as f:
        want_b = f.read()
    if got_b == want_b:
        return 0
    got, want = got_b.decode("utf-8", "replace"), want_b.decode("utf-8", "replace")
    got_n, want_n = normalize(got), normalize(want)
    if got_n == want_n:
        return 3
    diff = difflib.unified_diff(want_n.splitlines(True), got_n.splitlines(True), "reference", "stdout", n=1)
    with open(diff_path, "w", encoding="utf-8") as f:
        f.writelines(diff)
    return 1


def main(argv):
    if len(argv) == 3 and argv[1] == "rewrite":
        # latin-1 keeps every byte as it is (some tests have bytes that are not UTF-8); the regexes are ASCII
        with open(argv[2], encoding="latin-1") as f:
            sys.stdout.buffer.write(rewrite_sql(f.read()).encode("latin-1"))
        return 0
    if len(argv) == 8 and argv[1] == "compare":
        return compare(*argv[2:8])
    sys.stderr.write(__doc__)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv))
