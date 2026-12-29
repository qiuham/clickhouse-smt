#!/usr/bin/env python3
"""Verifies that only CatalogStore::buildCommit writes `uuids` and the history of the Shared Catalog.

The servers follow the catalog by one rule: every visible commit sets `<root>/uuids` exactly once and creates exactly one node of the
history (G23 design 2.6). A write of either of them somewhere else breaks it silently. So in the code of the catalog:

 1. the paths of the two are used in a write request, or in a direct write, only by the functions in ALLOWED, and as often as there;
 2. nobody else spells these paths by hand.

Usage: check-shared-catalog-commit.py [root of the repository]
"""

import collections
import pathlib
import re
import sys

ROOT = pathlib.Path(sys.argv[1]) if len(sys.argv) > 1 else pathlib.Path(__file__).resolve().parent.parent
SOURCE_DIRS = ("src", "programs")

# (file, function): {path: how many writes}, the reason.
ALLOWED = {
    ("src/Interpreters/SharedCatalog/SharedCatalogStore.cpp", "CatalogStore::buildCommit"): (
        {"uuids": 1, "history": 1}, "the commit"),
    ("src/Interpreters/SharedCatalog/SharedCatalogKeeper.cpp", "initializeCatalogRoot"): (
        {"uuids": 1, "history": 1}, "creates the empty nodes: version 0, no entries"),
}

# Removes only the oldest entries, by its argument.
TRIMMER = ("src/Interpreters/SharedCatalog/SharedCatalogHistory.cpp", "trimCatalogHistory")

WRITE = re.compile(
    r"\b(?:make(?:Create|Set|Remove|RemoveRecursive)Request"
    r"|(?:(?:->|\.)\s*(?:try|async|asyncTry)?(?:[cC]reate|[sS]et|[rR]emove|createIfNotExists|createOrUpdate|[rR]emoveRecursive"
    r"|removeChildren|removeChildrenRecursive|tryRemoveChildrenRecursive)(?:NoThrow)?)"
    r"|\bcreate)\s*\(")
PATH = re.compile(r"\b(?P<path>uuids|history|newHistoryEntry|historyEntry)\s*\(")
BY_HAND = re.compile(r'"[^"\n]*/(?:uuids|history)(?:/[^"\n]*)?"|CATALOG_HISTORY_NODE_PREFIX')
BY_HAND_ALLOWED = {"src/Interpreters/SharedCatalog/SharedCatalogKeeper.h", "src/Interpreters/SharedCatalog/SharedCatalogKeeper.cpp",
                   "src/Interpreters/SharedCatalog/SharedCatalogHistory.h", "src/Interpreters/SharedCatalog/SharedCatalogHistory.cpp"}


def strip_comments(code):
    # Keeps the line numbers.
    code = re.sub(r"/\*.*?\*/", lambda match: re.sub(r"[^\n]", " ", match.group(0)), code, flags=re.S)
    return re.sub(r"(?m)//.*$", "", code)


def first_argument(code, begin):
    """The text of the first argument of a call; `begin` is after the opening parenthesis."""
    depth = 0
    for position in range(begin, len(code)):
        char = code[position]
        if char in "([{":
            depth += 1
        elif char in ")]}":
            if depth == 0:
                return code[begin:position]
            depth -= 1
        elif char == "," and depth == 0:
            return code[begin:position]
    return code[begin:]


def functions_by_line(code):
    result = []
    function = "?"
    for line in code.split("\n"):
        if line and line[0] not in " \t#/{})" and "(" in line and (found := re.search(r"([\w:~]+)\s*\(", line)):
            function = found.group(1)
        result.append(function)
    return result


def catalog_files():
    for directory in SOURCE_DIRS:
        for path in sorted((ROOT / directory).rglob("*")):
            if path.suffix not in (".cpp", ".h") or "tests" in path.parts:
                continue
            text = path.read_text(errors="replace")
            if "CatalogPaths" in text or any(name in path.name for name in ("SharedCatalog", "SharedDatabaseCatalog", "DatabaseShared")):
                yield str(path.relative_to(ROOT)), strip_comments(text)


def main():
    problems = []
    found = collections.defaultdict(collections.Counter)
    places = collections.defaultdict(list)
    files = 0
    for name, code in catalog_files():
        files += 1
        functions = functions_by_line(code)
        for match in WRITE.finditer(code):
            path = PATH.search(first_argument(code, match.end()))
            if not path:
                continue
            # A longer path is another node, e.g. `uuids() + "/" + name`.
            kind = "uuids" if path.group("path") == "uuids" else "history"
            line = code.count("\n", 0, match.start())
            found[(name, functions[line])][kind] += 1
            places[(name, functions[line])].append(line + 1)
        if name not in BY_HAND_ALLOWED:
            for match in BY_HAND.finditer(code):
                line = code.count("\n", 0, match.start()) + 1
                problems.append(f"{name}:{line}: a path of the catalog is spelled by hand, use CatalogPaths: {match.group(0)}")

    if not files:
        problems.append("no code of the Shared Catalog was found: is this the root of the repository?")
    for key, counts in found.items():
        expected = ALLOWED.get(key, ({}, ""))[0]
        if dict(counts) != expected:
            lines = ", ".join(map(str, places[key]))
            problems.append(f"{key[0]} ({key[1]}), lines {lines}: writes {dict(counts)}, allowed {expected}")
    for key, (expected, reason) in ALLOWED.items():
        if key not in found:
            problems.append(f"{key[0]} ({key[1]}): writes nothing, but {expected} is listed ({reason}): correct the list")

    # `trimCatalogHistory` gets the path as an argument, so its writes are recognised by the name of its argument.
    trimmer = strip_comments((ROOT / TRIMMER[0]).read_text())
    functions = functions_by_line(trimmer)
    for match in WRITE.finditer(trimmer):
        function = functions[trimmer.count("\n", 0, match.start())]
        if function != TRIMMER[1] or "makeRemoveRequest" not in match.group(0):
            problems.append(f"{TRIMMER[0]} ({function}): only {TRIMMER[1]} may change the history there, and only remove entries")

    if problems:
        print("The rule of the commits to the Shared Catalog is broken (SharedCatalogStore.h):\n")
        print("\n".join(problems))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
