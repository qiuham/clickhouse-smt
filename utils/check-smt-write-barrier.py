#!/usr/bin/env python3
"""Finds the Keeper writes of SharedMergeTree that do not use the write barrier of the table.

Everything a server writes under the table in Keeper goes through SharedMergeTreeWriteBarrier (tryFencedMulti, fencedCreate, ...),
so that nothing is written once the removal of the table has begun (G23 design 5.4). The direct calls that remain are listed in
ALLOWED with the reason why they do not need it, as (file, function, call): how many there are. A new direct call, or one that is
gone, makes the check fail: use the barrier, or add the call here with a reason.

Usage: check-smt-write-barrier.py [root of the repository]
"""

import collections
import pathlib
import re
import sys

ROOT = pathlib.Path(sys.argv[1]) if len(sys.argv) > 1 else pathlib.Path(__file__).resolve().parent.parent
STORAGES = ROOT / "src" / "Storages"

# Also a call broken over several lines.
CALL = re.compile(
    r"(?P<receiver>\w+(?:\(\))?)\s*(?:->|\.)\s*(?P<method>"
    r"(?:multi|create|set|remove)|createIfNotExists|createOrUpdate|createAncestors|removeRecursive|deleteEphemeralNodeIfContentMatches"
    r"|try(?:Multi|Create|Set|Remove|RemoveRecursive|Commit|CommitTransaction)(?:NoThrow)?"
    r"|async(?:Try)?(?:Multi|Create|Set|Remove|RemoveRecursive)(?:NoThrow)?)\s*\("
    r"|(?P<holder>EphemeralNodeHolder::(?:create|tryCreate|createSequential)|EphemeralNodeGuard::tryCreateNode)\s*\("
)
# `set`, `create` and `remove` are common names. Whatever they are called for is taken for a Keeper client, except these.
COMMON = {"set", "create", "remove"}
NOT_KEEPER = re.compile(r"(?:reported_\w+|(?:min|max)_(?:active|inactive|total)|\w+_event|condemned_leftovers|holders)$")

REMOVES_ONLY = "only checks and removals: creates nothing, and it does not matter if the table is removed at the same time"
OWN_BARRIER = "the function adds the barrier to the requests itself"
DROP = "the removal of the table itself: checks the instance of the root and `dropped/lock`"
NOT_UNDER_TABLE = "not under the root of the table"
CREATES_ROOT = "the root of the table is created by this very multi, there is no instance to check yet"

ALLOWED = {
    ("SharedMergeTree/SharedMergeTreeWriteBarrier.cpp", "tryFencedMultiImpl", "tryMulti"): (1, "the barrier"),
    ("SharedMergeTree/DatabaseDDLOperations.cpp", "KeeperProof::create", "create"): (1, NOT_UNDER_TABLE + ": the task of the Replicated database"),
    ("SharedMergeTree/DatabaseDDLOperations.cpp", "DatabaseDDLOperations::~DatabaseDDLOperations", "tryRemove"): (1, NOT_UNDER_TABLE + ": the task of the Replicated database"),
    ("SharedMergeTree/ReduceBlockingPartsTask.cpp", "ReduceBlockingPartsTask::removeDeduplicationHashes", "tryMulti"): (1, REMOVES_ONLY),
    ("SharedMergeTree/SharedMergeTreeMergeMutateTask.cpp", "SharedMergeTreeMergeMutateTask::commit", "set"): (1, "only in a fail point"),
    ("SharedMergeTree/SharedMergeTreeMergeMutateTask.cpp", "SharedMergeTreeMergeMutateTask::commit", "tryCommitTransaction"): (1, OWN_BARRIER),
    ("SharedMergeTree/SharedMergeTreePartitionCommands.cpp", "commitCommand", "tryCommit"): (1, OWN_BARRIER),
    ("SharedMergeTree/SharedMergeTreePartitionCommands.cpp", "commitCommand", "tryMulti"): (1, OWN_BARRIER),
    ("SharedMergeTree/SharedMergeTreePartsRemover.cpp", "SharedMergeTreePartsRemover::removeDirectory", "tryCommit"): (1, REMOVES_ONLY),
    ("SharedMergeTree/SharedMergeTreePartsRemover.cpp", "SharedMergeTreePartsRemover::removeDirectory", "tryMulti"): (1, REMOVES_ONLY),
    ("SharedMergeTree/SharedMergeTreePartsRemover.cpp", "SharedMergeTreePartsRemover::releaseLock", "tryMulti"): (1, REMOVES_ONLY),
    ("SharedMergeTree/SharedMergeTreePartsUpdateLeader.cpp", "SharedMergeTreePartsUpdateLeader::resetState", "tryRemove"): (1, REMOVES_ONLY),
    ("SharedMergeTree/SharedMergeTreePartsUpdateLeader.cpp", "SharedMergeTreePartsUpdateLeader::update", "tryRemove"): (3, REMOVES_ONLY),
    ("SharedMergeTree/SharedMergeTreeRestartingThread.cpp", "SharedMergeTreeRestartingThread::activateReplica", "deleteEphemeralNodeIfContentMatches"): (1, REMOVES_ONLY),
    ("SharedMergeTree/SharedMergeTreeRestartingThread.cpp", "SharedMergeTreeRestartingThread::activateReplica", "multi"): (1, REMOVES_ONLY),
    ("SharedMergeTree/SharedMergeTreeSink.cpp", "SharedMergeTreeSink::commitPart", "tryCommitTransaction"): (1, OWN_BARRIER),
    ("SharedMergeTree/SharedMergeTreeSink.cpp", "SharedMergeTreeSink::clearOldMemoIds", "tryMulti"): (2, REMOVES_ONLY),
    ("SharedMergeTree/SharedMergeTreeSink.cpp", "SharedMergeTreeSink::resolveConflicts", "tryMulti"): (2, REMOVES_ONLY + ": deduplication hashes"),
    ("SharedMergeTree/SharedMergeTreeSinkPatch.cpp", "SharedMergeTreeSinkPatch::commit", "tryCommit"): (1, OWN_BARRIER),
    ("SharedMergeTree/SharedMergeTreeSnapshotMount.cpp", "StorageSharedMergeTree::tryCreateSnapshotMountTable", "createAncestors"):
        (1, NOT_UNDER_TABLE + ": the parents of the root"),
    ("SharedMergeTree/SharedMergeTreeSnapshotMount.cpp", "StorageSharedMergeTree::tryCreateSnapshotMountTable", "tryMulti"): (1, CREATES_ROOT),
    ("SharedMergeTree/SharedMergeTreeSnapshotMount.cpp", "removeSnapshotMountPinAndHolders", "tryMulti"): (1, DROP),
    ("SharedMergeTree/SharedMergeTreeTableRemoval.cpp", "TableRemover", "tryMulti"): (1, DROP),
    ("SharedMergeTree/SharedMergeTreeTableRemoval.cpp", "TableRemover", "tryCommit"): (1, DROP),
    ("SharedMergeTree/SharedMergeTreeTableRemoval.cpp", "removeLeftoversOfDroppedTable", "EphemeralNodeGuard::tryCreateNode"): (1, DROP),
    ("StorageSharedMergeTree.cpp", "establishSnapshotPartLock", "tryMulti"): (2, NOT_UNDER_TABLE + ": the snapshot locks"),
    ("StorageSharedMergeTree.cpp", "establishSnapshotPartLock", "tryCreate"): (1, NOT_UNDER_TABLE + ": the snapshot locks"),
    ("StorageSharedMergeTree.cpp", "StorageSharedMergeTree::backupData", "tryCreate"): (1, NOT_UNDER_TABLE + ": the snapshot table root"),
    ("StorageSharedMergeTree.cpp", "StorageSharedMergeTree::clearReplicaFlagsAdvertisement", "multi"): (1, REMOVES_ONLY),
    ("StorageSharedMergeTree.cpp", "StorageSharedMergeTree::createTableAndReplicaIfNotExist", "createAncestors"):
        (1, NOT_UNDER_TABLE + ": the parents of the root"),
    ("StorageSharedMergeTree.cpp", "StorageSharedMergeTree::createTableAndReplicaIfNotExist", "tryMulti"): (1, CREATES_ROOT),
    ("StorageSharedMergeTree.cpp", "StorageSharedMergeTree::dropReplica", "multi"): (1, DROP),
    ("StorageSharedMergeTree.cpp", "StorageSharedMergeTree::dropReplica", "tryRemove"): (1, DROP),
    ("StorageSharedMergeTree.cpp", "StorageSharedMergeTree::dropReplica", "trySet"): (1, DROP),
    ("StorageSharedMergeTree.cpp", "StorageSharedMergeTree::dropTableWithoutReplicas", "tryMulti"): (1, DROP),
    ("StorageSharedMergeTree.cpp", "StorageSharedMergeTree::tryReleaseBlockNumberLock", "tryMulti"): (1, REMOVES_ONLY),
}


def find_calls():
    files = sorted((STORAGES / "SharedMergeTree").glob("*.cpp")) + sorted((STORAGES / "SharedMergeTree").glob("*.h"))
    files += [STORAGES / "StorageSharedMergeTree.cpp", STORAGES / "StorageSharedMergeTree.h"]
    for path in files:
        name = str(path.relative_to(STORAGES))
        lines = path.read_text().splitlines()
        functions = []
        function = "?"
        for line in lines:
            if line and line[0] not in " \t#/{}" and "(" in line and (found := re.search(r"([\w:~]+)\(", line)):
                function = found.group(1)
            elif found := re.match(r"class (\w+)$", line):
                function = found.group(1)  # The methods are defined inside.
            functions.append(function)
        code = "\n".join(line.split("//")[0] for line in lines)
        for match in CALL.finditer(code):
            receiver, call = match.group("receiver"), match.group("method") or match.group("holder")
            if call in COMMON and NOT_KEEPER.match(receiver):
                continue
            if call == "removeRecursive" and receiver == "transaction":
                continue  # The files, by a transaction of the disk.
            start = match.start("method") if match.group("method") else match.start("holder")
            number = code.count("\n", 0, start)
            yield name, functions[number], call, number + 1, lines[number].strip()


def main():
    found = collections.defaultdict(list)
    for name, function, call, number, line in find_calls():
        found[(name, function, call)].append((number, line))

    problems = []
    for key, places in found.items():
        expected = ALLOWED.get(key, (0, ""))[0]
        if len(places) != expected:
            listed = "\n".join(f"    src/Storages/{key[0]}:{number}: {line}" for number, line in places)
            problems.append(f"{key[2]} in {key[0]} ({key[1]}): {len(places)} direct calls, {expected} are allowed\n{listed}")
    for key, (expected, _) in ALLOWED.items():
        if key not in found:
            problems.append(f"{key[2]} in {key[0]} ({key[1]}): no direct calls, {expected} are listed: remove it from the list")

    if problems:
        print("Keeper writes of SharedMergeTree without the write barrier (SharedMergeTreeWriteBarrier.h):\n")
        print("\n".join(problems))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
