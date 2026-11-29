"""Bounded selections of compatible pipeline-local split windows.

This module searches the windows of a supplied plan document; it does not choose
the original binary tree, gather statistics, or execute SQL.  Each native shared
producer is its own scope.  References keep their producer and occurrence names
when that producer's complete body is rewritten.
"""

from __future__ import annotations

from collections import defaultdict
from copy import deepcopy
from itertools import combinations

from . import planner


def scopes(document):
    """Return the root and every native producer body without expanding refs."""
    if "root" not in document:
        raise ValueError("A plan document must contain a root")
    result = {"root": document["root"]}
    producers = document.get("producers", {})
    if not isinstance(producers, dict):
        raise ValueError("Document producers must be a mapping")
    for producer_id, producer in producers.items():
        if not isinstance(producer_id, str) or producer_id == "root":
            raise ValueError("Producer IDs must be strings distinct from root")
        if "body" not in producer:
            raise ValueError(f"Producer {producer_id!r} has no body")
        result[producer_id] = producer["body"]
    return result


def enumerate_document_windows(document):
    """Enumerate windows independently inside the root and native producers.

    ``path`` and ``local_path`` address the original body of the indicated
    ``scope``.  ``global_id`` is only a label; it is never used as a cache key.
    """
    result = []
    for scope_id, body in scopes(document).items():
        for window in planner.enumerate_windows(body):
            path = tuple(window["path"])
            result.append({
                **window,
                "scope": scope_id,
                "path": path,
                "local_path": path,
                "global_id": f"{scope_id}:{window['id']}",
            })
    global_ids = [window["global_id"] for window in result]
    if len(global_ids) != len(set(global_ids)):
        raise ValueError("Window IDs must be unique across all document scopes")
    return result


def _consumed_operators(path):
    """A window replaces its outer join and the immediately preceding join."""
    path = tuple(path)
    return {path, path + ("left",)}


def _atom_builds(window):
    return (window["first"]["op"] == "atom" and
            window["second"]["op"] == "atom")


def _priority(window):
    # Leaf build inputs avoid materializing complex producers for degree scans.
    # Deep windows then take priority, while scope/path make ties reproducible.
    atom_count = sum(window[key]["op"] == "atom"
                     for key in ("first", "second"))
    return (-atom_count, -len(window["path"]),
            window["scope"], tuple(window["path"]))


def _selection(windows):
    result = defaultdict(set)
    for window in windows:
        result[window["scope"]].add(tuple(window["path"]))
    return dict(result)


def _maximal_compatible(windows):
    chosen = []
    consumed = defaultdict(set)
    for window in sorted(windows, key=_priority):
        scope_id = window["scope"]
        operators = _consumed_operators(window["path"])
        if operators.isdisjoint(consumed[scope_id]):
            chosen.append(window)
            consumed[scope_id].update(operators)
    return chosen


def _fingerprint(selection):
    return tuple(sorted((scope_id, tuple(sorted(tuple(path) for path in paths)))
                        for scope_id, paths in selection.items() if paths))


def _compatible_subset(windows):
    consumed = defaultdict(set)
    for window in windows:
        operators = _consumed_operators(window["path"])
        scope_id = window["scope"]
        if not operators.isdisjoint(consumed[scope_id]):
            return False
        consumed[scope_id].update(operators)
    return True


def candidate_selections(document, budget=16):
    """Return at most ``budget`` distinct, compatible selections.

    The order is no split, every eligible single (leaf builds/deeper windows
    first), greedy maximal selections, combinations within each pipeline, and
    global compatible subsets in increasing size until the budget is full.
    Thus every single is retained whenever the budget supports all singles.
    Compatible nested windows are allowed inside a completed pivot/build input;
    windows sharing either of the two replaced join operators are excluded.
    This is a bounded proposal set, not an exhaustive subset enumeration.
    """
    if not isinstance(budget, int) or isinstance(budget, bool) or budget < 1:
        raise ValueError("The candidate budget must be a positive integer")
    eligible = sorted((window for window in enumerate_document_windows(document)
                       if window["eligible"]), key=_priority)

    def proposals():
        yield "no_split", {}
        for index, window in enumerate(eligible):
            yield f"single_{index:03d}", _selection([window])
        yield "greedy_all", _selection(_maximal_compatible(eligible))
        atoms = [window for window in eligible if _atom_builds(window)]
        yield "greedy_atoms", _selection(_maximal_compatible(atoms))

        pipelines = defaultdict(list)
        for window in eligible:
            pipelines[(window["scope"], window["pipeline"])].append(window)
        for index, key in enumerate(sorted(pipelines)):
            windows = pipelines[key]
            yield f"pipeline_{index:03d}", _selection(_maximal_compatible(windows))
            leaf_windows = [window for window in windows if _atom_builds(window)]
            yield f"pipeline_atoms_{index:03d}", _selection(
                _maximal_compatible(leaf_windows))
            for pair_index, pair in enumerate(combinations(windows, 2)):
                first, second = pair
                if _consumed_operators(first["path"]).isdisjoint(
                        _consumed_operators(second["path"])):
                    yield f"pipeline_pair_{index:03d}_{pair_index:03d}", _selection(pair)
        # Windows from distinct native producers/pipelines can be combined with
        # either of two mutually exclusive choices on another pipeline.  A
        # single greedy maximal set does not cover both such combinations.
        for size in range(2, len(eligible) + 1):
            for index, subset in enumerate(combinations(eligible, size)):
                if _compatible_subset(subset):
                    yield f"compatible_{size:03d}_{index:03d}", _selection(subset)

    result, seen = {}, set()
    for name, selection in proposals():
        fingerprint = _fingerprint(selection)
        if fingerprint in seen:
            continue
        result[name] = selection
        seen.add(fingerprint)
        if len(result) >= budget:
            break
    return result


def apply_selection(document, selection):
    """Deep-copy a document and rewrite only its selected original scopes.

    Producer IDs, reference mappings, declared materialization/project flags and
    other document metadata remain intact.  Rewriting a shared producer changes
    its single complete definition; it does not copy or reroute its consumers.
    """
    original_scopes = scopes(document)
    unknown = set(selection) - set(original_scopes)
    if unknown:
        raise ValueError(f"Unknown selection scopes: {sorted(unknown)!r}")
    result = deepcopy(document)
    for scope_id, paths in selection.items():
        selected = {tuple(path) for path in paths}
        original = original_scopes[scope_id]
        rewritten = planner.rewrite(original, selected)

        def qualify_inserted_windows(before, after, path=()):
            # Existing split producers are boundaries.  Only freshly inserted
            # windows receive a document-scoped label; existing IDs stay intact.
            if before["op"] != "join":
                return
            if path in selected:
                local_id = ".".join(path) if path else "root"
                after["window_id"] = f"{scope_id}:{local_id}"
                qualify_inserted_windows(before["left"]["left"],
                                         after["pivot"], path + ("left", "left"))
                qualify_inserted_windows(before["left"]["right"],
                                         after["first"], path + ("left", "right"))
                qualify_inserted_windows(before["right"],
                                         after["second"], path + ("right",))
            else:
                qualify_inserted_windows(before["left"], after["left"],
                                         path + ("left",))
                qualify_inserted_windows(before["right"], after["right"],
                                         path + ("right",))

        qualify_inserted_windows(original, rewritten)
        if scope_id == "root":
            result["root"] = rewritten
        else:
            result["producers"][scope_id]["body"] = rewritten
    return result
