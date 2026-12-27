"""Compare the number of visible messages in two stable chat histories."""
from pathlib import Path

import mock_paginated_import as indexer
import nexus_sync as ns


def message_count(path: Path) -> int:
    summary = indexer._expected_visible_messages(path, ordered=True)
    return _count(path, summary)


def _count(path, summary):
    if not summary.mixed:
        return summary.visible_count
    entries = (summary.expected() if summary.prefix is not None else
               indexer._expected_visible_messages(path, subagent=summary.subagent))
    return sum(count for tag, count in entries.items() if tag.startswith(('user:', 'assistant:')))


def choose(source: Path, target: Path, source_root: str, target_root: str, *, subagent: bool = False) -> str:
    """Return the side with more messages, or defer a divergent tie."""
    a = indexer._expected_visible_messages(source, subagent=subagent, ordered=True)
    b = indexer._expected_visible_messages(target, subagent=subagent, ordered=True)
    return compare(source, target, source_root, target_root, a, b)


def compare(source, target, source_root, target_root, a, b):
    subagent = a.subagent
    left = _count(source, a)
    right = _count(target, b)
    if subagent and left == right:
        relation = ns._path_adjusted_relation(source, target, source_root, target_root)
        if relation == 'INCOMING_EXTENDS_AFTER_PATH_MAPPING': return 'SOURCE_MORE'
        if relation == 'LOCAL_EXTENDS_AFTER_PATH_MAPPING': return 'TARGET_MORE'
        if relation == 'EQUIVALENT_AFTER_PATH_MAPPING': return 'EQUAL'
        return 'TIE'
    if not left and not right:
        raise ns.SyncError('No comparable visible messages')
    if left > right: return 'SOURCE_MORE'
    if right > left: return 'TARGET_MORE'
    if a.order.digest() == b.order.digest():
        if not (a.mixed or b.mixed) or (
                indexer._expected_visible_messages(source) == indexer._expected_visible_messages(target)):
            return 'EQUAL'
    relation = ns._path_adjusted_relation(source, target, source_root, target_root)
    return 'EQUAL' if relation == 'EQUIVALENT_AFTER_PATH_MAPPING' else 'TIE'
