#!/usr/bin/env python3
"""Print the comparison base for both test checks; use a disposable CI checkout."""
import argparse
import os
import re
import subprocess
import sys
import tempfile


def git(*args, **kwargs):
    return subprocess.run(['git', '--no-replace-objects', *args], check=True,
                          capture_output=True, text=True, **kwargs).stdout.strip()


def commit(ref):
    return git('rev-parse', '--verify', '--end-of-options', ref + '^{commit}')


def unique_merge_base(left, right):
    try:
        bases = git('merge-base', '--all', left, right).splitlines()
    except subprocess.CalledProcessError as error:
        if error.returncode != 1:
            raise
        bases = []
    if len(bases) != 1:
        raise ValueError(f'expected one merge base for {left} and {right}; found {len(bases)}')
    return bases[0]


def local_commit(tree, parent, message):
    identity = {**os.environ, 'GIT_AUTHOR_NAME': 'Test waste checks', 'GIT_AUTHOR_EMAIL': 'ci@example.invalid',
                'GIT_COMMITTER_NAME': 'Test waste checks', 'GIT_COMMITTER_EMAIL': 'ci@example.invalid'}
    return git('commit-tree', tree, '-p', parent, '-m', message, env=identity)


REGULAR_MODES = {b'100644', b'100755'}
CONTENT_CONFLICTS = {b'CONFLICT (contents)', b'CONFLICT (add/add)'}
DELETE_CONFLICT = b'CONFLICT (modify/delete)'


def merge_tree(base, imported, favor=None):
    options = ['-X', favor] if favor else []
    result = subprocess.run(['git', '--no-replace-objects', 'merge-tree', '--write-tree', '-z',
                             *options, base, imported], capture_output=True,
                            env={**os.environ, 'GIT_ATTR_SOURCE': base})
    if result.returncode not in (0, 1):
        raise ValueError(f'automatic upstream merge failed: {result.stderr[:1000]!r}')
    fields = result.stdout.split(b'\0')
    tree = fields[0]
    if not re.fullmatch(rb'[0-9a-f]{40}|[0-9a-f]{64}', tree):
        raise ValueError('invalid automatic upstream tree')
    if result.returncode == 0:
        return tree, {}, {}
    boundary = fields.index(b'', 1)
    stages = {}
    for row in fields[1:boundary]:
        header, path = row.split(b'\t', 1)
        mode, oid, stage = header.split()
        stage = int(stage)
        entries = stages.setdefault(path, {})
        if stage not in (1, 2, 3) or stage in entries:
            raise ValueError('invalid upstream conflict stages')
        entries[stage] = (mode, oid)
    conflicts = {}
    i = boundary + 1
    while i < len(fields) - 1:
        count = int(fields[i])
        paths = fields[i + 1:i + count + 1]
        kind = fields[i + count + 1]
        if kind.startswith(b'CONFLICT'):
            if len(paths) != 1 or kind not in CONTENT_CONFLICTS | {DELETE_CONFLICT}:
                raise ValueError(f'unsupported automatic upstream conflict: {kind!r} at {paths!r}')
            conflicts.setdefault(paths[0], set()).add(kind)
        i += count + 3
    if not stages or i != len(fields) - 1 or stages.keys() != conflicts.keys():
        raise ValueError('could not match automatic upstream conflicts to exact paths')
    for path, entries in stages.items():
        if any(mode not in REGULAR_MODES for mode, _ in entries.values()):
            raise ValueError(f'unsupported non-regular file conflict: {path!r}')
        if conflicts[path] <= CONTENT_CONFLICTS:
            if entries.keys() not in ({1, 2, 3}, {2, 3}):
                raise ValueError(f'could not match both sides for content conflict: {path!r}')
        elif conflicts[path] != {DELETE_CONFLICT} or entries.keys() not in ({1, 2}, {1, 3}):
            raise ValueError(f'could not match one side for modify/delete conflict: {path!r}')
    return tree, stages, conflicts


def tree_entries(tree, paths):
    data = subprocess.check_output(['git', '--no-replace-objects', 'ls-tree', '-r', '-z', tree])
    entries = {}
    for row in data.split(b'\0')[:-1]:
        header, path = row.split(b'\t', 1)
        if path in paths:
            mode, _, oid = header.split()
            if mode not in REGULAR_MODES:
                raise ValueError(f'unsupported non-regular file in conflict resolution: {path!r}')
            entries[path] = (mode, oid)
    return entries


def distance(entry, candidate):
    if entry == candidate:
        return 0
    if candidate is None:
        return 1
    mode, old = entry
    current_mode, new = candidate
    if old == new:
        return int(mode != current_mode)
    output = git('diff', '--no-ext-diff', '--no-textconv', '--numstat', old, new, '--')
    added, deleted = output.split('\t', 2)[:2]
    if not added.isdecimal() or not deleted.isdecimal():
        raise ValueError('cannot compare a non-text conflict resolution')
    return int(added) + int(deleted) + int(mode != current_mode)


def resolved_baseline(base, imported, head, stages, conflicts):
    """Build a marker-free, per-path baseline from the fixed range endpoints."""
    ours, pending_ours, _ = merge_tree(base, imported, 'ours')
    theirs, pending_theirs, _ = merge_tree(base, imported, 'theirs')
    deleted = {path for path, kinds in conflicts.items() if kinds == {DELETE_CONFLICT}}
    if pending_ours.keys() != deleted or pending_theirs.keys() != deleted:
        raise ValueError('could not construct marker-free versions of the upstream conflicts')
    entries_ours = tree_entries(ours, stages)
    entries_theirs = tree_entries(theirs, stages)
    entries_head = tree_entries(head, stages)
    updates = []
    exact = edited = 0
    for path, sides in stages.items():
        candidate = entries_head.get(path)
        if path in deleted:
            projections = [sides.get(2) or sides[3]]
        else:
            if path not in entries_ours or path not in entries_theirs:
                raise ValueError(f'missing clean merge projection: {path!r}')
            projections = [entries_ours[path], entries_theirs[path]]
        if candidate in (*projections, sides.get(2), sides.get(3)):
            chosen = candidate
            exact += 1
        else:
            chosen = min(projections, key=lambda entry: distance(entry, candidate))
            edited += 1
        if chosen != entries_ours.get(path):
            mode, oid = chosen if chosen else (b'0', b'0' * len(ours))
            updates.append(mode + b' ' + oid + b'\t' + path + b'\0')
    print(f'Upstream conflict baseline: {exact} exact side choices; {edited} edited conflict paths', file=sys.stderr)
    if not updates:
        return ours.decode()
    with tempfile.TemporaryDirectory(prefix='test-waste-index-') as scratch:
        env = {**os.environ, 'GIT_INDEX_FILE': os.path.join(scratch, 'index')}
        git('read-tree', ours, env=env)
        subprocess.run(['git', '--no-replace-objects', 'update-index', '-z', '--index-info'],
                       input=b''.join(updates), check=True, env=env, capture_output=True)
        return git('write-tree', env=env)


def comparison_base(base, upstream):
    if git('rev-parse', '--is-shallow-repository') != 'false':
        raise ValueError('complete Git history is required')
    head = commit('HEAD')
    base = commit(base)
    upstream = commit(upstream)
    if unique_merge_base(base, head) != base:
        raise ValueError('range base must be an ancestor of the tested commit')
    imported = unique_merge_base(head, upstream)
    if unique_merge_base(base, imported) == imported:
        print(f'Fork test range: {base}..{head}; no new upstream history ({imported})', file=sys.stderr)
        return base

    merged, stages, conflicts = merge_tree(base, imported)
    tree = resolved_baseline(base, imported, head, stages, conflicts) if stages else merged.decode()

    if tree == git('rev-parse', base + '^{tree}'):
        print(f'Fork test range: {base}..{head}; upstream {imported} does not change the baseline tree',
              file=sys.stderr)
        return base

    if git('rev-parse', '--abbrev-ref', 'HEAD') != 'HEAD':
        raise ValueError('detach HEAD before preparing an upstream comparison')
    if git('status', '--porcelain', '--untracked-files=no'):
        raise ValueError('upstream comparison requires a clean candidate checkout')
    baseline = local_commit(tree, base, 'Automatic upstream baseline')
    candidate = local_commit(git('rev-parse', head + '^{tree}'), baseline, 'Tested candidate tree')
    git('switch', '--detach', candidate)
    print(f'Fork test range: {base}..{head}; upstream {imported}; compare {baseline}..{candidate}',
          file=sys.stderr)
    return baseline


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--base', required=True)
    parser.add_argument('--upstream', required=True)
    args = parser.parse_args()
    try:
        print(comparison_base(args.base, args.upstream))
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        detail = repr(error.stderr.strip()) if isinstance(error, subprocess.CalledProcessError) and error.stderr else str(error)
        print(f'Fork test range: ERROR: {detail or error}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
