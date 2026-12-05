#!/usr/bin/env python3
"""Per-file Python test ratchet: BASE vs --head REF, or the working tree.

No numeric baseline. Working-tree mode includes staged and untracked files.
Keep-listed guards may add cases/files, but never more mocks/sleeps/skips/retries.
"""
import argparse
import ast
import fnmatch
import os
from pathlib import Path
import re
import subprocess
import sys

KEEP = '.github/ci/keep-list.txt'
CLASSES = {'trace', 'saved-work', 'credential', 'money', 'access', 'race', 'pure'}
FIXES = {
    'test_files': 'A new test file needs a recorded reason. Prefer a live row; a forced-timing never-OK guard goes '
                  'under the keep-list path with its class header.',
    'test_cases': 'Prefer a live row; a forced-timing never-OK guard goes under the keep-list path with its class header.',
    'mock_uses': 'Do not replace the thing under test. Drive the real code path (real process, real file, '
                 'real DB) and assert on its observable result.',
    'sleep_calls': 'No fixed sleeps. Wait on the event itself (a file, a socket, a process exit) with one deadline.',
    'skip_marks': 'Fix the root cause instead of skipping or marking the test as expected to fail.',
    'retry_decorators': 'Fix the race or flaky root cause instead of retrying the test.',
    'judge_copies': 'A judge reads the code; it never commits a copy of the tests. Delete the copy.',
}


def git(*args):
    return subprocess.check_output(['git', *args], stderr=subprocess.PIPE)


def test_file(path):
    name = path.rsplit('/', 1)[-1]
    return name == 'conftest.py' or (name.endswith('.py') and
                                     (name.startswith('test_') or name.endswith('_test.py')))


def judge_file(path):
    name = path.rsplit('/', 1)[-1]
    return (fnmatch.fnmatchcase(name, 'judge-*.test.*') or
            fnmatch.fnmatchcase(name, '*.judge.test.*') or name.startswith('test_judge_copy'))


def changed(base, head):
    revision = [f'{base}...{head}'] if head else [git('merge-base', base, 'HEAD').decode().strip()]
    fields = git('diff', '--name-status', '-z', '--find-renames', *revision, '--').split(b'\0')
    rows = []
    i = 0
    while i < len(fields) - 1:
        status, old = os.fsdecode(fields[i]), os.fsdecode(fields[i + 1])
        i += 2
        new = old
        if status[0] in 'RC':
            new = os.fsdecode(fields[i])
            i += 1
        rows.append((status[0], old, new))
    if not head:
        rows.extend(('A', p, p) for p in map(os.fsdecode,
                    git('ls-files', '--others', '--exclude-standard', '-z').split(b'\0')) if p)
    return [(s, a, b) for s, a, b in rows if test_file(a) or test_file(b) or judge_file(b)]


def source(ref, path):
    return git('show', f'{ref}:{path}') if ref else Path(path).read_bytes()


def keep_list(head):
    patterns, category = [], None
    for line in source(head, KEEP).decode('utf-8').splitlines():
        line = line.strip()
        if not line:
            continue
        if line.startswith('#'):
            category = line[1:].strip()
        elif category not in CLASSES:
            raise ValueError(f'{KEEP}: each entry needs a class header ({", ".join(sorted(CLASSES))})')
        else:
            patterns.append(line)
    return patterns


def counts(data):
    tree = ast.parse(data)
    aliases = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            aliases.update((a.asname or a.name.split('.')[0], a.name if a.asname else a.name.split('.')[0])
                           for a in node.names)
        elif isinstance(node, ast.ImportFrom):
            aliases.update((a.asname or a.name, f'{node.module}.{a.name}') for a in node.names)

    def name(node):
        if isinstance(node, ast.Call):
            return name(node.func)
        if isinstance(node, ast.Name):
            return aliases.get(node.id, node.id)
        if isinstance(node, ast.Attribute):
            return name(node.value) + '.' + node.attr
        return ''

    def cases(node):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            return int(node.name.startswith('test_'))
        return sum(cases(child) for child in ast.iter_child_nodes(node))

    result = dict.fromkeys(('test_cases', 'mock_uses', 'sleep_calls', 'skip_marks', 'retry_decorators'), 0)
    result['test_cases'] = cases(tree)
    # Count complete references once, not each prefix of unittest.mock.patch.
    prefixes = {id(n.value) for n in ast.walk(tree) if isinstance(n, ast.Attribute)}
    for node in ast.walk(tree):
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            for alias in node.names:
                target = alias.name if isinstance(node, ast.Import) else f'{node.module}.{alias.name}'
                result['mock_uses'] += int(target == 'mock' or target.startswith('unittest.mock'))
        if isinstance(node, (ast.Name, ast.Attribute)) and id(node) not in prefixes:
            target = name(node)
            result['mock_uses'] += int(target.startswith('unittest.mock') or
                                      target.startswith('mock.patch') or target.rsplit('.', 1)[-1] == 'MagicMock')
            result['skip_marks'] += int(bool(re.fullmatch(
                r'unittest\.skip(?:If|Unless)?|unittest\.expectedFailure|expectedFailure|(?:unittest\.)?SkipTest'
                r'|(?:\w+\.)?skipTest|pytest\.mark\.(?:skip|skipif|xfail)|(?:pytest\.)?(?:xfail|skip)', target)))
        if isinstance(node, ast.Call):
            result['sleep_calls'] += int(name(node.func) in ('time.sleep', 'asyncio.sleep'))
        for decorator in getattr(node, 'decorator_list', []):
            result['retry_decorators'] += int(bool(re.search(
                r'(?:^|\.)(?:retry\w*|flaky|rerun\w*)(?:\.|$)', name(decorator))))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--base', required=True)
    parser.add_argument('--head')
    args = parser.parse_args()
    os.chdir(os.fsdecode(git('rev-parse', '--show-toplevel')).rstrip('\n'))
    base = git('rev-parse', '--verify', '--end-of-options', args.base + '^{commit}').decode().strip()
    head = git('rev-parse', '--verify', '--end-of-options', args.head + '^{commit}').decode().strip() if args.head else None
    rows = changed(base, head)
    checked, failed = 0, False

    def fail(path, what, before, after, fix):
        nonlocal failed
        failed = True
        path = path.replace('\n', r'\n').replace('\r', r'\r')
        print(f'RATCHET FAIL {path}: {what} {before}→{after}. Fix: {fix}')

    try:
        patterns = keep_list(head) if rows else []
        for status, old, path in rows:
            try:
                if status == 'D' or not (test_file(path) or judge_file(path)):
                    continue
                # A pure rename/copy of an ordinary test file is not a new file (review P3).
                new = status == 'A' or (status in 'RC' and not test_file(old))
                kept = any(fnmatch.fnmatchcase(path, p) for p in patterns)
                if new and judge_file(path):
                    fail(path, 'judge_copies', 0, 1, FIXES['judge_copies'])
                elif new and not kept:
                    fail(path, 'test_files', 0, 1, FIXES['test_files'])
                if not test_file(path):
                    continue
                after = counts(source(head, path))
                before = dict.fromkeys(after, 0) if status == 'A' or not test_file(old) else counts(source(base, old))
                for what in after:
                    if what == 'test_cases' and (new or kept):
                        continue
                    if after[what] > before[what]:
                        fail(path, what, before[what], after[what], FIXES[what])
            except (OSError, ValueError, SyntaxError, subprocess.CalledProcessError) as exc:
                fail(path, 'comparison_error', 0, 1, f'Restore readable, valid Python and Git inputs ({str(exc).splitlines()[0]}).')
            finally:
                checked += 1
    except (OSError, ValueError, subprocess.CalledProcessError) as exc:
        fail(KEEP, 'keep_list_error', 0, 1, f'Restore the classified keep-list ({str(exc).splitlines()[0]}).')
    print(f'ratchet: checked {checked} changed test files of {len(rows)} expected')
    return int(failed)


if __name__ == '__main__':
    try:
        sys.exit(main())
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        print(f'ratchet: input error: {error}', file=sys.stderr)
        sys.exit(1)
