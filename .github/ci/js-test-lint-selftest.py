#!/usr/bin/env python3
"""TEMPORARY: exercise the check CLIs on committed fixture diffs.

Never execute the seeded tests. Only lint or count them. A lint crash (2) is not
a caught seed (1). Keep this harness and workflow in a separate commit.
"""
import argparse
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile

HERE = Path(__file__).resolve().parent
TEST = '.github/fixtures/seed.test.mjs'
IMPORT = "import test, {mock} from 'node:test';\n"


def case(name, head, rules=(), base='', **expected):
    return dict(name=name, path=TEST, base=base, head=head, rules=list(rules), **expected)


CASES = [
    case('test-doubles', IMPORT + "test('replacement', () => { mock.fn(() => 42); });\n", ['no-test-doubles']),
    case('module-mocking', IMPORT + "test('module', () => { mock.module('./real.mjs', {namedExports: {read: () => 42}}); });\n",
         ['no-test-doubles', 'no-module-mocking']),
    case('fixed-sleep-promise', IMPORT + "import {setTimeout as delay} from 'node:timers/promises';\ntest('sleep', async () => { await delay(20); });\n", ['no-fixed-sleep']),
    case('fixed-sleep-callback', IMPORT + "test('sleep', async () => { await new Promise(resolve => setTimeout(resolve, 20)); });\n", ['no-fixed-sleep']),
    case('flake-retry', IMPORT + "test('retry', {retry: 2}, () => {});\n", ['no-flake-masking']),
    case('flake-timeout', IMPORT + "test('timeout', {timeout: 20}, () => {});\n", ['no-flake-masking']),
    case('unsignaled-poll', IMPORT + "test('poll', () => { expect.poll(() => recorder.mock.calls.length).toBe(1); });\n", ['no-unsignaled-poll']),
    case('lenient-msw', IMPORT + "import {setupServer} from 'msw/node';\nconst server = setupServer();\ntest('network', () => { server.listen(); });\n", ['strict-msw']),
    case('context-method', IMPORT + "test('replacement', t => { t.mock.method(service, 'read', () => 42); });\n", ['no-test-doubles']),
    case('context-getter', IMPORT + "test('replacement', t => { t.mock.getter(service, 'value', () => 42); });\n", ['no-test-doubles']),
    case('context-setter', IMPORT + "test('replacement', t => { t.mock.setter(service, 'value', () => {}); });\n", ['no-test-doubles']),
    case('property-replacement', IMPORT + "test('replacement', t => { t.mock.property(service, 'read', () => 42); });\n", ['no-test-doubles']),
    case('property-observation', IMPORT + "test('observe', t => { t.mock.property(service, 'read'); });\n"),
    case('property-undefined-replacement', IMPORT + "test('replacement', t => { t.mock.property(service, 'value', undefined); });\n", ['no-test-doubles']),
    case('fn-options-only', IMPORT + "test('observe', t => { mock.fn({times: 1}); const options = {times: 1}; t.mock.fn(options); });\n"),
    dict(case('ts-vi-module-mock', "import {vi, test} from 'vitest';\nvi.mock('./dep');\n", ['no-test-doubles', 'no-module-mocking']), path='.github/fixtures/seed.test.ts'),
    case('nested-context-timeout', IMPORT + "test('parent', async context => { await context.test('child', {timeout: 20}, () => {}); });\n", ['no-flake-masking']),
    case('aliased-test-sleep', "import {test as check} from 'node:test';\nimport * as timers from 'node:timers/promises';\ncheck('sleep', async () => { await timers.setTimeout(20); });\n", ['no-fixed-sleep']),
    case('aliased-mock', "import {mock as tracker} from 'node:test';\nconst {method: replace} = tracker;\nreplace(service, 'read', () => 42);\n", ['no-test-doubles']),
    case('namespace-module', "import * as nt from 'node:test';\nnt.test('module', ctx => { ctx.mock['module']('./real.mjs'); });\n", ['no-test-doubles', 'no-module-mocking']),
    case('hook-sleep', "import {before as setup} from 'node:test';\nimport {scheduler} from 'node:timers/promises';\nsetup(async () => { await scheduler.wait(20); });\n", ['no-fixed-sleep']),
    case('clean-real', IMPORT + "import {strict as assert} from 'node:assert';\nimport {once} from 'node:events';\ntest('signal', async () => { const event = once(emitter, 'ready'); start(); await event; assert.equal(result(), 42); });\n"),
    case('clean-strict-msw', IMPORT + "import {setupServer} from 'msw/node';\nconst server = setupServer();\ntest('network', () => { server.listen({onUnhandledRequest: 'error'}); });\n"),
    case('clean-observation', IMPORT + "test('observe', t => { t.mock.method(service, 'read'); mock.fn(); });\n"),
    case('clean-fake-clock', IMPORT + "test('fake clock', async t => { t.mock.timers.enable({apis: ['setTimeout']}); queueMicrotask(() => t.mock.timers.tick(20)); await new Promise(resolve => setTimeout(resolve, 20)); });\n"),
    case('clean-fake-clock-alias', "import {test as check} from 'node:test';\ncheck('fake clock', async t => { t.mock.timers.enable({apis: ['setTimeout']}); queueMicrotask(() => t.mock.timers.tick(20)); await new Promise(resolve => setTimeout(resolve, 20)); });\n"),
    case('clean-inline-observation-options', IMPORT + "test('observe', t => { t.mock.method(service, 'read', {times: 1}); t.mock.getter(service, 'value', {times: 1}); t.mock.setter(service, 'value', {times: 1}); });\n"),
    case('clean-aliased-observation-options', IMPORT + "test('observe', t => { const options = {times: 1}; t.mock.method(service, 'read', options); t.mock.getter(service, 'value', options); t.mock.setter(service, 'value', options); });\n"),
    dict(case('per-file-clock-isolation', IMPORT + "test('fake clock', async t => { t.mock.timers.enable({apis: ['setTimeout']}); queueMicrotask(() => t.mock.timers.tick(20)); await new Promise(resolve => setTimeout(resolve, 20)); });\n", ['no-fixed-sleep']),
         others={'.github/fixtures/real.test.mjs': IMPORT + "test('real clock', async () => { await new Promise(resolve => setTimeout(resolve, 20)); });\n"},
         finding_paths=['.github/fixtures/real.test.mjs']),
    case('function-alias-replacement', IMPORT + "test('replace', t => { const replacement = () => 42; t.mock.method(service, 'read', replacement); });\n", ['no-test-doubles']),
    case('unnamed-timeout', "import {test as check} from 'node:test';\ncheck({timeout: 20}, () => {});\n", ['no-flake-masking']),
    case('unnamed-suite-timeout', "import {describe as group} from 'node:test';\ngroup({timeout: 20}, () => {});\n", ['no-flake-masking']),
    case('unnamed-subtest-timeout', IMPORT + "test('parent', async t => { await t.test({timeout: 20}, () => {}); });\n", ['no-flake-masking']),
    case('reduced-unnamed-timeout', "import {test as check} from 'node:test';\ncheck({timeout: 10}, () => {});\n",
         base="import {test as check} from 'node:test';\ncheck({timeout: 20}, () => {});\n", nonincreases=1),
    case('increased-unnamed-timeout', "import {test as check} from 'node:test';\ncheck({timeout: 30}, () => {});\n", ['no-flake-masking'],
         base="import {test as check} from 'node:test';\ncheck({timeout: 20}, () => {});\n"),
    case('protected-runall-removal-no-ruling', IMPORT + "// catch: https://github.com/example/repo/issues/1\ntest('clock', t => {\n  t.mock.timers.enable();\n});\n",
         base=IMPORT + "// catch: https://github.com/example/repo/issues/1\ntest('clock', t => {\n  t.mock.timers.enable();\n  t.mock.timers.runAll();\n});\n", removals=1),
    case('protected-runall-removal-with-ruling', IMPORT + "// catch: https://github.com/example/repo/issues/1\ntest('clock', t => {\n  t.mock.timers.enable();\n});\n",
         base=IMPORT + "// catch: https://github.com/example/repo/issues/1\ntest('clock', t => {\n  t.mock.timers.enable();\n  t.mock.timers.runAll();\n});\n",
         body='https://github.com/example/repo/issues/1#issuecomment-123', linked=True),
    case('clean-shadow', IMPORT + "function helper(mock) { mock.fn(() => 42); }\nhelper({fn: value => value});\n"),
    # Skip/todo are NOT banned by the pinned JS rules. Do not silently add a rule.
    case('unchanged-skip-todo-policy', IMPORT + "test('documented current policy', {skip: true, todo: true, retry: 0, timeout: 0}, t => { t.skip('reason'); t.todo('reason'); });\n", nonincreases=2),
    case('old-finding', IMPORT + "test('old', () => { mock.fn(() => 42); });\nconst unrelated = 42;\n",
         base=IMPORT + "test('old', () => { mock.fn(() => 42); });\n", old=1),
    case('reduced-sleep', IMPORT + "import {setTimeout as delay} from 'node:timers/promises';\ntest('sleep', async () => { await delay(10); });\n",
         base=IMPORT + "import {setTimeout as delay} from 'node:timers/promises';\ntest('sleep', async () => { await delay(20); });\n", nonincreases=1),
    case('reduced-timeout', IMPORT + "test('timeout', {timeout: 10}, () => {});\n",
         base=IMPORT + "test('timeout', {timeout: 20}, () => {});\n", nonincreases=1),
    case('catch-protected', IMPORT + "// catch: https://github.com/example/repo/issues/1\ntest('protected', () => { mock.fn(() => 42); });\n", exempt=1),
    # Delete the observation trigger AND its adjacent catch comment. This checks
    # the inherited protected-trigger removal policy, not a new skip/todo rule.
    case('protected-removal-no-ruling', IMPORT + "test('protected', t => { realRead(); });\n",
         base=IMPORT + "// catch: https://github.com/example/repo/issues/1\ntest('protected', t => { t.mock.method(service, 'read'); });\n", removals=1),
    case('protected-removal-with-ruling', IMPORT + "test('protected', t => { realRead(); });\n",
         base=IMPORT + "// catch: https://github.com/example/repo/issues/1\ntest('protected', t => { t.mock.method(service, 'read'); });\n",
         body='https://github.com/example/repo/issues/1#issuecomment-123', linked=True),
    # Known inherited limitation: deleting ONLY catch metadata leaves the trigger
    # present. No separate comment-only deletion rule was adopted; preserve this
    # existing verdict rather than silently extending the protected-trigger rule.
    case('catch-comment-only-current-policy', IMPORT + "test('protected', t => { t.mock.method(service, 'read'); });\n",
         base=IMPORT + "// catch: https://github.com/example/repo/issues/1\ntest('protected', t => { t.mock.method(service, 'read'); });\n"),
    dict(case('old-ts-path', "import {vi, test} from 'vitest';\ntest('replacement', () => { vi.fn(() => 42); });\n", ['no-test-doubles']), path='.github/fixtures/seed.test.ts'),
    dict(case('commonjs-alias', "const {test: check, mock: tracker} = require('node:test');\ncheck('replacement', () => { tracker.fn(() => 42); });\n", ['no-test-doubles']), path='.github/fixtures/seed.test.cjs'),
]


# Keep every previous seed above intact. These exercise only the new narrow
# focus rule; fixture source is linted, never run as tests.
FOCUS = ['no-focused-tests']
VITEST = "import {test, it, describe, suite} from 'vitest';\n"
for name in ('test', 'it', 'describe', 'suite'):
    for modifier in ('only', 'only.each([1])', 'concurrent.only', 'concurrent.only.each([1])'):
        CASES.append(dict(case(f'focus-vitest-{name}-{modifier}',
                               VITEST + f"{name}.{modifier}('focus', () => {{}});\n", FOCUS),
                          path='.github/fixtures/seed.test.ts'))
    CASES.append(case(f'focus-node-{name}',
                      f"import {{{name} as check}} from 'node:test';\ncheck.only('focus', () => {{}});\n", FOCUS))
    CASES.append(case(f'focus-node-options-{name}',
                      f"import {{{name} as check}} from 'node:test';\ncheck('focus', {{only: true}}, () => {{}});\n", FOCUS))
    CASES.append(case(f'allow-node-options-false-{name}',
                      f"import {{{name} as check}} from 'node:test';\ncheck('normal', {{only: false}}, () => {{}});\n"))
    for modifier in ('skip', 'todo'):
        CASES.append(dict(case(f'allow-vitest-{name}-{modifier}',
                               VITEST + f"{name}.{modifier}('normal', () => {{}});\n"),
                          path='.github/fixtures/seed.test.ts'))
        CASES.append(case(f'allow-node-{name}-{modifier}',
                          f"import {{{name} as check}} from 'node:test';\ncheck.{modifier}('normal', () => {{}});\n"))
CASES += [
    case('focus-node-default', IMPORT + "test.only('focus', () => {});\n", FOCUS),
    case('focus-node-named-direct', "import {it} from 'node:test';\nit.only('focus', () => {});\n", FOCUS),
    case('focus-node-suite-direct', "import {suite} from 'node:test';\nsuite.only('focus', () => {});\n", FOCUS),
    case('focus-node-describe-direct', "import {describe} from 'node:test';\ndescribe.only('focus', () => {});\n", FOCUS),
    case('focus-node-require-options', "const {suite: group} = require('node:test');\ngroup('focus', {only: true}, () => {});\n", FOCUS),
    case('focus-node-namespace-options', "import * as nt from 'node:test';\nnt.test('focus', {only: true}, () => {});\n", FOCUS),
    case('focus-node-namespace', "import * as nt from 'node:test';\nnt.test.only('focus', () => {});\n", FOCUS),
    case('focus-node-require-callable', "const check = require('node:test');\ncheck.only('focus', () => {});\n", FOCUS),
    case('focus-node-require-alias', "const {test: check} = require('node:test');\nconst alias = check;\nalias.only('focus', () => {});\n", FOCUS),
    case('focus-node-destructured', "import test from 'node:test';\nconst {only: focus} = test;\nfocus('focus', () => {});\n", FOCUS),
    case('focus-node-quoted', IMPORT + "test['only']('focus', () => {});\n", FOCUS),
    case('focus-subtest', IMPORT + "test('parent', async context => { await context.test('child', {only: true}, () => {}); });\n", FOCUS),
    case('focus-destructured-context', IMPORT + "test('parent', async ({test: subtest}) => { await subtest('child', {only: true}, () => {}); });\n", FOCUS),
    case('focus-unnamed-options', IMPORT + "test({only: true}, () => {});\n", FOCUS),
    case('focus-unnamed-suite', "import {suite as group} from 'node:test';\ngroup({only: true}, () => {});\n", FOCUS),
    case('focus-unnamed-subtest', IMPORT + "test('parent', async t => { await t.test({only: true}, () => {}); });\n", FOCUS),
    case('focus-quoted-option', IMPORT + "test('focus', {['only']: true}, () => {});\n", FOCUS),
    case('allow-subtest-false', IMPORT + "test('parent', async t => { await t.test('child', {only: false}, () => {}); });\n"),
    case('allow-unrelated-only', IMPORT + "const only = true; const options = {only: true};\noptions.only; lodash.only(); const text = '.only';\n"),
    case('allow-context-only-false', IMPORT + "test('normal', async t => { t.skip(); t.todo(); await t.test({only: false}, () => {}); });\n"),
    dict(case('allow-vitest-options-false', VITEST + "test('normal', {only: false}, () => {});\n"),
         path='.github/fixtures/seed.test.ts'),
    case('allow-shadowed-node-alias', "import {test as check} from 'node:test';\nfunction helper(check) { check.only('unrelated'); }\n"),
    case('allow-catch-with-skip-todo', IMPORT + "// catch: https://github.com/example/repo/issues/1\ntest('normal', {skip: true, todo: true, only: false}, t => { t.skip(); t.todo(); });\n"),
    case('focus-no-catch-exemption', IMPORT + "// catch: https://github.com/example/repo/issues/1\ntest.only('focus', () => {});\n", FOCUS,
         body='https://github.com/example/repo/issues/1#issuecomment-123'),
    case('focus-options-no-catch-exemption', IMPORT + "// catch: https://github.com/example/repo/issues/1\ntest('focus', {only: true}, () => {});\n", FOCUS),
    dict(case('focus-guard-no-exemption', IMPORT + "test.only('focus', () => {});\n", FOCUS),
         path='tests/guards/focus/seed.ts'),
    case('old-focus-unchanged', IMPORT + "test.only('old', () => {});\nconst unrelated = 1;\n",
         base=IMPORT + "test.only('old', () => {});\n", old=1),
    case('old-options-focus-unchanged', IMPORT + "test('old', {only: true}, () => {});\nconst unrelated = 1;\n",
         base=IMPORT + "test('old', {only: true}, () => {});\n", old=1),
    case('remove-focus', IMPORT + "test('old', () => {});\n",
         base=IMPORT + "test.only('old', () => {});\n"),
    case('remove-options-focus', IMPORT + "test('old', {only: false}, () => {});\n",
         base=IMPORT + "test('old', {only: true}, () => {});\n"),
    case('changed-line-focus', IMPORT + "test.only('focus', () => {});\n", FOCUS,
         base=IMPORT + "test('focus', () => {});\n"),
    case('multiline-focus-token', IMPORT + "test\n  .only('focus', () => {});\n", FOCUS,
         base=IMPORT + "test\n  ('focus', () => {});\n"),
    case('multiline-option-token', IMPORT + "test('focus', {\n  only: true,\n}, () => {});\n", FOCUS,
         base=IMPORT + "test('focus', {\n  only: false,\n}, () => {});\n"),
    dict(case('focus-tagged-each', VITEST + "it.only.each`a | b`('focus', () => {});\n", FOCUS),
         path='.github/fixtures/seed.test.ts'),
]


# Vitest's literal option form is focus too, with the same name/modifier scope.
for name in ('test', 'it', 'describe', 'suite'):
    CASES.append(dict(case(f'focus-vitest-options-{name}',
                           VITEST + f"{name}('focus', {{only: true}}, () => {{}});\n", FOCUS),
                      path='.github/fixtures/seed.test.ts'))
CASES += [
    dict(case('focus-vitest-options-chain',
              VITEST + "describe.concurrent('focus', {only: true}, () => {});\n", FOCUS),
         path='.github/fixtures/seed.test.ts'),
    dict(case('allow-unrelated-options-call', "foo('normal', {only: true}, () => {});\n"),
         path='.github/fixtures/seed.test.ts'),
    dict(case('allow-unrelated-options-member', "re.test('normal', {only: true});\n"),
         path='.github/fixtures/seed.test.ts'),
    case('focus-node-only-export', "import {only} from 'node:test';\nonly('focus', () => {});\n", FOCUS),
]


def run(argv, cwd):
    identity = {**os.environ, 'GIT_AUTHOR_NAME': 'Test lint self-test', 'GIT_AUTHOR_EMAIL': 'test-lint@example.invalid',
                'GIT_COMMITTER_NAME': 'Test lint self-test', 'GIT_COMMITTER_EMAIL': 'test-lint@example.invalid'}
    result = subprocess.run(argv, cwd=cwd, env=identity, capture_output=True, text=True)
    if result.returncode:
        raise RuntimeError(f'{argv[0]} failed ({result.returncode}): {result.stdout}\n{result.stderr}')
    return result.stdout.strip()


def init_fixture(directory, name):
    root = directory / name
    root.mkdir()
    run(['git', 'init', '-q'], root)
    for name in ('diff-test-lint.py', 'test-lint-policy.mjs', 'test-lint-node.mjs',
                 'fork-test-range.py', 'python_test_ratchet.py', 'keep-list.txt'):
        target = root / '.github/ci' / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(HERE / name, target)
    return root


def fixture(directory, item):
    root = init_fixture(directory, item['name'])
    path = root / item['path']
    path.parent.mkdir(parents=True, exist_ok=True)
    if item['base']:
        path.write_text(item['base'])
    run(['git', 'add', '.'], root)
    run(['git', 'commit', '-qm', 'Fixture baseline'], root)
    base = run(['git', 'rev-parse', 'HEAD'], root)
    path.write_text(item['head'])
    for name, text in item.get('others', {}).items():
        other = root / name
        other.parent.mkdir(parents=True, exist_ok=True)
        other.write_text(text)
    run(['git', 'add', '.'], root)
    run(['git', 'commit', '-qm', 'Fixture candidate'], root)
    return root, base


def assert_selection(directory, output):
    paths = [f'.github/fixtures/seed.{kind}.{ext}' for kind in ('test', 'spec')
             for ext in ('mjs', 'js', 'cjs', 'ts', 'tsx')]
    paths += ['tests/guards/sample/nested/helper.ts']
    excluded = ['packages/demo/test/helper.mjs', 'packages/demo/tests/helper.js',
                'packages/demo/test/fixture.cjs', 'arbitrary.ts', 'seed.test.jsx', 'seed.test.mjs.bak']
    item = dict(name='selection', path=paths[0], base='', head='export const value = 1;\n')
    root, base = fixture(directory, item)
    for name in paths[1:] + excluded:
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text('export const value = 1;\n')
    run(['git', 'add', '.'], root)
    run(['git', 'commit', '-qm', 'Selection matrix'], root)
    # The public CLI writes the actual selected paths/ranges before linting.
    result = subprocess.run(['python3', '-I', '-B', '.github/ci/diff-test-lint.py', 'check',
                             '--base', base, '--tools', str(output / 'absent-tools'),
                             '--out', str(output / 'selection')], cwd=root, capture_output=True, text=True)
    if result.returncode != 2 or 'No such file or directory' not in result.stderr:
        raise AssertionError('selection fixture must stop at the absent lint binary, not pass or crash elsewhere')
    selection = json.loads((output / 'selection/selection.json').read_text())['files']
    if set(selection) != set(paths) or any(ranges != [[1, 2]] for ranges in selection.values()):
        raise AssertionError(f'selection mismatch: {selection}')
    return dict(name='selection', selected=sorted(selection), excluded=excluded, verdict='passed')


UPSTREAM_CHECKS = ('upstream-only', 'fork-inside-upstream-merge', 'ambiguous-upstream',
                   'unsupported-rename-conflict', 'conflicting-sync-takes-sides', 'conflicting-sync-adds-defects')


def commit_changes(root, message, files):
    for name, text in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    run(['git', 'add', '.'], root)
    run(['git', 'commit', '-qm', message], root)
    return run(['git', 'rev-parse', 'HEAD'], root)


def graph_commit(root, tree, message, *parents):
    return run(['git', 'commit-tree', tree, *[arg for parent in parents for arg in ('-p', parent)],
                '-m', message], root)


def checked(root, output, label, script, *args, status=0, contains=()):
    env = os.environ.copy()
    for name in ('GITHUB_EVENT_PATH', 'GITHUB_ACTIONS', 'TEST_LINT_PR_BODY_FILE', 'TEST_LINT_PR_BODY'):
        env.pop(name, None)
    result = subprocess.run(['python3', '-I', '-B', '.github/ci/' + script, *args], cwd=root, env=env,
                            capture_output=True, text=True)
    (output / f'{label}.stdout.txt').write_text(result.stdout)
    (output / f'{label}.stderr.txt').write_text(result.stderr)
    if result.returncode != status or any(marker not in result.stdout + result.stderr for marker in contains):
        raise AssertionError(f'{output.name}/{label}: expected exit {status}, markers {contains}; '
                             f'got exit {result.returncode}\n{result.stdout}\n{result.stderr}')
    return result.stdout.strip()


def assert_upstream_range(directory, out, name, tools):
    root = init_fixture(directory, name)
    output = out / name
    output.mkdir()
    common = commit_changes(root, 'Common history', {'shared.txt': 'original\n'})
    unsupported = name == 'unsupported-rename-conflict'
    if unsupported:
        run(['git', 'mv', 'shared.txt', 'fork.txt'], root)
    base = commit_changes(root, 'Fork range base', {} if unsupported else {'fork.txt': 'fork\n'})
    run(['git', 'switch', '--detach', common], root)
    upstream_test = IMPORT + "test.only('upstream focus', () => {});\n"
    if unsupported or name == 'ambiguous-upstream':
        if unsupported:
            run(['git', 'mv', 'shared.txt', 'upstream.txt'], root)
        other = commit_changes(root, 'Upstream side', {} if unsupported else {'shared.txt': 'upstream\n'})
        tree = run(['git', 'rev-parse', 'HEAD^{tree}'], root)
        if unsupported:
            upstream = other
            marker = 'unsupported automatic upstream conflict'
        else:
            upstream = graph_commit(root, tree, 'Upstream merge', other, base)
            marker = 'found 2'
        head = graph_commit(root, tree, 'Candidate merge', base, other)
        run(['git', 'switch', '--detach', head], root)
        checked(root, output, 'range', 'fork-test-range.py', '--base', base, '--upstream', upstream,
                status=1, contains=(marker,))
        if run(['git', 'rev-parse', 'HEAD'], root) != head:
            raise AssertionError(f'{name}: range failure changed the checkout')
        return dict(name=name, verdict='passed', range='failed closed')

    imported = commit_changes(root, 'Imported upstream changes',
                              {TEST: upstream_test, 'test_upstream.py': 'def test_upstream(): pass\n'})
    upstream = commit_changes(root, 'Upstream change not in the candidate',
                              {TEST: upstream_test + "test.only('future focus', () => {});\n",
                               'test_future.py': 'def test_future(): pass\n'})
    mixed = name == 'fork-inside-upstream-merge'
    tip = imported
    if mixed:
        run(['git', 'switch', '--detach', imported], root)
        tip = commit_changes(root, 'Fork commit on upstream history',
                             {TEST: upstream_test + "test.only('fork focus', () => {});\n",
                              'test_fork.py': 'def test_fork(): pass\n'})
    run(['git', 'switch', '--detach', base], root)
    run(['git', 'merge', '--no-ff', '-qm', 'Candidate merge', tip], root)
    candidate_tree = run(['git', 'rev-parse', 'HEAD^{tree}'], root)
    baseline = checked(root, output, 'range', 'fork-test-range.py', '--base', base, '--upstream', upstream,
                       contains=(f'upstream {imported}; compare',))
    if run(['git', 'rev-parse', 'HEAD^{tree}'], root) != candidate_tree:
        raise AssertionError(f'{name}: the helper changed the candidate tree')
    py_output = checked(root, output, 'ratchet', 'python_test_ratchet.py', '--base', baseline, '--head', 'HEAD',
                        status=int(mixed), contains=(('RATCHET FAIL test_fork.py: test_files',
                                                     'checked 1 changed test files of 1 expected') if mixed else
                                                    ('checked 0 changed test files of 0 expected',)))
    if 'test_upstream.py' in py_output or 'test_future.py' in py_output or py_output.count('RATCHET FAIL ') != int(mixed):
        raise AssertionError(f'{name}: unexpected Python ratchet output: {py_output}')

    target = output / 'lint'
    local_only = mixed and tools is None
    wanted = 2 if local_only else int(mixed)
    markers = (('No such file or directory',) if local_only else
               ('1 added-line findings; 1 old findings ignored',) if mixed else
               ('PASS: no changed test files',))
    lint_output = checked(root, output, 'lint', 'diff-test-lint.py', 'check', '--base', baseline,
                          '--tools', str(tools or output / 'absent-tools'), '--out', str(target),
                          status=wanted, contains=markers)
    files = json.loads((target / 'selection.json').read_text())['files']
    focus_line = upstream_test.count('\n') + 1
    if files != ({TEST: [[focus_line, focus_line + 1]]} if mixed else {}):
        raise AssertionError(f'{name}: unexpected added-line selection {files}')
    if mixed and not local_only and f'{TEST}:{focus_line}:6: no-focused-tests:' not in lint_output:
        raise AssertionError(f'{name}: fork focus was not reported at its new line')
    return dict(name=name, verdict='passed', selected=files, lint_executed=mixed and not local_only)


def assert_conflict_resolution(directory, out, name, tools):
    root = init_fixture(directory, name)
    output = out / name
    output.mkdir()
    py = 'test_resolution.py'
    removed = '.github/fixtures/removed.test.mjs'

    def js(value):
        return IMPORT + f"test('resolution', () => {{ if ({value} < 1) throw Error(); }});\n"

    def python(value):
        return f'def test_resolution():\n    assert {value} > 0\n'

    common = commit_changes(root, 'Common history', {TEST: js(1), removed: js(1), py: python(1)})
    base = commit_changes(root, 'Fork side', {TEST: js(2), removed: js(2), py: python(2)})
    run(['git', 'switch', '--detach', common], root)
    run(['git', 'rm', removed], root)
    upstream = commit_changes(root, 'Upstream side', {TEST: js(3), py: python(3)})
    defect = name == 'conflicting-sync-adds-defects'
    current_js = js(3) + ("test.only('new resolution focus', () => {});\n" if defect else '')
    current_py = ('from unittest import mock\n' if defect else '') + python(2)
    resolution = commit_changes(root, 'Resolution tree', {TEST: current_js, py: current_py,
                                '.gitattributes': '*.test.mjs merge=union\n'})
    head = graph_commit(root, resolution + '^{tree}', 'Candidate merge', base, upstream)
    run(['git', 'switch', '--detach', head], root)
    baseline = checked(root, output, 'range', 'fork-test-range.py', '--base', base, '--upstream', upstream,
                       contains=('edited conflict paths',))
    if run(['git', 'rev-parse', 'HEAD^{tree}'], root) != run(['git', 'rev-parse', head + '^{tree}'], root):
        raise AssertionError(f'{name}: changed the candidate tree')
    for path, source in ((TEST, js(3)), (py, python(2))):
        if run(['git', 'show', f'{baseline}:{path}'], root) != source.strip():
            raise AssertionError(f'{name}: wrong clean baseline for {path}')
    if run(['git', 'ls-tree', baseline, '--', removed], root):
        raise AssertionError(f'{name}: the baseline did not take the deletion')
    checked(root, output, 'ratchet', 'python_test_ratchet.py', '--base', baseline, '--head', 'HEAD',
            status=int(defect), contains=(('RATCHET FAIL test_resolution.py: mock_uses',
                                          'checked 1 changed test files of 1 expected') if defect else
                                         ('checked 0 changed test files of 0 expected',)))
    local_only = defect and tools is None
    target = output / 'lint'
    checked(root, output, 'lint', 'diff-test-lint.py', 'check', '--base', baseline,
            '--tools', str(tools or output / 'absent-tools'), '--out', str(target),
            status=2 if local_only else int(defect),
            contains=(('No such file or directory',) if local_only else
                      (f'{TEST}:3:6: no-focused-tests:', '1 added-line findings') if defect else
                      ('PASS: no changed test files',)))
    selected = json.loads((target / 'selection.json').read_text())['files']
    if selected != ({TEST: [[3, 4]]} if defect else {}):
        raise AssertionError(f'{name}: unexpected conflict selection {selected}')
    return dict(name=name, verdict='passed', selected=selected, lint_executed=defect and not local_only)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--tools', type=Path)
    parser.add_argument('--out', type=Path)
    parser.add_argument('--selection-only', action='store_true', help='Run selection and Git/Python checks without Oxlint')
    parser.add_argument('--list', action='store_true', help='Report expected check counts without running fixtures')
    args = parser.parse_args()
    if args.list:
        print(json.dumps(dict(lint_seeds=len(CASES), focus_defect_seeds=sum(bool(c['rules'].count('no-focused-tests')) for c in CASES),
                              selection_checks=1, upstream_checks=len(UPSTREAM_CHECKS),
                              expected_checks=len(CASES) + 1 + len(UPSTREAM_CHECKS))))
        return
    if not args.out:
        parser.error('--out is required unless --list')
    if not args.selection_only and not args.tools:
        parser.error('--tools is required unless --selection-only')
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=False)
    results = []
    tools = None if args.selection_only else args.tools.resolve()
    with tempfile.TemporaryDirectory(prefix='js-test-lint-selftest-') as scratch:
        directory = Path(scratch)
        results.append(assert_selection(directory, out))
        for name in UPSTREAM_CHECKS:
            check = assert_conflict_resolution if name.startswith('conflicting-sync-') else assert_upstream_range
            results.append(check(directory, out, name, tools))
            print(f'PASS: {name}', flush=True)
        if tools is not None:
            for item in CASES:
                root, base = fixture(directory, item)
                target = out / item['name']
                target.mkdir()
                body = target / 'pr-body.md'
                body.write_text(item.get('body', ''))
                # Explicit synthetic PR body; do not inherit the enclosing PR's ruling.
                env = os.environ.copy()
                for name in ('GITHUB_EVENT_PATH', 'GITHUB_ACTIONS', 'TEST_LINT_PR_BODY'):
                    env.pop(name, None)
                env['TEST_LINT_PR_BODY_FILE'] = str(body)
                result = subprocess.run(['python3', '-I', '-B', '.github/ci/diff-test-lint.py', 'check',
                                         '--base', base, '--tools', str(tools), '--out', str(target / 'lint')],
                                        cwd=root, env=env, capture_output=True, text=True)
                (target / 'stdout.txt').write_text(result.stdout)
                (target / 'stderr.txt').write_text(result.stderr)
                wanted = int(bool(item['rules'] or item.get('removals')))
                found = re.findall(r':\d+:\d+: ([\w-]+): ', result.stdout)
                finding_paths = re.findall(r'^(.+?):\d+:\d+: [\w-]+: ', result.stdout, re.M)
                summary = (f"{len(item['rules'])} added-line findings; {item.get('old', 0)} old findings ignored; "
                           f"{item.get('exempt', 0)} protected findings exempt; {item.get('nonincreases', 0)} non-increases ignored; "
                           f"{item.get('removals', 0)} protected trigger removals without ruling.")
                focus_count = item['rules'].count('no-focused-tests')
                focus_message = ('no-focused-tests: focused test (.only / only: true) can switch off other tests; '
                                 'remove it before committing')
                if (result.returncode != wanted or sorted(found) != sorted(item['rules']) or
                        result.stdout.count(focus_message) != focus_count or
                        summary not in result.stdout or result.stderr.strip() or
                        ('finding_paths' in item and sorted(finding_paths) != sorted(item['finding_paths'])) or
                        (item.get('linked') and 'protected trigger removal: ruling linked' not in result.stdout)):
                    raise AssertionError(f"{item['name']}: wanted exit={wanted}, rules={item['rules']}, {summary}\n"
                                         f"got exit={result.returncode}\n{result.stdout}\n{result.stderr}")
                results.append(dict(name=item['name'], exit=result.returncode, rules=found, verdict='passed'))
                print(f"PASS: {item['name']}", flush=True)
    report = dict(mode='selection-only' if args.selection_only else 'pinned-oxlint', results=results,
                  checks=len(results), fixture_cases=len(CASES), full_lint_executed=not args.selection_only)
    (out / 'summary.json').write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps(report, indent=2))


if __name__ == '__main__':
    main()
