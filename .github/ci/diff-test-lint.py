#!/usr/bin/env python3
"""Diff-scoped lint (new code only), like reviewdog -filter-mode=added.

One primary diagnostic anchor on an added line fails; old findings are informational.
No baseline, repository config or nested configs. Inline directives remain in force.
Use the same select/install/check commands locally and in the always-reporting CI job.
"""
import argparse
from collections import defaultdict
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import time

LANDMINES = '92084b12872103b0f9245c0325ab571df00a574b'
ANTI_SLOP = '13909c9e07590f5a85d93c62712259fe14a883f7'
RULES = ('no-test-doubles', 'strict-msw', 'no-fixed-sleep',
         'no-unsignaled-poll', 'no-flake-masking', 'no-module-mocking', 'no-focused-tests')
EXTRA_TESTS = set()
MANIFEST = Path(__file__).resolve().parent / 'test-lint-tools'


def run(argv, cwd=None):
    return subprocess.check_output(argv, cwd=cwd, text=True)


def git(root, *args):
    return run(['git', '-C', str(root), *args])


def select(root, base, head):
    merge_base = git(root, 'merge-base', base, head).strip()
    paths = git(root, 'diff', '--no-ext-diff', '--no-renames', '--name-only', '-z',
                '--diff-filter=ACMTD', merge_base, head).split('\0')
    selected = {}
    for path in paths:
        if not (re.search(r'\.(test|spec)\.(?:tsx?|[cm]?js)$', path) or path in EXTRA_TESTS
                or re.match(r'^tests/guards/[^/]+/.+\.tsx?$', path)):
            continue
        # One literal path per diff avoids quoting/rename parsing and handles spaces.
        diff = git(root, 'diff', '--no-ext-diff', '--no-textconv', '--no-renames',
                   '--unified=0', merge_base, head, '--', ':(literal)' + path)
        ranges = []
        for start, count in re.findall(r'^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@', diff, re.M):
            count = int(count) if count else 1
            if count:
                ranges.append([int(start), int(start) + count])
        selected[path] = ranges
    return merge_base, selected


def install(tools):
    tools.mkdir(parents=True, exist_ok=True)
    for name in ('package.json', 'package-lock.json'):
        shutil.copyfile(MANIFEST / name, tools / name)
    subprocess.run(['npm', 'ci', '--ignore-scripts', '--no-audit', '--no-fund'], cwd=tools, check=True)
    for name, owner, pin in (('landmines', 'interfere-inc', LANDMINES),
                             ('anti-slop-source', 'dmmulroy', ANTI_SLOP)):
        source = tools / name
        source.mkdir(exist_ok=True)
        subprocess.run(['git', 'init', '-q', str(source)], check=True)
        repo = 'landmines' if name == 'landmines' else 'anti-slop'
        subprocess.run(['git', '-C', str(source), 'fetch', '--depth=1', '--no-tags',
                        f'https://github.com/{owner}/{repo}.git', pin], check=True)
        subprocess.run(['git', '-C', str(source), 'checkout', '--detach', '--force', pin], check=True)
        if git(source, 'rev-parse', 'HEAD').strip() != pin:
            raise ValueError('source pin mismatch')
    source = tools / 'landmines'
    subprocess.run(['bun', 'install', '--frozen-lockfile'], cwd=source, check=True)
    subprocess.run(['bun', 'run', 'build'], cwd=source, check=True)
    source = tools / 'anti-slop-source'
    subprocess.run(['node', str(source / 'scripts/sync-skill-assets.mjs'), '--check'], check=True)
    subprocess.run(['node', str(source / 'skills/install-anti-slop/scripts/install.mjs'),
                    'anti-slop'], cwd=tools, check=True)
    print(run([str(tools / 'node_modules/.bin/oxlint'), '--version']).strip())


POLICY_RULES = {'no-test-doubles', 'no-flake-masking', 'no-fixed-sleep'}


def relative_path(filename, root):
    path = Path(filename)
    return str(path.resolve().relative_to(root)) if path.is_absolute() else filename.removeprefix('./')


def lint(root, tools, files, out, rule):
    # Never invoke Oxlint without file arguments: that would lint the entire tree.
    if not files:
        return [], {}
    out.mkdir(parents=True, exist_ok=True)
    anti = rule == 'no-module-mocking'
    namespace = 'test-policy' if rule == 'no-focused-tests' else 'anti-slop' if anti else 'landmines-testing'
    plugin = (MANIFEST.parent / 'test-lint-node.mjs' if rule == 'no-focused-tests' else
              tools / ('anti-slop/index.ts' if anti else 'landmines/packages/landmines/dist/testing.mjs'))
    metadata_dir = out / (rule + '.metadata')
    if rule in POLICY_RULES or anti:
        wrapper = out / (rule + '.mjs')
        wrapped = f'withNodeTest(plugin, {json.dumps(rule)})'
        if rule in POLICY_RULES:
            # A fresh directory prevents stale/missing AST coverage from looking successful.
            metadata_dir.mkdir()
            wrapped = f'withMetadata({wrapped}, {json.dumps(rule)}, {json.dumps(str(metadata_dir))})'
        wrapper.write_text(
            f'import plugin from {json.dumps(plugin.as_uri())};\n'
            f'import {{withNodeTest}} from {json.dumps((MANIFEST.parent / "test-lint-node.mjs").as_uri())};\n'
            f'import {{withMetadata}} from {json.dumps((MANIFEST.parent / "test-lint-policy.mjs").as_uri())};\n'
            f'export default {wrapped};\n')
        plugin = wrapper
    config = {'plugins': [], 'categories': {'correctness': 'off'},
              'jsPlugins': [{'name': namespace, 'specifier': str(plugin)}],
              'rules': {f'{namespace}/{rule}': 'error'}}
    config_path = out / (rule + '.config.json')
    config_path.write_text(json.dumps(config, indent=2) + '\n')
    argv = [str(tools / 'node_modules/.bin/oxlint'), '--config', str(config_path),
            '--format', 'json', '--disable-nested-config', '--no-ignore',
            '--threads', '2', '--', *('./' + path for path in files)]
    started = time.monotonic()
    result = subprocess.run(argv, cwd=root, text=True, capture_output=True)
    (out / (rule + '.json')).write_text(result.stdout)
    (out / (rule + '.stderr')).write_text(result.stderr)
    (out / (rule + '.run.json')).write_text(json.dumps({
        'argv': argv, 'exit': result.returncode, 'seconds': time.monotonic() - started}, indent=2) + '\n')
    if result.returncode not in (0, 1) or result.stderr.strip():
        raise ValueError(f'{rule}: Oxlint infrastructure failure: {result.stderr}')
    report = json.loads(result.stdout)
    diagnostics = report['diagnostics']
    for diagnostic in diagnostics:
        # Parser errors have no code; show the actual tool message and location, not KeyError('code').
        if diagnostic.get('code') != f'{namespace}({rule})' or diagnostic.get('severity') != 'error':
            location = diagnostic.get('filename') or ', '.join(files)
            labels = diagnostic.get('labels') or []
            if labels and labels[0].get('span', {}).get('line'):
                span = labels[0]['span']
                location += f':{span["line"]}:{span.get("column", 1)}'
            raise ValueError(f'{location}: {diagnostic.get("message", json.dumps(diagnostic))}')
        relative = relative_path(diagnostic['filename'], root)
        labels = diagnostic['labels']
        if not labels or relative not in files:
            raise ValueError(f'{rule}: diagnostic outside selected files or missing location')
        diagnostic['relative'] = relative
    if report['number_of_files'] != len(files) or report['number_of_rules'] != 1:
        raise ValueError(f'{rule}: unexpected lint coverage')
    if (result.returncode == 1) != bool(diagnostics):
        raise ValueError(f'{rule}: inconsistent Oxlint result')
    metadata = {}
    if rule in POLICY_RULES:
        for path in metadata_dir.glob('*.json'):
            item = json.loads(path.read_text())
            relative = relative_path(item['filename'], root)
            if relative in metadata or relative not in files:
                raise ValueError(f'{rule}: unexpected AST metadata file: {relative}')
            metadata[relative] = item
        if set(metadata) != set(files):
            raise ValueError(f'{rule}: incomplete AST metadata coverage')
        locations = defaultdict(list)
        for relative, item in metadata.items():
            for entry in item['reports']:
                locations[(relative, entry['line'], entry['column'])].append(entry)
        for diagnostic in diagnostics:
            span = diagnostic['labels'][0]['span']
            entries = locations[(diagnostic['relative'], span['line'], span['column'])]
            if not entries:
                raise ValueError(f'{rule}: missing AST metadata for diagnostic: {diagnostic}')
            diagnostic['policy'] = entries.pop(0)
    return diagnostics, metadata


def protected(path, entry):
    return bool(re.match(r'^tests/guards/[^/]+/', path)) or entry['protected']


def judge_links():
    # CI reads the event payload, never interpolates untrusted PR text into shell.
    event = os.environ.get('GITHUB_EVENT_PATH')
    if event:
        # Push events have no PR body. Missing ruling links still fail closed
        # if that push removes a protected trigger.
        body = json.loads(Path(event).read_text()).get('pull_request', {}).get('body') or ''
    elif os.environ.get('GITHUB_ACTIONS') == 'true':
        raise ValueError('GITHUB_EVENT_PATH is required to read the PR body in CI')
    elif os.environ.get('TEST_LINT_PR_BODY_FILE'):
        body = Path(os.environ['TEST_LINT_PR_BODY_FILE']).read_text()
    else:
        body = os.environ.get('TEST_LINT_PR_BODY', '')
    if not isinstance(body, str):
        raise ValueError('PR body must be text')
    # This verifies a ruling-link shape, not the author's identity or the ruling's meaning.
    # The catching judge/review still owns that semantic decision.
    return re.findall(r'https://github\.com/[\w.-]+/[\w.-]+/(?:issues|pull)/\d+'
                      r'#(?:issuecomment-|discussion_r|pullrequestreview-)\d+', body)


def check(root, tools, selected, out, merge_base, head):
    if not selected:
        print('PASS: no changed test files; lint tools not needed.')
        return 0
    if git(root, 'status', '--porcelain', '--untracked-files=no').strip():
        raise ValueError('lint requires a clean committed candidate checkout')
    if run([str(tools / 'node_modules/.bin/oxlint'), '--version']).strip() != 'Version: 1.81.0':
        raise ValueError('expected pinned Oxlint 1.81.0')
    current = {path: ranges for path, ranges in selected.items() if (root / path).is_file()}
    removed = {}
    for path in selected:
        diff = git(root, 'diff', '--no-ext-diff', '--no-textconv', '--no-renames', '--unified=0',
                   merge_base, head, '--', ':(literal)' + path)
        removed[path] = [[int(start), int(start) + (int(count) if count else 1)]
                         for start, count in re.findall(r'^@@ -(\d+)(?:,(\d+))? \+\d+(?:,\d+)? @@', diff, re.M)
                         if count != '0']
    links = judge_links()
    failures = old = exempt = reduced = removals = 0
    # Lint committed base bytes too: numeric comparisons and protected deletions are old-side checks.
    with tempfile.TemporaryDirectory(prefix='test-lint-base-') as directory:
        baseline = Path(directory)
        base_files = {}
        tracked = set(git(root, 'ls-tree', '-r', '--name-only', '-z', merge_base).split('\0'))
        for path in selected:
            if path in tracked:
                target = baseline / path
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(subprocess.check_output(['git', '-C', str(root), 'show', f'{merge_base}:{path}']))
                base_files[path] = []
        for rule in RULES:
            diagnostics, metadata = lint(root, tools, current, out, rule)
            prior, prior_metadata = lint(baseline, tools, base_files, out / 'base', rule) if rule in POLICY_RULES else ([], {})
            values = defaultdict(list)
            for diagnostic in prior:
                entry = diagnostic['policy']
                values[(diagnostic['relative'], entry['case'], entry['key'])].append(entry)
            occurrences = defaultdict(int)
            for diagnostic in diagnostics:
                relative = diagnostic['relative']
                span = diagnostic['labels'][0]['span']
                line, column = span['line'], span['column']
                entry = diagnostic.get('policy')
                previous = None
                if entry:
                    key = (relative, entry['case'], entry['key'])
                    index = occurrences[key]
                    occurrences[key] += 1
                    previous = values[key][index] if index < len(values[key]) else None
                if not any(start <= line < end for start, end in selected[relative]):
                    old += 1
                    continue
                if rule in ('no-test-doubles', 'no-flake-masking') and protected(relative, entry):
                    exempt += 1
                    continue
                if rule in ('no-flake-masking', 'no-fixed-sleep'):
                    value = entry['value']
                    before = previous['value'] if previous else 0
                    if previous and entry['expression'] == previous['expression']:
                        reduced += 1
                        continue
                    if value is None or before is None:
                        raise ValueError(f'{relative}:{line}:{column}: cannot compare changed {rule} value: '
                                         f'{previous["expression"] if previous else "0"} -> {entry["expression"]}')
                    if value <= before:
                        reduced += 1
                        continue
                failures += 1
                message = diagnostic['message'].replace('\n', ' ')
                print(f'{relative}:{line}:{column}: {rule}: {message}')
            if rule == 'no-test-doubles':
                for relative, item in prior_metadata.items():
                    remaining = defaultdict(int)
                    for trigger in metadata.get(relative, {}).get('triggers', []):
                        remaining[(trigger['case'], trigger['key'])] += 1
                    for trigger in item['triggers']:
                        key = (trigger['case'], trigger['key'])
                        if remaining[key]:
                            remaining[key] -= 1
                            continue
                        if not protected(relative, trigger):
                            continue
                        if not any(start <= trigger['end'] and trigger['line'] < end
                                   for start, end in removed[relative]):
                            continue
                        if links:
                            print(f'{relative}:{trigger["line"]}: protected trigger removal: ruling linked ({links[0]})')
                            continue
                        failures += 1
                        removals += 1
                        print(f'{relative}:{trigger["line"]}: protected trigger removed; '
                              'link the catching judge\'s ruling in the PR body.')
    print(f'{"FAIL" if failures else "PASS"}: {len(selected)} changed test files; '
          f'{failures - removals} added-line findings; {old} old findings ignored; '
          f'{exempt} protected findings exempt; {reduced} non-increases ignored; '
          f'{removals} protected trigger removals without ruling.')
    return int(bool(failures))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=('select', 'install', 'check'))
    parser.add_argument('--root', type=Path, default=Path.cwd())
    parser.add_argument('--base', default='origin/main')
    parser.add_argument('--head', default='HEAD')
    parser.add_argument('--tools', type=Path)
    parser.add_argument('--out', type=Path)
    args = parser.parse_args()
    root = args.root.resolve()
    tools = args.tools.resolve() if args.tools else None
    if args.command == 'install':
        if not tools:
            parser.error('--tools is required for install')
        install(tools)
        return 0
    merge_base, selected = select(root, args.base, args.head)
    print(f'Diff-scoped lint: merge base {merge_base}; head {git(root, "rev-parse", args.head).strip()}')
    print('Changed test files:', *selected, sep='\n  ')
    if args.command == 'select':
        if os.environ.get('GITHUB_OUTPUT'):
            with open(os.environ['GITHUB_OUTPUT'], 'a') as output:
                output.write(f'changed={str(bool(selected)).lower()}\n')
        return 0
    if not tools or not args.out:
        parser.error('--tools and --out are required for check')
    if git(root, 'rev-parse', 'HEAD').strip() != git(root, 'rev-parse', args.head).strip():
        raise ValueError('--head must be the checked-out candidate')
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    (out / 'selection.json').write_text(json.dumps({'merge_base': merge_base, 'files': selected}, indent=2) + '\n')
    return check(root, tools, selected, out, merge_base, args.head)


if __name__ == '__main__':
    try:
        sys.exit(main())
    except (OSError, ValueError, KeyError, subprocess.CalledProcessError) as error:
        print(f'test-lint: ERROR: {error}', file=sys.stderr)
        sys.exit(2)
