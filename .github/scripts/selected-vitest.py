"""Run the approved selection, without passing workflow commands or credentials to it."""

import collections
import json
import os
from pathlib import Path
import re
import selectors
import signal
import subprocess
import tempfile
import time
from urllib.request import Request, urlopen

# Reserve two minutes for the runner to deliver its result before the hard stop.
START = int(os.environ["START"])
DEADLINE = START + 348 * 60
SILENCE = 30 * 60
request = json.loads(os.environ["REQUEST"])
side = os.environ["SIDE"]
files = list(dict.fromkeys(request["files"]))
# A repeat uses an exact, already checked-out tree. In particular, never
# overlay the new test on the base. Both sides share one wall-clock budget.
repeat = side == "repeat"
second = repeat and os.environ.get("ROUND") == "2"
if repeat:
    root = Path.cwd()
    # Leave room to deliver the last record before either hard deadline.
    DEADLINE = min(START + 19 * 60, int(os.environ.get("WORKER_START", START)) + 930)
else:
    root = Path.cwd() / "source"
    root.mkdir()
# Some cases run only on a hosted machine and ask for the last two.
child_env = {k: os.environ[k] for k in ("PATH", "HOME", "USER", "LANG", "PNPM_HOME", "GITHUB_ACTIONS", "RUNNER_TEMP")
             if k in os.environ}
child_env.update(CI="true", NO_COLOR="1", MAX_WORKERS="2", PAPERCLIP_CI_NATIVE_RUNNER_LANE="1",
                 DO_NOT_TRACK="1", E2E_TELEMETRY_DISABLED="1")
tail = collections.deque(maxlen=200)
failures = []
notes = []


def record(line):
    text = re.sub(r"\x1b\[[0-9;]*m", "", line.decode(errors="replace")).rstrip("\r")
    tail.append(text[:2048])
    if repeat and len(text) > 2048:
        print("COUNT clipped", flush=True)
    print("| " + text[:2048], flush=True)


def run(*argv, cwd=root):
    record(("Running " + " ".join(argv)).encode())
    proc = subprocess.Popen(argv, cwd=cwd, env=child_env, start_new_session=True,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    pending = b""
    quiet = time.time() + SILENCE
    try:
        with selectors.DefaultSelector() as selector:
            selector.register(proc.stdout, selectors.EVENT_READ)
            while True:
                now = time.time()
                if now >= DEADLINE:
                    raise TimeoutError("Total time limit reached")
                if now >= quiet:
                    raise TimeoutError(f"No line of output for {SILENCE} seconds")
                wait = min(DEADLINE, quiet) - now
                if not selector.get_map():
                    try:
                        return proc.wait(timeout=wait)
                    except subprocess.TimeoutExpired:
                        continue
                if not selector.select(wait):
                    continue
                chunk = os.read(proc.stdout.fileno(), 65536)
                if not chunk:
                    selector.unregister(proc.stdout)
                    continue
                *lines, pending = (pending + chunk).split(b"\n")
                pending = pending[:8192]
                if lines:
                    quiet = time.time() + SILENCE
                    for line in lines:
                        record(line)
    finally:
        if proc.returncode is None:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            proc.wait()
        if pending:
            record(pending)


def require(*argv):
    if run(*argv):
        raise RuntimeError("Failed: " + " ".join(argv[:3]))


def checkout():
    head = request["sha"]
    commit = request["base"] if side == "base" else head
    url = os.environ["GITHUB_SERVER_URL"] + "/" + os.environ["GITHUB_REPOSITORY"] + ".git"
    require("git", "init", "-q")
    require("git", "remote", "add", "origin", url)
    require("git", "fetch", "-q", "--no-tags", "--depth=1", "origin", *dict.fromkeys([head, commit]))
    missing = set(files) - regular_files(head)
    if missing:
        raise RuntimeError("Not regular files on the head: " + ", ".join(sorted(missing)))
    require("git", "checkout", "--detach", "-q", commit)
    if side == "base":
        require("git", "restore", "--source", head, "--", *files)


def regular_files(head):
    # Validate every entry against the head tree before running any install hook.
    tree = subprocess.check_output(["git", "ls-tree", "-z", head, "--", *files], cwd=root, env=child_env)
    return {entry.split(b"\t", 1)[1].decode() for entry in tree.split(b"\0") if entry.startswith(b"100")}


def install():
    # Only the refresh bot may commit pnpm-lock.yaml, so on a branch that adds a
    # package it is stale. Resolve it in place then, as the other CI lanes do.
    # Ask about this lockfile alone first. No script runs here, so an install
    # inside a script cannot answer for it.
    if run("pnpm", "install", "--frozen-lockfile", "--lockfile-only", "--ignore-scripts"):
        # Any other failure stays a failure. pnpm names a stale lockfile itself.
        stale = ("ERR_PNPM_OUTDATED_LOCKFILE", "ERR_PNPM_LOCKFILE_CONFIG_MISMATCH")
        if not any(line.lstrip().startswith(stale) for line in tail):
            raise RuntimeError("Failed: pnpm install --frozen-lockfile")
        require("pnpm", "install", "--resolution-only", "--ignore-scripts", "--no-frozen-lockfile")
        notes.append("pnpm-lock.yaml was stale and was resolved in place")
    require("pnpm", "install", "--frozen-lockfile")


def first_round_complete():
    # Actions has job dependencies, not a cross-job step event. Keep the
    # same machines and builds. Only wait while the other first steps run.
    # Read public run metadata without passing any credentials to this job.
    count = int(os.environ["WORKERS"])
    if count not in (2, 4, 6):
        return False
    names = {f"suite / repeat / Vitest {target} batch {i}"
             for target in ("merge", "base") for i in range(1, 1 + count // 2)}
    run = os.environ["GITHUB_RUN_ID"]
    repo = os.environ["GITHUB_REPOSITORY"]
    url = f"https://api.github.com/repos/{repo}/actions/runs/{run}/attempts/1/jobs?per_page=100"
    delay = 2
    while time.time() < DEADLINE:
        jobs = []
        for page in range(1, 4):
            remaining = DEADLINE - time.time()
            if remaining <= 0:
                return False
            req = Request(f"{url}&page={page}", headers={"Accept": "application/vnd.github+json"})
            with urlopen(req, timeout=min(10, remaining)) as response:
                data = json.load(response)
            jobs.extend(data["jobs"])
            if len(jobs) >= data["total_count"]:
                break
        if len(jobs) != data["total_count"]:
            return False
        workers = [j for j in jobs if j["name"] in names]
        if len(workers) != count or {j["name"] for j in workers} != names:
            return False
        ready = 0
        for job in workers:
            steps = [s for s in job["steps"] if s["name"] == "First Vitest round"]
            if len(steps) == 1 and steps[0]["conclusion"] == "success" and steps[0]["status"] == "completed":
                ready += 1
            elif job["status"] == "completed" or any(s["status"] == "completed" for s in steps):
                return False
        if ready == count:
            return time.time() < DEADLINE
        if delay >= DEADLINE - time.time():
            return False
        time.sleep(delay)
        delay = min(delay * 2, 60)
    return False


def test():
    if os.environ.get("GITHUB_RUN_ATTEMPT", "1") != "1":
        raise RuntimeError("Send a new dispatch instead of rerunning")
    if repeat:
        sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, env=child_env).decode().strip()
        if sha != request["sha"] or not 1 <= len(files) <= 40:
            raise RuntimeError("Wrong repeat checkout or file count")
        # A new test can be absent on the base. Do not overlay it or
        # discard the other files assigned to this worker.
        eligible = regular_files(sha).intersection(files)
        if second:
            try:
                if not first_round_complete():
                    print("No second round: first round not confirmed within budget.")
                    return
            except (OSError, ValueError, KeyError, TypeError):
                print("No second round: could not read the other workers.")
                return
        print(("COUNT second " if second else "COUNT checkout ") + sha, flush=True)
        child_env["PAPERCLIP_VITEST_RETRY"] = "0"
        for name in ("RUSTUP_TOOLCHAIN", "GITHUB_RUN_ID", "GITHUB_RUN_ATTEMPT"):
            if name in os.environ:
                child_env[name] = os.environ[name]
    else:
        checkout()
        eligible = files
    if not second and eligible:
        install()
        require("node", "scripts/ensure-plugin-build-deps.mjs")
        if any(f.startswith(("server/", "packages/paperclip-runner/")) for f in eligible):
            for task in ("ensure:eval-build-deps", "build:rust"):
                require("pnpm", "--filter", "@paperclipai/paperclip-runner", "run", task)

    incomplete = False
    total = skipped = 0
    with tempfile.TemporaryDirectory() as tmp:
        for index, path in enumerate(files):
            if repeat:
                print("COUNT file " + path, flush=True)
                if path not in eligible:
                    print("| No result: not a regular file at this revision.")
                    print("COUNT end -1", flush=True)
                    incomplete = True
                    continue
            package = (root / path).parent
            while package != root and not (package / "package.json").is_file():
                package = package.parent
            report = Path(tmp) / f"{index}.json"
            # Positional CLI filters also match siblings such as .test.tsx.
            code = run("node", str(root / "scripts/ci/run-selected-vitest.mjs"), "--maxWorkers=2",
                       *(["--retry=0"] if repeat else []),
                       "--reporter=verbose", "--reporter=json", f"--outputFile.json={report}",
                       str(root / path), cwd=package)
            try:
                report_data = json.loads(report.read_text())
                suites = report_data["testResults"]
                tests = [t for suite in suites if Path(suite["name"]) == root / path for t in suite["assertionResults"]]
            except (OSError, ValueError, KeyError):
                tests = []
            if repeat:
                # Passing a sibling or skipping the original case proves nothing.
                for case in tests:
                    title = " > ".join([*case["ancestorTitles"], case["title"]])
                    print("COUNT case " + json.dumps([title, case["status"]]), flush=True)
                expected = int(any(t["status"] == "failed" for t in tests))
                complete = (tests and code == expected and len(suites) == 1
                            and report_data.get("numTotalTests") == len(tests)
                            and report_data.get("numFailedTests") == sum(t["status"] == "failed" for t in tests)
                            and report_data.get("numPassedTests") == sum(t["status"] == "passed" for t in tests))
                print("COUNT end " + str(len(tests) if complete else -1), flush=True)
                if not complete or any(t["status"] not in ("passed", "failed") for t in tests):
                    incomplete = True
                continue
            total += len(tests)
            skipped += sum(t["status"] == "skipped" for t in tests)
            failed = [t["fullName"] for t in tests if t["status"] == "failed"]
            if failed:
                failures.extend(f"{path}: {name}" for name in failed)
            elif code or not any(t["status"] == "passed" for t in tests):
                failures.append(f"{path}: Vitest failed or no tests ran")
    if incomplete:
        raise RuntimeError("Incomplete repeat results")
    if skipped:
        notes.append(f"{skipped} of {total} tests skipped")
    return "Failed" if failures else "Passed"


if repeat:
    test()
    raise SystemExit(0)

try:
    status = test()
except Exception as error:
    status = str(error)[:1000]

# A check's text field holds 64 KiB across both machines. Retain the last
# 200 lines, shortening wide lines when needed to fit the available space.
width = 2048
while len("\n".join(line[:width] for line in tail).encode()) > 29000:
    width //= 2
result = {"status": "; ".join([f"{status} in {int(time.time()) - START}s", *notes]),
          "failed": "\n".join(failures).encode()[:12000].decode(errors="ignore"), "tail": "\n".join(line[:width] for line in tail)}
with open(os.environ["GITHUB_OUTPUT"], "a") as out:
    print(f"{side}=" + json.dumps(result, ensure_ascii=False), file=out)
