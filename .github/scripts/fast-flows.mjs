import { appendFileSync } from "node:fs";
import { execFileSync } from "node:child_process";
import { mergeDiff, queueDiff } from "./ci-diff.mjs";
import { documentationInput } from "./ci-inputs.mjs";

// Skip only known non-inputs. In particular, the flow server and three fixtures live with the other browser tests.
function outside(file) {
  if (/(^|\/)(package\.json|package-lock\.json|pnpm-lock\.yaml|tsconfig[^/]*\.json|vite\.config\.[cm]?[jt]s)$/.test(file)) return false;
  if (documentationInput(file) || /^(?:[^/]+|(?:doc|docs|tests\/fast-flows)\/.+)\.md$/.test(file)) return true;
  if (/(^|\/)(?:vitest\.(?:config|setup)\.[cm]?[jt]s|unit-tests-off\.json)$/.test(file)) return true;
  if (/^scripts\/(?:run-vitest-stable|native-e2e|(?:general-server|chat|e2e)-shard)[^/]*\.(?:mjs|json)$/.test(file)) return true;
  if (/^tests\/(?:fast-flows\/|e2e\/(?:start-e2e-server\.ts|fixtures\/))/.test(file)) return false;
  if (/^\.github\/(?:actions\/setup-ci-dependencies\/|workflows\/fast-flows\.yml|scripts\/(?:fast-flows|ci-diff|ci-inputs)\.mjs)/.test(file)) return false;
  return /^(?:\.github\/|scripts\/ci\/|tests\/)|(?:^|\/)__tests__\/|\.(?:test|spec)\.[cm]?[jt]sx?$/.test(file);
}

const { diff, changed } = mergeDiff(process.env.GITHUB_SHA, process.env.PR_HEAD);

// Check each landing, not just the net change. A shallow boundary or an unrelated base means no reuse.
function compatible(base, earlier) {
  const history = execFileSync("git", ["rev-list", "--first-parent", "--max-count=32", base],
    { encoding: "utf8" }).trim().split("\n");
  const end = history.indexOf(earlier);
  return end > 0 && history.slice(0, end).every((sha, i) =>
    queueDiff(history[i + 1], sha).changed.every(outside));
}

const { CANDIDATE, EARLIER_BASE } = process.env;
if (CANDIDATE && compatible(diff.base, EARLIER_BASE)) {
  const reason = `Score run ${CANDIDATE} again: only non-inputs landed from ${EARLIER_BASE} to ${diff.base}.`;
  console.log(reason);
  appendFileSync(process.env.GITHUB_STEP_SUMMARY, reason + "\n");
  appendFileSync(process.env.GITHUB_OUTPUT, "earlier=" + CANDIDATE + "\n");
  process.exit(0);
}
const listOnly = changed.length === 1 && changed[0] === "tests/fast-flows/known-reds.json";
const skip = listOnly || (changed.length > 0 && changed.every(outside));
const message = listOnly
  ? "Only the known list changed. Check the entries and approval, not the app."
  : skip
  ? "Nothing to run, because only documentation, CI or other tests changed."
  : "All flows, because the change can affect the app or the flow runner, or the comparison is empty.";
console.log(message);
appendFileSync(process.env.GITHUB_STEP_SUMMARY, message + "\n");
appendFileSync(process.env.GITHUB_OUTPUT, "skip=" + skip + "\n");
