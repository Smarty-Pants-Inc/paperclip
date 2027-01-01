// Read only Actions metadata, never the pull request's checkout, logs or artifacts.
import { execFileSync } from "node:child_process";
import { appendFileSync } from "node:fs";

const { COUNT_RUN_ID: id, GITHUB_REPOSITORY: repo, GITHUB_STEP_SUMMARY: summary } = process.env;
if (!repo || !/^[1-9]\d*$/.test(id)) throw new Error("Set GITHUB_REPOSITORY and COUNT_RUN_ID");
const api = (path, ...args) => execFileSync("gh", ["api", `repos/${repo}/${path}`, ...args], {
  encoding: "utf8", maxBuffer: 32 * 1024 * 1024,
});
const get = path => JSON.parse(api(path));
const pages = path => JSON.parse(api(path, "--paginate", "--slurp"));
const runPath = `actions/runs/${id}`;
const firstFailure = run => run.run_attempt === 1 && run.status === "completed" && run.conclusion === "failure";

function lostRunner(job) {
  // A lost machine during cleanup must not turn a failed test into a retry.
  if (job.conclusion !== "failure" || job.steps?.some(step => step.conclusion === "failure")) return false;
  const failures = pages(`check-runs/${job.id}/annotations?per_page=100`).flat()
    .filter(note => note.annotation_level === "failure");
  return failures.length > 0 && failures.every(note => note.path === ".github" && note.start_line === 1 &&
    note.message?.startsWith("The hosted runner lost communication with the server."));
}

function rerun() {
  const run = get(runPath);
  const pr = /^Count #([1-9]\d*)$/.exec(run.display_title)?.[1];
  if (!pr || !firstFailure(run) || run.event !== "pull_request" || run.path !== ".github/workflows/count-start.yml" ||
      run.head_repository?.full_name !== repo) return "Not a failed first count on this repository.";

  const jobs = pages(`${runPath}/attempts/1/jobs?per_page=100`).flatMap(page => page.jobs);
  const lost = jobs.filter(lostRunner);
  if (!lost.length) return "No job failed solely because its hosted runner disconnected.";
  // The endpoint starts another attempt, not a batch. Never fall back to all failures.
  const job = lost[0];
  const evidence = `Hosted runner lost: ${lost.map(item => item.id).join(", ")}.`;
  const target = `actions/jobs/${job.id}/rerun`;

  // A stale re-run could cancel the new count in the same concurrency group.
  const pull = get(`pulls/${pr}`);
  if (pull.state !== "open" || pull.head.repo?.full_name !== repo || pull.head.sha !== run.head_sha ||
      !["future-line", "fix-line"].includes(pull.base.ref)) return `${evidence} Pull request closed or moved.`;
  const counts = pages(`actions/workflows/count-start.yml/runs?event=pull_request&head_sha=${run.head_sha}&per_page=100`)
    .flatMap(page => page.workflow_runs);
  if (counts.some(other => other.id > run.id && other.display_title === run.display_title) || !firstFailure(get(runPath))) {
    return `${evidence} Superseded count or attempt.`;
  }
  if (!process.argv.includes("--apply")) return `${evidence} Dry run: would POST ${target}.`;
  api(target, "--method", "POST");
  return `${evidence} Requested job ${job.id} only. GitHub also runs its dependents.`;
}

const message = rerun();
console.log(message);
if (summary) appendFileSync(summary, `${message}\n`);
