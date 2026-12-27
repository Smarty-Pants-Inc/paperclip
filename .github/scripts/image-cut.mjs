// Does this push cut a build? The image workflow asks this before it builds, stores and names an image.
// A cut is a landed change of release/cut.json, for example {"build": 19, "cut": 1, "line": "future-line"}. `cut` counts the tries for one build.
// The path filter of the workflow is not enough: GitHub ignores it for a push of more than 1,000 commits, and a merge of one line into the other,
// or a revert, changes the file too. So the file must name the pushed line, and its build and cut must be higher than before the push.
// Reads BEFORE, AFTER and LINE. Says why, and writes build=true or build=false to $GITHUB_OUTPUT. A file that is not in its form is an error.
import { spawnSync } from "node:child_process";
import { appendFileSync } from "node:fs";

const FILE = "release/cut.json";
const LINES = ["fix-line", "future-line"];
const { BEFORE, AFTER, LINE, GITHUB_OUTPUT } = process.env;

function git(...args) {
  const done = spawnSync("git", args, { encoding: "utf8" });
  if (done.error) throw done.error;
  return done;
}

function must(...args) {
  const done = git(...args);
  if (done.status !== 0) throw new Error(`git ${args[0]} ended with ${done.status}: ${done.stderr.trim()}`);
  return done.stdout;
}

/** The text of the file at a commit, or null when that commit does not have it. A commit that cannot be read is an error, never "no file". */
function textAt(commit) {
  if (git("cat-file", "-e", `${commit}^{commit}`).status !== 0) must("fetch", "--quiet", "--no-tags", "--depth=1", "origin", commit);
  return must("ls-tree", "--name-only", commit, "--", FILE).trim() ? must("show", `${commit}:${FILE}`) : null;
}

function parse(text) {
  const value = JSON.parse(text);
  const keys = value && typeof value === "object" ? Object.keys(value).sort().join() : "";
  if (keys !== "build,cut,line" || !Number.isSafeInteger(value.build) || value.build < 1 || !Number.isSafeInteger(value.cut) || value.cut < 0 ||
    !LINES.includes(value.line)) throw new Error(`${FILE} must hold exactly build (1 or more), cut (0 or more) and line (${LINES.join(" or ")})`);
  return value;
}

/** The cut before the push. A file that was not in its form counts as none, so that a repair of it can cut. */
function earlier(text) {
  try {
    return text === null ? null : parse(text);
  } catch {
    return null;
  }
}

function decide() {
  for (const [name, value] of Object.entries({ BEFORE, AFTER })) if (!/^[0-9a-f]{40}$/.test(value ?? "")) throw new Error(`${name} is not a full commit`);
  if (/^0+$/.test(BEFORE)) return [false, "the line is new"];
  const [was, is] = [textAt(BEFORE), textAt(AFTER)];
  if (is === null) return [false, `there is no ${FILE}`];
  if (is === was) return [false, `${FILE} did not change`];
  const [before, now] = [earlier(was), parse(is)];
  if (now.line !== LINE) return [false, `the file is for ${now.line}, and this push is on ${LINE}`];
  if (before && (now.build < before.build || (now.build === before.build && now.cut <= before.cut)))
    return [false, `build ${now.build}, cut ${now.cut} is not higher than build ${before.build}, cut ${before.cut}`];
  return [true, `build ${now.build}, cut ${now.cut} on ${now.line}`];
}

const [build, why] = decide();
if (GITHUB_OUTPUT) appendFileSync(GITHUB_OUTPUT, `build=${build}\n`);
console.log(`${build ? "cut" : "no cut"}: ${why}`);
