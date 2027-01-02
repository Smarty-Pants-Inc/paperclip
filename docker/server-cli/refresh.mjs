import { execFileSync } from "node:child_process";
import { copyFileSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { parseArgs } from "node:util";
import current from "./package.json" with { type: "json" };
import lock from "./package-lock.json" with { type: "json" };

const { values: { draft, only } } = parseArgs({
  options: { draft: { type: "boolean" }, only: { type: "string" } },
});
const { dependencies, ...manifest } = current;
const programs = {
  "@anthropic-ai/claude-code": "Claude Code",
  "@google/gemini-cli": "Gemini",
  "@moonshot-ai/kimi-code": "Kimi",
  "@openai/codex": "Codex",
  "opencode-ai": "OpenCode",
};
const target = "future-line";
const git = (...args) => execFileSync("git", args, { encoding: "utf8" }).trim();

function publish(body, count) {
  if (git("status", "--porcelain")) throw new Error("Start with a clean checkout");
  const head = git("rev-parse", "HEAD");
  if (git("ls-remote", "--exit-code", "origin", `refs/heads/${target}`).split("\t")[0] !== head) {
    throw new Error(`Start at the current origin/${target}`);
  }
  const branch = `chore/refresh-server-cli/${new Date().toISOString().slice(0, 10)}-${head.slice(0, 8)}`;
  const title = `Refresh server CLI versions (${count} locked packages changed)`;
  git("switch", "-c", branch);
  for (const file of ["package.json", "package-lock.json"]) {
    copyFileSync(join(cwd, file), new URL(file, import.meta.url));
  }
  git("commit", "-m", title, "--", "docker/server-cli/package.json", "docker/server-cli/package-lock.json");
  git("push", "origin", `HEAD:refs/heads/${branch}`);
  execFileSync("gh", [
    "pr", "create", "--draft", "--base", target, "--head", branch, "--label", "v2-review",
    "--title", title, "--body-file", "-",
  ], { input: body, stdio: ["pipe", "inherit", "inherit"], env: { ...process.env, GH_PROMPT_DISABLED: "1" } });
}

const before = new Date(Date.now() - 3 * 24 * 60 * 60 * 1000).toISOString();
const specs = Object.entries(dependencies).map(([name, version]) => {
  const requested = only?.slice(only.lastIndexOf("@") + 1);
  if (only && only === `${name}@${requested}`) return only;
  return `${name}@${only ? version : ">=" + version}`;
});
if (only !== undefined && (!specs.includes(only) || !/@\d+\.\d+\.\d+$/.test(only))) {
  throw new Error("--only requires one CLI package and an exact version, e.g. @openai/codex@0.179.0");
}

const cwd = mkdtempSync(join(tmpdir(), "server-cli-"));
try {
  writeFileSync(join(cwd, "package.json"), JSON.stringify(manifest, null, 2) + "\n");
  execFileSync("npm", [
    "install", "--package-lock-only", "--ignore-scripts", "--save-exact",
    "--no-audit", "--no-fund", `--before=${before}`, ...specs,
  ], { cwd, stdio: "inherit" });
  copyFileSync(new URL("verify-lock.mjs", import.meta.url), join(cwd, "verify-lock.mjs"));
  execFileSync(process.execPath, ["verify-lock.mjs"], { cwd, stdio: "inherit" });
  const next = JSON.parse(readFileSync(join(cwd, "package-lock.json"), "utf8")).packages;
  const keys = new Set([...Object.keys(lock.packages), ...Object.keys(next)]);
  const changed = [...keys].filter((key) => key && (
    lock.packages[key]?.version !== next[key]?.version || lock.packages[key]?.integrity !== next[key]?.integrity
  ));
  if (!changed.length) {
    console.log("No server CLI packages changed.");
  } else {
    const table = Object.entries(dependencies).map(([name, old]) =>
      `| ${programs[name]} | ${old} | ${next[""].dependencies[name]} |`).join("\n");
    const body = readFileSync(new URL("refresh-body.md", import.meta.url), "utf8")
      .replace("{{table}}", table).replace("{{count}}", String(changed.length));
    console.log(body);
    if (draft) publish(body, changed.length);
  }
} finally {
  rmSync(cwd, { recursive: true, force: true });
}
