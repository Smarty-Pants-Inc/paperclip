import { spawn } from "node:child_process";
import { existsSync } from "node:fs";
import { mkdir, mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { REMOTE_RUNNER_CHILD_LAUNCH_SCRIPT, REMOTE_RUNNER_PROCESS_STDERR_FILE } from "./native-session-executor.js";

const PROC_SCORE = "/proc/self/oom_score_adj";

/** Runs the launch script as the server sends it to a sandbox. A shell stands in for the Runner; it starts one tool. */
async function launch(options: { startAt?: number; scoreFile?: string } = {}) {
  const root = await mkdtemp(join(tmpdir(), "runner-oom-score-"));
  try {
    await mkdir(join(root, "state"));
    const script = REMOTE_RUNNER_CHILD_LAUNCH_SCRIPT.replaceAll(PROC_SCORE, options.scoreFile ?? PROC_SCORE);
    const raised = options.startAt === undefined ? "" : `printf ${options.startAt} > ${PROC_SCORE}; `;
    const child = spawn("/bin/sh", ["-c", `${raised}exec /bin/sh -c "$@"`, "caller", script, "paperclip-runner-child", join(root, "state/identity"),
      "nonce", "runner-id", join(root, "diagnostics"), "/bin/sh", "-c", `cat ${PROC_SCORE}; bash -c 'cat ${PROC_SCORE}'; exit 7`],
    { stdio: ["ignore", "pipe", "pipe"] });
    let stdout = "", stderr = "";
    child.stdout.on("data", chunk => { stdout += String(chunk); });
    child.stderr.on("data", chunk => { stderr += String(chunk); });
    const code = await new Promise<number | null>(resolve => child.once("close", resolve));
    return { code, stderr, scores: stdout.trim().split("\n").map(Number),
      identity: (await readFile(join(root, "state/identity"), "utf8")).split("\n").slice(0, 2), pid: child.pid,
      log: await readFile(join(root, "diagnostics", REMOTE_RUNNER_PROCESS_STDERR_FILE), "utf8") };
  } finally { await rm(root, { recursive: true, force: true }); }
}

describe.skipIf(!existsSync(PROC_SCORE))("the Runner's place when a sandbox runs out of memory", () => {
  it.each([
    ["stands above the user's systemd (100), with all it starts", undefined, 200],
    ["keeps a higher score that the sandbox gave it", 700, 700],
  ] as const)("%s", async (_name, startAt, expected) => {
    const own = Number(await readFile(PROC_SCORE, "utf8")), result = await launch({ startAt });
    expect(result).toMatchObject({ code: 7, stderr: "", log: "", identity: ["nonce", String(result.pid)] });
    expect(result.scores).toEqual(Array(2).fill(Math.max(own, expected)));
  });

  it.each(["/proc/self/no-such-file", "/proc/self/status"])("starts the Runner as before where the score can't be read or written (%s)", async scoreFile => {
    const own = Number(await readFile(PROC_SCORE, "utf8")), result = await launch({ scoreFile });
    expect(result).toMatchObject({ code: 7, stderr: "", log: "", scores: [own, own] });
  });
});
