import { execFileSync, spawn } from "node:child_process";
import { appendFile, chmod, cp, mkdir, stat } from "node:fs/promises";
import { dirname } from "node:path";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { runBoxCommand } from "./box-commands.fork.js";

/** Every command runs inside the box; files cross by copy. `named` gets a line for each command that the server gives a name
 * of its own, such as a Runner launch, and whether that command touches a memory-killer score. */
export function boxRunner(box: { pid: number; commands?: string; named: string }): CommandManagedRuntimeRunner {
  const sync: NonNullable<CommandManagedRuntimeRunner["syncIn"]> = async operations => ({
    operations: await Promise.all(operations.map(async ({ operationId, files }) => {
      let bytesTransferred = 0;
      for (const file of files) {
        await mkdir(dirname(file.targetPath), { recursive: true });
        if (file.kind === "directory" && file.preserveSourceEntries) {
          // The provider archive is made by the box, not by the preliminary
          // checkpoint command. Use the requested literal exclusions.
          await mkdir(file.targetPath, { recursive: true });
          const archive = execFileSync("tar", ["--no-wildcards", ...(file.exclude ?? []).map(name => `--exclude=./${name}`),
            "-cf", "-", "-C", file.sourcePath, "."], { maxBuffer: 80 * 1024 * 1024 });
          execFileSync("tar", ["-xf", "-", "-C", file.targetPath], { input: archive });
          bytesTransferred += archive.length;
        } else await cp(file.sourcePath, file.targetPath, { recursive: file.kind === "directory", verbatimSymlinks: true });
        if (file.mode) await chmod(file.targetPath, file.mode);
        if (file.kind === "file") bytesTransferred += (await stat(file.targetPath)).size;
      }
      return { operationId, filesTransferred: files.length, bytesTransferred };
    })) });
  return { syncIn: sync, syncOut: sync, async execute({ command, args = [], cwd, env, stdin, timeoutMs }) {
    const startedAt = new Date().toISOString();
    if (args[2]?.startsWith("paperclip-")) await appendFile(box.named, `${JSON.stringify({ name: args[2], scores: args.some(arg => arg.includes("oom_score_adj")) })}\n`);
    if (box.commands) {
      const result = await runBoxCommand(box.commands, { command, args, cwd: cwd ?? "/", env: { ...process.env, ...env }, stdin, timeoutMs: timeoutMs ?? 30_000 });
      return { ...result, startedAt, pid: null };
    }
    const child = spawn("nsenter", ["--preserve-credentials", "--user", "--mount", "--net", "--target", String(box.pid),
      `--wdns=${cwd ?? "/"}`, "--", command, ...args], { env: { ...process.env, ...env }, stdio: ["pipe", "pipe", "pipe"] });
    let stdout = "", stderr = "", timedOut = false;
    child.stdout.setEncoding("utf8").on("data", chunk => { stdout += chunk; });
    child.stderr.setEncoding("utf8").on("data", chunk => { stderr += chunk; });
    child.stdin.on("error", () => undefined);
    child.stdin.end(stdin);
    const timer = setTimeout(() => { timedOut = true; child.kill("SIGKILL"); }, timeoutMs ?? 30_000);
    try {
      return await new Promise<Awaited<ReturnType<CommandManagedRuntimeRunner["execute"]>>>((resolve, reject) => {
        child.once("error", reject);
        child.once("close", (exitCode, signal) => resolve({ exitCode, signal, stdout, stderr, timedOut, startedAt, pid: child.pid ?? null }));
      });
    } finally { clearTimeout(timer); }
  } };
}
