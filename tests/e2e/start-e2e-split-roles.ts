import { spawn, type ChildProcess } from "node:child_process";
import fs from "node:fs";
import net from "node:net";
import path from "node:path";

// PAPERCLIP_E2E_SPLIT_ROLES=1 runs the e2e server the way a split deployment
// does (docs/deploy/environment-variables.md, "Split server processes"): one
// `api` process serves the UI and API on the e2e port, and two `controller`
// processes own runs and background queues on private ports. All three share
// the launcher's Postgres and instance directory, with cross-process work on.
// Each process writes its own log to tests/e2e/split-role-logs/.

export const SPLIT_ROLES_READY_LINE = "paperclip e2e split roles ready";

type RoleProcess = { name: string; port: number; child: ChildProcess; exited: Promise<string> };

export function splitRolesEnabled(env: NodeJS.ProcessEnv = process.env): boolean {
  const raw = (env.PAPERCLIP_E2E_SPLIT_ROLES ?? "").trim().toLowerCase();
  return raw === "1" || raw === "true";
}

async function freePort(): Promise<number> {
  return await new Promise<number>((resolve, reject) => {
    const server = net.createServer();
    server.unref();
    server.on("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      if (!address || typeof address === "string") {
        server.close(() => reject(new Error("Failed to allocate a controller port")));
        return;
      }
      server.close((error) => (error ? reject(error) : resolve(address.port)));
    });
  });
}

async function healthy(port: number): Promise<boolean> {
  try {
    const response = await fetch(`http://127.0.0.1:${port}/api/health`, { signal: AbortSignal.timeout(2_000) });
    return response.ok;
  } catch {
    return false;
  }
}

// Poll every process's health until all three answer, failing at once if one exits.
async function waitForHealth(processes: RoleProcess[]): Promise<void> {
  const pending = new Set(processes);
  const exited = Promise.race(processes.map((p) => p.exited.then((how) => {
    throw new Error(`split-role process ${p.name} exited before it was healthy (${how}); see its log in tests/e2e/split-role-logs/`);
  })));
  exited.catch(() => {});
  while (pending.size > 0) {
    for (const p of [...pending]) if (await healthy(p.port)) pending.delete(p);
    if (pending.size === 0) break;
    await Promise.race([exited, new Promise((resolve) => setTimeout(resolve, 250))]);
  }
}

export async function startSplitRoleServers(options: {
  repoRoot: string;
  webPort: number;
  connectionString: string;
}): Promise<(signal?: "SIGINT" | "SIGTERM") => Promise<void>> {
  const logsDir = path.join(options.repoRoot, "tests/e2e/split-role-logs");
  fs.rmSync(logsDir, { recursive: true, force: true });
  fs.mkdirSync(logsDir, { recursive: true });
  const database = new URL(options.connectionString);
  const shared: NodeJS.ProcessEnv = {
    ...process.env,
    DATABASE_URL: options.connectionString,
    PAPERCLIP_CROSS_PROCESS_WORK: "true",
    PAPERCLIP_CROSS_PROCESS_DIRECT_DATABASE_ENDPOINTS: `${database.hostname}:${database.port}${database.pathname}`,
    PAPERCLIP_WEB_COUNT: "1",
    PAPERCLIP_WORKER_COUNT: "2",
  };
  const roles = [
    { name: "web", port: options.webPort, serverRole: "api", processRole: "web" },
    { name: "worker-1", port: await freePort(), serverRole: "controller", processRole: "worker" },
    { name: "worker-2", port: await freePort(), serverRole: "controller", processRole: "worker" },
  ];
  const processes: RoleProcess[] = roles.map((role) => {
    const log = fs.openSync(path.join(logsDir, `${role.name}.log`), "a");
    const ownUrl = `http://127.0.0.1:${role.port}`;
    const child = spawn(process.execPath, ["cli/node_modules/tsx/dist/cli.mjs", "server/src/index.ts"], {
      cwd: options.repoRoot,
      stdio: ["ignore", log, log],
      env: {
        ...shared,
        PORT: String(role.port),
        PAPERCLIP_SERVER_ROLE: role.serverRole,
        PAPERCLIP_PROCESS_ROLE: role.processRole,
        // The web process keeps the e2e base URL; a controller names its own port.
        ...(role.name === "web" ? {} : { PAPERCLIP_API_URL: ownUrl, PAPERCLIP_PUBLIC_URL: ownUrl }),
      },
    });
    fs.closeSync(log);
    const exited = new Promise<string>((resolve) => {
      child.once("exit", (code, signal) => resolve(signal ? `signal ${signal}` : `exit code ${code}`));
    });
    return { name: role.name, port: role.port, child, exited };
  });

  const stop = async (signal: "SIGINT" | "SIGTERM" = "SIGTERM") => {
    for (const p of processes) if (p.child.exitCode === null && p.child.signalCode === null) p.child.kill(signal);
    await Promise.all(processes.map((p) => p.exited));
  };

  try {
    await waitForHealth(processes);
  } catch (error) {
    await stop();
    throw error;
  }
  console.log(`${SPLIT_ROLES_READY_LINE}: ${processes.map((p) => `${p.name} :${p.port}`).join(", ")}`);
  return stop;
}
