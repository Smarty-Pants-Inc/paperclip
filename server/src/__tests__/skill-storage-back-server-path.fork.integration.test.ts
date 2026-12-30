import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { chmod, mkdir, mkdtemp, readdir, readFile, rename, rm, writeFile } from "node:fs/promises";
import { createServer as createNetServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join, relative, sep } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect } from "vitest";
import { companySkillRepositorySnapshots, companySkills, companySkillVersions, createDb } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { fakeCodexAppServer, realProcessIt } from "./helpers/native-restart.js";

// The real server, started as its own process, with the fork's fake provider as its AI command. File storage has lost an
// agent's skill for a moment: the task's run fails, as it should. Then the skill is back. The task's next run must read it
// again, hand it to the AI with every file, and succeed. The red: it failed on the old error, because the server had kept
// the setup without the skill. Each time a task starts the AI command, it copies the skills it finds, so the test reads what
// arrived. The server's own check of the command runs in another folder and isn't counted.
const serverRoot = fileURLToPath(new URL("../..", import.meta.url));
const stopLoader = fileURLToPath(new URL("../../../tests/e2e/fixtures/composer-stop-codex-loader.mjs", import.meta.url));
const DEADLINE_MS = 120_000;
const ENDED = ["succeeded", "failed", "cancelled", "timed_out"];

type RunRow = { runId: string; status: string; startedAt: string | null };

describe("a skill that is back in file storage, on a real server process", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let home: string;
  let child: ChildProcess | undefined;
  let origin = "";
  let cookie = "";
  let exited = false;
  const output: string[] = [];

  async function api<T = Record<string, any>>(method: string, path: string, body?: unknown): Promise<T> {
    const response = await fetch(`${origin}/api${path}`, { method, headers: { cookie, origin, "content-type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body) });
    const text = await response.text();
    expect(response.ok, `${method} ${path}: ${response.status} ${text.slice(0, 300)}`).toBe(true);
    if (!cookie) cookie = response.headers.getSetCookie().map(value => value.split(";")[0]).join("; ");
    return JSON.parse(text) as T;
  }

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("skill-storage-back-server-");
    home = await mkdtemp(join(tmpdir(), "skill-storage-back-"));
    await mkdir(join(home, "bin"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("base64"), { mode: 0o600 });
    await writeFile(join(home, "bin", "codex"), `#!/bin/sh\ncase "$CODEX_HOME" in ${JSON.stringify(join(home, "durable-sessions"))}/*)\n  mkdir -p ${JSON.stringify(home)}/arrived/$$ && cp -RL "$CODEX_HOME/skills/." ${JSON.stringify(home)}/arrived/$$ ;;\nesac\nexec ${JSON.stringify(fakeCodexAppServer)} --state-file ${JSON.stringify(home)}/state-$$.json "$@"\n`);
    await chmod(join(home, "bin", "codex"), 0o755);
    const reservation = createNetServer();
    await new Promise<void>(resolve => reservation.listen(0, "127.0.0.1", resolve));
    const port = (reservation.address() as AddressInfo).port;
    await new Promise<void>(resolve => reservation.close(() => resolve()));
    origin = `http://127.0.0.1:${port}`;
    const configPath = join(home, "config.json");
    await writeFile(configPath, JSON.stringify({
      $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
      database: { mode: "postgres", connectionString: database.connectionString, backup: { enabled: false, intervalMinutes: 60, dir: join(home, "backups") } },
      logging: { mode: "file", logDir: join(home, "logs") },
      server: { deploymentMode: "authenticated", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
      auth: { baseUrlMode: "auto", disableSignUp: false },
      storage: { provider: "local_disk", localDisk: { baseDir: join(home, "storage") } },
      secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: join(home, "master.key") } },
      telemetry: { enabled: false }, updates: { checkEnabled: false },
    }), { mode: 0o600 });
    child = spawn(process.execPath, ["--import", stopLoader, "--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), join(serverRoot, "src/index.ts")], {
      cwd: serverRoot, stdio: ["ignore", "pipe", "pipe"],
      env: {
        PATH: `${join(home, "bin")}:${process.env.PATH}`, TMPDIR: process.env.TMPDIR, HOME: home, NODE_ENV: "test",
        PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: configPath, PAPERCLIP_INSTANCE_ID: "skill-storage-back",
        PAPERCLIP_RUNNER_STATE_DIR: join(home, "durable-sessions"), CODEX_HOME: join(home, "codex"), OPENAI_API_KEY: "fixture-key",
        PAPERCLIP_STOP_CODEX_COMMAND: join(home, "bin", "codex"), PAPERCLIP_SECRETS_MASTER_KEY_FILE: join(home, "master.key"),
        DATABASE_URL: database.connectionString, PAPERCLIP_PUBLIC_URL: origin,
        PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_DECISION_SIGNING_SECRET: `${randomUUID()}${randomUUID()}`,
        PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(), BETTER_AUTH_SECRET: randomUUID(),
        PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
        PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "info", HEARTBEAT_SCHEDULER_INTERVAL_MS: "10000",
      },
    });
    child.once("exit", () => { exited = true; });
    await new Promise<void>((resolve, reject) => {
      const tail = () => output.slice(-40).join("\n");
      const timer = setTimeout(() => reject(new Error(`Server not ready by the deadline:\n${tail()}`)), 180_000);
      child!.once("exit", () => { clearTimeout(timer); reject(new Error(`Server exited before it was ready:\n${tail()}`)); });
      for (const stream of [child!.stdout!, child!.stderr!]) {
        createInterface({ input: stream }).on("line", text => {
          output.push(text.slice(0, 300));
          if (output.length > 200) output.shift();
          if (text.includes("Server startup recovery complete")) { clearTimeout(timer); resolve(); }
        });
      }
    });
  }, 240_000);

  afterAll(async () => {
    if (child && !exited) {
      child.kill("SIGTERM");
      await new Promise<void>(resolve => child!.once("exit", () => resolve()));
    }
    await database?.cleanup();
    // The server keeps some of its files read-only.
    if (home) { execFileSync("chmod", ["-R", "u+w", home]); await rm(home, { recursive: true, force: true }); }
  }, 120_000);

  realProcessIt("the task's next run gets the skill with every file and succeeds", async () => {
    await api("POST", "/auth/sign-up/email", { name: "Sam Example", email: `sam-${randomUUID().slice(0, 6)}@example.test`, password: randomUUID() });
    await api("POST", "/bootstrap/claim", {});
    const company = await api("POST", "/companies", { name: "Made-up company" });
    const markdown = "---\nname: house-style\ndescription: How we write.\n---\n# House style\nSee references/words.md.\n";
    const words = "Use plain words.\n";
    const skill = await api("POST", `/companies/${company.id}/skills`, { name: "House style", slug: "house-style", markdown });
    // A second file, so the skill can only come from its stored package.
    await api("PATCH", `/companies/${company.id}/skills/${skill.id}/files`, { path: "references/words.md", content: words });
    const agent = await api("POST", `/companies/${company.id}/agents`, { name: "Writer", role: "engineer", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model" }, desiredSkills: [skill.key],
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } });

    // File storage loses the two files of this skill's package.
    const [saved] = await createDb(database.connectionString).select({ receipt: companySkillRepositorySnapshots.storage }).from(companySkills)
      .innerJoin(companySkillVersions, eq(companySkillVersions.id, companySkills.currentVersionId))
      .innerJoin(companySkillRepositorySnapshots, eq(companySkillRepositorySnapshots.id, companySkillVersions.packageSnapshotId))
      .where(eq(companySkills.id, skill.id));
    const lost = [saved!.receipt!.archiveKey, saved!.receipt!.manifestKey].map(key => join(home, "storage", key));
    for (const file of lost) await rename(file, `${file}.away`);
    const task = await api("POST", `/companies/${company.id}/issues`, { title: "Write the note", description: "Please write the note.",
      status: "todo", assigneeAgentId: agent.id });
    const runs = () => api<RunRow[]>("GET", `/issues/${task.id}/runs`);
    // One entry for each start of the AI command by a task: the skill's files, by their path in the skill's own folder.
    const arrived = async () => {
      const root = join(home, "arrived");
      const starts = await readdir(root).catch(() => [] as string[]);
      return Promise.all(starts.map(async start => {
        const files = (await readdir(join(root, start), { recursive: true, withFileTypes: true })).filter(entry => entry.isFile())
          .map(entry => join(entry.parentPath, entry.name)).filter(file => relative(join(root, start), file).startsWith("house-style"));
        return Object.fromEntries(await Promise.all(files.map(async file =>
          [relative(join(root, start), file).split(sep).slice(1).join("/"), await readFile(file, "utf8")] as const)));
      }));
    };
    const errorOf = async (row: RunRow) => (await api("GET", `/heartbeat-runs/${row.runId}`)).error as string | null;
    await expect.poll(async () => (await runs()).some(row => row.status === "failed"), { timeout: DEADLINE_MS }).toBe(true);
    const failed = (await runs()).find(row => row.status === "failed")!;
    expect(await errorOf(failed)).toContain("Failed to materialize the selected skill version");
    expect(await arrived()).toEqual([]);

    // They are back. A person writes on the task, and the first run that starts from now on decides.
    for (const file of lost) await rename(`${file}.away`, file);
    const back = Date.now();
    await api("POST", `/issues/${task.id}/comments`, { body: "Please try again." });
    const next = async () => (await runs()).filter(row => row.startedAt && Date.parse(row.startedAt) > back)
      .sort((a, b) => Date.parse(a.startedAt!) - Date.parse(b.startedAt!))[0];
    await expect.poll(async () => ENDED.includes((await next())?.status ?? ""), { timeout: DEADLINE_MS }).toBe(true);
    const decisive = (await next())!;
    expect({ status: decisive.status, error: await errorOf(decisive) }).toEqual({ status: "succeeded", error: null });
    // The run that succeeded had the skill, with both files and what was saved in them. The server puts its own name for the
    // folder into the "name" line.
    const starts = await arrived();
    expect(starts.length).toBeGreaterThan(0);
    for (const files of starts) {
      expect(files).toEqual({ "SKILL.md": expect.stringContaining(markdown.split("\n").slice(2).join("\n")), "references/words.md": words });
    }
  }, 300_000);
});
