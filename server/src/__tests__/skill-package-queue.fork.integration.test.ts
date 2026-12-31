import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { chmod, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer as createNetServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { createServer } from "node:http";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createDb } from "@paperclipai/db";
import { readInstalledSkills, skillPublisher } from "../modules/skills/index.js";
import { skillAccessService } from "../services/skill-access.js";
import { skillPackageManifest } from "../services/skill-package-files.js";
import { createMaintenanceS3Boundary } from "./helpers/maintenance/s3-boundary.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { fakeCodexAppServer } from "./helpers/native-restart.js";

// test-budget:allow-standalone-db: One authenticated server, its Runner, and real SDK traffic to loopback S3.
// Publish packages through the board. Only the external AI command, clock and S3 are fixtures.
const serverRoot = fileURLToPath(new URL("../..", import.meta.url));
const stopLoader = fileURLToPath(new URL("../../../tests/e2e/fixtures/composer-stop-codex-loader.mjs", import.meta.url));
const DEADLINE_MS = 120_000;
const ENDED = ["succeeded", "failed", "cancelled", "timed_out"];

type RunRow = { runId: string; status: string };

describe("skill package backpressure on the server", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let home: string;
  let child: ChildProcess | undefined;
  let origin = "";
  let cookie = "";
  let exited = false;
  let company: string;
  let waits = 0;
  const storage = createMaintenanceS3Boundary();
  let held: (() => void)[] | null = null;
  let refuseOnce: string | undefined;
  const refused = new Set<string>();
  const manifests = new Map<string, string>();
  const activeManifests = new Set<string>();
  const queuedManifests = new Set<string>();
  const reads: string[] = [];
  const s3 = createServer((req, res) => {
    const path = new URL(req.url!, "http://fixture.invalid").pathname;
    const serve = () => storage.server.emit("request", req, res);
    if (req.method === "PUT" && path.endsWith("/manifest.json")) {
      const chunks: Buffer[] = [];
      req.on("data", chunk => chunks.push(chunk));
      req.on("end", () => manifests.set(path, Buffer.concat(chunks).toString("utf8")));
    }
    if (req.method === "GET" && path.includes("/skill-packages/")) {
      reads.push(path);
      const slowDown = () => {
        res.writeHead(503, { "content-type": "application/xml" });
        res.end("<Error><Code>SlowDown</Code></Error>");
      };
      if (refuseOnce && path.endsWith(refuseOnce)) {
        refuseOnce = undefined;
        slowDown();
        return;
      }
      if (held && activeManifests.has(path)) {
        held.push(() => refused.has(path) ? slowDown() : serve());
        return;
      }
      if (refused.has(path)) {
        slowDown();
        return;
      }
    }
    serve();
  });

  function release() {
    const pending = held;
    held = null;
    pending?.forEach(serve => serve());
  }

  async function api<T = Record<string, any>>(method: string, path: string, body?: unknown): Promise<T> {
    const response = await fetch(`${origin}/api${path}`, { method, headers: { cookie, origin, "content-type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body) });
    const text = await response.text();
    expect(response.ok, `${method} ${path}: ${response.status}`).toBe(true);
    if (!cookie) cookie = response.headers.getSetCookie().map(value => value.split(";")[0]).join("; ");
    return JSON.parse(text) as T;
  }

  beforeAll(async () => {
    await new Promise<void>(resolve => s3.listen(0, "127.0.0.1", resolve));
    const endpoint = "http://127.0.0.1:" + (s3.address() as AddressInfo).port;
    database = await startEmbeddedPostgresTestDatabase("skill-queue-server-");
    home = await mkdtemp(join(tmpdir(), "skill-queue-"));
    await mkdir(join(home, "bin"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("base64"), { mode: 0o600 });
    await writeFile(join(home, "bin", "codex"), `#!/bin/sh\nexec ${JSON.stringify(fakeCodexAppServer)} --state-file ${JSON.stringify(home)}/state-$$.json "$@"\n`);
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
      storage: { provider: "s3", s3: { bucket: "maintenance-test", region: "us-east-1", endpoint, forcePathStyle: true } },
      secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: join(home, "master.key") } },
      telemetry: { enabled: false }, updates: { checkEnabled: false },
    }), { mode: 0o600 });
    // Advance only five-minute deadlines on command. Leave network, SQL and
    // the active readers' shorter transfer clocks alone.
    const clock = join(home, "clock.mjs");
    await writeFile(clock, `
      const pending = new Map();
      const schedule = globalThis.setTimeout, clear = globalThis.clearTimeout;
      globalThis.setTimeout = new Proxy(schedule, { apply(target, self, args) {
        const timer = Reflect.apply(target, self, args);
        if (args[1] === 300_000) pending.set(timer, () => args[0](...args.slice(2)));
        return timer;
      } });
      globalThis.clearTimeout = timer => { pending.delete(timer); clear(timer); };
      process.on("message", message => {
        if (message !== "advance") return;
        for (const [timer, fire] of [...pending]) { clearTimeout(timer); fire(); }
      });
    `);
    child = spawn(process.execPath, ["--import", stopLoader, "--import", clock,
      "--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), join(serverRoot, "src/index.ts")], {
      cwd: serverRoot, stdio: ["ignore", "pipe", "pipe", "ipc"],
      env: {
        PATH: `${join(home, "bin")}:${process.env.PATH}`, TMPDIR: process.env.TMPDIR, HOME: home, NODE_ENV: "test",
        PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: configPath, PAPERCLIP_INSTANCE_ID: "skill-queue",
        PAPERCLIP_RUNNER_STATE_DIR: join(home, "durable-sessions"), CODEX_HOME: join(home, "codex"), OPENAI_API_KEY: "fixture-key",
        PAPERCLIP_STOP_CODEX_COMMAND: join(home, "bin", "codex"), PAPERCLIP_SECRETS_MASTER_KEY_FILE: join(home, "master.key"),
        DATABASE_URL: database.connectionString, PAPERCLIP_PUBLIC_URL: origin,
        PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_DECISION_SIGNING_SECRET: `${randomUUID()}${randomUUID()}`,
        PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(), BETTER_AUTH_SECRET: randomUUID(),
        PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
        PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "debug",
        AWS_EC2_METADATA_DISABLED: "true", AWS_ACCESS_KEY_ID: randomUUID(), AWS_SECRET_ACCESS_KEY: randomUUID(),
        E2E_TELEMETRY_DISABLED: "1", DO_NOT_TRACK: "1", HEARTBEAT_SCHEDULER_INTERVAL_MS: "10000",
      },
    });
    child.once("exit", () => { exited = true; });
    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(`Server not ready by the deadline`)), 180_000);
      child!.once("exit", () => { clearTimeout(timer); reject(new Error(`Server exited before it was ready`)); });
      for (const stream of [child!.stdout!, child!.stderr!]) {
        createInterface({ input: stream }).on("line", text => {
          if (text.includes("Run waiting in full skill package queue")) waits++;
          if (text.includes("Server startup recovery complete")) { clearTimeout(timer); resolve(); }
        });
      }
    });
    await api("POST", "/auth/sign-up/email", { name: "Sam Example", email: "reader@example.test", password: randomUUID() });
    await api("POST", "/bootstrap/claim", {});
    company = (await api("POST", "/companies", { name: "Queue" })).id;
  }, 240_000);

  afterAll(async () => {
    release();
    if (child && !exited) {
      child.kill("SIGTERM");
      await new Promise<void>(resolve => child!.once("exit", () => resolve()));
    }
    s3.closeAllConnections();
    await new Promise<void>(resolve => s3.close(() => resolve()));
    await database?.cleanup();
    // The server keeps some of its files read-only.
    if (home) { execFileSync("chmod", ["-R", "u+w", home]); await rm(home, { recursive: true, force: true }); }
  }, 120_000);

  let number = 0;
  async function publish(withReference = false, owner = company) {
    const slug = "guide-" + ++number;
    const root = "/companies/" + owner + "/skills";
    const skill = await api<Parameters<ReturnType<typeof skillPublisher>["publish"]>[0] & { markdown: string }>("POST", root, { name: slug, slug,
      markdown: `---\nname: ${slug}\ndescription: Writing guide.\n---\n# ${slug}\nSee references/words.md.\n` });
    const path = root + "/" + skill.id;
    if (withReference) {
      await api("PATCH", path + "/files", { path: "references/words.md", content: slug + " plain words" });
    }
    const [{ id }] = await api<{ id: string }[]>("GET", path + "/versions");
    // Company setup can upload other skills concurrently. Match our own
    // bytes on the wire, never the most recent upload or a database key.
    const digest = createHash("sha256").update(withReference ? slug + " plain words" : skill.markdown).digest("hex");
    const manifest = [...manifests].find(([, body]) => body.includes(digest))?.[0];
    if (!manifest) throw new Error("S3 did not receive " + slug);
    return { skill, key: skill.key, path, version: path + "/versions/" + id, id, manifest,
      archive: manifest.replace(/manifest\.json$/, "files.tar.gz") };
  }

  const busy = "Skill package storage is busy; retry shortly.";

  async function page(path: string, signal?: AbortSignal) {
    try {
      const response = await fetch(origin + "/api" + path, { headers: { cookie, origin }, signal });
      return { status: response.status, error: (await response.json()).error };
    } catch (error) {
      if (signal?.aborted) return { status: 0 };
      throw error;
    }
  }

  // Distinct cold versions: no pair can share its manifest. Eight at S3 and
  // eight refusals prove that all 32 waiting places have been taken.
  async function fullQueue(check: (leave: () => void) => Promise<void>) {
    const versions: string[] = [];
    activeManifests.clear();
    queuedManifests.clear();
    for (let i = 0; i < 48; i++) {
      const { version, manifest } = await publish();
      versions.push(version);
      (i < 8 ? activeManifests : queuedManifests).add(manifest);
    }
    const stop = new AbortController();
    const refused: string[] = [];
    reads.length = 0;
    held = [];
    // Leave the eight active readers connected until release: cancelling them
    // first could start a queued read before the server receives its disconnect.
    const pages = versions.slice(0, 8).map(async path => (await page(path)).status);
    const queued = async (path: string) => {
      const result = await page(path, stop.signal);
      if (result.status === 409 && result.error === busy) refused.push(path);
      return result.status;
    };
    try {
      await expect.poll(() => held?.length, { timeout: 20_000 }).toBe(8);
      pages.push(...versions.slice(8).map(queued));
      await expect.poll(() => refused.length, { timeout: 20_000 }).toBe(8);
      await check(() => stop.abort());
    } finally {
      release();
      await Promise.allSettled(pages);
    }
    const statuses = await Promise.all(pages);
    expect(statuses.filter(status => status === 200)).toHaveLength(stop.signal.aborted ? 8 : 40);
  }

  it("refuses version history that needs a cold manifest when 32 readers wait", async () => {
    const { skill, path } = await publish();
    // New board edits always have file maps. Append a historical version
    // through the product publisher using the whole-archive projection (no
    // map), without updating a row by hand or changing the current version.
    const db = createDb(database.connectionString);
    try {
      const [installed] = await readInstalledSkills(db, skillAccessService(db), company, { keys: new Set([skill.key]) });
      const { packageSnapshotId, packageFileMap } = installed!.version!;
      const files = [{ path: "SKILL.md", kind: "skill" as const, content: skill.markdown }];
      await skillPublisher(db).publish(skill, { files, manifest: skillPackageManifest(files), packageSnapshotId, packageFileMap },
        {}, { type: "system" }, {}, { updateCurrentVersion: false });
    } finally { await db.$client.end(); }

    await fullQueue(async () => {
      expect(await page(path + "/versions", AbortSignal.timeout(10_000))).toEqual({ status: 409, error: busy });
    });
    expect(await api("GET", path + "/versions")).toHaveLength(2);
  }, 120_000);

  it("does not fetch packages for readers who left the queue", async () => {
    const marker = await publish();
    await fullQueue(async leave => {
      leave();
      // A round trip on the same server after closing the readers, before freeing S3.
      await api("GET", marker.path + "/versions");
    });
    // A distinct cold request behind the cancelled ones fences their storage reads.
    expect((await page(marker.version)).status).toBe(200);
    expect(queuedManifests.size).toBe(40);
    expect(reads.filter(path => queuedManifests.has(path))).toEqual([]);
  }, 120_000);

  it("lets a page wait behind the runs of six companies that start together", async () => {
    activeManifests.clear();
    const agents: { owner: string; id: string }[] = [];
    for (let i = 0; i < 6; i++) {
      const owner = (await api("POST", "/companies", { name: "Starter " + i })).id;
      const skills = [];
      for (let j = 0; j < 8; j++) skills.push(await publish(true, owner));
      for (const { manifest, archive } of skills) { activeManifests.add(manifest); activeManifests.add(archive); }
      const { id } = await api("POST", `/companies/${owner}/agents`, { name: "Starter", role: "engineer",
        adapterType: "paperclip_runner", adapterConfig: { provider: "codex", model: "test-model" },
        desiredSkills: skills.map(skill => skill.key), runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } });
      agents.push({ owner, id });
    }
    const known = await publish();
    expect((await page(known.version)).status).toBe(200);
    const { version } = await publish();
    const before = waits;
    let issues: string[] = [];
    let opened: ReturnType<typeof page> | undefined;
    held = [];
    try {
      issues = (await Promise.all(agents.map(({ owner, id }) => api("POST", `/companies/${owner}/issues`, { title: "Write a note",
        description: "Write a note.", status: "todo", assigneeAgentId: id })))).map(issue => issue.id);
      // A run that finds 32 others waiting logs it: from here on the queue holds only runs.
      await expect.poll(() => waits > before, { timeout: DEADLINE_MS }).toBe(true);
      opened = page(version);
      // The same route answers five times for a version that needs no storage: by then this page has met the queue.
      for (let i = 0; i < 5; i++) expect((await page(known.version)).status).toBe(200);
    } finally { release(); }
    expect(await opened).toMatchObject({ status: 200 });
    for (const issue of issues) {
      await expect.poll(async () => (await api<RunRow[]>("GET", `/issues/${issue}/runs`))[0]?.status, { timeout: DEADLINE_MS }).toBe("succeeded");
    }
  }, 300_000);

  async function startRun(skills: Awaited<ReturnType<typeof publish>>[]) {
    const agent = await api("POST", `/companies/${company}/agents`, { name: "Writer " + number, role: "engineer",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex", model: "test-model" },
      desiredSkills: skills.map(skill => skill.key), runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } });
    const issue = await api("POST", `/companies/${company}/issues`, { title: "Write a note", description: "Write a note.",
      status: "todo", assigneeAgentId: agent.id });
    const runs = () => api<RunRow[]>("GET", `/issues/${issue.id}/runs`);
    return { runs, ended: () => expect.poll(async () => ENDED.includes((await runs())[0]?.status ?? ""), { timeout: DEADLINE_MS }).toBe(true) };
  }

  it("says on the run that it waited for storage", async () => {
    const skill = await publish(true);
    reads.length = 0;
    refused.add(skill.manifest);
    try {
      const run = await startRun([skill]);
      // The S3 client sends a read three times. The fourth comes from the run's own wait for storage.
      await expect.poll(() => reads.filter(path => path === skill.manifest).length, { timeout: DEADLINE_MS }).toBeGreaterThan(3);
      refused.clear();
      await run.ended();
      const [row] = await run.runs();
      expect(row!.status).toBe("succeeded");
      const events = await api<{ message: string | null; payload: Record<string, unknown> | null }[]>("GET", `/heartbeat-runs/${row!.runId}/events`);
      expect(events.filter(event => event.payload?.reason === "storage_outage_wait").map(event => event.payload!.recovered)).toEqual([true]);
    } finally { refused.clear(); }
  }, 300_000);

  it("shares one read between a page and a run, and the run outlives the page's failure", async () => {
    const shared = await publish(true), own = await publish(true);
    activeManifests.clear();
    for (const { manifest } of [shared, own]) activeManifests.add(manifest);
    reads.length = 0;
    held = [];
    try {
      const opened = page(shared.version);
      await expect.poll(() => held?.length, { timeout: 20_000 }).toBe(1);
      const run = await startRun([shared, own]);
      // The run has come to its skills once it reads the one that no page has asked for.
      await expect.poll(() => reads.filter(path => path === own.manifest).length, { timeout: DEADLINE_MS }).toBe(1);
      expect(reads.filter(path => path === shared.manifest)).toHaveLength(1);
      refused.add(shared.manifest);
      release();
      expect((await opened).status).toBe(503);
      refused.clear();
      await run.ended();
      expect((await run.runs()).map(row => row.status)).toEqual(["succeeded"]);
    } finally { refused.clear(); release(); }
  }, 300_000);

  for (const [outcome, title] of [
    ["succeeded", "serves a run behind 32 waiting pages but still refuses another page"],
    ["cancelled", "drops a stopped run before its skill reaches storage"],
    ["failed", "ends a five-minute queue wait with the automatic storage retry code"],
  ] as const) {
    it(title, async () => {
      const skill = await publish(true), other = await publish();
      const { archive } = skill;
      const agent = await api("POST", `/companies/${company}/agents`, { name: "Writer " + number,
        role: "engineer", adapterType: "paperclip_runner", adapterConfig: { provider: "codex", model: "test-model" },
        desiredSkills: [skill.key], runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } });
      let runId = "";
      const run = () => api("GET", "/heartbeat-runs/" + runId);
      await fullQueue(async () => {
        const before = waits;
        const issue = await api("POST", `/companies/${company}/issues`, { title: "Write a note about " + skill.key,
          description: "Write a note.", status: "todo", assigneeAgentId: agent.id });
        expect(issue.assigneeAgentId).toBe(agent.id);
        await expect.poll(async () => {
          const [first] = await api<RunRow[]>("GET", `/issues/${issue.id}/runs`);
          if (!first) return false;
          runId = first.runId;
          return waits > before || ENDED.includes(first.status);
        }, { timeout: DEADLINE_MS }).toBe(true);
        const pending = await run();
        expect({ status: pending.status, error: pending.error }).toEqual({ status: "running", error: null });
        // The run's place beyond the limit opens none for a page that needs a read of its own.
        expect(await page(other.version, AbortSignal.timeout(10_000))).toEqual({ status: 409, error: busy });
        if (outcome === "succeeded") refuseOnce = archive;
        if (outcome === "cancelled") await api("POST", "/heartbeat-runs/" + runId + "/cancel", {});
        if (outcome === "failed") {
          child!.send("advance");
          await expect.poll(async () => (await run()).errorCode, { timeout: 20_000 }).toBe("storage_unavailable");
        }
      });
      await expect.poll(async () => ENDED.includes((await run()).status), { timeout: DEADLINE_MS }).toBe(true);
      const last = await run();
      expect(last.status, last.error).toBe(outcome);
      if (outcome !== "succeeded") {
        const prefix = archive.slice(0, archive.lastIndexOf("/"));
        expect(reads.filter(path => path.includes(prefix))).toEqual([]);
      } else {
        expect(reads.filter(path => path.endsWith(archive)).length).toBeGreaterThanOrEqual(2);
        expect(last.contextSnapshot.skillVersions[skill.key]).toBe(skill.id);
      }
    }, 300_000);
  }
});
