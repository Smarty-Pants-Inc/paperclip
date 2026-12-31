import { randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, createDb } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { freePort, signUp, startServerProcess, STARTUP_DEADLINE_MS, type ServerProcess } from "./helpers/private-work-switch.js";
import { removeTestHome } from "./remove-test-home.js";

// An agent's settings as its pages show them, as a save of what they showed leaves them, and as a company's export carries them.
// The real server runs as its own process. People, agents and keys are made up.
type Answer = { status: number; body: any };
type Caller = (method: string, path: string, body?: unknown) => Promise<Answer>;
const MARK = "REDACTED";
const EXPORTS = ["export", "exports", "exports/preview"] as const;
const include = { company: true, agents: true, projects: true, issues: false, skills: false };

describe("an agent's settings on its pages, in a save and in an export", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  let origin = "";
  let server: ServerProcess;
  let ada: Caller, kim: Caller, nora: Caller, max: Caller, vera: Caller, boss: Caller, worker: Caller;
  let companyId = "", workerId = "";
  const ok = async (answer: Promise<Answer>) => {
    const { status, body } = await answer;
    expect(status, JSON.stringify(body)).toBeLessThan(300);
    return body;
  };
  const withKey = async (id: string): Promise<Caller> => {
    const { token } = await ok(kim("POST", `/agents/${id}/keys`, { name: "example" }));
    return async (method, path, body) => {
      const answer = await fetch(`${origin}/api${path}`, { method, body: body === undefined ? undefined : JSON.stringify(body), headers: { authorization: `Bearer ${token}`, "content-type": "application/json" } });
      return { status: answer.status, body: await answer.json().catch(() => null) };
    };
  };
  const quiet = { heartbeat: { enabled: false, wakeOnDemand: true } };
  const hire = async (name: string, settings: Record<string, unknown> = {}) => (await ok(kim("POST", `/companies/${companyId}/agents`,
    { name, role: "general", adapterType: "process", adapterConfig: { command: "sh", args: ["-c", "true"] }, runtimeConfig: quiet, ...settings }))).id as string;
  const stored = async (id: string) => (await db.select({ adapterConfig: agents.adapterConfig, runtimeConfig: agents.runtimeConfig, metadata: agents.metadata }).from(agents).where(eq(agents.id, id)))[0]! as Record<"adapterConfig" | "runtimeConfig" | "metadata", any>;

  const KEYS = ["made-up-api-key", "made-up-header", "made-up-url-word", "made-up-first-word", "made-up-second-word", "made-up-joined-word", "made-up-runtime", "made-up-note"];
  const full = {
    adapterConfig: { command: "sh", args: ["-c", "true", "--token", KEYS[3], "--label", "blue"], extraArgs: ["--verbose", "--api-key", KEYS[4], `--password=${KEYS[5]}`, "last"],
      url: "https://example.test/hook", apiKey: KEYS[0], headers: { Authorization: `Bearer ${KEYS[1]}`, Accept: "text/plain" }, database: `postgres://example:${KEYS[2]}@db.example.test/x`, timeoutSec: 77 },
    runtimeConfig: { ...quiet, note: "kept", apiToken: KEYS[6] },
    metadata: { team: "north", list: [{ name: "one", secret: KEYS[7] }, { name: "two" }] },
  };
  const exported = async (who: Caller, agentId: string, path: (typeof EXPORTS)[number] = "export") => who("POST", `/companies/${companyId}/${path}`, { include, agents: [agentId] });

  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "agent-settings-"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("hex"), { mode: 0o600 });
    database = await startEmbeddedPostgresTestDatabase("paperclip-agent-settings-");
    db = createDb(database.connectionString);
    const port = await freePort();
    origin = `http://127.0.0.1:${port}`;
    server = await startServerProcess(database.connectionString, home, port);
    const person = async (name: string): Promise<Caller> => {
      const { cookie } = await signUp(server, name);
      return (method, path, body) => server.api(cookie, method, path, body);
    };
    ada = await person("ada");
    await ok(ada("POST", "/bootstrap/claim", {}));
    companyId = (await ok(ada("POST", "/companies", { name: "Example company" }))).id;
    [kim, nora, max, vera] = [await person("kim"), await person("nora"), await person("max"), await person("vera")];
    for (const [who, humanRole] of [[kim, "owner"], [nora, "admin"], [max, "operator"], [vera, "viewer"]] as const) {
      const { token } = await ok(ada("POST", `/companies/${companyId}/invites`, { allowedJoinTypes: "human", humanRole }));
      await ok(who("POST", `/invites/${token}/accept`, { requestType: "human" }));
    }
    boss = await withKey(await hire("Boss", { role: "ceo" }));
    workerId = await hire("Worker", full);
    worker = await withKey(workerId);
    expect(await stored(workerId)).toMatchObject(full);
  }, 2 * STARTUP_DEADLINE_MS);
  afterAll(async () => {
    await server?.stop();
    await db?.$client.end({ timeout: 1 });
    await database?.cleanup();
    if (home) removeTestHome(home);
  }, 60_000);

  it("shows everybody the same settings on the agent's page, in the list and in its configuration", async () => {
    const pages = [`/agents/${workerId}`, `/companies/${companyId}/agents`, `/agents/${workerId}/configuration`, `/companies/${companyId}/agent-configurations`];
    for (const [name, who] of Object.entries({ kim, nora, max, vera, boss, worker })) {
      for (const path of [...pages, ...(who === worker ? ["/agents/me"] : [])]) {
        const { status, body } = await who("GET", path);
        const text = JSON.stringify(body);
        for (const key of KEYS) expect.soft(text, `${name} ${path} ${status}`).not.toContain(key);
      }
    }
    const page = await ok(kim("GET", `/agents/${workerId}`));
    expect(page.adapterConfig).toMatchObject({ command: "sh", url: "https://example.test/hook", timeoutSec: 77, headers: { Accept: "text/plain" } });
    expect(page.adapterConfig.args).toEqual(["-c", "true", "--token", `***${MARK}***`, "--label", "blue"]);
    expect(page.runtimeConfig).toMatchObject({ ...quiet, note: "kept" });
    expect(page.metadata).toMatchObject({ team: "north" });
  }, 60_000);

  it("carries in an export what the pages show, and names what it leaves out", async () => {
    for (const [name, who] of Object.entries({ kim, nora, max, boss })) {
      for (const path of EXPORTS) {
        const { status, body } = await exported(who, workerId, path);
        expect(status, `${name} ${path}`).toBeLessThan(300);
        const text = JSON.stringify(body);
        for (const key of [...KEYS, MARK]) expect.soft(text, `${name} ${path}`).not.toContain(key);
        for (const setting of ["adapterConfig.args", "adapterConfig.extraArgs", "adapterConfig.apiKey", "adapterConfig.headers.Authorization", "adapterConfig.database", "runtimeConfig.apiToken", "metadata.list.secret"]) {
          expect.soft(body.warnings.filter((warning: string) => warning.includes(`Agent worker setting ${setting} `)), `${name} ${path} ${setting}`).toHaveLength(1);
        }
      }
    }
    for (const who of [vera, worker]) for (const path of EXPORTS) expect((await exported(who, workerId, path)).status).toBe(403);
  }, 120_000);

  it("brings everything else through an export and an import, and the import says what is missing", async () => {
    const { files, rootPath } = await ok(exported(kim, workerId));
    const source = { type: "inline", rootPath, files };
    const request = { source, include, target: { mode: "new_company", newCompanyName: "Second company" }, agents: "all" };
    const preview = await ok(ada("POST", "/companies/import/preview", request));
    expect(preview.warnings.filter((warning: string) => warning.includes("Agent worker setting adapterConfig.apiKey "))).toHaveLength(1);
    const result = await ok(ada("POST", "/companies/import", request));
    expect(result.warnings.filter((warning: string) => warning.includes("Agent worker setting metadata.list.secret "))).toHaveLength(1);
    const copy = await stored(result.agents.find((agent: { slug: string }) => agent.slug === "worker").id);
    expect(copy.adapterConfig).toMatchObject({ command: "sh", args: ["-c", "true", "--label", "blue"], extraArgs: ["--verbose", "last"],
      url: "https://example.test/hook", headers: { Accept: "text/plain" }, timeoutSec: 77 });
    expect(copy.runtimeConfig.note).toBe("kept");
    expect(copy.metadata).toMatchObject({ team: "north", list: [{ name: "one" }, { name: "two" }] });
    expect(JSON.stringify(copy)).not.toContain(MARK);
  }, 120_000);

  it("carries no key in a variable with a plain name or in a repository's address", async () => {
    const id = await hire("Variables", { adapterConfig: { command: "sh", args: ["-c", "true"], env: {
      MODE: { type: "plain", value: "blue" }, DATABASE: { type: "plain", value: `postgres://example:${KEYS[2]}@db.example.test/x` } } } });
    const project = await ok(kim("POST", `/companies/${companyId}/projects`, { name: "Example project", workspace: { name: "main", sourceType: "git_repo", repoUrl: `https://example:${KEYS[0]}@git.example.test/team/work.git`, isPrimary: true } }));
    const body = await ok(kim("POST", `/companies/${companyId}/export`, { include, agents: [id], projects: [project.id] }));
    const text = JSON.stringify(body);
    expect.soft(text).not.toContain(KEYS[2]);
    expect.soft(text).not.toContain(KEYS[0]);
    expect(text).toContain("https://git.example.test/team/work.git");
    expect(body.manifest.envInputs.find((input: { key: string }) => input.key === "MODE").defaultValue).toBe("blue");
    expect(body.manifest.envInputs.find((input: { key: string }) => input.key === "DATABASE")).toMatchObject({ kind: "secret", defaultValue: "" });
  }, 60_000);

  it("treats a task's own settings for its agent the same way", async () => {
    const adapterConfig = { model: "example-model", extraArgs: ["--verbose", "--token", KEYS[3]], env: { MODE: { type: "plain", value: KEYS[4] } } };
    const { id } = await ok(kim("POST", `/companies/${companyId}/issues`, { title: "Work with settings", status: "backlog", assigneeAgentId: workerId, assigneeAdapterOverrides: { adapterConfig } }));
    const { files, rootPath, manifest, warnings } = await ok(kim("POST", `/companies/${companyId}/export`, { include: { ...include, issues: true }, agents: [workerId], issues: [(await ok(kim("GET", `/issues/${id}`))).identifier] }));
    const text = JSON.stringify([files, manifest]);
    for (const key of [...KEYS, MARK]) expect.soft(text).not.toContain(key);
    expect(manifest.issues).toHaveLength(1);
    expect(manifest.issues[0].assigneeAdapterOverrides).toEqual({ adapterConfig: { model: "example-model", extraArgs: ["--verbose"] } });
    const missing = (list: string[]) => list.filter((warning) => /^Task .* setting adapterConfig\.(extraArgs|env\.MODE) /.test(warning));
    expect(missing(warnings)).toHaveLength(2);
    const preview = await ok(ada("POST", "/companies/import/preview", { source: { type: "inline", rootPath, files }, include: { ...include, issues: true }, target: { mode: "new_company", newCompanyName: "Third company" }, agents: "all" }));
    expect(missing(preview.warnings)).toHaveLength(2);
  }, 60_000);

  it("keeps every saved value when somebody saves what the page shows", async () => {
    const id = await hire("Saved", full);
    const page = await ok(kim("GET", `/agents/${id}`));
    await ok(kim("PATCH", `/agents/${id}`, { adapterConfig: page.adapterConfig, runtimeConfig: page.runtimeConfig, metadata: page.metadata }));
    expect.soft(await stored(id), "all of it").toMatchObject(full);
    await ok(kim("PATCH", `/agents/${id}`, { replaceAdapterConfig: true, adapterConfig: { ...page.adapterConfig, timeoutSec: 78 }, runtimeConfig: { ...page.runtimeConfig, note: "new" }, metadata: { ...page.metadata, team: "south" } }));
    expect.soft(await stored(id), "one thing changed in each").toMatchObject({ adapterConfig: { ...full.adapterConfig, timeoutSec: 78 }, runtimeConfig: { ...full.runtimeConfig, note: "new" }, metadata: { ...full.metadata, team: "south" } });
    expect((await kim("PATCH", `/agents/${id}`, { metadata: { password: page.metadata.list[0].secret } })).status).toBe(422);
    expect((await stored(id)).metadata.team).toBe("south");
  }, 60_000);

  it.each(["args", "extraArgs"])("finds each word of %s again behind its own option", async (name) => {
    const words = ["-c", "true", "--token", "made-up-one", "--api-key", "made-up-two"];
    const id = await hire(`Words ${name}`);
    const save = async (list: string[]) => {
      await db.update(agents).set({ adapterConfig: { command: "sh", [name]: words } }).where(eq(agents.id, id));
      const { status, body } = await kim("PATCH", `/agents/${id}`, { adapterConfig: { [name]: list } });
      return { status, sentence: body?.error as string, saved: (await stored(id)).adapterConfig[name] };
    };
    await db.update(agents).set({ adapterConfig: { command: "sh", [name]: words } }).where(eq(agents.id, id));
    const page = (await ok(kim("GET", `/agents/${id}`))).adapterConfig[name] as string[];
    const hidden = page[3]!;
    expect(hidden).toContain(MARK);
    expect.soft((await save(page)).saved, "unchanged").toEqual(words);
    expect.soft((await save(["--verbose", ...page])).saved, "a word in front").toEqual(["--verbose", ...words]);
    expect.soft((await save([...page.slice(4), ...page.slice(0, 4)])).saved, "in another order").toEqual([...words.slice(4), ...words.slice(0, 4)]);
    expect.soft((await save([...page.slice(0, 2), ...page.slice(4)])).saved, "one option less").toEqual([...words.slice(0, 2), ...words.slice(4)]);
    expect.soft((await save([...page.slice(0, 3), "made-up-new", ...page.slice(4)])).saved, "a new value").toEqual([...words.slice(0, 3), "made-up-new", ...words.slice(4)]);
    for (const list of [["--password", hidden], [hidden], ["-c", hidden, "--token", hidden]]) {
      const refused = await save(list);
      expect.soft(refused, "a value that nobody saved").toMatchObject({ status: 422, saved: words });
      expect.soft(refused.sentence).toContain("replace the entire value");
    }
  }, 60_000);

  it("asks again when two hidden words behind the same option can't be told apart", async () => {
    const args = ["--token", "made-up-one", "--token", "made-up-two"];
    const id = await hire("Twice", { adapterConfig: { command: "sh", args } });
    const page = (await ok(kim("GET", `/agents/${id}`))).adapterConfig.args as string[];
    expect((await kim("PATCH", `/agents/${id}`, { adapterConfig: { args: page.slice(2) } })).status).toBe(422);
    await ok(kim("PATCH", `/agents/${id}`, { adapterConfig: { args: ["-x", ...page] } }));
    expect((await stored(id)).adapterConfig.args).toEqual(["-x", ...args]);
  }, 60_000);

  it("gives a run the real value after such a save", async () => {
    const file = join(home, `run-${randomUUID()}`);
    const id = await hire("Runner", { adapterConfig: { command: "sh", args: ["-c", `printf %s "$2" > '${file}'`, "sh", "--token", "made-up-run-word"] } });
    const page = await ok(kim("GET", `/agents/${id}`));
    expect(JSON.stringify(page)).not.toContain("made-up-run-word");
    await ok(kim("PATCH", `/agents/${id}`, { adapterConfig: page.adapterConfig }));
    await ok(kim("POST", `/companies/${companyId}/issues`, { title: "Example work", assigneeAgentId: id }));
    await vi.waitFor(async () => expect(await readFile(file, "utf8").catch(() => "")).not.toBe(""), { timeout: 45_000, interval: 250 });
    expect(await readFile(file, "utf8")).toBe("made-up-run-word");
  }, 90_000);

  it("saves no hidden value's stand-in with a new agent, a draft, a test or an earlier version", async () => {
    const page = await ok(kim("GET", `/agents/${workerId}`));
    const settings = { role: "general", adapterType: "process", adapterConfig: page.adapterConfig, runtimeConfig: quiet };
    for (const path of ["agents", "agent-hires"]) {
      expect.soft((await kim("POST", `/companies/${companyId}/${path}`, { name: `Copy ${path}`, ...settings })).status, path).toBe(422);
      expect.soft((await kim("POST", `/companies/${companyId}/${path}`, { name: `Note ${path}`, ...settings, adapterConfig: { command: "sh" }, metadata: page.metadata })).status, path).toBe(422);
    }
    // The test of a saved agent's settings takes them as the page shows them; anybody else's stand-in is refused.
    const test = (body: object) => kim("POST", `/companies/${companyId}/adapters/process/test-environment`, body);
    expect.soft((await test({ agentId: workerId, adapterConfig: page.adapterConfig })).status).toBe(200);
    expect.soft((await test({ adapterConfig: page.adapterConfig })).status).toBe(422);

    const setupId = randomUUID();
    await ok(kim("POST", `/companies/${companyId}/agents`, { name: "Draft", setupId, ...settings, ...full }));
    const draft = await ok(kim("GET", `/agents/${setupId}`));
    await ok(kim("POST", `/companies/${companyId}/agent-hires`, { name: "Draft", role: "general", setupAgentId: setupId, adapterType: "process", adapterConfig: draft.adapterConfig, runtimeConfig: draft.runtimeConfig, metadata: draft.metadata }));
    expect.soft(await stored(setupId)).toMatchObject(full);

    await ok(kim("PATCH", `/agents/${workerId}`, { title: "Second" }));
    await ok(kim("PATCH", `/agents/${workerId}`, { title: "Third" }));
    const revisions = await ok(kim("GET", `/agents/${workerId}/config-revisions`));
    expect(JSON.stringify(revisions)).not.toMatch(new RegExp(KEYS.join("|")));
    expect((await kim("POST", `/agents/${workerId}/config-revisions/${revisions.at(-1).id}/rollback`, {})).status).toBe(422);
    expect(await stored(workerId)).toMatchObject(full);
  }, 120_000);

  it("keeps the saved values when a hire that waited is approved", async () => {
    await ok(kim("PATCH", `/companies/${companyId}`, { requireBoardApprovalForNewAgents: true }));
    const { agent, approval } = await ok(kim("POST", `/companies/${companyId}/agent-hires`, { name: "Waiting", role: "general", adapterType: "process", ...full }));
    await ok(kim("POST", `/approvals/${approval.id}/approve`, {}));
    expect(await stored(agent.id)).toMatchObject(full);
  }, 60_000);
});
