import { createHash, randomBytes } from "node:crypto";
import { mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { crc32 } from "node:zlib";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createDb, projects } from "@paperclipai/db";
import { eq, sql } from "drizzle-orm";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { freePort, signUp, startServerProcess, STARTUP_DEADLINE_MS, type ServerProcess } from "./helpers/private-work-switch.js";
import { removeTestHome } from "./remove-test-home.js";

// For an import, a project that its caller can't open is as if it weren't there. The real server runs as its own process.
describe("an import and the projects that its caller can't open", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let home: string;
  let origin = "";
  let server: ServerProcess;
  type Actor = (method: string, path: string, body?: unknown) => Promise<{ status: number; body: any }>;
  let ada: Actor, kim: Actor, max: Actor, vera: Actor, nora: Actor, olga: Actor, ceo: Actor, stranger: Actor;
  let companyId = "", worker = "", chief = "", count = 0;
  const ok = async (answer: ReturnType<Actor>) => {
    const { status, body } = await answer;
    expect(status, JSON.stringify(body)).toBeLessThan(300);
    return body;
  };
  const withKey = async (id: string, by = kim): Promise<Actor> => {
    const { token } = await ok(by("POST", `/agents/${id}/keys`, { name: "example" }));
    return async (method, path, body) => {
      const answer = await fetch(`${origin}/api${path}`, { method, body: body ? JSON.stringify(body) : undefined, headers: { authorization: `Bearer ${token}`, "content-type": "application/json" } });
      return { status: answer.status, body: await answer.json().catch(() => null) };
    };
  };
  const hire = async (name: string, role = "general") => (await ok(kim("POST", `/companies/${companyId}/agents`, { name, role, adapterType: "process", adapterConfig: { command: "true" },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } }))).id as string;

  const FULL = "/companies/import", STEPS = "/companies/import/transfers", safe = () => `/companies/${companyId}/imports`;
  /** A package with a project of this address, one task and one routine in it, and something in every field that an import writes. */
  const files = (address: string) => ({
    "COMPANY.md": "---\nname: Example company\nslug: example-company\nschema: agentcompanies/v1\n---\n",
    [`projects/${address}/PROJECT.md`]: `---\nname: ${address.replace(/-/g, " ")}\ndescription: words-of-another\n---\nwords-of-another\n`,
    [`projects/${address}/tasks/put-in/TASK.md`]: `---\nname: Put in\nproject: ${address}\n---\nput-in\n`,
    [`projects/${address}/tasks/each-week/TASK.md`]: `---\nname: Each week\nproject: ${address}\nrecurring: true\n---\neach-week\n`,
    ".paperclip.yaml": `schema: paperclip/v1\nprojects:\n  ${address}:\n    status: completed\n    color: "#123456"\n    targetDate: "2030-01-01"\n    env:\n      A_WORD:\n        type: plain\n        value: taken\n`
      + `    workspaces:\n      another:\n        name: Another\n        sourceType: git_repo\n        repoUrl: https://example.invalid/another.git\n`,
  });
  const meta = (collisionStrategy: string) => ({ collisionStrategy, target: { mode: "existing_company", companyId }, include: { company: false, agents: false, projects: true, issues: true, skills: false } });
  const send = (act: Actor, path: string, address: string, strategy: string) => act("POST", path, { source: { type: "inline", files: files(address) }, ...meta(strategy) });
  /** A project of Kim's, or of whoever else, with something in every field that an import writes. */
  const project = async (visibility: "open" | "private", by = kim) => {
    const made = await ok(by("POST", `/companies/${companyId}/projects`, { name: `Quiet  Project (North) ${++count}`, description: "words-of-project", status: "in_progress", visibility, leadAgentId: worker,
      color: "#654321", env: { A_WORD: { type: "plain", value: "kept" } } }));
    await ok(by("POST", `/projects/${made.id}/workspaces`, { name: "First", sourceType: "git_repo", repoUrl: "https://example.invalid/first.git" }));
    return made as { id: string; name: string; urlKey: string };
  };
  const state = async (id: string, by = kim) => {
    const { name, description, status, visibility, leadAgentId, color, targetDate, env, executionWorkspacePolicy, workspaces } = await ok(by("GET", `/projects/${id}`));
    return { name, description, status, visibility, leadAgentId, color, targetDate, env, executionWorkspacePolicy, workspaces: workspaces.map((workspace: any) => workspace.name) };
  };
  /** The titles of the tasks and routines that stand in a project, as this reader sees them. */
  const inside = async (id: string, by = kim) => {
    const tasks = await ok(by("GET", `/companies/${companyId}/issues?projectId=${id}`)), routines = await ok(by("GET", `/companies/${companyId}/routines`));
    return [...(Array.isArray(tasks) ? tasks : tasks.items), ...routines.filter((routine: any) => routine.projectId === id)].map((row: any) => row.title).sort() as string[];
  };
  const tells = ({ id, name }: { id: string; name: string }, answer: unknown) => {
    const text = JSON.stringify(answer);
    return { id: text.includes(id), name: text.includes(name), matched: /matched/.test(text) };
  };
  const NOTHING = { id: false, name: false, matched: false };

  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "private-project-imports-"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("hex"), { mode: 0o600 });
    database = await startEmbeddedPostgresTestDatabase("paperclip-private-project-imports-");
    const port = await freePort();
    origin = `http://127.0.0.1:${port}`;
    server = await startServerProcess(database.connectionString, home, port);
    const person = async (name: string): Promise<Actor> => {
      const { cookie } = await signUp(server, name);
      return async (method, path, body) => {
        if (!(body instanceof FormData) && !(body instanceof Uint8Array)) return server.api(cookie, method, path, body);
        const answer = await fetch(`${origin}/api${path}`, { method, body: body as BodyInit, headers: { cookie, origin, ...(body instanceof Uint8Array ? { "content-type": "application/octet-stream" } : {}) } });
        return { status: answer.status, body: await answer.json().catch(() => null) };
      };
    };
    ada = await person("ada");
    await ok(ada("POST", "/bootstrap/claim", {}));
    companyId = (await ok(ada("POST", "/companies", { name: "Example company" }))).id;
    [kim, max, vera, nora, olga] = [await person("kim"), await person("max"), await person("vera"), await person("nora"), await person("olga")];
    for (const [who, humanRole] of [[kim, "owner"], [max, "operator"], [vera, "viewer"], [nora, "admin"], [olga, "owner"]] as const) {
      const { token } = await ok(ada("POST", `/companies/${companyId}/invites`, { allowedJoinTypes: "human", humanRole }));
      await ok(who("POST", `/invites/${token}/accept`, { requestType: "human" }));
    }
    await hire("Kim's own");
    worker = await hire("Worker");
    chief = await hire("Chief", "ceo");
    ceo = await withKey(chief, max);
    stranger = await withKey(await hire("Other"));
  }, 2 * STARTUP_DEADLINE_MS);
  afterAll(async () => {
    await server?.stop();
    await database?.cleanup();
    if (home) removeTestHome(home);
  }, 60_000);

  it("D1 say nothing of it in the plan", async () => {
    const closed = await project("private");
    for (const [who, act, path, strategies] of [["an operator", max, FULL, ["skip", "rename", "replace"]], ["an operator, the other road", max, safe(), ["skip", "rename"]],
      ["another owner", olga, FULL, ["skip", "rename", "replace"]], ["a company admin", nora, FULL, ["skip", "rename", "replace"]], ["an agent with the role ceo", ceo, safe(), ["skip", "rename"]]] as const) for (const strategy of strategies) {
      expect((await act("GET", `/projects/${closed.id}`)).status, who).toBe(404);
      const answer = await ok(send(act, `${path}/preview`, closed.urlKey, strategy)), absent = await ok(send(act, `${path}/preview`, "no-such-project", strategy));
      expect.soft(tells(closed, answer), `${who}, ${strategy}`).toEqual(NOTHING);
      const [{ plannedName, slug, ...plan }] = answer.plan.projectPlans, [{ plannedName: _name, slug: _slug, ...like }] = absent.plan.projectPlans;
      expect.soft(plan, `${who}, ${strategy}: like one that isn't there`).toEqual(like);
      expect.soft(plannedName, `${who}, ${strategy}: an address of its own`).toBe(`${slug.replace(/-/g, " ")} 2`);
    }
  }, 120_000);

  it("D2 leave it as it was, and give the package a project of its own, with the name that the plan said", async () => {
    for (const [who, act, path, strategy] of [["an operator", max, FULL, "skip"], ["an operator", max, FULL, "rename"], ["an operator", max, FULL, "replace"], ["another owner", olga, FULL, "replace"],
      ["a company admin", nora, FULL, "replace"], ["an operator, the other road", max, `${safe()}/apply`, "skip"], ["an agent with the role ceo", ceo, `${safe()}/apply`, "skip"], ["an agent with the role ceo", ceo, `${safe()}/apply`, "rename"]] as const) {
      const at = `${who}, ${strategy}`, closed = await project("private"), before = await state(closed.id);
      const [{ plannedName }] = (await ok(send(act, path === FULL ? `${FULL}/preview` : `${safe()}/preview`, closed.urlKey, strategy))).plan.projectPlans;
      const result = await ok(send(act, path, closed.urlKey, strategy));
      expect.soft(await state(closed.id), `${at}: the closed project`).toEqual(before);
      expect.soft(await inside(closed.id), `${at}: what stands in it`).toEqual([]);
      expect.soft(tells(closed, result), `${at}: the answer`).toEqual(NOTHING);
      expect.soft(result.projects, at).toMatchObject([{ action: "created", name: plannedName, reason: null }]);
      const own = result.projects[0]?.id;
      if (own !== closed.id) expect.soft(await inside(own, act), `${at}: its own project`).toEqual(["Each week", "Put in"]);
    }
  }, 240_000);

  it("D3 ask again when it's carried out: a project closed after the plan is not there any more", async () => {
    for (const strategy of ["skip", "replace"]) {
      const turned = await project("open");
      expect((await ok(send(max, `${FULL}/preview`, turned.urlKey, strategy))).plan.projectPlans[0]).toMatchObject({ existingProjectId: turned.id, plannedName: turned.name });
      await ok(kim("PATCH", `/projects/${turned.id}`, { visibility: "private" }));
      const before = await state(turned.id), result = await ok(send(max, FULL, turned.urlKey, strategy));
      expect.soft(tells(turned, result), strategy).toEqual(NOTHING);
      expect.soft(await state(turned.id), strategy).toEqual(before);
      expect.soft(await inside(turned.id), strategy).toEqual([]);
    }
  }, 60_000);

  it("D4 write nothing over a project that is being closed at that very moment", async () => {
    const turned = await project("open"), before = await state(turned.id, ada);
    const db = createDb(database.connectionString);
    let sent!: ReturnType<Actor>;
    await db.transaction(async (tx) => {
      await tx.update(projects).set({ visibility: "private" }).where(eq(projects.id, turned.id));
      sent = send(max, FULL, turned.urlKey, "replace");
      // The import has made its plan and waits for the project's row, or has ended without asking for it.
      let ended = false;
      void sent.then(() => { ended = true; });
      await expect.poll(async () => ended || (await db.execute<{ n: number }>(sql`select count(*)::int as n from pg_stat_activity where wait_event_type = 'Lock' and query ilike '%projects%'`))[0]!.n > 0, { timeout: 20_000, interval: 50 }).toBe(true);
      expect(ended, "it waits").toBe(false);
    });
    await ok(sent);
    expect.soft(await state(turned.id, ada)).toEqual({ ...before, visibility: "private" });
    expect.soft(await inside(turned.id, ada)).toEqual([]);
  }, 60_000);

  it("D5 change nothing for those who can open it, nor for an open one, a new company or a package without projects", async () => {
    for (const [who, act, visibility] of [["its owner", kim, "private"], ["a server admin", ada, "private"], ["an operator, an open one", max, "open"]] as const) {
      const it = await project(visibility);
      expect((await ok(send(act, `${FULL}/preview`, it.urlKey, "skip"))).plan.projectPlans[0], who).toMatchObject({ action: "skip", existingProjectId: it.id, plannedName: it.name });
      expect((await ok(send(act, `${FULL}/preview`, it.urlKey, "rename"))).plan.projectPlans[0], who).toMatchObject({ action: "create", existingProjectId: it.id, reason: "Existing slug matched; rename strategy." });
      expect((await ok(send(act, FULL, it.urlKey, "skip"))).projects[0], who).toMatchObject({ action: "skipped", id: it.id });
      expect(await inside(it.id), `${who}, skip`).toEqual(["Each week", "Put in"]);
      expect((await ok(send(act, FULL, it.urlKey, "replace"))).projects[0], who).toMatchObject({ action: "updated", id: it.id });
      expect(await state(it.id), `${who}, replace`).toMatchObject({ name: it.name, visibility, description: "words-of-another", status: "completed", color: "#123456", targetDate: "2030-01-01", leadAgentId: null,
        env: { A_WORD: { type: "plain", value: "taken" } }, workspaces: ["First", "Another"] });
    }
    expect((await send(vera, `${FULL}/preview`, "anything", "skip")).status, "a viewer").toBe(403);
    const closed = await project("private"), only = files(closed.urlKey), { target: _target, ...rest } = meta("skip");
    const elsewhere = await ok(ada("POST", FULL, { ...rest, target: { mode: "new_company", newCompanyName: "Another company" }, source: { type: "inline", files: only } }));
    expect(elsewhere.projects).toMatchObject([{ action: "created", name: closed.urlKey.replace(/-/g, " ") }]);
    const without = await ok(max("POST", FULL, { ...meta("skip"), include: { company: false, agents: false, projects: false, issues: true, skills: false }, source: { type: "inline", files: only } }));
    expect(without.projects).toEqual([]);
    expect.soft(await inside(closed.id), "tasks of a package whose project stays out").toEqual([]);
  }, 120_000);

  it("D6 hold on the road through the catalog of teams", async () => {
    const teams = await ok(max("GET", "/teams/catalog")), team = (Array.isArray(teams) ? teams : teams.items ?? teams.teams).find((one: any) => one.slug === "product-design" || one.key?.endsWith("product-design"));
    const closed = await ok(kim("POST", `/companies/${companyId}/projects`, { name: "Product  (Design)", description: "words-of-project", visibility: "private" }));
    expect(closed.urlKey).toBe("product-design");
    const road = `/companies/${companyId}/teams/catalog/${encodeURIComponent(team.id)}`;
    for (const [who, act] of [["an operator", max], ["another agent", stranger]] as const) for (const collisionStrategy of ["skip", "rename"])
      expect.soft(tells(closed, await ok(act("POST", `${road}/preview`, { collisionStrategy }))), `${who}, ${collisionStrategy}`).toEqual(NOTHING);
    const before = await state(closed.id);
    expect.soft(tells(closed, await ok(nora("POST", `${road}/install`, { collisionStrategy: "skip" }))), "a company admin, the answer").toEqual(NOTHING);
    expect.soft(await state(closed.id)).toEqual(before);
    expect.soft(await inside(closed.id), "what stands in it").toEqual([]);
  }, 120_000);

  it("D7 hold for an import in steps, for a sent file and for one that runs on after its answer", async () => {
    /** A zip without compression: enough for the server's own reader. */
    const zip = (address: string) => {
      const [locals, centrals, at] = [[] as Buffer[], [] as Buffer[], { offset: 0 }];
      for (const [path, text] of Object.entries(files(address))) {
        const [name, body] = [Buffer.from(`package/${path}`), Buffer.from(text)], shared = Buffer.alloc(26);
        shared.writeUInt16LE(20, 0); shared.writeUInt16LE(0x0800, 2); shared.writeUInt32LE(crc32(body), 10);
        shared.writeUInt32LE(body.length, 14); shared.writeUInt32LE(body.length, 18); shared.writeUInt16LE(name.length, 22);
        const tail = Buffer.alloc(14);
        tail.writeUInt32LE(at.offset, 10);
        locals.push(Buffer.from("PK\x03\x04", "latin1"), shared, name, body);
        centrals.push(Buffer.from("PK\x01\x02\x14\x00", "latin1"), shared, tail, name);
        at.offset += 30 + name.length + body.length;
      }
      const [directory, end] = [Buffer.concat(centrals), Buffer.alloc(18)], entries = Object.keys(files(address)).length;
      end.writeUInt16LE(entries, 4); end.writeUInt16LE(entries, 6); end.writeUInt32LE(directory.length, 8); end.writeUInt32LE(at.offset, 12);
      return Buffer.concat([...locals, directory, Buffer.from("PK\x05\x06", "latin1"), end]);
    };
    const digest = (bytes: Buffer) => createHash("sha256").update(bytes).digest("hex");
    const upload = async (bytes: Buffer) => {
      const { transferId } = await ok(max("POST", STEPS, { totalBytes: bytes.length, partSizeBytes: bytes.length, zipSha256: digest(bytes), parts: [{ index: 0, byteSize: bytes.length, sha256: digest(bytes) }] }));
      await ok(max("PUT", `${STEPS}/${transferId}/parts/0`, new Uint8Array(bytes)));
      return `${STEPS}/${transferId}`;
    };
    const asFile = (address: string, strategy: string) => {
      const form = new FormData();
      form.append("package", new Blob([new Uint8Array(zip(address))], { type: "application/zip" }), "package.zip");
      form.append("meta", JSON.stringify(meta(strategy)));
      return form;
    };
    const roads: Array<[string, (address: string, strategy: string) => Promise<{ plan: unknown; result: any }>]> = [
      ["in steps", async (address, strategy) => {
        const road = await upload(zip(address));
        return { plan: await ok(max("POST", `${road}/preview`, meta(strategy))), result: await ok(max("POST", `${road}/apply`, meta(strategy))) };
      }],
      ["a sent file", async (address, strategy) => ({ plan: await ok(max("POST", `${FULL}/preview`, asFile(address, strategy))), result: await ok(max("POST", FULL, asFile(address, strategy))) })],
      ["one that runs on", async (address, strategy) => {
        const { job } = await ok(max("POST", `${FULL}?async=1`, { source: { type: "inline", files: files(address) }, ...meta(strategy) }));
        let last: any;
        await expect.poll(async () => { last = await ok(max("GET", `${FULL}/jobs/${job.id}`)); return last.job.status; }, { timeout: 30_000, interval: 100 }).toBe("succeeded");
        return { plan: {}, result: last.job.importResult };
      }],
    ];
    for (const [road, take] of roads) for (const strategy of ["skip", "replace"]) {
      const at = `${road}, ${strategy}`, closed = await project("private"), before = await state(closed.id);
      const { plan, result } = await take(closed.urlKey, strategy);
      expect.soft(tells(closed, plan), `${at}: the plan`).toEqual(NOTHING);
      expect.soft(tells(closed, result), `${at}: the answer`).toEqual(NOTHING);
      expect.soft(result.projects, at).toMatchObject([{ action: "created" }]);
      expect.soft(await state(closed.id), at).toEqual(before);
      expect.soft(await inside(closed.id), at).toEqual([]);
    }
  }, 180_000);

  it("D8 ask for an agent and for the person that it works for", async () => {
    const closed = await project("private");
    await ok(kim("POST", `/projects/${closed.id}/access-members`, { subjectType: "agent", subjectId: chief }));
    const forKim = await withKey(chief, kim);
    expect([(await ceo("GET", `/projects/${closed.id}`)).status, (await forKim("GET", `/projects/${closed.id}`)).status], "its page, for Max and for Kim").toEqual([404, 200]);
    expect((await ok(send(forKim, `${safe()}/preview`, closed.urlKey, "skip"))).plan.projectPlans[0]).toMatchObject({ action: "skip", existingProjectId: closed.id });
    expect.soft(tells(closed, await ok(send(ceo, `${safe()}/preview`, closed.urlKey, "skip"))), "the plan, for Max").toEqual(NOTHING);
    expect.soft(tells(closed, await ok(send(ceo, `${safe()}/apply`, closed.urlKey, "skip"))), "the answer, for Max").toEqual(NOTHING);
    expect.soft(await inside(closed.id)).toEqual([]);
    await ok(send(forKim, `${safe()}/apply`, closed.urlKey, "skip"));
    expect(await inside(closed.id), "for Kim").toEqual(["Each week", "Put in"]);
  }, 60_000);

  it("D9 add no workspace to an open project where its page refuses that", async () => {
    const guarded = await project("open");
    await createDb(database.connectionString).update(projects).set({ executionWorkspacePolicy: { enabled: false, authorizationPolicy: { protectedAgent: { blockAssignment: true } } } as never }).where(eq(projects.id, guarded.id));
    const before = await state(guarded.id);
    expect((await max("POST", `/projects/${guarded.id}/workspaces`, { name: "Another", sourceType: "git_repo", repoUrl: "https://example.invalid/another.git" })).status, "its page").toBe(403);
    expect.soft((await send(max, FULL, guarded.urlKey, "replace")).status, "an import that brings one").toBe(403);
    expect.soft(await state(guarded.id)).toEqual(before);
    expect.soft(await inside(guarded.id), "nothing at all was written").toEqual([]);
    const plain = files(guarded.urlKey);
    plain[".paperclip.yaml"] = plain[".paperclip.yaml"].replace(/ {4}workspaces:[^]*$/, "");
    await ok(max("POST", FULL, { source: { type: "inline", files: plain }, ...meta("replace") }));
    expect(await state(guarded.id), "one that brings none").toMatchObject({ description: "words-of-another", workspaces: ["First"] });
  }, 60_000);
});
