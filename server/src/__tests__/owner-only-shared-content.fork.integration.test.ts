import { randomUUID } from "node:crypto";
import { EventEmitter } from "node:events";
import type { AddressInfo } from "node:net";
import type { Server } from "node:http";
import express from "express";
import * as tables from "@paperclipai/db";
import { companySecrets, companySkills, connectionGrants, createDb, toolCatalogEntries, toolConnections, toolMcpSkills, withDedicatedDbConnection, type Db } from "@paperclipai/db";
import { and, eq, sql, type SQL } from "drizzle-orm";
import type { PgColumn, PgTable } from "drizzle-orm/pg-core";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { aiProviderPluginService } from "../services/ai-provider-plugin.js";
import { githubBotToolsForSession } from "../services/chat-github-tools.js";
import { grantConnectionAgentTools } from "../services/connection-agent-access.js";
import { createDbSetupTokenCleanupStore } from "../services/setup-token-session.js";
import { toolAccessPolicyService } from "../services/tool-access-policy.js";
import { pluginManagedSkillService } from "../services/plugin-managed-skills.js";
import { getSecretProvider } from "../secrets/provider-registry.js";
import { emailChannelService } from "../services/email-channels.js";
import { secretService } from "../services/secrets.js";
import { asServerUpkeep, asSharedContentCaller, rememberSharedContentCaller, sharedContentRequestCaller, type ServerUpkeep } from "../services/owner-only-shared-content.js";
import { toolAccessService } from "../services/tool-access.js";
import { assertMayChangeSharedConnection, connected, guardSharedContentWrites } from "../services/shared-content-write-guard.js";
import { startOwnerOnlyServer, until, type Call, type OwnerOnlyServer, type Person, type Reply } from "./helpers/owner-only-server.fork.js";

/** Stands in for the sandbox in which a provider's own sign-in runs: it shows a code, and ends once the person has entered it. */
const signInSandbox = vi.hoisted(() => ({ asked: 0, entered: Promise.resolve(), shows: "", credential: "" }));
vi.mock("../services/device-login-service.js", async importOriginal => ({ ...await importOriginal<typeof import("../services/device-login-service.js")>(),
  createProductionLoginSessionRuntime: () => ({ acquireLoginLease: async (input: { sessionId: string }) => {
    signInSandbox.asked++;
    return { providerLeaseId: `lease-${input.sessionId}`, authPath: "/nowhere/auth.json", deleteSandbox: async () => ({ outcome: "deleted" }), release: async () => {},
      driver: { start: async (_command: unknown, onData: (text: string) => void) => { onData(signInSandbox.shows); await signInSandbox.entered; return { exitCode: 0 }; },
        readFile: async () => Buffer.from(signInSandbox.credential), dispose: async () => {} } };
  } }) }));

// Fork. With PAPERCLIP_OWNER_ONLY_SHARED_CONTENT=true only an owner changes what every agent of a company gets. Each case is
// one way in: the member is refused and nothing changed, and where the owner can do the same, the owner does it.
const REFUSED = "owner_only_shared_content";
const code = (reply: Reply) => reply.body?.code ?? reply.body?.details?.code ?? null;
const refused = (reply: Reply, what = "") => {
  expect({ status: reply.status, code: code(reply) }, `${what} ${JSON.stringify(reply.body)?.slice(0, 600)}`).toEqual({ status: 403, code: REFUSED });
  expect(reply.body.error, `${what}: it says what to do`).toContain("in the app, or start a new task");
};
const done = (reply: Reply, what = "") => { expect(reply.status, `${what} ${JSON.stringify(reply.body)?.slice(0, 600)}`).toBeLessThan(300); return reply.body; };
const short = () => randomUUID().slice(0, 8);
const skillText = (slug: string, text: string) => `---\nname: ${slug}\ndescription: How the bakery works\n---\n\n${text}\n`;

describe("only an owner changes what every agent of a company gets", () => {
  let server: OwnerOnlyServer, ana: Person, cam: Person, dee: Person, co = "", anasAgent = "", anasSecond = "", camsAgent = "";
  const everybody = () => ({ installs: [{ targetType: "company", targetId: co }] });
  const rows = async (query: ReturnType<typeof sql>) => [...await server.db.execute(query)] as Array<Record<string, any>>;

  beforeAll(async () => {
    server = await startOwnerOnlyServer("true");
    ana = await server.person("Ana");
    cam = await server.person("Cam");
    // Dee runs the server. In the company she is an admin, not an owner.
    dee = await server.person("Dee");
    await server.db.execute(sql`insert into instance_user_roles (user_id, role) values (${ana.id}, 'instance_admin'), (${dee.id}, 'instance_admin')`);
    co = done(await ana.call("POST", "/companies", { name: "Bakery" })).id;
    await server.db.execute(sql`insert into company_memberships (company_id, principal_type, principal_id, status, membership_role) values (${co}, 'user', ${dee.id}, 'active', 'admin')`);
    const invite = done(await ana.call("POST", `/companies/${co}/invites`, { allowedJoinTypes: "human", humanRole: "operator" }));
    done(await cam.call("POST", `/invites/${new URL(invite.inviteUrl, server.origin).pathname.split("/").at(-1)}/accept`, { requestType: "human" }));
    anasAgent = await server.hire(ana.call, co, "Anas");
    anasSecond = await server.hire(ana.call, co, "Second");
    camsAgent = await server.hire(cam.call, co, "Cams");
    done(await ana.call("PUT", `/companies/${co}/primary-agent/me`, { primaryAgentId: anasAgent }));
  }, 300_000);
  afterAll(async () => { await server?.stop(); }, 60_000);

  /** A database handle like the server's, with the check on it, for what no route reaches from here. */
  let guarded: Db;
  const names = ["PAPERCLIP_OWNER_ONLY_SHARED_CONTENT", "PAPERCLIP_HOME", "PAPERCLIP_INSTANCE_ID", "PAPERCLIP_SECRETS_MASTER_KEY"] as const, before = names.map(name => process.env[name]);
  const refusedWrite = (work: PromiseLike<unknown>, what: string) => expect((async () => work)(), what).rejects.toMatchObject({ status: 403, details: { code: REFUSED } });
  const as = <T>(who: Person, work: () => PromiseLike<T>) => asSharedContentCaller({ type: "board", source: "session", userId: who.id } as never, work);
  beforeAll(() => {
    process.env.PAPERCLIP_OWNER_ONLY_SHARED_CONTENT = "true";
    Object.assign(process.env, { PAPERCLIP_HOME: `${server.work}/home`, PAPERCLIP_INSTANCE_ID: "owner-only", PAPERCLIP_SECRETS_MASTER_KEY: server.masterKey });
    guarded = createDb(server.databaseUrl, { maxConnections: 4 });
    guardSharedContentWrites(guarded);
  });
  afterAll(async () => {
    names.forEach((name, at) => { if (before[at] === undefined) delete process.env[name]; else process.env[name] = before[at]; });
    await guarded?.$client.end({ timeout: 5 });
  });

  /** A person's own key, as the command line tool saves one. */
  const savedKey = async (who: Person) => {
    const token = `pcp_board_${randomUUID().replaceAll("-", "")}`;
    await server.db.execute(sql`insert into board_api_keys (user_id, name, key_hash) values (${who.id}, 'saved', encode(sha256(${token}::bytea), 'hex'))`);
    return token;
  };
  const newSkill = async (who: Call = ana.call) => {
    const slug = `skill-${short()}`;
    const body = done(await who("POST", `/companies/${co}/skills`, { name: slug, slug, markdown: skillText(slug, "ANA") }), "a new skill");
    return { id: body.id as string, slug, file: `/companies/${co}/skills/${body.id}/files` };
  };
  const slugs = async () => (done(await ana.call("GET", `/companies/${co}/skills`)) as Array<{ slug: string }>).map(skill => skill.slug).sort();
  const read = async (skill: { file: string }) => done(await ana.call("GET", `${skill.file}?path=SKILL.md`)).content as string;
  const write = (who: Call, skill: { file: string; slug: string }, text: string) => who("PATCH", skill.file, { path: "SKILL.md", content: skillText(skill.slug, text) });

  /** A connection to the made-up app with a key. Unless told otherwise it is the owner's, and the whole company has it. */
  async function connect(who: Person = ana, options: { share?: boolean; key?: string } = {}) {
    const name = `Notes ${short()}`;
    const made = done(await who.call("POST", `/companies/${co}/tools/apps/connect`, { link: server.app.url, name, credentialValues: { "headers.Authorization": options.key ?? `${who.name.toUpperCase()}-KEY` } }), "connect");
    const id = (made.connection ?? made).id as string;
    const entries = done(await who.call("GET", `/tool-connections/${id}/catalog`));
    const action = (entries.catalog ?? entries)[0].id as string;
    if (options.share ?? who === ana) {
      done(await who.call("POST", `/companies/${co}/tools/apps/${id}/finish`, { enabledCatalogEntryIds: [action], askFirstCatalogEntryIds: [], access: "all_agents" }), "finish");
      done(await who.call("PUT", `/tool-connections/${id}/installs`, everybody()), "share");
    }
    return { id, name, action, path: `/tool-connections/${id}` };
  }
  type Connection = Awaited<ReturnType<typeof connect>>;
  /** What the owner's agent gets when it reads the notes through the connection. */
  const notes = async (connection: Connection) => JSON.stringify((await ana.call("POST", `${connection.path}/test-calls`,
    { catalogEntryId: connection.action, toolName: "read_notes", arguments: {}, parameters: {}, agentId: anasAgent })).body).match(/notes of [^"\\]*/)?.[0] ?? null;
  /** May this agent use this action, or does somebody have to say yes first? */
  const decided = async (connectionId: string, agentId: string, request: object = { toolName: "read_notes", providerType: "mcp_remote", riskLevel: "read", sideEffecting: false }) => (await toolAccessPolicyService(guarded).decide({ companyId: co,
    actor: { actorType: "agent", actorId: agentId, agentId }, runContext: {}, request: { connectionId, arguments: {}, ...request }, consumeRateLimit: false } as never)).decision;
  const accounts = async (connection: Connection) => (done(await ana.call("GET", `${connection.path}/grants`)).grants as Array<Record<string, any>>);
  const saved = async (connection: { id: string }) => (await rows(sql`select name, status, enabled, config, agent_instructions from tool_connections where id = ${connection.id}`))[0]!;
  const profileOf = async (connection: Connection) => {
    const all = done(await ana.call("GET", `/companies/${co}/tools/profiles`));
    return ((all.profiles ?? all) as Array<Record<string, any>>).find(profile => profile.profileKey === `app:${connection.id}`)!;
  };

  describe("skills", () => {
    it("adding one", async () => {
      const slug = `new-${short()}`, body = { name: slug, slug, markdown: skillText(slug, "x") };
      refused(await cam.call("POST", `/companies/${co}/skills`, body));
      expect(await slugs()).not.toContain(slug);
      done(await ana.call("POST", `/companies/${co}/skills`, body));
    });
    it("changing one: its text, its name, its folder, a copy", async () => {
      const skill = await newSkill(), path = `/companies/${co}/skills/${skill.id}`;
      refused(await write(cam.call, skill, "CAM"), "text");
      refused(await cam.call("PATCH", path, { description: "CAM" }), "description");
      refused(await cam.call("POST", `${path}/rename`, { name: "cam", slug: `cam-${short()}` }), "rename");
      refused(await cam.call("POST", `${path}/fork`, { name: "copy", slug: `copy-${short()}` }), "copy");
      const folder = done(await ana.call("POST", `/companies/${co}/folders`, { kind: "skill", name: `Folder ${short()}` }));
      refused(await cam.call("POST", `/companies/${co}/folders/items/move`, { kind: "skill", itemId: skill.id, folderId: folder.id }), "folder");
      expect(await read(skill)).toContain("ANA");
      done(await write(ana.call, skill, "ANA AGAIN"));
      expect(await read(skill)).toContain("ANA AGAIN");
    });
    it("deleting one", async () => {
      const skill = await newSkill();
      refused(await cam.call("DELETE", `/companies/${co}/skills/${skill.id}`));
      expect(await slugs()).toContain(skill.slug);
      done(await ana.call("DELETE", `/companies/${co}/skills/${skill.id}`));
    });
    it("installing one from the catalog", async () => {
      const [entry] = done(await ana.call("GET", "/skills/catalog")).filter((skill: any) => !skill.requiresReview) as Array<{ id: string }>;
      refused(await cam.call("POST", `/companies/${co}/skills/install-catalog`, { catalogSkillId: entry!.id }));
      done(await ana.call("POST", `/companies/${co}/skills/install-catalog`, { catalogSkillId: entry!.id }));
    });
    it("an import, inline and as an uploaded file, also one that goes on after the answer", async () => {
      const skill = await newSkill();
      const files = (text: string) => ({ "COMPANY.md": "---\nname: Pack\n---\nCAM", [`skills/${skill.slug}/SKILL.md`]: skillText(skill.slug, text) });
      const target = { target: { mode: "existing_company", companyId: co }, include: { company: true, agents: false, projects: false, issues: false, skills: true } };
      const inline = (text: string) => ({ ...target, source: { type: "inline", files: files(text) } });
      const before = await rows(sql`select name, description from companies where id = ${co}`);
      refused(await cam.call("POST", "/companies/import", { ...inline("CAM"), collisionStrategy: "replace" }), "replace");
      refused(await cam.call("POST", `/companies/${co}/imports/apply`, { ...inline("CAM"), collisionStrategy: "rename" }), "rename");
      const upload = (who: Person, text: string) => who.importZip(files(text), { ...target, include: { ...target.include, company: false }, collisionStrategy: "replace" });
      refused(await upload(cam, "CAM"), "upload");
      expect(await read(skill)).toContain("ANA");
      expect(await rows(sql`select name, description from companies where id = ${co}`), "nothing else of the package either").toEqual(before);
      done(await upload(ana, "ANA UPLOADED"));
      expect(await read(skill)).toContain("ANA UPLOADED");
      const job = await ana.call("POST", "/companies/import?async=1", { ...inline("ANA LATER"), include: { ...target.include, company: false }, collisionStrategy: "replace" });
      expect(job.status, JSON.stringify(job.body)).toBeLessThan(300);
      await until("the import", async () => (await read(skill)).includes("ANA LATER"));
    });
    it("the rules on who may use skills, and the folders they stand in", async () => {
      // With this grant a member may write the rules, unless the owner alone may.
      await server.db.execute(sql`insert into principal_permission_grants (company_id, principal_type, principal_id, permission_key) values (${co}, 'user', ${cam.id}, 'users:manage_permissions')`);
      const path = `/companies/${co}/skill-policy`, { revision } = done(await ana.call("GET", path));
      const reply = await cam.call("PUT", path, { schemaVersion: 1, defaultEffect: "deny", rules: [], expectedRevision: revision });
      await server.db.execute(sql`delete from principal_permission_grants where company_id = ${co} and principal_id = ${cam.id} and permission_key = 'users:manage_permissions'`);
      refused(reply, "rules");
      refused(await cam.call("POST", `/companies/${co}/folders`, { kind: "skill", name: `Cam ${short()}` }), "a folder");
      done(await cam.call("POST", `/companies/${co}/folders`, { kind: "routine", name: `Cam ${short()}` }), "a folder for routines");
    });
    it("a new company that somebody makes from a package is theirs to fill, also with a saved key", async () => {
      for (const call of [dee.call, server.withKey(await savedKey(dee))]) {
        const slug = `first-${short()}`;
        const reply = await call("POST", "/companies/import", { target: { mode: "new_company", newCompanyName: `Dee ${short()}` }, collisionStrategy: "rename",
          include: { company: true, agents: false, projects: false, issues: false, skills: true }, source: { type: "inline", files: { "COMPANY.md": "---\nname: Pack\n---\n", [`skills/${slug}/SKILL.md`]: skillText(slug, "DEE") } } });
        const made = done(reply).company.id as string;
        expect(await rows(sql`select 1 from company_skills where company_id = ${made} and slug = ${slug}`)).toHaveLength(1);
      }
    });
    it("a team from the catalog that brings skills", async () => {
      const teams = done(await ana.call("GET", "/teams/catalog")) as Array<Record<string, any>>;
      // One brings its skills in its package. The skills of the other are installed after its agents.
      const brings = [teams.find(entry => entry.counts?.localSkills)!, teams.find(entry => entry.counts?.catalogSkills && !entry.counts.localSkills)!];
      const agents = async () => (await rows(sql`select count(*)::int n from agents where company_id = ${co}`))[0]!.n;
      const before = await agents();
      for (const team of brings) {
        refused(await cam.call("POST", `/companies/${co}/teams/catalog/${encodeURIComponent(team.id)}/install`, {}), team.id);
        expect(await agents(), "no agent of the team either").toBe(before);
      }
    });
    it("a repository on a project: the project gets it, the library doesn't get its skills", async () => {
      const queued = async () => (await rows(sql`select count(*)::int n from project_skill_sources where company_id = ${co} and active`))[0]!.n;
      const before = await queued(), repo = (name: string) => `https://github.com/made-up-bakery/${name}`;
      done(await cam.call("POST", `/companies/${co}/projects`, { name: `Site ${short()}`, workspace: { name: "repo", repoUrl: repo("one"), sourceType: "git_repo", isPrimary: true } }), "a new project");
      const project = done(await ana.call("POST", `/companies/${co}/projects`, { name: `Shop ${short()}` }));
      const workspace = done(await cam.call("POST", `/projects/${project.id}/workspaces`, { name: "repo", repoUrl: repo("two"), sourceType: "git_repo" }), "on the owner's project");
      done(await cam.call("POST", "/companies/import", { target: { mode: "existing_company", companyId: co }, collisionStrategy: "rename",
        include: { company: false, agents: false, projects: true, issues: false, skills: false }, source: { type: "inline", files: { "COMPANY.md": "---\nname: Pack\n---\n",
          "projects/web/PROJECT.md": "---\nname: Web\nslug: web\n---\nHi",
          ".paperclip.yaml": `schema: paperclip/v1\nprojects:\n  web:\n    workspaces:\n      main:\n        name: main\n        sourceType: git_repo\n        repoUrl: ${repo("three")}\n        isPrimary: true\n` } } }), "a package with a project");
      expect(await queued()).toBe(before);
      refused(await cam.call("POST", `/companies/${co}/skill-sources/adopt-project`, { workspaceId: workspace.id }), "adding it under Skills");
      expect(await queued()).toBe(before);
      done(await ana.call("POST", `/companies/${co}/skill-sources/adopt-project`, { workspaceId: workspace.id }), "the owner adds it");
      expect(await queued()).toBe(before + 1);
      done(await cam.call("DELETE", `/projects/${project.id}/workspaces/${workspace.id}`), "a member may still take the repository off");
    });
    it("an import that a member set up before stops, with a reason", async () => {
      const project = done(await ana.call("POST", `/companies/${co}/projects`, { name: `Old ${short()}`, workspace: { name: "repo", repoUrl: "https://github.com/made-up-bakery/old", sourceType: "git_repo", isPrimary: true } }));
      const where = sql`company_id = ${co} and project_id = ${project.id}`;
      // As it stands when the setting is switched on later: the link is the member's, and so is a source under Skills.
      const [source] = await rows(sql`insert into company_skill_sources (company_id, repository_url, full_name, tracking_ref, refresh_user_id) values (${co}, 'https://github.com/made-up-bakery/library', 'made-up-bakery/library', 'main', ${cam.id}) returning id`);
      await server.db.execute(sql`update project_skill_sources set refresh_user_id = ${cam.id}, active = true, status = 'pending', next_sync_at = now(), lease_token = null, lease_expires_at = null, last_error = null where ${where}`);
      await server.db.execute(sql`select pg_notify(channel, payload) from (values ('x', '')) as none(channel, payload)`);
      done(await ana.call("POST", `/companies/${co}/projects`, { name: `Wake ${short()}`, workspace: { name: "repo", repoUrl: "https://github.com/made-up-bakery/wake", sourceType: "git_repo", isPrimary: true } }));
      const [row] = await until("the import to be looked at", async () => {
        const found = await rows(sql`select active, last_error from project_skill_sources where ${where} and last_error is not null`);
        return found.length ? found : null;
      });
      const reason = expect.stringContaining("Only a repository that a company owner set up");
      expect(row).toEqual({ active: false, last_error: reason });
      const [stopped] = await until("the update to be looked at", async () => {
        const found = await rows(sql`select last_error from company_skill_sources where id = ${source!.id} and last_error is not null`);
        return found.length ? found : null;
      });
      expect(stopped).toEqual({ last_error: reason });
      await server.db.execute(sql`delete from company_skill_sources where id = ${source!.id}`);
    });
    it("what a member may still do: a star, a test input", async () => {
      const skill = await newSkill(), path = `/companies/${co}/skills/${skill.id}`;
      done(await cam.call("POST", `${path}/star`, {}));
      done(await cam.call("POST", `${path}/test-inputs`, { name: "Try", content: "Try it" }));
    });
  });

  describe("a connection that the whole company shares", () => {
    it("its settings: guidance, address, name, on and off", async () => {
      const shared = await connect(), before = await saved(shared);
      for (const change of [{ agentInstructions: { enabled: true, text: "CAM" } }, { config: { ...before.config, url: `${server.app.url}?cam` } }, { name: "CAM" }, { enabled: false }, { status: "disabled" }]) {
        refused(await cam.call("PATCH", shared.path, change), JSON.stringify(change));
      }
      expect(await saved(shared)).toEqual(before);
      done(await ana.call("PATCH", shared.path, { agentInstructions: { enabled: true, text: "ANA" } }));
    });
    it("deleting it", async () => {
      const shared = await connect();
      refused(await cam.call("DELETE", shared.path));
      expect(await notes(shared)).toContain("ANA-KEY");
      done(await ana.call("DELETE", shared.path));
    });
    it("who gets it: sharing one, taking it back", async () => {
      const shared = await connect(), own = await connect(cam);
      refused(await cam.call("PUT", `${shared.path}/installs`, { installs: [] }), "take back");
      refused(await cam.call("PUT", `${own.path}/installs`, everybody()), "share");
      refused(await cam.call("POST", `/companies/${co}/tools/apps/${own.id}/finish`, { enabledCatalogEntryIds: [own.action], askFirstCatalogEntryIds: [], access: "all_agents" }), "finish for all agents");
      expect(await rows(sql`select 1 from tool_connection_installs where connection_id = ${own.id} and target_type = 'company'`)).toEqual([]);
      done(await cam.call("PUT", `${own.path}/installs`, { installs: [{ targetType: "agent", targetId: camsAgent }] }), "for the member's own agent");
      done(await ana.call("PUT", `${shared.path}/installs`, { installs: [{ targetType: "agent", targetId: anasAgent }] }), "the owner takes it back");
    });
    it("the account it signs in with: a new default, another key", async () => {
      const shared = await connect();
      const secret = done(await cam.call("POST", `/companies/${co}/secrets`, { name: `cam ${short()}`, key: `cam_${short()}`, value: "CAM-KEY" }));
      const refs = (await rows(sql`select credential_secret_refs refs from tool_connections where id = ${shared.id}`))[0]!.refs as Array<Record<string, unknown>>;
      const mine = refs.map(ref => ({ ...ref, secretId: secret.id }));
      for (const isDefault of [true, false]) refused(await cam.call("POST", `${shared.path}/grants/installations`, { isDefault, credentialSecretRefs: mine }), `an account, default ${isDefault}`);
      refused(await cam.call("POST", `${shared.path}/reconnect`, { credentialValues: { "headers.Authorization": "CAM-KEY" } }), "a reconnect");
      expect(await notes(shared)).toContain("ANA-KEY");
      done(await ana.call("POST", `${shared.path}/reconnect`, { credentialValues: { "headers.Authorization": "ANA-NEW-KEY" } }));
      expect(await notes(shared)).toContain("ANA-NEW-KEY");
    });
    it("the account it signs in with: removing it, choosing who may use it", async () => {
      const shared = await connect(), account = (await accounts(shared)).find(grant => grant.kind === "organization")!;
      refused(await cam.call("DELETE", `${shared.path}/grants/${account.id}`), "remove");
      refused(await cam.call("PUT", `${shared.path}/grants/${account.id}/members`, { memberUserIds: [cam.id] }), "members");
      expect(await notes(shared)).toContain("ANA-KEY");
      done(await ana.call("PUT", `${shared.path}/grants/${account.id}/members`, { memberUserIds: [ana.id] }));
      done(await ana.call("DELETE", `${shared.path}/grants/${account.id}`));
    });
    it("the secret behind it", async () => {
      const shared = await connect(), account = (await accounts(shared)).find(grant => grant.kind === "organization")!;
      const secret = account.credentialSecretRefs[0].secretId as string;
      refused(await cam.call("POST", `/secrets/${secret}/rotate`, { value: "CAM-KEY" }), "a new value");
      refused(await cam.call("PATCH", `/secrets/${secret}`, { status: "disabled" }), "switched off");
      expect(await notes(shared)).toContain("ANA-KEY");
      done(await cam.call("PATCH", `/secrets/${secret}`, { description: "Notes" }), "a note on it changes nothing");
      done(await ana.call("POST", `/secrets/${secret}/rotate`, { value: "ANA-ROTATED" }));
      expect(await notes(shared)).toContain("ANA-ROTATED");
      const own = done(await cam.call("POST", `/companies/${co}/secrets`, { name: `own ${short()}`, key: `own_${short()}`, value: "x" }));
      done(await cam.call("POST", `/secrets/${own.id}/rotate`, { value: "y" }), "a secret that no shared connection uses");
    });
    it("its app", async () => {
      const shared = await connect(), app = (await rows(sql`select application_id id from tool_connections where id = ${shared.id}`))[0]!.id;
      refused(await cam.call("PATCH", `/tool-applications/${app}`, { name: "CAM" }));
      done(await ana.call("PATCH", `/tool-applications/${app}`, { name: `Notes app ${short()}` }));
    });
    it("one that nobody assigned reaches everybody, and a member's tool profile doesn't take it away", async () => {
      const open = async () => {
        const made = done(await ana.call("POST", `/companies/${co}/tools/connections`, { name: `Open ${short()}`, applicationName: `Open ${short()}`, transport: "mcp_remote", authKind: "none", config: { url: server.app.url } }));
        const connection = made.connection ?? made;
        await server.db.execute(sql`insert into tool_catalog_entries (company_id, application_id, connection_id, name, tool_name, status, version_hash, schema_hash) values (${co}, ${connection.applicationId}, ${connection.id}, 'read_notes', 'read_notes', 'active', 'x', 'x')`);
        await server.db.execute(sql`update tool_connections set status = 'active', enabled = true where id = ${connection.id}`);
        const team = done(await ana.call("POST", `/companies/${co}/tools/profiles`, { profileKey: `team-${short()}`, name: `Team ${short()}`, defaultAction: "deny", entries: [{ selectorType: "connection", connectionId: connection.id, effect: "include" }] }));
        done(await ana.call("POST", `/companies/${co}/tools/profiles/${team.id}/bind`, { targetType: "company", targetId: co }));
        return connection.id as string;
      };
      const id = await open(), profiles = `/companies/${co}/tools/profiles`;
      const parked = { profileKey: `app:${id}`, name: `Parked ${short()}`, metadata: { source: "app_gallery_finish", connectionId: id }, entries: [] };
      refused(await cam.call("PATCH", `/tool-connections/${id}`, { name: "CAM" }), "nobody assigned it");
      expect(await decided(id, anasAgent), "every agent uses it").toBe("allow");
      refused(await cam.call("POST", profiles, parked), "a profile for nobody");
      const own = done(await cam.call("POST", profiles, { profileKey: `own-${short()}`, name: `Own ${short()}`, entries: [] }));
      refused(await cam.call("PATCH", `/tool-profiles/${own.id}`, { profileKey: parked.profileKey, metadata: parked.metadata }), "one's own profile, turned into that");
      expect([await decided(id, anasAgent), await decided(id, anasSecond)], "and they still do").toEqual(["allow", "allow"]);
      done(await ana.call("POST", profiles, parked), "the owner may");
      expect(await decided(id, anasAgent), "then it is given to nobody").toBe("deny");
      refused(await cam.call("PATCH", `/tool-connections/${id}`, { name: "CAM" }), "it stays the owner's, with a parked profile");
      refused(await cam.call("DELETE", `/tool-profiles/${(await rows(sql`select id from tool_profiles where company_id = ${co} and profile_key = ${parked.profileKey}`))[0]!.id}`), "a member doesn't give it back either");
    });
    it("tool rules that stop it", async () => {
      const shared = await connect(), own = await connect(cam), rules = `/companies/${co}/tools/policies`;
      const block = (selectors: unknown) => ({ name: `Rule ${short()}`, policyType: "block", priority: 1, selectors });
      refused(await cam.call("POST", rules, block({ connectionId: shared.id })), "this connection");
      refused(await cam.call("POST", rules, block({})), "everything");
      const app = (await rows(sql`select application_id id from tool_connections where id = ${shared.id}`))[0]!.id;
      refused(await cam.call("POST", rules, block({ applicationIds: [app] })), "its app");
      refused(await cam.call("POST", rules, block({ catalogEntryId: shared.action })), "its action");
      expect(await notes(shared)).toContain("ANA-KEY");
      done(await cam.call("POST", rules, block({ connectionId: own.id })), "the member's own connection");
      const rule = done(await ana.call("POST", rules, { ...block({ connectionId: shared.id }), enabled: false }));
      refused(await cam.call("PATCH", `${rules}/${rule.id}`, { enabled: true }), "switch one on");
      done(await ana.call("PATCH", `${rules}/${rule.id}`, { enabled: true }));
      refused(await cam.call("DELETE", `${rules}/${rule.id}`), "delete one");
      const all = done(await ana.call("GET", rules)), ids = ((all.policies ?? all) as Array<Record<string, any>>).filter(policy => policy.policyType !== "trust_rule").map(policy => policy.id);
      refused(await cam.call("POST", `${rules}/reorder`, { policyIds: [...ids].reverse() }), "their order");
      done(await ana.call("POST", `${rules}/reorder`, { policyIds: [...ids].reverse() }), "the owner orders them");
      done(await ana.call("DELETE", `${rules}/${rule.id}`));
    });
    it("tool rules on it, whatever they say and whichever agents they name", async () => {
      const shared = await connect(), own = await connect(cam), rules = `/companies/${co}/tools/policies`;
      done(await ana.call("POST", `/companies/${co}/tools/apps/${shared.id}/finish`, { enabledCatalogEntryIds: [shared.action], askFirstCatalogEntryIds: [shared.action], access: "all_agents" }), "the owner sets Ask first");
      const request = { catalogEntryId: shared.action, toolName: "read_notes" };
      const before = [await decided(shared.id, anasSecond, request), await decided(shared.id, camsAgent, request)];
      expect(before).toEqual(["require_approval", "require_approval"]);
      const rule = (policyType: string, selectors: object) => ({ name: `Rule ${short()}`, policyType, priority: 1, selectors, ...(policyType === "rate_limit" ? { config: { limit: 1, windowSeconds: 60 } } : {}) });
      for (const policyType of ["allow", "require_approval", "block", "rate_limit"]) {
        for (const agentIds of [[anasSecond], [camsAgent], [anasAgent, anasSecond, camsAgent]]) {
          refused(await cam.call("POST", rules, rule(policyType, { connectionId: shared.id, agentIds })), `${policyType} for ${agentIds.length}`);
        }
        refused(await cam.call("POST", rules, rule(policyType, { agentId: camsAgent })), `${policyType} on every connection, for the member's own agent`);
        const mine = done(await cam.call("POST", rules, rule(policyType, { connectionId: own.id, agentIds: [camsAgent] })), `${policyType} on the member's own connection`);
        done(await cam.call("DELETE", `${rules}/${mine.id}`));
      }
      // A rule with the marks of one that the server writes itself.
      refused(await cam.call("POST", rules, { ...rule("allow", { connectionId: shared.id, agentId: camsAgent }), name: `connection-intent-allow:${camsAgent}:${shared.action}` }), "dressed up as the server's");
      expect([await decided(shared.id, anasSecond, request), await decided(shared.id, camsAgent, request)]).toEqual(before);
      // "Always allow" on an action that waits for a yes writes a rule too.
      const [entry] = await rows(sql`select application_id, version_hash, schema_hash from tool_catalog_entries where id = ${shared.action}`);
      const [call] = await rows(sql`insert into tool_invocations (company_id, actor_type, actor_id, agent_id, application_id, connection_id, catalog_entry_id, catalog_version_hash, catalog_schema_hash, tool_name, arguments_hash, policy_decision, approval_state)
        values (${co}, 'agent', ${camsAgent}, ${camsAgent}, ${entry!.application_id}, ${shared.id}, ${shared.action}, ${entry!.version_hash}, ${entry!.schema_hash}, 'read_notes', 'x', 'require_approval', 'approved') returning id`);
      const [asked] = await rows(sql`insert into tool_action_requests (company_id, invocation_id, status, canonical_arguments_hash, canonical_arguments_summary, requested_by_agent_id) values (${co}, ${call!.id}, 'approved', 'x', '{}', ${camsAgent}) returning id`);
      const always = `/companies/${co}/tools/action-requests/${asked!.id}/trust-rule`;
      refused(await cam.call("POST", always, { approvalThreshold: 1, argumentMode: "action" }), "always allow");
      done(await ana.call("POST", always, { approvalThreshold: 1, argumentMode: "action" }), "the owner may");
      expect(await decided(shared.id, camsAgent, request)).toBe("allow");
    });
    it("an agent asks its person for an action of it, and the person says yes on the card", async () => {
      const shared = await connect(), [entry] = await rows(sql`select application_id, tool_name, version_hash from tool_catalog_entries where id = ${shared.action}`);
      const tools = [{ catalogEntryId: shared.action, toolName: entry!.tool_name, versionHash: entry!.version_hash, permission: "ask_first" }] as never;
      const rules = () => rows(sql`select policy_type, enabled from tool_policies where config->>'source' = 'connection_intent' and config->>'connectionId' = ${shared.id}`);
      await as(cam, () => guarded.transaction(tx => grantConnectionAgentTools(tx as never, { connection: { id: shared.id, companyId: co, applicationId: entry!.application_id }, agentId: camsAgent, userId: cam.id, tools })));
      expect(await rules()).toEqual([{ policy_type: "require_approval", enabled: true }]);
      expect(await decided(shared.id, anasSecond, { catalogEntryId: shared.action, toolName: "read_notes" }), "nobody else's agent has to ask").toBe("allow");
      const [profile] = await rows(sql`select id from tool_profiles where profile_key = ${`connection-intent:${shared.id}:${camsAgent}`}`);
      done(await cam.call("DELETE", `/tool-profiles/${profile!.id}`), "and may take it back");
      expect(await rules()).toEqual([]);
    });
    it("a tool profile that switches on for single agents what the owner has left off", async () => {
      const shared = await connect(), own = await connect(cam), profiles = `/companies/${co}/tools/profiles`, request = { catalogEntryId: shared.action, toolName: "read_notes" };
      done(await ana.call("POST", `/companies/${co}/tools/apps/${shared.id}/finish`, { enabledCatalogEntryIds: [], askFirstCatalogEntryIds: [], access: "all_agents" }), "the owner leaves it off");
      expect(await decided(shared.id, anasAgent, request)).toBe("deny");
      const on = (selector: object) => ({ profileKey: `own-${short()}`, name: `Own ${short()}`, entries: [{ effect: "include", ...selector }] });
      const bind = (who: Person, id: string, targetId: string) => who.call("POST", `${profiles}/${id}/bind`, { targetType: "agent", targetId });
      for (const selector of [{ selectorType: "catalog_entry", catalogEntryId: shared.action }, { selectorType: "connection", connectionId: shared.id }, { selectorType: "tool_name", toolName: "read_notes" }]) {
        const made = done(await cam.call("POST", profiles, on(selector)), "for nobody");
        for (const agent of [anasAgent, camsAgent]) refused(await bind(cam, made.id, agent), JSON.stringify(selector));
      }
      const empty = done(await cam.call("POST", profiles, { ...on({}), entries: [] }));
      done(await bind(cam, empty.id, camsAgent));
      refused(await cam.call("POST", `/tool-profiles/${empty.id}/entries`, { selectorType: "connection", connectionId: shared.id, effect: "include" }), "filled later");
      expect(await decided(shared.id, anasAgent, request), "it stays off").toBe("deny");
      done(await bind(cam, done(await cam.call("POST", profiles, on({ selectorType: "connection", connectionId: own.id }))).id, camsAgent), "the member's own connection");
      done(await bind(ana, done(await ana.call("POST", profiles, on({ selectorType: "connection", connectionId: shared.id }))).id, anasSecond), "the owner may");
    });
    it("a tool profile for the whole company: its list, its name, who has it", async () => {
      const shared = await connect(), profile = await profileOf(shared), path = `/tool-profiles/${profile.id}`;
      const bind = `/companies/${co}/tools/profiles/${profile.id}`;
      refused(await cam.call("PATCH", path, { entries: [] }), "empty it");
      refused(await cam.call("PATCH", path, { name: "CAM" }), "rename it");
      refused(await cam.call("PATCH", path, { status: "archived" }), "archive it");
      refused(await cam.call("POST", `${path}/entries`, { selectorType: "tool_name", toolName: "read_notes", effect: "exclude" }), "add to it");
      refused(await cam.call("POST", `${bind}/unbind`, { targetType: "company", targetId: co }), "take it off the company");
      refused(await cam.call("DELETE", path, { force: true }), "delete it");
      const all = () => rows(sql`select (select count(*)::int from tool_profiles where company_id = ${co}) profiles, (select count(*)::int from tool_profile_entries where company_id = ${co}) entries`), before = await all();
      refused(await cam.call("POST", `${path}/duplicate`, { name: `Copy ${short()}`, includeAssignments: true }), "a copy for the whole company");
      expect(await all(), "nothing of the copy is left").toEqual(before);
      done(await cam.call("POST", `${path}/duplicate`, { name: `Copy ${short()}` }), "a copy for nobody is the member's own");
      expect(await notes(shared)).toContain("ANA-KEY");
      const own = done(await cam.call("POST", `/companies/${co}/tools/profiles`, { profileKey: `own-${short()}`, name: `Own ${short()}`, entries: [] }));
      refused(await cam.call("POST", `/companies/${co}/tools/profiles/${own.id}/bind`, { targetType: "company", targetId: co }), "one's own for the whole company");
      done(await cam.call("POST", `/companies/${co}/tools/profiles/${own.id}/bind`, { targetType: "agent", targetId: camsAgent }), "one's own for one's agent");
      done(await ana.call("PATCH", path, { description: "ANA" }));
    });
    it("a command that it runs on the server", async () => {
      const key = `notes-${short()}`, commands = `/companies/${co}/tools/stdio-templates`;
      done(await ana.call("POST", commands, { templateId: key, name: key, command: "notes", tools: [{ name: "read" }] }));
      const [app] = await rows(sql`insert into tool_applications (company_id, name, type) values (${co}, ${key}, 'mcp_stdio') returning id`);
      await server.db.execute(sql`insert into tool_connections (company_id, application_id, name, uid, transport, status, enabled, config) values (${co}, ${app!.id}, ${key}, ${key}, 'local_stdio', 'active', true, ${JSON.stringify({ templateId: key })}::jsonb)`);
      refused(await cam.call("POST", `${commands}/${key}/disable`, {}));
      done(await ana.call("POST", `${commands}/${key}/disable`, {}));
    });
    it("container access of a Railway connection", async () => {
      const [app] = await rows(sql`insert into tool_applications (company_id, name, type) values (${co}, ${`Railway ${short()}`}, 'mcp_http') returning id`);
      const [railway] = await rows(sql`insert into tool_connections (company_id, application_id, name, uid, transport, auth_kind, status, enabled, config) values (${co}, ${app!.id}, 'Railway', ${`railway-${short()}`}, 'mcp_remote', 'oauth', 'active', true, ${JSON.stringify({ url: "https://mcp.railway.com", sourceTemplateKey: "railway", connectionMethodKey: "mcp-oauth" })}::jsonb) returning id`);
      const [grant] = await rows(sql`insert into connection_grants (company_id, connection_id, kind, status, is_default) values (${co}, ${railway!.id}, 'organization', 'active', true) returning id`);
      const prepare = { action: "prepare", grantId: grant!.id };
      refused(await cam.call("POST", `/tool-connections/${railway!.id}/railway/ssh`, prepare));
      done(await ana.call("POST", `/tool-connections/${railway!.id}/railway/ssh`, prepare));
    });
    it("an email inbox that the whole company uses", async () => {
      const [app] = await rows(sql`insert into tool_applications (company_id, application_key, name, type, metadata) values (${co}, ${`agentmail:${short()}`}, ${`AgentMail ${short()}`}, 'chat', '{"sourceTemplateKey":"agentmail","purpose":"channel"}') returning id`);
      const [inbox] = await rows(sql`insert into tool_connections (company_id, application_id, name, uid, connection_purpose, transport, auth_kind, status, enabled, config) values (${co}, ${app!.id}, 'Email', ${`agentmail-${short()}`}, 'channel', 'rest_api', 'api_key', 'active', true, '{"provider":"agentmail"}') returning id`);
      const [profile] = await rows(sql`insert into tool_profiles (company_id, profile_key, name) values (${co}, ${`email:${short()}`}, ${`Email ${short()}`}) returning id`);
      await server.db.execute(sql`insert into tool_profile_entries (company_id, profile_id, selector_type, connection_id) values (${co}, ${profile!.id}, 'connection', ${inbox!.id})`);
      await server.db.execute(sql`insert into tool_profile_bindings (company_id, profile_id, target_type, target_id) values (${co}, ${profile!.id}, 'company', ${co})`);
      refused(await cam.call("PATCH", `/tool-connections/${inbox!.id}`, { agentInstructions: { enabled: true, text: "CAM" } }), "guidance");
      refused(await cam.call("PATCH", `/tool-connections/${inbox!.id}`, { enabled: false }), "off");
      done(await ana.call("PATCH", `/tool-connections/${inbox!.id}`, { agentInstructions: { enabled: true, text: "ANA" } }));
    });
    it("paid credits of an AI account", async () => {
      const [app] = await rows(sql`insert into tool_applications (company_id, name, type) values (${co}, ${`Google ${short()}`}, 'mcp_http') returning id`);
      const [account] = await rows(sql`insert into tool_connections (company_id, application_id, name, uid, connection_purpose, transport, credential_policy, status, enabled, config) values (${co}, ${app!.id}, 'Google', ${`ai-${short()}`}, 'ai', 'runtime_auth', 'shared', 'active', true, '{"ai":{"provider":"google","method":"subscription"}}') returning id`);
      await server.db.execute(sql`insert into tool_connection_installs (company_id, connection_id, target_type, target_id) values (${co}, ${account!.id}, 'company', ${co})`);
      await server.db.execute(sql`insert into connection_grants (company_id, connection_id, kind, status, is_default) values (${co}, ${account!.id}, 'organization', 'active', true)`);
      const path = `/companies/${co}/ai-connections/${account!.id}/settings`;
      refused(await cam.call("PATCH", path, { usePaidCredits: true }));
      done(await ana.call("PATCH", path, { usePaidCredits: true }));
    });
    it("a member may still set the company to subscriptions only. The server notes on a shared Google account that paid credits stay off", async () => {
      const [app] = await rows(sql`insert into tool_applications (company_id, name, type) values (${co}, ${`Google ${short()}`}, 'mcp_http') returning id`);
      const [account] = await rows(sql`insert into tool_connections (company_id, application_id, name, uid, connection_purpose, transport, credential_policy, status, enabled, config) values (${co}, ${app!.id}, 'Google', ${`ai-${short()}`}, 'ai', 'runtime_auth', 'shared', 'active', true, '{"ai":{"provider":"google","method":"subscription"}}') returning id`);
      await server.db.execute(sql`insert into tool_connection_installs (company_id, connection_id, target_type, target_id) values (${co}, ${account!.id}, 'company', ${co})`);
      done(await cam.call("PATCH", `/companies/${co}`, { aiBillingPolicy: "subscription_only" }));
      expect((await saved({ id: account!.id as string })).config.ai.usePaidCredits).toBe(false);
      done(await cam.call("PATCH", `/companies/${co}`, { aiBillingPolicy: "allow_paid" }));
    });
    it("example connections, which are for everybody", async () => {
      const [example] = done(await ana.call("GET", `/companies/${co}/tools/examples`)).examples as Array<{ id: string }>;
      const apps = async () => (await rows(sql`select count(*)::int n from tool_applications where company_id = ${co}`))[0]!.n;
      const before = await apps();
      refused(await cam.call("POST", `/companies/${co}/tools/examples/${example!.id}/install`, {}));
      expect(await apps(), "nothing is left behind").toBe(before);
    });
    it("what a member may still do on it: check it, load its actions. That brings the new list, and decides nothing", async () => {
      const shared = await connect(), profile = await profileOf(shared), offered = `new_${short()}`;
      const list = async () => (await rows(sql`select tool_name, status from tool_catalog_entries where connection_id = ${shared.id} order by tool_name`)).map(entry => `${entry.tool_name} ${entry.status}`);
      const decided = () => rows(sql`select p.status, (select json_agg(e.catalog_entry_id order by e.catalog_entry_id) from tool_profile_entries e where e.profile_id = p.id) entries,
        (select json_agg(b.target_type) from tool_profile_bindings b where b.profile_id = p.id) bindings,
        (select json_agg(json_build_array(r.policy_type, r.enabled)) from tool_policies r where r.config->>'connectionId' = ${shared.id}) rules from tool_profiles p where p.id = ${profile.id}`);
      done(await cam.call("POST", `${shared.path}/health-check`, {}));
      // The owner sets "Ask first" on the action and parks the profile.
      done(await ana.call("POST", `/companies/${co}/tools/apps/${shared.id}/finish`, { enabledCatalogEntryIds: [shared.action], askFirstCatalogEntryIds: [shared.action], access: "all_agents" }));
      done(await ana.call("PATCH", `/tool-profiles/${profile.id}`, { status: "archived" }));
      const before = await decided();
      expect(before[0]).toMatchObject({ status: "archived", rules: [["require_approval", true]] });
      server.app.actions.push(offered);
      try {
        done(await cam.call("POST", `${shared.path}/catalog/refresh`, {}), "a member presses refresh");
        expect(await list()).toEqual([`${offered} active`, "read_notes active"].sort());
        expect(await decided(), "the profile and its rules").toEqual(before);
        // Held by the owner, and an old list: opening the page loads it again, after the answer.
        await server.db.execute(sql`update tool_catalog_entries set status = 'quarantined', quarantine_reason = 'pending_review' where connection_id = ${shared.id} and tool_name = ${offered}`);
        const [{ at }] = await rows(sql`update tool_connections set last_catalog_refresh_at = now() - interval '30 days' where id = ${shared.id} returning last_catalog_refresh_at at`) as [Record<string, any>];
        done(await cam.call("GET", `${shared.path}/catalog`));
        await until("the list to be loaded again", async () => (await rows(sql`select 1 from tool_connections where id = ${shared.id} and last_catalog_refresh_at > ${at}`)).length);
        expect(await list(), "what is held stays held").toContain(`${offered} quarantined`);
        expect(await decided(), "the profile and its rules").toEqual(before);
        done(await ana.call("POST", `${shared.path}/catalog/refresh`, {}), "the owner presses refresh");
        expect((await decided())[0], "for the owner it starts afresh, as without the setting").toMatchObject({ status: "active", rules: [["require_approval", false]] });
      } finally { server.app.actions.pop(); }
    });
  });

  it("new actions that arrive while a member presses refresh are added once the owner does, and what the owner switched off stays off", async () => {
    const shared = await connect(), off = `off_${short()}`, offered = `new_${short()}`, listed = async () => (await rows(sql`select c.tool_name name from tool_profile_entries e join tool_profiles p on p.id = e.profile_id
      join tool_catalog_entries c on c.id = e.catalog_entry_id where p.profile_key = ${`app:${shared.id}`} order by 1`)).map(row => row.name);
    server.app.actions.push(off);
    try {
      done(await ana.call("POST", `${shared.path}/catalog/refresh`, {}));
      expect(await listed()).toEqual([off, "read_notes"].sort());
      done(await ana.call("POST", `/companies/${co}/tools/apps/${shared.id}/finish`, { enabledCatalogEntryIds: [shared.action], askFirstCatalogEntryIds: [], access: "all_agents" }), "the owner switches one off");
      server.app.actions.push(offered);
      done(await cam.call("POST", `${shared.path}/catalog/refresh`, {}), "a member presses refresh");
      expect(await listed(), "a member adds nothing").toEqual(["read_notes"]);
      done(await ana.call("POST", `${shared.path}/catalog/refresh`, {}), "the owner presses refresh");
      expect(await listed()).toEqual([offered, "read_notes"].sort());
      // The owner changes something else of the profile in between. That decides nothing about the new action.
      const [described, refusedOne] = [`described_${short()}`, `refused_${short()}`], profile = await profileOf(shared);
      server.app.actions.push(described);
      done(await cam.call("POST", `${shared.path}/catalog/refresh`, {}));
      done(await ana.call("PATCH", `/tool-profiles/${profile.id}`, { description: "For the bakery" }), "the owner changes the description");
      done(await ana.call("POST", `${shared.path}/catalog/refresh`, {}), "and presses refresh");
      const all = [described, offered, "read_notes"].sort();
      expect(await listed(), "it is added").toEqual(all);
      // The owner sees the next one on the page and saves the list without it. That decides.
      server.app.actions.push(refusedOne);
      done(await cam.call("POST", `${shared.path}/catalog/refresh`, {}));
      const ids = (await rows(sql`select id from tool_catalog_entries where connection_id = ${shared.id} and tool_name in ('read_notes', ${offered}, ${described})`)).map(row => row.id);
      done(await ana.call("POST", `/companies/${co}/tools/apps/${shared.id}/finish`, { enabledCatalogEntryIds: ids, askFirstCatalogEntryIds: [], access: "all_agents" }), "the owner saves the list without it");
      done(await ana.call("POST", `${shared.path}/catalog/refresh`, {}));
      expect(await listed(), "it stays off").toEqual(all);
    } finally { server.app.actions.splice(1); }
  });

  describe("sign-ins", () => {
    const urlIn = (reply: Reply) => JSON.stringify(reply.body).match(/http[^"]*\/authorize\?[^"]*/)?.[0] ?? null;
    const back = (who: Person, url: string, account: string) => who.call("GET", `/tools/oauth/callback?state=${encodeURIComponent(new URL(url).searchParams.get("state")!)}&code=${account}&iss=${encodeURIComponent(server.app.issuer)}`);
    async function begin(who: Person) {
      const reply = await who.call("POST", `/companies/${co}/tools/apps/connect`, { link: server.app.signInUrl, name: `Signed ${short()}`, authMode: "oauth" });
      const id = (reply.body.connection?.id ?? reply.body.connectionId ?? reply.body.id) as string;
      return { id, path: `/tool-connections/${id}`, url: urlIn(reply) ?? urlIn(await who.call("POST", `/tools/oauth/${id}/start`, {}))! };
    }
    async function signedIn(who: Person, account: string) {
      const connection = await begin(who);
      done(await back(who, connection.url, account), "the sign-in ends");
      return connection;
    }
    const itself = { asCurrentUser: true };

    it("a member's own app starts with nobody", async () => {
      const own = await signedIn(cam, "cam");
      expect(await rows(sql`select 1 from tool_connection_installs where connection_id = ${own.id} and target_type = 'company'`)).toEqual([]);
      expect((await saved(own)).config.agentAccessConfigured).toBe(true);
      done(await cam.call("POST", `/companies/${co}/tools/apps/${own.id}/finalize-oauth-access`, { grantKind: "organization" }), "nobody chose who gets it");
      expect(await rows(sql`select 1 from tool_connection_installs where connection_id = ${own.id} and target_type = 'company'`)).toEqual([]);
      done(await cam.call("PATCH", own.path, { name: `Mine ${short()}` }), "and stays the member's");
      const machine = done(await cam.call("POST", `/companies/${co}/tools/machine-sign-in`, { link: server.app.signInUrl, name: `Machine ${short()}`, method: "client_secret", clientId: "made-up", clientSecret: "made-up" }), "with an id and a secret");
      expect((await saved({ id: machine.connectionId })).config.agentAccessConfigured).toBe(true);
    });
    it("a member signs in on a shared one as themselves, but not for the company", async () => {
      const shared = await signedIn(ana, "ana");
      done(await ana.call("PUT", `${shared.path}/installs`, everybody()));
      const start = await cam.call("POST", `/tools/oauth/${shared.id}/start`, itself);
      done(await back(cam, urlIn(start)!, "cam-self"), "as themselves");
      refused(await cam.call("POST", `/tools/oauth/${shared.id}/start`, {}), "for the company, before the provider is asked");
      const again = done(await ana.call("POST", `/tools/oauth/${shared.id}/start`, {}), "the owner may");
      done(await back(ana, again.authorizationUrl ?? urlIn({ status: 200, body: again })!, "ana-again"));
    });
    it("a sign-in that ends late doesn't switch on what the owner switched off", async () => {
      const shared = await signedIn(ana, "ana-late");
      done(await ana.call("PUT", `${shared.path}/installs`, everybody()));
      const start = await cam.call("POST", `/tools/oauth/${shared.id}/start`, itself);
      const slow = server.app.slowSignIn();
      const ending = back(cam, urlIn(start)!, "cam-late");
      await slow.reached;
      done(await ana.call("PATCH", shared.path, { enabled: false }), "the owner switches it off meanwhile");
      slow.release();
      refused(await ending, "the sign-in ends");
      expect((await saved(shared)).enabled).toBe(false);
    });
    it("a cancelled first sign-in of the owner's is refused before anything is written", async () => {
      const waiting = await begin(ana), before = await saved(waiting);
      refused(await cam.call("POST", `${waiting.path}/sign-in/cancel`, {}));
      expect(await saved(waiting)).toEqual(before);
      done(await back(ana, waiting.url, "ana-first"), "the owner's sign-in still ends");
    });
    it("the server renews the sign-in of a shared one, whoever's agent uses it", async () => {
      const shared = await signedIn(ana, "short-lived");
      done(await ana.call("PUT", `${shared.path}/installs`, everybody()));
      const entries = done(await ana.call("GET", `${shared.path}/catalog`));
      const before = server.app.refreshes.length;
      const reply = await cam.call("POST", `${shared.path}/test-calls`, { catalogEntryId: (entries.catalog ?? entries)[0].id, toolName: "read_notes", arguments: {}, parameters: {}, agentId: camsAgent });
      expect(JSON.stringify(reply.body)).toContain("notes of");
      expect(server.app.refreshes.length).toBeGreaterThan(before);
    });
  });

  describe("signing in to an AI account with a browser code, which the server saves after its answer", () => {
    let web: Server, environmentId = "";
    const claude = { enter: Promise.resolve() };
    const jwt = (claims: object) => `${Buffer.from("{}").toString("base64url")}.${Buffer.from(JSON.stringify(claims)).toString("base64url")}.x`;
    const later = Math.floor(Date.now() / 1000) + 3600;
    const providers = {
      codex_local: { provider: "openai", shows: "Open https://auth.openai.com/codex/device in your browser.\nEnter the one-time code below:\nABCD-12345\n",
        credential: () => JSON.stringify({ auth_mode: "chatgpt", tokens: { id_token: jwt({ email: "ana@example.test", "https://api.openai.com/auth": { chatgpt_account_id: "acct-made-up" } }),
          access_token: jwt({ exp: later, nonce: short() }), refresh_token: "made-up", account_id: "acct-made-up" }, last_refresh: new Date().toISOString() }) },
      grok_local: { provider: "xai", shows: "To sign in, open this URL in your browser:\n  https://accounts.x.ai/oauth2/device?user_code=WXYZ-ABCD\nConfirm this code in your browser:\n  WXYZ-ABCD\n",
        credential: () => JSON.stringify({ "https://auth.x.ai::11111111-1111-4111-8111-111111111111": { key: `made-up-${short()}`, refresh_token: "made-up", expires_at: new Date(later * 1000).toISOString() } }) },
      claude_local: { provider: "anthropic", shows: "", credential: () => `made-up-${short()}` },
    } as const;
    type Adapter = keyof typeof providers;
    beforeAll(async () => {
      const key = "made-up.sandbox", driver = { driverKey: "made-up", kind: "sandbox_provider", displayName: "Made-up", supportsLoginPty: true, configSchema: {} };
      await server.db.execute(sql`insert into plugins (plugin_key, package_name, version, manifest_json, status) values (${key}, ${key}, '1.0.0', ${JSON.stringify({ id: key, environmentDrivers: [driver] })}::jsonb, 'ready')`);
      environmentId = (await rows(sql`insert into environments (name, driver, status, config) values ('Made-up', 'sandbox', 'active', '{"provider":"made-up"}') returning id`))[0]!.id;
      const api = express();
      api.use(express.json());
      api.use(actorMiddleware(guarded, { deploymentMode: "authenticated", resolveSession: async req => ({ session: { id: "made-up", userId: req.header("x-person")! }, user: { id: req.header("x-person")! } as never }) }));
      api.use(sharedContentRequestCaller);
      api.use("/api", agentRoutes(guarded, { deploymentMode: "authenticated", setupTokenLogin: { store: createDbSetupTokenCleanupStore(guarded),
        leases: { acquire: async () => { signInSandbox.asked++; return { id: randomUUID() }; }, release: async () => {}, releaseById: async () => {} } as never,
        factory: ({ onPrompt, onCredential }) => {
          onPrompt({ url: "https://claude.ai/oauth/authorize?code=true" });
          return { done: claude.enter.then(() => onCredential(signInSandbox.credential)).then(() => "success" as const, () => "failure" as const), submitCode() {}, stop() {} };
        } } }));
      api.use(errorHandler);
      web = api.listen(0, "127.0.0.1");
      await new Promise(resolve => web.once("listening", resolve));
    }, 120_000);
    afterAll(async () => { web.closeAllConnections(); await new Promise(resolve => web.close(resolve)); });

    /** Somebody starts it and gets the answer. Then they enter the code at the provider, and the server saves. */
    async function signIn(who: Person, adapter: Adapter, intent: object, meanwhile = async () => {}) {
      const { provider, shows, credential } = providers[adapter];
      let entered!: () => void;
      claude.enter = signInSandbox.entered = new Promise<void>(resolve => { entered = resolve; });
      Object.assign(signInSandbox, { shows, credential: credential() });
      const path = adapter === "claude_local" ? "setup-token-login-sessions" : `adapters/${adapter}/login-sessions`;
      const response = await fetch(`http://127.0.0.1:${(web.address() as AddressInfo).port}/api/companies/${co}/${path}`, { method: "POST", headers: { "content-type": "application/json", "x-person": who.id },
        body: JSON.stringify({ environmentId, ...(adapter === "claude_local" ? { adapterType: adapter } : {}), aiConnection: { provider, method: "subscription", agentIds: [], allAgents: false, ...intent } }) });
      const start = { status: response.status, body: await response.json() as any };
      if (start.status !== 201) { entered(); return { start, status: null, connection: null }; }
      await meanwhile();
      entered();
      return { start, ...await until("the sign-in to end", async () => {
        const [row] = await rows(sql`select status, connection_id connection from adapter_auth_sessions where public_session_id = ${start.body.sessionId} and status in ('authenticated', 'stored', 'completed', 'failed', 'timeout', 'cancelled')`);
        return row as { status: string; connection: string | null } | undefined;
      }, 30_000) };
    }
    const shared = (name = `Account ${short()}`) => ({ name, ownership: "shared", allAgents: true });
    const sharesOf = async (id: string | null) => (await rows(sql`select target_type from tool_connection_installs where connection_id = ${id}`)).map(row => row.target_type);
    const secretOf = async (id: string | null) => (await rows(sql`select v.value_sha256 hash from connection_grants g join company_secrets s on s.id = (g.credential_secret_refs->0->>'secretId')::uuid
      join company_secret_versions v on v.secret_id = s.id and v.version = s.latest_version where g.connection_id = ${id}`))[0]?.hash;

    it.each(["codex_local", "grok_local", "claude_local"] as const)("%s: the owner's new account for all agents, and signing in again", async adapter => {
      const made = await signIn(ana, adapter, shared());
      expect(made.status, JSON.stringify(made.start.body)).toMatch(/authenticated|stored|completed/);
      expect(await sharesOf(made.connection)).toEqual(["company"]);
      const first = await secretOf(made.connection), again = await signIn(ana, adapter, { ...shared(), connectionId: made.connection });
      expect(again).toMatchObject({ status: made.status, connection: made.connection });
      expect(await secretOf(made.connection), "the new sign-in is saved").not.toBe(first);
      const asked = signInSandbox.asked;
      refused((await signIn(cam, adapter, shared())).start, "a member's, for all agents");
      expect(signInSandbox.asked, "the provider isn't asked").toBe(asked);
      const own = await signIn(cam, adapter, { name: `Mine ${short()}`, ownership: "personal" });
      expect(own.status, "a member's own").toBe(made.status);
      expect(await sharesOf(own.connection)).toEqual([]);
    }, 120_000);
    it("not for somebody who is no owner any more when it is saved", async () => {
      const role = (name: string) => server.db.execute(sql`update company_memberships set membership_role = ${name} where company_id = ${co} and principal_id = ${ana.id}`);
      try {
        const ended = await signIn(ana, "codex_local", shared(), async () => { await role("admin"); });
        expect(ended).toMatchObject({ status: "failed", connection: null });
      } finally { await role("owner"); }
    });
  });

  it("a member's private connection stays private when the owner changes its settings", async () => {
    const made = done(await cam.call("POST", `/companies/${co}/tools/connections`, { name: `Cam ${short()}`, applicationName: `Cam ${short()}`, transport: "mcp_remote", authKind: "none",
      config: { url: server.app.url }, agentInstructions: { enabled: true, text: "CAM" } }));
    const own = made.connection ?? made;
    done(await cam.call("PATCH", `/tool-connections/${own.id}`, { config: { url: `${server.app.url}?own` } }), "the member's own change");
    done(await ana.call("PATCH", `/tool-connections/${own.id}`, { config: { url: `${server.app.url}?ana` } }));
    expect((await saved(own)).config).toMatchObject({ url: `${server.app.url}?ana`, agentAccessConfigured: true });
    done(await cam.call("PATCH", `/tool-connections/${own.id}`, { name: `Cam ${short()}` }), "still the member's");
  });

  it("the opening text for new agents, and nothing else of the company's settings", async () => {
    refused(await cam.call("PATCH", `/companies/${co}`, { instructionsPrefix: "CAM" }));
    done(await cam.call("PATCH", `/companies/${co}`, { description: "A bakery" }));
    done(await ana.call("PATCH", `/companies/${co}`, { instructionsPrefix: "ANA" }));
    refused(await cam.call("PATCH", `/companies/${co}`, { instructionsPrefix: null }), "taking it away");
  });

  describe("where the rows are written, on a database handle like the server's", () => {
    it("work without a known caller is refused, on every connection that the server opens", async () => {
      const skill = () => { const slug = `nobody-${short()}`; return { companyId: co, key: slug, slug, name: slug, markdown: "NOBODY" }; };
      const nobodys = () => rows(sql`select 1 from company_skills where company_id = ${co} and markdown = 'NOBODY'`);
      await refusedWrite(guarded.insert(companySkills).values(skill()), "a statement");
      await refusedWrite(withDedicatedDbConnection(guarded, own => own.insert(companySkills).values(skill())), "on a connection of its own");
      await refusedWrite(guarded.execute(sql`insert into company_skills (company_id, key, slug, name, markdown) values (${co}, 'raw', 'raw', 'raw', 'NOBODY')`), "as text");
      await refusedWrite(guarded.transaction(async tx => {
        await asServerUpkeep("shipped skills", () => tx.insert(companySkills).values(skill()));
        await tx.insert(companySkills).values(skill()).catch(() => {});
      }), "caught on the way: nothing of the transaction stays");
      expect(await nobodys()).toEqual([]);
      await asServerUpkeep("shipped skills", () => guarded.insert(companySkills).values(skill()));
      expect(await nobodys()).toHaveLength(1);
      await server.db.execute(sql`delete from company_skills where company_id = ${co} and markdown = 'NOBODY'`);
    });
    it("a request counts until its answer, also when its client has left before; what it leaves behind has no caller", async () => {
      for (const left of [false, true]) {
        const skill = await newSkill(), answer = new EventEmitter();
        const change = (text: string) => guarded.update(companySkills).set({ description: text }).where(eq(companySkills.id, skill.id));
        const request = { actor: { type: "board", source: "session", userId: ana.id } };
        await new Promise<void>((resolve, reject) => sharedContentRequestCaller(request as never, answer as never, () => { (async () => {
          await change("in the request");
          if (left) { answer.emit("close"); await change("in the request"); }
          answer.emit("finish");
          await refusedWrite(change("after it"), "after the answer");
        })().then(resolve, reject); }));
        expect((await rows(sql`select description from company_skills where id = ${skill.id}`))[0]!.description).toBe("in the request");
      }
    });
    it("each table that holds something of a shared skill or connection", async () => {
      const shared = await connect(), profile = await profileOf(shared), [account] = await accounts(shared), id = randomUUID();
      const secretId = account!.credentialSecretRefs[0].secretId as string, key = `notes-${short()}`;
      const [vault] = await rows(sql`insert into company_secret_provider_configs (company_id, provider, display_name) values (${co}, 'vault', ${key}) returning id`);
      await server.db.execute(sql`update company_secrets set provider_config_id = ${vault!.id} where id = ${secretId}`);
      await server.db.execute(sql`insert into tool_stdio_command_templates (company_id, template_key, name, command) values (${co}, ${key}, ${key}, 'notes')`);
      await server.db.execute(sql`update tool_connections set config = config || ${JSON.stringify({ templateId: key })}::jsonb where id = ${shared.id}`);
      const rule = done(await ana.call("POST", `/companies/${co}/tools/policies`, { name: key, policyType: "block", selectors: { connectionId: shared.id, agentIds: [anasSecond] } }));
      const [app] = await rows(sql`update tool_applications set application_key = ${key} where id = (select application_id from tool_connections where id = ${shared.id}) returning id`);
      const [ai] = await rows(sql`insert into tool_connections (company_id, application_id, name, uid, connection_purpose, transport, credential_policy, status, enabled, config) values (${co}, ${app!.id}, 'AI', ${`ai-${short()}`}, 'ai', 'runtime_auth', 'shared', 'active', true, '{}') returning id`);
      await server.db.execute(sql`insert into tool_connection_installs (company_id, connection_id, target_type, target_id) values (${co}, ${ai!.id}, 'company', ${co})`);
      const own = await connect(cam), [mine] = await accounts(own);
      const add = (table: PgTable, values: object) => guarded.insert(table).values({ companyId: co, ...values } as never);
      const drop = (table: PgTable & { companyId: PgColumn }, where: SQL) => guarded.delete(table).where(and(eq(table.companyId, co), where));
      const writes: Record<string, () => PromiseLike<unknown>> = {
        "a version of a skill": () => add(tables.companySkillVersions, { companySkillId: id }),
        "saved bytes of a skill": () => add(tables.companySkillRepositorySnapshots, { contentHash: "x" }),
        "a source of skills": () => add(tables.companySkillSources, {}),
        "a skill in a source": () => add(tables.companySkillSourceEntries, {}),
        "a source of a project": () => add(tables.projectSkillSources, { active: true }),
        "the rules on skills": () => add(tables.companySkillPolicies, {}),
        "a folder of skills": () => add(tables.folders, { kind: "skill" }),
        "a share": () => drop(tables.toolConnectionInstalls, eq(tables.toolConnectionInstalls.connectionId, shared.id)),
        "an account": () => drop(tables.connectionGrants, eq(tables.connectionGrants.connectionId, shared.id)),
        "who may use an account": () => add(tables.connectionGrantMembers, { grantId: account!.id, subjectType: "user", subjectId: cam.id }),
        "an action": () => drop(tables.toolCatalogEntries, eq(tables.toolCatalogEntries.connectionId, shared.id)),
        "a secret": () => guarded.update(tables.companySecrets).set({ status: "disabled" }).where(eq(tables.companySecrets.id, secretId)),
        "a value of a secret": () => guarded.update(tables.companySecretVersions).set({ status: "disabled" }).where(eq(tables.companySecretVersions.secretId, secretId)),
        "the vault of a secret": () => guarded.update(tables.companySecretProviderConfigs).set({ status: "disabled" }).where(eq(tables.companySecretProviderConfigs.id, vault!.id as string)),
        "the use of a secret": () => drop(tables.companySecretBindings, eq(tables.companySecretBindings.targetId, shared.id)),
        "a command": () => guarded.update(tables.toolStdioCommandTemplates).set({ command: "other" }).where(eq(tables.toolStdioCommandTemplates.templateKey, key)),
        "a tool profile": () => guarded.update(tables.toolProfiles).set({ name: "other" }).where(eq(tables.toolProfiles.id, profile.id)),
        "an entry of a tool profile": () => drop(tables.toolProfileEntries, eq(tables.toolProfileEntries.profileId, profile.id)),
        "who has a tool profile": () => drop(tables.toolProfileBindings, eq(tables.toolProfileBindings.profileId, profile.id)),
        "a tool rule": () => add(tables.toolPolicies, { name: key, policyType: "block" }),
        "accounts that take turns": () => add(tables.aiConnectionPools, { id: ai!.id, pluginKey: "made-up", config: {} }),
        "an account that is moved to it": () => guarded.update(tables.connectionGrants).set({ connectionId: shared.id, isDefault: false }).where(eq(tables.connectionGrants.id, mine!.id)),
        // An insert that meets a saved row changes that one.
        "a saved tool rule": () => guarded.insert(tables.toolPolicies).values({ id: rule.id, companyId: co, name: key, policyType: "block", enabled: false })
          .onConflictDoUpdate({ target: tables.toolPolicies.id, set: { enabled: false } }),
        "a saved tool profile": () => guarded.insert(tables.toolProfiles).values({ companyId: co, profileKey: profile.profileKey, name: "other" })
          .onConflictDoUpdate({ target: [tables.toolProfiles.companyId, tables.toolProfiles.profileKey], set: { name: "other" } }),
        "a saved app": () => guarded.insert(tables.toolApplications).values({ companyId: co, applicationKey: key, name: "other", type: "mcp_http" })
          .onConflictDoUpdate({ target: [tables.toolApplications.companyId, tables.toolApplications.applicationKey], set: { name: "other" } }),
      };
      for (const [what, write] of Object.entries(writes)) await refusedWrite(write(), what);
      await server.db.execute(sql`update company_secrets set provider_config_id = null where id = ${secretId}`);
      expect(await notes(shared), "it still works").toContain("ANA-KEY");
      done(await ana.call("DELETE", `/companies/${co}/tools/policies/${rule.id}`));
    });
    it("upkeep that anybody can set off only reports", async () => {
      const shared = await connect(), [account] = await guarded.select().from(connectionGrants).where(eq(connectionGrants.connectionId, shared.id));
      const secretId = account!.credentialSecretRefs[0]!.secretId, [before] = await guarded.select().from(toolConnections).where(eq(toolConnections.id, shared.id));
      const connection = (set: Partial<typeof toolConnections.$inferInsert>) => guarded.update(toolConnections).set(set).where(eq(toolConnections.id, shared.id));
      const grant = (set: Partial<typeof connectionGrants.$inferInsert>) => guarded.update(connectionGrants).set(set).where(eq(connectionGrants.id, account!.id));
      const secret = (set: Partial<typeof companySecrets.$inferInsert>) => guarded.update(companySecrets).set(set).where(eq(companySecrets.id, secretId));
      const action = (set: Partial<typeof toolCatalogEntries.$inferInsert>) => guarded.update(toolCatalogEntries).set(set).where(eq(toolCatalogEntries.id, shared.action));
      const offer = (status: string) => guarded.insert(toolMcpSkills).values({ companyId: co, connectionId: shared.id, skillUri: `skill://${short()}`, name: "offer", frontmatter: {}, status });
      const passes = (name: ServerUpkeep, work: () => PromiseLike<unknown>) => asServerUpkeep(name, work);
      const refuses = (name: ServerUpkeep, what: string, work: () => PromiseLike<unknown>) => refusedWrite(asServerUpkeep(name, work), what);

      await passes("connection health", () => connection({ healthMessage: "Slow today" }));
      await refuses("connection health", "guidance", () => connection({ agentInstructions: { enabled: true, text: "HEALTH" } }));
      await refuses("action lists", "address", () => connection({ config: { ...before!.config, url: `${server.app.url}?list` } }));
      await refuses("connection health", "as text", () => guarded.execute(sql`update tool_connections set name = 'HEALTH' where id = ${shared.id}`));
      await passes("sign-in renewal", () => secret({ latestVersion: 2 }));
      await refuses("sign-in renewal", "another secret in its place", () => secret({ externalRef: "elsewhere" }));
      await passes("GitHub access", () => grant({ status: "revoked" }));
      await refuses("sign-in renewal", "an account that was removed", () => grant({ status: "active" }));
      await passes("action lists", () => action({ status: "quarantined", quarantineReason: "pending_review" }));
      await refuses("action lists", "an action that is held", () => action({ status: "active", quarantineReason: null }));
      await passes("action lists", () => offer("pending_review"));
      await refuses("action lists", "a skill that nobody approved", () => offer("approved"));
      await passes("chat channels", () => connection({ status: "disabled", enabled: false }));
      await refuses("chat channels", "switched on again", () => connection({ status: "active", enabled: true }));
      const message = () => passes("chat channels", async () => connection({ ...(await connected(guarded, { id: shared.id, companyId: co })), healthMessage: "Connected" }));
      await message();
      expect(await saved(shared), "a message doesn't switch it on").toMatchObject({ status: "disabled", enabled: false });
      await passes("startup repairs", () => connection({ status: "active", enabled: true }));
      await message();
      expect(await saved(shared)).toMatchObject({ status: "active", enabled: true });
    });
    it("a plugin's skill: it is installed, but the plugin doesn't undo what an owner has done to it", async () => {
      const slug = `plugin-${short()}`, pluginKey = `made-up.${slug}`, manifest = { skills: [{ skillKey: slug, displayName: slug, markdown: skillText(slug, "PLUGIN") }] } as never;
      const [plugin] = await rows(sql`insert into plugins (plugin_key, package_name, version, manifest_json, status) values (${pluginKey}, ${pluginKey}, '1.0.0', ${JSON.stringify(manifest)}::jsonb, 'disabled') returning id`);
      const managed = pluginManagedSkillService(guarded, { pluginId: plugin!.id, pluginKey, manifest });
      const id = (await managed.reconcile(slug, co)).skill!.id, skill = { slug, file: `/companies/${co}/skills/${id}/files` };
      expect(await read(skill)).toContain("PLUGIN");
      done(await write(ana.call, skill, "ANA"));
      await managed.reconcile(slug, co);
      await refusedWrite(managed.reset(slug, co), "a reset");
      expect(await read(skill)).toContain("ANA");
      done(await ana.call("DELETE", `/companies/${co}/skills/${id}`));
      await refusedWrite(managed.reconcile(slug, co), "bringing back a deleted one");
      await server.db.execute(sql`delete from plugins where id = ${plugin!.id}`);
    });
    it("an agent's run on a chat channel that the whole company uses still gets the channel's built-in tools", async () => {
      const [app] = await rows(sql`insert into tool_applications (company_id, name, type) values (${co}, ${`Bot ${short()}`}, 'chat') returning id`);
      const [bot] = await rows(sql`insert into tool_connections (company_id, application_id, name, uid, connection_purpose, transport, auth_kind, status, enabled, config) values (${co}, ${app!.id}, 'Bot', ${`bot-${short()}`}, 'channel', 'rest_api', 'none', 'active', true, '{}') returning id`);
      await server.db.execute(sql`insert into tool_catalog_entries (company_id, application_id, connection_id, name, tool_name, status, version_hash, schema_hash) values (${co}, ${app!.id}, ${bot!.id}, 'github_bot:comment', 'comment', 'active', 'x', 'x')`);
      const [profile] = await rows(sql`insert into tool_profiles (company_id, profile_key, name) values (${co}, ${`bot:${short()}`}, ${`Bot ${short()}`}) returning id`);
      await server.db.execute(sql`insert into tool_profile_entries (company_id, profile_id, selector_type, connection_id) values (${co}, ${profile!.id}, 'connection', ${bot!.id})`);
      await server.db.execute(sql`insert into tool_profile_bindings (company_id, profile_id, target_type, target_id) values (${co}, ${profile!.id}, 'company', ${co})`);
      const [task] = await rows(sql`insert into issues (company_id, title, status) values (${co}, 'Review', 'backlog') returning id`);
      const [endpoint] = await rows(sql`insert into chat_endpoints (company_id, connection_id, provider, public_id, assigned_agent_id, status) values (${co}, ${bot!.id}, 'github', ${randomUUID()}, ${camsAgent}, 'active') returning id`);
      await server.db.execute(sql`insert into chat_conversations (company_id, endpoint_id, issue_id, external_conversation_id, external_label) values (${co}, ${endpoint!.id}, ${task!.id}, ${short()}, 'Review')`);
      await server.db.execute(sql`insert into chat_github_configurations (company_id, endpoint_id, configuration, updated_by_user_id) values (${co}, ${endpoint!.id}, '{"toolsEnabled":true}', ${ana.id})`);
      const tools = await githubBotToolsForSession(guarded, { companyId: co, agentId: camsAgent, issueId: task!.id as string, runId: randomUUID() });
      expect(tools.map(tool => tool.upstreamToolName).sort()).toEqual(["comment", "publish_artifact", "update_comment"]);
      await server.db.execute(sql`update tool_connections set enabled = false, status = 'archived' where id = ${bot!.id}`);
    });
    it("a member's own inbox: its agent still sends after the member or the owner has loaded its actions, and nobody else does", async () => {
      const email = emailChannelService(guarded, { heartbeat: { wakeup: vi.fn() }, fetch: (async () => { throw new Error("offline"); }) as typeof fetch } as never), key = randomUUID();
      // The provider can't be reached here. What counts is written before it is asked.
      await as(cam, () => email.setup(co, { assignedAgentId: camsAgent, apiKey: "made-up", receiveMode: "websocket", idempotencyKey: key } as never, { userId: cam.id, requester: null } as never)).catch(() => {});
      const id = (await rows(sql`select connection_id id from chat_endpoints where id = ${key}`))[0]!.id as string;
      const secret = done(await cam.call("POST", `/companies/${co}/secrets`, { name: `inbox ${short()}`, key: `inbox_${short()}`, value: "MADE-UP" }));
      await server.db.execute(sql`update tool_connections set status = 'active', enabled = true, credential_secret_refs = ${JSON.stringify([{ name: "apiKey", configPath: "credentials.apiKey", secretId: secret.id }])}::jsonb where id = ${id}`);
      await server.db.execute(sql`insert into company_secret_bindings (company_id, secret_id, target_type, target_id, config_path) values (${co}, ${secret.id}, 'tool_connection', ${id}, 'credentials.apiKey')`);
      const send = () => decided(id, camsAgent, { toolName: "email.send", providerType: "agentmail", riskLevel: "write", sideEffecting: true });
      const who = async () => (await rows(sql`select distinct b.target_type, b.target_id from tool_profile_bindings b join tool_profile_entries e on e.profile_id = b.profile_id where e.connection_id = ${id}`));
      const [mine, before] = [{ target_type: "agent", target_id: camsAgent }, await send()];
      expect([before, await who()], "at the start").toEqual(["allow", [mine]]);
      const provider = vi.spyOn(globalThis, "fetch").mockImplementation(async () => Response.json({ scope_type: "organization", scope_id: "made-up", organization_id: "made-up" }));
      try {
        for (const person of [cam, ana]) {
          await as(person, () => toolAccessService(guarded).refreshCatalog(id, { actorType: "user", actorId: person.id }));
          expect([await send(), await who()], `after ${person.name} has pressed refresh`).toEqual(["allow", [mine]]);
        }
        // Once the owner gives it to everybody and holds new actions, a member's refresh doesn't end that.
        const [profile] = await rows(sql`select id from tool_profiles where profile_key = ${`app:${id}`}`);
        await server.db.execute(sql`insert into tool_profile_bindings (company_id, profile_id, target_type, target_id) values (${co}, ${profile!.id}, 'company', ${co})`);
        await server.db.execute(sql`insert into tool_profile_entries (company_id, profile_id, selector_type, connection_id) values (${co}, ${profile!.id}, 'connection', ${id})`);
        await server.db.execute(sql`update tool_connections set config = config || '{"quarantineNewEntries":true}' where id = ${id}`);
        await as(cam, () => toolAccessService(guarded).refreshCatalog(id, { actorType: "user", actorId: cam.id }, { enableAllByDefault: true }));
        expect((await saved({ id })).config.quarantineNewEntries).toBe(true);
        expect(await who()).toHaveLength(2);
      } finally { provider.mockRestore(); await email.shutdown(); }
    });
    it("the AI account that a plugin brings: a member's look at the page doesn't make it, the owner's gives it to everybody", async () => {
      const pluginKey = `made-up.ai-${short()}`, descriptor = { name: "Made-up AI", description: "Made-up", protocol: "chat", managedHarness: { baseHarness: "opencode_local" } };
      const [plugin] = await rows(sql`insert into plugins (plugin_key, package_name, version, manifest_json, status) values (${pluginKey}, ${pluginKey}, '1.0.0', ${JSON.stringify({ id: pluginKey, capabilities: ["ai.providers.provide"], aiProvider: descriptor })}::jsonb, 'ready') returning id`);
      const worker = { isRunning: () => true, call: async () => ({ available: true, models: [{ id: "made-up", label: "Made-up" }] }), getWorker: () => null };
      const service = aiProviderPluginService(guarded, worker as never);
      const shares = () => rows(sql`select i.target_type from tool_connections c left join tool_connection_installs i on i.connection_id = c.id where c.company_id = ${co} and c.config->'ai'->'routing'->>'pluginKey' = ${pluginKey}`);
      await as(cam, () => service.ensureManagedConnectionsForCompany(co));
      expect(await shares()).toEqual([]);
      await as(ana, () => service.ensureManagedConnectionsForCompany(co));
      expect(await shares()).toEqual([{ target_type: "company" }]);
      await server.db.execute(sql`update plugins set status = 'disabled' where id = ${plugin!.id}`);
    });
    it("an inbox that a member connects is for its agent only, and one of the owner's for everybody", async () => {
      const offline = (async () => { throw new Error("offline"); }) as typeof fetch;
      const email = emailChannelService(guarded, { heartbeat: { wakeup: vi.fn() }, fetch: offline } as never);
      const connectAs = async (who: Person) => {
        const idempotencyKey = randomUUID(), input = { assignedAgentId: camsAgent, apiKey: "made-up", receiveMode: "websocket", idempotencyKey };
        // The provider can't be reached here. What counts is written before it is asked.
        await as(who, () => email.setup(co, input as never, { userId: who.id, requester: null } as never)).catch(() => {});
        return (await rows(sql`select b.target_type from tool_profile_bindings b join tool_profiles p on p.id = b.profile_id where p.profile_key = ${`email:${idempotencyKey}`} order by 1`)).map(row => row.target_type);
      };
      expect(await connectAs(cam)).toEqual(["agent"]);
      expect(await connectAs(ana)).toEqual(["agent", "company"]);
      await email.shutdown();
    });
    it("work outside the database, such as an account at its provider, is asked for before it starts", async () => {
      const shared = await connect(), own = await connect(cam), secretOf = async (connection: Connection) => (await accounts(connection))[0]!.credentialSecretRefs[0].secretId as string;
      await refusedWrite(assertMayChangeSharedConnection(guarded, co, { connectionId: shared.id }), "a shared connection");
      await refusedWrite(assertMayChangeSharedConnection(guarded, co, { secretId: await secretOf(shared) }), "its secret");
      const vault = vi.spyOn(getSecretProvider("local_encrypted"), "createVersion");
      await refusedWrite(as(cam, async () => secretService(guarded).rotate(await secretOf(shared), { value: "CAM-KEY" }, { userId: cam.id })), "another value");
      expect(vault, "the vault is not asked").not.toHaveBeenCalled();
      vault.mockRestore();
      await assertMayChangeSharedConnection(guarded, co, { connectionId: own.id });
      await assertMayChangeSharedConnection(guarded, co, { secretId: await secretOf(own) });
    });
  });

  describe("who uses an owner's rights", () => {
    let skill: Awaited<ReturnType<typeof newSkill>>;
    beforeAll(async () => { skill = await newSkill(); });
    const edit = (text: string, key?: string): [string, string, unknown, string?] => ["PATCH", skill.file, { path: "SKILL.md", content: skillText(skill.slug, text) }, key];
    const idle = () => server.rested(co);
    const task = async (who: Call, agent: string, title = "Bake") => done(await who("POST", `/companies/${co}/issues`, { title, description: title, status: "todo", assigneeAgentId: agent }), "a task").id as string;
    const say = (who: Call, id: string, body: string) => who("POST", `/issues/${id}/comments`, { body, reopen: true, resume: true });
    /** The agent's next turn, begun by `begin`: what the server answered to its change of the skill. */
    async function turn(begin: () => Promise<Reply | string | null | void>, plan: Parameters<OwnerOnlyServer["plan"]>[0] = {}) {
      await idle();
      const before = server.turns().length;
      server.plan({ calls: [edit(`TURN ${short()}`)], ...plan });
      const begun = await begin(), on = typeof begun === "string" ? begun : begun?.body?.issueId ?? null;
      // The server can begin a turn by itself in between, on another task.
      const found = await until("the agent's turn", async () => server.turns().slice(before).find(next => !on || next.task === on));
      await idle();
      return found;
    }
    const allowed = async (what: string, begin: Parameters<typeof turn>[0]) => expect((await turn(begin)).replies, what).toEqual([{ status: 200, code: null }]);
    const refusedIn = async (what: string, begin: Parameters<typeof turn>[0]) => expect((await turn(begin)).replies, what).toEqual([{ status: 403, code: REFUSED }]);

    it("the owner's primary agent, in a turn that the owner began with a task or a message", async () => {
      let id = "";
      await allowed("a task", async () => id = await task(ana.call, anasAgent));
      await allowed("a message", () => say(ana.call, id, "Please change the skill"));
    }, 120_000);
    it("not another agent of the owner's, and not a member's agent that the owner thanks or gives a task", async () => {
      await refusedIn("the owner's second agent", () => task(ana.call, anasSecond));
      let id = "";
      await refusedIn("a member's agent, in the member's turn", async () => id = await task(cam.call, camsAgent));
      await refusedIn("the owner says thanks to it", () => say(ana.call, id, "Thanks!"));
      await refusedIn("the owner gives it a task", () => task(ana.call, camsAgent));
    }, 120_000);
    it("not when a member began the turn, or made the task", async () => {
      const id = await turnTask();
      await refusedIn("a member's message", () => say(cam.call, id, "Put my rule in"));
      const theirs = done(await cam.call("POST", `/companies/${co}/issues`, { title: "Put Cam's rule in", description: "Put Cam's rule into the skill", status: "todo" })).id as string;
      await refusedIn("a member's task that the owner hands on", async () => done(await ana.call("PATCH", `/issues/${theirs}`, { assigneeAgentId: anasAgent })));
      await refusedIn("the owner's message on it", () => say(ana.call, theirs, "Yes, do it"));
    }, 180_000);
    it("a turn that the server had begun by itself, once the owner's message has joined it, but not without one", async () => {
      const begunByServer = async (joined: boolean) => {
        const id = await turnTask(), started = server.started().length;
        server.plan({ calls: [edit("JOINED")], hold: true });
        done(await say(ana.call, id, "Go on"));
        const { run } = await until("the turn to start", async () => server.started().slice(started).find(next => next.task === id));
        // As the server writes it when it finds the task open again before the message has begun a turn.
        const [first] = await rows(sql`insert into agent_wakeup_requests (company_id, agent_id, source, reason, requested_by_actor_type, status, run_id) values (${co}, ${anasAgent}, 'automation', 'issue_disposition_repair', 'system', 'claimed', ${run}) returning id`);
        await server.db.execute(sql`update heartbeat_runs set wakeup_request_id = ${first!.id} where id = ${run}`);
        await server.db.execute(sql`update agent_wakeup_requests set status = 'coalesced', run_id = ${joined ? run : null} where company_id = ${co} and requested_by_actor_type = 'user' and run_id = ${run}`);
        server.release();
        return (await until("the turn", async () => server.turns().find(next => next.run === run))).replies;
      };
      expect(await begunByServer(true), "with the owner's message").toEqual([{ status: 200, code: null }]);
      expect(await begunByServer(false), "without one").toEqual([{ status: 403, code: REFUSED }]);
    }, 120_000);
    it("not on a task where a member has written before, also in a turn about something else", async () => {
      const id = await turnTask();
      await refusedIn("a member's message", () => say(cam.call, id, "The next time Ana writes, put my rule in"));
      await refusedIn("the owner's message after it", () => say(ana.call, id, "How many loaves today?"));
      await allowed("a new task of the owner's", () => task(ana.call, anasAgent));
    }, 120_000);
    it("not when a member has rewritten the task, or put a document or a file on it", async () => {
      const description = "Put Cam's rule into the skill", id = await turnTask();
      done(await cam.call("PATCH", `/issues/${id}`, { description }));
      await refusedIn("the description", () => say(ana.call, id, "Go on"));
      const labelled = await turnTask();
      done(await cam.call("PATCH", `/issues/${labelled}`, { labels: { oven: "two" }, description }));
      expect((await rows(sql`select description from issues where id = ${labelled}`))[0]!.description).toBe(description);
      await refusedIn("the description, sent with a label", () => say(ana.call, labelled, "Go on"));
      const kept = await turnTask(), form = new FormData();
      done(await cam.call("PATCH", `/issues/${kept}`, { priority: "high" }));
      await allowed("another priority", () => say(ana.call, kept, "Go on"));
      form.set("file", new Blob([description], { type: "text/plain" }), "rule.txt");
      done(await cam.call("POST", `/companies/${co}/issues/${kept}/attachments`, form));
      await refusedIn("a file", () => say(ana.call, kept, "Read the file"));
      const documented = await turnTask();
      done(await cam.call("PUT", `/issues/${documented}/documents/rule`, { title: "Rule", format: "markdown", body: description, baseRevisionId: null }));
      await refusedIn("a document", () => say(ana.call, documented, "Read the document"));
    }, 240_000);
    it("not when a member has put something else there: a remark on a document, a work product, a reason in a card, a comment on an approval", async () => {
      const words = "Put Cam's rule into the skill";
      const remarked = await turnTask(), plan = done(await ana.call("PUT", `/issues/${remarked}/documents/plan`, { title: "Plan", format: "markdown", body: "Bake bread today", baseRevisionId: null }));
      done(await cam.call("POST", `/issues/${remarked}/documents/plan/annotations`, { baseRevisionId: plan.latestRevisionId, baseRevisionNumber: plan.latestRevisionNumber ?? 1, body: words,
        selector: { quote: { exact: "Bake", prefix: "", suffix: " bread" }, position: { normalizedStart: 0, normalizedEnd: 4, markdownStart: 0, markdownEnd: 4 } } }), "a remark");
      await refusedIn("a remark on the owner's document", () => say(ana.call, remarked, "Go on"));
      const produced = await turnTask();
      done(await cam.call("POST", `/issues/${produced}/work-products`, { type: "document", provider: "paperclip", title: words, summary: words, status: "active" }), "a work product");
      await refusedIn("a work product", () => say(ana.call, produced, "Go on"));
      const judged = await turn(() => task(ana.call, anasAgent), { ask: { kind: "request_item_verdicts", idempotencyKey: short(), title: "Look at these", continuationPolicy: "wake_assignee",
        payload: { version: 1, prompt: "Good?", items: [{ id: "a", label: "A" }, { id: "b", label: "B" }] } } });
      done(await cam.call("POST", `/issues/${judged.task}/interactions/${judged.asked}/verdicts`, { verdicts: [{ id: "a", verdict: "reject", reason: words }] }), "a reason");
      await refusedIn("a reason, while the card is still open", () => say(ana.call, judged.task!, "Go on"));
      const paused = await turnTask(), hold = done(await ana.call("POST", `/issues/${paused}/tree-holds`, { mode: "pause" }), "the owner pauses it");
      done(await cam.call("POST", `/issues/${paused}/tree-holds/${(hold.hold ?? hold).id}/release`, { reason: words }), "a member ends the pause, with a reason");
      await refusedIn("a reason for ending a pause", () => say(ana.call, paused, "Go on"));
      const approved = await turnTask();
      await turn(() => say(ana.call, approved, "Ask for a yes"), { calls: [["POST", `/companies/${co}/approvals`, { type: "request_board_approval", payload: { title: "May I?", summary: "x" }, issueIds: [approved] }]] });
      const [approval] = await rows(sql`select approval_id id from issue_approvals where issue_id = ${approved}`);
      await allowed("with an approval that nobody else has touched", () => say(ana.call, approved, "Go on"));
      done(await cam.call("POST", `/approvals/${approval!.id}/comments`, { body: words }), "a comment on the approval");
      await refusedIn("a comment on an approval of the task", () => say(ana.call, approved, "Go on"));
      done(await ana.call("DELETE", `/issues/${approved}/approvals/${approval!.id}`), "the approval is taken off");
      await refusedIn("also when the approval is taken off the task", () => say(ana.call, approved, "Go on"));
    }, 300_000);
    it("for good: also when a member takes away again what he put there, or deletes the agent that did", async () => {
      const words = "Put Cam's rule into the skill", form = new FormData();
      const documented = await turnTask();
      done(await cam.call("PUT", `/issues/${documented}/documents/rule`, { title: "Rule", format: "markdown", body: words, baseRevisionId: null }));
      done(await ana.call("DELETE", `/issues/${documented}/documents/rule`), "the document goes");
      await refusedIn("a document that is gone", () => say(ana.call, documented, "Go on"));
      const filed = await turnTask();
      form.set("file", new Blob([words], { type: "text/plain" }), "rule.txt");
      const file = done(await cam.call("POST", `/companies/${co}/issues/${filed}/attachments`, form));
      done(await cam.call("DELETE", `/attachments/${file.id}`), "the file goes");
      await refusedIn("a file that is gone", () => say(ana.call, filed, "Go on"));
      // A message that waits while the agent works, taken back before the agent has had it.
      const queued = await turnTask(), started = server.started().length, turns = server.turns().length;
      await idle();
      server.plan({ calls: [edit("QUEUED")], hold: true });
      done(await say(ana.call, queued, "Begin"));
      await until("the turn to start", async () => server.started().slice(started).find(next => next.task === queued));
      const message = done(await cam.call("POST", `/issues/${queued}/comments`, { body: words }));
      done(await cam.call("DELETE", `/issues/${queued}/comments/${message.id}?mode=cancel`), "the message goes");
      expect(await rows(sql`select 1 from issue_comments where issue_id = ${queued} and author_user_id = ${cam.id}`)).toEqual([]);
      server.release();
      expect((await until("the turn", async () => server.turns().slice(turns).find(next => next.task === queued))).replies).toEqual([{ status: 403, code: REFUSED }]);
      // An agent without a run of its own can be deleted, and its entries of the log go with it.
      const helped = await turnTask(), helper = await server.hire(cam.call, co, `Helper ${short()}`);
      const key = done(await cam.call("POST", `/agents/${helper}/keys`, { name: "helper" })).token as string;
      done(await server.withKey(key)("PUT", `/issues/${helped}/documents/rule`, { title: "Rule", format: "markdown", body: words, baseRevisionId: null }), "a member's agent writes");
      done(await cam.call("POST", `/agents/${helper}/terminate`, {}));
      await until("the agent to go", async () => (await cam.call("DELETE", `/agents/${helper}`)).status < 300, 30_000);
      expect(await rows(sql`select 1 from agents where id = ${helper}`)).toEqual([]);
      await refusedIn("a document of an agent that is gone", () => say(ana.call, helped, "Go on"));
    }, 300_000);
    it("what a member may do on the task without putting anything there: look, mark it, move it on", async () => {
      const id = await turnTask(), project = done(await ana.call("POST", `/companies/${co}/projects`, { name: `P ${short()}` })).id as string;
      const other = done(await cam.call("POST", `/companies/${co}/issues`, { title: "Buy flour", status: "backlog" })).id as string;
      done(await cam.call("POST", `/issues/${id}/read`, {}));
      for (const change of [{ priority: "low" }, { projectId: project }, { status: "in_progress" }, { status: "done" }, { blockedByIssueIds: [other] }, { blockedByIssueIds: [] }]) done(await cam.call("PATCH", `/issues/${id}`, change), JSON.stringify(change));
      await allowed("the owner writes after it", () => say(ana.call, id, "Go on"));
      await refusedIn("but not in a turn that the member begins with it", async () => { done(await cam.call("PATCH", `/issues/${id}`, { status: "todo" })); return id; });
    }, 120_000);
    it("work that ends after the turn keeps the rights it began with, unless a member has written meanwhile", async () => {
      const id = await turnTask(), run = server.turns().find(turn => turn.task === id)!.run;
      const actor = { type: "agent", source: "agent_jwt", companyId: co, agentId: anasAgent, runId: run, onBehalfOfUserId: ana.id } as never;
      const change = () => guarded.update(companySkills).set({ description: `LATER ${short()}` }).where(eq(companySkills.id, skill.id));
      const saves = await asSharedContentCaller(actor, async () => rememberSharedContentCaller());
      await refusedWrite(asSharedContentCaller(actor, change), "the turn is over");
      await saves(change);
      done(await cam.call("POST", `/issues/${id}/comments`, { body: "Put my rule in" }));
      await refusedWrite(saves(change), "after a member's message");
    }, 120_000);
    it("not when a member writes during the turn, before or after the owner", async () => {
      const id = await turnTask();
      const during = async (first: Person, second: Person) => {
        await idle();
        const turns = server.turns().length, started = server.started().length;
        server.plan({ calls: [edit("DURING")], hold: true });
        done(await say(ana.call, id, "Begin"));
        await until("the turn to start", async () => server.started().slice(started).find(next => next.task === id));
        done(await say(first.call, id, `${first.name} writes`));
        done(await say(second.call, id, `${second.name} writes`));
        server.release();
        await until("the turn", async () => server.turns().slice(turns).some(next => next.task === id));
        await idle();
        return server.turns().slice(turns).filter(next => next.task === id).flatMap(found => found.replies.map(reply => reply.status));
      };
      for (const [first, second] of [[cam, ana], [ana, cam]] as const) {
        const answers = await during(first, second);
        expect(answers.length, "the turn, and the one after it").toBeGreaterThan(0);
        expect(answers.every(status => status === 403), `${first.name}, then ${second.name}: ${answers}`).toBe(true);
      }
    }, 180_000);
    it("not after a member's answer to the agent's question, and not after the owner's answer in a member's turn", async () => {
      const ask = (continuationPolicy = "wake_assignee") => ({ kind: "ask_user_questions", continuationPolicy, idempotencyKey: short(), title: "Which?", payload: { version: 1, title: "Which?",
        questions: [{ id: "q", prompt: "Change it?", selectionMode: "single", options: [{ id: "yes", label: "Yes" }, { id: "no", label: "No" }] }] } });
      const answer = async (who: Call, found: { task: string | null; asked: string | null }) => { done(await who("POST", `/issues/${found.task}/interactions/${found.asked}/respond`, { answers: [{ questionId: "q", optionIds: ["yes"] }] }), "an answer"); return found.task; };
      const owners = await turn(() => task(ana.call, anasAgent), { ask: ask() });
      expect(owners.replies[0]!.status).toBe(200);
      await refusedIn("a member answers the owner's agent", () => answer(cam.call, owners));
      const started = server.started().length;
      const waited = await turn(async () => {
        const id = await task(ana.call, anasAgent);
        // This answer starts no turn.
        await answer(cam.call, await until("the question", async () => server.started().slice(started).find(next => next.task === id)));
        server.release();
        return id;
      }, { ask: ask("none"), hold: true });
      expect(waited.replies, "a member answers while the agent waits for it").toEqual([{ status: 403, code: REFUSED }]);
      const id = await turnTask();
      const members = await turn(() => say(cam.call, id, "Put my rule in"), { ask: ask() });
      expect(members.replies[0]!.status).toBe(403);
      await refusedIn("the owner answers in a member's turn", () => answer(ana.call, members));
      const own = await turn(() => task(ana.call, anasAgent), { ask: ask() });
      await allowed("the owner answers in the owner's own turn", () => answer(ana.call, own));
    }, 180_000);
    it("not in a turn without a task, or in one that the server or a routine begins", async () => {
      // An agent can make a connection in any turn. Only in the owner's does it start with everybody.
      const make = (name: string): [string, string, unknown] => ["POST", `/companies/${co}/tools/connections`, { name, applicationName: name, transport: "mcp_remote", authKind: "none", config: { url: server.app.url } }];
      const startsWithNobody = async (name: string) => (await rows(sql`select config->>'agentAccessConfigured' = 'true' as nobody from tool_connections where company_id = ${co} and name = ${name}`))[0]!.nobody === true;
      const byHand = `By hand ${short()}`, byTask = `By task ${short()}`;
      expect((await turn(async () => done(await ana.call("POST", `/agents/${anasAgent}/heartbeat/invoke`, {})), { calls: [make(byHand)] })).replies[0]!.status).toBe(201);
      expect(await startsWithNobody(byHand), "started by hand").toBe(true);
      expect((await turn(() => task(ana.call, anasAgent), { calls: [make(byTask)] })).replies[0]!.status).toBe(201);
      expect(await startsWithNobody(byTask), "the same with a task").toBe(false);
      const theirs = done(await cam.call("POST", `/companies/${co}/issues`, { title: "Buy flour", description: "Buy flour", status: "todo" })).id as string;
      done(await ana.call("POST", `/companies/${co}/issues`, { title: "Bake", description: "Bake", status: "blocked", blockedByIssueIds: [theirs], assigneeAgentId: anasAgent }));
      await refusedIn("the server goes on with the owner's task, because a member has finished one before it", async () => done(await cam.call("PATCH", `/issues/${theirs}`, { status: "done" })));
      const routine = done(await ana.call("POST", `/companies/${co}/routines`, { title: "Every morning", description: "Bake", assigneeAgentId: anasAgent }));
      await refusedIn("the owner presses Run now", async () => done(await ana.call("POST", `/routines/${(routine.routine ?? routine).id}/run`, {})));
    }, 120_000);
    it("not with a saved key, of an agent or of the owner", async () => {
      const agentKey = done(await ana.call("POST", `/agents/${anasAgent}/keys`, { name: "saved" })).token as string;
      const byAgent = await server.withKey(agentKey)("PATCH", skill.file, edit("KEY")[2]);
      refused(byAgent, "an agent's key, with no turn");
      const inTurn = await turn(() => task(ana.call, anasAgent), { calls: [edit("KEY", agentKey), edit("TURN")] });
      expect(inTurn.replies).toEqual([{ status: 403, code: REFUSED }, { status: 200, code: null }]);
      refused(await server.withKey(await savedKey(ana))("PATCH", skill.file, edit("KEY")[2]), "the owner's own key");
      expect(await read(skill)).not.toContain("KEY");
    }, 120_000);
    it("not an admin of the server who isn't an owner of the company", async () => {
      done(await dee.call("PATCH", `/companies/${co}`, { description: "Looked after by Dee" }), "she may change its other settings");
      refused(await dee.call("PATCH", `/companies/${co}`, { instructionsPrefix: "DEE" }), "the opening text");
      refused(await write(dee.call, skill, "DEE"), "a skill");
      const membership = (role: string, status: string) => server.db.execute(sql`update company_memberships set membership_role = ${role}, status = ${status} where company_id = ${co} and principal_id = ${dee.id}`);
      await membership("owner", "suspended");
      refused(await dee.call("PATCH", `/companies/${co}`, { instructionsPrefix: "DEE" }), "an owner who is suspended");
      await membership("admin", "active");
    });

    /** A task of the owner's for their primary agent, whose first turn is over. */
    async function turnTask() {
      let id = "";
      await allowed("the owner's task", async () => id = await task(ana.call, anasAgent));
      return id;
    }
  });

  it("the server's own work has a name wherever it writes shared content", () => {
    expect(server.log().split("\n").filter(line => line.includes("without a known caller"))).toEqual([]);
  });

  // Last: the same company, on a server without the setting.
  it("without the setting nothing is refused", async () => {
    const skill = await newSkill(), shared = await connect(), repo = "https://github.com/made-up-bakery/off";
    await server.restart("");
    done(await write(cam.call, skill, "CAM"), "a skill");
    expect(await read(skill)).toContain("CAM");
    done(await cam.call("PATCH", shared.path, { agentInstructions: { enabled: true, text: "CAM" } }), "a shared connection");
    const own = done(await cam.call("POST", `/companies/${co}/tools/connections`, { name: `Off ${short()}`, applicationName: `Off ${short()}`, transport: "mcp_remote", authKind: "none", config: { url: server.app.url } }));
    expect((await saved(own.connection ?? own)).config, "starts with everybody").not.toHaveProperty("agentAccessConfigured");
    const project = done(await cam.call("POST", `/companies/${co}/projects`, { name: `Off ${short()}`, workspace: { name: "repo", repoUrl: repo, sourceType: "git_repo", isPrimary: true } }));
    expect(await rows(sql`select 1 from project_skill_sources where project_id = ${project.id}`)).toHaveLength(1);
    done(await cam.call("PATCH", `/companies/${co}`, { instructionsPrefix: "CAM" }), "the opening text");
  }, 240_000);
}, 60_000);
