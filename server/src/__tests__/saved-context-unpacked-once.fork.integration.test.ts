// test-budget:allow-standalone-db: counts the pages that single statements read.
import { randomBytes, randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issues, projects } from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import { authorizationService } from "../services/authorization.js";
import { providerInputRedactor } from "../services/provider-input-redaction.js";
import { companyRegisteredSecretValues, createRunOutputSecretStore, createRunSecretRedactionRegistry, registeredSecretValuesForRuns } from "../services/run-secret-redaction.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();

// A run's saved context can hold megabytes, and PostgreSQL unpacks the stored value again for every use of the column.
// Reading two small keys of it must cost one unpacking a run, and the caller's run one unpacking a statement.
describe.skipIf(!support.supported)("small keys of a large saved context", () => {
  type Statement = { query: string; params: unknown[] };
  type Plan = { "Node Type": string; "Subplan Name"?: string; "Actual Loops": number; "Relation Name"?: string;
    "Shared Hit Blocks": number; "Shared Read Blocks": number; Plans?: Plan[] };
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let sent: Statement[] = [];

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("saved-context-unpack-");
    db = createDb(database.connectionString, { maxConnections: 1 });
    db.$client.options.debug = (_connection, query, params) => { sent.push({ query, params: [...params] }); };
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end({ timeout: 5 }); await database?.cleanup(); });

  const run = ({ query, params }: Statement) => db.$client.unsafe(query, params as never[]);
  async function plan(statement: Statement) {
    const [row] = await run({ query: `explain (analyze, buffers, format json) ${statement.query}`, params: statement.params });
    return (row!["QUERY PLAN"] as [{ Plan: Plan }])[0].Plan;
  }
  const pages = (node: Plan) => node["Shared Hit Blocks"] + node["Shared Read Blocks"];
  const nodes = (node: Plan): Plan[] => [node, ...(node.Plans ?? []).flatMap(nodes)];
  /** The one statement matching `match` that `act` sends. */
  async function statement(match: RegExp, act: () => Promise<unknown>) {
    sent = [];
    await act().catch(() => undefined);
    const found = sent.filter(({ query }) => match.test(query));
    expect(found).toHaveLength(1);
    return found[0]!;
  }
  /** The pages of unpacking the context of each of these runs once. */
  const unpackedOnce = async (runIds: string[]) => pages(await plan({
    query: "select count(context_snapshot || '{}'::jsonb) from heartbeat_runs where id = any($1::uuid[])", params: [runIds] }));

  async function seed() {
    const companyId = randomUUID(), agentId = randomUUID(), otherAgentId = randomUUID(), projectId = randomUUID(), otherProjectId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Saved context", issuePrefix: `S${companyId.slice(0, 7)}` });
    await db.insert(agents).values([agentId, otherAgentId].map(id => ({ id, companyId, name: `Agent ${id}`, role: "engineer", adapterType: "process" })));
    await db.insert(companyMemberships).values([agentId, otherAgentId].map(id => ({ companyId, principalType: "agent" as const, principalId: id,
      status: "active" as const, membershipRole: "member" })));
    await db.insert(projects).values([projectId, otherProjectId].map(id => ({ id, companyId, name: `Project ${id}` })));
    return { companyId, agentId, otherAgentId, projectId, otherProjectId };
  }
  /** Runs as they were saved before their registries had a copy (heartbeat_run_secret_registries): these are read from the context. */
  const savedBeforeCopies = (runIds: string[]) =>
    db.execute(sql`delete from heartbeat_run_secret_registries where run_id = any(${sql.param(runIds)}::uuid[])`);
  const registries = /jsonb_build_object\(\s*'paperclipSecretRedactions'/;
  const accessCheck = /jsonb_build_object\('executionPolicy'[\s\S]*= ANY\(/;

  it("reads both secret registries of a run from one unpacked context", async () => {
    const { companyId, agentId } = await seed();
    const runIds = Array.from({ length: 12 }, () => randomUUID());
    for (const id of runIds) await db.insert(heartbeatRuns).values({ id, companyId, agentId, status: "succeeded",
      contextSnapshot: { text: randomBytes(300_000).toString("base64"), paperclipSecretRedactions: [], paperclipOutputSecretRedactions: [] } });
    await savedBeforeCopies(runIds);
    const read = await statement(registries, () => registeredSecretValuesForRuns(db, companyId, runIds));
    expect(await run(read)).toHaveLength(runIds.length);
    const once = await unpackedOnce(runIds);
    expect(once).toBeGreaterThan(500);
    expect(pages(await plan(read))).toBeLessThan(once * 1.5);
    // Any number of runs is the same statement.
    expect((await statement(registries, () => registeredSecretValuesForRuns(db, companyId, runIds.slice(0, 5)))).query).toBe(read.query);
  });

  it("reads the caller's saved policy once for all the tasks of an access check", async () => {
    const { companyId, agentId, projectId } = await seed();
    const runId = randomUUID(), issueIds = Array.from({ length: 40 }, () => randomUUID());
    await db.insert(issues).values(issueIds.map(id => ({ id, companyId, projectId, title: "Task" })));
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running",
      contextSnapshot: { text: randomBytes(1_500_000).toString("base64"), executionPolicy: { mode: "standard" } } });
    const check = await statement(accessCheck, () => authorizationService(db).decideReads(
      { type: "agent", source: "agent_jwt", companyId, agentId, runId }, issueIds.map(issueId => ({ type: "issue" as const, companyId, issueId }))));
    expect(await run(check)).toHaveLength(issueIds.length);
    const once = await unpackedOnce([runId]), read = await plan(check);
    expect(once).toBeGreaterThan(200);
    expect(pages(read)).toBeLessThan(once * 1.5 + 300);
    expect(nodes(read).filter(node => node["Subplan Name"]?.startsWith("InitPlan")
      && nodes(node).some(child => child["Relation Name"] === "heartbeat_runs")).map(node => node["Actual Loops"])).toEqual([1]);
  });

  // The statement as it was: the column named at each use, and one parameter for each run.
  const oldRegistries = (companyId: string, runIds: string[] | null) => sql`select "id", jsonb_build_object(
      'paperclipSecretRedactions', context_snapshot -> 'paperclipSecretRedactions',
      'paperclipOutputSecretRedactions', context_snapshot -> 'paperclipOutputSecretRedactions',
      'present', jsonb_build_array(jsonb_exists(context_snapshot, 'paperclipSecretRedactions'),
        jsonb_exists(context_snapshot, 'paperclipOutputSecretRedactions')))::text as registries
    from heartbeat_runs where company_id = ${companyId}
      and (jsonb_exists(context_snapshot, 'paperclipSecretRedactions') or jsonb_exists(context_snapshot, 'paperclipOutputSecretRedactions'))
      ${runIds ? sql`and id in (${sql.join(runIds.map(id => sql`${id}`), sql`, `)})` : sql``}`;

  it("finds the same registries as before in 10,000 saved contexts of every form", async () => {
    const own = await seed(), other = await seed(), { companyId } = own;
    let state = 20_251;
    const random = () => (state = (state * 48_271) % 2_147_483_647) / 2_147_483_647;
    const pick = <T>(values: readonly T[]) => values[Math.floor(random() * values.length)]!;
    const entry = () => ({ fingerprintSha256: Math.floor(random() * 1e9).toString(16).padStart(64, "0"), material: { scheme: "made-up", text: "é\"\\\n" } });
    const absent = Symbol();
    const registry = () => pick<() => unknown>([() => absent, () => absent, () => [], () => [entry()], () => [entry(), entry(), entry()],
      () => null, () => "text", () => 42, () => ({}), () => [null], () => [{ material: {} }], () => [entry(), { fingerprintSha256: "a" }], () => ({ paperclipSecretRedactions: [entry()] })])();
    const context = () => {
      if (random() < 0.08) return pick<unknown>([null, 42, true, "text", "paperclipSecretRedactions", [], ["paperclipSecretRedactions"],
        ["paperclipOutputSecretRedactions", 1], [{ paperclipSecretRedactions: [] }], {}, undefined]);
      const value: Record<string, unknown> = { issueId: randomUUID() };
      if (random() < 0.1) value.text = pick([() => "saved message ".repeat(3_000), () => randomBytes(9_000).toString("base64")])();
      for (const key of ["paperclipSecretRedactions", "paperclipOutputSecretRedactions"]) {
        const saved = registry();
        if (saved !== absent) value[key] = saved;
      }
      return value;
    };
    const rows = Array.from({ length: 10_000 }, () => ({ id: randomUUID(), foreign: random() < 0.1, context: context() }));
    for (let at = 0; at < rows.length; at += 1_000) {
      const part = rows.slice(at, at + 1_000);
      await db.execute(sql`insert into heartbeat_runs (id, company_id, agent_id, status, context_snapshot)
        select r.id, r.company_id, r.agent_id, 'succeeded', r.context::jsonb
        from unnest(${sql.param(part.map(row => row.id))}::uuid[], ${sql.param(part.map(row => (row.foreign ? other : own).companyId))}::uuid[],
          ${sql.param(part.map(row => (row.foreign ? other : own).agentId))}::uuid[],
          ${sql.param(part.map(row => row.context === undefined ? null : JSON.stringify(row.context)))}::text[]) as r(id, company_id, agent_id, context)`);
    }
    const byId = (found: Iterable<Record<string, unknown>>) => new Map([...found].map(row => [String(row.id), String(row.registries)]));
    const text = ({ query, params }: Statement) => ({ query: `select id, registries::text from (${query}) as found(id, registries)`, params });
    const ids = rows.map(row => row.id);
    const before = byId(await db.execute(oldRegistries(companyId, ids)));
    expect(before.size).toBeGreaterThan(7_000);
    const everyThird = ids.filter((_, index) => index % 3 === 0);
    for (const [copies, without] of [["all with a copy", []], ["a third without", everyThird], ["none with a copy", ids]] as const) {
      if (without.length) await savedBeforeCopies([...without]);
      expect(byId(await run(text(await statement(registries, () => registeredSecretValuesForRuns(db, companyId, ids))))), copies).toEqual(before);
      expect(byId(await run(text(await statement(registries, () => companyRegisteredSecretValues(db, companyId))))), copies).toEqual(byId(await db.execute(oldRegistries(companyId, null))));
    }
  }, 120_000);

  it("still refuses a malformed registry, reads no other company's run, and masks a value of either registry", async () => {
    const { companyId, agentId, projectId } = await seed(), other = await seed();
    const issueId = randomUUID(), empty = randomUUID(), tool = randomUUID(), output = randomUUID(), foreign = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, projectId, title: "Task" });
    await db.insert(heartbeatRuns).values([empty, tool, output].map(id => ({ id, companyId, agentId, status: "succeeded", contextSnapshot: { issueId } })));
    await db.insert(heartbeatRuns).values({ id: foreign, companyId: other.companyId, agentId: other.agentId, status: "succeeded", contextSnapshot: { issueId } });
    await createRunSecretRedactionRegistry(db).registerToolValues(companyId, tool, ["made-up-tool-value-0001"]);
    await createRunOutputSecretStore(db).registerAll(companyId, output, ["made-up-output-value-0002"]);
    await createRunOutputSecretStore(db).registerAll(other.companyId, foreign, ["made-up-foreign-value-0003"]);
    expect(await registeredSecretValuesForRuns(db, companyId, [empty, tool, output, foreign])).toEqual(new Map([
      [empty, []], [tool, ["made-up-tool-value-0001"]], [output, ["made-up-output-value-0002"]], [foreign, []]]));
    expect((await companyRegisteredSecretValues(db, companyId)).sort()).toEqual(["made-up-output-value-0002", "made-up-tool-value-0001"]);
    const mask = await providerInputRedactor(db, { companyId, issueId });
    expect(mask("use made-up-tool-value-0001 and made-up-output-value-0002, please")).toBe("use ***REDACTED*** and ***REDACTED***, please");
    for (const malformed of [null, "text", {}, [{ material: {} }]]) {
      await db.execute(sql`update heartbeat_runs set context_snapshot = jsonb_build_object('issueId', ${issueId}::text,
        'paperclipOutputSecretRedactions', ${JSON.stringify(malformed)}::jsonb) where id = ${empty}`);
      await expect(registeredSecretValuesForRuns(db, companyId, [empty, tool])).rejects.toThrow("run_secret_registry_unreadable");
      await expect(providerInputRedactor(db, { companyId, issueId })).rejects.toThrow("run_secret_registry_unreadable");
    }
  });

  it("decides access as before, whatever the caller's run holds", async () => {
    const { companyId, agentId, otherAgentId, projectId, otherProjectId } = await seed(), other = await seed();
    const issueIds = [randomUUID(), randomUUID()];
    await db.insert(issues).values([{ id: issueIds[0]!, companyId, projectId, title: "In the project" }, { id: issueIds[1]!, companyId, projectId: otherProjectId, title: "Outside" }]);
    const limited = { executionPolicy: { trustPreset: LOW_TRUST_REVIEW_PRESET,
      authorizationPolicy: { trustBoundary: { mode: LOW_TRUST_REVIEW_PRESET, projectIds: [projectId] } } } };
    const saved = async (contextSnapshot: unknown, owner = { companyId, agentId }) => {
      const id = randomUUID();
      await db.insert(heartbeatRuns).values({ id, ...owner, status: "running" });
      if (contextSnapshot !== undefined) await db.execute(sql`update heartbeat_runs set context_snapshot = ${JSON.stringify(contextSnapshot)}::jsonb where id = ${id}`);
      return id;
    };
    const cases: Array<[string, string | undefined, boolean[]]> = [
      ["no run", undefined, [true, true]],
      ["a run that does not exist", randomUUID(), [true, true]],
      ["a run without a context", await saved(undefined), [true, true]],
      ["a run without a policy", await saved({ issueId: issueIds[0] }), [true, true]],
      ["a context that is not an object", await saved("executionPolicy"), [true, true]],
      ["a policy that is not an object", await saved({ executionPolicy: "limited" }), [true, true]],
      ["a run limited to one project", await saved(limited), [true, false]],
      ["another agent's limited run", await saved(limited, { companyId, agentId: otherAgentId }), [true, true]],
      ["another company's limited run", await saved(limited, { companyId: other.companyId, agentId: other.agentId }), [true, true]],
    ];
    const resources = issueIds.map(issueId => ({ type: "issue" as const, companyId, issueId }));
    for (const [name, runId, allowed] of cases) {
      const actor = { type: "agent" as const, source: "agent_jwt" as const, companyId, agentId, runId };
      const decisions = await authorizationService(db).decideReads(actor, resources);
      expect(decisions.map(decision => decision.allowed), name).toEqual(allowed);
      // With a second caller the run is read by a statement of its own, which this change leaves alone.
      const [alone] = await authorizationService(db).decideReadsForActors([actor, { ...actor, agentId: otherAgentId, runId: undefined }], resources);
      expect(decisions, name).toEqual(alone);
    }
  });
});
