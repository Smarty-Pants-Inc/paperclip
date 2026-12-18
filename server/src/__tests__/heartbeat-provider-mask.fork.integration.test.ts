import { randomUUID } from "node:crypto";
import { chmod, mkdir, mkdtemp, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { agents, authUsers, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { eq, sql } from "drizzle-orm";
import { drizzle } from "drizzle-orm/pg-proxy";
import { expect, it } from "vitest";
import { heartbeatService } from "../services/heartbeat.js";
import { createPreparationRedactor, providerInputRedactor } from "../services/provider-input-redaction.js";
import { createRunOutputSecretStore, createRunSecretRedactionRegistry } from "../services/run-secret-redaction.js";
import { secretService } from "../services/secrets.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("follow-up preparation on a long task", () => {
  const ctx = useEmbeddedPostgres("paperclip-follow-up-mask-");

  it.each(["registration before", "removal after", "update then removal after", "double update after"] as const)("guards a historical %s the live registry read", async change => {
    const db = ctx.db;
    const { companyId } = await seedCompanyWithBoardAccess(db, "Concurrent registration");
    const agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), priorId = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId, name: "Assistant" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Follow up" });
    await db.insert(heartbeatRuns).values([
      { id: runId, companyId, agentId, issueId, status: "running" },
      { id: priorId, companyId, agentId, issueId, status: "succeeded" },
    ]);
    const scope = { companyId, issueId, runId };
    const late = "marigold-woodland";
    const registry = createRunSecretRedactionRegistry(db);
    const removal = change === "removal after" || change === "update then removal after";
    if (change !== "registration before") await registry.register(companyId, priorId, late);
    let armed = false, changed = false, updated = false, updates = 0;
    // Forward every query to PostgreSQL. Commit a registration just before the
    // registry statement, or remove this fixture's historical row just after it.
    const reader = drizzle(async (query, params) => {
      const intercept = armed && !changed && query.includes("paperclipOutputSecretRedactions");
      if (intercept && change === "registration before") await registry.register(companyId, priorId, late);
      const rows = await db.$client.unsafe(query, params).values();
      if (intercept && change === "double update after") {
        // Two metadata-only updates, one after each read. Finishing a prior run
        // must not prevent a follow-up from using its still valid registry.
        await db.update(heartbeatRuns).set({ updatedAt: new Date() }).where(eq(heartbeatRuns.id, priorId));
        changed = ++updates === 2;
      } else if (intercept && change === "update then removal after") {
        // An acknowledgement changes the version without changing the registry.
        await db.update(heartbeatRuns).set({ updatedAt: new Date() }).where(eq(heartbeatRuns.id, priorId));
        updated = true;
      } else if (intercept || updated) {
        // In the two-step case the version recheck has now observed the update.
        if (change === "removal after" || updated) await db.delete(heartbeatRuns).where(eq(heartbeatRuns.id, priorId));
        changed = true;
        updated = false;
      }
      return { rows };
    }) as unknown as typeof db;
    const read = createPreparationRedactor(reader, companyId, runId);
    const first = await read(reader, scope);
    armed = true;
    if (removal) {
      expect(first(`Review ${late}`)).not.toContain(late);
      await expect(read(reader, scope)).rejects.toThrow("run_secret_registry_unreadable");
      expect(changed).toBe(true);
      return;
    }
    const prepared = await read(reader, scope);
    expect(changed).toBe(true);
    const fresh = await providerInputRedactor(db, scope);
    expect(prepared(`Review ${late}`)).toBe(fresh(`Review ${late}`));
    expect(prepared(`Review ${late}`)).not.toContain(late);
  });

  it("keeps both live registries for an uppercase run UUID when reading another task", async () => {
    const db = ctx.db;
    const { companyId } = await seedCompanyWithBoardAccess(db, "Cross-task read");
    const agentId = randomUUID(), issueId = randomUUID(), otherId = randomUUID();
    const runId = "abcd1234-99ff-41ba-adfc-57ca58045a71";
    await db.insert(agents).values({ id: agentId, companyId, name: "Assistant" });
    await db.insert(issues).values([{ id: issueId, companyId, title: "Source" }, { id: otherId, companyId, title: "Other" }]);
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, status: "running" });
    await createRunSecretRedactionRegistry(db).register(companyId, runId, "sapphire-orchard");
    await createRunOutputSecretStore(db).registerAll(companyId, runId, ["orange-birch"]);
    const scope = { companyId, issueId: otherId, runId };
    const canonical = await providerInputRedactor(db, scope);
    const uppercase = await providerInputRedactor(db, { ...scope, runId: runId.toUpperCase() });
    const text = "Review sapphire-orchard and orange-birch";
    expect(canonical(text)).toBe("Review ***REDACTED*** and ***REDACTED***");
    expect(uppercase(text)).toBe(canonical(text));
  });

  it("refreshes an uppercase live run while reusing the other task's cached history", async () => {
    const db = ctx.db;
    const { companyId } = await seedCompanyWithBoardAccess(db, "Cached cross-task read");
    const agentId = randomUUID(), issueId = randomUUID(), otherId = randomUUID(), priorId = randomUUID();
    const runId = "cc89147d-6d38-4306-af20-7ba38bfb45bb";
    await db.insert(agents).values({ id: agentId, companyId, name: "Assistant" });
    await db.insert(issues).values([{ id: issueId, companyId, title: "Source" }, { id: otherId, companyId, title: "Other" }]);
    await db.insert(heartbeatRuns).values([
      { id: runId, companyId, agentId, issueId, status: "running" },
      { id: priorId, companyId, agentId, issueId: otherId, status: "succeeded" },
    ]);
    const registry = createRunSecretRedactionRegistry(db);
    await registry.register(companyId, priorId, "violet-mountain");
    await registry.register(companyId, runId, "apricot-lake");
    const scope = { companyId, issueId: otherId, runId: runId.toUpperCase() };
    const read = createPreparationRedactor(db, companyId, scope.runId);
    const debug = db.$client.options.debug;
    let historyReads = 0;
    db.$client.options.debug = (_connection, query, params) => {
      if (query.includes("paperclipOutputSecretRedactions") && params.includes(priorId)) historyReads++;
    };
    try {
      await read(db, scope);
      await createRunOutputSecretStore(db).registerAll(companyId, runId, ["indigo-garden"]);
      const cached = await read(db, scope);
      expect(historyReads).toBe(1);
      expect(cached("Review violet-mountain, apricot-lake and indigo-garden")).toBe(
        "Review ***REDACTED***, ***REDACTED*** and ***REDACTED***");
    } finally {
      db.$client.options.debug = debug;
      read.clear();
    }
  });

  it("sees changed and newly linked rows, and refuses a registry that becomes unreadable", async () => {
    const db = ctx.db;
    const { companyId } = await seedCompanyWithBoardAccess(db, "Registry changes");
    const agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), priorId = randomUUID(), addedId = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId, name: "Assistant" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Task" });
    await db.insert(heartbeatRuns).values([
      { id: runId, companyId, agentId, issueId, status: "running" },
      { id: priorId, companyId, agentId, issueId, status: "succeeded" },
      { id: addedId, companyId, agentId, status: "succeeded" },
    ]);
    const scope = { companyId, issueId, runId };
    const read = createPreparationRedactor(db, companyId, runId);
    const registry = createRunSecretRedactionRegistry(db);
    await registry.register(companyId, addedId, "silver-cactus");
    await registry.register(companyId, priorId, "silver-forest");
    const input = { body: "silver-cactus silver-forest violet-meadow silver-forest-path", id: issueId };
    const initial = await read(db, scope);
    expect(initial(input)).toEqual((await providerInputRedactor(db, scope))(input));
    await db.update(heartbeatRuns).set({ issueId }).where(eq(heartbeatRuns.id, addedId));
    await createRunOutputSecretStore(db).registerAll(companyId, priorId, ["violet-meadow"]);
    await registry.register(companyId, runId, "silver-forest-path");
    const updated = await read(db, scope), fresh = await providerInputRedactor(db, scope);
    expect(updated.values).toEqual(fresh.values);
    expect(JSON.stringify(updated(input))).toBe(JSON.stringify(fresh(input)));
    expect(updated(input)).not.toEqual(initial(input));
    await db.update(heartbeatRuns).set({ contextSnapshot: { paperclipOutputSecretRedactions: null } })
      .where(eq(heartbeatRuns.id, priorId));
    await expect(read(db, scope)).rejects.toThrow("run_secret_registry_unreadable");
  });

  it("reads unchanged registries once and masks the wake like a fresh read after environment registration", async () => {
    const db = ctx.db;
    const { companyId, userId } = await seedCompanyWithBoardAccess(db, "Follow-up");
    const agentId = randomUUID(), issueId = randomUUID(), commentId = randomUUID();
    const historical = "violet-sparrow-forest", output = "indigo-orchid", environment = "saffron-valley";
    const body = `Review ${historical}, ${output} and ${environment} again.`;
    const oldHome = process.env.PAPERCLIP_HOME;
    const home = await mkdtemp(join(tmpdir(), "follow-up-mask-"));
    const workspace = join(home, "workspace");
    await mkdir(workspace);
    process.env.PAPERCLIP_HOME = home;
    let selections = 0, historyReads = 0, reached = false;
    const debug = db.$client.options.debug;
    const worker = heartbeatService(db, { beforeNativeRuntimeSelection: async () => {
      reached = true;
      await db.update(agents).set({ status: "paused" }).where(eq(agents.id, agentId));
      throw new Error("Stop the fixture before provider dispatch");
    } });
    try {
      await db.insert(authUsers).values({ id: userId, name: "Reader", email: `${userId}@example.invalid`,
        createdAt: new Date(), updatedAt: new Date() });
      const binding = await secretService(db).create(companyId, { name: "fixture", key: "FIXTURE_VALUE",
        provider: "local_encrypted", value: environment });
      const env = { FIXTURE_VALUE: { type: "secret_ref", secretId: binding.id, version: "latest" } };
      await db.insert(agents).values({ id: agentId, companyId, name: "Assistant", status: "idle", adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex", model: "gpt-6.1-sol", homeMode: "preconfigured", cwd: workspace, env } });
      await secretService(db).syncEnvBindingsForTarget(companyId, { targetType: "agent", targetId: agentId }, env);
      await db.insert(issues).values({ id: issueId, companyId, title: "Follow up", status: "todo",
        assigneeAgentId: agentId, responsibleUserId: userId });
      await db.insert(issueComments).values({ id: commentId, issueId, companyId, authorType: "user", authorUserId: userId, body });
      const linkedRuns = 261;
      const [prior] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "succeeded", finishedAt: new Date(),
        contextSnapshot: { paperclipIssue: { id: issueId } } }).returning();
      await createRunSecretRedactionRegistry(db).register(companyId, prior!.id, historical);
      await createRunOutputSecretStore(db).registerAll(companyId, prior!.id, [output]);
      // Incompressible fixture text forces PostgreSQL to fetch out-of-line contexts, as on a long task.
      await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, status, context_snapshot, finished_at)
        select company_id, agent_id, 'succeeded', context_snapshot || jsonb_build_object('taskId', ${issueId}::text,
          'notes', (select string_agg(md5(n::text), '') from generate_series(1, 2048) n)), now()
        from heartbeat_runs cross join generate_series(1, ${linkedRuns - 1}) where id = ${prior!.id}`);
      db.$client.options.debug = (_connection, query, params) => {
        if (query.includes('from "heartbeat_runs"') && query.includes("'paperclipIssue'") && query.includes("'taskId'") &&
            query.includes('"native_issue_id"')) selections++;
        if (query.includes("paperclipOutputSecretRedactions") && params.includes(prior!.id)) historyReads++;
      };
      const start = performance.now();
      const run = await worker.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: userId, payload: { issueId, commentId },
        contextSnapshot: { issueId, source: "issue.comment", wakeCommentId: commentId, wakeCommentIds: [commentId] } });
      await worker.drainActiveRunExecutions();
      db.$client.options.debug = debug;
      console.info("follow-up preparation", { linkedRuns, selections, historyReads, elapsedMs: Math.round(performance.now() - start) });
      const [saved] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
      expect(reached, saved?.errorCode ?? "not prepared").toBe(true);
      const fresh = await providerInputRedactor(db, { companyId, issueId, runId: run!.id });
      expect(fresh.values).toEqual(expect.arrayContaining([historical, output, environment]));
      expect((saved!.contextSnapshot?.paperclipWakeComment as { body: string }).body).toBe(fresh(body));
      expect(historyReads).toBe(1);
    } finally {
      db.$client.options.debug = debug;
      await worker.drainActiveRunExecutions();
      if (oldHome === undefined) delete process.env.PAPERCLIP_HOME;
      else process.env.PAPERCLIP_HOME = oldHome;
      // Native preparation seals instruction bundles in this fixture's private home.
      async function unseal(dir: string) {
        await chmod(dir, 0o700);
        for (const entry of await readdir(dir, { withFileTypes: true })) if (entry.isDirectory()) await unseal(join(dir, entry.name));
      }
      await unseal(home);
      await rm(home, { recursive: true, force: true });
    }
  }, 90_000);
});
