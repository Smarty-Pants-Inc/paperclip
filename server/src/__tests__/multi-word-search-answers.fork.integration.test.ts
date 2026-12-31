// Fork-only suite: a search with several words samples the company's text, reads only the tasks that hold its rarest words, and
// lowercases each text once. That starts at 300 sampled rows, which no other search suite reaches. These cases ask the two real
// routes for answers that pruning could lose: words spread over a task, its comments and its documents, short words and
// misspelled words. They also ask what a reader must not get: rows or counts of a private task or of another company.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq, sql, type SQL } from "drizzle-orm";
import { beforeAll, expect, it, vi } from "vitest";
import { agents, applyPendingMigrations, createDb, documents, issueComments, issueDocuments, issues, type Db } from "@paperclipai/db";
import { companySearchQuerySchema } from "@paperclipai/shared";
import { companySearchService } from "../services/company-search.js";
import { issueService } from "../services/issues.js";
import { runInParallelTaskSearchSnapshot } from "../services/task-search.js";
import { errorHandler } from "../middleware/error-handler.js";
import { companyRoutes } from "../routes/companies.js";
import { issueRoutes } from "../routes/issues.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

type Found = { type: string; title: string; issue: { title: string }; matchedFields: string[] };

describeEmbeddedPostgres("a search with several words in a company with much text (fork)", () => {
  const ctx = useEmbeddedPostgres("multi-word-search-");
  let company: Awaited<ReturnType<typeof seedCompanyWithBoardAccess>>;
  let app: express.Express;
  /** The same company's owner, who is no instance administrator and has no part in the private task. */
  let ownerApp: express.Express;
  let number = 0;

  async function addTask(title: string, text: { description?: string; comments?: string[]; deleted?: string; document?: { title: string; body: string; agentId?: string }; privateTo?: string } = {}, companyId = company.companyId) {
    number += 1;
    const id = randomUUID();
    const [task] = await ctx.db.insert(issues).values({
      id, companyId, title, description: text.description ?? null, status: "todo", identifier: `MW${companyId.slice(0, 4)}-${number}`,
      ...(text.privateTo ? { visibility: "private", privacyRootIssueId: id, createdByUserId: text.privateTo } : {}),
    }).returning();
    for (const body of text.comments ?? []) await ctx.db.insert(issueComments).values({ companyId, issueId: task!.id, body });
    if (text.deleted) await ctx.db.insert(issueComments).values({ companyId, issueId: task!.id, body: text.deleted, deletedAt: new Date() });
    if (text.document) {
      const documentId = randomUUID();
      await ctx.db.insert(documents).values({ id: documentId, companyId, title: text.document.title, latestBody: text.document.body, format: "markdown", createdByAgentId: text.document.agentId ?? null });
      await ctx.db.insert(issueDocuments).values({ companyId, issueId: task!.id, documentId, key: "plan" });
    }
    return id;
  }

  beforeAll(async () => {
    company = await seedCompanyWithBoardAccess(ctx.db, "Multi word search");
    const appFor = (actor: Record<string, unknown>) => {
      const server = express();
      server.use((req, _res, next) => { req.actor = actor as unknown as Express.Request["actor"]; next(); });
      server.use("/api", issueRoutes(ctx.db, {} as never, {}));
      server.use("/api/companies", companyRoutes(ctx.db));
      server.use(errorHandler);
      return server;
    };
    app = appFor({ type: "board", userId: `admin-${randomUUID()}`, companyIds: [company.companyId], isInstanceAdmin: true, source: "session" });
    ownerApp = appFor(company.actor);

    // Common words everywhere, so that they are never the rare ones.
    const filler = await ctx.db.insert(issues).values(Array.from({ length: 320 }, (_, index) => ({
      companyId: company.companyId, title: `Filler ${index}`, description: "The Server builds what the agent asked for", status: "done",
      identifier: `FILL-${index + 1}`,
    }))).returning({ id: issues.id });
    await ctx.db.insert(issueComments).values(filler.map(({ id }) => ({ companyId: company.companyId, issueId: id, body: "The agent restarted the server" })));

    await addTask("Rare word in a comment", { description: "agent server", comments: ["nothing here", "the Quokka hopped"] });
    await addTask("Rare word in a document title", { description: "agent", document: { title: "WOMBAT notes", body: "the server list" } });
    await addTask("Spread narwhal", { comments: ["an Agent wrote this"], document: { title: "Plan", body: "restart the SERVER" } });
    await addTask("Rare word without the other", { description: "ocelot alone" });
    await addTask("Rare word with the other", { description: "ocelot", comments: ["server"] });
    await addTask("Only a deleted comment", { description: "agent server", deleted: "axolotl" });
    await addTask("Short word starts a word", { description: "pangolin", comments: ["see the UI."] });
    await addTask("Short word inside a word", { description: "pangolin", comments: ["see the build"] });
    await addTask("Capybara agent", { comments: ["the agent says the server is down"] });

    const [writer] = await ctx.db.insert(agents).values({ companyId: company.companyId, name: "Writer", adapterType: "process", status: "idle" }).returning();
    const other = await seedCompanyWithBoardAccess(ctx.db, "Another company");
    const [otherWriter] = await ctx.db.insert(agents).values({ companyId: other.companyId, name: "Writer", adapterType: "process", status: "idle" }).returning();
    await addTask("Another company's quokka", { description: "agent server quokka" }, other.companyId);
    // One allowed task, one private task of another person and one task of another company, each with all words in every place.
    const everywhere = (agentId: string) => ({
      description: "tamarin server", comments: ["tamarin server"], document: { title: "tamarin server", body: "tamarin server", agentId },
    });
    await addTask("Allowed tamarin server", everywhere(writer!.id));
    await addTask("Private tamarin server", { ...everywhere(writer!.id), privateTo: `someone-${randomUUID()}` });
    await addTask("Foreign tamarin server", everywhere(otherWriter!.id), other.companyId);
    // U+212A (Kelvin sign). The test cluster's "C" locale does not lowercase it to "k".
    await addTask("Odd letters", { document: { title: "Notes", body: "\u212Aelvin probe", agentId: writer!.id } });
  });

  const search = async (q: string, query: Record<string, string> = {}, as = app) => {
    const res = await request(as).get(`/api/companies/${company.companyId}/search`).query({ q, limit: "50", ...query });
    expect(res.status, JSON.stringify(res.body)).toBe(200);
    return res.body as { results: Found[]; countsByType: Record<string, number> };
  };
  const list = async (q: string, query: Record<string, string>, as = app) => {
    const res = await request(as).get(`/api/companies/${company.companyId}/issues`).query({ q, ...query });
    expect(res.status, JSON.stringify(res.body)).toBe(200);
    return (res.body as Array<{ title: string }>).map((row) => row.title);
  };

  it.each([
    ["agent quokka server", ["Rare word in a comment"]],
    ["agent wombat server", ["Rare word in a document title"]],
    ["narwhal agent server", ["Spread narwhal"]],
    ["server ocelot", ["Rare word with the other"]],
    ["agent axolotl", []],
    ["ui pangolin", ["Short word starts a word"]],
    // No task holds "capybarra", so the misspelled word finds the title.
    ["agent capybarra", ["Capybara agent"]],
  ])("%s: the search page and every form of the task list find the same tasks", async (q, titles) => {
    expect((await search(q)).results.map((row) => row.issue.title)).toEqual(titles);
    for (const query of [{}, { limit: "50" }, { limit: "50", sortField: "created" }, { limit: "50", sortField: "updated" }, { limit: "50", status: "todo" }]) {
      expect(await list(q, query as Record<string, string>), JSON.stringify(query)).toEqual(titles);
    }
  });

  it("says where the words were found, also for a misspelled word", async () => {
    expect((await search("narwhal agent server")).results[0]!.matchedFields).toEqual(["title", "comment", "document"]);
    // Pruning by "capybarra" reads no task at all, yet the answer still reports the comment that holds "agent".
    const misspelled = await search("capybarra agent");
    expect(misspelled.results[0]!.matchedFields).toEqual(["title", "comment"]);
    expect(misspelled.countsByType).toMatchObject({ issue: 1, comment: 1, document: 0 });
  });

  it("counts every match when all words are common", async () => {
    const all = await search("agent server");
    // The 320 filler tasks and five others hold both words: 322 in their own text, 322 with a word in a comment.
    expect(all.countsByType).toMatchObject({ issue: 322, comment: 322, document: 2 });
    expect((await list("agent server", { limit: "500" })).length).toBe(325);
  });

  it("finds a task by words in its own text when only tasks are searched", async () => {
    expect((await search("ocelot alone", { scope: "issues" })).results.map((row) => row.issue.title)).toEqual(["Rare word without the other"]);
    expect((await search("server ocelot", { scope: "issues" })).results).toEqual([]);
  });

  it.each(["tamarin server", "tamarrin server"])("%s: a reader gets no row and no count of a private task or of another company", async (q) => {
    const counted = { issue: 1, comment: 1, document: 1 };
    const allowed = await search(q, {}, ownerApp);
    expect(allowed.results.filter((row) => row.type === "issue").map((row) => row.issue.title)).toEqual(["Allowed tamarin server"]);
    expect(allowed.countsByType).toMatchObject(counted);
    for (const scope of ["issues", "comments", "documents"]) {
      const scoped = await search(q, { scope }, ownerApp);
      expect(scoped.results.every((row) => row.issue.title === "Allowed tamarin server"), scope).toBe(true);
    }
    for (const query of [{}, { limit: "50" }, { limit: "50", sortField: "created" }, { limit: "50", sortField: "updated" }]) {
      expect(await list(q, query as Record<string, string>, ownerApp), JSON.stringify(query)).toEqual(["Allowed tamarin server"]);
    }
    // The private task does match: an instance administrator gets it.
    const all = await search(q);
    expect(all.countsByType).toMatchObject({ issue: 2, comment: 2, document: 2 });
    expect((await list(q, { limit: "50" })).sort()).toEqual(["Allowed tamarin server", "Private tamarin server"]);
  });

  it("lists and counts the files of allowed tasks only", async () => {
    const files = async (as: express.Express) => {
      const found = await search("tamarin server", { scope: "artifacts" }, as);
      return [found.results.length, found.countsByType.artifact];
    };
    expect(await files(ownerApp)).toEqual([1, 1]);
    expect(await files(app)).toEqual([2, 2]);
  });

  it("finds the same documents and files for a letter that this locale does not lowercase", async () => {
    for (const scope of ["documents", "artifacts"]) {
      const found = await search("kelvin probe", { scope });
      expect([found.results.length, found.countsByType.document, found.countsByType.artifact], scope).toEqual([0, 0, 0]);
    }
  });

  // Wait for the statement which uses the candidates, not for a guessed delay.
  // The candidate probe reads neither chat conversations nor label facets.
  async function moveDuringSearch(table: "chat_conversations" | "issue_labels", word: string, read: () => Promise<string[]>) {
    const first = await addTask("First holder", { description: "agent", comments: [word] });
    const second = await addTask("Second holder", { description: "agent" });
    expect(await read()).toEqual(["First holder"]);
    let pending!: Promise<string[]>;
    await ctx.db.transaction(async (tx) => {
      await tx.execute(sql`LOCK TABLE ${sql.identifier(table)} IN ACCESS EXCLUSIVE MODE`);
      pending = read();
      pending.catch(() => {});
      await vi.waitFor(async () => {
        const waiting = await tx.execute(sql`
          SELECT 1 FROM pg_locks WHERE relation = ${table}::regclass AND NOT granted
            AND pg_backend_pid() = ANY(pg_blocking_pids(pid))
        `);
        expect(waiting).not.toHaveLength(0);
      }, { timeout: 10_000 });
      await tx.update(issueComments).set({ issueId: second }).where(eq(issueComments.issueId, first));
    });
    const during = await pending;
    expect(await read()).toEqual(["Second holder"]);
    expect([["First holder"], ["Second holder"]]).toContainEqual(during);
  }

  it("keeps a moving comment in the unbounded list", async () => {
    await moveDuringSearch("chat_conversations", "lemur", async () =>
      (await issueService(ctx.db).list(company.companyId, { q: "agent lemur", listProjection: "index" })).map(row => row.title));
  });

  it("keeps a moving comment inside a caller's read committed transaction", async () => {
    await moveDuringSearch("issue_labels", "echidna", () => ctx.db.transaction(async (tx) => {
      const query = companySearchQuerySchema.parse({ q: "agent echidna" });
      const page = await companySearchService(tx as unknown as Db).search(company.companyId, query, { issueResultsOnly: true });
      return page.results.map(row => row.issue!.title);
    }));
  });

  it.each(["created", "id"] as const)("keeps the fuzzy match when its spelling is corrected during the %s sort", async (sortField) => {
    const noun = sortField === "created" ? "tracker" : "notebook";
    const before = `Pangolinn ${noun}`;
    const after = `Pangollinn ${noun}`;
    const id = await addTask(before);
    const filters = { q: after, sortField, limit: 50 };
    const read = async (db: Db) => (await issueService(db).list(company.companyId, filters)).map(row => row.title);
    expect(await read(ctx.db)).toEqual([before]);
    // Observe the real query on both pool and transaction handles. Commit on
    // another connection exactly between the empty ID probe and fuzzy fallback.
    let saved = false;
    const observe = (db: Db): Db => new Proxy(db, {
      get(target, key) {
        if (key === "transaction") {
          return (run: (tx: Db) => Promise<unknown>, config: Parameters<Db["transaction"]>[1]) =>
            target.transaction(tx => run(observe(tx as unknown as Db)), config);
        }
        if (key === "execute") {
          return async (query: SQL) => {
            const rows = await target.execute(query);
            if (!saved && rows.length === 0 && rows.columns?.length === 1 && rows.columns[0]?.name === "id") {
              saved = true;
              await ctx.db.update(issues).set({ title: after }).where(eq(issues.id, id));
            }
            return rows;
          };
        }
        return Reflect.get(target, key);
      },
    });
    const during = await read(observe(ctx.db));
    expect(saved).toBe(true);
    expect(await read(ctx.db)).toEqual([after]);
    expect(during).toEqual([before]);
  });

  it("fetches the selected page in the same snapshot when visibility changes", async () => {
    const first = await addTask("First heron bird");
    const second = await addTask("Second heron bird");
    await ctx.db.update(issues).set({ hiddenAt: new Date() }).where(eq(issues.id, second));
    const rows = await issueService(ctx.db).list(company.companyId, { q: "heron bird", limit: 50 }, {
      timePhase: async (phase, read) => {
        const result = await read();
        if (phase === "candidates") {
          await ctx.db.transaction(async tx => {
            await tx.update(issues).set({ hiddenAt: new Date() }).where(eq(issues.id, first));
            await tx.update(issues).set({ hiddenAt: null }).where(eq(issues.id, second));
          });
        }
        return result;
      },
    });
    expect(rows.map(row => row.title)).toEqual(["First heron bird"]);
  });

  it("keeps an operator's zero and restores all settings on the same connection after an error", async () => {
    const db = createDb(ctx.connectionString, { maxConnections: 1 });
    const settings = async (connection: Pick<Db, "execute">) => (await connection.execute(sql`
      SELECT pg_backend_pid() AS pid, current_setting('max_parallel_workers_per_gather') AS workers,
        current_setting('parallel_setup_cost') AS setup, current_setting('parallel_tuple_cost') AS tuple,
        current_setting('min_parallel_table_scan_size') AS minimum, current_setting('random_page_cost') AS cost,
        current_setting('transaction_read_only') AS readonly, current_setting('transaction_isolation') AS isolation
    `))[0];
    try {
      await db.execute(sql`SET max_parallel_workers_per_gather = 0`);
      const before = await settings(db);
      const during = await runInParallelTaskSearchSnapshot(db, settings);
      expect(during).toMatchObject({ workers: "0", readonly: "on", isolation: "repeatable read", setup: "0" });
      expect(await settings(db)).toEqual(before);
      await expect(runInParallelTaskSearchSnapshot(db, async tx => tx.execute(sql`SELECT 1 / 0`))).rejects.toThrow();
      expect(await settings(db)).toEqual(before);
    } finally {
      await db.$client.end();
    }
  });

  it("uses the original word boundary in en_US.utf8 with and without a selective sample", async () => {
    const name = `locale_${randomUUID().slice(0, 8)}`;
    await ctx.db.execute(sql`CREATE DATABASE ${sql.identifier(name)} ENCODING 'UTF8' LOCALE 'en_US.utf8' TEMPLATE template0`);
    const url = new URL(ctx.connectionString);
    url.pathname = "/" + name;
    await applyPendingMigrations(url.href);
    const db = createDb(url.href);
    try {
      const { companyId } = await seedCompanyWithBoardAccess(db, "Locale");
      await db.insert(issues).values([
        { companyId, title: "Dotted", description: "İstanbul quokka" },
        { companyId, title: "Temperature", description: "300 K quokka" },
        { companyId, title: "Plain", description: "Istanbul K quokka" },
      ]);
      for (const size of ["small", "large"]) {
        if (size === "large") {
          await db.insert(issues).values(Array.from({ length: 320 }, (_, i) => ({ companyId, title: `Filler ${i}` })));
        }
        for (const q of ["ist quokka", "k quokka"]) {
          const page = await companySearchService(db).search(companyId, companySearchQuerySchema.parse({ q }));
          expect.soft(page.countsByType.issue, size + q).toBe(1);
          expect.soft(page.results.map(row => row.issue?.title), size + q).toEqual(["Plain"]);
          const rows = await issueService(db).list(companyId, { q, limit: 50 });
          expect.soft(rows.map(row => row.title), size + q).toEqual(["Plain"]);
        }
      }
    } finally {
      await db.$client.end();
    }
  }, 120_000);

  it("keeps a file whose phrase moves from the title to the body while the search runs", async () => {
    const phrase = "ibex launch";
    const documentId = randomUUID();
    const [writer] = await ctx.db.select({ id: agents.id }).from(agents).where(eq(agents.companyId, company.companyId)).limit(1);
    const [task] = await ctx.db.insert(issues).values({ companyId: company.companyId, title: "Moving words", status: "todo", identifier: "MOVE-1" }).returning();
    await ctx.db.insert(documents).values({
      id: documentId, companyId: company.companyId, title: phrase, latestBody: "nothing yet", format: "markdown", createdByAgentId: writer!.id,
    });
    await ctx.db.insert(issueDocuments).values({ companyId: company.companyId, issueId: task!.id, documentId, key: "plan" });

    // The route first counts matching bodies, and reads the company beside that. Its list of files needs both. While this
    // transaction holds `companies`, the count can end and the list cannot start, so the save lands between the two.
    const files = async () => {
      const res = await request(app).get(`/api/companies/${company.companyId}/artifacts`).query({ q: phrase, kind: "document" });
      expect(res.status, JSON.stringify(res.body)).toBe(200);
      return (res.body as { artifacts: Array<{ title: string }> }).artifacts.map((file) => file.title);
    };
    expect(await files()).toEqual([phrase]);
    let answer!: ReturnType<typeof files>;
    await ctx.db.transaction(async (tx) => {
      await tx.execute(sql`LOCK TABLE companies IN ACCESS EXCLUSIVE MODE`);
      answer = files();
      answer.catch(() => {});
      await vi.waitFor(async () => {
        // Within a transaction, PostgreSQL shows the first picture of its connections again until this call.
        await tx.execute(sql`SELECT pg_stat_clear_snapshot()`);
        const [seen] = await tx.execute(sql`
          SELECT count(*) FILTER (WHERE state = 'idle' AND query LIKE '%body_match_floor%')::int AS counted,
            count(*) FILTER (WHERE wait_event_type = 'Lock' AND query LIKE '%"companies"%')::int AS waiting
          FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()
        `) as unknown as Array<{ counted: number; waiting: number }>;
        expect(seen!.counted).toBeGreaterThan(0);
        expect(seen!.waiting).toBeGreaterThan(0);
      }, { timeout: 20_000 });
      await tx.update(documents).set({ title: "Notes", latestBody: `the ${phrase} is on Monday` }).where(eq(documents.id, documentId));
    });
    expect(await answer).toEqual(["Notes"]);
  });
});
