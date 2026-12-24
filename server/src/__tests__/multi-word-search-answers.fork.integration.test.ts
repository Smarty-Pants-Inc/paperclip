// Fork-only suite: a search with several words samples the company's text, reads only the tasks that hold its rarest words, and
// lowercases each text once. That starts at 300 sampled rows, which no other search suite reaches. These cases ask the two real
// routes for answers that pruning could lose: words spread over a task, its comments and its documents, short words and
// misspelled words. They also ask what a reader must not get: rows or counts of a private task or of another company.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq, sql } from "drizzle-orm";
import { beforeAll, expect, it, vi } from "vitest";
import { agents, documents, issueComments, issueDocuments, issues } from "@paperclipai/db";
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
