import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { beforeAll, expect, it, vi } from "vitest";
vi.mock("@chat-adapter/telegram", async (importOriginal) => {
  const candidate = process.env.PAPERCLIP_TELEGRAM_STOP_ADAPTER_MODULE;
  return candidate ? import(/* @vite-ignore */ candidate) : importOriginal();
});
import {
  githubBotRepositoryToken,
  githubReviewReturnAuthority,
  githubReviewReturnRead,
  type GitHubReviewReturnReadInput,
} from "../../services/chat-github-client.js";
import { type TestDb, describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

// The review-return read on real Postgres, with only api.github.com faked: the
// connection, its vaulted App key, the repository resource and its
// authority_revision trigger are the product's own. Each case checks what the
// read sends to GitHub, request by request, and what it returns.

const READ_ONLY = { metadata: "read", pull_requests: "read", checks: "read" };
const REPOSITORY = "paperclipai/paperclip";
const PULL = 7;
const CHECK_RUN = 55001;
const HEAD = "a".repeat(40);

type Sent = { method: string; path: string; authorization: string | null; body: any };

describeEmbeddedPostgres("chat channels: github review-return read", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const gh = createGitHubHarness(h);
  const rev = createGitHubReviewHarness(h, gh);

  /**
   * A configured review bot with one enabled repository, and a GitHub that
   * answers the mint, the check run and the pull request. `respond` can replace
   * any answer; every request reaching these routes is recorded in order.
   */
  async function readFixture(respond: (sent: Sent, index: number) => Response | Promise<Response | undefined> | undefined = () => undefined) {
    const f = await rev.reviewBotFixture();
    const [resource] = await f.service.listResources(f.endpoint.id);
    const [row] = await db.execute(sql`select metadata->>'providerRepositoryId' as repository_id
      from chat_endpoint_resources where id = ${resource!.id}`) as unknown as Array<{ repository_id: string }>;
    const repositoryId = Number(row!.repository_id);
    const sent: Sent[] = [];
    const tokens: string[] = [];
    const publicationMints: string[] = [];
    f.setSupplementalProviderFetch(async (input, init) => {
      const url = new URL(String(input));
      const method = init?.method ?? "GET";
      const anyMint = method === "POST" && /^\/app\/installations\/[0-9]+\/access_tokens$/.test(url.pathname);
      const readOnlyMint = method === "POST" && /^\/app\/installations\/[0-9]+\/access_tokens$/.test(url.pathname)
        && JSON.stringify(JSON.parse(String(init?.body ?? "{}")).permissions ?? {}) === JSON.stringify(READ_ONLY);
      const returnRead = method === "GET" && (url.pathname === `/repos/${REPOSITORY}/check-runs/${CHECK_RUN}` || url.pathname === `/repos/${REPOSITORY}/pulls/${PULL}`);
      if (anyMint && !readOnlyMint) {
        // The publication path's own write-scoped mint, with an expiry so its cache keeps it.
        const token = `ghs_publication_${randomUUID().replaceAll("-", "")}`;
        publicationMints.push(token);
        return Response.json({ token, expires_at: new Date(Date.now() + 3_600_000).toISOString() }, { status: 201 });
      }
      if (!readOnlyMint && !returnRead) return undefined;
      const headers = new Headers(init?.headers);
      const entry: Sent = { method, path: url.pathname, authorization: headers.get("authorization"),
        body: init?.body ? JSON.parse(String(init.body)) : undefined };
      sent.push(entry);
      const replaced = await respond(entry, sent.length - 1);
      if (replaced) return replaced;
      if (readOnlyMint) {
        const token = `ghs_return_${randomUUID().replaceAll("-", "")}`;
        tokens.push(token);
        return Response.json({ token, expires_at: new Date(Date.now() + 3_600_000).toISOString(), permissions: READ_ONLY,
          repository_selection: "selected", repositories: [{ id: repositoryId, full_name: REPOSITORY }] }, { status: 201 });
      }
      if (url.pathname.includes("/check-runs/"))
        return Response.json({ id: CHECK_RUN, head_sha: HEAD, status: "completed", conclusion: "failure" });
      return Response.json({ number: PULL, state: "open", merged: false,
        head: { sha: HEAD, repo: { full_name: REPOSITORY } }, base: { repo: { id: repositoryId, full_name: REPOSITORY } } });
    });
    const ids = { companyId: f.companyId, endpointId: f.endpoint.id, resourceId: resource!.id };
    const bound = await githubReviewReturnAuthority(db, ids);
    const input = (o: Partial<GitHubReviewReturnReadInput> = {}): GitHubReviewReturnReadInput => ({
      ...ids, repository: REPOSITORY, pullNumber: PULL, checkRunId: CHECK_RUN, bound, recheck: async () => null, ...o,
    });
    return { f, resource: resource!, repositoryId, bound, ids, sent, tokens, publicationMints, input };
  }
  const paths = (sent: Sent[]) => sent.map((entry) => `${entry.method} ${entry.path}`);
  const MINT = (s: Sent[]) => s.filter((entry) => entry.method === "POST").length;

  it("mints one read-only token for the one repository, then sends the check-run GET and the pull GET once each, with it", async () => {
    const x = await readFixture();
    expect(x.bound.repositoryId).toBe(String(x.repositoryId));
    const result = await githubReviewReturnRead(db, x.input(), x.f.providerFetch);
    expect(result.outcome).toBe("ok");
    expect(paths(x.sent)).toEqual([
      expect.stringMatching(/^POST \/app\/installations\/[0-9]+\/access_tokens$/),
      `GET /repos/${REPOSITORY}/check-runs/${CHECK_RUN}`,
      `GET /repos/${REPOSITORY}/pulls/${PULL}`,
    ]);
    expect(x.sent[0]!.body).toEqual({ repository_ids: [x.repositoryId], permissions: READ_ONLY });
    expect(x.sent[0]!.authorization).toMatch(/^Bearer [^.]+\.[^.]+\.[^.]+$/);
    expect(x.sent[1]!.authorization).toBe(`Bearer ${x.tokens[0]}`);
    expect(x.sent[2]!.authorization).toBe(`Bearer ${x.tokens[0]}`);
    if (result.outcome !== "ok") return;
    expect(result.checkRun).toEqual({ id: CHECK_RUN, headSha: HEAD, status: "completed", conclusion: "failure" });
    expect(result.pull).toMatchObject({ number: PULL, state: "open", headSha: HEAD, baseRepositoryId: String(x.repositoryId) });
    expect(result.requests).toEqual([
      { operation: "mint", ok: true, providerStatus: null },
      { operation: "check_run", ok: true, providerStatus: null },
      { operation: "pull", ok: true, providerStatus: null },
    ]);
  });

  it("leaves the publication token cache alone: the cached write token is reused, the read-only token never enters it", async () => {
    const x = await readFixture();
    const publication = await githubBotRepositoryToken(db, x.ids.companyId, x.ids.endpointId, String(x.repositoryId), x.f.providerFetch);
    expect((await githubReviewReturnRead(db, x.input(), x.f.providerFetch)).outcome).toBe("ok");
    expect(x.tokens).toHaveLength(1);
    expect(x.tokens[0]).not.toBe(publication);
    expect(x.publicationMints).toEqual([publication]);
    expect(x.sent.some((entry) => entry.authorization === `Bearer ${publication}`)).toBe(false);
    // The publication path still returns its cached token, with no new mint of either kind.
    const before = x.sent.length;
    expect(await githubBotRepositoryToken(db, x.ids.companyId, x.ids.endpointId, String(x.repositoryId), x.f.providerFetch)).toBe(publication);
    expect(x.sent.length).toBe(before);
    expect(x.publicationMints).toEqual([publication]);
  });

  it("stops before the mint when the bound authority already changed: no request at all", async () => {
    const x = await readFixture();
    await x.f.service.replaceResources(x.ids.endpointId, [{ id: x.resource.id, enabled: false }]);
    await x.f.service.replaceResources(x.ids.endpointId, [{ id: x.resource.id, enabled: true }]);
    const result = await githubReviewReturnRead(db, x.input(), x.f.providerFetch);
    expect(result).toMatchObject({ outcome: "authority_changed", before: "mint", requests: [] });
    expect(x.sent).toEqual([]);
  });

  it("stops before the pull GET when the repository is disabled after the check-run GET", async () => {
    let x!: Awaited<ReturnType<typeof readFixture>>;
    x = await readFixture(async (entry) => {
      if (entry.path.endsWith(`/check-runs/${CHECK_RUN}`))
        await x.f.service.replaceResources(x.ids.endpointId, [{ id: x.resource.id, enabled: false }]);
      return undefined;
    });
    const result = await githubReviewReturnRead(db, x.input(), x.f.providerFetch);
    expect(result).toMatchObject({ outcome: "authority_changed", before: "pull" });
    expect(paths(x.sent)).not.toContain(`GET /repos/${REPOSITORY}/pulls/${PULL}`);
    expect(result.requests.map((r) => r.operation)).toEqual(["mint", "check_run"]);
  });

  it("stops before the next request when the caller's own recheck refuses", async () => {
    const x = await readFixture();
    const seen: string[] = [];
    const result = await githubReviewReturnRead(db, x.input({
      recheck: async (_tx, before) => { seen.push(before); return before === "check_run" ? "owner_changed" : null; },
    }), x.f.providerFetch);
    expect(result).toMatchObject({ outcome: "refused", reason: "owner_changed", before: "check_run" });
    expect(seen).toEqual(["mint", "mint", "check_run"]);
    expect(MINT(x.sent)).toBe(1);
    expect(x.sent.filter((entry) => entry.method === "GET")).toEqual([]);
  });

  it("drops a token GitHub scoped wider than asked: scope_mismatch, and no GET is sent with it", async () => {
    let x!: Awaited<ReturnType<typeof readFixture>>;
    x = await readFixture((entry) => entry.method === "POST"
      ? Response.json({ token: "ghs_wider_scope_token", permissions: { ...READ_ONLY, pull_requests: "write", contents: "write" },
          repository_selection: "all", repositories: [{ id: x.repositoryId }, { id: 999 }] }, { status: 201 })
      : undefined);
    const result = await githubReviewReturnRead(db, x.input(), x.f.providerFetch);
    expect(result.outcome).toBe("scope_mismatch");
    expect(paths(x.sent)).toHaveLength(1);
    expect(x.sent.some((entry) => entry.authorization === "Bearer ghs_wider_scope_token")).toBe(false);
  });

  it("sends a refused check-run GET once: a 401 gets no new token and no pull GET; a 503 is not retried inline", async () => {
    for (const status of [401, 503]) {
      const x = await readFixture((entry) => entry.path.endsWith(`/check-runs/${CHECK_RUN}`)
        ? Response.json({ message: "refused" }, { status }) : undefined);
      const result = await githubReviewReturnRead(db, x.input(), x.f.providerFetch);
      expect(result).toMatchObject({ outcome: "github_failed", operation: "check_run", providerStatus: status, retryable: status === 503 });
      expect(paths(x.sent)).toEqual([
        expect.stringMatching(/^POST \/app\/installations\/[0-9]+\/access_tokens$/),
        `GET /repos/${REPOSITORY}/check-runs/${CHECK_RUN}`,
      ]);
    }
  });

  it("puts no token and no App key in any database row or in the process output", async () => {
    const written: string[] = [];
    const capture = (stream: NodeJS.WriteStream) => vi.spyOn(stream, "write").mockImplementation(((chunk: unknown, ...rest: unknown[]) => {
      written.push(String(chunk));
      const callback = rest.find((arg) => typeof arg === "function") as (() => void) | undefined;
      callback?.();
      return true;
    }) as never);
    const x = await readFixture();
    const out = capture(process.stdout);
    const err = capture(process.stderr);
    try {
      expect((await githubReviewReturnRead(db, x.input(), x.f.providerFetch)).outcome).toBe("ok");
      const refused = await readFixture((entry) => entry.path.endsWith(`/check-runs/${CHECK_RUN}`)
        ? Response.json({ message: "Bad credentials" }, { status: 401 }) : undefined);
      expect((await githubReviewReturnRead(db, refused.input(), refused.f.providerFetch)).outcome).toBe("github_failed");
      x.tokens.push(...refused.tokens);
    } finally {
      out.mockRestore();
      err.mockRestore();
    }
    expect(x.tokens.length).toBe(2);
    const keyBody = x.f.privateKey.split("\n").filter((line) => line && !line.startsWith("-----"))[1]!;
    const secrets = [...x.tokens, keyBody];
    for (const secret of secrets) expect(written.join("")).not.toContain(secret);
    const tables = await db.execute(sql`select table_name from information_schema.tables
      where table_schema = 'public' and table_type = 'BASE TABLE'`) as unknown as Array<{ table_name: string }>;
    for (const { table_name } of tables) {
      const hits = await db.execute(sql`select count(*)::int as n from ${sql.identifier(table_name)} t
        where ${sql.join(secrets.map((secret) => sql`position(${secret} in row_to_json(t)::text) > 0`), sql` or `)}`) as unknown as Array<{ n: number }>;
      expect(hits[0]!.n, `secret found in ${table_name}`).toBe(0);
    }
    // The mint did resolve the App's secrets, through the product's audited path.
    const audited = await db.execute(sql`select distinct config_path from secret_access_events
      where company_id = ${x.ids.companyId} and consumer_type = 'tool_connection'`) as unknown as Array<{ config_path: string }>;
    expect(audited.map((row) => row.config_path)).toEqual(expect.arrayContaining(["credentials.appId", "credentials.privateKey", "credentials.installationId"]));
  });

  it("tags each of its transactions and sends only allowlisted statements bound to this read's own ids", async () => {
    // Request-correlated trace at the driver: every statement the read sends, with its connection and bound
    // values, split into transactions per connection. Each transaction must open with this read's tag, and
    // each statement after it must be an allowlisted shape for that phase carrying only permitted values.
    const x = await readFixture();
    const returnId = randomUUID();
    const [connection] = await db.execute(sql`select credential_secret_refs from tool_connections
      where id = ${x.bound.connectionId}`) as unknown as Array<{ credential_secret_refs: Array<{ configPath: string; secretId: string }> }>;
    const mintPaths = ["credentials.appId", "credentials.privateKey", "credentials.installationId"];
    const mintSecretIds = connection!.credential_secret_refs.filter((ref) => mintPaths.includes(ref.configPath)).map((ref) => ref.secretId);
    expect(mintSecretIds).toHaveLength(3);
    const client = (db as unknown as { $client: { options: { debug?: unknown } } }).$client;
    const statements: Array<{ connection: number; query: string; params: unknown[] }> = [];
    const previous = client.options.debug;
    client.options.debug = (id: number, query: string, params: unknown[]) => { statements.push({ connection: id, query, params: [...(params ?? [])] }); };
    try {
      expect((await githubReviewReturnRead(db, x.input({ returnId }), x.f.providerFetch)).outcome).toBe("ok");
    } finally {
      client.options.debug = previous;
    }

    type Transaction = { connection: number; statements: Array<{ query: string; params: unknown[] }> };
    const open = new Map<number, Transaction>();
    const transactions: Transaction[] = [];
    const outside: string[] = [];
    for (const statement of statements) {
      const verb = statement.query.trim().toLowerCase();
      if (verb === "begin") { open.set(statement.connection, { connection: statement.connection, statements: [] }); continue; }
      const current = open.get(statement.connection);
      if (verb === "commit" || verb === "rollback") {
        if (current) transactions.push(current);
        open.delete(statement.connection);
        continue;
      }
      if (current) current.statements.push(statement);
      else outside.push(statement.query);
    }
    expect(outside, "statements sent outside a transaction").toEqual([]);
    expect(open.size, "transactions left open").toBe(0);

    // Phases, in order: resolve the mint secrets, re-read before the POST, then one fence per GET.
    const tags = transactions.map((t) => t.statements[0]);
    for (const tag of tags) expect(tag?.query).toBe("select set_config($1, $2, true)");
    expect(tags.map((tag) => tag?.params)).toEqual([
      ["paperclip.review_return", `${returnId}/mint`],
      ["paperclip.review_return", `${returnId}/mint`],
      ["paperclip.review_return", `${returnId}/freshness`],
      ["paperclip.review_return", `${returnId}/freshness`],
    ]);

    const shape = (query: string) => {
      const insert = /^insert into "([a-z_]+)"/i.exec(query.trim());
      if (insert) return `insert ${insert[1]}`;
      const from = /^select\b[\s\S]*?\bfrom "([a-z_]+)"/i.exec(query.trim());
      return from ? `select ${from[1]}` : query.trim().slice(0, 40);
    };
    const authority = ["select chat_endpoints", "select company_secrets", "select chat_endpoint_resources", "select chat_github_configurations"];
    const secretResolution = ["select company_secrets", "select company_secret_bindings", "select company_secret_versions", "insert secret_access_events"];
    const allowed = [[...authority, ...secretResolution], authority, authority, authority];
    transactions.forEach((transaction, index) => {
      const shapes = transaction.statements.slice(1).map((s) => shape(s.query));
      expect(shapes.filter((s) => !allowed[index]!.includes(s)), `phase ${index}: statements outside the allowlist`).toEqual([]);
      expect(shapes.slice(0, authority.length), `phase ${index}: the bound authority is read first`).toEqual(authority);
    });
    // The secret resolution happens once, for exactly the three mint secrets, each audited once.
    const audits = transactions.flatMap((t) => t.statements).filter((s) => shape(s.query) === "insert secret_access_events");
    expect(audits).toHaveLength(3);
    // Upstream's batched resolution (#25056) reads each secret with its version in one joined company_secrets read.
    expect(transactions[0]!.statements.filter((s) => shape(s.query) === "select company_secrets"
      && /join "company_secret_versions"/i.test(s.query))).toHaveLength(3);

    // Bound values: only this read's ids, the three mint secrets, and fixed literals. No token, key or other id.
    const ids = new Set([x.ids.companyId, x.ids.endpointId, x.ids.resourceId, x.bound.connectionId, ...mintSecretIds]);
    const literals = new Set(["paperclip.review_return", `${returnId}/mint`, `${returnId}/freshness`, "github", "repository",
      "tool_connection", "company", "local_encrypted", "system", "success", ...mintPaths]);
    const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
    const stray = transactions.flatMap((t) => t.statements).flatMap((s) => s.params.map((value) => ({ value, query: shape(s.query) })))
      .filter(({ value }) => {
        if (value === null || value === undefined) return false;
        const text = String(value);
        if (uuid.test(text)) return !ids.has(text);
        if (/^[0-9]+$/.test(text)) return false;
        return !literals.has(text);
      });
    expect(stray, "bound values outside this read's own ids and literals").toEqual([]);
  });
});
