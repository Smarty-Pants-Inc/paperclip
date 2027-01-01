import { createHash, randomUUID } from "node:crypto";
import { channel } from "node:diagnostics_channel";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import * as schema from "@paperclipai/db";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { callSearchTraces, traceSearchReady } from "../services/native-runtime/trace-search-tool.js";
import { REDACTED_EVENT_VALUE } from "../redaction.js";
import { createRunOutputSecretStore, createRunSecretRedactionRegistry } from "../services/run-secret-redaction.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// search_traces must never serve a secret value the product registered for ANY run of the company. A raw trace
// passage of one run can quote a value another run registered, including a run's environment value
// (paperclipOutputSecretRedactions), which the product masks only where it captures that run's own output.
// Everything is real (Postgres, the product's registration and decryption, the tool) except the S3 Vectors client,
// whose send() is replaced at the client edge so the test needs no AWS.

// FAKE values. Plain words with no credential shape, so only the product's registries can catch them.
const OUTPUT_VALUE = "amber-quill-harbor-seventeen";
const REGISTRY_VALUE = "violet-meadow-compass-ninety";
// Below the company-wide floor (8): masked in its own run's hits only.
const SHORT_VALUE = "kw7q2";

type FakeVector = { key: string; metadata: Record<string, string | number> };

function listen(server: Server): Promise<string> {
  return new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const { port } = server.address() as AddressInfo;
      resolve(`http://127.0.0.1:${port}`);
    });
  });
}

function close(server: Server): Promise<void> {
  return new Promise(resolve => server.close(() => resolve()));
}

describe("search_traces withholds hits that hold a value registered anywhere in the company", () => {
  let db: schema.Db;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let directory: string;
  let s3Server: Server;
  let denyBody = "{}";
  let companyId: string;
  let agentId: string;
  const runs: Record<"caller" | "outputOwner" | "registryOwner" | "quoting" | "broken", string> = {} as never;
  let vectors: FakeVector[] = [];
  const actor = { type: "board" as const, userId: "trace-search-test-user", isInstanceAdmin: true };

  const passage = (run: string, seq: string, text: string, extra: FakeVector["metadata"] = {}): FakeVector => ({
    key: `${run}#${seq}`,
    metadata: { run_id: run, agent_id: agentId, role: "tool_result", ts_start: Date.UTC(2026, 11, 15, 12), text, ...extra },
  });
  const search = async (limit = 10) => callSearchTraces(db, { companyId, runId: runs.caller },
    actor, { query: "harbor compass notes", mode: "bm25", limit }) as {
    results?: Array<{ entry_id: string; text: string }>; outcome?: string; code?: string; note?: string;
  };
  // The index each case starts from. A case that needs other passages sets them itself, so every case sees the
  // same index whether it runs in file order or alone (vitest -t).
  const basePassages = () => [
    passage(runs.quoting, "1", `[seq 1 · tool_result · 2026-12-15T12:00:00.000Z]\nthe deploy note says ${OUTPUT_VALUE} for the harbor job`),
    passage(runs.quoting, "2", `[seq 2 · tool_result · 2026-12-15T12:00:01.000Z]\ncompass notes: ${REGISTRY_VALUE} was used`),
    // A value split across two pieces: this piece's body BEGINS inside it (the header hides that edge from a
    // check of the whole string).
    passage(runs.quoting, "3.1", `[seq 3 · tool_result · 2026-12-15T12:00:02.000Z]\n${OUTPUT_VALUE.slice(4)} and the harbor rest`),
    passage(runs.quoting, "4", "[seq 4 · assistant · 2026-12-15T12:00:03.000Z]\nclean harbor compass notes with nothing registered"),
    passage(runs.quoting, "5", `[seq 5 · tool_result · 2026-12-15T12:00:04.000Z]\nharbor pin ${SHORT_VALUE} noted`),
  ];

  beforeAll(async () => {
    directory = await mkdtemp(join(tmpdir(), "trace-search-registered-"));
    s3Server = createServer((request, response) => {
      const url = new URL(request.url ?? "/", "http://127.0.0.1");
      if (request.method === "GET" && url.pathname === "/trace-search-deny/trace-search/deny.json") {
        const bytes = Buffer.from(denyBody);
        response.writeHead(200, {
          "content-type": "application/json",
          "content-length": String(bytes.length),
          "x-amz-meta-checked-at": new Date().toISOString().replace(/\.\d{3}Z$/, "Z"),
          "x-amz-meta-sha256": createHash("sha256").update(bytes).digest("hex"),
        });
        response.end(bytes);
        return;
      }
      // The same edge answers the role the server assumes to read the list.
      if (request.method === "POST") {
        response.writeHead(200, { "content-type": "text/xml" });
        response.end(`<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><AssumeRoleResult><Credentials>`
          + `<AccessKeyId>test-query-key</AccessKeyId><SecretAccessKey>test-query-secret</SecretAccessKey>`
          + `<SessionToken>test-query-token</SessionToken><Expiration>2030-01-01T00:00:00Z</Expiration>`
          + `</Credentials></AssumeRoleResult></AssumeRoleResponse>`);
        return;
      }
      response.writeHead(404, { "content-type": "application/xml" });
      response.end("<Error><Code>NoSuchKey</Code><Message>Not found</Message></Error>");
    });
    const s3Url = await listen(s3Server);
    vi.stubEnv("AWS_ENDPOINT_URL_S3", s3Url);
    vi.stubEnv("AWS_ENDPOINT_URL_STS", s3Url);
    vi.stubEnv("AWS_ACCESS_KEY_ID", "test-access-key");
    vi.stubEnv("AWS_SECRET_ACCESS_KEY", "test-secret-key");
    vi.stubEnv("PAPERCLIP_HOME", directory);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_FILE", join(directory, "master.key"));
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "");
    vi.stubEnv("PAPERCLIP_TRACE_SEARCH_ENABLED", "true");
    vi.stubEnv("PAPERCLIP_TRACE_SEARCH_BUCKET", "trace-search-test-bucket");
    vi.stubEnv("PAPERCLIP_TRACE_SEARCH_REGION", "eu-central-1");
    vi.stubEnv("PAPERCLIP_TRACE_SEARCH_QUERY_ROLE_ARN", "arn:aws:iam::000000000000:role/test-trace-query");
    vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "local_disk");
    vi.stubEnv("PAPERCLIP_STORAGE_LOCAL_DIR", join(directory, "storage"));
    database = await startEmbeddedPostgresTestDatabase("trace-search-registered-");
    db = schema.createDb(database.connectionString);

    const pkg = await traceSearchReady();
    if (!pkg) throw new Error("the trace-search package did not load");
    // The client edge only: the real package builds its real S3 Vectors client; its send() answers from `vectors`.
    const deps = pkg.defaultSearchTracesDeps();
    // Like the index: at most topK vectors in rank order, 100 per page, each page continued by its nextToken.
    vi.spyOn(deps.client, "send").mockImplementation((async (command: { input?: { indexName?: string; topK?: number; nextToken?: string } }) => {
      if (command.input?.indexName !== pkg.traceIndexName(companyId)) return { vectors: [] };
      const last = Math.min(command.input.topK ?? 10, vectors.length), start = Number(command.input.nextToken ?? 0);
      const end = Math.min(start + 100, last);
      return { vectors: vectors.slice(start, end), ...(end < last ? { nextToken: String(end) } : {}) };
    }) as never);

    const [company] = await db.insert(schema.companies).values({ name: "TraceSearchCo", issuePrefix: "TSC" }).returning();
    companyId = company.id;
    const [agent] = await db.insert(schema.agents)
      .values({ companyId, name: "Trace Agent", adapterType: "codex_local" }).returning();
    agentId = agent.id;
    const rows = await db.insert(schema.heartbeatRuns).values(
      ["caller", "outputOwner", "registryOwner", "quoting", "broken"].map(() => ({
        companyId, agentId, status: "succeeded", scopeKind: "company" as const,
      })),
    ).returning();
    [runs.caller, runs.outputOwner, runs.registryOwner, runs.quoting, runs.broken] = rows.map(row => row.id);
    // A valid empty deny list: these cases search unfiltered apart from the deny list, which lists no run.
    denyBody = JSON.stringify({ format: "trace-search-deny/v2", company_id: companyId, runs: {}, unknown: {} });
    vi.stubEnv("PAPERCLIP_TRACE_SEARCH_DENY_URIS", `${companyId}=s3://trace-search-deny/trace-search/deny.json`);
  });

  beforeEach(() => {
    vectors = basePassages();
  });

  afterAll(async () => {
    vi.restoreAllMocks();
    await database?.cleanup();
    await close(s3Server);
    vi.unstubAllEnvs();
    if (directory) await rm(directory, { recursive: true, force: true });
  });

  it("serves the passages while nothing is registered (control: no shape rule catches the fake values)", async () => {
    const result = await search();
    expect(result.outcome).toBeUndefined();
    expect(result.results?.map(hit => hit.entry_id).sort()).toEqual(
      [`${runs.quoting}#1`, `${runs.quoting}#2`, `${runs.quoting}#3.1`, `${runs.quoting}#4`, `${runs.quoting}#5`]);
  });

  describe("encoded and projected values", () => {
    const value = "red/blue";
    const encode = (text: string, layers: number) => {
      for (let i = 0; i < layers; i++) text = encodeURIComponent(text);
      return text;
    };
    const base64 = Buffer.from(value).toString("base64");
    const split = (gap: string) => base64.slice(0, 4) + gap + base64.slice(4);
    const register = (...values: string[]) => createRunOutputSecretStore(db).registerAll(companyId, runs.caller, values);

    afterEach(async () => {
      // Only this block registers on the caller. Don't leave a role or agent name registered for other searches.
      await db.update(schema.heartbeatRuns).set({ contextSnapshot: null }).where(eq(schema.heartbeatRuns.id, runs.caller));
    });

    it("withholds unresolved percent escapes even without registered values, but allows four clean layers", async () => {
      vectors = [passage(runs.quoting, "1", encode("safe/path", 5)), passage(runs.quoting, "2", encode("safe/path", 4))];
      expect((await search()).results?.map(hit => hit.entry_id)).toEqual([vectors[1]!.key]);
    });

    it.each([
      ["two percent layers", encode(value, 2)],
      ["four percent layers", encode(value, 4)],
      ["Base64 split by CRLF", split("\r\n")],
      ["Base64 split by percent-encoded CRLF", split("%0D%0A")],
      ["Base64 split by literal JSON escapes", split("\\r\\n")],
      ["plain text split by a newline", value.slice(0, 3) + "\n" + value.slice(3)],
    ])("withholds a value from another run: %s", async (_kind, form) => {
      vectors = [passage(runs.quoting, "1", `harbor ${form} end`), passage(runs.quoting, "2", "clean harbor note")];
      expect((await search()).results?.map(hit => hit.entry_id)).toEqual(vectors.map(hit => hit.key));
      await register(value);
      expect((await search()).results?.map(hit => hit.entry_id)).toEqual([vectors[1]!.key]);
    });

    it("screens all seven returned fields including the resolved agent name and the text after own-run masking", async () => {
      const [named, linked] = await db.insert(schema.agents).values([REGISTRY_VALUE, "Link Agent"].map(name => ({
        companyId, name, adapterType: "codex_local",
      }))).returning();
      const [own, byName, byLink, byRun, byKey] = await db.insert(schema.heartbeatRuns).values(
        [agentId, named.id, linked.id, agentId, agentId].map(id => ({
          companyId, agentId: id, status: "succeeded", scopeKind: "company" as const,
        })),
      ).returning();
      await createRunOutputSecretStore(db).registerAll(companyId, own.id, [SHORT_VALUE]);
      const stamp = Date.UTC(2026, 5, 18, 19, 41, 6);
      const clean = "clean harbor note";
      const masked = `prefix${REDACTED_EVENT_VALUE}suffix`;
      // Only the entry ID contains this suffix with its sequence. The run suffix alone is below the edge floor.
      const keySuffix = `${byKey.id.slice(-6)}#5`;
      vectors = [
        passage(own.id, "1", `prefix${SHORT_VALUE}suffix`),
        passage(byName.id, "2", clean, { agent_id: named.id }),
        passage(byLink.id, "3", clean, { agent_id: linked.id }),
        passage(byRun.id, "4", clean),
        passage(byKey.id, "5", clean),
        passage(runs.quoting, "6", clean, { role: "tool_call" }),
        passage(runs.quoting, "7", clean, { ts_start: stamp }),
        passage(runs.quoting, "8", clean),
        passage(own.id, "9", `harbor ${SHORT_VALUE} end`),
      ];
      const controls = [
        { entry_id: vectors[7]!.key, text: clean },
        { entry_id: vectors[8]!.key, text: `harbor ${REDACTED_EVENT_VALUE} end` },
      ];
      expect((await search()).results).toMatchObject([
        { text: masked }, { agent: named.name }, { link: expect.stringContaining(linked.id) },
        { run_id: byRun.id }, { entry_id: expect.stringContaining(keySuffix) },
        { role: "tool_call" }, { ts: new Date(stamp).toISOString() }, ...controls,
      ]);
      await register(masked, named.name, linked.id, byRun.id, keySuffix, "tool_call", new Date(stamp).toISOString());
      expect((await search()).results).toMatchObject(controls);
    });
  });

  // Every case in this block needs both values registered on other runs. They are registered here, not inside a
  // case, so each case also holds when it runs alone (vitest -t).
  describe("once values are registered on other runs", () => {
    beforeAll(async () => {
      // Real product writes: an environment value under the output registry, a value registered for another run.
      await createRunOutputSecretStore(db).registerAll(companyId, runs.outputOwner, [OUTPUT_VALUE]);
      await createRunSecretRedactionRegistry(db).register(companyId, runs.registryOwner, REGISTRY_VALUE);
    });

    it("withholds every passage holding a value registered on ANOTHER run, under either registry", async () => {
      const result = await search();
      expect(result.outcome).toBeUndefined();
      expect(result.results?.map(hit => hit.entry_id).sort()).toEqual([`${runs.quoting}#4`, `${runs.quoting}#5`]);
      const served = JSON.stringify(result);
      expect(served).not.toContain(OUTPUT_VALUE);
      expect(served).not.toContain(OUTPUT_VALUE.slice(4));
      expect(served).not.toContain(REGISTRY_VALUE);
    });

    it("masks a short value registered under the OUTPUT registry in its own run's hit", async () => {
      // The run-events read masks only paperclipSecretRedactions at read time; a raw trace needs both.
      await createRunOutputSecretStore(db).registerAll(companyId, runs.quoting, [SHORT_VALUE]);
      const result = await search();
      const shown = result.results?.find(hit => hit.entry_id === `${runs.quoting}#5`);
      expect(shown?.text).toContain(REDACTED_EVENT_VALUE);
      expect(JSON.stringify(result)).not.toContain(SHORT_VALUE);
    });

    it("reads past a FULL page of withheld hits and returns the next clean passage, with nothing of the withheld ones", async () => {
      // limit 1. The first 5 are withheld: 3 hold the registered value (the tool withholds them) and 2 carry a
      // credential shape (the package withholds them before the tool sees them). The 6th, clean, is behind them.
      const fake = `AKIA${"ABCDEFGHIJKLMNOP"}`;
      vectors = [
        ...[11, 12, 13].map(seq => passage(runs.quoting, String(seq), `[seq ${seq} · tool_result · 2026-12-15T12:01:00.000Z]\nharbor note ${OUTPUT_VALUE} ${seq}`)),
        ...[14, 15].map(seq => passage(runs.quoting, String(seq), `[seq ${seq} · tool_result · 2026-12-15T12:01:00.000Z]\nharbor key ${fake} ${seq}`)),
        passage(runs.quoting, "16", "[seq 16 · assistant · 2026-12-15T12:01:00.000Z]\nthe clean harbor compass passage behind them"),
      ];
      const result = await search(1);
      expect(Object.keys(result).sort()).toEqual(["mode", "results"]);
      expect(result.results?.map(hit => hit.entry_id)).toEqual([`${runs.quoting}#16`]);
      const served = JSON.stringify(result);
      for (const seq of [11, 12, 13, 14, 15]) expect(served).not.toContain(`${runs.quoting}#${seq}`);
      expect(served).not.toContain(OUTPUT_VALUE);
      expect(served).not.toContain(fake);
    });

    /** The name the ingest's reports give an entry (passageIdHash). */
    const hash = (key: string) => createHash("sha256").update(key).digest("hex").slice(0, 16);
    /** The server's own log lines while this runs, as they are written: finished JSON, not the calls that make it. */
    const logged = async (run: () => Promise<unknown>) => {
      const lines: string[] = [], written = channel("tracing:pino_asJson:end");
      const take = (event: unknown) => { lines.push((event as { result: string }).result); };
      written.subscribe(take);
      try { await run(); } finally { written.unsubscribe(take); }
      return lines.filter(line => line.includes("search_traces withheld"));
    };

    it("names the withheld entries in one line of the server's log, never what they hold", async () => {
      const fake = `AKIA${"ABCDEFGHIJKLMNOP"}`, encoded = Buffer.from(OUTPUT_VALUE).toString("base64");
      const owner = randomUUID();
      await db.insert(schema.heartbeatRuns).values({ id: owner, companyId, agentId, status: "succeeded", scopeKind: "company" });
      await createRunOutputSecretStore(db).registerAll(companyId, runs.caller, [`${owner.slice(-12)}#6`]);
      vectors = [
        passage(runs.quoting, "1", `harbor note ${OUTPUT_VALUE}`),
        passage(runs.quoting, "2.1", `harbor note ${encoded}`),
        passage(runs.quoting, "3", `harbor key ${fake}`),
        { ...passage(runs.quoting, "4", "harbor note"), key: `not a key ${OUTPUT_VALUE}` },
        passage(runs.quoting, "5", "clean harbor note"),
        passage(owner, "6", "clean harbor note, but its own key holds a registered value"),
      ];
      const lines = await logged(async () => {
        expect((await search()).results?.map(hit => hit.entry_id)).toEqual([`${runs.quoting}#5`]);
      });
      expect(lines).toHaveLength(1);
      expect(JSON.parse(lines[0]!)).toMatchObject({ companyId, runId: runs.caller, withheld: 3, packageWithheld: 2 });
      // Four of five: the one whose key is no key of the index is only counted.
      const entries = [...["1", "2.1", "3"].map(seq => `${runs.quoting}#${seq}`), `${owner}#6`];
      expect((JSON.parse(lines[0]!) as { entries: string[] }).entries.sort()).toEqual(entries.map(hash).sort());
      for (const held of [OUTPUT_VALUE, encoded, fake, "harbor", owner, runs.quoting]) expect(lines[0]).not.toContain(held);
    });

    it("withholds a copy of the note about a person's sign-ins, and names it only when it also carries a credential", async () => {
      const note = `it said:\n- Safari on iPhone, since 2026-12-21 06:00:00 UTC: message ${randomUUID()}`;
      const heading = "[Paperclip note, not from the person: which of their sign-ins each message came through, and since when that sign-in exists. Only this person and you, their primary agent, are shown it; do not repeat it where others can read it, nor in your thinking.]";
      vectors = [
        passage(runs.quoting, "1", `harbor, ${note}`),
        passage(runs.quoting, "2", `harbor ${OUTPUT_VALUE}, ${note}`),
        passage(runs.quoting, "3", "clean harbor note"),
        // Cut off where the index parts a long text: behind our heading, a piece of a line is enough.
        passage(runs.quoting, "4", `harbor, ${heading}\n- Safari on iPhone, since 2026-12`),
        passage(runs.quoting, "5", "harbor list\n- Safari on iPhone, since 2026-12"),
      ];
      const lines = await logged(async () => {
        expect((await search()).results?.map(hit => hit.entry_id).sort()).toEqual([`${runs.quoting}#3`, `${runs.quoting}#5`]);
      });
      const [credential, copy] = lines.map(line => JSON.parse(line) as Record<string, unknown>);
      expect(lines).toHaveLength(2);
      expect(credential).toMatchObject({ withheld: 1, packageWithheld: 0, entries: [hash(`${runs.quoting}#2`)] });
      expect(copy).toMatchObject({ companyId, runId: runs.caller, notes: 2 });
      for (const line of lines) expect(line).not.toMatch(/iPhone|harbor/);
    });

    it("names no key as such, also when the package withheld every hit and no registry was read", async () => {
      vectors = [passage(runs.quoting, "3", `harbor key AKIA${"ABCDEFGHIJKLMNOP"}`)];
      const lines = await logged(async () => { expect((await search()).results).toEqual([]); });
      expect(lines).toHaveLength(1);
      expect(JSON.parse(lines[0]!)).toMatchObject({ withheld: 0, packageWithheld: 1, entries: [hash(`${runs.quoting}#3`)] });
      expect(lines[0]).not.toContain(runs.quoting);
    });

    it("writes nothing about a search that withheld nothing, and names at most 50 of many", async () => {
      vectors = [passage(runs.quoting, "4", "clean harbor note")];
      expect(await logged(() => search())).toEqual([]);
      vectors = Array.from({ length: 120 }, (_, i) => passage(runs.quoting, String(i + 1), `harbor note ${OUTPUT_VALUE} ${i}`));
      const lines = await logged(() => search());
      expect(lines).toHaveLength(1);
      const line = JSON.parse(lines[0]!) as { withheld: number; entries: unknown[] };
      expect({ withheld: line.withheld, named: line.entries.length }).toEqual({ withheld: 120, named: 50 });
    });

    const behind = async (rank: number) => {
      // A clean passage at this rank, behind (rank - 1) passages that each hold the registered value.
      vectors = [
        ...Array.from({ length: rank - 1 }, (_, i) => passage(runs.quoting, String(1000 + i), `[seq ${1000 + i} · tool_result · 2026-12-15T12:02:00.000Z]\nharbor note ${OUTPUT_VALUE} ${i}`)),
        passage(runs.quoting, String(1000 + rank - 1), "[seq 9 · assistant · 2026-12-15T12:02:00.000Z]\nthe clean harbor compass passage at the end"),
      ];
      return `${runs.quoting}#${1000 + rank - 1}`;
    };

    it("returns the clean passage at rank 21 for limit 1, behind 20 withheld ones", async () => {
      const clean = await behind(21);
      const result = await search(1);
      expect(Object.keys(result).sort()).toEqual(["mode", "results"]);
      expect(result.results?.map(hit => hit.entry_id)).toEqual([clean]);
      expect(JSON.stringify(result)).not.toContain(OUTPUT_VALUE);
    });

    it("returns the clean passage at rank 150 for limit 1: past the index's first page of 100", async () => {
      const clean = await behind(150);
      const result = await search(1);
      expect(Object.keys(result).sort()).toEqual(["mode", "results"]);
      expect(result.results?.map(hit => hit.entry_id)).toEqual([clean]);
      expect(JSON.stringify(result)).not.toContain(OUTPUT_VALUE);
    });

    it("says coverage was incomplete when every candidate one query can rank (10,000) was withheld", async () => {
      await behind(10_001);
      const result = await search(1);
      expect(Object.keys(result).sort()).toEqual(["mode", "note", "results"]);
      expect(result.results).toEqual([]);
      expect(result.note).toMatch(/^Not every match could be checked/);
      const served = JSON.stringify(result);
      expect(served).not.toContain(OUTPUT_VALUE);
      expect(served).not.toMatch(/\d{3,}/);  // no count of what was withheld
    }, 120_000);
  });

  describe("when a registry in the company cannot be read", () => {
    const breakRegistry = (registries: ReturnType<typeof sql> | null) => db.update(schema.heartbeatRuns)
      .set({ contextSnapshot: registries }).where(eq(schema.heartbeatRuns.id, runs.broken));
    // The broken run gets its empty context back, so no later case inherits a broken registry.
    afterEach(async () => {
      await breakRegistry(null);
    });
    const expectUnavailable = async () => {
      const result = await search();
      expect(result).toMatchObject({ outcome: "failed", code: "search_traces_unavailable" });
      expect(JSON.stringify(result)).not.toContain("harbor");
    };

    it("fails closed when a registry entry in the company cannot be read", async () => {
      await breakRegistry(sql`jsonb_build_object('paperclipSecretRedactions', jsonb_build_array(jsonb_build_object('fingerprintSha256', 1)))`);
      await expectUnavailable();
    });

    it("fails closed when a registry key in the company is not an array (either key, or null)", async () => {
      await breakRegistry(sql`jsonb_build_object('paperclipSecretRedactions', jsonb_build_object('fingerprintSha256', 'x'))`);
      await expectUnavailable();
      await breakRegistry(sql`jsonb_build_object('paperclipOutputSecretRedactions', 'not an array')`);
      await expectUnavailable();
      await breakRegistry(sql`jsonb_build_object('paperclipOutputSecretRedactions', 'null'::jsonb)`);
      await expectUnavailable();
    });
  });

  // The cases above call the tool as an instance admin, who may read every run. Here the caller is a running native
  // run of a NON-ADMIN agent that acts for a non-admin member, through the agent's entry path
  // (PaperclipRunnerToolAuthority.execute), so the run-read check decides what is served.
  describe("for a non-admin agent acting for a non-admin member", () => {
    let authority: PaperclipRunnerToolAuthority;
    const access = {} as Record<"readable" | "visibleTask" | "hiddenTask" | "otherCompany", string>;
    const caller = {} as { agentId: string; memberId: string };

    beforeAll(async () => {
      vi.stubEnv("PAPERCLIP_TRACE_SEARCH_COMPANY_IDS", companyId);
      const [memberId, ownerId] = ["trace-search-member", "trace-search-owner"];
      await db.insert(schema.authUsers).values([memberId, ownerId].map(id => ({ id, name: id, email: `${id}@example.invalid`,
        emailVerified: true, image: null, createdAt: new Date(), updatedAt: new Date() })));
      await db.insert(schema.companyMemberships).values([memberId, ownerId].map(principalId => ({
        companyId, principalType: "user", principalId, status: "active", membershipRole: "operator" })));
      const [searching, otherAgent] = await db.insert(schema.agents).values([
        { companyId, name: "Searching Agent", adapterType: "paperclip_runner", status: "active" },
        { companyId, name: "Other Agent", adapterType: "paperclip_runner", status: "active" },
      ]).returning();
      const task = async (input: { visibility: "open" | "private"; responsibleUserId: string; assigneeAgentId: string }) => {
        const id = randomUUID();
        await db.insert(schema.issues).values({ id, companyId, title: `Task ${id.slice(0, 8)}`, status: "in_progress",
          priority: "medium", ...input, privacyRootIssueId: input.visibility === "private" ? id : null });
        return id;
      };
      const callerTask = await task({ visibility: "open", responsibleUserId: memberId, assigneeAgentId: searching.id });
      // Not readable: another member's private task, assigned to another agent.
      const hiddenIssue = await task({ visibility: "private", responsibleUserId: ownerId, assigneeAgentId: otherAgent.id });
      // Readable: the agent is its assignee AND the person it acts for is its responsible user.
      const visibleIssue = await task({ visibility: "private", responsibleUserId: memberId, assigneeAgentId: searching.id });
      const [other] = await db.insert(schema.companies).values({ name: "OtherTraceCo", issuePrefix: "OTC" }).returning();
      const [otherCompanyAgent] = await db.insert(schema.agents)
        .values({ companyId: other.id, name: "Other Company Agent", adapterType: "codex_local" }).returning();
      const run = (extra: Record<string, unknown>) => ({ companyId, agentId: searching.id, status: "succeeded", scopeKind: "company" as const, ...extra });
      const rows = await db.insert(schema.heartbeatRuns).values([
        run({ status: "running", runtimeMode: "native", scopeKind: "issue", issueId: callerTask, nativeIssueId: callerTask, responsibleUserId: memberId }),
        run({}),
        run({ scopeKind: "issue", issueId: visibleIssue }),
        run({ agentId: otherAgent.id, scopeKind: "issue", issueId: hiddenIssue }),
        run({ companyId: other.id, agentId: otherCompanyAgent.id }),
      ]).returning();
      const callerRun = rows[0]!.id;
      [access.readable, access.visibleTask, access.hiddenTask, access.otherCompany] = rows.slice(1).map(row => row.id);
      await db.update(schema.issues).set({ executionRunId: callerRun }).where(eq(schema.issues.id, callerTask));
      authority = new PaperclipRunnerToolAuthority(db, { companyId, agentId: searching.id, issueId: callerTask, runId: callerRun,
        enqueueWakeup: vi.fn() } as never);
      Object.assign(caller, { agentId: searching.id, memberId });
    });

    const searchAsAgent = (limit: number) => authority.execute({ tool: "search_traces", callId: randomUUID(),
      arguments: { query: "harbor compass notes", mode: "bm25", limit } }) as Promise<{
      results?: Array<{ entry_id: string }>; outcome?: string;
    }>;

    it("withholds hits from another company's run and from a run of the same company it may not read", async () => {
      // Ranked first: the two runs the caller may not read. Behind them: the two it may read.
      vectors = [
        passage(access.otherCompany, "1", "[seq 1 · assistant · 2026-12-15T12:03:00.000Z]\nharbor compass notes from another company"),
        passage(access.hiddenTask, "2", "[seq 2 · assistant · 2026-12-15T12:03:01.000Z]\nharbor compass notes from a private task hidden from the caller"),
        passage(access.readable, "3", "[seq 3 · assistant · 2026-12-15T12:03:02.000Z]\nharbor compass notes from a company run"),
        passage(access.visibleTask, "4", "[seq 4 · assistant · 2026-12-15T12:03:03.000Z]\nharbor compass notes from a private task the caller may read"),
      ];
      const result = await searchAsAgent(10);
      expect(result.outcome).toBeUndefined();
      expect(result.results?.map(hit => hit.entry_id).sort()).toEqual([`${access.readable}#3`, `${access.visibleTask}#4`].sort());
      const served = JSON.stringify(result);
      for (const run of [access.otherCompany, access.hiddenTask]) expect(served).not.toContain(run);
      expect(served).not.toContain("another company");
      expect(served).not.toContain("hidden from the caller");
      // limit 1: the unreadable hits ranked first do not end the search.
      expect((await searchAsAgent(1)).results?.map(hit => hit.entry_id)).toEqual([`${access.readable}#3`]);
    });

    it("finds a person's primary agent link thread, and what its runs said, only in a run on that thread", async () => {
      const thread = randomUUID(), words = "harbor compass notes that stand in the link thread alone";
      await db.insert(schema.issues).values({ id: thread, companyId, title: "Harbor thread", status: "in_progress", priority: "medium", visibility: "private", privacyRootIssueId: thread,
        originKind: "primary_agent_link", originId: randomUUID(), responsibleUserId: caller.memberId, assigneeAgentId: caller.agentId });
      const onThread = { companyId, agentId: caller.agentId, scopeKind: "issue" as const, issueId: thread, nativeIssueId: thread, responsibleUserId: caller.memberId };
      const [said, running] = await db.insert(schema.heartbeatRuns).values([{ ...onThread, status: "succeeded" }, { ...onThread, status: "running", runtimeMode: "native" }]).returning();
      await db.update(schema.issues).set({ executionRunId: running!.id }).where(eq(schema.issues.id, thread));
      vectors = [passage(said!.id, "1", `[seq 1 · assistant · 2026-12-15T12:04:00.000Z]\n${words}`),
        passage(access.readable, "3", "[seq 3 · assistant · 2026-12-15T12:04:01.000Z]\nharbor compass notes from a company run")];
      const inThread = new PaperclipRunnerToolAuthority(db, { companyId, agentId: caller.agentId, issueId: thread, runId: running!.id, enqueueWakeup: vi.fn() } as never);
      const ask = async (tools: PaperclipRunnerToolAuthority) => {
        const traces = await tools.execute({ tool: "search_traces", callId: randomUUID(), arguments: { query: "harbor compass notes", mode: "bm25", limit: 10 } }) as { results?: Array<{ entry_id: string }> };
        const tasks = await tools.execute({ tool: "search_tasks", callId: randomUUID(), arguments: { query: "Harbor thread" } });
        return { traces: traces.results?.map(hit => hit.entry_id), words: JSON.stringify(traces).includes("link thread alone"), task: JSON.stringify(tasks).includes(thread) };
      };
      // The agent is the same and acts for the same person; its other task is open, so everyone in the company may read what stands in that run.
      expect(await ask(authority)).toEqual({ traces: [`${access.readable}#3`], words: false, task: false });
      expect(await ask(inThread)).toEqual({ traces: [`${said!.id}#1`, `${access.readable}#3`], words: true, task: true });
    });
  });
});
