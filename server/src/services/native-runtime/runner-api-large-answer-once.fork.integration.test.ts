import { randomUUID } from "node:crypto";
import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, like, notLike } from "drizzle-orm";
import { agents, assets, authUsers, companyMemberships, heartbeatRuns, invites, issueComments, issues, joinRequests, principalPermissionGrants, projects,
  runIdentityContexts, runnerApiResponseReservations } from "@paperclipai/db";
import { afterAll, afterEach, beforeAll, beforeEach, expect, it, vi, type MockInstance } from "vitest";
import { startRunnerApiTestServer } from "../../__tests__/helpers/runner-api-server.js";
import { createRunSecretRedactionRegistry } from "../run-secret-redaction.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";

// An agent that reads on with its original call and a later responseText.offsetBytes used to cost a full answer, an
// upload and a file for every page. A page now comes from the file that the same run saved with its first page.
const COMMENTS = "GET /api/issues/{id}/comments";
const PAGE = 24 * 1024;
type Artifact = { artifactId: string; byteSize: number; sha256: string; contentType: string };
type Page = { ok: boolean; status: number | null; data: string; error?: string; guidance?: string; savedAt?: string; etag?: string;
  pagination?: { hasMore: boolean }; artifact?: Artifact; responseText: { offsetBytes: number; nextOffsetBytes: number | null; totalBytes: number } };
type Authority = PaperclipRunnerToolAuthority;
type Fixture = Awaited<ReturnType<Awaited<ReturnType<typeof startRunnerApiTestServer>>["fixture"]>>;

// test-budget:allow-standalone-db: Count real route calls, stored files and reservations over whole paged reads.
let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
let network: MockInstance<typeof fetch>;
const unobservedFetch = globalThis.fetch;
beforeAll(async () => { server = await startRunnerApiTestServer(); }, 60_000);
afterAll(async () => { await server?.close(); });
beforeEach(() => {
  vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
  vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_FILE", join(server.root, "master.key"));
  network = vi.spyOn(globalThis, "fetch"); // Observes only. Every request reaches the real server.
});
afterEach(() => { network.mockRestore(); vi.unstubAllEnvs(); });

const requests = () => network.mock.calls.map(([url, init]) => ({ path: new URL(String(url)).pathname,
  runId: new Headers(init?.headers).get("X-Paperclip-Run-Id") }));
const answers = (path: string) => requests().filter(request => request.path === path).length;
const commentsPath = (issueId: string) => `/api/issues/${issueId}/comments`;
const call = (authority: Authority, args: object) => authority.execute({ tool: "call_api", callId: randomUUID(), arguments: args }) as Promise<Page>;
const readComments = (authority: Authority, issueId: string, offsetBytes: number, limitBytes = PAGE) =>
  call(authority, { operationId: COMMENTS, pathParams: { id: issueId }, responseText: { offsetBytes, limitBytes } });
const savedReads = (companyId: string) => server.db.select().from(assets).where(and(eq(assets.companyId, companyId),
  like(assets.objectKey, `${companyId}/runner-api/%`), notLike(assets.objectKey, `${companyId}/runner-api/keep/%`)));
const reservations = (companyId: string) => server.db.select().from(runnerApiResponseReservations)
  .where(eq(runnerApiResponseReservations.companyId, companyId));
const storedPath = (objectKey: string) => join(server.root, "storage", objectKey);
const storedBytes = async (artifactId: string) => {
  const [asset] = await server.db.select().from(assets).where(eq(assets.id, artifactId));
  return readFile(storedPath(asset!.objectKey));
};
const addComments = (fixture: Fixture, bodies: string[]) => server.db.insert(issueComments).values(bodies.map((body, index) => ({
  companyId: fixture.companyId, issueId: fixture.issueId, authorType: "user" as const, authorUserId: "local-board", body,
  createdAt: new Date(Date.UTC(2026, 0, 1) + index * 1000),
})));
/** Another controller for the same run: it has saved nothing yet, so its first read of anything is fresh. */
const restarted = (fixture: Fixture, binding: object = {}) => new PaperclipRunnerToolAuthority(server.db, { ...fixture.authority.binding, ...binding });
async function readOn(authority: Authority, issueId: string, from: Page, pages = Infinity) {
  const read: Page[] = [];
  for (let offset = from.responseText.nextOffsetBytes; offset !== null && read.length < pages;) {
    const page = await readComments(authority, issueId, offset);
    expect(page).toMatchObject({ ok: true, status: 200, responseText: { offsetBytes: offset } });
    read.push(page);
    offset = page.responseText.nextOffsetBytes;
  }
  return read;
}

it("reads a 9 MB comment list page after page from one answer and one file", async () => {
  const fixture = await server.fixture();
  await addComments(fixture, Array.from({ length: 90 }, (_, index) => `${index} ${"comment é🧭 ".repeat(6700)}`));
  const first = await readComments(fixture.authority, fixture.issueId, 0);
  const pages = [first, ...await readOn(fixture.authority, fixture.issueId, first, 19)];
  expect(pages).toHaveLength(20);
  expect({ answers: answers(commentsPath(fixture.issueId)), files: (await savedReads(fixture.companyId)).length }).toEqual({ answers: 1, files: 1 });
  expect(new Set(pages.map(page => page.artifact!.artifactId)).size).toBe(1);

  pages.push(...await readOn(fixture.authority, fixture.issueId, pages.at(-1)!));
  const file = await storedBytes(first.artifact!.artifactId);
  expect(file.length).toBeGreaterThan(9_000_000);
  expect(Buffer.from(pages.map(page => page.data).join("")).equals(file)).toBe(true);
  expect(answers(commentsPath(fixture.issueId))).toBe(1);
  expect(await savedReads(fixture.companyId)).toHaveLength(1);
  expect(await reservations(fixture.companyId)).toHaveLength(1);
}, 120_000);

it("keeps the pages in one state, says when it was saved, and shows today's state at offset 0", async () => {
  const fixture = await server.fixture();
  await addComments(fixture, ["a".repeat(150_000)]);
  const first = await readComments(fixture.authority, fixture.issueId, 0);
  expect(first.savedAt).toBeUndefined();
  const early = await readOn(fixture.authority, fixture.issueId, first, 2);
  await addComments(fixture, ["written between two pages"]);
  const late = await readOn(fixture.authority, fixture.issueId, early.at(-1)!);
  const [saved] = await savedReads(fixture.companyId);
  const joined = [first, ...early, ...late].map(page => page.data).join("");
  expect(joined).toBe((await storedBytes(first.artifact!.artifactId)).toString());
  expect(JSON.parse(joined)).toHaveLength(1);
  for (const page of [...early, ...late]) {
    expect(page.savedAt).toBe(saved!.createdAt.toISOString());
    expect(page.guidance).toContain(`saved at ${page.savedAt}`);
    expect(page.guidance).toContain("offsetBytes: 0");
  }
  const today = await readComments(fixture.authority, fixture.issueId, 0);
  expect(today.savedAt).toBeUndefined();
  const now = [today, ...await readOn(fixture.authority, fixture.issueId, today)].map(page => page.data).join("");
  expect(JSON.parse(now)).toHaveLength(2);
  expect(now).toContain("written between two pages");
  expect(answers(commentsPath(fixture.issueId))).toBe(2);
});

it("serves pages that hold exactly what a fresh call's pages hold, with the same values masked", async () => {
  const fixture = await server.fixture();
  const secret = `registered-${randomUUID()}`;
  await createRunSecretRedactionRegistry(server.db).register(fixture.companyId, fixture.runId, secret);
  await addComments(fixture, Array.from({ length: 6 }, (_, index) => `${index} é🧭 ${secret} ${"text ".repeat(3000)} ${secret}`));
  await server.db.insert(issues).values(Array.from({ length: 60 }, (_, index) => ({ companyId: fixture.companyId, projectId: fixture.projectId,
    title: `Listed é🧭 ${index}`, description: "long text ".repeat(100), status: "todo" as const })));
  for (const read of [
    { operationId: COMMENTS, pathParams: { id: fixture.issueId } },
    { operationId: "GET /api/companies/{companyId}/issues", query: { limit: 50 } },
  ]) {
    // Page through the saved file, and ask a controller that has saved nothing for the same page each time.
    const text: string[] = [];
    let offsetBytes: number | null = 0;
    let fromFile = 0;
    while (offsetBytes !== null) {
      const args = { ...read, responseText: { offsetBytes, limitBytes: 9001 } };
      const page = await call(fixture.authority, args);
      const fresh = await call(restarted(fixture), args);
      expect(fresh.savedAt).toBeUndefined();
      if (page.savedAt) fromFile++;
      const { savedAt: _savedAt, guidance, artifact, ...held } = page;
      const { guidance: freshGuidance, artifact: freshArtifact, ...freshHeld } = fresh;
      expect(held).toEqual(freshHeld);
      expect(guidance!.endsWith(freshGuidance!)).toBe(true);
      const { artifactId: _id, url: _url, ...file } = artifact as Artifact & { url: string };
      const { artifactId: _freshId, url: _freshUrl, ...freshFile } = freshArtifact as Artifact & { url: string };
      expect(file).toEqual(freshFile);
      text.push(page.data);
      offsetBytes = page.responseText.nextOffsetBytes;
    }
    expect(fromFile).toBe(text.length - 1);
    expect(fromFile).toBeGreaterThan(2);
    const body = text.join("");
    expect(body).not.toContain(secret);
    if (read.operationId === COMMENTS) expect(JSON.parse(body)).toHaveLength(6);
    else expect((await call(fixture.authority, { ...read, responseText: { offsetBytes: 9001, limitBytes: 9001 } })).pagination).toMatchObject({ hasMore: true });
  }
}, 60_000);

it("lets no other run read the file: each run, agent and company gets its own answer and its own file", async () => {
  const fixture = await server.fixture();
  const other = await server.fixture();
  for (const owner of [fixture, other]) await addComments(owner, ["b".repeat(60_000)]);
  const [peer] = await server.db.insert(agents).values({ companyId: fixture.companyId, name: "Peer reader", status: "active", role: "ceo",
    adapterType: "paperclip_runner" }).returning();
  const runFor = async (agentId: string) => {
    const [run] = await server.db.insert(heartbeatRuns).values({ companyId: fixture.companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: fixture.blockerId, contextSnapshot: { issueId: fixture.blockerId } }).returning();
    await server.db.update(issues).set({ assigneeAgentId: agentId, status: "in_progress", executionRunId: run!.id }).where(eq(issues.id, fixture.blockerId));
    return new PaperclipRunnerToolAuthority(server.db, { ...fixture.authority.binding, agentId, runId: run!.id, issueId: fixture.blockerId });
  };
  const read = async (authority: Authority, issueId: string) => {
    const first = await readComments(authority, issueId, 0);
    const second = await readComments(authority, issueId, PAGE);
    expect([first, second]).toMatchObject([{ ok: true }, { ok: true, artifact: { artifactId: first.artifact!.artifactId } }]);
    return first.artifact!.artifactId;
  };
  const files = [await read(fixture.authority, fixture.issueId), await read(other.authority, other.issueId)];
  // A later page is all this run asks for. Another run's file must not answer it.
  const second = await runFor(fixture.agentId);
  expect((await readComments(second, fixture.issueId, PAGE)).savedAt).toBeUndefined();
  files.push(await read(second, fixture.issueId));
  files.push(await read(await runFor(peer!.id), fixture.issueId));
  expect(answers(commentsPath(fixture.issueId))).toBe(4);
  expect(answers(commentsPath(other.issueId))).toBe(1);
  expect(new Set(files).size).toBe(4);
  expect(await readComments(other.authority, fixture.issueId, PAGE)).toMatchObject({ ok: false });

  const owners = new Map([...await reservations(fixture.companyId), ...await reservations(other.companyId)].map(row => [row.assetId, row.runId]));
  const reads = requests().flatMap(request => {
    const assetId = /^\/api\/assets\/([^/]+)\/content$/.exec(request.path)?.[1];
    return assetId ? [{ reader: request.runId, owner: owners.get(assetId) }] : [];
  });
  expect(reads).toHaveLength(4);
  for (const { reader, owner } of reads) expect(reader).toBe(owner);
});

it.each(["before", "during"])("asks again when the run begins to act for another person %s the page read", async moment => {
  const fixture = await server.fixture({ connectionScenario: "fresh", disableWakeOnDemand: true });
  await addComments(fixture, ["c".repeat(80_000)]);
  const first = await readComments(fixture.authority, fixture.issueId, 0);
  const second = await readComments(fixture.authority, fixture.issueId, PAGE);
  expect(second).toMatchObject({ ok: true, savedAt: expect.any(String) });
  const userId = randomUUID();
  await server.db.insert(authUsers).values({ id: userId, name: "Second person", email: `${userId}@fixture.invalid`, emailVerified: true,
    createdAt: new Date(), updatedAt: new Date() });
  await server.db.insert(companyMemberships).values({ companyId: fixture.companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "member" });
  const change = async () => {
    const [identity] = await server.db.insert(runIdentityContexts).values({ companyId: fixture.companyId, runId: fixture.runId, revision: 2,
      responsibleUserId: userId, cause: "instruction", correlationId: randomUUID(), acceptedAt: new Date() }).returning();
    await server.db.update(heartbeatRuns).set({ responsibleUserId: userId, activeIdentityContextId: identity!.id }).where(eq(heartbeatRuns.id, fixture.runId));
  };
  if (moment === "before") await change();
  else {
    network.mockImplementationOnce(async (url, init) => { await change(); return unobservedFetch(url, init); });
  }
  const page = await readComments(fixture.authority, fixture.issueId, second.responseText.nextOffsetBytes!);
  expect(page.ok).toBe(true);
  expect(page.savedAt).toBeUndefined();
  expect(answers(commentsPath(fixture.issueId))).toBe(2);
  expect(answers(`/api/assets/${first.artifact!.artifactId}/content`)).toBe(moment === "before" ? 1 : 2);
});

it("gives no saved page to a run that may not read saved files itself", async () => {
  const fixture = await server.fixture();
  await addComments(fixture, ["k".repeat(60_000)]);
  const authority = restarted(fixture, { firstPartyOnly: true });
  const pages = [await readComments(authority, fixture.issueId, 0), await readComments(authority, fixture.issueId, PAGE)];
  expect(pages).toMatchObject([{ ok: true, status: 200 }, { ok: true, status: 200 }]);
  expect(pages[1]!.savedAt).toBeUndefined();
  expect(answers(commentsPath(fixture.issueId))).toBe(2);
});

it("never keeps an answer of a credential route", async () => {
  const fixture = await server.fixture();
  await server.db.insert(companyMemberships).values({ companyId: fixture.companyId, principalType: "agent", principalId: fixture.agentId,
    status: "active", membershipRole: "member" });
  await server.db.insert(principalPermissionGrants).values({ companyId: fixture.companyId, principalType: "agent",
    principalId: fixture.agentId, permissionKey: "joins:approve" });
  for (let index = 0; index < 3; index++) {
    const [invite] = await server.db.insert(invites).values({ companyId: fixture.companyId, tokenHash: randomUUID(),
      expiresAt: new Date(Date.now() + 3_600_000) }).returning();
    await server.db.insert(joinRequests).values({ inviteId: invite!.id, companyId: fixture.companyId, requestType: "agent",
      requestIp: "127.0.0.1", agentName: `Applicant ${index}`, capabilities: "d".repeat(20_000) });
  }
  const read = (offsetBytes: number) => call(fixture.authority, { operationId: "GET /api/companies/{companyId}/join-requests",
    responseText: { offsetBytes, limitBytes: PAGE } });
  const pages = [await read(0), await read(PAGE), await read(PAGE)];
  for (const page of pages) {
    expect(page).toMatchObject({ ok: true, status: 200 });
    expect(page.responseText.totalBytes).toBeGreaterThan(60_000);
    expect(page.artifact).toBeUndefined();
    expect(page.savedAt).toBeUndefined();
  }
  expect(answers(`/api/companies/${fixture.companyId}/join-requests`)).toBe(3);
  expect(await savedReads(fixture.companyId)).toHaveLength(0);
});

it.each(["object deleted", "record deleted", "bytes changed", "object cut short"])("reads fresh, without an error, when the saved file is damaged (%s)", async damage => {
  const fixture = await server.fixture();
  await addComments(fixture, ["e".repeat(120_000)]);
  const first = await readComments(fixture.authority, fixture.issueId, 0);
  const second = await readComments(fixture.authority, fixture.issueId, PAGE);
  const expected = await storedBytes(first.artifact!.artifactId);
  const [saved] = await savedReads(fixture.companyId);
  if (damage === "object deleted") await server.storage.deleteObject(fixture.companyId, saved!.objectKey);
  else if (damage === "record deleted") await server.db.delete(assets).where(eq(assets.id, saved!.id));
  // The size stays the same, so only the content can show this one.
  else if (damage === "bytes changed") await writeFile(storedPath(saved!.objectKey), Buffer.alloc(expected.length, "x"));
  else await writeFile(storedPath(saved!.objectKey), expected.subarray(0, PAGE + 10));
  const rest = await readOn(fixture.authority, fixture.issueId, second);
  expect(Buffer.from([first, second, ...rest].map(page => page.data).join("")).equals(expected)).toBe(true);
  expect(rest.map(page => Boolean(page.savedAt))).toEqual(rest.map((_, index) => index > 0));
  expect(rest[0]!.artifact!.artifactId).not.toBe(first.artifact!.artifactId);
  expect(await storedBytes(rest[0]!.artifact!.artifactId)).toEqual(expected);
  expect(answers(commentsPath(fixture.issueId))).toBe(2);
});

it.each(["every byte", "the last byte"])("never sends a fresh first page on to a damaged file (%s changed)", async damage => {
  const fixture = await server.fixture();
  await addComments(fixture, ["l".repeat(120_000)]);
  const before = await readComments(fixture.authority, fixture.issueId, 0);
  const expected = await storedBytes(before.artifact!.artifactId);
  const [saved] = await savedReads(fixture.companyId);
  // The size stays the same, and no page or download has met the damage yet.
  const kept = damage === "every byte" ? 0 : expected.length - 1;
  await writeFile(storedPath(saved!.objectKey), Buffer.concat([expected.subarray(0, kept), Buffer.alloc(expected.length - kept, "x")]));
  const first = await readComments(fixture.authority, fixture.issueId, 0);
  expect(first).toMatchObject({ ok: true, artifact: { sha256: before.artifact!.sha256 } });
  expect((await storedBytes(first.artifact!.artifactId)).equals(expected)).toBe(true);
  expect(first.artifact!.artifactId).not.toBe(before.artifact!.artifactId);
  const rest = await readOn(fixture.authority, fixture.issueId, first);
  expect(Buffer.from([first, ...rest].map(page => page.data).join("")).equals(expected)).toBe(true);
  expect(rest.every(page => page.savedAt)).toBe(true);
  expect(answers(commentsPath(fixture.issueId))).toBe(2);
});

it("stops reading a saved page at the bytes it asked for, and then reads fresh", async () => {
  const fixture = await server.fixture();
  await addComments(fixture, ["m".repeat(120_000)]);
  const first = await readComments(fixture.authority, fixture.issueId, 0);
  const file = first.artifact!;
  const chunk = 64 * 1024;
  let asked = 0, sent = 0;
  // The headers promise the range that was asked for. The body goes on far beyond it.
  network.mockImplementationOnce(async (_url, init) => {
    const range = new Headers(init?.headers).get("range")!.slice("bytes=".length);
    const [start, end] = range.split("-").map(Number);
    asked = end! - start! + 1;
    return new Response(new ReadableStream({ pull(controller) {
      if (sent >= 16 * 1024 * 1024) return controller.close();
      sent += chunk;
      controller.enqueue(new Uint8Array(chunk));
    } }), { status: 206, headers: { etag: `"${file.sha256}"`, "content-range": `bytes ${range}/${file.byteSize}` } });
  });
  const second = await readComments(fixture.authority, fixture.issueId, PAGE);
  expect(second).toMatchObject({ ok: true, status: 200, responseText: { offsetBytes: PAGE } });
  expect(second.savedAt).toBeUndefined();
  expect(first.data + second.data).toBe((await storedBytes(file.artifactId)).subarray(0, 2 * PAGE).toString());
  expect(asked).toBeGreaterThan(0);
  expect(sent).toBeLessThanOrEqual(asked + 2 * chunk);
});

it.runIf(process.platform === "linux")("saves a new file after a download has found the saved one damaged", async () => {
  const fixture = await server.fixture();
  await addComments(fixture, ["f".repeat(60_000)]);
  const authority = restarted(fixture, { workspaceRoot: fixture.workspace });
  const first = await readComments(authority, fixture.issueId, 0);
  const expected = await storedBytes(first.artifact!.artifactId);
  const [saved] = await savedReads(fixture.companyId);
  await writeFile(storedPath(saved!.objectKey), Buffer.alloc(expected.length, "x"));
  const download = ({ artifactId, byteSize, sha256 }: Artifact) => authority.execute({ tool: "download_artifact", callId: randomUUID(),
    arguments: { artifactId, byteSize, sha256, destination: "comments.json" } });
  await expect(download(first.artifact!)).rejects.toThrow("Artifact content does not match its saved identity");
  const again = await readComments(authority, fixture.issueId, 0);
  expect(await download(again.artifact!)).toMatchObject({ outcome: "completed" });
  expect((await readFile(join(fixture.workspace, "comments.json"))).equals(expected)).toBe(true);
});

it("names the file it has when a fresh read brings the same bytes, gives the reservation back and still charges the run", async () => {
  const fixture = await server.fixture();
  await addComments(fixture, ["g".repeat(60_000)]);
  const charged = async () => ((await server.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, fixture.runId)))[0]!
    .resultJson as Record<string, unknown>).apiResponseCaptureBytes;
  const uploads = vi.spyOn(server.storage, "putFile");
  try {
    const first = await readComments(fixture.authority, fixture.issueId, 0);
    const [reservation] = await reservations(fixture.companyId);
    const again = await call(fixture.authority, { operationId: COMMENTS, pathParams: { id: fixture.issueId } });
    expect(again.artifact).toEqual(first.artifact);
    expect(answers(commentsPath(fixture.issueId))).toBe(2);
    expect(uploads).toHaveBeenCalledTimes(1);
    expect(await savedReads(fixture.companyId)).toHaveLength(1);
    expect(await reservations(fixture.companyId)).toEqual([reservation]);
    // The answer was made and carried twice. Only pages from the saved file are free.
    expect(await charged()).toBe(2 * first.artifact!.byteSize);
    expect(await readComments(fixture.authority, fixture.issueId, PAGE)).toMatchObject({ ok: true, savedAt: expect.any(String) });
    expect(await charged()).toBe(2 * first.artifact!.byteSize);
    // A file that is gone is not named again.
    const [saved] = await savedReads(fixture.companyId);
    await server.storage.deleteObject(fixture.companyId, saved!.objectKey);
    const replaced = await readComments(fixture.authority, fixture.issueId, 0);
    expect(replaced.artifact).toMatchObject({ sha256: first.artifact!.sha256 });
    expect((await storedBytes(replaced.artifact!.artifactId)).length).toBe(first.artifact!.byteSize);
    await addComments(fixture, ["one more"]);
    expect((await readComments(fixture.authority, fixture.issueId, 0)).artifact!.sha256).not.toBe(first.artifact!.sha256);
    expect(uploads).toHaveBeenCalledTimes(3);
  } finally { uploads.mockRestore(); }
});

it("does not let a kept mutation result and a read share one file", async () => {
  const fixture = await server.fixture();
  await server.db.update(projects).set({ description: "h".repeat(40_000) }).where(eq(projects.id, fixture.projectId));
  const pathParams = { id: fixture.projectId };
  const write = () => call(fixture.authority, { operationId: "PATCH /api/projects/{id}", pathParams, body: { name: "Aurora" } });
  const written = await write();
  const read = await call(fixture.authority, { operationId: "GET /api/projects/{id}", pathParams });
  expect(read.artifact!.sha256).toBe(written.artifact!.sha256);
  expect(read.artifact!.artifactId).not.toBe(written.artifact!.artifactId);
  const [saved, ...others] = await savedReads(fixture.companyId);
  expect(others).toEqual([]);
  expect(saved!.id).toBe(read.artifact!.artifactId);
});

it("does not continue a newer, smaller answer from an older file", async () => {
  const fixture = await server.fixture();
  await addComments(fixture, ["i".repeat(60_000)]);
  await readComments(fixture.authority, fixture.issueId, 0);
  await server.db.update(issueComments).set({ body: "j".repeat(15_000) }).where(eq(issueComments.issueId, fixture.issueId));
  const first = await readComments(fixture.authority, fixture.issueId, 0, 8192);
  expect(first.artifact).toBeUndefined();
  const second = await readComments(fixture.authority, fixture.issueId, 8192);
  expect(second.savedAt).toBeUndefined();
  expect(JSON.parse(first.data + second.data)).toMatchObject([{ body: "j".repeat(15_000) }]);
});
