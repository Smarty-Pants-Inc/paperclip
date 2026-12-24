import { randomUUID } from "node:crypto";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { eq } from "drizzle-orm";
import {
  DATABASE_WORK_CHANNEL,
  enableRegisteredDatabaseWorkNotifications,
  receiveDatabaseWorkNotification,
} from "@paperclipai/db/work-signals";
import { activityLog, companies, createDb, externalObjectMentions, externalObjects, issues } from "@paperclipai/db";
import { recognizeLinkPreview } from "@paperclipai/shared";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { externalObjectService } from "../services/external-objects.js";
import { ghFetch } from "../services/github-fetch.js";
import { createGitHubLinkPreviewProvider } from "../services/github-link-preview.js";
import { createPullRequestMergeStateResolver } from "../services/github-pull-request-merge.js";

const support = await getEmbeddedPostgresTestSupport();
const describeWithDatabase = support.supported ? describe : describe.skip;
const MINUTE = 60_000;
const HOUR = 60 * MINUTE;

type Question = { window: number; credential: string; path: string; answered: boolean };

/** A made-up GitHub: 60 answers per credential and window of an hour, a refusal for each further question. */
function madeUpGitHub(start: number, limit = 60) {
  const questions: Question[] = [];
  const windowOf = (at: number) => Math.floor((at - start) / HOUR);
  const fetch = async (url: string, init?: RequestInit) => {
    const credential = new Headers(init?.headers).get("authorization") ?? "anonymous";
    const path = new URL(url).pathname;
    if (path === "/graphql") return Response.json({ data: { repository: { pullRequest: { mergeQueueEntry: null } } } });
    const window = windowOf(Date.now());
    const used = questions.filter(entry => entry.window === window && entry.credential === credential && entry.answered).length;
    const answered = used < limit;
    questions.push({ window, credential, path, answered });
    const headers = {
      "x-ratelimit-remaining": String(Math.max(0, limit - used - 1)),
      "x-ratelimit-reset": String((start + (window + 1) * HOUR) / 1000),
    };
    return answered
      ? Response.json({ state: "open", title: "Made up", updated_at: "2026-01-01T00:00:00Z" }, { headers })
      : new Response("", { status: 403, headers: { ...headers, "retry-after": "60" } });
  };
  return { fetch, questions, in: (window: number, credential = "anonymous") =>
    questions.filter(entry => entry.window === window && entry.credential === credential) };
}

describeWithDatabase("links to GitHub while GitHub refuses", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const cleanups: Array<() => Promise<unknown> | void> = [];
  const start = Math.ceil(Date.now() / HOUR) * HOUR;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-github-links-rest-");
    db = createDb(database.connectionString, { maxConnections: 4 });
  }, 90_000);

  afterEach(async () => {
    for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
    vi.unstubAllGlobals();
    vi.useRealTimers();
    await db.delete(activityLog);
    await db.delete(externalObjectMentions);
    await db.delete(externalObjects);
    await db.delete(issues);
    await db.delete(companies);
  });

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await database?.cleanup();
  });

  async function companyWithLinks(count: number, link: { providerKey: string; objectType: string } = { providerKey: "github", objectType: "pull_request" }) {
    const companyId = randomUUID();
    const issueId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Made up", issuePrefix: `L${companyId.slice(0, 6).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false });
    await db.insert(issues).values({ id: issueId, companyId, title: "Links", status: "todo", priority: "medium" });
    const objects = await db.insert(externalObjects).values(Array.from({ length: count }, (_, index) => ({
      companyId, ...link, externalId: `acme/app#pull/${index + 1}`,
      sanitizedCanonicalUrl: `https://github.com/acme/app/pull/${index + 1}`,
      canonicalIdentityHash: randomUUID(), displayTitle: `acme/app#${index + 1}`,
      statusCategory: "unknown" as const, statusTone: "neutral" as const, liveness: "unknown" as const,
      nextRefreshAt: new Date(start - MINUTE),
    }))).returning({ id: externalObjects.id });
    await db.insert(externalObjectMentions).values(objects.map(object => ({
      companyId, sourceIssueId: issueId, sourceKind: "description" as const, objectId: object.id, ...link,
    })));
    return { companyId, issueId, objectIds: objects.map(object => object.id) };
  }

  /** One server process: its own connections, its own queue, woken by the other's notifications. */
  async function server(options: NonNullable<Parameters<typeof externalObjectService>[1]>) {
    const own = createDb(database.connectionString, { maxConnections: 4 });
    const calls: string[] = [];
    const client = own.$client as unknown as { unsafe: (...args: unknown[]) => unknown };
    const unsafe = client.unsafe.bind(client);
    client.unsafe = (...args) => { calls.push(String(args[0])); return unsafe(...args); };
    const errors: unknown[] = [];
    const disable = enableRegisteredDatabaseWorkNotifications(own, () => "controller");
    const listening = await own.$client.listen(DATABASE_WORK_CHANNEL, payload => receiveDatabaseWorkNotification(own, payload));
    const coordinator = createDeliveryWorkCoordinator({ owner: own, crossProcessQueues: true, canRun: () => true,
      onError: error => errors.push(error) });
    const service = externalObjectService(own, options);
    const work = service.registerRefreshWork(coordinator, () => true);
    cleanups.push(async () => {
      await coordinator.stop();
      await listening.unlisten();
      disable();
      await own.$client.end({ timeout: 1 });
      expect(errors).toEqual([]);
    });
    return {
      db: own, service, work, calls,
      claims: () => calls.filter(query => /^\s*update "external_objects" set "refresh_started_at"/.test(query)).length,
      state: () => ({ ...work.reconciliationSnapshot(), wakeInMs: (coordinator.nextWakeAt() ?? Infinity) - Date.now(), calls: calls.length }),
      nextWakeAt: () => coordinator.nextWakeAt() ?? Infinity,
      quiet: () => work.reconciliationSnapshot().reconciled && (coordinator.nextWakeAt() ?? Infinity) > Date.now(),
    };
  }

  type Server = Awaited<ReturnType<typeof server>>;
  // Only the calendar is made up; the queues' own timers and the database run in real time.
  async function settled(servers: Server[]) {
    for (const until = performance.now() + 120_000; !servers.every(entry => entry.quiet());) {
      if (performance.now() > until) throw new Error(`Not quiet: ${JSON.stringify(servers.map(entry => entry.state()))}`);
      await new Promise(resolve => setTimeout(resolve, 2));
    }
  }
  /** Moves the calendar from one deadline of the queues to the next, and lets each of them run. */
  async function passUntil(servers: Server[], until: number) {
    for (;;) {
      const next = Math.min(until, ...servers.map(entry => entry.nextWakeAt()));
      // A timer is armed in real time: arm it again right before its deadline instead of waiting for it.
      vi.setSystemTime(Math.max(Date.now(), next - 1));
      for (const entry of servers) entry.work.wake();
      await settled(servers);
      vi.setSystemTime(next);
      await settled(servers);
      if (next === until) return;
    }
  }

  it("asks no more than GitHub answers, claims nothing while it waits, and every link has its turn", async () => {
    const { objectIds } = await companyWithLinks(200);
    vi.useFakeTimers({ toFake: ["Date"], now: start });
    const github = madeUpGitHub(start);
    const options = { github: { fetch: github.fetch, tokenProvider: () => null } };
    const servers = [await server(options), await server(options)];
    await settled(servers);

    await passUntil(servers, start + HOUR - MINUTE);
    const numbers = { questions: github.questions.length, claims: servers.reduce((sum, entry) => sum + entry.claims(), 0),
      calls: servers.reduce((sum, entry) => sum + entry.calls.length, 0) };
    console.info(`[one hour, two servers, 200 links] ${JSON.stringify(numbers)}`);
    expect(github.questions.length).toBeGreaterThanOrEqual(60);
    expect(github.questions.length).toBeLessThanOrEqual(62);
    // Two servers may try for the same link; a claim beyond that would have been made during the pause.
    expect(numbers.claims).toBeLessThanOrEqual(2 * 62);

    for (let window = 1; window < 4; window++) {
      await passUntil(servers, start + (window + 1) * HOUR - MINUTE);
      expect(github.in(window).length).toBeLessThanOrEqual(62);
    }
    const answered = new Set(github.questions.filter(entry => entry.answered).map(entry => entry.path));
    expect(answered.size).toBe(objectIds.length);
  }, 900_000);

  /** One link refused, so that the pause holds. */
  async function refusedOnce(limit = 0) {
    const links = await companyWithLinks(1);
    vi.useFakeTimers({ toFake: ["Date"], now: start });
    const github = madeUpGitHub(start, limit);
    // Its own handle is its own server: the pause of one case does not reach the next.
    const own = createDb(database.connectionString, { maxConnections: 2 });
    cleanups.push(() => own.$client.end({ timeout: 1 }));
    const service = externalObjectService(own, { github: { fetch: github.fetch, tokenProvider: () => null } });
    await service.refreshObject(links.objectIds[0]!, { companyId: links.companyId });
    expect(github.questions).toHaveLength(1);
    return { ...links, own, github, service };
  }

  it("tells a person who refreshes a link by hand the wait at once, without a question", async () => {
    const { github, service } = await refusedOnce();
    const other = await companyWithLinks(1);
    vi.setSystemTime(start + 10 * MINUTE);

    const [result] = await service.refreshIssueObjects(other.issueId, { companyId: other.companyId });
    expect(result).toMatchObject({ reason: "rate_limited", object: { liveness: "rate_limited" } });
    expect(result!.object.nextRefreshAt).toEqual(new Date(start + HOUR));
    expect(github.questions).toHaveLength(1);

    vi.setSystemTime(start + HOUR);
    await service.refreshObject(other.objectIds[0]!, { companyId: other.companyId });
    expect(github.questions).toHaveLength(2);
  });

  it("stops neither another credential nor another provider, and a new token ends the wait within a minute", async () => {
    const refused = await companyWithLinks(1);
    const allowed = await companyWithLinks(1);
    const elsewhere = await companyWithLinks(1, { providerKey: "made-up", objectType: "ticket" });
    vi.useFakeTimers({ toFake: ["Date"], now: start });
    const github = madeUpGitHub(start, 1);
    const tokens = new Map<string, string>([[allowed.companyId, "token-a"]]);
    const elsewhereAsked = vi.fn(async () => ({ ok: true as const,
      snapshot: { statusCategory: "open" as const, statusTone: "info" as const, ttlSeconds: 300 } }));
    const only = await server({
      github: { fetch: github.fetch, tokenProvider: companyId => tokens.get(companyId) ?? null },
      resolvers: [{ providerKey: "made-up", objectType: "ticket", resolve: elsewhereAsked }],
    });
    await settled([only]);
    expect(github.in(0)).toHaveLength(1);
    expect(github.in(0, "Bearer token-a")).toHaveLength(1);
    expect(elsewhereAsked).toHaveBeenCalledTimes(1);

    // The only answer of the window is spent: both GitHub credentials rest, the other provider goes on.
    await passUntil([only], start + 20 * MINUTE);
    expect(github.questions).toHaveLength(2);
    expect(elsewhereAsked).toHaveBeenCalledTimes(5);

    tokens.set(refused.companyId, "token-b");
    await passUntil([only], start + 22 * MINUTE);
    expect(github.in(0, "Bearer token-b")).toHaveLength(1);
    expect((await db.select().from(externalObjects).where(eq(externalObjects.companyId, refused.companyId)))[0]!.liveness).toBe("fresh");
  });

  it("holds back no comment, review or publishing, and no merge check with another credential", async () => {
    const { own, github, companyId } = await refusedOnce();
    // Sending comments and reviews, and publishing, take this road.
    vi.stubGlobal("fetch", async () => Response.json({ sent: true }));
    expect(await (await ghFetch("https://api.github.com/repos/acme/app/issues/1/comments", { method: "POST", body: "{}" })).json())
      .toEqual({ sent: true });
    const state = createPullRequestMergeStateResolver(own, { fetch: github.fetch, tokenProvider: () => "token-a" });
    await state(companyId, { host: "github.com", owner: "acme", repo: "app", number: 1 });
    expect(github.in(0, "Bearer token-a")).toHaveLength(1);
  });

  it("asks one question after the wait, and rests again when that one is refused", async () => {
    await companyWithLinks(5);
    vi.useFakeTimers({ toFake: ["Date"], now: start });
    const github = madeUpGitHub(start, 0);
    const only = await server({ github: { fetch: github.fetch, tokenProvider: () => null } });
    await settled([only]);
    expect(github.in(0)).toHaveLength(1);
    await passUntil([only], start + HOUR + MINUTE);
    expect(github.in(0)).toHaveLength(1);
    expect(github.in(1)).toHaveLength(1);
  });

  /** One server of its own whose GitHub answers with `answer`. */
  function serverWith(answer: (path: string, credential: string | null) => Response | Promise<Response>, tokenProvider: () => string | null = () => null) {
    const asked: string[] = [];
    const fetch = async (url: string, init?: RequestInit) => {
      const path = new URL(url).pathname;
      asked.push(path);
      return answer(path, new Headers(init?.headers).get("authorization"));
    };
    const own = createDb(database.connectionString, { maxConnections: 4 });
    cleanups.push(() => own.$client.end({ timeout: 1 }));
    return { asked, service: externalObjectService(own, { github: { fetch, tokenProvider } }) };
  }

  it("asks for a repository that the credential can't see once in five minutes for all its links, and at once with a new token", async () => {
    const { companyId, objectIds } = await companyWithLinks(4);
    vi.useFakeTimers({ toFake: ["Date"], now: start });
    let token: string | null = null;
    const { asked, service } = serverWith((_path, credential) => credential
      ? Response.json({ state: "closed", merged: true, title: "Made up", updated_at: "2026-01-01T00:00:00Z" }) : new Response(null, { status: 404 }), () => token);
    const refresh = (link: number) => service.refreshObject(objectIds[link]!, { companyId });

    expect((await refresh(0)).object).toMatchObject({ liveness: "auth_required", nextRefreshAt: new Date(start + 5 * MINUTE) });
    expect(asked).toEqual(["/repos/acme/app/pulls/1", "/repos/acme/app"]);
    vi.setSystemTime(start + 4 * MINUTE);
    expect((await refresh(1)).object).toMatchObject({ liveness: "auth_required" });
    expect(asked).toHaveLength(2);
    vi.setSystemTime(start + 5 * MINUTE);
    await refresh(2);
    expect(asked.slice(2)).toEqual(["/repos/acme/app/pulls/3", "/repos/acme/app"]);
    token = "token-a";
    expect((await refresh(3)).object).toMatchObject({ liveness: "fresh", statusKey: "merged" });
  });

  it("waits until the later of two refusals ends, also when that one arrives first", async () => {
    const { companyId, objectIds } = await companyWithLinks(3);
    vi.useFakeTimers({ toFake: ["Date"], now: start });
    let refuseShortly = (_answer: Response) => {};
    const short = new Promise<Response>(resolve => { refuseShortly = resolve; });
    const { asked, service } = serverWith(path => path.endsWith("/pulls/1") ? short
      : new Response("", { status: 403, headers: { "x-ratelimit-remaining": "0", "x-ratelimit-reset": String((start + 10 * MINUTE) / 1000) } }));
    const refresh = (link: number) => service.refreshObject(objectIds[link]!, { companyId });

    const first = refresh(0);
    // vi.waitFor would move the calendar.
    while (!asked.length) await new Promise(resolve => setTimeout(resolve, 2));
    expect((await refresh(1)).object.nextRefreshAt).toEqual(new Date(start + 10 * MINUTE));
    refuseShortly(new Response("", { status: 429, headers: { "retry-after": "60" } }));
    await first;
    vi.setSystemTime(start + 2 * MINUTE);
    expect((await refresh(2)).object).toMatchObject({ liveness: "rate_limited", nextRefreshAt: new Date(start + 10 * MINUTE) });
    expect(asked).toHaveLength(2);
  });

  it("holds back the preview of a link and a merge check with the same credential", async () => {
    const { own, github, companyId } = await refusedOnce();
    const options = { fetch: github.fetch, tokenProvider: () => null };
    const preview = await createGitHubLinkPreviewProvider(own, options).resolve(recognizeLinkPreview("https://github.com/acme/app/pull/2")!,
      { companyId, userId: null }, new AbortController().signal);
    expect(preview.preview).toBeNull();
    await createPullRequestMergeStateResolver(own, options)(companyId, { host: "github.com", owner: "acme", repo: "app", number: 3 });
    expect(github.questions).toHaveLength(1);
  });
});
