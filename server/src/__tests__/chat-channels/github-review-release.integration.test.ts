import { createHash } from "node:crypto";
import { and, asc, eq, isNotNull } from "drizzle-orm";
import { beforeAll, describe, expect, it, vi } from "vitest";
import {
  chatActions,
  chatEndpoints,
  chatGitHubReleaseAlarms,
  chatGitHubReleaseEdges,
  chatGitHubReleaseHeadClaims,
  chatGitHubReleaseIntents,
  chatGitHubReleasePolicyApplications,
  chatGitHubReleases,
  chatGitHubReleaseTransfers,
  heartbeatRuns,
} from "@paperclipai/db";
vi.mock("@chat-adapter/telegram", async (importOriginal) => {
  const candidate = process.env.PAPERCLIP_TELEGRAM_STOP_ADAPTER_MODULE;
  return candidate ? import(/* @vite-ignore */ candidate) : importOriginal();
});
import { githubChatReviewService } from "../../services/chat-github-reviews.js";
import { githubReviewCheckService } from "../../services/chat-github-checks.js";
import { githubAutomaticReviewEvent } from "../../services/chat-github-events.js";
import { githubReleaseService } from "../../services/chat-channels/github/release-service.js";
import { stageGitHubReleaseWork } from "../../services/chat-channels/github/release-ledger.js";
import { type TestDb, describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

const REPO = "https://api.github.com/repos/paperclipai/paperclip";
const POLICY_FILE = ".github/review-release-policy.json";
const PATH = "native-review";
const BOT_USER_ID = 7_000_001;
const sha = (seed: string) => createHash("sha1").update(seed).digest("hex");

type Run = { id: number; name: string; head_sha: string; status: string; conclusion: string | null;
  completed_at: string | null; external_id: string; app: { id: number }; output: { title: string }; html_url: string };
type FakePull = { number: number; state: string; draft: boolean; node_id: string; head: string; base: string;
  labels: string[]; files: string[] };

/** A GitHub repository held in memory: pulls, issue events, check runs, labels and the policy files. */
function fakeRepository(appId: number, botLogin: string) {
  const pulls = new Map<number, FakePull>();
  const events = new Map<number, Array<{ id: number; event: string; actor: { id: number }; label?: { name: string } }>>();
  const runs: Run[] = [];
  const requests: Array<{ method: string; url: string }> = [];
  const faults: Array<{ match: (method: string, url: string) => boolean; respond: () => Response }> = [];
  let nextEvent = 1000, nextRun = 5000, clock = Date.parse("2026-01-01T00:00:00Z");
  const blobs = { a: sha("policy-a"), b: sha("policy-b") };
  const policy = { tip: sha("tip-1"), blob: blobs.a, history: [sha("tip-1")] };
  const projection = (blob: string) => ({
    format: "review-release-policy/1",
    source: { path: ".mergify.yml", blobSha: blob },
    releasers: [{ name: "paperclip", appId, botUserId: BOT_USER_ID }],
    bases: { master: { hold: { labels: ["hold"] }, excludedPaths: [{ name: "reviewed-elsewhere", files: ["docs/**"], portable: true }],
      release: { path: PATH, label: "native-review", required: ["Paperclip Review"],
        releaser: { appId, botUserId: BOT_USER_ID }, portable: true } } },
  });
  const pullJson = (pull: FakePull) => ({ number: pull.number, state: pull.state, draft: pull.draft, node_id: pull.node_id,
    changed_files: pull.files.length, head: { sha: pull.head, repo: { full_name: "paperclipai/paperclip" } },
    base: { ref: pull.base, sha: sha("base"), repo: { id: 97531, private: false, visibility: "public" } },
    labels: pull.labels.map(name => ({ name })), user: { id: 42, login: "octocat", type: "User" }, title: "Change", body: "" });
  const event = (number: number, name: string, actor: number, label?: string) => {
    const list = events.get(number) ?? [];
    list.push({ id: ++nextEvent, event: name, actor: { id: actor }, ...(label ? { label: { name: label } } : {}) });
    events.set(number, list);
  };
  const json = (body: unknown, status = 200) => Response.json(body, { status });
  const fetch = async (input: RequestInfo | URL, init?: RequestInit): Promise<Response | undefined> => {
    const url = String(input);
    const method = init?.method ?? "GET";
    const fault = faults.findIndex(item => item.match(method, url));
    if (fault >= 0) {
      requests.push({ method, url });
      return faults.splice(fault, 1)[0]!.respond();
    }
    const body = init?.body ? JSON.parse(String(init.body)) : undefined;
    if (url === `https://api.github.com/users/${encodeURIComponent(botLogin)}`)
      return json({ id: BOT_USER_ID, type: "Bot", login: botLogin });
    if (url === "https://api.github.com/graphql") {
      requests.push({ method, url });
      const pull = [...pulls.values()].find(item => item.node_id === body.variables.id)!;
      const ready = String(body.query).includes("markPullRequestReadyForReview");
      pull.draft = !ready;
      event(pull.number, ready ? "ready_for_review" : "convert_to_draft", BOT_USER_ID);
      return json({ data: { [ready ? "markPullRequestReadyForReview" : "convertPullRequestToDraft"]: { pullRequest: { isDraft: !ready } } } });
    }
    if (!url.startsWith(REPO)) return undefined;
    const path = url.slice(REPO.length);
    let match: RegExpExecArray | null;
    if (path === "") return json({ default_branch: "master" });
    if (path === "/branches/master") return json({ commit: { sha: policy.tip } });
    if (path === `/contents/${POLICY_FILE.split("/").map(encodeURIComponent).join("/")}?ref=${policy.tip}`)
      return json({ encoding: "base64", content: Buffer.from(JSON.stringify(projection(policy.blob))).toString("base64") });
    if (path === `/contents/.mergify.yml?ref=${policy.tip}`) return json({ sha: policy.blob });
    if (path === "/commits?sha=master&path=.mergify.yml&per_page=100") return json(policy.history.map(item => ({ sha: item })));
    if ((match = /^\/commits\/([0-9a-f]{40})\/check-suites/.exec(path))) return json({ total_count: 3 });
    if ((match = /^\/commits\/([0-9a-f]{40})\/check-runs\?check_name=([^&]+)/.exec(path))) {
      const name = decodeURIComponent(match[2]!);
      return json({ check_runs: runs.filter(run => run.head_sha === match![1] && run.name === name) });
    }
    if (path === "/check-runs" && method === "POST") {
      requests.push({ method, url });
      clock += 1000;
      const run: Run = { id: ++nextRun, name: body.name, head_sha: body.head_sha, status: body.status,
        conclusion: body.conclusion ?? null, completed_at: body.status === "completed" ? new Date(clock).toISOString() : null,
        external_id: body.external_id, app: { id: appId }, output: { title: body.output?.title ?? "" },
        html_url: `https://github.com/checks/${nextRun}` };
      runs.push(run);
      return json(run, 201);
    }
    if ((match = /^\/check-runs\/([0-9]+)$/.exec(path)) && method === "PATCH") {
      requests.push({ method, url });
      clock += 1000;
      const run = runs.find(item => item.id === Number(match![1]))!;
      Object.assign(run, { status: body.status, conclusion: body.conclusion ?? null, external_id: body.external_id,
        completed_at: body.status === "completed" ? new Date(clock).toISOString() : null, output: { title: body.output?.title ?? "" } });
      return json(run);
    }
    if (path.startsWith("/pulls?state=open"))
      return json([...pulls.values()].filter(pull => pull.state === "open").map(pullJson));
    if ((match = /^\/pulls\/([0-9]+)$/.exec(path))) {
      const pull = pulls.get(Number(match[1]));
      return pull ? json(pullJson(pull)) : json({ message: "Not Found" }, 404);
    }
    if ((match = /^\/pulls\/([0-9]+)\/files\?/.exec(path)))
      return json(pulls.get(Number(match[1]))!.files.map(filename => ({ filename, status: "modified",
        patch: "@@ -1 +1 @@\n-old\n+new" })));
    if ((match = /^\/issues\/([0-9]+)\/events\?/.exec(path)))
      return json(path.includes("page=1") ? events.get(Number(match[1])) ?? [] : []);
    if ((match = /^\/issues\/([0-9]+)\/labels$/.exec(path)) && method === "POST") {
      requests.push({ method, url });
      const pull = pulls.get(Number(match[1]))!;
      for (const name of body.labels as string[]) if (!pull.labels.includes(name)) pull.labels.push(name);
      return json(pull.labels.map(name => ({ name })));
    }
    if ((match = /^\/issues\/([0-9]+)\/labels\/(.+)$/.exec(path)) && method === "DELETE") {
      requests.push({ method, url });
      const pull = pulls.get(Number(match[1]))!;
      pull.labels = pull.labels.filter(name => name !== decodeURIComponent(match![2]!));
      return json(pull.labels.map(name => ({ name })));
    }
    return undefined;
  };
  return {
    pulls, runs, requests, policy, blobs, fetch, event, events: (number: number) => events.get(number) ?? [],
    addPull(number: number, head: string, labels = ["Native-Review"], files = ["src/math.ts"]) {
      const pull = { number, state: "open", draft: true, node_id: `PR_${number}`, head, base: "master", labels, files };
      pulls.set(number, pull);
      return pull;
    },
    fail(match: (method: string, url: string) => boolean, respond: () => Response) { faults.push({ match, respond }); },
    writes: () => requests.filter(item => item.method !== "GET"),
  };
}

describeEmbeddedPostgres("chat channels: github review release step", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const gh = createGitHubHarness(h);
  const rev = createGitHubReviewHarness(h, gh);

  async function releaseFixture(options: { mode?: "off" | "watch" | "release"; readyMarks?: boolean } = {}) {
    const f = await rev.toolReplyFixture("github:paperclipai/paperclip:418");
    await db.update(chatEndpoints).set({ status: "active" }).where(eq(chatEndpoints.id, f.endpoint.id));
    const [endpoint] = await db.select().from(chatEndpoints).where(eq(chatEndpoints.id, f.endpoint.id));
    const appId = Number(endpoint!.botExternalId);
    const github = fakeRepository(appId, endpoint!.botUsername!);
    const head = sha("head-1");
    github.addPull(418, head);
    f.setSupplementalProviderFetch(github.fetch);
    const config = await f.management.configuration(f.endpoint.id, "owner-user");
    await f.management.saveConfiguration(f.endpoint.id, { expectedRevision: config.revision, configuration: {
      ...config.configuration,
      repositories: { "97531": {
        reviewDrafts: true, ratingThreshold: 3, events: ["opened", "synchronize", "reopened", "mention", "comment"],
        ...(options.mode === "off" ? {} : { release: { mode: options.mode ?? "release", policyFile: POLICY_FILE,
          paths: [{ base: "master", path: PATH }], readyMarks: options.readyMarks ?? true } }),
      } },
    } }, "owner-user");
    const reviews = githubChatReviewService(db, f.providerFetch);
    const releases = githubReleaseService(db, f.providerFetch);
    const assessment = (commit: string, score = 5) => ({ reviewedCommit: commit, score, complete: true,
      summary: "Reviewed the change", rationale: "The change is small and covered",
      coverage: { reviewedPaths: ["src/math.ts"], omittedPaths: [], limitations: [] }, findings: [] });
    /** Publishes a passing assessment through Paperclip Review's own publication path. */
    let session = f.session;
    /** A later agent run on the same task, which may submit a new assessment. */
    const nextRun = async () => {
      const [current] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, session.runId));
      await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, session.runId));
      const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId,
        status: "running", runtimeMode: "native", contextSnapshot: current!.contextSnapshot }).returning();
      session = { ...session, runId: run!.id };
    };
    const publishPass = async (commit = head, key = "pass", score = 5) => {
      await reviews.execute(session, "begin_review", { reviewedCommit: commit });
      return reviews.execute(session, "submit_review", assessment(commit, score), key);
    };
    /** Runs every due release work item until none is due. */
    const drain = async (limit = 60) => {
      for (let i = 0; i < limit; i++) if (!(await releases.processPending())) return i;
      throw new Error("release work did not settle");
    };
    const live = async () => (await db.select().from(chatGitHubReleases).where(eq(chatGitHubReleases.endpointId, f.endpoint.id))
      .orderBy(asc(chatGitHubReleases.createdAt)));
    const intents = async () => db.select().from(chatGitHubReleaseIntents)
      .where(eq(chatGitHubReleaseIntents.endpointId, f.endpoint.id)).orderBy(asc(chatGitHubReleaseIntents.createdAt));
    const alarms = async () => db.select().from(chatGitHubReleaseAlarms).where(eq(chatGitHubReleaseAlarms.endpointId, f.endpoint.id));
    /** Makes every saved backoff due now, so one test drives the bounded reads. */
    const elapse = async () => {
      await db.update(chatGitHubReleaseIntents).set({ nextReadAt: new Date(0) })
        .where(and(eq(chatGitHubReleaseIntents.endpointId, f.endpoint.id), isNotNull(chatGitHubReleaseIntents.nextReadAt)));
      const rows = await db.select().from(chatActions).where(and(eq(chatActions.endpointId, f.endpoint.id),
        eq(chatActions.kind, "github_review_release")));
      for (const row of rows) if (row.result?.retryAt)
        await db.update(chatActions).set({ result: { ...row.result, retryAt: new Date(0).toISOString() } })
          .where(eq(chatActions.id, row.id));
    };
    return { ...f, nextRun, endpoint: endpoint!, appId, github, head, reviews, releases, publishPass, drain, live, intents, alarms,
      elapse, assessment };
  }

  describe("GitHub review release step", () => {
    it("leaves Paperclip Review unchanged when the repository has no release step", async () => {
      const f = await releaseFixture({ mode: "off" });
      await expect(f.publishPass()).resolves.toMatchObject({ status: "processed" });
      await f.drain();
      expect(f.github.runs.map(run => run.name)).toEqual(["Paperclip Review"]);
      expect(f.github.writes().filter(item => /labels|graphql/.test(item.url))).toEqual([]);
      expect(await db.select().from(chatGitHubReleaseEdges).where(eq(chatGitHubReleaseEdges.endpointId, f.endpoint.id))).toEqual([]);
      expect(await db.select().from(chatActions).where(and(eq(chatActions.endpointId, f.endpoint.id),
        eq(chatActions.kind, "github_review_release")))).toEqual([]);
      expect(await f.live()).toEqual([]);
    });

    it("releases a passing draft once: record, release run, both labels, then one ready mark", async () => {
      const f = await releaseFixture();
      await f.publishPass();
      const edges = await db.select().from(chatGitHubReleaseEdges).where(eq(chatGitHubReleaseEdges.endpointId, f.endpoint.id));
      expect(edges.map(edge => edge.kind)).toEqual(["pcr_intent", "pcr_pass"]);
      await f.drain();
      const [release] = await f.live();
      const key = `418-${f.head.slice(0, 12)}-50000001`;
      expect(release).toMatchObject({ state: "announced", releaseKey: key, path: PATH, policyRevision: f.github.blobs.a.slice(0, 12) });
      const released = f.github.runs.find(run => run.name === "review/released")!;
      expect(released).toMatchObject({ conclusion: "success", external_id: `${key}:release:1`,
        output: { title: `released ${key} base master path ${PATH} policy ${f.github.blobs.a.slice(0, 12)}` } });
      expect(f.github.pulls.get(418)).toMatchObject({ draft: false,
        labels: ["Native-Review", `reviewed-${f.head}`, `release-${key}`] });
      expect(f.github.writes().filter(item => item.url.endsWith("/graphql"))).toHaveLength(1);
      expect((await f.intents()).map(intent => [intent.kind, intent.state])).toEqual([
        ["release_run", "landed"], ["labels_add", "landed"], ["ready", "landed"]]);
      const [claim] = await db.select().from(chatGitHubReleaseHeadClaims).where(eq(chatGitHubReleaseHeadClaims.endpointId, f.endpoint.id));
      expect(claim).toMatchObject({ pullNumber: 418, headSha: f.head, endedAt: null });
      // A wake with nothing new sends nothing.
      const writes = f.github.writes().length;
      await db.transaction(tx => stageGitHubReleaseWork(tx, { companyId: f.companyId, endpointId: f.endpoint.id, repositoryId: "97531",
        repository: "paperclipai/paperclip", pullNumber: 418 }, "wh:97531:quiet-wake"));
      await f.drain();
      expect(f.github.writes()).toHaveLength(writes);
      expect(await f.live()).toHaveLength(1);
    });

    it("fences the PR after a ready reply is lost: no second ready, no new release, settled only by the ready event", async () => {
      const f = await releaseFixture();
      f.github.fail((method, url) => url.endsWith("/graphql"), () => {
        // The mutation lands on GitHub; only its reply is lost.
        const pull = f.github.pulls.get(418)!;
        pull.draft = false;
        return Response.json({ message: "bad gateway" }, { status: 502 });
      });
      await f.publishPass();
      await f.drain();
      const [release] = await f.live();
      expect(release).toMatchObject({ state: "issuing" });
      expect((await f.intents()).at(-1)).toMatchObject({ kind: "ready", state: "unknown" });
      // Another passing publication on the head wakes the reconcile; the fence holds.
      await f.publishPass(f.head, "second-pass");
      await f.elapse();
      await f.drain();
      expect(await f.live()).toHaveLength(1);
      expect(f.github.writes().filter(item => item.url.endsWith("/graphql"))).toHaveLength(1);
      expect((await f.intents()).filter(intent => intent.kind === "ready")).toHaveLength(1);
      // GitHub's record of the bot's ready event is the exact evidence that settles it.
      f.github.event(418, "ready_for_review", BOT_USER_ID);
      await f.elapse();
      await f.publishPass(f.head, "third-pass");
      await f.drain();
      expect((await f.intents()).find(intent => intent.kind === "ready")).toMatchObject({ state: "landed",
        outcome: { evidence: { eventId: expect.any(String) } } });
    });

    it("keeps an unsettled send fenced and alarmed after the bounded reads, then stops reading", async () => {
      const f = await releaseFixture();
      f.github.fail((method, url) => method === "POST" && url.endsWith("/labels"),
        () => Response.json({ message: "unavailable" }, { status: 503 }));
      await f.publishPass();
      await f.drain();
      expect((await f.intents()).at(-1)).toMatchObject({ kind: "labels_add", state: "unknown" });
      for (let i = 0; i < 9; i++) { await f.elapse(); await f.drain(); }
      const [intent] = (await f.intents()).filter(row => row.kind === "labels_add");
      expect(intent).toMatchObject({ state: "unknown", investigations: 8, nextReadAt: null });
      expect((await f.alarms()).map(alarm => alarm.code)).toContain("release_intent_unresolved");
      const reads = f.github.requests.length;
      await f.elapse();
      await f.drain();
      expect(f.github.requests.length).toBe(reads);
      expect((await f.live())[0]).toMatchObject({ state: "issuing" });
      // The owner's audited resolution ends the fence.
      await f.releases.resolveIntent({ companyId: f.companyId, intentId: intent!.id, landed: false,
        actorUserId: "owner-user", note: "labels were not applied" });
      await f.drain();
      expect(f.github.pulls.get(418)!.labels).toContain(`reviewed-${f.head}`);
    });

    it("withdraws when GitHub rejects a send, and blocks that head", async () => {
      const f = await releaseFixture();
      f.github.fail((method, url) => method === "POST" && url.endsWith("/labels"),
        () => Response.json({ message: "Validation Failed" }, { status: 422 }));
      await f.publishPass();
      await f.drain();
      const [release] = await f.live();
      expect(release).toMatchObject({ state: "withdrawn", reason: "effect_rejected", blocking: 1 });
      const titles = f.github.runs.filter(run => run.name === "review/released").map(run => [run.conclusion, run.output.title]);
      expect(titles).toEqual([["success", expect.stringMatching(/^released /)],
        ["failure", `withdrawn release ${release!.releaseKey} PR #418: effect_rejected`]]);
      expect((await f.alarms()).map(alarm => alarm.code)).toContain("release_effect_rejected");
      await f.publishPass(f.head, "after-reject");
      await f.drain();
      expect(await f.live()).toHaveLength(1);
    });

    it("withdraws after a failing then passing Paperclip Review result on the same head", async () => {
      const f = await releaseFixture();
      await f.publishPass();
      await f.drain();
      expect((await f.live())[0]).toMatchObject({ state: "announced" });
      // With no release work running, the head's check is patched to a failure and back to a pass.
      await f.nextRun();
      await f.publishPass(f.head, "fail", 1);
      await f.nextRun();
      await f.publishPass(f.head, "pass-again", 5);
      const pcr = f.github.runs.filter(run => run.name === "Paperclip Review");
      expect(pcr.map(run => run.conclusion)).toEqual(["success"]);
      await f.drain();
      const [release] = await f.live();
      expect(release).toMatchObject({ state: "withdrawn", reason: "review_changed" });
      expect(f.github.runs.find(run => run.output.title === `withdrawn release ${release!.releaseKey} PR #418: review_changed`))
        .toMatchObject({ conclusion: "failure", external_id: `${release!.releaseKey}:withdraw:1` });
      // Draft, then the reviewed label, then the release label last.
      const writes = f.github.writes().map(item => `${item.method} ${item.url.replace(REPO, "")}`);
      const reviewed = writes.indexOf(`DELETE /issues/418/labels/reviewed-${f.head}`);
      const draft = writes.slice(0, reviewed).lastIndexOf("POST https://api.github.com/graphql");
      const own = writes.indexOf(`DELETE /issues/418/labels/release-${release!.releaseKey}`);
      expect(draft).toBeGreaterThan(0);
      expect(reviewed).toBeGreaterThan(draft);
      expect(own).toBeGreaterThan(reviewed);
      expect(f.github.events(418).filter(item => item.event === "convert_to_draft")).toHaveLength(1);
      // The newest result passes again, so a new release with the next number follows; the first is never reused.
      expect((await f.live()).map(row => [row.releaseKey, row.state])).toEqual([
        [release!.releaseKey, "withdrawn"], [`418-${f.head.slice(0, 12)}-50000002`, "announced"]]);
    });

    it("gives each policy-changing commit its own acknowledged application, in order, with the worker paused", async () => {
      const f = await releaseFixture({ readyMarks: false });
      await f.publishPass();
      await f.drain();
      expect((await f.live())[0]).toMatchObject({ state: "standing" });
      // Two merges land while no work runs: the policy goes to B and back to A.
      const commitB = sha("tip-2"), commitA = sha("tip-3");
      f.github.policy.history.unshift(commitB);
      f.github.policy.history.unshift(commitA);
      f.github.policy.tip = commitA;
      await db.transaction(tx => stageGitHubReleaseWork(tx, { companyId: f.companyId, endpointId: f.endpoint.id, repositoryId: "97531",
        repository: "paperclipai/paperclip", pullNumber: 418 }, "wh:97531:after-merges"));
      await f.drain();
      const applications = await db.select().from(chatGitHubReleasePolicyApplications)
        .where(eq(chatGitHubReleasePolicyApplications.endpointId, f.endpoint.id))
        .orderBy(asc(chatGitHubReleasePolicyApplications.epoch));
      expect(applications.map(row => [row.epoch, row.commitSha, row.state])).toEqual([
        [1, sha("tip-1"), "baseline"], [2, commitB, "acknowledged"], [3, commitA, "acknowledged"]]);
      const acks = f.github.runs.filter(run => run.name === "review/policy-applied");
      expect(acks.map(run => [run.head_sha, run.output.title])).toEqual([
        [commitB, `applied ${f.github.blobs.a.slice(0, 12)} epoch 2`], [commitA, `applied ${f.github.blobs.a.slice(0, 12)} epoch 3`]]);
      // Nothing was ever decided under B; the release under A still stands.
      expect((await f.live()).map(row => [row.state, row.policyRevision])).toEqual([["standing", f.github.blobs.a.slice(0, 12)]]);
    });

    it("drains every write on the PR before acknowledging an ownership change, across heads", async () => {
      const f = await releaseFixture();
      f.github.fail((method, url) => url.endsWith("/graphql"), () => Response.json({ message: "bad gateway" }, { status: 502 }));
      await f.publishPass();
      await f.drain();
      expect((await f.intents()).at(-1)).toMatchObject({ kind: "ready", state: "unknown" });
      // The path label goes, a new head arrives, and the label comes back.
      const pull = f.github.pulls.get(418)!;
      pull.labels = pull.labels.filter(label => label !== "Native-Review");
      f.github.event(418, "unlabeled", 42, "Native-Review");
      await f.publishPass(f.head, "after-unlabel");
      await f.elapse();
      await f.drain();
      expect(f.github.runs.filter(run => run.name === "review/handoff")).toEqual([]);
      // The H1 ready lands late, after H2 exists.
      const h2 = sha("head-2");
      pull.head = h2;
      pull.draft = false;
      f.github.event(418, "ready_for_review", BOT_USER_ID);
      pull.labels.push("Native-Review");
      await f.elapse();
      await f.publishPass(h2, "h2-pass");
      for (let i = 0; i < 4; i++) { await f.elapse(); await f.drain(); }
      const [first] = await f.live();
      expect(first).toMatchObject({ headSha: f.head, state: "withdrawn" });
      const handoffs = f.github.runs.filter(run => run.name === "review/handoff");
      expect(handoffs.map(run => run.output.title)).toEqual([`drained PR #418 head ${h2.slice(0, 12)} release ${first!.releaseKey} epoch 2`]);
      const transfers = await db.select().from(chatGitHubReleaseTransfers).where(eq(chatGitHubReleaseTransfers.endpointId, f.endpoint.id))
        .orderBy(asc(chatGitHubReleaseTransfers.epoch));
      expect(transfers.map(row => [row.epoch, row.fromReleaser, row.toReleaser, row.state])).toEqual([
        [1, "none", "self", "drained"], [2, "self", "none", "drained"], [3, "none", "self", "drained"]]);
      // Every intent of the first release had an outcome before the handoff was sent.
      const all = await f.intents();
      const handoff = all.find(intent => intent.kind === "handoff_run")!;
      expect(all.filter(intent => intent.releaseId === first!.id && intent.createdAt <= handoff.createdAt)
        .every(intent => !["sending", "unknown"].includes(intent.state))).toBe(true);
    });

    it("commits a release work item with each accepted pull request delivery", async () => {
      const f = await releaseFixture();
      const delivery = "31111111-2222-4333-8444-555555555555";
      const payload = { action: "labeled", installation: { id: 2468 },
        repository: { id: 97531, full_name: "paperclipai/paperclip", name: "paperclip", owner: { id: 1357, login: "paperclipai" } },
        sender: { id: 42, login: "octocat" }, label: { name: "hold" },
        pull_request: { number: 418, title: "Change", body: "", draft: true, base: { sha: sha("base"), ref: "master" },
          head: { sha: f.head }, user: { id: 42, login: "octocat", type: "User" }, labels: [{ name: "hold" }] } };
      const response = await f.service.handleWebhook(f.endpoint.publicId, "github", gh.signedGitHubWebhookRequest({
        event: "pull_request", delivery, payload, webhookSecret: f.webhookSecret }));
      expect(response.status).toBeLessThan(300);
      const rows = await db.select().from(chatActions).where(eq(chatActions.endpointId, f.endpoint.id));
      expect(rows.filter(row => row.kind === "github_webhook_ingress").map(row => row.providerActionId))
        .toContain(`github_webhook_ingress:${delivery}`);
      expect(rows.filter(row => row.kind === "github_review_release").map(row => [row.providerActionId, row.payload.pullNumber]))
        .toEqual([[`wh:97531:${delivery}`, 418]]);
    });

    it("lets only the lowest-numbered open PR on a head write Paperclip Review results on it", async () => {
      const f = await releaseFixture();
      f.github.addPull(417, f.head);
      await db.insert(chatGitHubReleaseHeadClaims).values({ companyId: f.companyId, endpointId: f.endpoint.id,
        repositoryId: "97531", headSha: f.head, pullNumber: 417 });
      await expect(f.publishPass()).resolves.toMatchObject({ status: "cancelled" });
      expect(f.github.runs).toEqual([]);
      const [publication] = await db.select().from(chatActions).where(and(eq(chatActions.endpointId, f.endpoint.id),
        eq(chatActions.kind, "github_review_publication")));
      expect(publication!.result).toMatchObject({ code: "head_owned_by_other_pr", retryable: false });
      const event = githubAutomaticReviewEvent({ action: "synchronize", repository: { id: 97531, full_name: "paperclipai/paperclip" },
        sender: { id: 42, login: "octocat" }, pull_request: { number: 418, title: "Change", body: "", draft: true,
          base: { sha: sha("base"), ref: "master" }, head: { sha: f.head }, user: { id: 42, login: "octocat" }, labels: [] } },
        "21111111-2222-4333-8444-555555555555")!;
      const checks = githubReviewCheckService(db, f.providerFetch);
      await checks.enqueue(f.endpoint, event, true, "authorized");
      await checks.processPending();
      expect(f.github.runs).toEqual([]);
      const [check] = await db.select().from(chatActions).where(and(eq(chatActions.endpointId, f.endpoint.id),
        eq(chatActions.kind, "github_review_check")));
      expect(check!.result).toMatchObject({ code: "head_owned_by_other_pr", owner: 417 });
    });
  });
});
