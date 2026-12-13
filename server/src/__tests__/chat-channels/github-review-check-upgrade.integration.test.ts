// A check queued by the pre-change code (head-only marker, no stored receipt) must not be
// left open beside a fresh check after the upgrade. Embedded Postgres and a stateful fake
// GitHub App; no live GitHub calls.
import { createHash, randomUUID } from "node:crypto";
import { and, eq, inArray, ne } from "drizzle-orm";
import { describe, expect, it } from "vitest";
import { chatActions, chatGitHubReviews, heartbeatRuns } from "@paperclipai/db";
import { githubReviewCheckService } from "../../services/chat-github-checks.js";
import { describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

type Check = { id: number; name: string; head_sha: string; status: string; conclusion?: string;
  external_id: string; app: { id: number }; html_url: string };

describeEmbeddedPostgres("GitHub review check across the per-delivery marker upgrade", () => {
  const h = createChatChannelHarness();
  const gh = createGitHubHarness(h);
  const rev = createGitHubReviewHarness(h, gh);

  async function scenario(markerKind: "v1" | "endpoint", runStatus: "failed" | "running", receipt: "none" | "review",
    legacyStatus: "queued" | "completed" = "queued", preChange = true,
    firstPass: "none" | "unchanged" | "outage" = "none") {
    const f = await rev.reviewCheckWorkerFixture(runStatus);
    // processPending is company-wide; earlier cases' open actions must not take its batch.
    await h.db.update(chatActions).set({ status: "cancelled" }).where(and(
      eq(chatActions.kind, "github_review_check"), ne(chatActions.endpointId, f.endpoint.id),
      inArray(chatActions.status, ["received", "failed"])));
    // The client retries a GET three times inline; fail every one of them.
    let listOutages = firstPass === "outage" ? 3 : 0;
    const appId = Number(f.endpoint.botExternalId);
    const head = f.event.headSha;
    const v1 = createHash("sha256")
      .update(JSON.stringify(["paperclip.github.review-check.v1", f.event.repositoryId, f.endpoint.id, f.event.pullNumber, head]))
      .digest("hex");
    const legacyMarker = markerKind === "v1" ? v1 : `${f.endpoint.id}:${f.event.pullNumber}:${head}`;
    // GitHub state left by the pre-change code: one queued check with the head-only marker.
    const checks: Check[] = [{ id: 701, name: "Paperclip Review", head_sha: head, status: legacyStatus,
      external_id: legacyMarker, app: { id: appId }, html_url: "https://github.com/checks/701" }];
    const log: string[] = [];
    let next = 702;
    f.setSupplementalProviderFetch(async (input, init) => {
      const url = String(input);
      const method = init?.method ?? "GET";
      if (url.endsWith(`/pulls/${f.event.pullNumber}`)) return Response.json({ head: { sha: head } });
      if (url.includes("/check-runs?")) {
        if (listOutages-- > 0) { log.push("GET list 503"); return Response.json({ message: "injected outage" }, { status: 503 }); }
        log.push("GET list");
        return Response.json({ check_runs: checks });
      }
      const byId = url.match(/\/check-runs\/(\d+)$/);
      if (byId && method === "GET") {
        log.push(`GET ${byId[1]}`);
        const c = checks.find(x => String(x.id) === byId[1]);
        return c ? Response.json(c) : Response.json({ message: "Not Found" }, { status: 404 });
      }
      if (byId && method === "PATCH") {
        const body = JSON.parse(String(init!.body));
        const c = checks.find(x => String(x.id) === byId[1])!;
        Object.assign(c, { status: body.status ?? c.status, conclusion: body.conclusion ?? c.conclusion,
          external_id: body.external_id ?? c.external_id });
        log.push(`PATCH ${c.id} -> ${c.status}`);
        return Response.json(c);
      }
      if (url.endsWith("/check-runs") && method === "POST") {
        const body = JSON.parse(String(init!.body));
        const c: Check = { id: next++, name: body.name, head_sha: body.head_sha, status: body.status,
          conclusion: body.conclusion, external_id: body.external_id, app: { id: appId },
          html_url: `https://github.com/checks/${next - 1}` };
        checks.push(c);
        log.push(`POST ${c.id} -> ${c.status}`);
        return Response.json(c);
      }
      return undefined;
    });
    const dueNow = async (id: string) => {
      const [row] = await h.db.select().from(chatActions).where(eq(chatActions.id, id));
      await h.db.update(chatActions).set({ result: { ...row!.result, retryAt: new Date(Date.now() - 1000).toISOString() } })
        .where(eq(chatActions.id, id));
    };
    // The action row as the pre-change code left it after posting 701: a base-shaped result,
    // no checkReceipt key. "review" variant: the review row already holds 701 (base wrote it).
    await f.enqueue();
    const [action] = await h.db.select().from(chatActions).where(eq(chatActions.endpointId, f.endpoint.id));
    if (preChange) await h.db.update(chatActions).set({ status: "received", result: { state: "queued", attempts: 0,
      retryable: true, unchangedPolls: 0, retryAt: new Date(Date.now() - 1000).toISOString() } })
      .where(eq(chatActions.id, action!.id));
    if (receipt === "review") await h.db.update(chatGitHubReviews).set({ checkId: "701" })
      .where(eq(chatGitHubReviews.id, f.review.id));
    if (firstPass === "unchanged") {
      // The head code's first pass sees the same queued state and writes nothing to GitHub.
      await h.db.update(heartbeatRuns).set({ status: "queued" }).where(eq(heartbeatRuns.id, f.run.id));
      await f.checks.processPending();
      await h.db.update(heartbeatRuns).set({ status: runStatus }).where(eq(heartbeatRuns.id, f.run.id));
      await dueNow(action!.id);
    } else if (firstPass === "outage") {
      // The head code's first pass fails on a transient list error and is retried.
      await f.checks.processPending();
      await dueNow(action!.id);
    }
    await f.checks.processPending();
    const [after] = await h.db.select().from(chatActions).where(eq(chatActions.id, action!.id));
    return { calls: log, checks: checks.map(c => `${c.id}:${c.status}`), actionStatus: after!.status,
      actionResult: after!.result };
  }

  describe("status writer after the upgrade", () => {
    for (const markerKind of ["v1", "endpoint"] as const) {
      it(`completes the pre-change queued check instead of leaving it open (${markerKind} marker, run failed)`, async () => {
        const out = await scenario(markerKind, "failed", "none");
        expect(out.checks).toEqual(["701:completed"]);
      });
      it(`moves the pre-change queued check forward instead of opening a second one (${markerKind} marker, run running)`, async () => {
        const out = await scenario(markerKind, "running", "none");
        expect(out.checks).toEqual(["701:in_progress"]);
      });
    }
    it("control: a receipt the pre-change code stored on the review row is reused", async () => {
      const out = await scenario("v1", "failed", "review");
      expect(out.checks).toEqual(["701:completed"]);
    });
    it("bound: a completed pre-change check is not reopened; the attempt gets a new pending check", async () => {
      const out = await scenario("v1", "running", "none", "completed");
      expect(out.checks).toEqual(["701:completed", "702:in_progress"]);
    });
    it("bound: an action the pre-change code never wrote does not adopt a head-only check", async () => {
      const out = await scenario("v1", "running", "none", "queued", false);
      expect(out.checks).toEqual(["701:queued", "702:in_progress"]);
    });
    it("keeps ownership through a first pass that writes nothing to GitHub", async () => {
      const out = await scenario("v1", "running", "none", "queued", true, "unchanged");
      expect(out.checks).toEqual(["701:in_progress"]);
      expect(out.actionResult).toMatchObject({ checkReceipt: "701" });
      expect(out.actionResult).not.toHaveProperty("legacyCheck");
    });
    it("keeps ownership through a first pass that fails before any check write", async () => {
      const out = await scenario("endpoint", "failed", "none", "queued", true, "outage");
      expect(out.calls).toContain("GET list 503");
      expect(out.checks).toEqual(["701:completed"]);
    }, 30_000);
  });
  describe("assessment writer after the upgrade", () => {
    for (const markerKind of ["v1", "endpoint"] as const) {
      it(`completes the pre-change queued check with the assessment (${markerKind} marker)`, async () => {
        const f = await rev.publicationRetryFixture();
        const [review] = await h.db.select().from(chatGitHubReviews).where(eq(chatGitHubReviews.endpointId, f.endpoint.id));
        const appId = Number(f.endpoint.botExternalId);
        const v1 = createHash("sha256").update(JSON.stringify(["paperclip.github.review-check.v1",
          review!.repositoryId, f.endpoint.id, review!.pullNumber, f.head])).digest("hex");
        const legacyMarker = markerKind === "v1" ? v1 : `${f.endpoint.id}:${review!.pullNumber}:${f.head}`;
        const checks: Check[] = [{ id: 701, name: "Paperclip Review", head_sha: f.head, status: "queued",
          external_id: legacyMarker, app: { id: appId }, html_url: "https://github.com/checks/701" }];
        const log: string[] = [];
        let next = 702;
        f.setSupplementalProviderFetch(async (input, init) => {
          const url = String(input);
          const method = init?.method ?? "GET";
          if (url.includes("/check-runs?")) { log.push("GET list"); return Response.json({ check_runs: checks }); }
          const byId = url.match(/\/check-runs\/(\d+)$/);
          if (byId && method === "GET") {
            log.push(`GET ${byId[1]}`);
            const c = checks.find(x => String(x.id) === byId[1]);
            return c ? Response.json(c) : Response.json({ message: "Not Found" }, { status: 404 });
          }
          if (byId && method === "PATCH") {
            const body = JSON.parse(String(init!.body));
            const c = checks.find(x => String(x.id) === byId[1])!;
            Object.assign(c, { status: body.status ?? c.status, conclusion: body.conclusion ?? c.conclusion,
              external_id: body.external_id ?? c.external_id });
            log.push(`PATCH ${c.id} -> ${c.status}`);
            return Response.json(c);
          }
          if (url.endsWith("/check-runs") && method === "POST") {
            const body = JSON.parse(String(init!.body));
            const c: Check = { id: next++, name: body.name, head_sha: body.head_sha, status: body.status,
              conclusion: body.conclusion, external_id: body.external_id, app: { id: appId },
              html_url: `https://github.com/checks/${next - 1}` };
            checks.push(c);
            log.push(`POST ${c.id} -> ${c.status}`);
            return Response.json(c);
          }
          return f.provider(input, init);
        });
        // The check action begin_review enqueued, as the pre-change code left it after posting 701.
        const [checkAction] = await h.db.select().from(chatActions).where(and(
          eq(chatActions.endpointId, f.endpoint.id), eq(chatActions.kind, "github_review_check")));
        await h.db.update(chatActions).set({ status: "received", result: { state: "running", attempts: 0,
          retryable: true, unchangedPolls: 0, retryAt: new Date(Date.now() + 600_000).toISOString() } })
          .where(eq(chatActions.id, checkAction!.id));
        await f.service.execute(f.session, "submit_review", f.assessment, "upgrade-assessment");
        expect(checks.map(c => `${c.id}:${c.status}`)).toEqual(["701:completed"]);
      });
    }
    it("completes the pre-change check although a newer same-head attempt has only queued", async () => {
      const f = await rev.publicationRetryFixture();
      const [review] = await h.db.select().from(chatGitHubReviews).where(eq(chatGitHubReviews.endpointId, f.endpoint.id));
      const appId = Number(f.endpoint.botExternalId);
      const checks: Check[] = [{ id: 701, name: "Paperclip Review", head_sha: f.head, status: "queued",
        external_id: `${f.endpoint.id}:${review!.pullNumber}:${f.head}`, app: { id: appId },
        html_url: "https://github.com/checks/701" }];
      let next = 702;
      f.setSupplementalProviderFetch(async (input, init) => {
        const url = String(input);
        const method = init?.method ?? "GET";
        if (url.includes("/check-runs?")) return Response.json({ check_runs: checks });
        const byId = url.match(/\/check-runs\/(\d+)$/);
        if (byId && method === "PATCH") {
          const body = JSON.parse(String(init!.body));
          const c = checks.find(x => String(x.id) === byId[1])!;
          Object.assign(c, { status: body.status ?? c.status, external_id: body.external_id ?? c.external_id });
          return Response.json(c);
        }
        if (url.endsWith("/check-runs") && method === "POST") {
          const body = JSON.parse(String(init!.body));
          const c: Check = { id: next++, name: body.name, head_sha: body.head_sha, status: body.status,
            external_id: body.external_id, app: { id: appId }, html_url: `https://github.com/checks/${next - 1}` };
          checks.push(c);
          return Response.json(c);
        }
        return f.provider(input, init);
      });
      const [checkAction] = await h.db.select().from(chatActions).where(and(
        eq(chatActions.endpointId, f.endpoint.id), eq(chatActions.kind, "github_review_check")));
      await h.db.update(chatActions).set({ status: "received", result: { state: "running", attempts: 0,
        retryable: true, unchangedPolls: 0, retryAt: new Date(Date.now() + 600_000).toISOString() } })
        .where(eq(chatActions.id, checkAction!.id));
      // After the upgrade, an authorized reopen of the same head queues a newer check action.
      const deliveryId = randomUUID();
      const payload = checkAction!.payload as { event: Record<string, unknown> };
      await h.db.insert(chatActions).values({ companyId: checkAction!.companyId, endpointId: checkAction!.endpointId,
        kind: "github_review_check", providerActionId: `github-check:${deliveryId}`, status: "received",
        payload: { ...payload, event: { ...payload.event, deliveryId } },
        createdAt: new Date(checkAction!.createdAt.getTime() + 1000) });
      await f.service.execute(f.session, "submit_review", f.assessment, "upgrade-assessment");
      expect(checks.map(c => `${c.id}:${c.status}`)).toEqual(["701:completed"]);
    });
    it("completes the pre-change check after the status writer has handed it to the assessment", async () => {
      const f = await rev.publicationRetryFixture();
      const [review] = await h.db.select().from(chatGitHubReviews).where(eq(chatGitHubReviews.endpointId, f.endpoint.id));
      const appId = Number(f.endpoint.botExternalId);
      const checks: Check[] = [{ id: 701, name: "Paperclip Review", head_sha: f.head, status: "queued",
        external_id: `${f.endpoint.id}:${review!.pullNumber}:${f.head}`, app: { id: appId },
        html_url: "https://github.com/checks/701" }];
      let patchBlocked = true;
      let patchFailures = 0;
      let next = 702;
      f.setSupplementalProviderFetch(async (input, init) => {
        const url = String(input);
        const method = init?.method ?? "GET";
        if (url.includes("/check-runs?")) return Response.json({ check_runs: checks });
        const byId = url.match(/\/check-runs\/(\d+)$/);
        if (byId && method === "PATCH") {
          // Hold every write until the status writer has run; the publication then retries.
          if (patchBlocked) { patchFailures++; return Response.json({ message: "injected outage" }, { status: 503 }); }
          const body = JSON.parse(String(init!.body));
          const c = checks.find(x => String(x.id) === byId[1])!;
          Object.assign(c, { status: body.status ?? c.status, external_id: body.external_id ?? c.external_id });
          return Response.json(c);
        }
        if (url.endsWith("/check-runs") && method === "POST") {
          const body = JSON.parse(String(init!.body));
          const c: Check = { id: next++, name: body.name, head_sha: body.head_sha, status: body.status,
            external_id: body.external_id, app: { id: appId }, html_url: `https://github.com/checks/${next - 1}` };
          checks.push(c);
          return Response.json(c);
        }
        return f.provider(input, init);
      });
      const [checkAction] = await h.db.select().from(chatActions).where(and(
        eq(chatActions.endpointId, f.endpoint.id), eq(chatActions.kind, "github_review_check")));
      await h.db.update(chatActions).set({ status: "received", result: { state: "running", attempts: 0,
        retryable: true, unchangedPolls: 0, retryAt: new Date(Date.now() - 1000).toISOString() } })
        .where(eq(chatActions.id, checkAction!.id));
      // The assessment is stored, but its check write fails on a transient error.
      await f.service.execute(f.session, "submit_review", f.assessment, "upgrade-assessment").catch(() => undefined);
      expect(checks.map(c => `${c.id}:${c.status}`)).toEqual(["701:queued"]);
      expect(patchFailures).toBeGreaterThan(0);
      patchBlocked = false;
      // The status writer runs first and hands the check to the assessment.
      await githubReviewCheckService(h.db, f.providerFetch).processPending();
      const [handed] = await h.db.select().from(chatActions).where(eq(chatActions.id, checkAction!.id));
      expect(handed!.result).toMatchObject({ code: "assessment_owns_check" });
      // The publication retry completes the pre-change check.
      const publication = await f.action();
      await h.db.update(chatActions).set({ result: { ...publication!.result,
        retryAt: new Date(Date.now() - 1000).toISOString() } }).where(eq(chatActions.id, publication!.id));
      await f.service.processPending();
      expect(checks.map(c => `${c.id}:${c.status}`)).toEqual(["701:completed"]);
    }, 30_000);
  });
});
