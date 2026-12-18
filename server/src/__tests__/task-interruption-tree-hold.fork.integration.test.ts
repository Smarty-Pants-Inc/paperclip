// Fork guard (Smarty-Pants-Inc/paperclip): 099b712b/eb6e3a61/e0b4c680 refuse Retry
// on a task under a board pause hold, its own or an ancestor's. Upstream's
// query-plan budgets made the hold read conditional on wave 1's any-pause flag
// and skip done/cancelled tasks; a held task must still show the refusal, and
// a company with no pause hold must not pay for the ancestor walk.
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRuns, issueTreeHolds, issues } from "@paperclipai/db";
import { TASK_RETRY_HELD_CODE } from "../services/task-retry-hold.js";
import { taskInterruptionPresentations } from "../services/task-interruption-presentation.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { captureClientQueries } from "./helpers/query-plan.js";

const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("task interruption tree-hold refusal", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("interruption-tree-hold-");
    db = createDb(database.connectionString);
  }, 120_000);

  afterAll(async () => {
    await db?.$client.end();
    await database?.cleanup();
  });

  async function failedChild() {
    const companyId = randomUUID(), agentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Hold proof", issuePrefix: `H${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Hold agent", adapterType: "paperclip_runner" });
    const [parent] = await db.insert(issues).values({ companyId, title: "Held parent", status: "todo" }).returning();
    const [child] = await db.insert(issues).values({ companyId, title: "Failed child", status: "in_progress",
      assigneeAgentId: agentId, parentId: parent!.id }).returning();
    await db.insert(heartbeatRuns).values({ companyId, agentId, nativeIssueId: child!.id, issueId: child!.id, scopeKind: "issue",
      runtimeMode: "native", status: "failed", errorCode: "adapter_failed", createdAt: new Date(Date.now() - 30_000),
      finishedAt: new Date(Date.now() - 10_000), contextSnapshot: { issueId: child!.id } });
    return { companyId, parent: parent!, child: child! };
  }

  it("refuses Retry on a failed task under a held parent and skips the hold walk when no hold exists", async () => {
    const free = await failedChild();
    const planDb = createDb(database.connectionString, { maxConnections: 1 });
    try {
      const unheld = await captureClientQueries(planDb, () => taskInterruptionPresentations(planDb, free.companyId, [free.child]));
      expect(unheld.result.get(free.child.id)).toMatchObject({ state: "failed", canRetry: true });
      expect(unheld.result.get(free.child.id)?.retryRefusal).toBeUndefined();
      expect(unheld.queries.some(q => q.query.includes("with recursive chain"))).toBe(false);

      const held = await failedChild();
      await db.insert(issueTreeHolds).values({ companyId: held.companyId, rootIssueId: held.parent.id, mode: "pause",
        status: "active", reason: "Parent's private reason", createdByActorType: "user", createdByUserId: "board-user" });
      const heldResult = await captureClientQueries(planDb, () => taskInterruptionPresentations(planDb, held.companyId, [held.child]));
      expect(heldResult.result.get(held.child.id)).toMatchObject({ canRetry: false, retryRefusal: { code: TASK_RETRY_HELD_CODE } });
      // A parent's hold is named only generically on the child (e0b4c680).
      expect(JSON.stringify(heldResult.result.get(held.child.id))).not.toContain("Parent's private reason");
      expect(heldResult.queries.filter(q => q.query.includes('from "issue_tree_holds"') && q.query.includes("limit"))).toHaveLength(0);
    } finally {
      await planDb.$client.end();
    }
  });
});
