import { eq } from "drizzle-orm";
import { beforeAll, expect, it, vi } from "vitest";
import { chatPublications } from "@paperclipai/db";
import { chatInboundWakeNoticeWork } from "../../services/chat-inbound-wake-notice-work.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { idleWorkSnapshot } from "../../services/task-admission.js";
import { createGitHubHarness } from "./github-harness.js";
import { createChatChannelHarness } from "./harness.js";
import { type TestDb, describeEmbeddedPostgres } from "./providers.js";
import { createRetryFixtures } from "./retry-fixtures.js";

// Fork: the sweep reads one bounded page of chat messages per pass. This drives the whole path with nothing stubbed
// after intake: messages arrive through the channel, the registered worker sweeps, and the notices are read back.
const PAGE = 200;

describeEmbeddedPostgres("inbound wake notices over more than one discovery page", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const { deferredChatQueueFixture } = createRetryFixtures(h, createGitHubHarness(h));

  it("tells every waiting chat once that its follow-up is queued, also past the first page and after a restart", async () => {
    const busy = await deferredChatQueueFixture();
    for (let index = 1; index <= PAGE; index++) await busy.send(`1999000.${index + 1}`);
    // The newest message belongs to another company, so only a second page can reach it.
    const last = await deferredChatQueueFixture();
    const notices = async (endpointId: string) => (await db.select().from(chatPublications).where(eq(chatPublications.endpointId, endpointId)))
      .map(row => (row.payload as { text?: string }).text);
    const errors: unknown[] = [];
    const sweep = async () => {
      const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, canReconcile: () => true, onError: error => errors.push(error) });
      await chatInboundWakeNoticeWork(busy.service).register(coordinator, () => true).ready;
      return coordinator;
    };
    let coordinator = await sweep();
    try {
      const told = async () => {
        // While a pass runs the coordinator has no next wake either, so idle means: nothing active and nothing planned.
        await vi.waitFor(() => {
          expect(idleWorkSnapshot().active).toBe(0);
          expect(coordinator.nextWakeAt()).toBeNull();
        }, { timeout: 60_000, interval: 100 });
        expect(await notices(busy.endpoint.id)).toEqual(["Your follow-up is queued."]);
        expect(await notices(last.endpoint.id)).toEqual(["Your follow-up is queued."]);
      };
      await told();
      await coordinator.stop();
      coordinator = await sweep();
      await told();
      expect(errors).toEqual([]);
    } finally {
      await coordinator.stop();
      await busy.service.shutdown();
      await last.service.shutdown();
    }
  }, 240_000);
});
