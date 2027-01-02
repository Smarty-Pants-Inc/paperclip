import type { Db } from "@paperclipai/db";
import { sql } from "drizzle-orm";
import { logger } from "../middleware/logger.js";
import { githubRepositoryInventoryItemFromPayload } from "./chat-channels/github/resources.js";
import { DELIVERY_QUEUES, notifyDeliveryWork, PULL_CLOSED } from "./delivery-work-notifications.js";
import { parseGitHubWatch } from "./github-wake-name.fork.js";

// Only called for a new, authenticated delivery. Never copy an outcome or
// repository data from a webhook into an agent's wake.
export async function stageGitHubWakeEvent(
  tx: Pick<Db, "transaction">, companyId: string, eventType: string, payload: unknown,
) {
  if (eventType !== "pull_request") return;
  const pull = payload as { action?: unknown; number?: unknown; pull_request?: { number?: unknown } } | null;
  if (pull?.action !== "closed") return;
  const number = pull.number ?? pull.pull_request?.number;
  if (typeof number !== "number" || !Number.isInteger(number)
    || (pull.pull_request?.number != null && number !== pull.pull_request.number)) return;
  const repo = githubRepositoryInventoryItemFromPayload(payload)?.providerResourceId;
  if (!repo || !parseGitHubWatch(`${repo}#${number}`)) return;
  const full = `${repo}#${number}`, short = full.slice(full.indexOf("/") + 1);

  try {
    await tx.transaction(async savepoint => {
      // A second look in the same slot reserves the SAME nextPollAt. Rotate
      // the booking fence so a response from before this delivery cannot win.
      // Don't hold up ingress on a busy row; the ordinary sweep covers it.
      const now = Date.now();
      const moved = await savepoint.execute(sql`
        with waiting as (
          select id from issues
          where company_id = ${companyId} and monitor_next_check_at > ${new Date(now).toISOString()}::timestamptz
            and monitor_wake_requested_at is null and status in ('in_progress','in_review')
            and execution_state #>> '{monitor,github,booking}' is not null
            and execution_policy #>> '{monitor,wakeBooking,event}' is null
            and exists (
              select 1 from jsonb_array_elements_text(execution_policy #> '{monitor,wakeWhen}') as refs(name)
              where lower(name collate "C") in (${full}, ${short})
            )
          for no key update skip locked
        )
        update issues i set execution_state = jsonb_set(i.execution_state, '{monitor,github}',
          (i.execution_state #> '{monitor,github}') ||
          jsonb_build_object('nextPollAt', ${now}::bigint, 'booking', gen_random_uuid()))
        from waiting where i.id = waiting.id returning 1`);
      if (moved.length) await notifyDeliveryWork(savepoint, DELIVERY_QUEUES.githubMonitors, PULL_CLOSED);
    });
  } catch {
    logger.warn("Could not advance GitHub watches; the scheduled look will retry");
  }
}
