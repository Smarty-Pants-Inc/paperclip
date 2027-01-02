import { sql } from "drizzle-orm";
import { Router } from "express";
import type { createDb } from "@paperclipai/db";

/** The eight routes by which an agent answers a card or decides an approval for its person. */
const ANSWER = /^\/(issues\/[^/]+\/interactions\/[^/]+\/(accept|reject|respond|verdicts|decision)|approvals\/[^/]+\/(approve|reject|request-revision))$/;

/**
 * For the suites on whether a primary agent may answer at all: what it has to say with an answer goes along with each of its
 * calls that does not say it. Their items carry no mark, so the calls also name the person's newest message among those the
 * turn began with. A person's calls, every other route and every field that a case sends itself stay as they are.
 */
export function statedAnswers(db: ReturnType<typeof createDb>) {
  const router = Router();
  router.use(async (req, _res, next) => {
    const { actor } = req;
    if (req.method !== "POST" || actor?.type !== "agent" || !ANSWER.test(req.path)) return next();
    const [newest] = !actor.runId || !/^[\da-f-]{36}$/i.test(actor.runId) ? [] : await db.execute(sql`
      select message.id from heartbeat_runs run
        join issue_comments message on message.company_id = run.company_id and message.author_user_id = run.responsible_user_id
          and message.issue_id::text = coalesce(run.issue_id::text, run.context_snapshot ->> 'issueId') and message.deleted_at is null
        where run.id = ${actor.runId}::uuid and (run.context_snapshot::text like '%' || message.id || '%'
          or exists (select 1 from agent_wakeup_requests wake where wake.run_id = run.id and wake.payload::text like '%' || message.id || '%'))
        order by message.created_at desc limit 1`) as unknown as Array<{ id: string }>;
    req.body = { touches: ["none_of_these"], touchesReason: "As the person asked.", ...(newest ? { citedMessageId: newest.id } : {}), ...req.body };
    next();
  });
  return router;
}
