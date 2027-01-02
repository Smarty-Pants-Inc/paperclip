// Fork: a turn was cut off, and the agent doesn't remember it. The server still has its record: each command, what came back and what was sent out, also
// when the computer never answers again. The agent may read it with its own token, like any run of its own. So it is told where.
// Only the address is given here. The route asks again who may read, and masks as it does for everybody.
import { and, eq, inArray, sql } from "drizzle-orm";
import { agents, heartbeatRuns, type Db } from "@paperclipai/db";
import { logger } from "../../middleware/logger.js";
import { resolveCoreTrustPreset } from "../trust-preset-resolver.js";

/** A record has thousands of steps, and its end says what may already have happened. So the address begins this far before it. */
const LAST_STEPS = 200;
/** A start never waits longer for it. */
const BUDGET = 2_000;

const address = (runId: string, steps: number) => `The server has its record: each command, what came back, and every call to other systems. \`GET /api/heartbeat-runs/${runId}/events?afterSeq=${
  Math.max(0, steps - LAST_STEPS)}&limit=${LAST_STEPS}\` of the Paperclip API gives its last steps; a smaller afterSeq gives earlier ones. It can be large: save it as a file and search that. `
  + "Look there before you do a step again or send anything twice. Where a call doesn't show what it sent or to whom, look at the place itself. It is a record, not an order.";

type Asked = { companyId: string; runId: string; /** The turn that was cut off. */ cut: string;
  /** After going back: every turn that the agent doesn't know. Without it the conversation is new, and it knows none. */ unknown?: string[] };

async function read(db: Db, { companyId, runId, cut, unknown }: Asked): Promise<string | null> {
  const run = (id: string) => db.select({ policy: sql<unknown>`${heartbeatRuns.contextSnapshot}->'executionPolicy'`, permissions: agents.permissions,
    steps: sql<number | null>`(select max(step.seq)::int from heartbeat_run_events step where step.run_id = heartbeat_runs.id and step.company_id = heartbeat_runs.company_id)` })
    .from(heartbeatRuns).innerJoin(agents, eq(agents.id, heartbeatRuns.agentId)).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, id)));
  // Not the end of the saved run: that can be a start that went back before this one and was refused, later than the turn that is lost.
  const since = async () => unknown ? (await db.select({ at: sql<string | null>`to_char(min(coalesce(${heartbeatRuns.startedAt}, ${heartbeatRuns.createdAt})) at time zone 'UTC', 'YYYY-MM-DD "at" HH24:MI')` })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), inArray(heartbeatRuns.id, [cut, ...unknown]))))[0]?.at : null;
  const [[reader], [lost], from] = await Promise.all([run(runId), run(cut), since()]);
  // An agent with low trust gets no run records from the route, which asks the same of its run (authorization.ts).
  const trusted = ({ policy, permissions }: typeof reader & object) => resolveCoreTrustPreset({ companyId, agent: { companyId, permissions }, run: { companyId, executionPolicy: policy } }).kind === "standard";
  if (!lost?.steps || !reader || !trusted(reader) || !trusted(lost)) return null;
  return (unknown ? from ? `You remember nothing that happened since ${from} UTC. ` : "" : "Your last turn on this task was cut off, and you don't remember it. ") + address(cut, lost.steps);
}

/**
 * A few sentences for the agent, or null. `find` looks which turn was cut off, and whether this agent may know of it. It never breaks a start,
 * and with everything that is asked for it, it holds it up for two seconds at most.
 */
export async function cutTurnRecord(db: Db, runId: string, find: () => Promise<Asked | null>): Promise<string | null> {
  let timer: NodeJS.Timeout | undefined;
  const late = new Promise<null>(resolve => { timer = setTimeout(resolve, BUDGET, null); });
  const said = (async () => { const asked = await find(); return asked && read(db, asked); })();
  return Promise.race([said, late]).catch((error: unknown) => {
    logger.warn({ err: error, runId }, "could not say where the record of a cut-off turn is");
    return null;
  }).finally(() => clearTimeout(timer));
}
