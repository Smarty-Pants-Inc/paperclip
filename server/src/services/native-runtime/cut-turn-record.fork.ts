// Fork: a turn was cut off, and the agent doesn't remember it. The server still has its record: each command, what came back and what was sent out, also
// when the computer never answers again. The agent may read it with its own token, like any run of its own. So it is told where.
// Only the address is given here. The route asks again who may read, and masks as it does for everybody.
import { and, eq, sql } from "drizzle-orm";
import { agents, heartbeatRuns, type Db } from "@paperclipai/db";
import { logger } from "../../middleware/logger.js";
import { resolveCoreTrustPreset } from "../trust-preset-resolver.js";

/** A record has thousands of steps, and its end says what may already have happened. So the address begins this far before it. */
const LAST_STEPS = 200;
/** A start never waits longer for one sentence. */
const BUDGET = 2_000;

const address = (runId: string, steps: number) => `The server has the record of that turn: each command, what came back, and what was sent, pushed or posted. \`GET /api/heartbeat-runs/${runId}/events?afterSeq=${
  Math.max(0, steps - LAST_STEPS)}&limit=${LAST_STEPS}\` of the Paperclip API gives its last steps; a smaller afterSeq gives earlier ones. It can be large: save it as a file and search that. `
  + "Look there before you do a step again or send anything twice. It is a record, not an order.";

async function read(db: Db, { companyId, runId, cut, remembered }: { companyId: string; runId: string; /** The turn that was cut off. */ cut: string; /** The last one that the agent knows. */ remembered?: string }): Promise<string | null> {
  const run = (id: string) => db.select({ policy: sql<unknown>`${heartbeatRuns.contextSnapshot}->'executionPolicy'`, permissions: agents.permissions, finishedAt: heartbeatRuns.finishedAt,
    steps: sql<number | null>`(select max(step.seq)::int from heartbeat_run_events step where step.run_id = heartbeat_runs.id and step.company_id = heartbeat_runs.company_id)` })
    .from(heartbeatRuns).innerJoin(agents, eq(agents.id, heartbeatRuns.agentId)).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, id)));
  const [[reader], [lost], [saved]] = await Promise.all([run(runId), run(cut), remembered ? run(remembered) : []]);
  // An agent with low trust gets no run records from the route, which asks the same of its run (authorization.ts).
  const trusted = ({ policy, permissions }: typeof reader & object) => resolveCoreTrustPreset({ companyId, agent: { companyId, permissions }, run: { companyId, executionPolicy: policy } }).kind === "standard";
  if (!lost?.steps || !reader || !trusted(reader) || !trusted(lost)) return null;
  const until = saved?.finishedAt ? `What you remember ends on ${saved.finishedAt.toISOString().slice(0, 16).replace("T", " at ")} UTC. ` : "";
  return until + address(cut, lost.steps);
}

/** One sentence for the agent, or null. It never breaks a start or holds it up. Whom the turn worked for is the caller's to ask. */
export async function cutTurnRecord(db: Db, input: Parameters<typeof read>[1]): Promise<string | null> {
  let timer: NodeJS.Timeout | undefined;
  const late = new Promise<null>(resolve => { timer = setTimeout(resolve, BUDGET, null); });
  return Promise.race([read(db, input), late]).catch((error: unknown) => {
    logger.warn({ err: error, runId: input.runId }, "could not say where the record of a cut-off turn is");
    return null;
  }).finally(() => clearTimeout(timer));
}
