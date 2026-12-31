/**
 * Fork: the budget changes of one company that go through the budget service take turns in this server. Each of them reads and locks all of the
 * company's policies, so of several at once only one could commit; the others began again, and after eight tries one was refused. A
 * change that meets the evaluation of new costs, or another server's change, is still repeated as before (accounting-transaction.ts).
 * A budget saved together with other settings (of the company, of an agent, with a new agent or an approval) has its own transaction and
 * takes no turn.
 */
const lastTurns = new Map<string, Promise<unknown>>();

export async function inBudgetWriteTurn<T>(companyId: string, write: () => Promise<T>): Promise<T> {
  const turn = (lastTurns.get(companyId) ?? Promise.resolve()).then(write);
  const ended = turn.catch(() => undefined);
  lastTurns.set(companyId, ended);
  try { return await turn; } finally { if (lastTurns.get(companyId) === ended) lastTurns.delete(companyId); }
}
