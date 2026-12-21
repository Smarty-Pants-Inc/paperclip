import type { Db } from "@paperclipai/db";
import type { IssuePiSelectionRow } from "@paperclipai/shared";
import { aiConnectionService } from "./ai-connections.js";
import { issueContextUsage } from "./issue-context-usage.js";
import { evaluatePiSelection, listPiSelectionRows, type PiSelectionRow } from "./pi-selection-eligibility.js";
import { piCheckpointAllowsCarry, piSessionCarryState, PI_NEW_SESSION_NOTICE } from "./pi-session-carry.js";

type ListScope = Parameters<typeof listPiSelectionRows>[1] & { responsibleUserId: string; issueId: string };
type CarryState = Awaited<ReturnType<typeof piSessionCarryState>>;

/** A checkpoint can break a tie for a listed model. It cannot authorize a
 * connection, add a row, redefine the default or change the saved pick. */
async function preferCheckpointRoute(db: Db, scope: ListScope, state: CarryState, rows: PiSelectionRow[]) {
  if (!state.bound || !state.connectionId || !state.model) return;
  const index = rows.findIndex(row => row.available && !row.isAgentDefault && row.model === `paperclip/${state.model}`);
  const row = rows[index];
  if (!row || row.aiConnection?.connectionId === state.connectionId) return;
  const accounts = await aiConnectionService(db).list(scope.companyId, scope.responsibleUserId);
  for (const account of accounts) {
    if (account.id !== state.connectionId || account.ownership !== "shared") continue;
    const aiConnection = { mode: "shared", connectionId: account.id, grantId: account.grantId,
      provider: account.provider, method: account.method };
    const result = await evaluatePiSelection(db, { ...scope, aiConnection, model: row.model, level: row.level });
    if (result.ok) {
      rows[index] = result.row;
      return;
    }
  }
}

function sizeEffect(row: PiSelectionRow, usedTokens: number | null) {
  if (!row.available || usedTokens === null || row.contextWindow == null || row.compactAbove == null) return {};
  const name = row.model.replace(/^paperclip\//, "");
  if (usedTokens > row.contextWindow) {
    return { available: false, unavailableReason: `This chat is too large for ${name}.` };
  }
  if (usedTokens <= row.compactAbove) return {};
  const notice = `${name} summarizes this chat when it arrives` + (row.protocol === "responses"
    ? `; after that, leaving ${name} starts a new session.` : ".");
  return { notice };
}

export async function listIssuePiSelections(db: Db, scope: ListScope): Promise<IssuePiSelectionRow[]> {
  const { companyId, issueId, agent } = scope;
  const [rows, state] = await Promise.all([
    listPiSelectionRows(db, scope),
    piSessionCarryState(db, { companyId, issueId, agentId: agent.id }),
  ]);
  await preferCheckpointRoute(db, scope, state, rows);
  const usage = rows.some(row => row.contextWindow != null && row.compactAbove != null)
    ? await issueContextUsage(db, companyId, { id: issueId, assigneeAgentId: agent.id }) : null;
  return rows.map(row => {
    const carries = piCheckpointAllowsCarry(state, { connectionId: row.aiConnection?.connectionId ?? null, model: row.model });
    const { notice: size, ...fit } = sizeEffect(row, usage?.usedTokens ?? null);
    const notice = [carries ? null : PI_NEW_SESSION_NOTICE, size].filter(Boolean).join(" ");
    return { ...row, ...fit, carries, ...(notice ? { notice } : {}) };
  });
}
