import type { IssuePiSelectionRow } from "@paperclipai/shared";
import type { listPiSelectionRows } from "./pi-selection-eligibility.js";

/** Eligibility, grouping and connection precedence belong to the selection service.
 * Only add the consequences of moving a chat of this size. */
export function presentPiSelectionRows(
  rows: Awaited<ReturnType<typeof listPiSelectionRows>>,
  usedTokens: number | null,
): IssuePiSelectionRow[] {
  return rows.map(row => {
    if (!row.available || usedTokens === null || row.contextWindow == null || row.compactAbove == null) return row;
    const name = row.model.replace(/^paperclip\//, "");
    if (usedTokens > row.contextWindow) {
      return { ...row, available: false, unavailableReason: `This chat is too large for ${name}.` };
    }
    if (usedTokens <= row.compactAbove) return row;
    const notice = `${name} summarizes this chat when it arrives` + (row.protocol === "responses"
      ? `; after that, leaving ${name} starts a new session.` : ".");
    return { ...row, notice };
  });
}
