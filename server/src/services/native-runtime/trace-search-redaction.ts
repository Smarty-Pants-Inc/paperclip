import { redactDiagnosticText } from "@paperclipai/adapter-utils/command-redaction";
import { redactInvitationTokens } from "../../middleware/invitation-token-redaction.js";
import { redactSensitiveText } from "../../redaction.js";

/**
 * Whether the product's own text redaction would change this text: the
 * diagnostic, sensitive-text and invitation-token redactions, composed as the
 * package's parity test composes them. search_traces withholds a hit whose
 * stored text this would change, so the tool never shows text the product
 * itself would mask, whatever the index holds. This calls the product's
 * current functions, so there is no mirror to fall behind them. The
 * package's own credential check stays as a second screen.
 */
export function productWouldRedact(text: string): boolean {
  return redactInvitationTokens(redactSensitiveText(redactDiagnosticText(text))) !== text;
}
