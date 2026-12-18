import { redactCommandText } from "@paperclipai/adapter-utils";
import { redactDiagnosticText } from "@paperclipai/adapter-utils/command-redaction";
import { productPatternMatches } from "./product-patterns.js";
import { secretPatternMatches } from "./secret-patterns.js";

/**
 * Every rule that flags a string as carrying a credential, by name (never the text):
 * the trace reader's patterns (secret-patterns.ts), the mirrored parts of the product's
 * text redaction (product-patterns.ts), and the product's own diagnostic redaction
 * (redactDiagnosticText from @paperclipai/adapter-utils, run for real: it flags any text it
 * would change), and the product's command-text redaction (redactCommandText, run for real
 * as redactSensitiveText runs it). The ingest, the search and the tool refuse or withhold on
 * any match.
 */
export function credentialMatches(text: string): string[] {
  const names = [...secretPatternMatches(text), ...productPatternMatches(text)];
  if (redactDiagnosticText(text) !== text) names.push("product_redact_diagnostic_text");
  if (redactCommandText(text, "***REDACTED***", { preserveTransferCapabilities: false }) !== text) names.push("product_redact_command_text");
  return names;
}
