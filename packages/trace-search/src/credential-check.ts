import { redactCommandText } from "@paperclipai/adapter-utils";
import { redactDiagnosticText } from "@paperclipai/adapter-utils/command-redaction";
import { productPatternMatches } from "./product-patterns.js";
import { scannerPatternMatches } from "./scanner-patterns.js";

/**
 * Every rule that flags a string as carrying a credential, by name (never the text):
 * - the product's own text redaction rules, mirrored in product-patterns.ts and pinned to the product's sources;
 * - the product's diagnostic redaction (redactDiagnosticText from @paperclipai/adapter-utils), run for real: it flags
 *   any text it would change;
 * - the product's command-text redaction (redactCommandText), run for real as redactSensitiveText runs it;
 * - the open-source scanner rules in scanner-patterns.ts (Gitleaks, MIT), for shapes the product's rules do not cover.
 * The ingest, the search and the tool refuse or withhold on any match.
 */
export function credentialMatches(text: string): string[] {
  const names = [...productPatternMatches(text), ...scannerPatternMatches(text)];
  if (redactDiagnosticText(text) !== text) names.push("product_redact_diagnostic_text");
  if (redactCommandText(text, "***REDACTED***", { preserveTransferCapabilities: false }) !== text) names.push("product_redact_command_text");
  return names;
}
