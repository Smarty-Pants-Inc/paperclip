import { digestPaperclipSemanticContent, externalOperationDigest } from "../../vendor/paperclip-runner/index.js";

// These journals keep a checksum but not the original command. Never allow a
// new receipt to match by the old lossy checksum, even if the original text
// literally contained "[REDACTED]". Only an unversioned row uses the old rule.
export function museReceiptDigests(input: Record<string, unknown>) {
  const exact = externalOperationDigest("tool", input);
  return {
    exact,
    tagged: `v2:${exact}`,
    legacy: digestPaperclipSemanticContent({ action: "tool", input }),
  };
}

// Wake payloads require a sha256: value, so the version travels beside it.
export function matchesMuseWakeDigest(
  payload: Record<string, unknown>,
  request: { requestDigest: string; legacyRequestDigest: string },
): boolean {
  if (payload.museRequestDigestVersion === undefined) {
    return payload.museRequestDigest === request.legacyRequestDigest;
  }
  return payload.museRequestDigestVersion === 2 && payload.museRequestDigest === request.requestDigest;
}
