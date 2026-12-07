// Smarty policy, separate from Paperclip's provider-credential inheritance.
// Only the literal plain value "false" is inherited; this list grants no agent env-write authority.
export const INHERITABLE_PRIVACY_ENV_KEYS = ["LANGFUSE_TRACING_ENABLED"] as const;

function asRecord(value: unknown): Record<string, unknown> | null {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return null;
  return value as Record<string, unknown>;
}

export const plainValue = (value: unknown): unknown =>
  typeof value === "string" ? value : asRecord(value)?.type === "plain" ? asRecord(value)?.value : undefined;

export function isPrivacyFalse(value: unknown): boolean { const v = plainValue(value); return typeof v === 'string' && v.trim().toLowerCase() === 'false'; }
