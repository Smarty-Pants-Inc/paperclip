// Smarty policy, separate from Paperclip's provider-credential inheritance.
// Only the literal plain value "false" is inherited; this list grants no agent env-write authority.
export const INHERITABLE_PRIVACY_ENV_KEYS = ["LANGFUSE_TRACING_ENABLED"] as const;
