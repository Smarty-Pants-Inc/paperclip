-- paperclip:migration-compat online_compatible: one data-only UPDATE of tool_connections.config, no schema change; it reads tool_connections once, joined to the companies already on Subscription only, and changes only Google sign-in AI connections there that have no ai.usePaidCredits, adding false, which every release already reads as paid credits off at run time; the previous release keeps reading and writing these rows unchanged, and row locks are held only on the few matching rows for one statement.
-- Companies that chose Subscription only before Google sign-ins recorded a paid-credits choice can hold a sign-in with no
-- choice. The billing guard reads a missing choice as paid and refuses every run on it, and the board's policy card cannot
-- apply the active policy again. Record the choice the run already uses, off, with the filter of
-- recordUnsetGoogleSignInCreditsOff (server/src/services/ai-billing-policy.ts). An explicit choice is left as it is.
UPDATE "tool_connections" AS connection
SET "config" = jsonb_set(connection."config", '{ai,usePaidCredits}', 'false'::jsonb)
FROM "companies" AS company
WHERE company."id" = connection."company_id"
  AND company."ai_billing_policy" = 'subscription_only'
  AND connection."connection_purpose" = 'ai'
  AND connection."config" #>> '{ai,provider}' = 'google'
  AND connection."config" #>> '{ai,method}' = 'subscription'
  AND jsonb_typeof(connection."config" -> 'ai') = 'object'
  AND (connection."config" -> 'ai' -> 'routing') IS NULL
  AND NOT ((connection."config" -> 'ai') ? 'usePaidCredits');
