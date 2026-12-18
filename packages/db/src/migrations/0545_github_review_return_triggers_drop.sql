-- paperclip:migration-compat online_compatible: contract migration. It applies only once the release that removed the GitHub review return code is the one serving, because that release never relies on these triggers, functions or indexes. Each statement takes its table lock only briefly and lock_timeout (5s) bounds the wait, so a busy table fails and retries instead of queueing writes. Every statement is idempotent and none uses CASCADE.
-- Removes what migrations 0538 and 0539 created for the GitHub review return code, which is gone:
-- the two BEFORE ROW triggers on issue_work_products and chat_endpoint_resources, their three functions, and three indexes.
-- The columns of migration 0537 (chat_endpoint_resources.authority_revision,
-- chat_github_reviews.publication_sequence and issue_work_products.registration_provenance)
-- stay, because some rows hold values.
SET LOCAL lock_timeout = '5s';--> statement-breakpoint
DROP TRIGGER IF EXISTS paperclip_work_product_registration_trigger ON "issue_work_products";--> statement-breakpoint
DROP TRIGGER IF EXISTS paperclip_chat_resource_authority_revision_trigger ON "chat_endpoint_resources";--> statement-breakpoint
DROP FUNCTION IF EXISTS paperclip_fence_work_product_registration();--> statement-breakpoint
DROP FUNCTION IF EXISTS paperclip_bump_chat_resource_authority_revision();--> statement-breakpoint
DROP FUNCTION IF EXISTS paperclip_work_product_registration_key(uuid, text);--> statement-breakpoint
DROP INDEX IF EXISTS "agent_wakeup_requests_github_review_return_uq";--> statement-breakpoint
DROP INDEX IF EXISTS "chat_github_reviews_publication_sequence_uq";--> statement-breakpoint
DROP INDEX IF EXISTS "issue_work_products_company_pr_url_hash_idx";
