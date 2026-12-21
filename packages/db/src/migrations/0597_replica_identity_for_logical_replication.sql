-- paperclip:migration-compat online_compatible: sets only the catalog replica identity of two existing tables to their existing unique NOT NULL indexes; it does not scan or rewrite rows or change columns, and the brief ACCESS EXCLUSIVE lock is bounded by lock_timeout so the previous release keeps working.
SET LOCAL lock_timeout = '5s';--> statement-breakpoint
ALTER TABLE "agent_instruction_heads" REPLICA IDENTITY USING INDEX "agent_instruction_heads_identity_uq";--> statement-breakpoint
ALTER TABLE "company_skill_mutation_receipts" REPLICA IDENTITY USING INDEX "company_skill_mutation_receipts_key_idx";
