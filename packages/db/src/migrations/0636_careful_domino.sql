-- paperclip:migration-compat online_compatible: only removes foreign keys; the previous release writes the same rows, and each lock lasts for a catalog change, no scan
-- A run's record outlives its task. These two links per table refused the delete of every task that a native run had worked on.
ALTER TABLE "completion_contracts" DROP CONSTRAINT IF EXISTS "completion_contracts_issue_company_fk";
--> statement-breakpoint
ALTER TABLE "completion_contracts" DROP CONSTRAINT IF EXISTS "completion_contracts_issue_id_issues_id_fk";
--> statement-breakpoint
ALTER TABLE "native_run_finalizations" DROP CONSTRAINT IF EXISTS "native_run_finalizations_issue_company_fk";
--> statement-breakpoint
ALTER TABLE "native_run_finalizations" DROP CONSTRAINT IF EXISTS "native_run_finalizations_issue_id_issues_id_fk";
--> statement-breakpoint
ALTER TABLE "native_run_results" DROP CONSTRAINT IF EXISTS "native_run_results_issue_company_fk";
--> statement-breakpoint
ALTER TABLE "native_run_results" DROP CONSTRAINT IF EXISTS "native_run_results_issue_id_issues_id_fk";
--> statement-breakpoint
ALTER TABLE "status_decision_effects" DROP CONSTRAINT IF EXISTS "status_decision_effects_issue_company_fk";
--> statement-breakpoint
ALTER TABLE "status_decision_effects" DROP CONSTRAINT IF EXISTS "status_decision_effects_issue_id_issues_id_fk";
--> statement-breakpoint
ALTER TABLE "status_decisions" DROP CONSTRAINT IF EXISTS "status_decisions_issue_company_fk";
--> statement-breakpoint
ALTER TABLE "status_decisions" DROP CONSTRAINT IF EXISTS "status_decisions_issue_id_issues_id_fk";
--> statement-breakpoint
ALTER TABLE "work_assessments" DROP CONSTRAINT IF EXISTS "work_assessments_issue_company_fk";
--> statement-breakpoint
ALTER TABLE "work_assessments" DROP CONSTRAINT IF EXISTS "work_assessments_issue_id_issues_id_fk";
