CREATE TABLE "agent_messages" (
	"comment_id" uuid PRIMARY KEY NOT NULL,
	"company_id" uuid NOT NULL,
	"issue_id" uuid NOT NULL,
	"sender_agent_id" uuid NOT NULL,
	"sender_run_id" uuid,
	"sender_issue_id" uuid,
	"receiver_agent_id" uuid,
	"kind" text NOT NULL,
	"state" text NOT NULL,
	"reason" text,
	"tries" integer DEFAULT 0 NOT NULL,
	"depth" integer DEFAULT 0 NOT NULL,
	"run_id" uuid,
	"previous" jsonb,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	"due_at" timestamp with time zone,
	"delayed_at" timestamp with time zone
);
--> statement-breakpoint
CREATE INDEX "agent_messages_issue_state_idx" ON "agent_messages" USING btree ("issue_id","state");
--> statement-breakpoint
CREATE INDEX "agent_messages_due_idx" ON "agent_messages" USING btree ("due_at","comment_id");
--> statement-breakpoint
CREATE INDEX "agent_messages_run_idx" ON "agent_messages" USING btree ("run_id","state");
