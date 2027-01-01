CREATE TABLE "smart_documents" (
	"document_id" uuid PRIMARY KEY NOT NULL,
	"company_id" uuid NOT NULL,
	"storage_version" integer DEFAULT 1 NOT NULL,
	"seed_state" text,
	"seed_connection_id" uuid,
	"created_by_user_id" text,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL
);
--> statement-breakpoint
CREATE TABLE "smart_files" (
	"document_id" uuid NOT NULL,
	"key" text NOT NULL,
	"attachment_id" uuid NOT NULL,
	"created_by_user_id" text,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "smart_files_pk" PRIMARY KEY("document_id","key")
);
--> statement-breakpoint
CREATE TABLE "smart_snapshots" (
	"document_id" uuid NOT NULL,
	"part" text NOT NULL,
	"state" "bytea" NOT NULL,
	"upto_seq" bigint NOT NULL,
	"byte_size" integer NOT NULL,
	"structs" integer,
	"sv" "bytea" NOT NULL,
	"deletes" "bytea" NOT NULL,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "smart_snapshots_pk" PRIMARY KEY("document_id","part")
);
--> statement-breakpoint
CREATE TABLE "smart_updates" (
	"seq" bigserial PRIMARY KEY NOT NULL,
	"document_id" uuid NOT NULL,
	"part" text NOT NULL,
	"update" "bytea" NOT NULL,
	"sha256" "bytea" NOT NULL,
	"actor_user_id" text NOT NULL,
	"connection_id" uuid NOT NULL,
	"op_id" text NOT NULL,
	"yjs_client_ids" numeric[] NOT NULL,
	"byte_size" integer NOT NULL,
	"received_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "smart_updates_once_uq" UNIQUE("document_id","part","sha256")
);
--> statement-breakpoint
CREATE TABLE "smart_writer" (
	"id" integer PRIMARY KEY DEFAULT 1 NOT NULL,
	"holder" uuid,
	"fence" bigint DEFAULT 0 NOT NULL,
	"expires_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "smart_writer_one_row" CHECK ("smart_writer"."id" = 1)
);
--> statement-breakpoint
ALTER TABLE "smart_documents" ADD CONSTRAINT "smart_documents_document_id_documents_id_fk" FOREIGN KEY ("document_id") REFERENCES "public"."documents"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "smart_documents" ADD CONSTRAINT "smart_documents_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "smart_files" ADD CONSTRAINT "smart_files_document_id_smart_documents_document_id_fk" FOREIGN KEY ("document_id") REFERENCES "public"."smart_documents"("document_id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "smart_files" ADD CONSTRAINT "smart_files_attachment_id_issue_attachments_id_fk" FOREIGN KEY ("attachment_id") REFERENCES "public"."issue_attachments"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "smart_snapshots" ADD CONSTRAINT "smart_snapshots_document_id_smart_documents_document_id_fk" FOREIGN KEY ("document_id") REFERENCES "public"."smart_documents"("document_id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "smart_updates" ADD CONSTRAINT "smart_updates_document_id_smart_documents_document_id_fk" FOREIGN KEY ("document_id") REFERENCES "public"."smart_documents"("document_id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
CREATE INDEX "smart_documents_company_idx" ON "smart_documents" USING btree ("company_id");--> statement-breakpoint
CREATE INDEX "smart_files_attachment_idx" ON "smart_files" USING btree ("attachment_id");--> statement-breakpoint
CREATE INDEX "smart_updates_part_seq_idx" ON "smart_updates" USING btree ("document_id","part","seq");