-- paperclip:migration-compat online_compatible: This non-unique index enforces no constraint. The previous release can still read and write all columns, and CONCURRENTLY keeps writes available.
DROP INDEX CONCURRENTLY IF EXISTS "secret_access_events_company_credential_owner_idx";
