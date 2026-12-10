import { sql, type SQL } from "drizzle-orm";
import { issueComments } from "@paperclipai/db";

export type PiCommentRevision = { revision: string; bodySha256: string };

export function piCommentRevisionSql() {
  return sql<string>`to_char(${issueComments.updatedAt} at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')`;
}

export function matchesPiCommentRevisionSql(commentId: string, revision: PiCommentRevision): SQL {
  return sql`(${issueComments.id} = ${commentId} and ${piCommentRevisionSql()} = ${revision.revision}
    and encode(sha256(convert_to(${issueComments.body}, 'UTF8')), 'hex') = ${revision.bodySha256})`;
}
