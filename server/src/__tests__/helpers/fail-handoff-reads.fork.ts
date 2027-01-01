import type { Db } from "@paperclipai/db";

/** Stands in the error of a read that fails. */
export const TASK_TEXT = "a word of the task";

/** Fail only the handoff's document query in the suite's disposable database. The sequence counts even rolled-back reads. */
export async function failHandoffReads(db: Db, fails: number, seconds = 0) {
  await db.$client.unsafe(`create sequence history_reads; alter table issue_documents rename to issue_documents_away;
    create function read_issue_documents() returns setof issue_documents_away language plpgsql as $$ begin
      if current_query() like '%''workflow''%' and nextval('history_reads') <= ${fails} then
        perform pg_sleep(${seconds}); raise exception 'This read fails: ${TASK_TEXT}';
      end if;
      return query select * from issue_documents_away; end $$;
    create view issue_documents as select * from read_issue_documents()`);
  return async () => {
    await db.$client.unsafe("drop view issue_documents; drop function read_issue_documents; alter table issue_documents_away rename to issue_documents; drop sequence history_reads");
  };
}
