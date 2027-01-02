import { issueDisplayStatusResolutionCtes } from "./issue-display-status.js";
import { sql, type SQL } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { COMPANY_SEARCH_MAX_QUERY_LENGTH, COMPANY_SEARCH_MAX_TOKENS } from "@paperclipai/shared";
import { visibleIssueCondition } from "./issue-visibility.js";

const COMMENT_PROBE_LIMIT = 256;
const DOCUMENT_PROBE_LIMIT = 128;
const BROAD_SAMPLE_LIMIT = 32;
const BROAD_SAMPLE_HALF_LIMIT = BROAD_SAMPLE_LIMIT / 2;
const BROAD_SAMPLE_MIN_HITS = 24;
// Multi-term pruning: how many rows to sample, below which share of them a term
// counts as selective, and how many terms to intersect.
const TERM_SAMPLE_LIMIT = 300;
const SELECTIVE_TERM_MAX_SHARE = 0.15;
const SELECTIVE_TERM_LIMIT = 2;

// Only grammatical filler is ignored, only in multi-term queries, and never
// inside quotes. Keep negation and domain words (API, UI, PR, etc.) meaningful.
const FILLER = new Set(["a", "an", "the", "and", "of", "to", "for", "in", "on", "with"]);
export function escapeTaskSearchPattern(value: string) {
  return value.replace(/[\\%_]/g, "\\$&");
}

export function parseTaskSearch(text: string) {
  const normalizedQuery = text.slice(0, COMPANY_SEARCH_MAX_QUERY_LENGTH).trim().replace(/\s+/g, " ").toLowerCase();
  const parsed = Array.from(normalizedQuery.matchAll(/"([^"]+)"|([^\s"]+)/g), (match) => ({
    text: match[1] ?? match[2]!, quoted: match[1] !== undefined,
  }));
  const meaningful = parsed.filter((term) => term.quoted || !FILLER.has(term.text));
  const uniqueTerms = new Map<string, { text: string; quoted: boolean }>();
  for (const term of meaningful.length > 0 ? meaningful : parsed) {
    uniqueTerms.set(term.text, { ...term, quoted: term.quoted || uniqueTerms.get(term.text)?.quoted === true });
  }
  const terms = [...uniqueTerms.values()].slice(0, COMPANY_SEARCH_MAX_TOKENS);
  const tokens = terms.map((term) => term.text);
  const phrase = tokens.join(" ");
  // A copied/typed task identifier is navigation, never a fuzzy number match.
  const identifier = /^([a-z][a-z0-9]*)[- ](\d+)$/i.exec(normalizedQuery) ?? /^([a-z]+)(\d+)$/i.exec(normalizedQuery);
  const identifierQuery = identifier ? `${identifier[1]}-${identifier[2]}` : normalizedQuery;
  const patterns = tokens.map((token) => `%${escapeTaskSearchPattern(token)}%`);
  const containsPattern = `%${escapeTaskSearchPattern(phrase)}%`;
  const startsWithPattern = `${escapeTaskSearchPattern(phrase)}%`;
  return { normalizedQuery, terms, tokens, phrase, identifierQuery, patterns, containsPattern, startsWithPattern };
}
export type TaskSearch = ReturnType<typeof parseTaskSearch>;

export function taskSearchAny(field: SQL, search: TaskSearch): SQL<boolean> {
  return search.patterns.length === 0 ? sql`false`
    : sql`(${sql.join(search.patterns.map((pattern) => sql`${field} ILIKE ${pattern}`), sql` OR `)})`;
}
// Short typeahead terms must start a word: UI must not match "build", and
// API must not match "Capistrano". Keep an indexable literal precondition.
export function taskSearchTermMatch(field: SQL, search: TaskSearch, index: number): SQL<boolean> {
  const term = search.tokens[index]!;
  const literal = sql<boolean>`${field} ILIKE ${search.patterns[index]!}`;
  return /^[\p{L}]{1,3}$/u.test(term)
    ? sql`(${literal} AND ${field} ~* ${`(^|[^[:alnum:]])${term}`})`
    : literal;
}

// Keeps the planner from inlining a subquery's `lower()` (or its decompression,
// for `text || ''`) into every expression that reads it. The typed literal
// matters: a bare `OFFSET 0` is a cast expression when the planner looks for a
// limit, and then the term tests may not run in parallel workers.
const EVALUATE_ONCE = sql`OFFSET bigint '0'`;

/**
 * Lowercases one decompressed text exactly as ILIKE does, but faster. The locale's
 * own `lower()` is most of a search's cost, and byte-wise lowercasing gives the
 * same answer for ASCII terms: it differs only in non-ASCII letters. Exceptions:
 * U+0130 and U+212A, which a locale lowercases to "i" and "k", and a locale that
 * does not lowercase "I" to "i" (Turkish). Those texts keep the locale's rule.
 */
function taskSearchLowercase(text: SQL, search: TaskSearch): SQL {
  const terms = search.tokens.join("");
  if (!/^[\x20-\x7e]*$/.test(terms)) return sql`lower(${text})`;
  const localeOnly = [
    sql`lower('I') <> 'i'`,
    ...(terms.includes("i") ? [sql`${text} LIKE ${"%\u0130%"}`] : []),
    ...(terms.includes("k") ? [sql`${text} LIKE ${"%\u212a%"}`] : []),
  ];
  return sql`(CASE WHEN ${sql.join(localeOnly, sql` OR `)} THEN lower(${text}) ELSE lower(${text} COLLATE "C") END) COLLATE "default"`;
}

/**
 * `taskSearchTermMatch` for text that is already lowercased. In a UTF-8
 * database every ILIKE lowercases its whole input again, so N terms cost N
 * lowercasings of each body. Lowercase once in a subquery that ends in
 * `EVALUATE_ONCE`, then test every term on the result.
 */
function taskSearchLoweredTermMatch(lowered: SQL, original: SQL, search: TaskSearch, index: number): SQL<boolean> {
  const term = search.tokens[index]!;
  const literal = sql<boolean>`strpos(${lowered}, lower(${term}::text)) > 0`;
  // ILIKE folds the input, but ~* tests the original characters. They disagree
  // on e.g. İ and K in some locales. Only skip the regex for an exact word start.
  return /^[\p{L}]{1,3}$/u.test(term)
    ? sql`(${literal} AND (strpos(${original}, ${" " + term}) > 0
      OR ${original} ~* ${`(^|[^[:alnum:]])${term}`}))`
    : literal;
}
function taskSearchLoweredBitmask(fields: string[], search: TaskSearch): SQL<number> {
  return taskSearchBitmaskOf(search.tokens.map((_, index) => sql`(${sql.join(
    fields.map((field) => taskSearchLoweredTermMatch(
      sql`lowered.${sql.identifier(field)}`, sql`lowered.${sql.identifier("original_" + field)}`, search, index,
    )), sql` OR `)})`));
}
/**
 * An indexable regex that holds for every text where `field ILIKE '%literal%'`
 * holds. Rechecking a row, a regex stops at the first hit, where ILIKE lowercases
 * the whole text. Some locales lowercase U+0130 and U+212A to "i" and "k", so the
 * pattern names them. In other locales it can hold for more texts than ILIKE:
 * use it to find candidates, and confirm them. Short or non-ASCII literals keep ILIKE.
 */
export function mayContainIgnoringCase(field: SQL, literal: string): SQL<boolean> {
  if (!/^[\x20-\x7e]{4,}$/.test(literal)) return sql`${field} ILIKE ${`%${escapeTaskSearchPattern(literal)}%`}`;
  const pattern = literal
    .replace(/[.*+?^${}()|[\]\\]/g, "\\$&")
    .replace(/[iIkK]/g, (letter) => ({ i: "[i\u0130]", I: "[iI\u0130\u0131]" })[letter] ?? "[k\u212a]");
  return sql`${field} ~* ${pattern}`;
}
/** Candidate rows of one term. Short terms must also start a word. */
function taskSearchSelectiveTermMatch(field: SQL, search: TaskSearch, index: number): SQL<boolean> {
  const term = search.tokens[index]!;
  return term.length > 3 ? mayContainIgnoringCase(field, term) : taskSearchTermMatch(field, search, index);
}
export function taskSearchFieldMatch(field: SQL, search: TaskSearch): SQL<boolean> {
  return search.tokens.length === 0 ? sql`false`
    : sql`(${sql.join(search.tokens.map((_, index) => taskSearchTermMatch(field, search, index)), sql` OR `)})`;
}
function coverage(matches: SQL[]): SQL<number> {
  return matches.length === 0 ? sql`0`
    : sql`(${sql.join(matches.map((match) => sql`CASE WHEN ${match} THEN 1 ELSE 0 END`), sql` + `)})`;
}
export function taskSearchBitmaskOf(matches: SQL[]): SQL<number> {
  return matches.length === 0 ? sql`0`
    : sql`(${sql.join(matches.map((match, index) => sql`CASE WHEN ${match} THEN ${1 << index} ELSE 0 END`), sql` | `)})`;
}
function popcountMask(maskExpr: SQL, n: number): SQL<number> {
  if (n === 0) return sql`0`;
  return sql`(${sql.join(
    Array.from({ length: n }, (_, index) => sql`((${maskExpr} >> ${index}) & 1)`),
    sql` + `,
  )})`;
}

export function taskSearchIdentExact(search: TaskSearch): SQL<boolean> {
  return search.tokens.length > 0 ? sql`lower(issues.identifier) = ${search.identifierQuery}` : sql`false`;
}
export function taskSearchIdentStarts(search: TaskSearch): SQL<boolean> {
  return search.tokens.length > 0
    ? sql`issues.identifier ILIKE ${escapeTaskSearchPattern(search.identifierQuery) + "%"}`
    : sql`false`;
}
export function taskSearchTitleTerms(search: TaskSearch): SQL<boolean>[] {
  return search.patterns.map((_, index) => taskSearchTermMatch(sql`issues.title`, search, index));
}
export function taskSearchIssueTerms(search: TaskSearch): SQL<boolean>[] {
  const titleTerms = taskSearchTitleTerms(search);
  return search.patterns.map((_, index) => sql`(
    ${titleTerms[index]!} OR ${taskSearchTermMatch(sql`issues.identifier`, search, index)}
    OR ${taskSearchTermMatch(sql`issues.description`, search, index)}
  )`);
}
export function taskSearchWordTerms(search: TaskSearch): SQL<boolean>[] {
  return search.tokens.map((token) => {
    const escaped = token.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
    return sql`issues.title ~* ${`(^|[^[:alnum:]_])${escaped}($|[^[:alnum:]_])`}`;
  });
}

/**
 * Direct SQL score expression matching `taskSearchScore` for rows that already
 * satisfy Tier 1 (`identExact || identStarts || title_coverage = n`) or Tier 2
 * (`identExact || identStarts || issue_coverage = n`) directly on `issues`.
 */
export function taskSearchDirectScoreExpr(search: TaskSearch, tier: "title" | "issue"): SQL<number> {
  const n = search.tokens.length;
  if (n === 0) return sql`0::double precision`;
  const identExact = taskSearchIdentExact(search);
  const identStarts = taskSearchIdentStarts(search);
  const titleExact = sql`lower(issues.title) = ${search.phrase}`;
  const titlePhrase = sql`coalesce(issues.title ILIKE ${search.containsPattern}, false)`;
  const titleStarts = sql`issues.title ILIKE ${search.startsWithPattern}`;
  const titleTerms = taskSearchTitleTerms(search);
  const titleAll = sql`(${sql.join(titleTerms, sql` AND `)})`;
  const wordCoverage = coverage(
    taskSearchWordTerms(search).map((wordTerm, index) => sql`(${titleTerms[index]!} AND ${wordTerm})`),
  );
  return sql`(
    CASE
      WHEN ${identExact} THEN 8000
      WHEN ${identStarts} THEN 7000
      WHEN ${titleExact} THEN 6000
      WHEN ${titlePhrase} AND ${titleAll} THEN 5000
      WHEN ${titleAll} THEN 4000
      ${tier === "issue" ? sql`ELSE 3000` : sql`ELSE 0`}
    END
    + ${wordCoverage} * 10
    + CASE WHEN ${titleStarts} THEN 30 ELSE 0 END
    + CASE issues.status WHEN 'done' THEN 0 WHEN 'cancelled' THEN 0 ELSE 10 END
  )::double precision`;
}

// Score bands are deliberately disjoint. Incidental comments, repeated terms,
// status and recency cannot outweigh a stronger kind of match.
export function taskSearchScore(search: TaskSearch): SQL<number> {
  const n = search.tokens.length;
  if (n === 0) return sql`0`;
  return sql`(
    CASE
      WHEN m.ident_exact THEN 8000
      WHEN m.ident_starts THEN 7000
      WHEN m.title_exact THEN 6000
      WHEN m.title_phrase AND m.title_coverage = ${n} THEN 5000
      WHEN m.title_coverage = ${n} THEN 4000
      WHEN m.issue_coverage = ${n} THEN 3000
      WHEN m.token_coverage = ${n} THEN 2000
      WHEN m.fuzzy_title THEN 1000
      ELSE 0
    END
    + m.title_word_coverage * 10
    + CASE WHEN m.title_starts THEN 30 ELSE 0 END
    + CASE m.status WHEN 'done' THEN 0 WHEN 'cancelled' THEN 0 ELSE 10 END
  )::double precision`;
}

export type TaskSearchContextProbe = {
  precomputedCommentIssueIds?: readonly string[];
  broadCommentShortCircuit?: boolean;
  knownCommentIssueIds?: readonly string[];
  precomputedDocumentIssueIds?: readonly string[];
  broadDocumentShortCircuit?: boolean;
  /** Multi-term queries: a proven superset of every literal match. */
  literalCandidateIds?: readonly string[];
};

export type TaskSearchCtesOptions = {
  includeDisplayStatus?: boolean;
  includeFieldMatchFlags?: boolean;
  /** Optional caller filter on `issues` (only when unfiltered facets are not required, e.g. `issueService.list`). */
  scopeFilter?: SQL;
  /** Several terms: test `scopeFilter` on the matches only, so the text scan can run in parallel. */
  scopeFilterAfterMasks?: boolean;
  /**
   * Optional pre-pruned candidate issue IDs (proven superset of all literal
   * multi-token matches). Safe for score-only callers (`selectSearchCandidatePage`)
   * that do not inspect `comment_match`/`document_match` on fuzzy fallback rows.
   */
  literalCandidateIds?: readonly string[];
  contextProbe?: TaskSearchContextProbe;
};

export async function probeBroadTaskSearchContext(
  db: Pick<Db, "execute">,
  companyId: string,
  search: TaskSearch,
  includeContext: boolean,
): Promise<TaskSearchContextProbe | undefined> {
  if (!includeContext || search.tokens.length !== 1) return undefined;
  const commentTerm = taskSearchTermMatch(sql`c.body`, search, 0);
  const docTitleTerm = taskSearchTermMatch(sql`body.title`, search, 0);
  const docBodyTerm = taskSearchTermMatch(sql`body.latest_body`, search, 0);

  const [commentProbeRows, docProbeRows] = await Promise.all([
    db.execute(sql`
      SELECT c.issue_id AS "issueId"
      FROM issue_comments c
      WHERE c.company_id = ${companyId}
        AND c.deleted_at IS NULL
        AND ${commentTerm}
      LIMIT ${sql.raw(String(COMMENT_PROBE_LIMIT))}
    `) as unknown as Promise<Array<{ issueId: string }>>,
    db.execute(sql`
      (
        SELECT d.issue_id AS "issueId"
        FROM issue_documents d
        JOIN documents body ON body.id = d.document_id AND body.company_id = d.company_id
        WHERE d.company_id = ${companyId}
          AND ${docTitleTerm}
        LIMIT ${sql.raw(String(DOCUMENT_PROBE_LIMIT))}
      )
      UNION ALL
      (
        SELECT d.issue_id AS "issueId"
        FROM issue_documents d
        JOIN documents body ON body.id = d.document_id AND body.company_id = d.company_id
        WHERE d.company_id = ${companyId}
          AND (body.title IS NULL OR NOT (${docTitleTerm}))
          AND ${docBodyTerm}
        LIMIT ${sql.raw(String(DOCUMENT_PROBE_LIMIT))}
      )
      LIMIT ${sql.raw(String(DOCUMENT_PROBE_LIMIT))}
    `) as unknown as Promise<Array<{ issueId: string }>>,
  ]);

  const probe: TaskSearchContextProbe = {};
  const sampleTasks: Array<Promise<void>> = [];

  if (commentProbeRows.length < COMMENT_PROBE_LIMIT) {
    probe.precomputedCommentIssueIds = [...new Set(commentProbeRows.map((row) => row.issueId))];
  } else {
    const knownCommentIssueIds = [...new Set(commentProbeRows.map((row) => row.issueId))];
    if (commentProbeRows.length >= knownCommentIssueIds.length * 2) {
      sampleTasks.push(
        (db.execute(sql`
          SELECT count(*) FILTER (WHERE ${taskSearchTermMatch(sql`s.body`, search, 0)})::int AS matched
          FROM (
            (
              SELECT c.body
              FROM issue_comments c
              WHERE c.company_id = ${companyId}
                AND c.deleted_at IS NULL
              ORDER BY c.created_at ASC
              LIMIT ${sql.raw(String(BROAD_SAMPLE_HALF_LIMIT))}
            )
            UNION ALL
            (
              SELECT c.body
              FROM issue_comments c
              WHERE c.company_id = ${companyId}
                AND c.deleted_at IS NULL
              ORDER BY c.created_at DESC
              LIMIT ${sql.raw(String(BROAD_SAMPLE_HALF_LIMIT))}
            )
            LIMIT ${sql.raw(String(BROAD_SAMPLE_LIMIT))}
          ) s
        `) as unknown as Promise<Array<{ matched: number | string }>>).then((rows) => {
          if (Number(rows[0]?.matched ?? 0) >= BROAD_SAMPLE_MIN_HITS) {
            probe.broadCommentShortCircuit = true;
            probe.knownCommentIssueIds = knownCommentIssueIds;
          }
        }),
      );
    }
  }

  if (docProbeRows.length < DOCUMENT_PROBE_LIMIT) {
    probe.precomputedDocumentIssueIds = [...new Set(docProbeRows.map((row) => row.issueId))];
  } else {
    sampleTasks.push(
      (db.execute(sql`
        SELECT count(*) FILTER (WHERE ${taskSearchTermMatch(sql`s.title`, search, 0)} OR ${taskSearchTermMatch(sql`s.latest_body`, search, 0)})::int AS matched
        FROM (
          (
            SELECT body.title, body.latest_body
            FROM documents body
            WHERE body.company_id = ${companyId}
            ORDER BY body.created_at ASC
            LIMIT ${sql.raw(String(BROAD_SAMPLE_HALF_LIMIT))}
          )
          UNION ALL
          (
            SELECT body.title, body.latest_body
            FROM documents body
            WHERE body.company_id = ${companyId}
            ORDER BY body.created_at DESC
            LIMIT ${sql.raw(String(BROAD_SAMPLE_HALF_LIMIT))}
          )
          LIMIT ${sql.raw(String(BROAD_SAMPLE_LIMIT))}
        ) s
      `) as unknown as Promise<Array<{ matched: number | string }>>).then((rows) => {
        if (Number(rows[0]?.matched ?? 0) >= BROAD_SAMPLE_MIN_HITS) {
          probe.broadDocumentShortCircuit = true;
        }
      }),
    );
  }

  if (sampleTasks.length > 0) await Promise.all(sampleTasks);
  return probe;
}

export type TaskSearchSelectiveTerm = { index: number; share: number };

/**
 * The rarest terms of a multi-term query, rarest first, from a small random
 * sample (ids are random). Empty when every term is common, `undefined` when the
 * company has too little text for a pass to be slow or for a share to mean anything.
 */
export async function sampleSelectiveTaskSearchTerms(
  db: Pick<Db, "execute">,
  companyId: string,
  search: TaskSearch,
): Promise<TaskSearchSelectiveTerm[] | undefined> {
  if (search.tokens.length < 2) return undefined;
  const sample = (text: SQL, from: SQL) => sql`
    SELECT count(*)::int AS sampled, ARRAY[${sql.join(
      search.tokens.map((_, index) => sql`count(*) FILTER (WHERE ${taskSearchLoweredTermMatch(sql`s.body`, sql`s.original_body`, search, index)})::int`),
      sql`, `,
    )}] AS hits
    FROM (SELECT lower(r.body) AS body, r.body AS original_body FROM (SELECT ${text} AS body ${from} LIMIT ${sql.raw(String(TERM_SAMPLE_LIMIT))}) r ${EVALUATE_ONCE}) s
  `;
  const samples = await db.execute(sql`
    ${sample(sql`c.body`, sql`FROM issue_comments c WHERE c.company_id = ${companyId} AND c.deleted_at IS NULL ORDER BY c.id`)}
    UNION ALL
    ${sample(sql`concat_ws(' ', i.title, i.identifier, i.description)`, sql`FROM issues i WHERE i.company_id = ${companyId} ORDER BY i.id`)}
  `) as unknown as Array<{ sampled: number; hits: number[] }>;
  const sampled = samples.reduce((sum, row) => sum + Number(row.sampled), 0);
  if (sampled < TERM_SAMPLE_LIMIT) return undefined;
  return search.tokens
    .map((_, index) => ({ index, share: samples.reduce((sum, row) => sum + Number(row.hits[index]), 0) / sampled }))
    .filter((term) => term.share <= SELECTIVE_TERM_MAX_SHARE)
    .sort((left, right) => left.share - right.share)
    .slice(0, SELECTIVE_TERM_LIMIT);
}

/**
 * Finds the tasks that hold a multi-term query's rarest terms anywhere: in the
 * task, or in a comment or document unless `includeContext` is false. A literal
 * match needs every term, so these plus the identifier matches are a superset
 * of all literal matches, and the other terms need only be tested there.
 * Returns `undefined` when every term is common: then one pass over the
 * company's text is cheaper than index scans.
 */
export async function probeSelectiveTaskSearchCandidates(
  db: Pick<Db, "execute">,
  companyId: string,
  search: TaskSearch,
  options?: { includeContext?: boolean; sampledTerms?: readonly TaskSearchSelectiveTerm[] },
): Promise<string[] | undefined> {
  // The lookup costs about as much as testing a few more terms in the full pass,
  // so with few terms only a rarer one is worth it.
  const maxShare = 0.05 * (search.tokens.length - 1);
  const selective = (options?.sampledTerms ?? await sampleSelectiveTaskSearchTerms(db, companyId, search) ?? [])
    .filter((term) => term.share <= maxShare)
    .map((term) => term.index);
  if (selective.length === 0) return undefined;

  const holdsTerm = (index: number) => {
    const match = (field: SQL) => taskSearchSelectiveTermMatch(field, search, index);
    return sql`(
      SELECT issues.id FROM issues
      WHERE issues.company_id = ${companyId}
        AND (${match(sql`issues.title`)} OR ${match(sql`issues.identifier`)} OR ${match(sql`issues.description`)})
      ${options?.includeContext === false ? sql`` : sql`UNION
      SELECT c.issue_id FROM issue_comments c
      WHERE c.company_id = ${companyId} AND c.deleted_at IS NULL AND ${match(sql`c.body`)}
      UNION
      SELECT d.issue_id FROM issue_documents d
      JOIN documents body ON body.id = d.document_id AND body.company_id = d.company_id
      WHERE d.company_id = ${companyId} AND (${match(sql`body.title`)} OR ${match(sql`body.latest_body`)})`}
    )`;
  };
  const rows = await db.execute(sql`
    SELECT id FROM (${sql.join(selective.map(holdsTerm), sql` INTERSECT `)}) held
    UNION
    SELECT issues.id FROM issues WHERE issues.company_id = ${companyId} AND ${taskSearchIdentStarts(search)}
  `) as unknown as Array<{ id: string }>;
  return Array.from(rows, (row) => row.id);
}

// The planner prices `lower()` and `strpos()` at next to nothing, so by default it
// reads every body in one process, and it gives a table workers by its size without
// the long texts, which are stored apart. Let the text scans use up to six workers,
// until the transaction ends (for a caller that is already in one, until that one
// ends). PostgreSQL's own pool still caps them (eight by default, for all queries
// together), and an operator's 0 (no parallel queries) or higher limit stays as it is.
const PARALLEL_TEXT_SCAN = sql`
  SELECT set_config('parallel_setup_cost', '0', true),
    set_config('parallel_tuple_cost', '0', true),
    set_config('min_parallel_table_scan_size', '128kB', true),
    set_config('max_parallel_workers_per_gather', CASE
      WHEN current_setting('max_parallel_workers_per_gather')::int BETWEEN 1 AND 5 THEN '6'
      ELSE current_setting('max_parallel_workers_per_gather') END, true)
`;

// A nested Drizzle transaction is a savepoint. It cannot upgrade a caller's
// READ COMMITTED isolation; use one statement without candidate IDs instead.
export function canOpenTaskSearchSnapshot(db: Db): boolean {
  return typeof db.transaction === "function" && !("rollback" in db);
}

/**
 * Runs a task search and the probes that steer it in one read-only snapshot.
 * A single term gets the broad-term probe, several terms get the candidate probe.
 * The sample before it only steers: no answer depends on it. A company with little
 * text needs neither probe nor snapshot.
 */
export async function runWithTaskSearchContextProbe<T>(
  db: Db,
  companyId: string,
  search: TaskSearch,
  includeContext: boolean,
  runQuery: (execDb: Pick<Db, "execute">, contextProbe: TaskSearchContextProbe | undefined) => Promise<T>,
): Promise<T> {
  if (search.tokens.length > 1) {
    if (!canOpenTaskSearchSnapshot(db)) return runQuery(db, undefined);
    const sampledTerms = await sampleSelectiveTaskSearchTerms(db, companyId, search);
    if (!sampledTerms) return runQuery(db, undefined);
    return runInTaskSearchSnapshot(db, async (execDb) => runQuery(execDb, {
      literalCandidateIds: await probeSelectiveTaskSearchCandidates(execDb, companyId, search, { includeContext, sampledTerms }),
    }), PARALLEL_TEXT_SCAN);
  }
  if (!includeContext || search.tokens.length === 0) return runQuery(db, undefined);
  return runInTaskSearchSnapshot(db, async (execDb) =>
    runQuery(execDb, await probeBroadTaskSearchContext(execDb, companyId, search, includeContext)));
}

/** One read-only snapshot for the statements of a multi-term search, with parallel text scans. */
export function runInParallelTaskSearchSnapshot<T>(db: Db, run: (execDb: Db) => Promise<T>): Promise<T> {
  return runInTaskSearchSnapshot(db, tx => run(tx as Db), PARALLEL_TEXT_SCAN);
}

async function runInTaskSearchSnapshot<T>(
  db: Db,
  run: (execDb: Pick<Db, "execute">) => Promise<T>,
  settings?: SQL,
): Promise<T> {
  if (typeof db.transaction !== "function") return run(db);
  return db.transaction(
    async (tx) => {
      await tx.execute(sql`SET LOCAL random_page_cost = 2.0`);
      if (settings) await tx.execute(settings);
      return run(tx);
    },
    { isolationLevel: "repeatable read", accessMode: "read only" },
  );
}

export function taskSearchIssueBitmask(search: TaskSearch): SQL<number> {
  const n = search.tokens.length;
  if (n === 0) return sql`0::int`;
  const identBit = 1 << n;
  const issueTerms = taskSearchIssueTerms(search);
  const identExact = taskSearchIdentExact(search);
  const identStarts = taskSearchIdentStarts(search);
  return sql`(${taskSearchBitmaskOf(issueTerms)} | CASE WHEN (${identExact} OR ${identStarts}) THEN ${identBit} ELSE 0 END)::int`;
}

/** One row per comment in scope: which terms it holds. */
function taskSearchCommentMasks(companyId: string, search: TaskSearch, issueGuard: SQL): SQL {
  return sql`
    SELECT lowered.id, (${taskSearchLoweredBitmask(["body"], search)})::int AS mask
    FROM (
      SELECT plain.id, ${taskSearchLowercase(sql`plain.body`, search)} AS body, plain.body AS original_body
      FROM (
        SELECT c.issue_id AS id, c.body || '' AS body
        FROM issue_comments c
        WHERE c.company_id = ${companyId} AND c.deleted_at IS NULL
          ${issueGuard}
        ${EVALUATE_ONCE}
      ) plain
      ${EVALUATE_ONCE}
    ) lowered
  `;
}

/** One row per document in scope: which terms it holds. */
function taskSearchDocumentMasks(companyId: string, search: TaskSearch, issueGuard: SQL): SQL {
  return sql`
    SELECT lowered.id, (${taskSearchLoweredBitmask(["title", "body"], search)})::int AS mask
    FROM (
      SELECT plain.id, lower(plain.title) AS title, ${taskSearchLowercase(sql`plain.body`, search)} AS body,
        plain.title AS original_title, plain.body AS original_body
      FROM (
        SELECT d.issue_id AS id, body.title, body.latest_body || '' AS body
        FROM issue_documents d
        JOIN documents body ON body.id = d.document_id AND body.company_id = d.company_id
        WHERE d.company_id = ${companyId}
          ${issueGuard}
        ${EVALUATE_ONCE}
      ) plain
      ${EVALUATE_ONCE}
    ) lowered
  `;
}

/** Term and identifier bits of each task's own text, for several terms. */
export function taskSearchIssueMasks(search: TaskSearch, condition: SQL): SQL {
  const identBit = 1 << search.tokens.length;
  return sql`
    SELECT lowered.id, (
      ${taskSearchLoweredBitmask(["title", "identifier", "description"], search)}
      | CASE WHEN lowered.ident THEN ${identBit} ELSE 0 END
    )::int AS mask
    FROM (
      SELECT plain.id, lower(plain.title) AS title, lower(plain.identifier) AS identifier,
        ${taskSearchLowercase(sql`plain.description`, search)} AS description, plain.ident,
        plain.title AS original_title, plain.identifier AS original_identifier, plain.description AS original_description
      FROM (
        SELECT issues.id, issues.title, issues.identifier, issues.description || '' AS description,
          (${taskSearchIdentExact(search)} OR ${taskSearchIdentStarts(search)}) AS ident
        FROM issues
        WHERE ${condition}
        ${EVALUATE_ONCE}
      ) plain
      ${EVALUATE_ONCE}
    ) lowered
  `;
}

/**
 * For several terms: one row per task, with the terms that its own text (`i_mask`),
 * its comments (`c_mask`) and its documents (`d_mask`) hold. All texts are one
 * `UNION ALL`, so that one group of parallel workers shares them. With a query per
 * table, the next group starts while the last one still holds its places in
 * PostgreSQL's worker pool, and gets only what is left.
 */
export function taskSearchTextMasks(
  companyId: string,
  search: TaskSearch,
  scope: {
    /** Condition on `issues` for the tasks' own text. Left out, only comments and documents are read. */
    issueCondition?: SQL;
    includeContext?: boolean;
    /** Condition on the task id of a comment or document. */
    contextGuard?: (issueId: SQL) => SQL;
  },
): SQL {
  const guard = (issueId: SQL) => scope.contextGuard ? sql`AND ${scope.contextGuard(issueId)}` : sql``;
  const texts = [
    ...(scope.issueCondition
      ? [sql`SELECT id, mask AS i_mask, 0::int AS c_mask, 0::int AS d_mask FROM (${taskSearchIssueMasks(search, scope.issueCondition)}) i`]
      : []),
    ...(scope.includeContext === false ? [] : [
      sql`SELECT id, 0::int AS i_mask, mask AS c_mask, 0::int AS d_mask FROM (${taskSearchCommentMasks(companyId, search, guard(sql`c.issue_id`))}) c`,
      sql`SELECT id, 0::int AS i_mask, 0::int AS c_mask, mask AS d_mask FROM (${taskSearchDocumentMasks(companyId, search, guard(sql`d.issue_id`))}) d`,
    ]),
  ];
  return sql`
    SELECT id, bit_or(i_mask)::int AS i_mask, bit_or(c_mask)::int AS c_mask, bit_or(d_mask)::int AS d_mask
    FROM (${sql.join(texts, sql` UNION ALL `)}) texts
    GROUP BY id
  `;
}

export function taskSearchContextMaskQueries(
  companyId: string,
  search: TaskSearch,
  options?: {
    includeContext?: boolean;
    literalCandidateIds?: readonly string[];
    contextProbe?: TaskSearchContextProbe;
    readCondition?: SQL<boolean>;
    scopeFilter?: SQL;
  },
): { comments: SQL; documents: SQL } {
  const n = search.tokens.length;
  const includeContext = options?.includeContext !== false;
  const literalCandidateIds = options?.literalCandidateIds;
  const contextProbe = options?.contextProbe;
  const readCondition = options?.readCondition;
  const scopeFilter = options?.scopeFilter;
  const commentIssueGuard = literalCandidateIds !== undefined
    ? literalCandidateIds.length === 0
      ? sql`AND false`
      : sql`AND c.issue_id = ANY(${sql.param([...literalCandidateIds])}::uuid[])`
    : sql``;
  const documentIssueGuard = literalCandidateIds !== undefined
    ? literalCandidateIds.length === 0
      ? sql`AND false`
      : sql`AND d.issue_id = ANY(${sql.param([...literalCandidateIds])}::uuid[])`
    : sql``;
  const issueTableCandidateGuard = literalCandidateIds !== undefined
    ? literalCandidateIds.length === 0
      ? sql`AND false`
      : sql`AND issues.id = ANY(${sql.param([...literalCandidateIds])}::uuid[])`
    : sql``;

  // Per-token UNION ALL lets PostgreSQL run GIN Bitmap Index Scans in parallel
  // (evaluating only 1 token per branch rather than re-evaluating all N ILIKEs
  // inside bit_or over the union of matches), while emitting compact integer
  // bitmasks so downstream intersection and flag projection stay subplan-free.
  let commentHits: SQL;
  if (!includeContext || n === 0 || literalCandidateIds?.length === 0) {
    commentHits = sql`SELECT NULL::uuid AS issue_id, 0::int AS mask WHERE false`;
  } else if (n === 1 && contextProbe?.precomputedCommentIssueIds !== undefined) {
    const precomputed = literalCandidateIds
      ? contextProbe.precomputedCommentIssueIds.filter((id) => literalCandidateIds.includes(id))
      : contextProbe.precomputedCommentIssueIds;
    commentHits = precomputed.length === 0
      ? sql`SELECT NULL::uuid AS issue_id, 0::int AS mask WHERE false`
      : sql`SELECT unnest(${sql.param([...precomputed])}::uuid[]) AS issue_id, 1::int AS mask`;
  } else if (n === 1 && contextProbe?.broadCommentShortCircuit) {
    const known = (contextProbe.knownCommentIssueIds ?? []).filter(
      (id) => !literalCandidateIds || literalCandidateIds.includes(id),
    );
    const knownExclusion = known.length > 0
      ? sql`AND NOT (issues.id = ANY(${sql.param(known)}::uuid[]))`
      : sql``;
    const lateralComments = sql`
      SELECT issues.id AS issue_id, 1::int AS mask
      FROM issues
      CROSS JOIN LATERAL (
        SELECT 1
        FROM issue_comments c
        WHERE c.company_id = ${companyId}
          AND c.issue_id = issues.id
          AND c.deleted_at IS NULL
          AND ${taskSearchTermMatch(sql`c.body`, search, 0)}
        LIMIT 1
      ) hit
      WHERE issues.company_id = ${companyId}
        AND ${visibleIssueCondition()}
        ${readCondition ? sql`AND ${readCondition}` : sql``}
        ${scopeFilter ? sql`AND ${scopeFilter}` : sql``}
        ${issueTableCandidateGuard}
        ${knownExclusion}
    `;
    commentHits = known.length > 0
      ? sql`
        SELECT unnest(${sql.param(known)}::uuid[]) AS issue_id, 1::int AS mask
        UNION ALL
        ${lateralComments}
      `
      : lateralComments;
  } else {
    commentHits = sql.join(
      search.patterns.map((_, index) => sql`
        SELECT c.issue_id, ${1 << index}::int AS mask
        FROM issue_comments c
        WHERE c.company_id = ${companyId} AND c.deleted_at IS NULL
          ${commentIssueGuard}
          AND ${taskSearchTermMatch(sql`c.body`, search, index)}
        GROUP BY c.issue_id
      `),
      sql` UNION ALL `,
    );
  }

  let documentHits: SQL;
  if (!includeContext || n === 0 || literalCandidateIds?.length === 0) {
    documentHits = sql`SELECT NULL::uuid AS issue_id, 0::int AS mask WHERE false`;
  } else if (n === 1 && contextProbe?.precomputedDocumentIssueIds !== undefined) {
    const precomputed = literalCandidateIds
      ? contextProbe.precomputedDocumentIssueIds.filter((id) => literalCandidateIds.includes(id))
      : contextProbe.precomputedDocumentIssueIds;
    documentHits = precomputed.length === 0
      ? sql`SELECT NULL::uuid AS issue_id, 0::int AS mask WHERE false`
      : sql`SELECT unnest(${sql.param([...precomputed])}::uuid[]) AS issue_id, 1::int AS mask`;
  } else if (n === 1 && contextProbe?.broadDocumentShortCircuit) {
    documentHits = sql`
      WITH doc_title_hits AS MATERIALIZED (
        SELECT d.issue_id
        FROM issue_documents d
        JOIN documents body ON body.id = d.document_id AND body.company_id = d.company_id
        WHERE d.company_id = ${companyId}
          ${documentIssueGuard}
          AND ${taskSearchTermMatch(sql`body.title`, search, 0)}
        GROUP BY d.issue_id
      ),
      remaining_doc_issues AS MATERIALIZED (
        SELECT DISTINCT d.issue_id
        FROM issue_documents d
        JOIN issues ON issues.id = d.issue_id AND issues.company_id = d.company_id
        LEFT JOIN doc_title_hits t ON t.issue_id = d.issue_id
        WHERE d.company_id = ${companyId}
          AND ${visibleIssueCondition()}
          ${readCondition ? sql`AND ${readCondition}` : sql``}
          ${scopeFilter ? sql`AND ${scopeFilter}` : sql``}
          ${documentIssueGuard}
          AND t.issue_id IS NULL
      )
      SELECT issue_id, 1::int AS mask FROM doc_title_hits
      UNION ALL
      SELECT r.issue_id, 1::int AS mask
      FROM remaining_doc_issues r
      CROSS JOIN LATERAL (
        SELECT 1
        FROM issue_documents d2
        JOIN documents body ON body.id = d2.document_id AND body.company_id = d2.company_id
        WHERE d2.company_id = ${companyId}
          AND d2.issue_id = r.issue_id
          AND ${taskSearchTermMatch(sql`body.latest_body`, search, 0)}
        LIMIT 1
      ) hit
    `;
  } else {
    documentHits = sql.join(
      search.patterns.map((_, index) => sql`
        SELECT d.issue_id, ${1 << index}::int AS mask
        FROM issue_documents d
        JOIN documents body ON body.id = d.document_id AND body.company_id = d.company_id
        WHERE d.company_id = ${companyId}
          ${documentIssueGuard}
          AND ${taskSearchTermMatch(sql`body.title`, search, index)}
        GROUP BY d.issue_id
        UNION ALL
        SELECT d.issue_id, ${1 << index}::int AS mask
        FROM issue_documents d
        JOIN documents body ON body.id = d.document_id AND body.company_id = d.company_id
        WHERE d.company_id = ${companyId}
          ${documentIssueGuard}
          AND (body.title IS NULL OR NOT (${taskSearchTermMatch(sql`body.title`, search, index)}))
          AND ${taskSearchTermMatch(sql`body.latest_body`, search, index)}
        GROUP BY d.issue_id
      `),
      sql` UNION ALL `,
    );
  }

  const comments = n <= 1
    ? commentHits
    : sql`
      SELECT issue_id, bit_or(mask)::int AS mask
      FROM (${commentHits}) ch
      GROUP BY issue_id
    `;
  const documents = !includeContext
    || n === 0
    || literalCandidateIds?.length === 0
    || (n === 1 && (contextProbe?.precomputedDocumentIssueIds !== undefined || contextProbe?.broadDocumentShortCircuit))
    ? documentHits
    : sql`
      SELECT issue_id, bit_or(mask)::int AS mask
      FROM (${documentHits}) dh
      GROUP BY issue_id
    `;
  return { comments, documents };
}

export function taskSearchFuzzyCondition(search: TaskSearch): { allowed: boolean; predicate: SQL<boolean> } {
  const n = search.tokens.length;
  const titleTerms = taskSearchTitleTerms(search);
  const allowed = n > 0
    && !search.terms.some((term) => term.quoted)
    && search.terms.some((term) => /^[\p{L}]{4,255}$/u.test(term.text))
    && !/^[a-z][a-z0-9]*[- ]?\d+$/i.test(search.normalizedQuery);
  if (!allowed) return { allowed: false, predicate: sql`false` };
  const fuzzyTerms = search.terms.map((term, index) => {
    if (!/^[\p{L}]{4,255}$/u.test(term.text)) return titleTerms[index]!;
    // Bound both arguments before calling fuzzystrmatch (255-character limit).
    // Cheap length checks prune word pairs before bounded edit-distance work.
    const edits = sql`CASE WHEN least(char_length(word), ${Array.from(term.text).length}) >= 6 THEN 2
      WHEN least(char_length(word), ${Array.from(term.text).length}) >= 5 THEN 1 ELSE 0 END`;
    return sql`(${titleTerms[index]!} OR EXISTS (
      SELECT 1 FROM regexp_split_to_table(lower(issues.title), '[^[:alnum:]]+') AS word
      WHERE CASE WHEN char_length(word) BETWEEN 4 AND 255
        AND abs(char_length(word) - ${Array.from(term.text).length}) <= ${edits}
        THEN levenshtein_less_equal(${term.text}, word, ${edits}) <= ${edits}
        ELSE false END
    ))`;
  });
  return {
    allowed: true,
    predicate: sql`CASE WHEN ${coverage(titleTerms)} = ${n} THEN false
      ELSE (${sql.join(fuzzyTerms, sql` AND `)}) END`,
  };
}

/** Shared task retrieval for company search and issue-list/command-palette search.
 * Uses existing pg_trgm indexes and current rows: no derived corpus or worker.
 * Comment/document hits are aggregated in a single bitmask pass per table, and
 * multi-token intersections prune candidates before reading descriptions, regex
 * word-boundary flags, privacy walks, or display status.
 */
export function taskSearchCtes(
  companyId: string,
  search: TaskSearch,
  includeContext = true,
  fallbackFilters?: SQL,
  readCondition?: SQL<boolean>,
  options?: TaskSearchCtesOptions,
): SQL {
  const n = search.tokens.length;
  const includeDisplayStatus = options?.includeDisplayStatus === true;
  const includeFieldMatchFlags = options?.includeFieldMatchFlags === true;
  const scopeFilter = options?.scopeFilter;
  const matchedBaseName = includeDisplayStatus ? sql`matched_base` : sql`matched`;
  const inlineDisplayStatusColumn = includeDisplayStatus ? sql`` : sql`issues.status AS display_status, `;

  if (n === 0) {
    const emptyMatch = search.normalizedQuery.length === 0 ? sql`true` : sql`false`;
    return sql`
      WITH ${matchedBaseName} AS MATERIALIZED (
        SELECT issues.id, issues.identifier, issues.title,
          issues.status, ${inlineDisplayStatusColumn}issues.unblock_descriptor, issues.priority, issues.assignee_agent_id, issues.assignee_user_id,
          issues.project_id, issues.created_at, issues.updated_at,
          false AS ident_exact, false AS ident_starts, false AS ident_phrase, false AS ident_token,
          false AS title_exact, false AS title_starts, false AS title_phrase, false AS title_token,
          false AS desc_phrase, false AS desc_token,
          0 AS title_coverage, 0 AS title_word_coverage, 0 AS issue_coverage,
          0 AS comment_coverage, 0 AS document_coverage, 0 AS token_coverage,
          false AS fuzzy_title, false AS comment_match, false AS document_match
        FROM issues
        WHERE ${emptyMatch}
          AND issues.company_id = ${companyId} AND ${visibleIssueCondition()} AND ${readCondition ?? sql`true`}
          ${scopeFilter ? sql`AND ${scopeFilter}` : sql``}
      )${includeDisplayStatus ? sql`, ${issueDisplayStatusResolutionCtes(companyId)}` : sql``}
    `;
  }

  const fullTokenMask = (1 << n) - 1;
  const identBit = 1 << n;
  const literalCandidateIds = options?.literalCandidateIds ?? options?.contextProbe?.literalCandidateIds;
  const issueCandidateGuard = literalCandidateIds !== undefined
    ? literalCandidateIds.length === 0
      ? sql`AND false`
      : sql`AND issues.id = ANY(${sql.param([...literalCandidateIds])}::uuid[])`
    : sql``;
  // Several terms read all texts in one pass (`text_masks`), one term its own queries.
  const severalTerms = n > 1;
  const { comments, documents } = taskSearchContextMaskQueries(companyId, search, {
    includeContext,
    literalCandidateIds,
    contextProbe: options?.contextProbe,
    readCondition,
    scopeFilter,
  });

  const titleTerms = taskSearchTitleTerms(search);
  const issueTerms = taskSearchIssueTerms(search);
  const wordTerms = taskSearchWordTerms(search).map(
    (wordTerm, index) => sql`(${titleTerms[index]!} AND ${wordTerm})`,
  );
  const phraseMatch = (field: SQL) => sql`coalesce(${field} ILIKE ${search.containsPattern}, false)`;
  const identExact = taskSearchIdentExact(search);
  const identStarts = taskSearchIdentStarts(search);
  const hasShortToken = search.tokens.some((token) => /^[\p{L}]{1,3}$/u.test(token));
  const singleDirectIdentToken = n === 1 && !hasShortToken && search.identifierQuery === search.tokens[0];
  const issueBitmask = singleDirectIdentToken
    ? sql`(CASE WHEN (${identExact} OR ${identStarts}) THEN 3 ELSE 1 END)::int`
    : taskSearchIssueBitmask(search);
  const { allowed: fuzzyAllowed, predicate: fuzzy } = taskSearchFuzzyCondition(search);

  // Carry flags, not potentially large bodies, through materialized stages.
  // Coverage and context flags come directly from the bitmasks instead of
  // repeating `IN (SELECT ...)` subplans or re-scanning `description`.
  const projectFlags = (input: {
    fuzzyMatch: SQL;
    issueMaskExpr: SQL;
    commentMaskExpr: SQL;
    documentMaskExpr: SQL;
    guardByIssueMask?: boolean;
  }) => {
    const combinedMask = sql`(${input.issueMaskExpr} | ${input.commentMaskExpr} | ${input.documentMaskExpr})`;
    const hasIssueMatch = input.guardByIssueMask ? sql`${input.issueMaskExpr} <> 0` : null;
    const hasIdentMatch = input.guardByIssueMask ? sql`((${input.issueMaskExpr} & ${identBit}) <> 0)` : null;
    const identExactExpr = hasIdentMatch ? sql`(${hasIdentMatch} AND ${identExact})` : identExact;
    const identStartsExpr = hasIdentMatch ?? identStarts;
    const titleExactExpr = hasIssueMatch
      ? sql`(${hasIssueMatch} AND lower(issues.title) = ${search.phrase})`
      : sql`lower(issues.title) = ${search.phrase}`;
    const titleStartsExpr = hasIssueMatch
      ? sql`(${hasIssueMatch} AND issues.title ILIKE ${search.startsWithPattern})`
      : sql`issues.title ILIKE ${search.startsWithPattern}`;
    const titlePhraseExpr = hasIssueMatch && !hasShortToken
      ? sql`(${hasIssueMatch} AND ${phraseMatch(sql`issues.title`)})`
      : phraseMatch(sql`issues.title`);
    const titleCoverageExpr = hasIssueMatch
      ? sql`CASE WHEN ${hasIssueMatch} THEN ${coverage(titleTerms)} ELSE 0 END`
      : coverage(titleTerms);
    const titleWordCoverageExpr = hasIssueMatch
      ? sql`CASE WHEN ${hasIssueMatch} THEN ${coverage(wordTerms)} ELSE 0 END`
      : coverage(wordTerms);
    const fieldFlags = includeFieldMatchFlags
      ? sql`
        ${phraseMatch(sql`issues.identifier`)} AS ident_phrase,
        ${taskSearchFieldMatch(sql`issues.identifier`, search)} AS ident_token,
        ${taskSearchFieldMatch(sql`issues.title`, search)} AS title_token,
        ${phraseMatch(sql`issues.description`)} AS desc_phrase,
        ${taskSearchFieldMatch(sql`issues.description`, search)} AS desc_token,`
      : sql`
        false AS ident_phrase,
        false AS ident_token,
        false AS title_token,
        false AS desc_phrase,
        false AS desc_token,`;
    return sql`
      SELECT issues.id, issues.identifier, issues.title,
        issues.status, ${inlineDisplayStatusColumn}issues.unblock_descriptor, issues.priority, issues.assignee_agent_id, issues.assignee_user_id,
        issues.project_id, issues.created_at, issues.updated_at,
        ${identExactExpr} AS ident_exact, ${identStartsExpr} AS ident_starts,
        ${titleExactExpr} AS title_exact,
        ${titleStartsExpr} AS title_starts,
        ${titlePhraseExpr} AS title_phrase,
        ${fieldFlags}
        ${titleCoverageExpr} AS title_coverage,
        ${titleWordCoverageExpr} AS title_word_coverage,
        ${popcountMask(input.issueMaskExpr, n)} AS issue_coverage,
        ${popcountMask(input.commentMaskExpr, n)} AS comment_coverage,
        ${popcountMask(input.documentMaskExpr, n)} AS document_coverage,
        ${popcountMask(combinedMask, n)} AS token_coverage,
        ${input.fuzzyMatch} AS fuzzy_title,
        (${input.commentMaskExpr} <> 0) AS comment_match,
        (${input.documentMaskExpr} <> 0) AS document_match
    `;
  };

  const literalMatchesSelect = sql`
    ${projectFlags({
      fuzzyMatch: sql`false`,
      issueMaskExpr: sql`lc.issue_mask`,
      commentMaskExpr: sql`lc.comment_mask`,
      documentMaskExpr: sql`lc.document_mask`,
      guardByIssueMask: true,
    })}
    FROM literal_candidates lc
    JOIN issues ON issues.id = lc.id
    WHERE issues.company_id = ${companyId} AND ${visibleIssueCondition()} AND ${readCondition ?? sql`true`}
      ${scopeFilter ? sql`AND ${scopeFilter}` : sql``}
  `;

  // Pruned masks cover literal candidates only; a fuzzy row needs its own.
  const completeFuzzyContext = severalTerms && includeContext && options?.contextProbe?.literalCandidateIds !== undefined;
  const fuzzyMasksName = completeFuzzyContext ? sql`fuzzy_masks` : sql`text_masks`;
  const matchedBaseMaterialization = includeDisplayStatus ? sql`NOT MATERIALIZED` : sql`MATERIALIZED`;

  const matchedCtes = fuzzyAllowed
    ? sql`
    literal_matches AS MATERIALIZED (
      ${literalMatchesSelect}
    ),
    fuzzy_candidates AS MATERIALIZED (
      SELECT issues.id FROM issues
      WHERE NOT EXISTS (
        SELECT 1 FROM literal_matches literal
        ${fallbackFilters ? sql`JOIN issues ON issues.id = literal.id WHERE ${fallbackFilters}` : sql``}
      )
        AND issues.company_id = ${companyId} AND ${visibleIssueCondition()} AND ${readCondition ?? sql`true`}
        ${scopeFilter ? sql`AND ${scopeFilter}` : sql``}
        AND ${fuzzy}
    ),
    ${completeFuzzyContext ? sql`
    fuzzy_masks AS MATERIALIZED (
      ${taskSearchTextMasks(companyId, search, { contextGuard: (issueId) => sql`${issueId} IN (SELECT id FROM fuzzy_candidates)` })}
    ),` : sql``}
    ${matchedBaseName} AS ${matchedBaseMaterialization} (
      SELECT * FROM literal_matches
      UNION ALL
      ${projectFlags({
        fuzzyMatch: sql`true`,
        issueMaskExpr: taskSearchBitmaskOf(issueTerms),
        commentMaskExpr: severalTerms ? sql`COALESCE(tm.c_mask, 0)` : sql`COALESCE(cm.mask, 0)`,
        documentMaskExpr: severalTerms ? sql`COALESCE(tm.d_mask, 0)` : sql`COALESCE(dm.mask, 0)`,
      })}
      FROM fuzzy_candidates fc
      JOIN issues ON issues.id = fc.id
      ${severalTerms ? sql`LEFT JOIN ${fuzzyMasksName} tm ON tm.id = issues.id` : sql`
      LEFT JOIN comment_masks cm ON cm.issue_id = issues.id
      LEFT JOIN document_masks dm ON dm.issue_id = issues.id`}
    )${includeDisplayStatus ? sql`,
    ${issueDisplayStatusResolutionCtes(companyId)}` : sql``}`
    : sql`
    ${matchedBaseName} AS MATERIALIZED (
      ${literalMatchesSelect}
    )${includeDisplayStatus ? sql`,
    ${issueDisplayStatusResolutionCtes(companyId)}` : sql``}`;

  if (severalTerms) {
    // `literal_matches` applies `readCondition` and `scopeFilter`. A privacy walk
    // in the text scan would keep it from running in parallel.
    const issueCondition = sql`issues.company_id = ${companyId} AND ${visibleIssueCondition()}
      ${scopeFilter && !options?.scopeFilterAfterMasks ? sql`AND ${scopeFilter}` : sql``}
      ${issueCandidateGuard}`;
    return sql`
      WITH text_masks AS MATERIALIZED (
        ${taskSearchTextMasks(companyId, search, {
          issueCondition,
          includeContext,
          contextGuard: literalCandidateIds && ((issueId) => sql`${issueId} = ANY(${sql.param([...literalCandidateIds])}::uuid[])`),
        })}
      ),
      literal_candidates AS MATERIALIZED (
        SELECT id, i_mask AS issue_mask, c_mask AS comment_mask, d_mask AS document_mask
        FROM text_masks
        WHERE ((i_mask | c_mask | d_mask) & ${fullTokenMask}) = ${fullTokenMask} OR (i_mask & ${identBit}) <> 0
      ),
      ${matchedCtes}
    `;
  }

  const issueMasksBody = n === 1 && !hasShortToken
    ? sql`
      SELECT issues.id, ${issueBitmask} AS mask
      FROM issues
      WHERE issues.company_id = ${companyId} AND ${visibleIssueCondition()}
        ${readCondition ? sql`AND ${readCondition}` : sql``}
        ${scopeFilter ? sql`AND ${scopeFilter}` : sql``}
        ${issueCandidateGuard}
        AND (
          ${taskSearchAny(sql`issues.title`, search)}
          OR ${taskSearchAny(sql`issues.identifier`, search)}
          ${singleDirectIdentToken ? sql`` : sql`OR ${identStarts}`}
        )
      UNION ALL
      SELECT issues.id, 1::int AS mask
      FROM issues
      WHERE issues.company_id = ${companyId} AND ${visibleIssueCondition()}
        ${readCondition ? sql`AND ${readCondition}` : sql``}
        ${scopeFilter ? sql`AND ${scopeFilter}` : sql``}
        ${issueCandidateGuard}
        AND NOT (
          ${taskSearchAny(sql`issues.title`, search)}
          OR coalesce(issues.identifier, '') ILIKE ${search.patterns[0]!}
          ${singleDirectIdentToken ? sql`` : sql`OR coalesce(issues.identifier, '') ILIKE ${escapeTaskSearchPattern(search.identifierQuery) + "%"}`}
        )
        AND ${taskSearchTermMatch(sql`issues.description`, search, 0)}
    `
    : sql`
      SELECT issues.id, ${issueBitmask} AS mask
      FROM issues
      WHERE issues.company_id = ${companyId} AND ${visibleIssueCondition()}
        ${readCondition ? sql`AND ${readCondition}` : sql``}
        ${scopeFilter ? sql`AND ${scopeFilter}` : sql``}
        ${issueCandidateGuard}
        AND (
          ${taskSearchAny(sql`issues.title`, search)}
          OR ${taskSearchAny(sql`issues.identifier`, search)}
          OR ${taskSearchAny(sql`issues.description`, search)}
          ${singleDirectIdentToken ? sql`` : sql`OR ${identStarts}`}
        )
    `;

  return sql`
    WITH comment_masks AS MATERIALIZED (${comments}),
    document_masks AS MATERIALIZED (${documents}),
    issue_masks AS MATERIALIZED (
      ${issueMasksBody}
    ),
    literal_candidates AS MATERIALIZED (
      SELECT
        id,
        bit_or(i_mask)::int AS issue_mask,
        bit_or(c_mask)::int AS comment_mask,
        bit_or(d_mask)::int AS document_mask
      FROM (
        SELECT id, mask AS i_mask, 0::int AS c_mask, 0::int AS d_mask FROM issue_masks
        UNION ALL
        SELECT issue_id AS id, 0::int AS i_mask, mask AS c_mask, 0::int AS d_mask FROM comment_masks
        UNION ALL
        SELECT issue_id AS id, 0::int AS i_mask, 0::int AS c_mask, mask AS d_mask FROM document_masks
      ) hits
      GROUP BY id
      HAVING ((bit_or(i_mask) | bit_or(c_mask) | bit_or(d_mask)) & ${fullTokenMask}) = ${fullTokenMask}
          OR (bit_or(i_mask) & ${identBit}) <> 0
    ),
    ${matchedCtes}
  `;
}
