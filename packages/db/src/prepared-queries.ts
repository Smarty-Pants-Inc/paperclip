type Method = (this: unknown, ...args: unknown[]) => unknown;

export const PREPARED_QUERY_TEXT_LIMIT = 1_000;
export const PREPARED_QUERY_TEXT_MAX_LENGTH = 8_192;
/** A marked text may be this long. The marks are few and read one by one, so the usual limit does not hold for them. */
export const MARKED_PREPARED_QUERY_TEXT_MAX_LENGTH = 40_960;
export const LONG_PREPARED_SELECT_HINT = "/* paperclip:prepare-long */";
const USE_COUNT_WINDOW_MS = 10 * 60_000;
/** Bounds the memory of the use counts. A server sends far fewer different texts in one window. */
const USE_COUNT_TEXT_LIMIT = 5_000;
/** How many marks without a slot are reported, and how much of a name. The last report says that no more follow. */
const UNHELD_MARK_REPORT_LIMIT = 200;
const UNHELD_MARK_NAME_LENGTH = 64;
/** How many pinned texts a state holds outside the first-come limit. */
export const PREPARED_QUERY_PIN_LIMIT = 64;
/** How many texts one pin name holds, so one call site whose text varies cannot take every pin. Our server met up to six kinds at one site. */
export const PREPARED_QUERY_PIN_TEXTS_PER_NAME = 8;
const PIN_NAME = /^[a-z0-9][a-z0-9.-]{0,63}$/;
const ANY_MARK = /\/\* paperclip:prepare-(?:pin:([^ *]+)|long) \*\//;
const PINNED_PREFIX = /^\s*(?:select (?:distinct )?|with (?:recursive )?)\/\* paperclip:prepare-pin:([a-z0-9][a-z0-9.-]{0,63}) \*\/ /;
/**
 * The marker of a pinned SELECT: a hot statement held in a slot of its own, beside the first-come limit, so it stays
 * prepared when it first arrives after that limit has filled. Pin a statement with one fixed text, and name each call
 * site; one name holds at most PREPARED_QUERY_PIN_TEXTS_PER_NAME texts. Put it first in the select list, as the long
 * hint is: select ${preparedPinHint("name")} "id", ... or, for a statement that begins with it, right after WITH or
 * WITH RECURSIVE.
 *
 * Read a statement both ways before you mark it, on data like the server's: with a plan for its values and with the
 * plan PostgreSQL keeps, for the busiest and for a quiet company, each first on a new connection. PostgreSQL chooses by
 * an estimate that takes the average company for each one, and the first five calls on a connection decide.
 */
export function preparedPinHint(name: string): string {
  if (!PIN_NAME.test(name)) throw new Error(`invalid prepared pin name: ${name}`);
  return `/* paperclip:prepare-pin:${name} */`;
}

export type PreparedQueryStats = {
  /** First-come slots taken, out of the limit. A demoted text keeps its slot. */
  texts: number;
  /** Marked texts held, out of the pin limit. */
  pinned: number;
  unprepared: number;
  demoted: number;
  retried: number;
  restartedTransactions: number;
};

export type PreparedQueryState = {
  limit: number;
  maxLength: number;
  pinLimit: number;
  longSelectAvailable: boolean;
  /** The use, within ten minutes, at which a text takes a first-come slot. 1 is the first use. */
  afterUses: number;
  /** Uses of the texts without a slot since `countedSince`. */
  uses: Map<string, number>;
  countedSince: number;
  /** First-come texts, with the demoted ones among them. */
  texts: Set<string>;
  /** Marked texts, and how many pin slots were ever taken: a demoted pin does not free its slot. */
  pinned: Set<string>;
  pinsTaken: number;
  /** Pin slots taken per pin name. */
  pinNames: Map<string, number>;
  /** How long a marked text may be. */
  markedMaxLength: number;
  /** The one hinted long SELECT, held outside both budgets. */
  long: string | null;
  /** Texts no longer prepared. Each had a slot and none is given to another text, so their number is bounded too. */
  demoted: Set<string>;
  stats: Omit<PreparedQueryStats, "texts" | "pinned">;
};

type Counts = { created: number; executed: number; setup: string[] };
type Scope = { retry: "statement" | "restart" | "none"; begin?: string; counts: Counts };

type PendingQuery = {
  options: Record<string, unknown>;
  reject(error: unknown): void;
  resolve(value: unknown): void;
  isRaw?: unknown;
  cursorFn?: unknown;
  forEachFn?: unknown;
  onlyDescribe?: unknown;
  then(onFulfilled: (value: unknown) => void, onRejected: (error: unknown) => void): unknown;
};

export function createPreparedQueryState(options: { limit?: number; maxLength?: number; pinLimit?: number; afterUses?: number } = {}): PreparedQueryState {
  return {
    limit: options.limit ?? PREPARED_QUERY_TEXT_LIMIT,
    maxLength: options.maxLength ?? PREPARED_QUERY_TEXT_MAX_LENGTH,
    pinLimit: options.pinLimit ?? PREPARED_QUERY_PIN_LIMIT,
    longSelectAvailable: options.maxLength === undefined,
    afterUses: options.afterUses ?? 1,
    uses: new Map(),
    countedSince: performance.now(),
    texts: new Set(),
    pinned: new Set(),
    pinsTaken: 0,
    pinNames: new Map(),
    // Keep an explicit caller limit a hard cap, even for marked texts.
    markedMaxLength: options.maxLength ?? MARKED_PREPARED_QUERY_TEXT_MAX_LENGTH,
    long: null,
    demoted: new Set(),
    stats: { unprepared: 0, demoted: 0, retried: 0, restartedTransactions: 0 },
  };
}

export function preparedQueryStats(state: PreparedQueryState): PreparedQueryStats {
  return { texts: state.texts.size, pinned: state.pinned.size, ...state.stats };
}

export function isPreparedStatementFailure(error: unknown): error is { code: "26000" | "42P05" | "0A000" } {
  if (typeof error !== "object" || error === null) return false;
  const { code, routine, message } = error as { code?: unknown; routine?: unknown; message?: unknown };
  if (code === "26000" || code === "42P05") return true;
  return code === "0A000" && (routine === "RevalidateCachedQuery"
    || (typeof message === "string" && message.includes("cached plan must not change result type")));
}

/** A mark whose text holds no slot is planned on every call again, and nothing else shows it. Each reported name and
 * cause once per process, even across clients with separate slot budgets, and up to a limit, so that names which vary
 * cannot fill the memory or the log. */
const reportedUnheld = new Set<string>();
function reportUnheld(state: PreparedQueryState, mark: string, text: string, cause: string): void {
  if (reportedUnheld.size >= UNHELD_MARK_REPORT_LIMIT) return;
  // A copy, because a part of a string can keep the whole statement text it was cut from in memory. It is made before the
  // lookup, because a character that the cut splits is replaced in the copy.
  const name = Buffer.from(mark.slice(0, UNHELD_MARK_NAME_LENGTH)).toString(), key = `${name}:${cause}`;
  if (reportedUnheld.has(key)) return;
  reportedUnheld.add(key);
  const size = `${text.length} characters (limit ${state.markedMaxLength})`;
  const detail = cause === "too long" ? `${size} is too long` : `${cause}, ${size}`;
  console.warn(`Prepared statement mark "${name}" holds no slot of its own: ${detail}, `
    + `${state.pinNames.get(name) ?? 0} of ${PREPARED_QUERY_PIN_TEXTS_PER_NAME} texts of this name and ${state.pinsTaken} of ${state.pinLimit} slots taken`
    + (reportedUnheld.size < UNHELD_MARK_REPORT_LIMIT ? "" : ". No more marks are reported by this process"));
}
const markIn = (text: string) => { const mark = ANY_MARK.exec(text); return mark && (mark[1] ?? "long"); };

/** The counts start again every ten minutes, and sooner when too many different texts are counted. */
function countUse(state: PreparedQueryState, text: string): number {
  const now = performance.now();
  if (now - state.countedSince >= USE_COUNT_WINDOW_MS || (state.uses.size >= USE_COUNT_TEXT_LIMIT && !state.uses.has(text))) {
    state.uses.clear();
    state.countedSince = now;
  }
  const uses = (state.uses.get(text) ?? 0) + 1;
  state.uses.set(text, uses);
  return uses;
}

function shouldPrepare(state: PreparedQueryState, text: string): boolean {
  const refuse = () => { state.stats.unprepared++; return false; };
  if (state.demoted.has(text)) return refuse();
  if (state.texts.has(text) || state.pinned.has(text) || state.long === text) return true;
  // The one hinted long SELECT takes its own slot, whatever the other budgets hold. A demoted one may still occupy
  // backend memory, so its slot is not reused.
  if (text.length > state.maxLength && text.startsWith(`select ${LONG_PREPARED_SELECT_HINT} `)) {
    if (!state.longSelectAvailable || text.length > state.markedMaxLength) {
      reportUnheld(state, "long", text, text.length > state.markedMaxLength ? "too long" : "the long slot is taken");
      return refuse();
    }
    state.longSelectAvailable = false;
    state.long = text;
    return true;
  }
  const pinName = PINNED_PREFIX.exec(text)?.[1];
  if (pinName !== undefined) {
    const pinsOfName = state.pinNames.get(pinName) ?? 0;
    if (state.pinsTaken < state.pinLimit && pinsOfName < PREPARED_QUERY_PIN_TEXTS_PER_NAME && text.length <= state.markedMaxLength) {
      state.pinsTaken++;
      state.pinNames.set(pinName, pinsOfName + 1);
      state.pinned.add(text);
      return true;
    }
    reportUnheld(state, pinName, text, text.length > state.markedMaxLength ? "too long"
      : pinsOfName >= PREPARED_QUERY_PIN_TEXTS_PER_NAME ? "no slot left for this name" : "no pin slots left");
  } else {
    const misplaced = markIn(text);
    // A short text with the hint for a long one takes a first-come slot like any other.
    if (misplaced && (misplaced !== "long" || text.length > state.maxLength)) reportUnheld(state, misplaced, text, "the mark does not begin the statement");
  }
  if (text.length > state.maxLength) return refuse();
  // A pinned text past its name's bound or the pin limit competes for a first-come slot like any other.
  if (state.texts.size >= state.limit) return refuse();
  // A text keeps its slot for the life of the process, so one that comes only a few times must not take it.
  if (state.afterUses > 1 && countUse(state, text) < state.afterUses) return refuse();
  state.texts.add(text);
  state.uses.delete(text);
  if (state.texts.size >= state.limit) state.uses.clear();
  return true;
}

/** Stops preparing a text for the rest of the process. The old statement may still occupy backend memory, so its slot
 * stays taken. */
function demote(state: PreparedQueryState, text: string, code: string): void {
  if (state.demoted.has(text)) return;
  state.pinned.delete(text);
  if (state.long === text) state.long = null;
  state.demoted.add(text);
  state.stats.demoted++;
  const lost = markIn(text);
  if (!lost) return;
  const cause = code === "26000" ? "the prepared statement is gone"
    : code === "42P05" ? "the statement name is taken"
    : code === "0A000" ? "what it returns has changed" : "cause not known";
  reportUnheld(state, lost, text, `${cause}, so it is planned at every call until this process ends (${code})`);
}

const TRANSACTION_SETUP = /^\s*set\s+transaction\b/i;

function scope(retry: Scope["retry"], begin?: string, counts: Counts = { created: 0, executed: 0, setup: [] }): Scope {
  return { retry, begin, counts };
}

function track(query: PendingQuery, current: Counts, text: string | undefined, decide: () => unknown) {
  current.created++;
  let explicit: unknown = "prepare" in query.options ? query.options.prepare : undefined;
  const execution = { started: false, first: false, prepared: false };
  Object.defineProperty(query.options, "prepare", {
    enumerable: true,
    configurable: true,
    get: () => {
      if (!execution.started) {
        execution.started = true;
        execution.first = current.executed === current.setup.length;
        current.executed++;
        if (execution.first && text !== undefined && query.options.simple && TRANSACTION_SETUP.test(text)) current.setup.push(text);
      }
      const prepare = explicit ?? decide();
      execution.prepared = prepare === true;
      return prepare;
    },
    set: (value: unknown) => { explicit = value; },
  });
  return { execution, explicit: () => explicit };
}

export function installPreparedQueries(client: unknown, state: PreparedQueryState = createPreparedQueryState()): void {
  const visited = new WeakSet<object>();

  function visit(value: unknown, current: Scope): void {
    if ((typeof value !== "object" || value === null) && typeof value !== "function") return;
    if (visited.has(value)) return;
    visited.add(value);
    const target = value as Record<string, unknown>;
    const unsafe = target.unsafe;
    if (typeof unsafe === "function") {
      target.unsafe = function (this: unknown, ...args: unknown[]) {
        const index = args.length === 2 && !Array.isArray(args[1]) ? 1 : 2;
        const options = args[index] as Record<string, unknown> | undefined;
        if (options !== undefined && (options === null || typeof options !== "object")) {
          return Reflect.apply(unsafe, this, args);
        }
        if (index === 2 && args.length < 2) args[1] = [];
        const text = args[0];
        args[index] = { prepare: true, ...options };
        if (typeof text !== "string") return Reflect.apply(unsafe, this, args);
        const query = Reflect.apply(unsafe, this, args) as PendingQuery;
        const caller = (options !== undefined && "prepare" in options) || query.options.simple;
        if (!caller) delete query.options.prepare;
        const tracked = track(query, current.counts, text, () => shouldPrepare(state, text));
        const reject = query.reject;
        query.reject = (error: unknown) => {
          if (tracked.explicit() !== undefined || !isPreparedStatementFailure(error)) return reject(error);
          // A text without a slot was sent unprepared: it has nothing to lose.
          if (tracked.execution.prepared) demote(state, text, error.code);
          if (query.cursorFn || query.forEachFn || query.onlyDescribe || options?.onexecute) return reject(error);
          const params = index === 2 ? args[1] : [];
          const unprepared = { ...options, prepare: false };
          if (current.retry === "statement") {
            state.stats.retried++;
            const retry = Reflect.apply(unsafe, this, [text, params, unprepared]) as PendingQuery;
            retry.isRaw = query.isRaw;
            retry.then(query.resolve, reject);
            return;
          }
          if (current.retry !== "restart" || !tracked.execution.first || current.counts.created !== current.counts.executed) return reject(error);
          state.stats.restartedTransactions++;
          const run = (sql: string, ...rest: unknown[]) => Reflect.apply(unsafe, this, [sql, ...rest]) as PendingQuery;
          // One message, so that the connection is never idle in between. Where the pool sends one statement at a time, the
          // driver gives an idle connection back after the rollback, and a begin of its own would wait for good.
          const steps = [run(`rollback; begin ${current.begin ?? ""}`.trim()), ...current.counts.setup.map(setup => run(setup))];
          const retry = run(text, params, unprepared);
          retry.isRaw = query.isRaw;
          Promise.all([...steps, retry]).then(results => query.resolve(results[results.length - 1]), reject);
        };
        return query;
      } satisfies Method;
    }
    for (const method of ["begin", "savepoint"] as const) {
      const original = target[method];
      if (typeof original !== "function") continue;
      target[method] = function (this: unknown, ...args: unknown[]) {
        const begin = method === "begin" && typeof args[0] === "string" ? args[0].replace(/[^a-z ]/ig, "") : undefined;
        const inner = method === "begin" ? scope("restart", begin) : scope("none", undefined, current.counts);
        const wrapped = args.map(arg => typeof arg !== "function" ? arg : function (this: unknown, ...params: unknown[]) {
          visit(params[0], inner);
          return Reflect.apply(arg, this, [counted(params[0], inner), ...params.slice(1)]);
        });
        return Reflect.apply(original, this, wrapped);
      } satisfies Method;
    }
    const reserve = target.reserve;
    if (typeof reserve === "function") {
      target.reserve = function (this: unknown, ...args: unknown[]) {
        return Promise.resolve(Reflect.apply(reserve, this, args)).then(reserved => {
          visit(reserved, scope("none"));
          return reserved;
        });
      } satisfies Method;
    }
  }

  function counted(sql: unknown, current: Scope): unknown {
    if (typeof sql !== "function") return sql;
    return new Proxy(sql, {
      apply(target, self, args) {
        const result = Reflect.apply(target, self, args) as unknown;
        const strings = args[0] as { raw?: unknown } | undefined;
        if (Array.isArray(strings?.raw) && result instanceof Promise && "options" in result) {
          track(result as unknown as PendingQuery, current.counts, undefined, () => true);
        }
        return result;
      },
    });
  }

  visit(client, scope("statement"));
}
