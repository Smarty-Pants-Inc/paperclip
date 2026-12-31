import { and, desc, eq, inArray, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import type { LastRunRecord } from "./conversation-keep-rule.fork.js";
import { parseObject } from "../../adapters/utils.js";
import { connectionNotes } from "../connection-instructions.js";
import { submitsNoTaskOpening } from "../execution-continuation.js";
import { stableHash } from "../tool-catalog-hash.js";

/**
 * Fork: what a kept conversation is told, once, about the settings that changed since its last turn: names of skills, app
 * notes and environment variables. Never a value. Of a note only the text that was taken away: the next launch carries the
 * others itself.
 */
const MAX_LINES = 20;
const MAX_LENGTH = 160;
/** Removed notes told with their text. More of them in one change are told by name. */
const MAX_QUOTES = 10;

type Notes = ReadonlyMap<string, { name: string; text: string }>;

/** Where the text isn't quoted: past the limit above, and where the last run was not the turn that gave it to this conversation. */
const REMOVED_NOTE = "A note of this connection was taken away; don't follow it any more, even where your earlier replies followed it";
/**
 * The earlier turns of a kept conversation still hold a removed note's text, and the agent's replies that followed it. Told only
 * the note's name, a real model went on following the text: it took it for a line of the agent's own instructions. So the text is
 * quoted, as one JSON string on one line.
 */
const quotedNote = (name: string, text: string) => `App note ${JSON.stringify(name)} was removed. It said: ${JSON.stringify(text)}. `
  + "That no longer applies, even where your earlier replies followed it";

/** By the connection's id, whole text against whole text. A text that another connection has now is not gone. */
function noteChanges(before: Notes, now: Notes) {
  const texts = new Set([...now.values()].map(note => note.text));
  return {
    added: [...now].flatMap(([id, note]) => before.has(id) ? [] : [note.name]),
    removed: [...before].flatMap(([id, note]) => now.has(id) || texts.has(note.text) ? [] : [note]),
    changed: [...now].flatMap(([id, { name, text }]) => before.has(id) && (before.get(id)!.text !== text || before.get(id)!.name !== name) ? [name] : []),
  };
}
const noteLines = ({ added, removed, changed }: { added: string[]; removed: { name: string }[]; changed: string[] }) => [
  ...listed("app note", added, "added"), ...listed("app note", removed.map(note => note.name), "removed"), ...listed("app note", changed, "changed")];

const ABOUT_NOTES = /^app notes? (?:added|removed|changed)(?:: |$)/, SAYS_REMOVED = /^app notes? removed/, NOTE_REMOVED = "app note removed";
/** What a run could not tell is saved for the next turn. Of notes only that there is something to tell: which words are right depends on the
 * notes of that turn (settingsNoticeFor). An older server tells these lines as they are. */
export const linesToSave = (lines: readonly string[]) => [...new Set(lines.map(line =>
  !ABOUT_NOTES.test(line) ? line : SAYS_REMOVED.test(line) ? NOTE_REMOVED : "app notes changed"))];

const quoted = (names: Iterable<string>) => [...names].sort().map(name => JSON.stringify(name)).join(", ");
function listed(what: string, names: Iterable<string>, happened: string) {
  const all = [...names];
  return all.length ? [`${what}${all.length === 1 ? "" : "s"} ${happened}: ${quoted(all)}`] : [];
}

/** Compares two named sets by a content key. */
function differences(before: ReadonlyMap<string, string>, after: ReadonlyMap<string, string>) {
  return {
    added: [...after.keys()].filter(name => !before.has(name)),
    removed: [...before.keys()].filter(name => !after.has(name)),
    changed: [...after].flatMap(([name, content]) => before.has(name) && before.get(name) !== content ? [name] : []),
  };
}

function secretVersions(manifest: unknown) {
  return new Map((Array.isArray(manifest) ? manifest : []).flatMap(value => {
    const entry = parseObject(value);
    return typeof entry.envKey === "string" && entry.envKey ? [[entry.envKey, JSON.stringify([entry.secretId, entry.version, entry.providerVersionRef ?? null])] as const] : [];
  }));
}

export function settingsChangeLines(input: {
  changed: readonly string[];
  lastRun: LastRunRecord | null;
  /** This run's own settings. */
  skills: unknown; connectionInstructions: { text: string } | null | undefined; manifest: unknown; agentEnv: unknown;
}): string[] {
  const { lastRun } = input;
  const lines: string[] = [];
  let explained = false;
  if (lastRun?.hasRuntimeContext) {
    const skillNames = (skills: unknown) => new Map((Array.isArray(skills) ? skills : []).map(value => {
      const skill = parseObject(value);
      // The digest that ends a runtime name keeps two skills of one name apart; it says nothing to a reader.
      return [String(skill.runtimeName ?? skill.key).replace(/--[0-9a-f]{10}$/, ""), String(skill.versionId ?? "")] as const;
    }));
    const skills = differences(skillNames(lastRun.skills), skillNames(input.skills));
    const notes = noteChanges(connectionNotes(lastRun.connectionInstructions?.text), connectionNotes(input.connectionInstructions?.text));
    lines.push(...listed("skill", skills.added, "added"), ...listed("skill", skills.removed, "removed"), ...listed("skill", skills.changed, "updated"),
      ...noteLines(notes));
    explained = lines.length > 0;
  } else if (input.changed.includes("runtimeSkills")) lines.push("the selected skills changed");
  if (input.changed.includes("secrets")) {
    const secrets = lastRun ? differences(secretVersions(lastRun.manifest), secretVersions(input.manifest)) : null;
    if (!secrets) lines.push("environment variables changed");
    else {
      // A save of the same settings only gives the bindings new row ids. There is nothing to tell about that.
      explained = true;
      lines.push(...listed("environment variable", secrets.added, "added"), ...listed("environment variable", secrets.removed, "removed"),
        ...listed("environment variable", secrets.changed, "given a new value"));
    }
  }
  // Plain variables are recorded only as one sum over the agent's own environment, so they are not named.
  if (lastRun?.agentEnvFingerprint && lastRun.agentEnvFingerprint !== stableHash(input.agentEnv ?? null)
    && !lines.some(line => line.startsWith("environment variable"))) lines.push("environment variables changed");
  if (!explained && lines.length === 0 && input.changed.some(category => category === "adapterConfig" || category === "envBindings" || category === "agentRuntimeConfig")) {
    lines.push("the agent's settings or environment variables changed");
  }
  return boundedLines(lines);
}

export function boundedLines(lines: readonly unknown[]): string[] {
  return [...new Set(lines.filter((line): line is string => typeof line === "string" && line.length > 0)
    .map(line => line.length > MAX_LENGTH ? `${line.slice(0, MAX_LENGTH - 1)}…` : line))].slice(0, MAX_LINES);
}

export function settingsChangeNotice(lines: readonly string[], quotes: readonly string[] = []): string | null {
  if (!lines.length && !quotes.length) return null;
  const named = lines.filter(line => line !== NOTE_REMOVED);
  return ["This is a Paperclip system notice, not a message from a person",
    ...(named.length ? [`Changed since your last turn, and in effect now: ${named.join("; ")}`] : []),
    ...(lines.some(line => SAYS_REMOVED.test(line)) ? [REMOVED_NOTE] : []),
    ...quotes].map(sentence => `${sentence}.`).join(" ");
}

/**
 * The app notes that the last turn of this very conversation was given: a turn that its provider thread accepted, in a run that did not
 * fail. A Compact now run sends no text. The session's own number is no proof: it stays when the provider's thread is replaced.
 */
async function lastTurnGiven(db: Db, { companyId, sessionId, threadId }: { companyId: string; sessionId: string; threadId: string | null | undefined }) {
  if (!threadId) return null;
  const context = sql`${heartbeatRuns.runnerProfileJson} #> '{nativeExecutionInput,runtimeContext}'`;
  const rows = await db.select({ id: heartbeatRuns.id, recorded: sql<boolean>`coalesce(jsonb_typeof(${context}) = 'object', false)`,
    text: sql<string | null>`${context} #>> '{connectionInstructions,text}'`,
    // Only what submitsNoTaskOpening reads.
    context: sql<unknown>`jsonb_build_object('contextCompactionRequestId', ${heartbeatRuns.contextSnapshot} -> 'contextCompactionRequestId',
      'goalControlRequestId', ${heartbeatRuns.contextSnapshot} -> 'goalControlRequestId', 'resumeSessionGoalHeartbeat', ${heartbeatRuns.contextSnapshot} -> 'resumeSessionGoalHeartbeat')` })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeSessionId, sessionId),
      inArray(heartbeatRuns.status, ["succeeded", "cancelled"]),
      sql`exists (select 1 from ${heartbeatRunEvents} accepted where accepted.company_id = ${companyId} and accepted.run_id = ${heartbeatRuns.id}
        and accepted.event_type = 'turn.accepted' and (select opened.payload #>> '{prpEvent,payload,providerSessionId}' from ${heartbeatRunEvents} opened
          where opened.company_id = ${companyId} and opened.run_id = ${heartbeatRuns.id} and opened.seq < accepted.seq
            and opened.event_type in ('session.started', 'session.resumed', 'session.reconciled') order by opened.seq desc limit 1) = ${threadId})`))
    .orderBy(desc(heartbeatRuns.createdAt)).limit(20);
  const run = rows.find(row => !submitsNoTaskOpening(row.context));
  return run?.recorded ? { runId: run.id, notes: connectionNotes(run.text) } : null;
}

/**
 * The notice for the conversation that goes on. What it says about app notes is worked out now, from the notes its last turn was given and
 * today's. A removed text may have been taken away because it should not be read, so it is quoted only where that turn was also the last run.
 */
export async function settingsNoticeFor(db: Db, conversation: Parameters<typeof lastTurnGiven>[1] & { lastRunId: string | null }, lines: readonly string[],
  connectionInstructions: { text: string } | null | undefined): Promise<string | null> {
  const last = lines.some(line => ABOUT_NOTES.test(line)) ? await lastTurnGiven(db, conversation) : null;
  // A removal, and no note on record: the lines are all there is.
  if (!last || (!last.notes.size && lines.some(line => SAYS_REMOVED.test(line)))) return settingsChangeNotice(lines);
  const changes = noteChanges(last.notes, connectionNotes(connectionInstructions?.text));
  const quotes = last.runId === conversation.lastRunId ? changes.removed.slice(0, MAX_QUOTES) : [];
  // Gone since the last run, though the last turn never had it: a run that failed may have given it.
  const since = changes.removed.length ? [] : lines.filter(line => SAYS_REMOVED.test(line) && line !== NOTE_REMOVED);
  return settingsChangeNotice([...lines.filter(line => !ABOUT_NOTES.test(line)), ...since, ...noteLines({ ...changes, removed: changes.removed.slice(quotes.length) })],
    quotes.map(note => quotedNote(note.name, note.text)));
}
