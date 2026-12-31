import { and, desc, eq, max, ne, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import type { LastRunRecord } from "./conversation-keep-rule.fork.js";
import { parseObject } from "../../adapters/utils.js";
import { connectionInstructionNames } from "../connection-instructions.js";
import { submitsNoTaskOpening } from "../execution-continuation.js";
import { stableHash } from "../tool-catalog-hash.js";

/**
 * Fork: what a kept conversation is told, once, about the settings that changed since its last turn: names of skills, app
 * notes and environment variables. Never a value. Of a note only the text that was taken away: the next launch carries the
 * others itself.
 */
const MAX_LINES = 20;
const MAX_LENGTH = 160;
/** Removed notes told with their text, and the characters of one. More of them in one change are told by name. */
const MAX_QUOTES = 10;
const MAX_QUOTE_LENGTH = 2_000;

/**
 * The earlier turns of a kept conversation still hold a removed note's text, and the agent's replies that followed it. Told only
 * the note's name, a real model went on following the text: it took it for a line of the agent's own instructions. So the text is
 * quoted, as one JSON string on one line.
 */
const QUOTED_NOTE = /^App note ("(?:[^"\\]|\\.)*") was removed\. It said: ("(?:[^"\\]|\\.)*")\. /;
const NAMED_NOTE = /^app note removed: ("(?:[^"\\]|\\.)*")$/;
/** Where the text isn't quoted: past the limits above, and where nothing proves that this conversation was given it (settingsNoticeFor). */
const REMOVED_NOTE = "A note of this connection was taken away; don't follow it any more, even where your earlier replies followed it";

function quotedNote(name: string, text: string) {
  const long = text.length > MAX_QUOTE_LENGTH;
  return `App note ${JSON.stringify(name)} was removed. It said: ${JSON.stringify(long ? `${text.slice(0, MAX_QUOTE_LENGTH)}…` : text)}. `
    + `That no longer applies, even where your earlier replies followed it${long ? `. ${REMOVED_NOTE}` : ""}`;
}

/** A note's own text, without the line that names its connection. */
const noteText = (block: string) => block.split("\n\n").slice(1).join("\n\n");
/** The note that says all of this text now, on lines of its own: a renamed connection's, or one it was moved into. */
const noteThatStillSays = (text: string, notes: ReadonlyMap<string, string>) =>
  [...notes].find(([, block]) => `\n${noteText(block)}\n`.includes(`\n${text}\n`))?.[0];

function removedNoteLines(names: readonly string[], before: ReadonlyMap<string, string>, now: ReadonlyMap<string, string>) {
  const lines: string[] = [], onlyNamed: string[] = [];
  for (const name of names) {
    const text = noteText(before.get(name)!), still = text ? noteThatStillSays(text, now) : undefined;
    if (still !== undefined) lines.push(`app note ${JSON.stringify(name)} is gone, but what it said still applies: app note ${JSON.stringify(still)} says it now`);
    else if (text && lines.length < MAX_QUOTES) lines.push(quotedNote(name, text));
    else onlyNamed.push(name);
  }
  return [...lines, ...listed("app note", onlyNamed, "removed")];
}

/** The lines as they are saved for a later turn: a removed note by its name alone. Another server may read them, one that tells them as
 * they are. settingsNoticeFor finds the text again in the runs that gave it to the conversation. */
export function linesToSave(lines: readonly string[]): string[] {
  return lines.map(line => { const name = QUOTED_NOTE.exec(line)?.[1]; return name ? `app note removed: ${name}` : line; });
}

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
    const notesBefore = connectionInstructionNames(lastRun.connectionInstructions?.text), notesNow = connectionInstructionNames(input.connectionInstructions?.text);
    const notes = differences(notesBefore, notesNow);
    lines.push(...listed("skill", skills.added, "added"), ...listed("skill", skills.removed, "removed"), ...listed("skill", skills.changed, "updated"),
      ...listed("app note", notes.added, "added"), ...removedNoteLines(notes.removed, notesBefore, notesNow), ...listed("app note", notes.changed, "changed"));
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
    .map(line => line.length > MAX_LENGTH && !QUOTED_NOTE.test(line) && !NAMED_NOTE.test(line) ? `${line.slice(0, MAX_LENGTH - 1)}…` : line))].slice(0, MAX_LINES);
}

export function settingsChangeNotice(lines: readonly string[]): string | null {
  if (!lines.length) return null;
  const quotes = lines.filter(line => QUOTED_NOTE.test(line)), others = lines.filter(line => !QUOTED_NOTE.test(line));
  return ["This is a Paperclip system notice, not a message from a person",
    ...(others.length ? [`Changed since your last turn, and in effect now: ${others.join("; ")}`] : []),
    ...(others.some(line => /^app notes? removed: /.test(line)) ? [REMOVED_NOTE] : []),
    ...quotes].map(sentence => `${sentence}.`).join(" ");
}

/**
 * The standing app notes that this very conversation was given, the newest first: those of each run whose turn its provider thread accepted. A run that
 * failed before its turn gave nothing, nor did a Compact now run, which sends no text. The session's own number is no proof: it stays
 * when the provider's thread is replaced.
 */
async function notesGiven(db: Db, { companyId, runId, sessionId, threadId }: { companyId: string; runId: string; sessionId: string; threadId: string | null | undefined }) {
  if (!threadId) return [];
  const rows = await db.select({ text: sql<string | null>`${heartbeatRuns.runnerProfileJson} #>> '{nativeExecutionInput,runtimeContext,connectionInstructions,text}'`,
    // Only what submitsNoTaskOpening reads.
    context: sql<unknown>`jsonb_build_object('contextCompactionRequestId', ${heartbeatRuns.contextSnapshot} -> 'contextCompactionRequestId',
      'goalControlRequestId', ${heartbeatRuns.contextSnapshot} -> 'goalControlRequestId', 'resumeSessionGoalHeartbeat', ${heartbeatRuns.contextSnapshot} -> 'resumeSessionGoalHeartbeat')` })
    .from(heartbeatRuns).innerJoin(heartbeatRunEvents, and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, heartbeatRuns.id),
      eq(heartbeatRunEvents.eventType, "turn.accepted"),
      sql`(select opened.payload #>> '{prpEvent,payload,providerSessionId}' from ${heartbeatRunEvents} opened where opened.run_id = ${heartbeatRuns.id}
        and opened.event_type in ('session.started', 'session.resumed', 'session.reconciled') and opened.seq < ${heartbeatRunEvents.seq}
        order by opened.seq desc limit 1) = ${threadId}`))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeSessionId, sessionId), ne(heartbeatRuns.id, runId)))
    .groupBy(sql`1`, sql`2`).orderBy(desc(max(heartbeatRuns.createdAt)));
  return rows.flatMap(row => row.text && !submitsNoTaskOpening(row.context) ? [row.text] : []);
}

/** The notice for the conversation that goes on. A removed note's text is quoted only if this conversation was given it: it may have been
 * taken away because it should not be read. A line saved by an earlier run is dropped when its text applies again by now. */
export async function settingsNoticeFor(db: Db, conversation: Parameters<typeof notesGiven>[1], lines: readonly string[],
  connectionInstructions: { text: string } | null | undefined): Promise<string | null> {
  const given = lines.some(line => QUOTED_NOTE.test(line) || NAMED_NOTE.test(line)) ? await notesGiven(db, conversation) : [];
  const now = connectionInstructionNames(connectionInstructions?.text);
  let quotes = lines.filter(line => QUOTED_NOTE.test(line)).length;
  return settingsChangeNotice(boundedLines(lines.flatMap(line => {
    const [, name, quote] = QUOTED_NOTE.exec(line) ?? [];
    if (quote) return given.some(text => text.includes((JSON.parse(quote) as string).replace(/…$/, ""))) ? line : `app note removed: ${name}`;
    const saved = NAMED_NOTE.exec(line)?.[1];
    if (!saved) return line;
    const noteName = JSON.parse(saved) as string;
    const block = given.map(text => connectionInstructionNames(text).get(noteName)).find(found => found !== undefined);
    const text = block ? noteText(block) : "";
    if (text ? noteThatStillSays(text, now) !== undefined : now.has(noteName)) return [];
    return text && quotes++ < MAX_QUOTES ? quotedNote(noteName, text) : line;
  })));
}
