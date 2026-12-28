import type { LastRunRecord } from "./conversation-keep-rule.fork.js";
import { parseObject } from "../../adapters/utils.js";
import { connectionInstructionNames } from "../connection-instructions.js";
import { stableHash } from "../tool-catalog-hash.js";

/**
 * Fork: what a kept conversation is told, once, about the settings that changed since its last turn: names of skills, app
 * notes and environment variables. Never a value, and never the text of a note: the next launch carries those itself.
 */
const MAX_LINES = 20;
const MAX_LENGTH = 160;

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
    const notes = differences(connectionInstructionNames(lastRun.connectionInstructions?.text), connectionInstructionNames(input.connectionInstructions?.text));
    lines.push(...listed("skill", skills.added, "added"), ...listed("skill", skills.removed, "removed"), ...listed("skill", skills.changed, "updated"),
      ...listed("app note", notes.added, "added"), ...listed("app note", notes.removed, "removed"), ...listed("app note", notes.changed, "changed"));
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

export function settingsChangeNotice(lines: readonly string[]): string | null {
  return lines.length ? "This is a Paperclip system notice, not a message from a person. "
    + `Changed since your last turn, and in effect now: ${lines.join("; ")}.` : null;
}
