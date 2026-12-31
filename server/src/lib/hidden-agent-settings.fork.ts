import { canonicalAgentConfiguration } from "@paperclipai/shared";
import { REDACTED_EVENT_VALUE, redactAgentAdapterConfig, redactEventPayload } from "../redaction.js";
import { unprocessable } from "../errors.js";

type Settings = Record<string, unknown>;
const isRecord = (value: unknown): value is Settings => typeof value === "object" && value !== null && !Array.isArray(value);
const same = (left: unknown, right: unknown) => canonicalAgentConfiguration(left) === canonicalAgentConfiguration(right);
const hasMark = (value: unknown) => JSON.stringify(value)?.includes(REDACTED_EVENT_VALUE) ?? false;

/** Fork: an agent's settings as every page shows them. The pages, a save of what they showed and a company's export all use this one rule. */
export function shownAgentSettings<T extends { adapterConfig?: unknown; runtimeConfig?: unknown; metadata?: unknown }>(agent: T): T {
  return {
    ...agent,
    ...(isRecord(agent.adapterConfig) ? { adapterConfig: redactAgentAdapterConfig(agent.adapterConfig) } : {}),
    ...(isRecord(agent.runtimeConfig) ? { runtimeConfig: redactEventPayload(agent.runtimeConfig) } : {}),
    ...(isRecord(agent.metadata) ? { metadata: redactEventPayload(agent.metadata) } : {}),
  };
}

const refuse = () => unprocessable("A redacted value was changed or moved. Keep it unchanged, remove it, or replace the entire value.");

/**
 * Fork: settings that came back from a page, with each hidden value as it is saved. A value that was typed stays as typed. A mark
 * that stands for no saved value is refused, so a mark is never saved over a value.
 */
export function restoreHiddenSettings(requested: unknown, saved: unknown, displayed: unknown): unknown {
  if (same(requested, displayed)) return saved;
  if (typeof requested === "string" && requested.includes(REDACTED_EVENT_VALUE)) throw refuse();
  if (Array.isArray(requested)) return restoreList(requested, Array.isArray(saved) ? saved : [], Array.isArray(displayed) ? displayed : []);
  if (!isRecord(requested)) return requested;
  const previous = isRecord(saved) ? saved : {};
  const shown = isRecord(displayed) ? displayed : {};
  // A name can be hidden, too. Hidden names stand in the order of the saved ones.
  const hiddenNames = Object.keys(shown).filter((key) => !Object.hasOwn(previous, key));
  const savedNames = Object.keys(previous).filter((key) => !Object.hasOwn(shown, key));
  return Object.fromEntries(Object.entries(requested).map(([key, value]) => {
    if (key.includes(REDACTED_EVENT_VALUE) && !Object.hasOwn(previous, key)) {
      const name = savedNames[hiddenNames.indexOf(key)];
      if (name === undefined || !same(value, shown[key])) throw refuse();
      return [name, previous[name]];
    }
    return [key, restoreHiddenSettings(value, Object.hasOwn(previous, key) ? previous[key] : undefined, Object.hasOwn(shown, key) ? shown[key] : undefined)];
  }));
}

/** In a list a hidden word is found again by the option in front of it, any other by its own text, wherever it stands now. */
function restoreList(requested: unknown[], saved: unknown[], displayed: unknown[]): unknown[] {
  const place = (list: unknown[], index: number) => {
    const before = list[index - 1];
    if (list[index] !== REDACTED_EVENT_VALUE) return canonicalAgentConfiguration([list[index]]);
    return typeof before === "string" && before.startsWith("-") ? canonicalAgentConfiguration([before, list[index]]) : `at ${index} of ${list.length}`;
  };
  return requested.map((value, index) => {
    if (!hasMark(value)) return value;
    const here = place(requested, index);
    const found = displayed.flatMap((_, at) => place(displayed, at) === here ? [at] : []);
    if (found.length === 0) {
      if (typeof value !== "string" && requested.length === displayed.length) return restoreHiddenSettings(value, saved[index], displayed[index]);
      throw refuse();
    }
    if (found.every((at) => same(saved[at], saved[found[0]!]))) return saved[found[0]!];
    // Several look the same and are not: only when all of them came back is it plain which is which.
    const asked = requested.flatMap((_, at) => place(requested, at) === here ? [at] : []);
    if (asked.length !== found.length) throw refuse();
    return saved[found[asked.indexOf(index)]!];
  });
}

const LEFT_OUT = Symbol("left out");

/** Fork: the settings without what the pages hide, never with a mark in its place, and the names of what was left out. */
export function withoutHiddenSettings(settings: Settings, shown: unknown, label: string): { settings: Settings; hidden: string[] } {
  const hidden = new Set<string>();
  const keep = (value: unknown, view: unknown, path: string): unknown => {
    if (Array.isArray(value) && Array.isArray(view)) {
      const list: unknown[] = [];
      value.forEach((item, index) => {
        const kept = keep(item, view[index], path);
        if (kept !== LEFT_OUT) return void list.push(kept);
        // An option goes with its word: alone it would take the next one.
        const before = value[index - 1];
        const isOption = typeof before === "string" && /^-[^=]*$/.test(before) && list.at(-1) === before;
        if (isOption && (view[index] === REDACTED_EVENT_VALUE || !String(item).startsWith("-"))) list.pop();
      });
      return list;
    }
    if (isRecord(value) && isRecord(view) && !(value.type === "plain" && hasMark(view.value))) {
      return Object.fromEntries(Object.entries(value).flatMap(([key, item]) => {
        if (!Object.hasOwn(view, key)) hidden.add(`${path} (a name that is hidden, too)`);
        const kept = Object.hasOwn(view, key) ? keep(item, view[key], `${path}.${key}`) : LEFT_OUT;
        return kept === LEFT_OUT ? [] : [[key, kept]];
      }));
    }
    if (same(value, view) && !hasMark(value)) return value;
    hidden.add(path);
    return LEFT_OUT;
  };
  const kept = keep(settings, shown, label);
  return { settings: kept === LEFT_OUT ? {} : kept as Settings, hidden: [...hidden] };
}
