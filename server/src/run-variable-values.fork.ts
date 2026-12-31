// Fork-only file: a run's record of its start names the variables that the run got, and never gives a value. A plain
// variable can hold anything, its name says nothing about that, and an environment belongs to every company on the server,
// while the record is open to every reader of the run.
const HIDDEN = "***REDACTED***"; // The mark that redaction.ts puts in place of a secret.
type Fields = Record<string, unknown>;
const isFields = (value: unknown): value is Fields => typeof value === "object" && value !== null && !Array.isArray(value);

function namesOnly(part: unknown): unknown {
  if (Array.isArray(part)) return part.map(namesOnly);
  if (!isFields(part)) return part;
  return Object.fromEntries(Object.entries(part).map(([key, value]) => [key, key === "env" && isFields(value)
    ? Object.fromEntries(Object.keys(value).map((name) => [name, HIDDEN])) : namesOnly(value)]));
}

/**
 * Takes the values out of what an adapter reports when it starts a run (AdapterInvocationMeta), also inside the run event
 * that carries the report as its payload. Whatever else it is given comes back as it is.
 */
export function withoutVariableValues<T extends Fields>(value: T): T {
  if (typeof value.adapterType === "string" && typeof value.command === "string") return namesOnly(value) as T;
  return isFields(value.payload) ? { ...value, payload: withoutVariableValues(value.payload) } : value;
}
