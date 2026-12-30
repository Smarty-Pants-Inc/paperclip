// Fork: without imports, so that the check of a saved conversation can ask it as well as the keep rule.
/** The route is the part of a Pi model name before the first slash. Another route is another account. On the same route every
 * model continues the conversation, another provider's behind one gateway key included. */
export function sameModelRoute(before: string | null, after: string | null): boolean {
  return before === null || after === null || before.split("/", 1)[0] === after.split("/", 1)[0]
    || !before.includes("/") || !after.includes("/");
}

/** The provider of a model by its own name, on whatever route or connection it runs. Null: the name does not say it. */
export function modelFamily(model: string): "claude" | "openai" | null {
  const id = model.slice(model.lastIndexOf("/") + 1);
  // Another provider's model can answer a name that begins with `claude-fable-5-dd-`.
  if (/^claude-(?!fable-5-dd-)/.test(id)) return "claude";
  return /^(?:gpt-|codex-|o\d)/.test(id) ? "openai" : null;
}

/** Names that another provider's model can answer, and not always the same one. Asked of the whole name, with its route. */
const ANSWERED_BY_ANY = /(?:^|\/)(?:auto(?:\(.*\))?$|claude-fable-5-dd-)/;

/** Whether both models are one provider's. Where a name does not say whose it is, only the very same name counts, and one that any provider's
 * model can answer never does. */
export function sameModelProvider(before: string, after: string): boolean {
  if (ANSWERED_BY_ANY.test(before) || ANSWERED_BY_ANY.test(after)) return false;
  const family = modelFamily(after);
  return family === null ? before === after : modelFamily(before) === family;
}

/** Whether the model that answered is one of the asked model's provider. Where the asked name does not say whose it is, only that very name
 * counts, or a longer one that goes on after it with a `-`, as a dated name does. The route is no part of what a provider reports. */
export function answeredByAskedProvider(asked: string, answered: string): boolean {
  if (modelFamily(asked)) return sameModelProvider(answered, asked);
  const own = (name: string) => name.slice(name.lastIndexOf("/") + 1);
  return !ANSWERED_BY_ANY.test(answered) && `${own(answered)}-`.startsWith(`${own(asked)}-`);
}
