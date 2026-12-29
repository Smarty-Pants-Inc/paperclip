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
  if (/^claude-/.test(id)) return "claude";
  return /^(?:gpt-|codex-|o\d)/.test(id) ? "openai" : null;
}

/** Whether both models are one provider's. Where a name does not say whose it is, only the very same name counts. */
export function sameModelProvider(before: string, after: string): boolean {
  const family = modelFamily(after);
  return family === null ? before === after : modelFamily(before) === family;
}
