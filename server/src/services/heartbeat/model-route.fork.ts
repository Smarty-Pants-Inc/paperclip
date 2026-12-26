// Fork: without imports, so that the check of a saved conversation can ask it as well as the keep rule.
/** The route is the part of a Pi model name before the first slash. Another route is another account. On the same route every
 * model continues the conversation, another provider's behind one gateway key included. */
export function sameModelRoute(before: string | null, after: string | null): boolean {
  return before === null || after === null || before.split("/", 1)[0] === after.split("/", 1)[0]
    || !before.includes("/") || !after.includes("/");
}
