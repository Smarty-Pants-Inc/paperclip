// Never treat the text after ':' as a URL, expression, query fragment or glob.
export function parseGitHubWatch(name: string) {
  if (name.startsWith("running:")) {
    const version = /^running:(?:([a-f0-9]{40})|((?:[a-z0-9][a-z0-9-]{0,38}\/)?[a-z0-9_.-]{1,100})#([1-9]\d{0,9}))(?:\+([1-9]\d{0,2})h)?$/i.exec(name);
    if (!version || Number(version[3]) > 2_147_483_647 || Number(version[4]) > 168) return null;
    return { name, repository: version[2]?.toLowerCase() ?? "paperclip", number: version[3],
      sha: version[1]?.toLowerCase(), hours: Number(version[4] ?? 0), check: undefined };
  }
  const match = /^((?:[a-z0-9][a-z0-9-]{0,38}\/)?[a-z0-9_.-]{1,100})(?:#([1-9]\d{0,9})|@([a-f0-9]{40}):([^\x00-\x1f\x7f]{1,255}))$/i.exec(name);
  if (!match || Number(match[2]) > 2_147_483_647 || match[4]?.trim() === "") return null;
  return { name, repository: match[1]!.toLowerCase(), number: match[2], sha: match[3]?.toLowerCase(), check: match[4] };
}

export type Watch = NonNullable<ReturnType<typeof parseGitHubWatch>>;
