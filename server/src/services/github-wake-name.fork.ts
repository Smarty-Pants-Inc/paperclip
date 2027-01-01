// Never treat the text after ':' as a URL, expression, query fragment or glob.
export function parseGitHubWatch(name: string) {
  const match = /^((?:[a-z0-9][a-z0-9-]{0,38}\/)?[a-z0-9_.-]{1,100})(?:#([1-9]\d{0,9})|@([a-f0-9]{40}):([^\x00-\x1f\x7f]{1,255}))$/i.exec(name);
  if (!match || Number(match[2]) > 2_147_483_647 || match[4]?.trim() === "") return null;
  return { name, repository: match[1]!.toLowerCase(), number: match[2], sha: match[3]?.toLowerCase(), check: match[4] };
}

export type Watch = NonNullable<ReturnType<typeof parseGitHubWatch>>;
