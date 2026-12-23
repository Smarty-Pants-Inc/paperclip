const FULL_COMMIT = /^[0-9a-f]{40}$/i;

/**
 * The install's source commit, as the server wrote it into the page this tab loaded
 * (`<meta name="paperclip-build-commit">`, server/src/ui-branding.ts). It is not compiled into the code: an
 * install that leaves ui/ unchanged then leaves every chunk's name unchanged, and a returning browser keeps
 * what it already downloaded and compiled. It is still the loaded page's own build, even when the server has
 * since deployed another one. A build-time global, where one is still defined, is the fallback.
 */
export function browserBuildCommit(): string | null {
  const meta = typeof document === "undefined"
    ? null
    : document.querySelector<HTMLMetaElement>('meta[name="paperclip-build-commit"]')?.content?.trim() ?? null;
  if (meta && FULL_COMMIT.test(meta)) return meta.toLowerCase();
  return typeof __PAPERCLIP_BUILD_COMMIT__ === "string" ? __PAPERCLIP_BUILD_COMMIT__ : null;
}
