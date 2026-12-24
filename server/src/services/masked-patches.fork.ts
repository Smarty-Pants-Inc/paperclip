import { looksLikeCredentialJwt } from "@paperclipai/adapter-utils/command-redaction";
import { REDACTED_EVENT_VALUE } from "../redaction.js";

type Mask = (value: Record<string, unknown>) => Record<string, unknown> | null;

// Keys whose maker gives them a fixed beginning. The same list as CREDENTIAL_TOKEN_PATTERNS (shared/validators/secret.ts)
// and redactCommandText, found inside a line of code.
const KEY_RE = new RegExp([
  "gh[pousr]_[A-Za-z0-9_]{16,}", "github_pat_[A-Za-z0-9_]{16,}", "sk-[A-Za-z0-9_-]{12,}", "[sr]k_(?:live|test)_[A-Za-z0-9]{16,}",
  "xox[baprs]-[A-Za-z0-9-]{10,}", "(?:AKIA|ASIA)[0-9A-Z]{16}", "AIza[0-9A-Za-z_-]{20,}", "glpat-[A-Za-z0-9_-]{16,}",
  "npm_[A-Za-z0-9]{20,}", "hf_[A-Za-z0-9]{20,}", "lin_api_[A-Za-z0-9]{20,}", "sbp_[A-Za-z0-9]{20,}",
  "SG\\.[A-Za-z0-9_-]{16,}\\.[A-Za-z0-9_-]{16,}",
].map((shape) => `\\b${shape}`).join("|"), "g");
const SIGNED_TOKEN_RE = /(?<![A-Za-z0-9_-])[A-Za-z0-9_-]{8,}(?:\.[A-Za-z0-9_-]*){2,4}/g;
// A bearer or basic credential written out: one long run with small and capital letters and digits.
const BEARER_RE = /\b((?:Bearer|Basic)[ \t]+)(?=[A-Za-z0-9+/=_.~-]*[a-z])(?=[A-Za-z0-9+/=_.~-]*[A-Z])(?=[A-Za-z0-9+/=_.~-]*[0-9])[A-Za-z0-9+/=_.~-]{16,}/gi;
const URL_PASSWORD_RE = /((?<![a-z0-9+.-])[a-z][a-z0-9+.-]{0,31}:\/\/[^\s/@:'"`]{1,256}:)([^\s@/'"`]{1,512})(?=@)/gi;
const PLACEHOLDER_RE = /^(?:\$?\{.*\}|\$\w+|<.*>|%\w)$/;
const KEY_BEGIN_RE = /-----BEGIN [A-Z ]{0,40}PRIVATE KEY-----/, KEY_END_RE = /-----END [A-Z ]{0,40}PRIVATE KEY-----/;
const KEY_ON_ONE_LINE_RE = /(-----BEGIN [A-Z ]{0,40}PRIVATE KEY-----)(.*?)(-----END [A-Z ]{0,40}PRIVATE KEY-----|$)/g;
// A line of a key block, also as a piece of a string in code: '+  "MIIE…\n" +'.
const KEY_LINE_RE = /^([ +-]?[ \t]*["'`]?)([A-Za-z0-9+/]{16,}={0,2}|[A-Za-z0-9+/]{1,}={1,2}|(?:Proc-Type|DEK-Info): .*)((?:\\[nr])*["'`]?[ \t]*[+,;\\]?[ \t]*)$/;

function maskKeysInLine(line: string): string {
  return line
    .replace(KEY_ON_ONE_LINE_RE, (whole, begin: string, body: string, end: string) =>
      /[A-Za-z0-9+/]{16,}/.test(body) ? `${begin}${REDACTED_EVENT_VALUE}${end}` : whole)
    .replace(KEY_RE, REDACTED_EVENT_VALUE)
    .replace(SIGNED_TOKEN_RE, (token) => looksLikeCredentialJwt(token) ? REDACTED_EVENT_VALUE : token)
    .replace(BEARER_RE, `$1${REDACTED_EVENT_VALUE}`)
    .replace(URL_PASSWORD_RE, (whole, head: string, password: string) =>
      PLACEHOLDER_RE.test(password) || password === REDACTED_EVENT_VALUE ? whole : `${head}${REDACTED_EVENT_VALUE}`);
}

/**
 * Masks the keys in code: private key blocks, keys with a known beginning, signed tokens, written-out bearer and basic
 * credentials and passwords in URLs. The general mask also hides every value whose name sounds like a secret
 * (`token = readToken()`). In code that is mostly the author's logic, which a reviewer has to see. Every line stays.
 */
export function maskKeysInCode(code: string): string {
  const lines = code.split("\n");
  const masked = lines.map(maskKeysInLine);
  const hide = (index: number) => {
    const match = KEY_LINE_RE.exec(lines[index]!.replace(/\r$/, ""));
    if (match) masked[index] = `${match[1]}${REDACTED_EVENT_VALUE}${match[3]}`;
    return Boolean(match);
  };
  lines.forEach((line, index) => {
    // A patch can show a part of a block only, so its lines are hidden from either end while they look like one.
    if (KEY_BEGIN_RE.test(line) && !KEY_END_RE.test(line)) for (let at = index + 1; at < lines.length && (hide(at) || !lines[at]!.slice(1).trim()); at++);
    if (KEY_END_RE.test(line) && !KEY_BEGIN_RE.test(line)) for (let at = index - 1; at >= 0 && hide(at); at--);
  });
  return masked.join("\n");
}

const WHY = `Paperclip, not the author, replaced keys, tokens and passwords with ${REDACTED_EVENT_VALUE}.`;

/**
 * The answer of the GitHub App's read_pull_request with patches. Each patch gets maskKeysInCode and `registered`, the
 * mask of the secret values that Paperclip gave this run; all other fields get the general mask. The answer says where
 * Paperclip masked a patch.
 */
export function maskPatchAnswer(value: Record<string, unknown>, mask: Mask, registered: (text: string) => string = (text) => text) {
  const data = value.data as { items?: unknown } | null | undefined;
  const items = Array.isArray(data?.items) ? data.items as Array<Record<string, unknown>> : [];
  const hasPatch = (item: Record<string, unknown> | null) => typeof item?.patch === "string";
  if (!items.some(hasPatch)) return mask(value);
  const rest = mask({ data: { ...data, items: items.map((item) => hasPatch(item) ? { ...item, patch: "" } : item) } })!.data as { items: Array<Record<string, unknown>> };
  const places: Array<{ filename: unknown; patchLines: number[] }> = [];
  const masked = rest.items.map((item, index) => {
    if (!hasPatch(items[index]!)) return item;
    const patch = items[index]!.patch as string, shown = registered(maskKeysInCode(patch));
    if (shown !== patch) {
      const now = shown.split("\n");
      places.push({ filename: item.filename, patchLines: patch.split("\n").flatMap((line, at) => line === now[at] ? [] : [at + 1]) });
    }
    return { ...item, patch: shown };
  });
  const answer = { ...rest, items: masked, ...(places.length === 0 ? {} : { maskedByPaperclip: { places,
    guidance: `${WHY} The places are lines of each patch, counted from 1. All other code is shown as written.` } }) };
  return { ...value, content: JSON.stringify(answer), data: answer };
}

/** The same mask for a text file that GitHub sends as base64; an empty object when nothing in it is masked. */
export function maskFileKeys(bytes: Buffer): { content?: string; maskedByPaperclip?: { lines: number[]; guidance: string } } {
  const text = bytes.toString("utf8"), shown = maskKeysInCode(text);
  if (shown === text || !Buffer.from(text, "utf8").equals(bytes)) return {};
  const now = shown.split("\n");
  return { content: Buffer.from(shown, "utf8").toString("base64"), maskedByPaperclip: {
    lines: text.split("\n").flatMap((line, at) => line === now[at] ? [] : [at + 1]),
    guidance: `${WHY} \`lines\` counts from 1; \`sha\` and \`size\` are those of the author's file.` } };
}
