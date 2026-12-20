// Clipboard access expires at the end of the paste event. Keep a private
// copy of just the text flavors until the rich editor can import them.
export interface NativePaste {
  start: number;
  text: string;
  data: DataTransfer;
}

export function snapshotPaste(data: DataTransfer, start: number): NativePaste | null {
  if (data.files.length) return null;
  const text = data.getData("text/plain").replace(/\r\n?/g, "\n");
  if (!text) return null;
  const copy = new DataTransfer();
  copy.setData("text/plain", text);
  const html = data.getData("text/html");
  if (html) copy.setData("text/html", html);
  return { start, text, data: copy };
}

/** An edit intersecting a paste owns that text. Never replay a stale copy. */
export function keepUntouchedPastes(pastes: NativePaste[], before: string, after: string) {
  let left = 0;
  while (left < before.length && before[left] === after[left]) left++;
  let right = before.length;
  const delta = after.length - before.length;
  while (right > left && right + delta > left && before[right - 1] === after[right + delta - 1]) right--;
  return pastes.filter((paste) => {
    if (paste.start + paste.text.length <= left) return true;
    if (paste.start < right) return false;
    paste.start += delta;
    return true;
  });
}

export function literalMarkdown(text: string): string {
  return text
    .replace(/[\\`*_[\]<>~|]/g, "\\$&")
    .replace(/^([ \t]*)([#=+-])/gm, "$1\\$2")
    .replace(/^([ \t]*\d+)([.)])(?=\s)/gm, "$1\\$2");
}

/** Replace from right to left so each unconverted range keeps its offsets. */
export function finishNativePastes(
  field: HTMLTextAreaElement,
  pastes: NativePaste[],
  format?: (data: DataTransfer) => ((following: string) => string) | null,
) {
  const replace = (start: number, end: number, converted: string) => {
    const move = (pos: number) => pos >= end ? pos + converted.length - (end - start) : pos;
    const from = move(field.selectionStart), to = move(field.selectionEnd), direction = field.selectionDirection;
    field.setRangeText(converted, start, end);
    field.setSelectionRange(from, to, direction);
  };
  for (const paste of pastes.sort((a, b) => b.start - a.start)) {
    const end = paste.start + paste.text.length;
    if (field.value.slice(paste.start, end) !== paste.text) continue;
    const render = format?.(paste.data);
    const converted = render?.(field.value.slice(end)) ?? literalMarkdown(paste.text);
    if (converted === paste.text) continue;
    replace(paste.start, end, converted);
    // If the staged editor was already ready, a following letter can arrive
    // *after* conversion. Recheck only that intact paste's trailing escape.
    if (render && converted.endsWith("\\_")) {
      const start = paste.start, tail = start + converted.length;
      field.addEventListener("input", () => {
        if (field.value.slice(start, tail) !== converted) return;
        const next = render(field.value.slice(tail));
        if (next !== converted) replace(start, tail, next);
      }, { once: true });
    }
  }
  return field.value;
}
