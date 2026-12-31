// A table sorts its rows by keys such as "c004". This makes one between two
// others, in the form that the editor's own library (fractional-indexing) makes
// and reads: a whole part, whose first letter says how long it is, and
// after it a fraction that never ends in "0".
const DIGITS = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";

const wholeOf = (key: string) => key.slice(0, key[0] >= "a" ? key.charCodeAt(0) - 97 + 2 : 90 - key.charCodeAt(0) + 2);

/** A fraction between two others; "" is nothing at all, null is one. */
function middle(a: string, b: string | null): string {
  if (b !== null) {
    let n = 0;
    while ((a[n] ?? "0") === b[n]) n++;
    if (n > 0) return b.slice(0, n) + middle(a.slice(n), b.slice(n));
  }
  const x = a ? DIGITS.indexOf(a[0]) : 0, y = b !== null ? DIGITS.indexOf(b[0]) : DIGITS.length;
  if (y - x > 1) return DIGITS[Math.round((x + y) / 2)];
  if (b !== null && b.length > 1) return b.slice(0, 1);
  return DIGITS[x] + middle(a.slice(1), null);
}

export function orderBetween(a: string | null, b: string | null): string {
  if (a === null && b === null) return "a0";
  if (a === null) {
    const whole = wholeOf(b!);
    // Before the first: in the same whole part if there is room, else in the one before.
    if (b!.length > whole.length) return whole;
    const digits = [...whole.slice(1)];
    for (let i = digits.length - 1; i >= 0; i--) {
      const d = DIGITS.indexOf(digits[i]);
      if (d > 0) return whole[0] + digits.slice(0, i).join("") + DIGITS[d - 1] + "z".repeat(digits.length - 1 - i);
    }
    return whole[0] === "a" ? "Zz" : String.fromCharCode(whole.charCodeAt(0) - 1) + "z".repeat(whole[0] > "a" ? whole.length - 2 : whole.length);
  }
  const whole = wholeOf(a);
  if (b === null || wholeOf(b) !== whole) return whole + middle(a.slice(whole.length), null);
  return whole + middle(a.slice(whole.length), b.slice(whole.length));
}
