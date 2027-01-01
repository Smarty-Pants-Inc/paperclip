/** The size of a value as a request sends it. */
export const bytesOf = (value: unknown) => new Blob([JSON.stringify(value) ?? ""]).size;

/**
 * True while held answers are being sent because the page is going away: such a request has to outlive the page. The
 * browser refuses that for a long body, and the same moment can bring one, a draft that is saved; that goes as always.
 */
let leaving = false;
export const outlivesPage = (body: unknown) => leaving && typeof body === "string" && new Blob([body]).size < 60_000;
export function sendingOnLeave() {
  leaving = true;
  setTimeout(() => { leaving = false; }, 1000);
}
