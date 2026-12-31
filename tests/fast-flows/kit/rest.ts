// A picture counts only when the whole page is at rest: no request under way, nothing changed on the page for a moment, no
// placeholder, no "Loading", no fade still running, and on a wide page a menu with links in it.
// `watch` runs before the page's own code and keeps the books; `atRest` returns '' or, after 10 seconds, what is still going on.
// It is asked again until 90 seconds are over (register.ts): that only ends a page that hangs. On a crowded machine a page may need
// 20 while an agent starts.
import type { Rest } from './types.ts';

export const watch = () => {
  const w = window as any, open = (w.__open = new Map<number, number>());
  let id = 0;
  const fetch0 = w.fetch;
  w.fetch = (...a: any[]) => {
    const me = ++id;
    open.set(me, performance.now());
    return fetch0.apply(w, a).then((r: Response) => { setTimeout(() => open.delete(me)); return r; }, (e: unknown) => { open.delete(me); throw e; });
  };
  // What the page draws by lot (a colour) is the same in every run: each place in its code gets the same row of numbers.
  const drawn = new Map<string, number>();
  Math.random = () => { const place = new Error().stack!.split('\n')[2] ?? '', n = (drawn.get(place) ?? 0) + 1; drawn.set(place, n); return (n * 0.6180339887) % 1; };
  w.__changed = 0;
  new MutationObserver(() => { w.__changed = performance.now(); }).observe(document, { subtree: true, childList: true, characterData: true, attributes: true });
};
export const atRest = (rest: Rest) => new Promise<string>((done) => {
  const w = window as any, t0 = performance.now(), loading = new RegExp(rest.loading);
  const shown = (e: Element) => (e as HTMLElement).offsetParent !== null;
  // an image further down is only loaded when somebody scrolls there
  const inWindow = (e: Element) => { const b = e.getBoundingClientRect(); return b.bottom > 0 && b.top < innerHeight && b.right > 0 && b.left < innerWidth; };
  const why = () => {
    const now = performance.now(), bare = new RegExp(rest.bare).test(location.href), main = document.querySelector<HTMLElement>(rest.main) ?? (bare ? document.body : null);
    if (!main) return 'no main part';
    if ([...(w.__open?.values() ?? [])].some((t: any) => now - t < 5000)) return 'a request is under way';
    if (now - (w.__changed ?? 0) < 80) return 'the page is changing';
    if (loading.test(document.body.innerText)) return 'Loading';
    if ([...document.images].some((i) => !i.complete && shown(i) && inWindow(i))) return 'an image is on its way';
    if ([...document.querySelectorAll(rest.placeholders)].some(shown)) return 'a placeholder';
    if (!bare && innerWidth > 500 && ![...document.querySelectorAll(rest.menu)].some(shown)) return 'no menu yet';
    if (document.getAnimations().some((a) => a.playState === 'running' && a.effect?.getTiming().iterations !== Infinity)) return 'a fade';
    return '';
  };
  // a note on the screen: see `noted` in register.ts
  const look = () => { w.__noted ||= !!document.querySelector(rest.closeNote); const y = why(); if (!y) return done(''); if (performance.now() - t0 > 10000) return done(`the page did not come to rest: ${y}`); setTimeout(look, 25); };
  look();
});

// Puts fixed words where a time or an id stands, for as long as a picture is taken; called without patterns, it puts back what was there.
export const still = (moving?: [string, string][]) => new Promise<null>((done) => {
  const w = window as any, put = (n: Text, from: string, to: string) => { if (n.data === from) n.data = to; };
  for (const [n, was, now] of w.__still ?? []) put(n, now, was);
  w.__still = [];
  const texts = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT);
  for (let n = texts.nextNode() as Text | null; moving && n; n = texts.nextNode() as Text | null) {
    const was = n.data, now = moving.reduce((s, [pattern, instead]) => s.replace(new RegExp(pattern, 'g'), instead), was);
    if (now !== was) { w.__still.push([n, was, now]); n.data = now; }
  }
  requestAnimationFrame(() => requestAnimationFrame(() => done(null)));
});

// Between two flows of one page: notes the first one has left on the screen are closed, as a person would, because they lie over
// buttons for seconds; no window is open any more; and nothing it has folded or half written is kept.
export const clean = (rest: Rest) => new Promise<string>((done) => {
  const t0 = performance.now();
  const look = () => {
    const notes = [...document.querySelectorAll<HTMLElement>(rest.closeNote)];
    if (notes.length) (window as any).__noted = true;
    for (const n of notes) n.click();
    if (!notes.length && !document.querySelector(rest.window)) { localStorage.clear(); sessionStorage.clear(); return done(''); }
    if (performance.now() - t0 > 10000) return done('the flow before this one has left a window open: it has to close it or be marked as last');
    setTimeout(look, 25);
  };
  look();
});
