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
  // while the page is held still for a picture, its clocks stand: see `still`
  const every = w.setInterval;
  w.setInterval = (f: any, ms?: number, ...a: any[]) => every.call(w, typeof f === 'function' ? () => { if (!w.__still) f(...a); } : f, ms);
  w.addEventListener('mousemove', (e: MouseEvent) => { w.__mouse = [e.clientX, e.clientY]; }, { capture: true, passive: true });
  w.__changed = 0;
  new MutationObserver(() => { w.__changed = performance.now(); }).observe(document, { subtree: true, childList: true, characterData: true, attributes: true });
};
export const atRest = (rest: Rest) => new Promise<string>((done) => {
  const w = window as any, t0 = performance.now(), loading = new RegExp(rest.loading);
  const shown = (e: Element) => (e as HTMLElement).offsetParent !== null;
  // an image further down is only loaded when somebody scrolls there
  const inWindow = (e: Element) => { const b = e.getBoundingClientRect(); return b.bottom > 0 && b.top < innerHeight && b.right > 0 && b.left < innerWidth; };
  // images that the stylesheet names (a mask, a background): the page can't be asked about them, so each is loaded once more, from the browser's memory
  const images: Map<string, boolean> = (w.__images ??= new Map());
  const drawn = () => {
    for (const e of document.querySelectorAll('body *')) for (const part of [null, '::before', '::after']) {
      const style = getComputedStyle(e, part);
      for (const [, url] of `${style.maskImage} ${style.backgroundImage}`.matchAll(/url\("([^"]+)"\)/g)) if (!images.has(url)) {
        images.set(url, false);
        const image = new Image(); if (style.maskImage.includes(url)) image.crossOrigin = 'anonymous';
        image.onload = image.onerror = () => images.set(url, true); image.src = url;
      }
    }
    return [...images.values()].every(Boolean);
  };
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
    if (!drawn()) return 'an image of the stylesheet is on its way';
    return '';
  };
  // a note on the screen: see `noted` in register.ts
  const look = () => { w.__noted ||= !!document.querySelector(rest.closeNote); const y = why(); if (!y) return done(''); if (performance.now() - t0 > 10000) return done(`the page did not come to rest: ${y}`); setTimeout(look, 25); };
  look();
});

// Holds the page still for a picture: fixed words stand where a time or an id stands, also when the page writes a new one meanwhile;
// its clocks and spinners stop; and the parts in `hidden` are not seen. Called without anything, it lets the page go on as it was.
export const still = (how?: { moving: [string, string][]; hidden: string }) => {
  const w = window as any, was: Map<Text, [string, string]> = (w.__was ??= new Map()), endless = () => document.getAnimations().filter((a) => a.effect?.getTiming().iterations === Infinity);
  w.__holds?.disconnect(); w.__hidden?.remove();
  for (const [n, [before, now]] of was) if (n.data === now) n.data = before;
  was.clear();
  w.__still = !!how;
  for (const a of endless()) { if (how) { a.pause(); a.currentTime = 0; } else a.play(); }
  if (!how) return null;
  const patterns = how.moving.map(([p, instead]) => [new RegExp(p, 'g'), instead] as const);
  const hold = (n: Text) => { const now = patterns.reduce((s, [p, instead]) => s.replace(p, instead), n.data); if (now !== n.data) { was.set(n, [n.data, now]); n.data = now; } };
  const all = (root: Node) => { const texts = document.createTreeWalker(root, NodeFilter.SHOW_TEXT); for (let n = texts.currentNode; n; n = texts.nextNode()!) if (n instanceof Text) hold(n); };
  all(document.body);
  w.__holds = new MutationObserver((changes) => { for (const c of changes) { if (c.target instanceof Text) hold(c.target); c.addedNodes.forEach(all); } });
  w.__holds.observe(document.body, { subtree: true, childList: true, characterData: true });
  w.__hidden = document.createElement('style');
  w.__hidden.textContent = `:is(${how.hidden}),:is(${how.hidden}) *{visibility:hidden!important}`;
  document.head.append(w.__hidden);
  return null;
};
// Paints the whole page anew. A browser otherwise paints only what has changed, over what was there, and thin lines and the edges of
// round corners then depend on how often that was.
export const anew = () => new Promise<null>((done) => {
  const two = (then: () => void) => requestAnimationFrame(() => requestAnimationFrame(then)), sudden = document.createElement('style'), other = document.createElement('style');
  sudden.textContent = '*,*::before,*::after{transition:none!important}'; other.textContent = '*{opacity:.999!important}';
  document.head.append(sudden, other);
  two(() => { other.remove(); two(() => { sudden.remove(); done(null); }); });
});
// The other look may have images of its own: '' once those in the window are there.
export const images = () => new Promise<string>((done) => {
  const t0 = performance.now(), coming = () => [...document.images].filter((i) => { const b = i.getBoundingClientRect(); return !i.complete && i.offsetParent !== null && b.bottom > 0 && b.top < innerHeight; });
  const look = () => { if (!coming().length) return requestAnimationFrame(() => requestAnimationFrame(() => done(''))); if (performance.now() - t0 > 10000) return done('an image of the other look does not come'); setTimeout(look, 25); };
  look();
});
// Where the mouse is: see register.ts.
export const mouse = (): number[] | null => (window as any).__mouse ?? null;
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
