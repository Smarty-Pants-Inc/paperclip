import { svg, type TemplateResult } from "smarts-editor";

const i = (d: TemplateResult, w = 1.6) =>
  svg`<svg viewBox="0 0 20 20" width="20" height="20" fill="none" stroke="currentColor" stroke-width=${w} stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${d}</svg>`;

export const icon = {
  expand: i(svg`<path d="M11.5 3.5h5v5M16.5 3.5 11 9M8.5 16.5h-5v-5M3.5 16.5 9 11"/>`),
  shrink: i(svg`<path d="M16 9h-5V4M11 9l5.5-5.5M4 11h5v5M9 11l-5.5 5.5"/>`),
  back: i(svg`<path d="M12.5 4 6.5 10l6 6"/>`, 1.9),
  close: i(svg`<path d="m5 5 10 10M15 5 5 15"/>`),
  comment: i(svg`<path d="M10 3.5c-4 0-7 2.6-7 5.9 0 1.9 1 3.5 2.6 4.600L5 17l3.300-1.800c.5.1 1.100.1 1.700.1 4 0 7-2.600 7-5.900s-3-5.900-7-5.900Z"/>`),
  history: i(svg`<path d="M3.600 10a6.400 6.400 0 1 0 2.100-4.700L3.500 7.300M3.500 3.700v3.600h3.600M10 6.500V10l2.400 1.600"/>`),
  more: svg`<svg viewBox="0 0 20 20" width="20" height="20" fill="currentColor" aria-hidden="true"><circle cx="4.500" cy="10" r="1.500"/><circle cx="10" cy="10" r="1.500"/><circle cx="15.500" cy="10" r="1.500"/></svg>`,
  check: i(svg`<path d="m4.500 10.500 3.500 3.500 7.500-8"/>`, 1.9),
  question: i(svg`<path d="M7.200 7.400c.2-1.700 1.400-2.700 2.900-2.700 1.700 0 2.900 1.100 2.900 2.600 0 2.200-2.800 2.300-2.800 4.500M10.200 15.200v.1"/>`, 1.9),
  send: i(svg`<path d="M10 16V4.500M5 9.500l5-5 5 5"/>`, 1.9),
  people: i(svg`<circle cx="7.500" cy="7" r="2.700"/><path d="M2.800 15.500c.4-2.600 2.300-4 4.700-4s4.300 1.400 4.700 4M12.700 4.600a2.500 2.500 0 0 1 0 4.800M14.200 11.800c1.600.5 2.700 1.800 3 3.700"/>`, 1.4),
};
