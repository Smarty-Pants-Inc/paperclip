// Two things our app needs of the editor's styles. Imported first, because both
// have to be in place before the editor's elements are defined.
import './lit-hook';

import { ShadowlessElement } from '@blocksuite/affine/std';

// 1. Our app allows a <style> element only with the page's nonce. Elements made
// with createElement get it from the app (ui/src/lib/content-security-policy.ts).
// Lit makes its elements from markup, so its templates get it here (lit-hook.ts
// got hold of them). As an attribute: a copy
// of a template loses the property.
type TemplateClass = { createElement(html: unknown, options?: unknown): HTMLTemplateElement };
const nonce = () => {
  const meta = document.querySelector<HTMLMetaElement>('meta[property=csp-nonce]');
  return meta?.nonce || meta?.getAttribute('nonce');
};
const template = (globalThis as { smartsLitTemplate?: TemplateClass }).smartsLitTemplate;
if (template) {
  const make = template.createElement;
  template.createElement = (html, options) => {
    const el = make.call(template, html, options);
    const value = nonce();
    if (value) for (const style of el.content.querySelectorAll('style')) style.setAttribute('nonce', value);
    return el;
  };
}

// 2. The editor's elements put their styles into the page's head, with names such
// as ".truncate" and "input", where they would reach the whole app. Each selector
// gets the condition that its element is in a document or in one of the editor's
// menus on the body. The condition has no weight, so nothing else changes.
const HERE = ':where(.smarts *, [data-smarts-float], [data-smarts-float] *)';

function confined(selectors: string): string {
  const parts: string[] = [];
  let depth = 0, from = 0;
  for (let i = 0; i <= selectors.length; i++) {
    const c = selectors[i];
    if (c === '(' || c === '[') depth++;
    else if (c === ')' || c === ']') depth--;
    else if (c === undefined || (c === ',' && depth === 0)) {
      parts.push(selectors.slice(from, i).trim());
      from = i + 1;
    }
  }
  return parts.map(part => {
    // Before "::after" and the like, which have to come last.
    const end = part.search(/::[\w-]+(\([^)]*\))?(:[\w-]+)*$|:(before|after)$/);
    return end < 0 ? part + HERE : (part.slice(0, end) || '*') + HERE + part.slice(end);
  }).join(', ');
}

function confine(rules: CSSRuleList) {
  for (const rule of rules) {
    if (rule instanceof CSSStyleRule) rule.selectorText = confined(rule.selectorText);
    else if (rule instanceof CSSGroupingRule) confine(rule.cssRules);
  }
}

type WithStyles = { finalizeStyles(styles?: unknown): unknown };
const shadowless = ShadowlessElement as unknown as WithStyles;
const finalize = shadowless.finalizeStyles;
shadowless.finalizeStyles = function (this: WithStyles, styles) {
  const last = document.head.lastElementChild;
  const result = finalize.call(this, styles);
  for (let el = last ? last.nextElementSibling : document.head.firstElementChild; el; el = el.nextElementSibling) {
    if (el instanceof HTMLStyleElement && el.sheet) confine(el.sheet.cssRules);
  }
  return result;
};
