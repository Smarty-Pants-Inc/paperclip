import { createElement as h } from 'react';

export const CounterPage = ({ context }) => h('section', null, h('h1', null, '200 leaflets counted'), h('p', null, `Counted for ${context.companyPrefix}`));
export const CounterSettings = ({ context }) => h('section', null, h('h1', null, 'How to count leaflets'), h('p', null, `The rules of ${context.companyPrefix}`));
