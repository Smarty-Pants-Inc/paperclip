// A made-up plug-in that needs no settings.
export default { id: 'fast-flows.plain', apiVersion: 1, version: '1.0.0', displayName: 'Paper weight', description: 'Does nothing.', author: 'Fast flows', categories: ['automation'], capabilities: ['companies.read'], entrypoints: { worker: './worker.js' } };
