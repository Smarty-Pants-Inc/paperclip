// A made-up plug-in with everything the app's own pages show of one: a page, a page in the settings, settings with a required field, a job and a log.
export default {
  id: 'fast-flows.leaflets', apiVersion: 1, version: '1.0.0', displayName: 'Leaflet counter', description: 'Counts leaflets.', author: 'Fast flows', categories: ['ui'],
  capabilities: ['ui.page.register', 'instance.settings.register', 'jobs.schedule'],
  entrypoints: { worker: './worker.js', ui: './ui' },
  instanceConfigSchema: { type: 'object', required: ['printer'], properties: { printer: { type: 'string', title: 'Printer', minLength: 1 }, copies: { type: 'number', title: 'Copies', default: 200 } } },
  jobs: [{ jobKey: 'count', displayName: 'Count the leaflets', schedule: '0 5 29 2 *' }],
  ui: { slots: [
    { type: 'page', id: 'page', displayName: 'Leaflet counter', exportName: 'CounterPage', routePath: 'leaflet-counter' },
    { type: 'companySettingsPage', id: 'company-settings', displayName: 'Leaflet rules', exportName: 'CounterSettings', routePath: 'leaflet-counter' },
  ] },
};
