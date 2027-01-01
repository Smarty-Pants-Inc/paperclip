/** One colour per person or agent: the same on their picture and on their cursor. */
const HUES = ["#0a84ff", "#30a46c", "#e5702a", "#8e5bd9", "#d6409f", "#0d9fb3", "#b8860b", "#e5484d"];
export const hue = (id: string) => HUES[[...id].reduce((n, c) => (n * 31 + c.charCodeAt(0)) >>> 0, 7) % HUES.length];
/** An agent"s id is given by the service, so nobody can pass for one, nor an agent for a person. */
export const isAgent = (id: string) => id.startsWith("agent:");
export const nameOf = (p: { id: string; name: string }) => (isAgent(p.id) ? p.name.replace(/ \(agent\)$/, "") : p.name);
