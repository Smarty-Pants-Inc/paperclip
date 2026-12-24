// Fork: the server names a moment in a notice in UTC. The reader sees it in his own zone, with the day when it is not today.
const named = /(\bits answer from|\bits memory from|\bthe copy of|\bthe saved copy of|\(from|\bto) (\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,3})?Z)/g;

export function formatNoticeTimes(message: string, now = new Date()): string {
  return message.replace(named, (match: string, words: string, timestamp: string) => {
    const at = new Date(timestamp);
    if (Number.isNaN(at.getTime())) return match;
    const time = at.toLocaleTimeString("en-US", { hour: "numeric", minute: "2-digit" });
    const day = at.toDateString() === now.toDateString() ? "" : `${at.toLocaleDateString("en-US", { month: "short", day: "numeric" })}, `;
    return `${words} ${day}${time}`;
  });
}
