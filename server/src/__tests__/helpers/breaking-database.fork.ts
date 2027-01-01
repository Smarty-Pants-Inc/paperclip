// Fork: a server's connection to PostgreSQL that breaks at a COMMIT. The server gets the same error whether the COMMIT went through and only
// its reply was lost, or never arrived: PostgreSQL alone knows which.
import { connect, createServer, type AddressInfo, type Socket } from "node:net";
import { sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";

export type Break = "before the COMMIT" | "after the COMMIT";

export async function breakingDatabase(databaseUrl: string) {
  const upstream = new URL(databaseUrl), sockets = new Set<Socket>(), breaks = new Map<number, Break>();
  const server = createServer(client => {
    const target = connect(Number(upstream.port) || 5432, upstream.hostname);
    const cut = () => { breaks.delete(target.localPort!); client.destroy(); target.destroy(); };
    for (const socket of [client, target]) {
      sockets.add(socket);
      socket.on("error", cut).on("close", () => { sockets.delete(socket); client.destroy(); target.destroy(); });
    }
    client.on("data", chunk => { if (breaks.get(target.localPort!) === "before the COMMIT") cut(); else target.write(chunk); });
    target.on("data", chunk => { if (breaks.get(target.localPort!) === "after the COMMIT" && chunk.includes("COMMIT\0")) cut(); else client.write(chunk); });
  });
  await new Promise<void>((resolve, reject) => { server.once("error", reject).listen(0, "127.0.0.1", resolve); });
  const url = new URL(databaseUrl);
  url.hostname = "127.0.0.1";
  url.port = String((server.address() as AddressInfo).port);
  return {
    url: url.toString(),
    /** The transaction's last statement: its own connection breaks at the COMMIT that follows, no other one does. */
    async breakAt(tx: Pick<Db, "execute">, when: Break) {
      const [row] = await tx.execute<{ port: number }>(sql`select inet_client_port() as port`);
      breaks.set(Number(row!.port), when);
    },
    async stop() {
      for (const socket of sockets) socket.destroy();
      await new Promise(resolve => server.close(resolve));
    },
  };
}
