import type { Server, Socket } from "node:net";

export function listenTcp(server: Server, port: number, host: string, reusePort: boolean, callback: () => void): void {
  server.listen({ port, host, ...(reusePort ? { reusePort: true } : {}) }, callback);
}

export function trackConnections(server: Server): () => void {
  const sockets = new Set<Socket>();
  server.on("connection", (socket) => {
    sockets.add(socket);
    socket.once("close", () => sockets.delete(socket));
  });
  return () => { for (const socket of sockets) socket.destroy(); };
}
