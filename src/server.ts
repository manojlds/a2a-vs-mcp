// One process, one durable agent, two protocols. pi-durable storage has a single writer, so MCP and A2A share it here.
import { mkdirSync } from "node:fs";
import { join, resolve } from "node:path";
import express from "express";
import { AGENT_CARD_PATH } from "@a2a-js/sdk";
import { agentCardHandler, jsonRpcHandler, restHandler, UserBuilder } from "@a2a-js/sdk/server/express";
import { localhostHostValidation, toNodeHandler } from "@modelcontextprotocol/node";
import { openAgent } from "./agent.ts";
import { createA2a } from "./a2a.ts";
import { createMcp } from "./mcp.ts";
import { createGateway } from "./gateway.ts";
import { existsSync } from "node:fs";
import { openAdapterDb } from "./store.ts";

export async function startServer(opts: { port?: number; dataDir?: string } = {}) {
  const port = opts.port ?? Number(process.env.PORT ?? 4410);
  const dataDir = resolve(opts.dataDir ?? process.env.DATA_DIR ?? "data");
  mkdirSync(dataDir, { recursive: true });
  const base = `http://127.0.0.1:${port}`;

  const agent = await openAgent(join(dataDir, "agent.sqlite"));
  const db = openAdapterDb(join(dataDir, "adapters.sqlite"));
  const mcp = await createMcp(agent, db, { skillsDir: resolve(import.meta.dirname, "../skills") });
  const a2a = await createA2a(agent, db, base);

  const app = express();
  const mcpNode = toNodeHandler(mcp.handler);
  const hostOk = localhostHostValidation();
  app.all("/mcp", express.json({ limit: "4mb" }), (req, res) => { if (hostOk(req, res)) void mcpNode(req, res, req.body); });
  app.use(`/${AGENT_CARD_PATH}`, agentCardHandler({ agentCardProvider: a2a.handler }));
  app.use("/a2a/jsonrpc", jsonRpcHandler({ requestHandler: a2a.handler, userBuilder: UserBuilder.noAuthentication }));
  app.use("/a2a/rest", restHandler({ requestHandler: a2a.handler, userBuilder: UserBuilder.noAuthentication }));

  app.use("/api", createGateway(base)); // the chat UI's backend: an MCP host and A2A client of this same server
  const ui = resolve(import.meta.dirname, "../dist/ui");
  if (existsSync(ui)) {
    app.use(express.static(ui));
    app.get(/^\/(?!api|mcp|a2a|\.well-known).*/, (_req, res) => res.sendFile(join(ui, "index.html")));
  }

  const server = await new Promise<import("node:http").Server>((ok) => { const s = app.listen(port, "127.0.0.1", () => ok(s)); });
  console.log(`durable agent: UI ${base}/ · MCP ${base}/mcp · A2A ${base}/${AGENT_CARD_PATH} · data ${dataDir}`);

  async function close() {
    server.closeAllConnections();
    await new Promise((ok) => server.close(ok));
    await mcp.close();
    await a2a.close();
    await agent.close();
    db.close();
  }
  return { base, close };
}

if (import.meta.main) {
  const s = await startServer();
  for (const sig of ["SIGINT", "SIGTERM"] as const) process.once(sig, () => void s.close().then(() => process.exit(0)));
}
