// MCP host side: 2026-07-28 client + the official Tasks requester (ext-tasks) + Skills client + a raw Events stream.
import { Client, StreamableHTTPClientTransport } from "@modelcontextprotocol/client";
import { SkillsClient } from "@modelcontextprotocol/client/ext/skills";
import { createApplicationInputHandler, createTaskSessionFromClient, resultFromTaskOutcome } from "@modelcontextprotocol/ext-tasks/client";

const PV = "2026-07-28";
const TASKS = "io.modelcontextprotocol/tasks";
const EVENTS = "io.modelcontextprotocol/events";
const clientInfo = { name: "compare-host", version: "0.1.0" };
const UI = "io.modelcontextprotocol/ui"; // MCP Apps: this host can render text/html;profile=mcp-app Views
const clientCapabilities = {
  elicitation: { form: {} },
  extensions: { [TASKS]: {}, [EVENTS]: {}, [UI]: { mimeTypes: ["text/html;profile=mcp-app"] } },
};
const envelope = () => ({
  "io.modelcontextprotocol/protocolVersion": PV, "io.modelcontextprotocol/clientInfo": clientInfo,
  "io.modelcontextprotocol/clientCapabilities": clientCapabilities,
});

type Rpc = { method: string; params?: Record<string, any> };
/** One frame on the wire, for showing the protocol at work. */
export type WireFrame = { at: number; dir: "out" | "in"; kind: "request" | "response" | "notification" | "error"; label: string; body: unknown };
export type Tap = (frame: WireFrame) => void;

/** One JSON-RPC exchange over 2026-07-28 Streamable HTTP. Collects notifications that ride the response. */
export async function rpc(url: string, request: Rpc, opts: { headers?: Record<string, string>; signal?: AbortSignal;
  onNotification?: (n: any) => void; tap?: Tap } = {}) {
  const tap = opts.tap ?? (() => {});
  const id = crypto.randomUUID();
  const params: Record<string, any> = { ...request.params, _meta: { ...request.params?._meta, ...envelope() } };
  const name = request.method.startsWith("tasks/") ? params.taskId
    : request.method.startsWith("events/") && request.method !== "events/list" ? params.name
    : request.method === "tools/call" || request.method === "prompts/get" ? params.name
    : request.method === "resources/read" ? params.uri : undefined;
  const headers: Record<string, string> = {
    "content-type": "application/json", accept: "application/json, text/event-stream",
    "mcp-protocol-version": PV, "mcp-method": request.method, ...(name ? { "mcp-name": name } : {}),
  };
  for (const [k, v] of Object.entries(opts.headers ?? {})) { // merge case-insensitively: duplicates are a -32020
    for (const h of Object.keys(headers)) if (h.toLowerCase() === k.toLowerCase()) delete headers[h];
    headers[k] = v;
  }
  const message = { jsonrpc: "2.0", id, ...request, params };
  tap({ at: Date.now(), dir: "out", kind: "request", label: request.method, body: { headers, body: message } });
  const res = await fetch(url, { method: "POST", headers, body: JSON.stringify(message), signal: opts.signal });
  let reply: any;
  if ((res.headers.get("content-type") ?? "").includes("text/event-stream")) {
    const reader = res.body!.pipeThrough(new TextDecoderStream()).getReader();
    let buf = "";
    try {
      for (;;) {
        const { value, done } = await reader.read();
        if (done) break;
        buf += value;
        let i;
        while ((i = buf.indexOf("\n\n")) >= 0) {
          const frame = buf.slice(0, i); buf = buf.slice(i + 2);
          const data = frame.split("\n").filter((l) => l.startsWith("data:")).map((l) => l.slice(5)).join("");
          if (!data) continue;
          const m = JSON.parse(data);
          if (m.id === id) reply = m;
          else if (m.method) { tap({ at: Date.now(), dir: "in", kind: "notification", label: m.method, body: m }); opts.onNotification?.(m); }
        }
      }
    } catch (e) { if (!opts.signal?.aborted) throw e; }
  } else reply = await res.json();
  if (!reply) return { kind: "error" as const, error: { code: -1, message: opts.signal?.aborted ? "aborted" : `no response (HTTP ${res.status})` } };
  tap({ at: Date.now(), dir: "in", kind: reply.error ? "error" : "response", label: request.method, body: reply });
  return reply.error ? { kind: "error" as const, error: reply.error } : { kind: "result" as const, result: reply.result };
}

export async function connectMcp(url: string) {
  const client = new Client(clientInfo, { versionNegotiation: { mode: { pin: PV } }, capabilities: clientCapabilities });
  await client.connect(new StreamableHTTPClientTransport(new URL(url)));

  /** The human answering the agent's questions. Set per run. */
  let answerQuestion: (question: string) => Promise<string> = async () => "yes";
  const session = createTaskSessionFromClient(client, {
    endpointId: "compare-host",
    rawDispatch: (request: Rpc, options: any = {}) => rpc(url, request, { headers: options.context?.headers, signal: options.signal }),
    v2RequestFraming: { protocolVersion: PV, clientInfo, clientCapabilities },
    onInputRequest: createApplicationInputHandler({
      elicitation: async (req: any) => ({ action: "accept", content: { answer: await answerQuestion(req.params?.message ?? "") } }),
      sampling: async () => { throw new Error("sampling not supported"); },
      roots: async () => ({ roots: [] }),
    } as any),
  } as any);

  return {
    client,
    capabilities: () => client.getServerCapabilities(),
    tools: async () => (await client.listTools()).tools,
    skills: new SkillsClient(client),

    /** Start the agent as a task; follow it to completion with the official requester. */
    async runTask(goal: string, hooks: { onStatus?: (status: string, message?: string) => void;
      answer?: (q: string) => Promise<string>; onStart?: (taskId: string) => void; cancelAfterMs?: number } = {}) {
      if (hooks.answer) answerQuestion = hooks.answer;
      const exec: any = await session.callTool("run_agent", { goal });
      hooks.onStart?.(exec.handle.taskId);
      if (hooks.cancelAfterMs) setTimeout(() => void exec.cancel(), hooks.cancelAfterMs);
      let last = "";
      const { outcome } = await exec.settle({
        onEvent: (e: any) => {
          if (e.type !== "task") return;
          const key = `${e.task.status}|${e.task.statusMessage ?? ""}`;
          if (key !== last) { last = key; hooks.onStatus?.(e.task.status, e.task.statusMessage); }
        },
      });
      return { taskId: exec.handle.taskId as string, status: outcome.status as string,
        text: outcome.status === "completed" ? (resultFromTaskOutcome(outcome) as any).content?.[0]?.text : undefined };
    },

    /** Raw tasks/* calls: what any client can do with just a taskId, e.g. after the server restarted. */
    tasksGet: async (taskId: string) => (await rpc(url, { method: "tasks/get", params: { taskId } })) as any,
    tasksUpdate: (taskId: string, inputResponses: Record<string, unknown>) =>
      rpc(url, { method: "tasks/update", params: { taskId, inputResponses } }),
    toolsCall: (name: string, args: Record<string, unknown>) => rpc(url, { method: "tools/call", params: { name, arguments: args } }),

    /** Events extension, push mode: one long-lived events/stream request; notifications arrive on its SSE body. */
    streamEvents(args: Record<string, unknown>, onEvent: (method: string, params: any) => void) {
      const ac = new AbortController();
      const done = rpc(url, { method: "events/stream", params: { name: "agent.task.updated", arguments: args, cursor: null, heartbeatMs: 5000 } },
        { signal: ac.signal, onNotification: (n) => onEvent(n.method, n.params) }).catch(() => undefined);
      return async () => { ac.abort(); await done; };
    },
    pollEvents: (cursor: string | null, args: Record<string, unknown> = {}) =>
      rpc(url, { method: "events/poll", params: { name: "agent.task.updated", arguments: args, cursor } }),

    async close() { await session.close(); await client.close(); },
  };
}
