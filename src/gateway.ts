// The chat UI's backend. It is an ordinary MCP host and an ordinary A2A client of this same server, so everything
// the UI shows went over the real protocols, and it records every frame for the "on the wire" panel.
import { randomUUID } from "node:crypto";
import express, { type Response } from "express";
import { SendMessageRequest, taskStateToJSON, type Task } from "@a2a-js/sdk";
import {
  ClientFactory, ClientFactoryOptions, DefaultAgentCardResolver, JsonRpcTransportFactory, type Client as A2aClient,
} from "@a2a-js/sdk/client";
import { rpc, type Tap, type WireFrame } from "./clients/mcp-client.ts";
import { agentModel } from "./agent.ts";

export type AgentId = "mcp" | "a2a";
/** Protocol-neutral phase, for the UI's logic. `status` keeps each protocol's own word. */
type Phase = "running" | "waiting" | "done" | "failed" | "cancelled";
type Turn = {
  id: string; role: "user" | "agent"; text: string; at: number; endedAt?: number;
  status?: string; phase?: Phase; statusMessage?: string; question?: string; taskId?: string;
};
type Thread = {
  id: string; agent: AgentId; title: string; createdAt: number; turns: Turn[]; contextId?: string;
  wire: WireFrame[]; busy: boolean;
};
type Control = { answer: (text: string) => Promise<void>; cancel: () => Promise<void> };

const EVENT = "agent.task.updated";
const WIRE_LIMIT = 3000;

export function createGateway(base: string) {
  const router = express.Router();
  router.use(express.json());
  const threads = new Map<string, Thread>();
  const controls = new Map<string, Control>();
  const a2aClients = new Map<string, A2aClient>();
  const clients = new Set<Response>();

  const send = (ev: unknown) => { const line = `data: ${JSON.stringify(ev)}\n\n`; for (const c of clients) c.write(line); };
  const summary = ({ wire, ...t }: Thread) => ({ ...t, wireCount: wire.length });
  const changed = (t: Thread) => send({ type: "thread", thread: summary(t) });
  const tapFor = (t: Thread): Tap => (frame) => {
    t.wire.push(frame);
    if (t.wire.length > WIRE_LIMIT) t.wire.splice(0, t.wire.length - WIRE_LIMIT);
    send({ type: "wire", threadId: t.id, frame });
  };

  // ---------- MCP: tools/call -> task, events/stream for live updates, tasks/get for details ----------
  async function mcpTurn(t: Thread, turn: Turn, text: string) {
    const url = `${base}/mcp`;
    const tap = tapFor(t);
    // Take the event log's cursor first, so the subscription opened after the call misses nothing.
    const head: any = await rpc(url, { method: "events/poll", params: { name: EVENT, cursor: null } }, { tap });
    const call: any = await rpc(url, { method: "tools/call", params: { name: "run_agent", arguments: { goal: text, contextId: t.id } } }, { tap });
    if (call.kind === "error") throw new Error(call.error.message);
    const task = call.result;
    turn.taskId = task.taskId;
    let finish!: () => void;
    const finished = new Promise<void>((ok) => (finish = ok));
    let key = "";
    const apply = (s: any) => {
      turn.status = s.status;
      if (s.statusMessage) turn.statusMessage = s.statusMessage;
      if (s.status === "input_required") {
        key = Object.keys(s.inputRequests ?? {})[0] ?? "";
        turn.question = s.inputRequests?.[key]?.params?.message;
        turn.phase = "waiting";
      } else turn.question = undefined;
      if (s.status === "working") turn.phase = "running";
      if (s.status === "completed") {
        turn.text = s.result?.content?.map((c: any) => c.text ?? "").join("") ?? "";
        turn.phase = s.result?.isError ? "failed" : "done";
      }
      if (s.status === "cancelled") turn.phase = "cancelled";
      if (s.status === "failed") { turn.phase = "failed"; turn.text = s.error?.message ?? "failed"; }
      changed(t);
      if (turn.phase === "done" || turn.phase === "failed" || turn.phase === "cancelled") finish();
    };
    const refresh = async () => { const g: any = await rpc(url, { method: "tasks/get", params: { taskId: task.taskId } }, { tap }); if (g.kind === "result") apply(g.result); };
    apply(task);
    const ac = new AbortController();
    const stream = rpc(url, {
      method: "events/stream",
      params: { name: EVENT, arguments: { taskId: task.taskId }, cursor: head.result?.cursor ?? null, heartbeatMs: 10_000 },
    }, {
      tap, signal: ac.signal,
      onNotification: (n) => {
        if (n.method !== "notifications/events/event") return;
        const d = n.params.data;
        if (d.status === "working") {
          turn.status = "working"; turn.phase = "running"; turn.question = undefined;
          turn.statusMessage = d.statusMessage;
          if (d.partial) turn.text = d.partial; // non-standard: this server streams the answer in its own event
          changed(t);
        } else void refresh(); // the event says something changed; the task itself is the source of truth
      },
    }).catch(() => undefined);
    controls.set(t.id, {
      answer: async (answer) => {
        await rpc(url, { method: "tasks/update", params: { taskId: task.taskId, inputResponses: { [key]: { action: "accept", content: { answer } } } } }, { tap });
        turn.question = undefined; turn.phase = "running"; changed(t);
      },
      cancel: async () => { await rpc(url, { method: "tasks/cancel", params: { taskId: task.taskId } }, { tap }); await refresh(); },
    });
    await finished;
    ac.abort();
    await stream;
  }

  // ---------- A2A: SendStreamingMessage, follow-up message for input-required, CancelTask ----------
  function tapFetch(tap: Tap): typeof fetch {
    return async (input, init) => {
      const url = String(input instanceof Request ? input.url : input);
      let body: unknown = undefined;
      try { body = init?.body ? JSON.parse(String(init.body)) : undefined; } catch { body = init?.body; }
      const label = (body as any)?.method ?? `${init?.method ?? "GET"} ${new URL(url).pathname}`;
      tap({ at: Date.now(), dir: "out", kind: "request", label, body: { url, headers: init?.headers, body } });
      const res = await fetch(input, init);
      if ((res.headers.get("content-type") ?? "").includes("text/event-stream") && res.body) {
        const [mine, theirs] = res.body.tee();
        void (async () => {
          const reader = mine.pipeThrough(new TextDecoderStream()).getReader();
          let buf = "";
          for (;;) {
            const { value, done } = await reader.read().catch(() => ({ value: undefined, done: true }));
            if (done) break;
            buf += value;
            let i;
            while ((i = buf.indexOf("\n\n")) >= 0) {
              const data = buf.slice(0, i).split("\n").filter((l) => l.startsWith("data:")).map((l) => l.slice(5)).join("");
              buf = buf.slice(i + 2);
              if (!data) continue;
              let m: any; try { m = JSON.parse(data); } catch { m = data; }
              const r = m?.result ?? m;
              const kind = r?.statusUpdate ? "statusUpdate" : r?.artifactUpdate ? "artifactUpdate" : r?.task ? "task" : r?.message ? "message" : "event";
              tap({ at: Date.now(), dir: "in", kind: m?.error ? "error" : "notification", label: `${label} → ${kind}`, body: m });
            }
          }
        })();
        return new Response(theirs, { status: res.status, statusText: res.statusText, headers: res.headers });
      }
      const text = await res.clone().text();
      let parsed: unknown = text; try { parsed = JSON.parse(text); } catch {}
      tap({ at: Date.now(), dir: "in", kind: (parsed as any)?.error ? "error" : "response", label, body: parsed });
      return res;
    };
  }

  async function a2aClient(t: Thread) {
    let c = a2aClients.get(t.id);
    if (!c) {
      const f = tapFetch(tapFor(t));
      c = await new ClientFactory(ClientFactoryOptions.createFrom(ClientFactoryOptions.default, {
        transports: [new JsonRpcTransportFactory({ fetchImpl: f })],
        cardResolver: new DefaultAgentCardResolver({ fetchImpl: f } as any),
        preferredTransports: ["JSONRPC"],
      })).createFromUrl(`${base}/`);
      a2aClients.set(t.id, c);
    }
    return c;
  }

  const a2aPhase = (state: string): Phase => state === "TASK_STATE_INPUT_REQUIRED" ? "waiting" : state === "TASK_STATE_COMPLETED" ? "done"
    : state === "TASK_STATE_CANCELED" ? "cancelled" : state === "TASK_STATE_FAILED" || state === "TASK_STATE_REJECTED" ? "failed" : "running";
  const partsText = (parts: any[] | undefined) => (parts ?? []).flatMap((p) => p.content?.$case === "text" ? [p.content.value] : []).join("");

  async function a2aTurn(t: Thread, turn: Turn, text: string) {
    const client = await a2aClient(t);
    let task: Task | undefined;
    const stream = async (message: string, ids: { taskId?: string; contextId?: string }) => {
      const req = SendMessageRequest.fromJSON({ message: { messageId: randomUUID(), role: "ROLE_USER", parts: [{ text: message, mediaType: "text/plain" }], ...ids } });
      for await (const ev of client.sendMessageStream(req)) {
        const p = ev.payload;
        if (p?.$case === "task") {
          task = p.value; turn.taskId = task.id; t.contextId = task.contextId;
          turn.status = taskStateToJSON(task.status!.state); turn.phase = a2aPhase(turn.status);
        } else if (p?.$case === "statusUpdate") {
          const state = taskStateToJSON(p.value.status!.state);
          turn.status = state; turn.phase = a2aPhase(state);
          const msg = partsText(p.value.status?.message?.parts);
          if (turn.phase === "waiting") turn.question = msg; else { turn.question = undefined; if (msg) turn.statusMessage = msg; }
          if (turn.phase === "failed" && msg) turn.text = msg;
        } else if (p?.$case === "artifactUpdate") {
          turn.text = (p.value.append ? turn.text : "") + partsText(p.value.artifact?.parts);
        }
        changed(t);
      }
    };
    await stream(text, { contextId: t.contextId });
    controls.set(t.id, {
      answer: async (answer) => {
        turn.question = undefined; turn.phase = "running"; changed(t);
        await stream(answer, { taskId: task!.id, contextId: task!.contextId });
        if ((turn.phase as Phase) !== "waiting") finishTurn(t, turn);
      },
      cancel: async () => {
        const r = await client.cancelTask({ tenant: "", id: task!.id, metadata: undefined });
        if (turn.phase === "waiting") { // no stream is open while waiting, so apply the result here
          turn.status = taskStateToJSON(r.status!.state); turn.phase = a2aPhase(turn.status); turn.question = undefined;
          finishTurn(t, turn);
        }
      },
    });
  }

  function finishTurn(t: Thread, turn: Turn) {
    turn.endedAt = Date.now();
    t.busy = false;
    controls.delete(t.id);
    changed(t);
  }

  async function runTurn(t: Thread, text: string) {
    const turn: Turn = { id: randomUUID(), role: "agent", text: "", at: Date.now(), phase: "running", status: "sending" };
    t.turns.push({ id: randomUUID(), role: "user", text, at: Date.now() }, turn);
    if (t.turns.length === 2) t.title = text.slice(0, 60);
    t.busy = true;
    changed(t);
    try {
      if (t.agent === "mcp") { await mcpTurn(t, turn, text); finishTurn(t, turn); }
      else { await a2aTurn(t, turn, text); if (turn.phase !== "waiting") finishTurn(t, turn); }
    } catch (e) {
      turn.phase = "failed"; turn.text = `Gateway error: ${(e as Error).message}`;
      finishTurn(t, turn);
    }
  }

  // ---------- routes ----------
  router.get("/info", (_req, res) => {
    res.json({
      model: agentModel(),
      agents: [
        { id: "mcp", name: "Research agent", protocol: "MCP 2026-07-28", via: "tools/call → Tasks extension",
          features: ["tasks", "events (beta)", "skills (beta)", "elicitation"], endpoint: `${base}/mcp` },
        { id: "a2a", name: "Research agent", protocol: "A2A 1.0", via: "SendStreamingMessage (JSON-RPC)",
          features: ["streaming", "push notifications", "input-required", "agent card"], endpoint: `${base}/.well-known/agent-card.json` },
      ],
    });
  });

  router.get("/discovery/:agent", async (req, res) => {
    const frames: WireFrame[] = [];
    const tap: Tap = (f) => frames.push(f);
    if (req.params.agent === "mcp") {
      const url = `${base}/mcp`;
      for (const method of ["server/discover", "tools/list", "skills/list", "events/list"]) await rpc(url, { method, params: {} }, { tap });
      await rpc(url, { method: "resources/read", params: { uri: "skill://delegate-research/SKILL.md" } }, { tap });
    } else {
      await tapFetch(tap)(`${base}/.well-known/agent-card.json`, { headers: { "A2A-Version": "1.0" } });
    }
    res.json({ frames });
  });

  router.get("/threads", (_req, res) => res.json([...threads.values()].map(summary).sort((a, b) => b.createdAt - a.createdAt)));
  router.get("/threads/:id", (req, res) => {
    const t = threads.get(req.params.id);
    if (!t) return void res.status(404).json({ error: "no such thread" });
    res.json({ ...summary(t), wire: t.wire });
  });
  router.post("/threads", (req, res) => {
    const agent = req.body?.agent as AgentId;
    if (agent !== "mcp" && agent !== "a2a") return void res.status(400).json({ error: "agent must be mcp or a2a" });
    const t: Thread = { id: randomUUID(), agent, title: "New chat", createdAt: Date.now(), turns: [], wire: [], busy: false };
    threads.set(t.id, t);
    changed(t);
    res.json(summary(t));
  });
  router.post("/threads/:id/messages", (req, res) => {
    const t = threads.get(req.params.id);
    const text = String(req.body?.text ?? "").trim();
    if (!t || !text) return void res.status(400).json({ error: "no such thread or empty text" });
    if (t.busy) return void res.status(409).json({ error: "the agent is still working on the last message" });
    void runTurn(t, text);
    res.json({ ok: true });
  });
  router.post("/threads/:id/answer", async (req, res) => {
    const c = controls.get(req.params.id);
    if (!c) return void res.status(409).json({ error: "nothing is waiting for an answer" });
    void c.answer(String(req.body?.text ?? "")).catch((e) => console.error("[gateway] answer", e));
    res.json({ ok: true });
  });
  router.post("/threads/:id/cancel", async (req, res) => {
    const c = controls.get(req.params.id);
    if (!c) return void res.status(409).json({ error: "nothing is running" });
    await c.cancel().catch((e) => console.error("[gateway] cancel", e));
    res.json({ ok: true });
  });
  router.get("/stream", (req, res) => {
    res.writeHead(200, { "content-type": "text/event-stream", "cache-control": "no-cache", connection: "keep-alive" });
    res.write(": connected\n\n");
    clients.add(res);
    const ping = setInterval(() => res.write(": ping\n\n"), 15_000);
    req.on("close", () => { clearInterval(ping); clients.delete(res); });
  });

  return router;
}
