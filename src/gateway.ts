// The chat UI's backend. It is an ordinary MCP host and an ordinary A2A client of this same server, so everything
// the UI shows went over the real protocols, and it records every frame for the "on the wire" panel.
import { randomUUID } from "node:crypto";
import express, { type Response } from "express";
import { SendMessageRequest, taskStateToJSON, type Task } from "@a2a-js/sdk";
import {
  ClientFactory, ClientFactoryOptions, DefaultAgentCardResolver, JsonRpcTransportFactory, type Client as A2aClient,
} from "@a2a-js/sdk/client";
import { rpc, type Tap, type WireFrame } from "./clients/mcp-client.ts";
import { tapFetch } from "./clients/tap-fetch.ts";
import { agentModel, type RunState } from "./agent.ts";
import type { Orchestrator, Via } from "./orchestrator.ts";
import { A2UI_EXTENSION, A2UI_MIME, BASIC_CATALOG } from "./a2ui.ts";

export type AgentId = "mcp" | "a2a" | "orch-mcp" | "orch-a2a";
const AGENTS: AgentId[] = ["mcp", "a2a", "orch-mcp", "orch-a2a"];
/** Protocol-neutral phase, for the UI's logic. `status` keeps each protocol's own word. */
type Phase = "running" | "waiting" | "done" | "failed" | "cancelled";
type Turn = {
  id: string; role: "user" | "agent"; text: string; at: number; endedAt?: number;
  status?: string; phase?: Phase; statusMessage?: string; question?: string; taskId?: string;
  /** A rendered result: an MCP App View (HTML for a sandboxed iframe) or A2UI messages (native components). */
  widget?: Widget;
};
type Widget =
  | { kind: "mcp-app"; uri: string; html: string; toolInput: Record<string, unknown>; toolResult: unknown }
  | { kind: "a2ui"; messages: unknown[] };
/** What a click in an A2UI widget sends back: the A2UI action, run as the next turn. */
type A2uiAction = { name: string; surfaceId: string; sourceComponentId: string; context: Record<string, unknown>; timestamp: string; userMessage?: string };
/** A2UI 1.0: the renderer this client offers on every A2A message. Without it the agent sends no A2UI. */
const A2UI_CAPABILITIES = { a2uiRendererCapabilities: { "1.0": { supportedCatalogIds: [BASIC_CATALOG] } } };
type Thread = {
  id: string; agent: AgentId; title: string; createdAt: number; turns: Turn[]; contextId?: string;
  wire: WireFrame[]; busy: boolean;
};
type Control = { answer: (text: string) => Promise<void>; cancel: () => Promise<void> };

const EVENT = "agent.task.updated";
const WIRE_LIMIT = 3000;

export function createGateway(base: string, orchestrators: Record<Via, Orchestrator>) {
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

  // ---------- MCP: tools/call -> task; subscriptions/listen for its status; events/stream for the answer text ----------
  const toolUi = new Map<string, string | undefined>(); // threadId -> run_agent's _meta.ui.resourceUri

  async function mcpTurn(t: Thread, turn: Turn, text: string) {
    const url = `${base}/mcp`;
    const tap = tapFor(t);
    if (!toolUi.has(t.id)) { // MCP Apps: a host learns which tools have a View from tools/list
      const list: any = await rpc(url, { method: "tools/list", params: {} }, { tap });
      toolUi.set(t.id, list.result?.tools?.find((x: any) => x.name === "run_agent")?._meta?.ui?.resourceUri);
    }
    // Take the event log's cursor first, so the subscription opened after the call misses nothing.
    const head: any = await rpc(url, { method: "events/poll", params: { name: EVENT, cursor: null } }, { tap });
    const call: any = await rpc(url, { method: "tools/call", params: { name: "run_agent", arguments: { goal: text, contextId: t.id } } }, { tap });
    if (call.kind === "error") throw new Error(call.error.message);
    const task = call.result;
    turn.taskId = task.taskId;
    let finish!: () => void;
    const finished = new Promise<void>((ok) => (finish = ok));
    let key = "";
    let completedResult: any;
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
        if (s.result?.structuredContent) completedResult = s.result;
      }
      if (s.status === "cancelled") turn.phase = "cancelled";
      if (s.status === "failed") { turn.phase = "failed"; turn.text = s.error?.message ?? "failed"; }
      changed(t);
      if (turn.phase === "done" || turn.phase === "failed" || turn.phase === "cancelled") finish();
    };
    const refresh = async () => { const g: any = await rpc(url, { method: "tasks/get", params: { taskId: task.taskId } }, { tap }); if (g.kind === "result") apply(g.result); };
    apply(task);
    const ac = new AbortController();
    // Standard (Tasks extension): every status change arrives as notifications/tasks with the full task.
    const listen = rpc(url, { method: "subscriptions/listen", params: { notifications: { taskIds: [task.taskId] } } }, {
      tap, signal: ac.signal,
      onNotification: (n) => { if (n.method === "notifications/tasks" && n.params?.taskId === task.taskId) apply(n.params); },
    }).catch(() => undefined);
    // Not standard: a task's answer text only exists once it completes, so this server streams partial text in its
    // own Events event type. Only clients that know `agent.task.updated` get it.
    const stream = rpc(url, {
      method: "events/stream",
      params: { name: EVENT, arguments: { taskId: task.taskId }, cursor: head.result?.cursor ?? null, heartbeatMs: 10_000 },
    }, {
      tap, signal: ac.signal,
      onNotification: (n) => {
        if (n.method !== "notifications/events/event") return;
        const d = n.params.data;
        if (d.partial && turn.phase === "running") { turn.text = d.partial; changed(t); }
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
    await Promise.all([stream, listen]);
    const uri = toolUi.get(t.id);
    if (completedResult && uri) { // MCP Apps: fetch the View; the browser renders it and hands it the result
      const r: any = await rpc(url, { method: "resources/read", params: { uri } }, { tap });
      const html = r.result?.contents?.[0]?.text;
      if (html) { turn.widget = { kind: "mcp-app", uri, html, toolInput: { goal: text }, toolResult: completedResult }; changed(t); }
    }
  }

  // ---------- A2A: SendStreamingMessage, follow-up message for input-required, CancelTask ----------
  /** Activates the A2UI extension on every request (its spec's X-A2A-Extensions header). */
  const withA2ui = (f: typeof fetch): typeof fetch => (input, init) => {
    const headers = new Headers(init?.headers);
    headers.set("X-A2A-Extensions", A2UI_EXTENSION);
    return f(input, { ...init, headers });
  };

  async function a2aClient(t: Thread) {
    let c = a2aClients.get(t.id);
    if (!c) {
      const f = withA2ui(tapFetch(tapFor(t)));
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

  async function a2aTurn(t: Thread, turn: Turn, text: string, action?: A2uiAction) {
    const client = await a2aClient(t);
    let task: Task | undefined;
    const stream = async (message: string, ids: { taskId?: string; contextId?: string }, act?: A2uiAction) => {
      // A click in an A2UI widget goes back as a DataPart holding the A2UI action; anything else as text.
      const parts = act ? [{ data: [{ version: "1.0", action: act }], metadata: { mimeType: A2UI_MIME } }]
        : [{ text: message, mediaType: "text/plain" }];
      const req = SendMessageRequest.fromJSON({ message: { messageId: randomUUID(), role: "ROLE_USER", parts, metadata: A2UI_CAPABILITIES, ...ids } });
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
          const a = p.value.artifact;
          const ui = a?.parts.find((x: any) => x.content?.$case === "data" && (x.metadata as any)?.mimeType === A2UI_MIME);
          if (ui) turn.widget = { kind: "a2ui", messages: (ui.content as any).value }; // A2UI: native components
          else turn.text = (p.value.append ? turn.text : "") + partsText(a?.parts);
        }
        changed(t);
      }
    };
    await stream(text, { contextId: t.contextId }, action);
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

  // ---------- Orchestrator: the user talks to an agent that delegates to the research agent ----------
  // The user's side is in-process (it's their own agent); the wire panel shows the orchestrator's calls to the
  // research agent, over MCP or A2A.
  async function orchTurn(t: Thread, turn: Turn, text: string) {
    const o = orchestrators[t.agent === "orch-mcp" ? "mcp" : "a2a"];
    const key = `thread:${t.id}`;
    o.setTap(await o.runtime.conversationId(key), tapFor(t));
    const ref = await o.runtime.start(key, text, randomUUID());
    turn.taskId = `${ref.conversationId}:${ref.submissionId}`;
    let finish!: () => void;
    const finished = new Promise<void>((ok) => (finish = ok));
    let questionKey = "";
    const apply = (s: RunState) => {
      turn.status = s.status;
      if (s.statusMessage) turn.statusMessage = s.statusMessage;
      turn.question = s.status === "input_required" ? s.question?.text : undefined;
      questionKey = s.question?.key ?? questionKey;
      turn.phase = s.status === "input_required" ? "waiting" : s.status === "completed" ? "done"
        : s.status === "failed" ? "failed" : s.status === "cancelled" ? "cancelled" : "running";
      if (s.partial) turn.text = s.partial;
      if (s.status === "completed") turn.text = s.answer ?? "";
      if (s.status === "failed") turn.text = s.error ?? "failed";
      changed(t);
      if (turn.phase === "done" || turn.phase === "failed" || turn.phase === "cancelled") finish();
    };
    const stop = await o.runtime.follow(ref, apply);
    controls.set(t.id, {
      answer: async (answer) => { await o.runtime.answer(ref, questionKey, answer); },
      cancel: async () => { await o.runtime.cancel(ref); },
    });
    await finished;
    await stop();
  }

  function finishTurn(t: Thread, turn: Turn) {
    turn.endedAt = Date.now();
    t.busy = false;
    controls.delete(t.id);
    changed(t);
  }

  async function runTurn(t: Thread, text: string, action?: A2uiAction) {
    const turn: Turn = { id: randomUUID(), role: "agent", text: "", at: Date.now(), phase: "running", status: "sending" };
    t.turns.push({ id: randomUUID(), role: "user", text, at: Date.now() }, turn);
    if (t.turns.length === 2) t.title = text.slice(0, 60);
    t.busy = true;
    changed(t);
    try {
      if (t.agent === "mcp") { await mcpTurn(t, turn, text); finishTurn(t, turn); }
      else if (t.agent === "orch-mcp" || t.agent === "orch-a2a") { await orchTurn(t, turn, text); finishTurn(t, turn); }
      else { await a2aTurn(t, turn, text, action); if (turn.phase !== "waiting") finishTurn(t, turn); }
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
          features: ["tasks", "events (beta)", "skills (beta)", "elicitation", "MCP Apps"], endpoint: `${base}/mcp` },
        { id: "a2a", name: "Research agent", protocol: "A2A 1.0", via: "SendStreamingMessage (JSON-RPC)",
          features: ["streaming", "push notifications", "input-required", "agent card", "A2UI"], endpoint: `${base}/.well-known/agent-card.json` },
        { id: "orch-mcp", name: "Orchestrator agent", protocol: "agent → agent over MCP", via: "delegate → tools/call task",
          features: ["durable wait on a remote task", "question relayed to you", "cascading cancel"], endpoint: `${base}/mcp` },
        { id: "orch-a2a", name: "Orchestrator agent", protocol: "agent → agent over A2A", via: "delegate → SendMessage task",
          features: ["durable wait on a remote task", "question relayed to you", "cascading cancel"], endpoint: `${base}/.well-known/agent-card.json` },
      ],
    });
  });

  router.get("/discovery/:agent", async (req, res) => {
    const frames: WireFrame[] = [];
    const tap: Tap = (f) => frames.push(f);
    if (req.params.agent === "mcp" || req.params.agent === "orch-mcp") {
      const url = `${base}/mcp`;
      for (const method of ["server/discover", "tools/list", "skills/list", "events/list"]) await rpc(url, { method, params: {} }, { tap });
      await rpc(url, { method: "resources/read", params: { uri: "skill://run-agent/SKILL.md" } }, { tap });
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
    if (!AGENTS.includes(agent)) return void res.status(400).json({ error: `agent must be one of ${AGENTS.join(", ")}` });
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
  // MCP Apps: the View's tools/call, proxied by the host to the server.
  router.post("/threads/:id/app-tool", async (req, res) => {
    const t = threads.get(req.params.id);
    if (!t || t.agent !== "mcp") return void res.status(400).json({ error: "no such MCP thread" });
    const r: any = await rpc(`${base}/mcp`, { method: "tools/call", params: { name: req.body?.name, arguments: req.body?.arguments ?? {} } }, { tap: tapFor(t) });
    res.json(r.kind === "result" ? r.result : { isError: true, content: [{ type: "text", text: r.error?.message ?? "error" }] });
  });
  // A2UI: a user action from a rendered surface, sent to the agent as the next turn.
  router.post("/threads/:id/a2ui-action", (req, res) => {
    const t = threads.get(req.params.id);
    const action = req.body?.action as A2uiAction | undefined;
    if (!t || t.agent !== "a2a" || !action?.name) return void res.status(400).json({ error: "no such A2A thread or no action" });
    if (t.busy) return void res.status(409).json({ error: "the agent is still working on the last message" });
    void runTurn(t, action.userMessage ?? String(action.context?.prompt ?? action.name), action);
    res.json({ ok: true });
  });
  // Frames between the host page and an MCP App View (postMessage), recorded with the thread's wire.
  router.post("/threads/:id/wire", (req, res) => {
    const t = threads.get(req.params.id);
    if (!t) return void res.status(404).json({ error: "no such thread" });
    tapFor(t)({ at: Date.now(), dir: req.body?.dir === "in" ? "in" : "out", kind: req.body?.kind ?? "notification",
      label: String(req.body?.label ?? "postMessage"), body: req.body?.body });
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
  // An orchestrator run's state and the remote tasks it delegated, read from storage (works after a restart).
  router.get("/orchestrator/:via/runs/:conversation/:submission", async (req, res) => {
    const o = orchestrators[req.params.via as Via];
    if (!o) return void res.status(404).json({ error: "no such orchestrator" });
    const ref = { conversationId: Number(req.params.conversation), submissionId: Number(req.params.submission) };
    res.json({ state: await o.runtime.state(ref), delegations: o.delegations(ref.conversationId) });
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
