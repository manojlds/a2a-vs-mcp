// MCP adapter: protocol revision 2026-07-28 (stateless core) with three extensions:
//   io.modelcontextprotocol/tasks   (SEP-2663, hand-rolled receiver: ext-tasks 0.2.3 ships only a requester)
//   io.modelcontextprotocol/skills  (SEP-2640, served by the SDK's SkillsExtension)
//   io.modelcontextprotocol/events  (SEP-3415, Beta, hand-rolled: no SDK support yet)
//
//   io.modelcontextprotocol/ui      (MCP Apps, ext-apps spec 2026-01-26): run_agent's result renders as an HTML View
//
// The agent runs *inside* MCP: `run_agent` is a tool whose call becomes a durable task.
import { randomBytes, randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { EventEmitter } from "node:events";
import * as z from "zod";
import {
  CLIENT_CAPABILITIES_META_KEY, McpServer, ProtocolError, ProtocolErrorCode, createMcpHandler,
  createRequestStateCodec, inputRequired, inputResponse,
} from "@modelcontextprotocol/server";
import { loadSkills } from "@modelcontextprotocol/server/ext/skills/node";
import { isTerminal, type AgentRuntime, type RunRef, type RunState } from "./agent.ts";
import type { AdapterDb } from "./store.ts";

export const TASKS = "io.modelcontextprotocol/tasks";
export const EVENTS = "io.modelcontextprotocol/events";
const TASK_TTL_MS = 3_600_000;
const POLL_MS = 250;
const SUB_META = "io.modelcontextprotocol/subscriptionId";
/** MCP Apps: the View for run_agent's result, and the MIME type a host requires before it renders one. */
export const REPORT_UI = "ui://research/report.html";
const MCP_APP_MIME = "text/html;profile=mcp-app";
const reportView = readFileSync(new URL("./views/report-app.html", import.meta.url), "utf8");

type TaskRow = { task_id: string; conversation_id: number; submission_id: number; created_at: string; ttl_ms: number | null };

// ---------- events: an in-memory ring buffer, honest about gaps ----------

type Occurrence = { eventId: string; name: string; timestamp: string; data: Record<string, unknown>; seq: number };

/** Cursor = "<bootId>:<seq>". A cursor from an earlier process (or older than the buffer) is a gap: truncated:true. */
class EventLog extends EventEmitter {
  readonly bootId = randomUUID().slice(0, 8);
  private seq = 0;
  private buf: Occurrence[] = [];
  push(name: string, data: Record<string, unknown>) {
    const ev = { eventId: randomUUID(), name, timestamp: new Date().toISOString(), data, seq: ++this.seq };
    this.buf.push(ev);
    if (this.buf.length > 1000) this.buf.shift();
    this.emit("event", ev);
  }
  head() { return `${this.bootId}:${this.seq}`; }
  cursorOf(ev: Occurrence) { return `${this.bootId}:${ev.seq}`; }
  /** Events after `cursor`, or a gap. */
  since(cursor: string, maxAgeMs?: number): { events: Occurrence[]; truncated: boolean } {
    const [boot, n] = cursor.split(":");
    const after = Number(n);
    if (boot !== this.bootId || !Number.isFinite(after)) return { events: [], truncated: true };
    const oldest = this.buf[0]?.seq ?? this.seq + 1;
    const minTime = maxAgeMs ? Date.now() - maxAgeMs : 0;
    const events = this.buf.filter((e) => e.seq > after && Date.parse(e.timestamp) >= minTime);
    return { events, truncated: after + 1 < oldest };
  }
}

const TASK_EVENT = {
  name: "agent.task.updated",
  description: "Fires when a run_agent task changes status or reports progress",
  delivery: ["poll", "push"],
  inputSchema: { type: "object", properties: { taskId: { type: "string", description: "Only this task" } } },
  payloadSchema: {
    type: "object",
    properties: {
      taskId: { type: "string" }, status: { type: "string" }, statusMessage: { type: "string" },
      partial: { type: "string", description: "The answer so far, while the model is writing it (non-standard)" },
    },
  },
};

// ---------- the adapter ----------

export async function createMcp(agent: AgentRuntime, db: AdapterDb, opts: { skillsDir: string }) {
  const skills = await loadSkills(opts.skillsDir);
  const events = new EventLog();
  const followed = new Map<string, () => Promise<void>>();
  const lastUpdated = new Map<string, string>();

  const insert = db.prepare("insert into mcp_tasks values (?, ?, ?, ?, ?)");
  const select = db.prepare("select * from mcp_tasks where task_id = ?");
  const row = (taskId: string) => select.get(taskId) as TaskRow | undefined;
  const refOf = (r: TaskRow): RunRef => ({ conversationId: r.conversation_id, submissionId: r.submission_id });

  /** Mirror a task's run into the event log (and lastUpdatedAt) until it is terminal. */
  async function follow(taskId: string, ref: RunRef) {
    if (followed.has(taskId)) return;
    let finished = false;
    const stop = await agent.follow(ref, (s) => {
      lastUpdated.set(taskId, new Date().toISOString());
      // `partial` is this server's own addition: MCP has no standard way to stream a task's answer.
      events.push(TASK_EVENT.name, { taskId, status: mcpStatus(s), statusMessage: s.statusMessage ?? s.answer ?? s.error ?? "",
        ...(s.partial && { partial: s.partial }) });
      if (isTerminal(s)) { finished = true; setImmediate(() => void followed.get(taskId)?.()); }
    });
    if (finished) await stop(); else followed.set(taskId, async () => { followed.delete(taskId); await stop(); });
  }

  const mcpStatus = (s: RunState) => s.status === "failed" ? "completed" : s.status; // agent failure = isError result
  const askKey = (s: RunState) => `ask-${s.question!.key}`;
  const askRequest = (s: RunState) => ({
    method: "elicitation/create",
    params: {
      mode: "form", message: s.question!.text,
      requestedSchema: { type: "object", properties: { answer: { type: "string", title: "Answer" } }, required: ["answer"] },
    },
  });
  const toolResult = (s: RunState) => s.status === "failed"
    ? { resultType: "complete", content: [{ type: "text", text: `Agent failed: ${s.error}` }], isError: true }
    : { resultType: "complete", content: [{ type: "text", text: s.answer ?? "" }], isError: false,
        // MCP Apps: the View renders structuredContent; hosts without the extension still get the text above.
        ...(s.report && { structuredContent: s.report }) };

  /** The DetailedTask view `tasks/get` returns, derived from durable agent state on every call. */
  async function view(r: TaskRow) {
    const s = await agent.state(refOf(r));
    const status = mcpStatus(s);
    return {
      taskId: r.task_id, status, createdAt: r.created_at, lastUpdatedAt: lastUpdated.get(r.task_id) ?? r.created_at,
      ttlMs: r.ttl_ms, pollIntervalMs: POLL_MS,
      ...(s.statusMessage && { statusMessage: s.statusMessage }),
      ...(status === "input_required" && { inputRequests: { [askKey(s)]: askRequest(s) } }),
      ...(status === "completed" && { result: toolResult(s) }),
    };
  }

  // On boot, re-follow every unfinished task. Its work is already resuming inside pi-durable. (After the helpers above:
  // following can report a change straight away, and that report uses them.)
  for (const r of db.prepare("select * from mcp_tasks").all() as TaskRow[]) {
    if (!isTerminal(await agent.state(refOf(r)))) await follow(r.task_id, refOf(r));
  }

  const wantsTasks = (ctx: any) => !!ctx.mcpReq.envelope?.[CLIENT_CAPABILITIES_META_KEY]?.extensions?.[TASKS];
  function requireTasks(ctx: any) {
    if (!wantsTasks(ctx)) {
      throw new ProtocolError(-32021 as ProtocolErrorCode, "Missing required client capability",
        { requiredCapabilities: { extensions: { [TASKS]: {} } } });
    }
  }
  function load(taskId: string) {
    const r = row(taskId);
    if (!r) throw new ProtocolError(ProtocolErrorCode.InvalidParams, "Failed to retrieve task: Task not found");
    return r;
  }

  // Synchronous fallback (no Tasks extension): block, stream progress, and use MRTR for the human question.
  const codec = createRequestStateCodec<{ ref: RunRef }>({
    key: process.env.MRTR_KEY ?? randomBytes(32).toString("hex"), ttlSeconds: 3600,
  });
  async function runInline(goal: string, contextId: string | undefined, ctx: any) {
    let ref: RunRef;
    const prior = ctx.mcpReq.requestState?.() as { ref: RunRef } | undefined;
    if (prior) {
      ref = prior.ref;
      const s = await agent.state(ref);
      if (s.status === "input_required") {
        const got = inputResponse(ctx.mcpReq.inputResponses, askKey(s)) as any;
        const text = got?.kind === "elicit" && got.action === "accept" ? String(got.content?.answer ?? "") : "(declined)";
        await agent.answer(ref, s.question!.key, text);
      }
    } else {
      const id = randomUUID();
      ref = await agent.start(`mcp:${contextId ?? id}`, goal, `mcp:${id}`);
    }
    const token = ctx.mcpReq._meta?.progressToken;
    let n = 0;
    const final = await new Promise<RunState>((resolve) => {
      let stop: (() => Promise<void>) | undefined;
      void agent.follow(ref, async (s) => {
        if (token !== undefined && s.statusMessage) {
          await ctx.mcpReq.notify({ method: "notifications/progress", params: { progressToken: token, progress: ++n, message: s.statusMessage } }).catch(() => {});
        }
        if (isTerminal(s) || s.status === "input_required") { void stop?.(); resolve(s); }
      }).then((st) => { stop = st; });
    });
    if (final.status === "input_required") {
      return inputRequired({
        inputRequests: { [askKey(final)]: inputRequired.elicit(askRequest(final).params as any) },
        requestState: await codec.mint({ ref }, ctx),
      });
    }
    return toolResult(final);
  }

  function factory() {
    const mcp = new McpServer({ name: "durable-agent", version: "0.1.0" }, {
      capabilities: { extensions: { [TASKS]: {}, [EVENTS]: { listChanged: false } } },
      instructions: "A durable research agent. Read skill://run-agent/SKILL.md for how to use it.",
      requestState: { verify: codec.verify },
    });
    skills.attach(mcp);

    mcp.registerTool("run_agent", {
      title: "Run the research agent",
      description: "Hand a goal to the durable research agent. With the Tasks extension this returns a task immediately.",
      inputSchema: z.object({ goal: z.string(), contextId: z.string().optional() }),
      _meta: { ui: { resourceUri: REPORT_UI } },
    }, async ({ goal, contextId }, ctx: any) => {
      if (!wantsTasks(ctx)) return runInline(goal, contextId, ctx) as any;
      const taskId = randomUUID();
      const ref = await agent.start(`mcp:${contextId ?? taskId}`, goal, `mcp:${taskId}`);
      const created = new Date().toISOString();
      insert.run(taskId, ref.conversationId, ref.submissionId, created, TASK_TTL_MS); // durable before we answer
      await follow(taskId, ref);
      return { resultType: "task", ...(await view(row(taskId)!)) } as any;
    });

    // MCP Apps: the View the host fetches with resources/read and renders in a sandboxed iframe.
    mcp.registerResource("research-report", REPORT_UI, {
      title: "Research report", description: "Interactive card for run_agent's report", mimeType: MCP_APP_MIME,
    }, async () => ({ contents: [{ uri: REPORT_UI, mimeType: MCP_APP_MIME, text: reportView }] }));

    // App-only tool: the View calls it through the host (tools/call over postMessage); the model is not offered it.
    mcp.registerTool("rate_report", {
      title: "Rate a report", description: "Record whether a report was useful. Called by the report View.",
      inputSchema: z.object({ title: z.string(), rating: z.enum(["useful", "not useful"]) }),
      _meta: { ui: { resourceUri: REPORT_UI, visibility: ["app"] } },
    }, async ({ title, rating }) => {
      console.log(`[mcp] report rated ${rating}: ${title}`);
      return { content: [{ type: "text", text: `Thanks, noted as ${rating}.` }] };
    });

    const s = mcp.server;
    const TaskIdParams = z.object({ taskId: z.string() }).loose();
    s.setRequestHandler("tasks/get", { params: TaskIdParams }, async ({ taskId }, ctx: any) => {
      requireTasks(ctx);
      return view(load(taskId)) as any;
    });
    s.setRequestHandler("tasks/update", { params: TaskIdParams }, async ({ taskId }, ctx: any) => {
      requireTasks(ctx);
      const r = load(taskId);
      const st = await agent.state(refOf(r));
      const responses = (ctx.mcpReq.inputResponses ?? {}) as Record<string, any>; // the SDK lifts these out of params
      if (st.status === "input_required" && responses[askKey(st)]) {
        const resp = responses[askKey(st)];
        const text = resp.action === "accept" ? String(resp.content?.answer ?? "") : `(${resp.action})`;
        await agent.answer(refOf(r), st.question!.key, text);
      }
      return {} as any;
    });
    s.setRequestHandler("tasks/cancel", { params: TaskIdParams }, async ({ taskId }, ctx: any) => {
      requireTasks(ctx);
      await agent.cancel(refOf(load(taskId)));
      return {} as any;
    });

    // ----- Events extension -----
    const Sub = z.object({
      name: z.string(), arguments: z.object({ taskId: z.string().optional() }).loose().optional(),
      cursor: z.string().nullable().optional(), maxAgeMs: z.number().optional(), maxEvents: z.number().optional(),
      heartbeatMs: z.number().optional(),
    }).loose();
    const checkName = (name: string) => {
      if (name !== TASK_EVENT.name) throw new ProtocolError(-32023 as ProtocolErrorCode, "NotFound", { kind: "event" });
    };
    const matches = (args: { taskId?: string } | undefined) => (e: Occurrence) => !args?.taskId || e.data.taskId === args.taskId;
    const wire = (e: Occurrence) => ({ eventId: e.eventId, name: e.name, timestamp: e.timestamp, data: e.data, cursor: events.cursorOf(e) });

    s.setRequestHandler("events/list", { params: z.object({ cursor: z.string().optional() }).loose() },
      async () => ({ events: [TASK_EVENT] }) as any);

    s.setRequestHandler("events/poll", { params: Sub }, async (p) => {
      checkName(p.name);
      if (!p.cursor) return { events: [], cursor: events.head(), truncated: false, hasMore: false, nextPollMs: 1000 } as any;
      const { events: found, truncated } = events.since(p.cursor, p.maxAgeMs);
      const max = p.maxEvents ?? 100;
      const mine = found.filter(matches(p.arguments));
      const page = mine.slice(0, max);
      const cursor = truncated ? events.head() : page.length ? events.cursorOf(page.at(-1)!) : (found.at(-1) ? events.cursorOf(found.at(-1)!) : p.cursor);
      return { events: page.map(wire), cursor, truncated, hasMore: mine.length > max, nextPollMs: 1000 } as any;
    });

    s.setRequestHandler("events/stream", { params: Sub }, async (p, ctx: any) => {
      checkName(p.name);
      const subscriptionId = ctx.mcpReq.id;
      const meta = { [SUB_META]: subscriptionId };
      const heartbeatMs = Math.max(1000, p.heartbeatMs ?? 15_000);
      const notify = (method: string, params: Record<string, unknown>) =>
        ctx.mcpReq.notify({ method, params: { ...params, _meta: meta } }).catch(() => {});
      let cursor = p.cursor ?? events.head();
      const backlog = p.cursor ? events.since(p.cursor, p.maxAgeMs) : { events: [], truncated: false };
      if (backlog.truncated) cursor = events.head();
      await notify("notifications/events/active", { cursor, truncated: backlog.truncated, heartbeatMs });
      const want = matches(p.arguments);
      for (const e of backlog.events) { cursor = events.cursorOf(e); if (want(e)) await notify("notifications/events/event", wire(e)); }
      const onEvent = (e: Occurrence) => { cursor = events.cursorOf(e); if (want(e)) void notify("notifications/events/event", wire(e)); };
      events.on("event", onEvent);
      const beat = setInterval(() => void notify("notifications/events/heartbeat", { cursor }), heartbeatMs);
      await new Promise<void>((resolve) => ctx.mcpReq.signal.addEventListener("abort", () => resolve(), { once: true }));
      clearInterval(beat);
      events.off("event", onEvent);
      return { _meta: meta } as any;
    });

    return mcp;
  }

  /**
   * Tasks extension, "Task Status Notifications": `subscriptions/listen` with `notifications.taskIds`, answered with
   * `notifications/tasks` carrying the full task (what `tasks/get` would return) whenever it changes. The SDK's
   * handler serves `subscriptions/listen` itself and only knows the core list-changed types, so this runs in front
   * of it. Returns undefined for any listen request that doesn't ask for tasks.
   */
  function listenTasks(message: any, signal: AbortSignal): Response | undefined {
    const taskIds = message?.params?.notifications?.taskIds;
    if (message?.method !== "subscriptions/listen" || !Array.isArray(taskIds) || taskIds.length === 0) return undefined;
    const id = message.id;
    const declared = !!message.params?._meta?.[CLIENT_CAPABILITIES_META_KEY]?.extensions?.[TASKS];
    if (!declared) {
      return Response.json({ jsonrpc: "2.0", id, error: { code: -32021, message: "Missing required client capability",
        data: { requiredCapabilities: { extensions: { [TASKS]: {} } } } } });
    }
    const honored = taskIds.filter((t: unknown) => typeof t === "string" && row(t));
    const meta = { [SUB_META]: id };
    const enc = new TextEncoder();
    let closed = false;
    let ctl!: ReadableStreamDefaultController<Uint8Array>;
    const last = new Map<string, string>();
    const write = (frame: string) => { if (!closed) try { ctl.enqueue(enc.encode(frame)); } catch {} };
    const notify = (method: string, params: Record<string, unknown>) =>
      write(`event: message\ndata: ${JSON.stringify({ jsonrpc: "2.0", method, params: { ...params, _meta: meta } })}\n\n`);
    const push = async (taskId: string) => {
      const r = row(taskId);
      if (!r || closed) return;
      const task = await view(r);
      const { lastUpdatedAt, ...rest } = task;
      const key = JSON.stringify(rest); // only real changes, not every answer chunk
      if (last.get(taskId) === key) return;
      last.set(taskId, key);
      notify("notifications/tasks", task);
    };
    const onEvent = (e: Occurrence) => { const t = String(e.data.taskId); if (honored.includes(t)) void push(t); };
    let beat: ReturnType<typeof setInterval> | undefined;
    const teardown = () => {
      if (closed) return;
      closed = true;
      events.off("event", onEvent);
      clearInterval(beat);
      try { ctl.close(); } catch {}
    };
    const body = new ReadableStream<Uint8Array>({
      start(c) {
        ctl = c;
        notify("notifications/subscriptions/acknowledged", { notifications: { taskIds: honored } });
        if (honored.length === 0) {
          write(`event: message\ndata: ${JSON.stringify({ jsonrpc: "2.0", id, result: { resultType: "complete", _meta: meta } })}\n\n`);
          return teardown();
        }
        events.on("event", onEvent);
        for (const t of honored) void push(t); // current state first, so a late subscriber misses nothing
        beat = setInterval(() => write(": keepalive\n\n"), 15_000);
      },
      cancel: teardown,
    });
    signal.addEventListener("abort", teardown, { once: true });
    return new Response(body, { headers: { "content-type": "text/event-stream", "cache-control": "no-cache, no-transform" } });
  }

  const handler = createMcpHandler(factory, { legacy: "reject", onerror: (e) => console.error("[mcp]", e.message) });
  async function close() {
    for (const stop of followed.values()) await stop();
    await handler.close();
  }
  return { handler, close, listenTasks };
}
