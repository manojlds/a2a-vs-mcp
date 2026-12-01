import { useEffect, useMemo, useRef, useState } from "react";
import Markdown from "react-markdown";
import remarkGfm from "remark-gfm";
import { WidgetView, type Widget } from "./widgets.tsx";
import { ArrowUp, Bot, ChevronRight, CircleStop, Compass, Loader2, MessageSquarePlus, Network, PanelRight, Plug, Radio } from "lucide-react";

// ---------- types shared with src/gateway.ts ----------
type AgentId = "mcp" | "a2a" | "orch-mcp" | "orch-a2a";
/** The protocol on the wire: the orchestrators call the research agent over MCP or A2A. */
const proto = (a: AgentId) => (a === "mcp" || a === "orch-mcp" ? "mcp" : "a2a");
const SHORT: Record<AgentId, string> = { mcp: "MCP", a2a: "A2A", "orch-mcp": "Agent → MCP", "orch-a2a": "Agent → A2A" };
const orch = (a: AgentId) => a.startsWith("orch-");
type Phase = "running" | "waiting" | "done" | "failed" | "cancelled";
type Turn = {
  id: string; role: "user" | "agent"; text: string; at: number; endedAt?: number;
  status?: string; phase?: Phase; statusMessage?: string; question?: string; taskId?: string; widget?: Widget;
};
type Thread = { id: string; agent: AgentId; title: string; createdAt: number; turns: Turn[]; busy: boolean; wireCount: number; contextId?: string };
type Frame = { at: number; dir: "out" | "in"; kind: "request" | "response" | "notification" | "error"; label: string; body: any };
type AgentInfo = { id: AgentId; name: string; protocol: string; via: string; features: string[]; endpoint: string };
type Info = { model: string; agents: AgentInfo[] };

const api = async <T,>(path: string, body?: unknown): Promise<T> => {
  const r = await fetch(`/api${path}`, body === undefined ? undefined : {
    method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body),
  });
  if (!r.ok) throw new Error((await r.json().catch(() => ({}))).error ?? r.statusText);
  return r.json();
};

const HOW: Record<AgentId, { title: string; steps: string[]; streaming: string }> = {
  mcp: {
    title: "The agent runs inside MCP, as a tool whose call becomes a task",
    steps: [
      "`tools/call run_agent` returns at once with `resultType: \"task\"`",
      "`subscriptions/listen` → `notifications/tasks` pushes the full task on every change",
      "`input_required` → the answer goes back with `tasks/update`",
    ],
    streaming: "Status is pushed in the standard way; the answer text is not. It rides in this server's own `agent.task.updated` event over `events/stream`.",
  },
  a2a: {
    title: "The agent is a remote peer, discovered through its Agent Card",
    steps: [
      "`SendStreamingMessage` opens one SSE stream per exchange",
      "`statusUpdate` events carry progress, `artifactUpdate` the answer",
      "`INPUT_REQUIRED` ends the stream",
      "a follow-up message on the same `taskId` opens the next stream",
    ],
    streaming: "Native: the answer streams as `artifactUpdate` chunks with `append: true`.",
  },
  "orch-mcp": {
    title: "You talk to an orchestrator agent; it calls the research agent over MCP",
    steps: [
      "its `delegate` tool sends `tools/call run_agent` and parks durably on the task",
      "it follows the task with `tasks/get` and `subscriptions/listen`",
      "a question comes up as `input_required`; the orchestrator asks you, then sends `tasks/update`",
      "cancel the orchestrator and it sends `tasks/cancel`",
    ],
    streaming: "These frames are the orchestrator's, not yours: one agent calling another over MCP.",
  },
  "orch-a2a": {
    title: "You talk to an orchestrator agent; it calls the research agent over A2A",
    steps: [
      "its `delegate` tool sends `SendMessage` and parks durably on the task",
      "it follows the task with `GetTask` and `SubscribeToTask`",
      "a question comes up as `INPUT_REQUIRED`; the orchestrator asks you, then sends a message on the same `taskId`",
      "cancel the orchestrator and it sends `CancelTask`",
    ],
    streaming: "These frames are the orchestrator's, not yours: one agent calling another over A2A.",
  },
};

const AgentIcon = ({ agent, size = 16 }: { agent: AgentId; size?: number }) =>
  orch(agent) ? <Bot size={size} strokeWidth={1.8} />
    : agent === "mcp" ? <Plug size={size} strokeWidth={1.8} /> : <Network size={size} strokeWidth={1.8} />;

export function App() {
  const [info, setInfo] = useState<Info>();
  const [agent, setAgent] = useState<AgentId>("mcp");
  const [threads, setThreads] = useState<Record<string, Thread>>({});
  const [wire, setWire] = useState<Record<string, Frame[]>>({});
  const [current, setCurrent] = useState<string>();
  const [discovery, setDiscovery] = useState<{ agent: AgentId; frames: Frame[] }>();
  const [showWire, setShowWire] = useState(() => window.innerWidth > 1100);
  const [error, setError] = useState<string>();

  useEffect(() => {
    void api<Info>("/info").then(setInfo);
    void api<Thread[]>("/threads").then((list) => setThreads(Object.fromEntries(list.map((t) => [t.id, t]))));
    const es = new EventSource("/api/stream");
    es.onmessage = (m) => {
      const ev = JSON.parse(m.data);
      if (ev.type === "thread") setThreads((ts) => ({ ...ts, [ev.thread.id]: ev.thread }));
      if (ev.type === "wire") setWire((w) => (w[ev.threadId] ? { ...w, [ev.threadId]: [...w[ev.threadId], ev.frame] } : w));
    };
    return () => es.close();
  }, []);

  const thread = current ? threads[current] : undefined;
  const list = useMemo(() => Object.values(threads).filter((t) => t.agent === agent).sort((a, b) => b.createdAt - a.createdAt), [threads, agent]);
  const agentInfo = info?.agents.find((a) => a.id === agent);

  async function open(id: string) {
    setCurrent(id); setDiscovery(undefined);
    const t = await api<Thread & { wire: Frame[] }>(`/threads/${id}`);
    setWire((w) => ({ ...w, [id]: t.wire }));
  }
  async function newChat(a = agent) {
    const t = await api<Thread>("/threads", { agent: a });
    setThreads((ts) => ({ ...ts, [t.id]: t }));
    setWire((w) => ({ ...w, [t.id]: [] }));
    setCurrent(t.id); setDiscovery(undefined);
    return t;
  }
  async function send(text: string) {
    setError(undefined);
    try {
      const t = thread && thread.agent === agent ? thread : await newChat();
      await api(`/threads/${t.id}/messages`, { text });
    } catch (e) { setError((e as Error).message); }
  }
  async function discover() {
    setShowWire(true);
    const r = await api<{ frames: Frame[] }>(`/discovery/${agent}`);
    setDiscovery({ agent, frames: r.frames });
  }
  function pickAgent(a: AgentId) {
    setAgent(a); setDiscovery(undefined);
    const latest = Object.values(threads).filter((t) => t.agent === a).sort((x, y) => y.createdAt - x.createdAt)[0];
    if (latest) void open(latest.id); else setCurrent(undefined);
  }

  const frames = discovery?.agent === agent ? discovery.frames : thread ? wire[thread.id] ?? [] : [];

  return (
    <div className={`app ${showWire ? "with-wire" : ""}`}>
      <aside className="sidebar">
        <div className="brand">
          <div className="eyebrow">A2A vs MCP</div>
          <h1>Protocol lab</h1>
        </div>
        <div className="eyebrow section">Agents</div>
        <div className="agents">
          {info?.agents.map((a) => (
            <button key={a.id} className={`agent-choice ${a.id} ${agent === a.id ? "active" : ""}`} onClick={() => pickAgent(a.id)}>
              <span className={`agent-badge ${a.id}`}><AgentIcon agent={a.id} /></span>
              <span className="agent-choice-text">
                <strong>{a.name}</strong>
                <small>{a.protocol}</small>
              </span>
            </button>
          ))}
        </div>
        <button className="nav-item new-chat" onClick={() => void newChat()}><MessageSquarePlus size={16} /> New chat</button>
        <div className="eyebrow section">Chats</div>
        <div className="threads">
          {list.length === 0 && <small className="muted-note">No chats with this agent yet.</small>}
          {list.map((t) => (
            <button key={t.id} className={`nav-item thread ${current === t.id && !discovery ? "active" : ""}`} onClick={() => void open(t.id)}>
              <span className={`dot ${t.busy ? "busy" : ""}`} />
              <span className="thread-title">{t.title}</span>
            </button>
          ))}
        </div>
        <div className="sidebar-footer">
          <div className="eyebrow">Model</div>
          <code className="model">{info?.model ?? "…"}</code>
        </div>
      </aside>

      <main className="chat">
        <header className="chat-header">
          <div className="chat-title">
            <span className={`agent-badge ${agent}`}><AgentIcon agent={agent} /></span>
            <div>
              <h2>{agentInfo?.name ?? "Agent"} <span className={`pill ${agent}`}>{agentInfo?.protocol}</span></h2>
              <small>{agentInfo?.via} · {agentInfo?.features.join(" · ")}</small>
            </div>
          </div>
          <div className="header-actions">
            <button className="ghost" onClick={() => void discover()} title="Show how a client discovers this agent"><Compass size={15} /> Discovery</button>
            <button className={`ghost ${showWire ? "on" : ""}`} onClick={() => setShowWire((v) => !v)} title="On the wire"><PanelRight size={15} /> Wire</button>
          </div>
        </header>

        <div className="mobile-switch">
          <div className="segmented" role="tablist" aria-label="Agent">
            {info?.agents.map((a) => (
              <button key={a.id} role="tab" aria-selected={agent === a.id} className={`${a.id} ${agent === a.id ? "active" : ""}`} onClick={() => pickAgent(a.id)}>
                <AgentIcon agent={a.id} /> {SHORT[a.id]}
              </button>
            ))}
          </div>
          <button className="ghost" onClick={() => void newChat()} title="New chat"><MessageSquarePlus size={15} /> New</button>
        </div>

        <Messages thread={thread?.agent === agent ? thread : undefined} agent={agent} onPick={(t) => void send(t)} />

        {error && <div className="chat-error">{error}</div>}
        <Composer thread={thread?.agent === agent ? thread : undefined} onSend={send} />
      </main>

      {showWire && (
        <WirePanel agent={agent} frames={frames} discovery={discovery?.agent === agent} onClose={() => setShowWire(false)} />
      )}
    </div>
  );
}

// ---------- messages ----------

function Messages({ thread, agent, onPick }: { thread?: Thread; agent: AgentId; onPick: (text: string) => void }) {
  const end = useRef<HTMLDivElement>(null);
  const last = thread?.turns.at(-1);
  useEffect(() => { end.current?.scrollIntoView({ block: "end" }); }, [thread?.turns.length, last?.text, last?.statusMessage, last?.question]);
  if (!thread || thread.turns.length === 0) {
    return (
      <div className="messages empty">
        <span className={`agent-badge big ${agent}`}><AgentIcon agent={agent} size={26} /></span>
        <h2>{orch(agent) ? `Chat with an agent that calls the research agent over ${SHORT[proto(agent)]}` : `Chat with the ${SHORT[agent]} agent`}</h2>
        <p className="muted">{orch(agent)
          ? "Your agent delegates research to the same durable research agent. The wire panel shows the calls between the two agents."
          : "Same durable agent, same model. Only the protocol between you and it changes. Watch the wire panel."}</p>
        <div className="suggestions">
          {["What can you do?", "Research durable execution for AI agents", "Look into our pricing page and confirm with me before publishing"].map((s) => (
            <button key={s} className="suggestion" onClick={() => onPick(s)}>{s}</button>
          ))}
        </div>
      </div>
    );
  }
  return (
    <div className="messages">
      {thread.turns.map((t) => t.role === "user"
        ? <div key={t.id} className="message user"><div className="message-user">{t.text}</div></div>
        : <AgentTurn key={t.id} turn={t} thread={thread} />)}
      <div ref={end} />
    </div>
  );
}

function AgentTurn({ turn, thread }: { turn: Turn; thread: Thread }) {
  const [answer, setAnswer] = useState("");
  const running = turn.phase === "running";
  const secs = ((turn.endedAt ?? Date.now()) - turn.at) / 1000;
  const reply = async (text: string) => { setAnswer(""); await api(`/threads/${thread.id}/answer`, { text }); };
  return (
    <div className="message agent">
      <span className={`agent-badge ${thread.agent}`}><AgentIcon agent={thread.agent} size={14} /></span>
      <div className="message-body">
        <div className="message-meta">
          <strong>{orch(thread.agent) ? "Orchestrator agent" : "Research agent"}</strong>
          {turn.taskId && <code title={turn.taskId}>{orch(thread.agent) ? "run" : "task"} {turn.taskId.slice(0, 8)}</code>}
          {turn.status && <span className={`state ${turn.phase}`}>{turn.status}</span>}
          {!running && turn.endedAt && <small>{secs.toFixed(1)}s</small>}
        </div>
        {running && (
          <div className="status-line"><Loader2 size={13} className="spin" /> {turn.statusMessage ?? "starting"}</div>
        )}
        {turn.text && (
          <div className={`markdown ${running ? "streaming" : ""} ${turn.phase === "failed" ? "failed" : ""}`}>
            <Markdown remarkPlugins={[remarkGfm]}>{turn.text}</Markdown>
          </div>
        )}
        {turn.phase === "waiting" && (
          <div className="question">
            <div className="eyebrow">The agent is waiting for you</div>
            <p>{turn.question}</p>
            <form onSubmit={(e) => { e.preventDefault(); if (answer.trim()) void reply(answer.trim()); }}>
              <input value={answer} onChange={(e) => setAnswer(e.target.value)} placeholder="Your answer" autoFocus />
              <button type="submit" className="primary" disabled={!answer.trim()}>Answer</button>
              <button type="button" className="ghost" onClick={() => void reply("yes")}>Yes</button>
              <button type="button" className="ghost" onClick={() => void reply("no")}>No</button>
            </form>
            <small>{orch(thread.agent)
              ? `Goes to the orchestrator, which passes it on ${thread.agent === "orch-mcp" ? "with tasks/update" : "as a message on the same taskId"}`
              : thread.agent === "mcp" ? "Sent as tasks/update with inputResponses" : "Sent as a new message on the same taskId"}. The question survives a server restart.</small>
          </div>
        )}
        {turn.widget && turn.phase === "done" && <WidgetView threadId={thread.id} widget={turn.widget} />}
        {turn.phase === "cancelled" && <div className="status-line">Cancelled.</div>}
      </div>
    </div>
  );
}

function Composer({ thread, onSend }: { thread?: Thread; onSend: (text: string) => Promise<void> }) {
  const [text, setText] = useState("");
  const busy = !!thread?.busy;
  const waiting = thread?.turns.at(-1)?.phase === "waiting";
  const submit = async () => { const t = text.trim(); if (!t || busy) return; setText(""); await onSend(t); };
  return (
    <div className="composer">
      <textarea
        value={text} rows={1} placeholder={waiting ? "Answer the question above first" : busy ? "The agent is working…" : "Message the agent"}
        onChange={(e) => setText(e.target.value)}
        onKeyDown={(e) => { if (e.key === "Enter" && !e.shiftKey) { e.preventDefault(); void submit(); } }}
      />
      {busy
        ? <button className="send stop" title="Cancel the task" onClick={() => void api(`/threads/${thread!.id}/cancel`, {})}><CircleStop size={18} /></button>
        : <button className="send" disabled={!text.trim()} onClick={() => void submit()} title="Send"><ArrowUp size={18} /></button>}
    </div>
  );
}

// ---------- wire panel ----------

function WirePanel({ agent, frames, discovery, onClose }: { agent: AgentId; frames: Frame[]; discovery: boolean; onClose: () => void }) {
  const [hideChunks, setHideChunks] = useState(true);
  const end = useRef<HTMLDivElement>(null);
  const isChunk = (f: Frame) => !!(f.body?.params?.data?.partial) || !!(f.body?.result?.artifactUpdate?.append)
    || f.label.endsWith("heartbeat");
  const shown = hideChunks ? frames.filter((f) => !isChunk(f)) : frames;
  const hidden = frames.length - shown.length;
  useEffect(() => { end.current?.scrollIntoView({ block: "end" }); }, [shown.length]);
  const t0 = frames[0]?.at ?? 0;
  const how = HOW[agent];
  return (
    <aside className="wire">
      <header className="wire-header">
        <div>
          <div className="eyebrow">{discovery ? "Discovery" : "On the wire"}</div>
          <h3><Radio size={14} /> {proto(agent) === "mcp" ? "MCP 2026-07-28" : "A2A 1.0"}{orch(agent) ? " · agent → agent" : ""} <small>{frames.length} frames</small></h3>
        </div>
        <button className="ghost icon" onClick={onClose} title="Hide"><PanelRight size={15} /></button>
      </header>
      {!discovery && (
        <details className="how" open={frames.length === 0}>
          <summary>{how.title}</summary>
          <ol>{how.steps.map((s) => <li key={s}><Markdown>{s}</Markdown></li>)}</ol>
          <p><strong>Streaming:</strong> <Markdown>{how.streaming}</Markdown></p>
        </details>
      )}
      <label className="toggle">
        <input type="checkbox" checked={hideChunks} onChange={(e) => setHideChunks(e.target.checked)} />
        Hide answer chunks and heartbeats {hidden > 0 && <small>({hidden} hidden)</small>}
      </label>
      <div className="frames">
        {shown.length === 0 && <small className="muted-note">{discovery ? "Loading…" : "Send a message to see the protocol traffic."}</small>}
        {shown.map((f, i) => <FrameRow key={i} f={f} t0={t0} />)}
        <div ref={end} />
      </div>
    </aside>
  );
}

function summarize(f: Frame): string {
  const b = f.body;
  const r = b?.result;
  if (f.dir === "out") {
    const p = b?.body?.params ?? b?.body;
    if (!p) return b?.url ?? "";
    if (p.name && p.arguments) return `${p.name} ${JSON.stringify(p.arguments)}`;
    if (p.notifications?.taskIds) return `taskIds ${p.notifications.taskIds.map((t: string) => t.slice(0, 8)).join(", ")}`;
    if (p.taskId) return `taskId ${String(p.taskId).slice(0, 8)}${p.inputResponses ? " + inputResponses" : ""}`;
    if (p.message) return `"${p.message.parts?.map((x: any) => x.text).join("") ?? ""}"${p.message.taskId ? ` → task ${p.message.taskId.slice(0, 8)}` : ""}`;
    if (p.id) return `id ${String(p.id).slice(0, 8)}`;
    if (p.name) return `${p.name}${p.cursor ? ` from ${p.cursor}` : ""}`;
    return "";
  }
  if (b?.error) return `${b.error.code} ${b.error.message}`;
  if (f.label === "notifications/tasks") {
    const t = b.params ?? {};
    return `${String(t.taskId).slice(0, 8)} ${t.status}${t.statusMessage ? ` · ${t.statusMessage}` : ""}${t.inputRequests ? " · inputRequests" : ""}${t.result ? " · result" : ""}`;
  }
  if (f.label === "notifications/subscriptions/acknowledged") return `taskIds ${(b.params?.notifications?.taskIds ?? []).map((t: string) => t.slice(0, 8)).join(", ") || "none"}`;
  if (f.label === "notifications/events/event") {
    const d = b.params?.data ?? {};
    return d.partial ? `${d.status} · partial (${d.partial.length} chars)` : `${d.status}${d.statusMessage ? ` · ${d.statusMessage}` : ""}`;
  }
  if (r?.statusUpdate) {
    const s = r.statusUpdate.status;
    return `${s?.state?.replace("TASK_STATE_", "")}${s?.message ? ` · ${s.message.parts?.map((x: any) => x.text).join("")}` : ""}`;
  }
  if (r?.artifactUpdate) {
    const a = r.artifactUpdate;
    return `${a.append ? "append" : "replace"}${a.lastChunk ? " (last)" : ""} · ${a.artifact?.parts?.map((x: any) => x.text).join("").length ?? 0} chars`;
  }
  if (r?.task) return `task ${r.task.id.slice(0, 8)} ${r.task.status?.state?.replace("TASK_STATE_", "")}`;
  if (r?.resultType === "task" || (r?.taskId && r?.status)) return `task ${String(r.taskId).slice(0, 8)} ${r.status}${r.statusMessage ? ` · ${r.statusMessage}` : ""}`;
  if (r?.tools) return r.tools.map((t: any) => t.name).join(", ");
  if (r?.skills) return r.skills.map((s: any) => s.uri).join(", ");
  if (r?.events) return `${r.events.length} event(s)${r.cursor ? ` · cursor ${r.cursor}` : ""}`;
  if (r?.capabilities) return `extensions: ${Object.keys(r.capabilities.extensions ?? {}).map((k) => k.split("/")[1]).join(", ")}`;
  if (r?.contents) return `${r.contents[0]?.uri} (${r.contents[0]?.text?.length ?? 0} chars)`;
  if (b?.name && b?.skills) return `${b.name} · skills: ${b.skills.map((s: any) => s.id).join(", ")}`;
  if (f.label.includes("active")) return `cursor ${b.params?.cursor}`;
  return "";
}

function FrameRow({ f, t0 }: { f: Frame; t0: number }) {
  const [open, setOpen] = useState(false);
  return (
    <div className={`frame ${f.dir} ${f.kind}`}>
      <button className="frame-line" onClick={() => setOpen((o) => !o)}>
        <ChevronRight size={12} className={`chev ${open ? "open" : ""}`} />
        <span className="t">+{((f.at - t0) / 1000).toFixed(2)}s</span>
        <span className="arrow">{f.dir === "out" ? "→" : "←"}</span>
        <span className="label">{f.label}</span>
        <span className="sum">{summarize(f)}</span>
      </button>
      {open && <pre>{JSON.stringify(f.body, null, 2)}</pre>}
    </div>
  );
}
