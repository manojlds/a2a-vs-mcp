// The two ways an agent's result becomes UI here.
//
// MCP Apps: the server ships an HTML View. This page is the host: it renders the View in a sandboxed iframe and talks
// to it over postMessage (JSON-RPC) through the SDK's AppBridge, proxying the View's tool calls to the MCP server.
//
// A2UI: the agent ships a description of components from a catalog the client chose. This page renders them with
// the A2UI React renderer, as native components, and sends clicks back to the agent as A2UI actions.
import { useEffect, useRef, useState } from "react";
import Markdown from "react-markdown";
import { AppBridge, PostMessageTransport } from "@modelcontextprotocol/ext-apps/app-bridge";
import { MessageProcessor } from "@a2ui/web_core";
import { basicCatalog } from "@a2ui/web_core/catalogs/basic/v1";
import { A2uiSurface, MarkdownComponentContext } from "@a2ui/react";

export type Widget =
  | { kind: "mcp-app"; uri: string; html: string; toolInput: Record<string, unknown>; toolResult: any }
  | { kind: "a2ui"; messages: any[] };

const post = (path: string, body: unknown) => fetch(`/api${path}`, {
  method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body),
}).then((r) => r.json());

const label = (m: any) => m?.method ?? (m?.error ? "error" : "response");

export function WidgetView({ threadId, widget }: { threadId: string; widget: Widget }) {
  return widget.kind === "mcp-app"
    ? <McpAppWidget threadId={threadId} widget={widget} />
    : <A2uiWidget threadId={threadId} widget={widget} />;
}

function McpAppWidget({ threadId, widget }: { threadId: string; widget: Extract<Widget, { kind: "mcp-app" }> }) {
  const ref = useRef<HTMLIFrameElement>(null);
  const [height, setHeight] = useState(140);
  const html = widget.html;

  useEffect(() => {
    const iframe = ref.current!;
    const win = iframe.contentWindow!;
    // Record the host <-> View frames with the thread's wire, so the panel shows this hop too.
    const wire = (dir: "in" | "out", m: any) => void post(`/threads/${threadId}/wire`, {
      dir, kind: m?.method ? (m.id !== undefined ? "request" : "notification") : m?.error ? "error" : "response",
      label: `View ${dir === "in" ? "→ host" : "← host"}: ${label(m)}`, body: m,
    });
    const onWindowMessage = (e: MessageEvent) => { if (e.source === win && e.data?.jsonrpc === "2.0") wire("in", e.data); };
    window.addEventListener("message", onWindowMessage);

    const transport = new PostMessageTransport(win, win);
    const send = transport.send.bind(transport);
    transport.send = async (m: any, o?: any) => { wire("out", m); return send(m, o); };

    const bridge = new AppBridge(null, { name: "protocol-lab", version: "0.1.0" },
      { serverTools: {}, message: { text: {} }, openLinks: {} });
    bridge.oninitialized = () => {
      void bridge.sendToolInput({ arguments: widget.toolInput });
      void bridge.sendToolResult(widget.toolResult);
    };
    bridge.onsizechange = ({ height: h }) => { if (h) setHeight(Math.min(Math.max(h, 60), 900)); };
    // ui/message: the View asks the host to send a chat message as the user.
    bridge.onmessage = async (params) => {
      const text = params.content.map((c: any) => c.text ?? "").join("").trim();
      if (text) await post(`/threads/${threadId}/messages`, { text });
      return {};
    };
    // tools/call from the View: the host decides, then calls the MCP server for it.
    bridge.oncalltool = async (params) => post(`/threads/${threadId}/app-tool`, params);

    let cancelled = false;
    // Listen first, then load the View: its ui/initialize is sent as soon as its script runs.
    void bridge.connect(transport).then(() => { if (!cancelled) iframe.srcdoc = html; });
    return () => { cancelled = true; window.removeEventListener("message", onWindowMessage); void bridge.close(); };
  }, [threadId, html]); // eslint-disable-line react-hooks/exhaustive-deps

  return (
    <div className="widget mcp-app">
      <div className="widget-label">MCP App · <code>{widget.uri}</code> · sandboxed iframe</div>
      <iframe ref={ref} sandbox="allow-scripts" title="MCP App View" style={{ height }} />
    </div>
  );
}

const ChatMarkdown = ({ markdown }: { markdown: string }) => <Markdown>{markdown}</Markdown>;

function A2uiWidget({ threadId, widget }: { threadId: string; widget: Extract<Widget, { kind: "a2ui" }> }) {
  const [processor] = useState(() => {
    // A click resolves the action's context and lands here; it goes to the agent as the next A2A message.
    const p = new MessageProcessor([basicCatalog], async (action) => {
      await post(`/threads/${threadId}/a2ui-action`, { action });
    });
    p.processMessages(widget.messages);
    return p;
  });
  const surfaces = Array.from(processor.model.surfacesMap.values());
  return (
    <div className="widget a2ui a2ui-light">
      <div className="widget-label">A2UI 1.0 · basic catalog · native components</div>
      <MarkdownComponentContext.Provider value={ChatMarkdown}>
        {/* `as any`: web_core and react resolve different zod versions in their types; same objects at runtime */}
        {surfaces.map((s) => <A2uiSurface key={s.id} surface={s as any} />)}
      </MarkdownComponentContext.Provider>
    </div>
  );
}
