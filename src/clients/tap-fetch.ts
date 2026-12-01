// Records every A2A HTTP exchange as wire frames: requests, JSON responses, and each SSE event of a stream.
import type { Tap } from "./mcp-client.ts";

export function tapFetch(tap: Tap): typeof fetch {
  return async (input, init) => {
    const url = String(input instanceof Request ? input.url : input);
    let body: unknown = undefined;
    try { body = init?.body ? JSON.parse(String(init.body)) : undefined; } catch { body = init?.body; }
    const label = (body as any)?.method ?? `${init?.method ?? "GET"} ${new URL(url).pathname}`;
    const headers = init?.headers instanceof Headers ? Object.fromEntries(init.headers.entries()) : init?.headers;
    tap({ at: Date.now(), dir: "out", kind: "request", label, body: { url, headers, body } });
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
