// A2UI 1.0 over A2A: the agent describes the report as a tree of components from the client's own catalog, and the
// client renders it with native widgets. No HTML or script crosses the wire, only JSON the client validates.
//
// Extension spec: https://a2ui.org/specification/v1.0-a2ui-extension-specification/
//   - the Agent Card lists the extension URI, with the catalogs the agent can generate;
//   - a client opts in per message with metadata.a2uiRendererCapabilities["1.0"];
//   - A2UI messages ride in a DataPart whose metadata.mimeType is application/a2ui+json, and `data` is a list.
import type { Report } from "./agent.ts";

export const A2UI_EXTENSION = "https://a2ui.org/a2a-extension/a2ui/v1.0";
export const A2UI_MIME = "application/a2ui+json";
export const BASIC_CATALOG = "https://a2ui.org/specification/v1_0/catalogs/basic/catalog.json";

/** Did the client offer an A2UI 1.0 renderer on this message? Without it, the agent must not send A2UI. */
export function wantsA2ui(metadata: unknown): boolean {
  const caps = (metadata as any)?.a2uiRendererCapabilities?.["1.0"];
  return Array.isArray(caps?.supportedCatalogIds) && caps.supportedCatalogIds.includes(BASIC_CATALOG);
}

/** The agent-to-renderer messages for one report: create a surface, describe its components, fill its data. */
export function reportSurface(surfaceId: string, report: Report) {
  const findingIds = report.findings.map((_, i) => `finding_${i}`);
  const stepIds = report.nextSteps.map((_, i) => `step_${i}`);
  const components: Record<string, unknown>[] = [
    { id: "root", component: "Card", child: "body" },
    { id: "body", component: "Column", children: ["kicker", "title", "findings", "divider", "steps"] },
    { id: "kicker", component: "Text", variant: "caption", text: "A2UI · research report" },
    { id: "title", component: "Text", text: { "@path": "/title" } },
    { id: "findings", component: "List", children: findingIds },
    ...report.findings.map((_, i) => ({ id: findingIds[i], component: "Text", text: { "@path": `/findings/${i}` } })),
    { id: "divider", component: "Divider" },
    { id: "steps", component: "Row", children: stepIds },
    ...report.nextSteps.flatMap((step, i) => [
      {
        id: stepIds[i], component: "Button", child: `${stepIds[i]}_label`, variant: i === 0 ? "primary" : "default",
        // A user action goes back to the agent as an A2A message; userMessage is what the chat shows for it.
        action: { event: { name: "next_step", context: { prompt: step }, userMessage: step } },
      },
      { id: `${stepIds[i]}_label`, component: "Text", text: step },
    ]),
  ];
  return [
    { version: "1.0", createSurface: { surfaceId, catalogId: BASIC_CATALOG } },
    { version: "1.0", updateComponents: { surfaceId, components } },
    {
      version: "1.0",
      updateDataModel: {
        surfaceId, path: "/",
        value: { title: `**${report.title}**`, findings: report.findings.map((f) => `• ${f}`) },
      },
    },
  ];
}

/** The user's action, if this A2A message carries one: the text to run as the next turn. */
export function actionText(parts: readonly any[]): string | undefined {
  for (const p of parts) {
    if (p.content?.$case !== "data" || (p.metadata as any)?.mimeType !== A2UI_MIME) continue;
    const list = Array.isArray(p.content.value) ? p.content.value : [p.content.value];
    for (const m of list) {
      const a = m?.action;
      if (a) return String(a.userMessage ?? a.context?.prompt ?? a.name);
    }
  }
  return undefined;
}
