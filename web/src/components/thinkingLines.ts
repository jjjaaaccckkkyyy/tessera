import type { ThreadBubble } from "../stream/reducer";

export type ThinkingLineKind = "plan" | "search" | "fetch" | "tool";

export interface ThinkingLine {
  id: string;
  kind: ThinkingLineKind;
  label: string;
}

export const PLAN_TICKER_INTERVAL_MS = 2800;

export function clampTickerIndex(index: number, total: number): number {
  if (total <= 0) return 0;
  if (index < 0) return 0;
  if (index >= total) return total - 1;
  return index;
}

export function nextTickerIndex(index: number, total: number): number {
  if (total <= 1) return 0;
  return (clampTickerIndex(index, total) + 1) % total;
}

export function humanizeToolName(name: string): string {
  const cleaned = name.replace(/[_-]+/g, " ").trim();
  if (!cleaned) return "Tool";
  return cleaned.charAt(0).toUpperCase() + cleaned.slice(1);
}

function normalizeKey(label: string): string {
  return label.trim().toLowerCase().replace(/\s+/g, " ");
}

/**
 * Projects a bubble's ephemeral pre-output plan lines into ticker items.
 */
export function deriveTickerLines(
  bubble: Pick<ThreadBubble, "key" | "planLines">,
): ThinkingLine[] {
  const lines: ThinkingLine[] = [];
  const seen = new Set<string>();

  for (let i = 0; i < bubble.planLines.length; i += 1) {
    const trimmed = bubble.planLines[i].trim();
    if (!trimmed) continue;
    const key = normalizeKey(trimmed);
    if (seen.has(key)) continue;
    seen.add(key);
    const kind: ThinkingLineKind = trimmed.toLowerCase().startsWith("searching the web:")
      ? "search"
      : "plan";
    lines.push({
      id: `${bubble.key}-plan-${i}`,
      kind,
      label: trimmed,
    });
  }

  return lines;
}

/**
 * Projects a bubble's substantive tool progress into collapsible detail rows.
 */
export function deriveToolLines(
  bubble: Pick<ThreadBubble, "key" | "tools">,
): ThinkingLine[] {
  const lines: ThinkingLine[] = [];
  const seen = new Set<string>();

  const pushUnique = (line: ThinkingLine) => {
    const trimmed = line.label.trim();
    if (!trimmed) return;
    const key = normalizeKey(trimmed);
    if (seen.has(key)) return;
    seen.add(key);
    lines.push({ ...line, label: trimmed });
  };

  for (const tool of bubble.tools) {
    if (tool.status === "blocked") continue;
    const detail = tool.detail?.trim() || "";
    const id = `${bubble.key}-tool-${tool.seq}`;

    if (tool.name === "web_search") {
      pushUnique({
        id,
        kind: "search",
        label: detail ? `Searching the web: ${detail}` : "Searching the web",
      });
      continue;
    }

    if (tool.name === "web_fetch") {
      pushUnique({
        id,
        kind: "fetch",
        label: detail || "Reading page",
      });
      continue;
    }

    pushUnique({
      id,
      kind: "tool",
      label: detail ? `${humanizeToolName(tool.name)}: ${detail}` : humanizeToolName(tool.name),
    });
  }

  return lines;
}
