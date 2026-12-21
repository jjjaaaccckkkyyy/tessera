export function formatTime(ms: number | null | undefined): string {
  if (!ms) return "";
  const date = new Date(ms);
  return date.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", hour12: false });
}

export function formatRelativeTime(ms: number | null | undefined): string {
  if (!ms) return "—";
  const diffSecs = Math.round((ms - Date.now()) / 1000);
  const abs = Math.abs(diffSecs);
  if (abs < 10) return diffSecs >= 0 ? "now" : "just now";
  if (abs < 60) return diffSecs >= 0 ? `in ${abs}s` : `${abs}s ago`;
  const mins = Math.round(abs / 60);
  if (mins < 60) return diffSecs >= 0 ? `in ${mins}m` : `${mins}m ago`;
  const hours = Math.round(mins / 60);
  if (hours < 24) return diffSecs >= 0 ? `in ${hours}h` : `${hours}h ago`;
  const days = Math.round(hours / 24);
  return diffSecs >= 0 ? `in ${days}d` : `${days}d ago`;
}

export function formatInterval(secs: number): string {
  if (secs < 60) return `${secs}s`;
  if (secs < 3600) return `${Math.round(secs / 60)}m`;
  if (secs < 86400) return `${Math.round((secs / 3600) * 10) / 10}h`;
  return `${Math.round((secs / 86400) * 10) / 10}d`;
}

export function shortId(id: string | null | undefined, len = 10): string {
  if (!id) return "—";
  return id.length <= len ? id : `${id.slice(0, len)}…`;
}

export function botInitials(name: string): string {
  const parts = name.trim().split(/\s+/).filter(Boolean);
  if (parts.length === 0) return "B";
  if (parts.length === 1) return parts[0].slice(0, 2).toUpperCase();
  return (parts[0][0] + parts[1][0]).toUpperCase();
}

export interface ActiveMention {
  start: number;
  end: number;
  query: string;
}

/** Detect an active `@query` mention token directly before the textarea caret. */
export function findActiveMention(text: string, caret: number): ActiveMention | null {
  const before = text.slice(0, caret);
  const match = /(^|[\s([{"'])@([a-zA-Z0-9_-]*)$/.exec(before);
  if (!match) return null;
  const query = match[2];
  const start = caret - query.length - 1;
  return { start, end: caret, query: query.toLowerCase() };
}

export function safeThemeGet(): "dark" | "light" {
  try {
    const val = window.localStorage.getItem("tessera_theme");
    return val === "light" ? "light" : "dark";
  } catch {
    return "dark";
  }
}

export function safeThemeSet(theme: "dark" | "light"): void {
  try {
    window.localStorage.setItem("tessera_theme", theme);
  } catch {
    // ignore storage errors
  }
}

export const BOT_COLOR_SWATCHES = [
  "#6366f1",
  "#10b981",
  "#f59e0b",
  "#ec4899",
  "#0ea5e9",
  "#8b5cf6",
  "#f97316",
  "#14b8a6",
];
