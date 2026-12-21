import { X } from "lucide-react";

const SHORTCUTS = [
  { keys: ["⌘K", "Ctrl+K"], desc: "Open command palette" },
  { keys: ["Enter"], desc: "Send message (or steer active turn)" },
  { keys: ["Shift+Enter"], desc: "Insert newline in composer" },
  { keys: ["@"], desc: "Open teammate mention picker" },
  { keys: ["↑ / ↓ / Tab"], desc: "Navigate and accept @mention" },
  { keys: ["⌘."], desc: "Toggle Activity drawer" },
  { keys: ["?"], desc: "Show keyboard shortcuts" },
  { keys: ["Esc"], desc: "Close active modal, palette, or drawer" },
];

export function ShortcutsModal({ open, onClose }: { open: boolean; onClose: () => void }) {
  if (!open) return null;

  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center px-4"
      role="dialog"
      aria-modal="true"
      aria-label="Keyboard shortcuts"
    >
      <button
        type="button"
        aria-label="Close shortcuts"
        onClick={onClose}
        className="absolute inset-0 bg-black/60"
      />
      <div
        className="relative z-10 w-full max-w-md overflow-hidden rounded-xl border"
        style={{
          backgroundColor: "var(--bg-surface)",
          borderColor: "var(--border-strong)",
        }}
      >
        <div
          className="flex items-center justify-between border-b px-4 py-3"
          style={{ borderColor: "var(--border-hairline)" }}
        >
          <h2 className="m-0 text-[14px] font-semibold">Keyboard Shortcuts</h2>
          <button
            type="button"
            onClick={onClose}
            aria-label="Close"
            className="inline-flex h-7 w-7 items-center justify-center rounded-md hover:bg-[var(--bg-hover)]"
            style={{ color: "var(--text-secondary)" }}
          >
            <X className="h-4 w-4" />
          </button>
        </div>
        <ul className="m-0 divide-y list-none p-0" style={{ borderColor: "var(--border-hairline)" }}>
          {SHORTCUTS.map((row) => (
            <li
              key={row.desc}
              className="flex items-center justify-between gap-4 px-4 py-2.5 text-[13px]"
              style={{ borderColor: "var(--border-hairline)" }}
            >
              <span style={{ color: "var(--text-secondary)" }}>{row.desc}</span>
              <div className="flex shrink-0 items-center gap-1">
                {row.keys.map((k) => (
                  <kbd
                    key={k}
                    className="rounded border px-1.5 py-0.5 font-mono text-[11px]"
                    style={{
                      backgroundColor: "var(--bg-elevated)",
                      borderColor: "var(--border-strong)",
                      color: "var(--text-primary)",
                    }}
                  >
                    {k}
                  </kbd>
                ))}
              </div>
            </li>
          ))}
        </ul>
      </div>
    </div>
  );
}
