import { X } from "lucide-react";

const SHORTCUTS = [
  { keys: ["⌘K", "Ctrl+K"], desc: "Open command palette" },
  { keys: ["Enter"], desc: "Send message (or guide active reply)" },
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
        className="absolute inset-0"
        style={{ backgroundColor: "var(--backdrop)" }}
      />
      <div
        className="relative z-10 w-full max-w-md overflow-hidden rounded-[28px] border"
        style={{
          backgroundColor: "var(--bg-elevated)",
          borderColor: "var(--border-hairline)",
          boxShadow: "var(--shadow-float)",
        }}
      >
        <div
          className="flex items-center justify-between border-b px-5 py-4"
          style={{ borderColor: "var(--border-hairline)" }}
        >
          <h2 className="font-display m-0 text-[18px] font-semibold">Keyboard shortcuts</h2>
          <button
            type="button"
            onClick={onClose}
            aria-label="Close"
            className="inline-flex h-8 w-8 items-center justify-center rounded-xl hover:bg-[var(--bg-hover)]"
            style={{ color: "var(--text-secondary)" }}
          >
            <X className="h-4 w-4" />
          </button>
        </div>
        <ul className="m-0 list-none divide-y p-0" style={{ borderColor: "var(--border-hairline)" }}>
          {SHORTCUTS.map((row) => (
            <li
              key={row.desc}
              className="flex items-center justify-between gap-4 px-5 py-3 text-[13.5px]"
              style={{ borderColor: "var(--border-hairline)" }}
            >
              <span style={{ color: "var(--text-secondary)" }}>{row.desc}</span>
              <div className="flex shrink-0 items-center gap-1.5">
                {row.keys.map((k) => (
                  <kbd
                    key={k}
                    className="rounded-lg border px-2 py-0.5 text-[12px] font-bold"
                    style={{
                      backgroundColor: "var(--pastel-lavender)",
                      borderColor: "var(--pastel-lavender-border)",
                      color: "var(--pastel-lavender-ink)",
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
