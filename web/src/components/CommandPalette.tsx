import { useEffect, useMemo, useRef, useState } from "react";
import { CornerDownLeft, Search } from "lucide-react";

export interface PaletteItem {
  id: string;
  group: "Actions" | "Teammates" | "Group Chats" | "Routines";
  label: string;
  hint?: string;
  shortcut?: string;
  onSelect: () => void;
}

interface CommandPaletteProps {
  open: boolean;
  items: PaletteItem[];
  onClose: () => void;
}

const GROUP_TONES: Record<PaletteItem["group"], { bg: string; ink: string }> = {
  Actions: { bg: "var(--pastel-lavender)", ink: "var(--pastel-lavender-ink)" },
  Teammates: { bg: "var(--pastel-sky)", ink: "var(--pastel-sky-ink)" },
  "Group Chats": { bg: "var(--pastel-coral)", ink: "var(--pastel-coral-ink)" },
  Routines: { bg: "var(--pastel-butter)", ink: "var(--pastel-butter-ink)" },
};

export function CommandPalette({ open, items, onClose }: CommandPaletteProps) {
  const [query, setQuery] = useState("");
  const [selectedIndex, setSelectedIndex] = useState(0);
  const inputRef = useRef<HTMLInputElement | null>(null);
  const listRef = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    if (!open) return;
    setQuery("");
    setSelectedIndex(0);
    requestAnimationFrame(() => inputRef.current?.focus());
  }, [open]);

  const filtered = useMemo(() => {
    const q = query.trim().toLowerCase();
    if (!q) return items;
    return items.filter(
      (item) =>
        item.label.toLowerCase().includes(q) ||
        item.hint?.toLowerCase().includes(q) ||
        item.group.toLowerCase().includes(q),
    );
  }, [items, query]);

  useEffect(() => {
    setSelectedIndex(0);
  }, [query]);

  useEffect(() => {
    if (!open) return;
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") {
        e.preventDefault();
        onClose();
      } else if (e.key === "ArrowDown") {
        e.preventDefault();
        setSelectedIndex((i) => (filtered.length ? (i + 1) % filtered.length : 0));
      } else if (e.key === "ArrowUp") {
        e.preventDefault();
        setSelectedIndex((i) =>
          filtered.length ? (i - 1 + filtered.length) % filtered.length : 0,
        );
      } else if (e.key === "Enter" && filtered[selectedIndex]) {
        e.preventDefault();
        filtered[selectedIndex].onSelect();
        onClose();
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [open, filtered, selectedIndex, onClose]);

  useEffect(() => {
    const active = listRef.current?.querySelector<HTMLElement>('[aria-selected="true"]');
    active?.scrollIntoView({ block: "nearest" });
  }, [selectedIndex]);

  if (!open) return null;

  const groups: PaletteItem["group"][] = ["Actions", "Teammates", "Group Chats", "Routines"];

  return (
    <div
      className="fixed inset-0 z-50 flex items-start justify-center px-4 pt-[12vh]"
      role="dialog"
      aria-modal="true"
      aria-label="Command palette"
    >
      <button
        type="button"
        aria-label="Close command palette"
        onClick={onClose}
        className="absolute inset-0"
        style={{ backgroundColor: "var(--backdrop)" }}
      />
      <div
        className="relative z-10 w-full max-w-lg overflow-hidden rounded-[28px] border"
        style={{
          backgroundColor: "var(--bg-elevated)",
          borderColor: "var(--border-hairline)",
          boxShadow: "var(--shadow-float)",
        }}
      >
        <div
          className="flex items-center gap-3 border-b px-4 py-3.5"
          style={{ borderColor: "var(--border-hairline)" }}
        >
          <Search className="h-4.5 w-4.5 shrink-0" style={{ color: "var(--text-muted)" }} />
          <input
            ref={inputRef}
            type="text"
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            placeholder="Jump to a teammate, group, or action…"
            className="w-full border-0 bg-transparent text-[15px] outline-none"
            style={{ color: "var(--text-primary)" }}
          />
          <kbd
            className="rounded-lg border px-2 py-0.5 text-[12px] font-bold"
            style={{
              backgroundColor: "var(--bg-surface)",
              borderColor: "var(--border-strong)",
              color: "var(--text-secondary)",
            }}
          >
            esc
          </kbd>
        </div>

        <div ref={listRef} className="max-h-80 overflow-y-auto p-2" role="listbox">
          {filtered.length === 0 ? (
            <div className="px-4 py-8 text-center text-[14px]" style={{ color: "var(--text-muted)" }}>
              Nothing matches &ldquo;{query}&rdquo;
            </div>
          ) : (
            groups.map((group) => {
              const groupItems = filtered.filter((item) => item.group === group);
              if (groupItems.length === 0) return null;
              const tone = GROUP_TONES[group];
              return (
                <div key={group} className="mb-2">
                  <div className="px-2.5 py-1">
                    <span
                      className="inline-block rounded-full px-2.5 py-0.5 text-[12px] font-bold"
                      style={{ backgroundColor: tone.bg, color: tone.ink }}
                    >
                      {group}
                    </span>
                  </div>
                  {groupItems.map((item) => {
                    const flatIdx = filtered.indexOf(item);
                    const selected = flatIdx === selectedIndex;
                    return (
                      <button
                        key={item.id}
                        type="button"
                        role="option"
                        aria-selected={selected}
                        onMouseEnter={() => setSelectedIndex(flatIdx)}
                        onClick={() => {
                          item.onSelect();
                          onClose();
                        }}
                        className="flex w-full items-center gap-2.5 rounded-2xl px-3 py-2 text-left text-[14px] font-semibold transition-colors"
                        style={{
                          backgroundColor: selected ? "var(--bg-active)" : "transparent",
                          color: "var(--text-primary)",
                        }}
                      >
                        <span className="min-w-0 flex-1 truncate">{item.label}</span>
                        {item.hint && (
                          <span className="truncate text-[12px] font-medium" style={{ color: "var(--text-muted)" }}>
                            {item.hint}
                          </span>
                        )}
                        {item.shortcut && (
                          <kbd
                            className="rounded-lg border px-1.5 py-0.5 text-[12px] font-bold"
                            style={{
                              backgroundColor: "var(--bg-surface)",
                              borderColor: "var(--border-strong)",
                              color: "var(--text-secondary)",
                            }}
                          >
                            {item.shortcut}
                          </kbd>
                        )}
                        {selected && (
                          <CornerDownLeft className="h-4 w-4 shrink-0" style={{ color: "var(--accent-text)" }} />
                        )}
                      </button>
                    );
                  })}
                </div>
              );
            })
          )}
        </div>
      </div>
    </div>
  );
}
