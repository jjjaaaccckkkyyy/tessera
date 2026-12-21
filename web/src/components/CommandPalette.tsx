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
        className="absolute inset-0 bg-black/60"
      />
      <div
        className="relative z-10 w-full max-w-lg overflow-hidden rounded-xl border"
        style={{
          backgroundColor: "var(--bg-surface)",
          borderColor: "var(--border-strong)",
        }}
      >
        <div
          className="flex items-center gap-2.5 border-b px-3.5 py-2.5"
          style={{ borderColor: "var(--border-hairline)" }}
        >
          <Search className="h-4 w-4 shrink-0" style={{ color: "var(--text-muted)" }} />
          <input
            ref={inputRef}
            type="text"
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            placeholder="Type a command or search…"
            className="w-full border-0 bg-transparent text-[13.5px] outline-none"
            style={{ color: "var(--text-primary)" }}
          />
          <kbd
            className="rounded border px-1.5 py-0.5 font-mono text-[10px]"
            style={{
              borderColor: "var(--border-hairline)",
              color: "var(--text-muted)",
            }}
          >
            esc
          </kbd>
        </div>

        <div ref={listRef} className="max-h-80 overflow-y-auto py-1.5" role="listbox">
          {filtered.length === 0 ? (
            <div className="px-4 py-8 text-center text-[12.5px]" style={{ color: "var(--text-muted)" }}>
              No commands match &ldquo;{query}&rdquo;
            </div>
          ) : (
            groups.map((group) => {
              const groupItems = filtered.filter((item) => item.group === group);
              if (groupItems.length === 0) return null;
              return (
                <div key={group} className="mb-1">
                  <div
                    className="px-3.5 py-1 text-[10.5px] font-medium tracking-wider uppercase"
                    style={{ color: "var(--text-muted)" }}
                  >
                    {group}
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
                        className="flex w-full items-center gap-2.5 px-3.5 py-2 text-left text-[13px] transition-colors"
                        style={{
                          backgroundColor: selected ? "var(--bg-hover)" : "transparent",
                          color: "var(--text-primary)",
                        }}
                      >
                        <span className="min-w-0 flex-1 truncate">{item.label}</span>
                        {item.hint && (
                          <span
                            className="truncate font-mono text-[11px]"
                            style={{ color: "var(--text-muted)" }}
                          >
                            {item.hint}
                          </span>
                        )}
                        {item.shortcut && (
                          <kbd
                            className="rounded border px-1.5 py-0 font-mono text-[10px]"
                            style={{
                              borderColor: "var(--border-hairline)",
                              color: "var(--text-muted)",
                            }}
                          >
                            {item.shortcut}
                          </kbd>
                        )}
                        {selected && (
                          <CornerDownLeft className="h-3.5 w-3.5 shrink-0" style={{ color: "var(--text-muted)" }} />
                        )}
                      </button>
                    );
                  })}
                </div>
              );
            })
          )}
        </div>

        <div
          className="flex items-center justify-between border-t px-3.5 py-2 font-mono text-[10.5px]"
          style={{
            borderColor: "var(--border-hairline)",
            color: "var(--text-muted)",
          }}
        >
          <span>↑↓ navigate · ⏎ select · esc close</span>
          <span>{filtered.length} results</span>
        </div>
      </div>
    </div>
  );
}
