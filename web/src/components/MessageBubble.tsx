import { useEffect, useState, type ReactNode } from "react";
import {
  AlertTriangle,
  Brain,
  Check,
  ChevronDown,
  ChevronRight,
  Copy,
  Globe,
  ListChecks,
  Search,
  Wrench,
} from "lucide-react";
import type { ThreadBubble } from "../stream/reducer";
import type { AgentRecord } from "../types/api";
import { formatTime } from "../utils/format";
import { AgentAvatar } from "./AgentAvatar";
import {
  PLAN_TICKER_INTERVAL_MS,
  clampTickerIndex,
  deriveTickerLines,
  deriveToolLines,
  nextTickerIndex,
  type ThinkingLine,
  type ThinkingLineKind,
} from "./thinkingLines";

function CodeBlock({ language, code }: { language: string; code: string }) {
  const [copied, setCopied] = useState(false);

  const handleCopy = async () => {
    try {
      await navigator.clipboard.writeText(code);
      setCopied(true);
      setTimeout(() => setCopied(false), 1600);
    } catch {
      // clipboard unavailable
    }
  };

  return (
    <div
      className="my-3 overflow-hidden rounded-2xl border"
      style={{ borderColor: "var(--border-hairline)", backgroundColor: "var(--bg-code)" }}
    >
      <div
        className="flex items-center justify-between border-b px-3.5 py-2"
        style={{ borderColor: "var(--border-hairline)" }}
      >
        <span className="font-mono text-[12px] font-medium" style={{ color: "var(--text-secondary)" }}>
          {language || "code"}
        </span>
        <button
          type="button"
          onClick={() => void handleCopy()}
          className="inline-flex min-h-[44px] items-center gap-1.5 rounded-full px-3.5 py-2 text-[12px] font-bold transition-colors sm:min-h-[28px] sm:px-2.5 sm:py-0.5"
          style={{
            backgroundColor: copied ? "var(--pastel-mint)" : "var(--bg-elevated)",
            color: copied ? "var(--pastel-mint-ink)" : "var(--text-secondary)",
          }}
          aria-label="Copy code block"
        >
          {copied ? <Check className="h-3.5 w-3.5" /> : <Copy className="h-3.5 w-3.5" />}
          {copied ? "Copied" : "Copy"}
        </button>
      </div>
      <pre className="m-0 overflow-x-auto px-4 py-3 font-mono text-[13px] leading-relaxed">
        <code>{code}</code>
      </pre>
    </div>
  );
}

function renderInline(text: string, keyPrefix: string): ReactNode[] {
  const out: ReactNode[] = [];
  const tokenRe =
    /(`[^`\n]+`|\*\*[^*\n]+\*\*|\*[^*\n]+\*|\[[^\]]+\]\((https?:\/\/[^)\s]+)\)|(^|[\s([{"'])(@[a-zA-Z0-9][a-zA-Z0-9_-]*))/g;
  let lastIndex = 0;
  let match: RegExpExecArray | null;
  let idx = 0;

  while ((match = tokenRe.exec(text)) !== null) {
    if (match.index > lastIndex) {
      out.push(text.slice(lastIndex, match.index));
    }
    const token = match[0];
    const key = `${keyPrefix}-${idx++}`;

    if (token.startsWith("`") && token.endsWith("`")) {
      out.push(
        <code
          key={key}
          className="rounded-lg border px-1.5 py-0.5 font-mono text-[13px]"
          style={{
            backgroundColor: "var(--bg-surface)",
            borderColor: "var(--border-hairline)",
            color: "var(--text-primary)",
          }}
        >
          {token.slice(1, -1)}
        </code>,
      );
    } else if (token.startsWith("**") && token.endsWith("**")) {
      out.push(
        <strong key={key} className="font-bold">
          {token.slice(2, -2)}
        </strong>,
      );
    } else if (token.startsWith("*") && token.endsWith("*")) {
      out.push(<em key={key}>{token.slice(1, -1)}</em>);
    } else if (token.startsWith("[") && match[2]) {
      const labelEnd = token.indexOf("]");
      const label = token.slice(1, labelEnd);
      const href = match[2];
      out.push(
        <a key={key} href={href} target="_blank" rel="noopener noreferrer">
          {label}
        </a>,
      );
    } else if (match[4]) {
      const lead = match[3] || "";
      const mention = match[4];
      if (lead) out.push(lead);
      out.push(
        <span
          key={key}
          className="rounded-lg px-1.5 py-0.5 text-[13.5px] font-bold"
          style={{ backgroundColor: "var(--pastel-lavender)", color: "var(--pastel-lavender-ink)" }}
        >
          {mention}
        </span>,
      );
    } else {
      out.push(token);
    }
    lastIndex = match.index + token.length;
  }

  if (lastIndex < text.length) {
    out.push(text.slice(lastIndex));
  }
  return out;
}

function renderThinkingIcon(kind: ThinkingLineKind) {
  switch (kind) {
    case "search":
      return (
        <Search
          className="h-3.5 w-3.5 shrink-0"
          style={{ color: "var(--pastel-sky-ink)" }}
        />
      );
    case "fetch":
      return (
        <Globe
          className="h-3.5 w-3.5 shrink-0"
          style={{ color: "var(--pastel-mint-ink)" }}
        />
      );
    case "plan":
      return (
        <ListChecks
          className="h-3.5 w-3.5 shrink-0"
          style={{ color: "var(--pastel-butter-ink)" }}
        />
      );
    case "tool":
      return (
        <Wrench
          className="h-3.5 w-3.5 shrink-0"
          style={{ color: "var(--pastel-mint-ink)" }}
        />
      );
  }
}

function thinkingBadgeStyle(kind: ThinkingLineKind) {
  switch (kind) {
    case "search":
      return {
        backgroundColor: "var(--pastel-sky)",
        borderColor: "var(--pastel-sky-border)",
      };
    case "plan":
      return {
        backgroundColor: "var(--pastel-butter)",
        borderColor: "var(--pastel-butter-border)",
      };
    case "fetch":
    case "tool":
      return {
        backgroundColor: "var(--pastel-mint)",
        borderColor: "var(--pastel-mint-border)",
      };
  }
}

function PlanTicker({ lines }: { lines: ThinkingLine[] }) {
  const [cursor, setCursor] = useState<{ count: number; index: number }>(() => ({
    count: lines.length,
    index: Math.max(0, lines.length - 1),
  }));

  const activeIndex =
    cursor.count === lines.length
      ? clampTickerIndex(cursor.index, lines.length)
      : lines.length - 1;
  const activeLine = lines[activeIndex];

  useEffect(() => {
    setCursor({ count: lines.length, index: Math.max(0, lines.length - 1) });
    if (lines.length <= 1) return;
    if (window.matchMedia?.("(prefers-reduced-motion: reduce)").matches) return;

    const timer = window.setInterval(() => {
      setCursor((prev) => ({
        count: lines.length,
        index: nextTickerIndex(prev.count === lines.length ? prev.index : lines.length - 1, lines.length),
      }));
    }, PLAN_TICKER_INTERVAL_MS);

    return () => window.clearInterval(timer);
  }, [lines.length]);

  if (!activeLine) return null;

  return (
    <div
      data-testid="plan-ticker"
      role="status"
      aria-live="polite"
      className="flex items-center gap-2 px-1 py-0.5 text-[13px]"
    >
      <span
        className="inline-flex h-5 w-5 shrink-0 items-center justify-center rounded-full border"
        style={thinkingBadgeStyle(activeLine.kind)}
      >
        {renderThinkingIcon(activeLine.kind)}
      </span>
      <div
        key={activeLine.id}
        className="plan-ticker-line flex min-w-0 flex-1 items-center"
      >
        <span
          className="truncate font-semibold"
          style={{ color: "var(--text-secondary)" }}
          title={activeLine.label}
        >
          {activeLine.label}
        </span>
        <span className="streaming-dots" aria-label="Generating">
          <span />
          <span />
          <span />
        </span>
      </div>
      {lines.length > 1 && (
        <span
          className="shrink-0 text-[12px] font-medium tabular-nums"
          style={{ color: "var(--text-muted)" }}
        >
          {activeIndex + 1}/{lines.length}
        </span>
      )}
    </div>
  );
}

function SafeMarkdown({ text, streaming = false }: { text: string; streaming?: boolean }) {
  const blocks: ReactNode[] = [];
  const fenceRe = /```([a-zA-Z0-9_-]*)\n([\s\S]*?)```/g;
  let last = 0;
  let match: RegExpExecArray | null;
  let bIdx = 0;

  const pushProse = (segment: string) => {
    const lines = segment.split(/\r?\n/);
    let i = 0;
    while (i < lines.length) {
      const line = lines[i];
      if (!line.trim()) {
        i += 1;
        continue;
      }

      const heading = /^(#{1,3})\s+(.*)$/.exec(line);
      if (heading) {
        const level = heading[1].length;
        const content = renderInline(heading[2], `h-${bIdx}`);
        if (level === 1) blocks.push(<h1 key={`b-${bIdx++}`}>{content}</h1>);
        else if (level === 2) blocks.push(<h2 key={`b-${bIdx++}`}>{content}</h2>);
        else blocks.push(<h3 key={`b-${bIdx++}`}>{content}</h3>);
        i += 1;
        continue;
      }

      if (/^>\s?/.test(line)) {
        const quoteLines: string[] = [];
        while (i < lines.length && /^>\s?/.test(lines[i])) {
          quoteLines.push(lines[i].replace(/^>\s?/, ""));
          i += 1;
        }
        blocks.push(
          <blockquote key={`b-${bIdx++}`}>
            {renderInline(quoteLines.join(" "), `q-${bIdx}`)}
          </blockquote>,
        );
        continue;
      }

      if (/^[-*]\s+/.test(line)) {
        const items: ReactNode[] = [];
        while (i < lines.length && /^[-*]\s+/.test(lines[i])) {
          items.push(
            <li key={`li-${bIdx}-${items.length}`}>
              {renderInline(lines[i].replace(/^[-*]\s+/, ""), `ul-${bIdx}-${items.length}`)}
            </li>,
          );
          i += 1;
        }
        blocks.push(<ul key={`b-${bIdx++}`}>{items}</ul>);
        continue;
      }

      if (/^\d+\.\s+/.test(line)) {
        const items: ReactNode[] = [];
        while (i < lines.length && /^\d+\.\s+/.test(lines[i])) {
          items.push(
            <li key={`ol-${bIdx}-${items.length}`}>
              {renderInline(lines[i].replace(/^\d+\.\s+/, ""), `ol-${bIdx}-${items.length}`)}
            </li>,
          );
          i += 1;
        }
        blocks.push(<ol key={`b-${bIdx++}`}>{items}</ol>);
        continue;
      }

      const paraLines: string[] = [];
      while (
        i < lines.length &&
        lines[i].trim() !== "" &&
        !/^(#{1,3}\s+|>\s?|[-*]\s+|\d+\.\s+)/.test(lines[i])
      ) {
        paraLines.push(lines[i]);
        i += 1;
      }
      blocks.push(
        <p key={`b-${bIdx++}`}>
          {paraLines.map((pl, pIdx) => (
            <span key={pIdx}>
              {pIdx > 0 && <br />}
              {renderInline(pl, `p-${bIdx}-${pIdx}`)}
            </span>
          ))}
        </p>,
      );
    }
  };

  while ((match = fenceRe.exec(text)) !== null) {
    if (match.index > last) {
      pushProse(text.slice(last, match.index));
    }
    blocks.push(
      <CodeBlock
        key={`code-${bIdx++}`}
        language={match[1] || ""}
        code={match[2].replace(/\n$/, "")}
      />,
    );
    last = match.index + match[0].length;
  }

  if (last < text.length) {
    pushProse(text.slice(last));
  }

  return (
    <div className={`md-body${streaming ? " is-streaming" : ""}`}>
      {blocks}
      {streaming && (
        <span className="streaming-dots" aria-label="Streaming">
          <span />
          <span />
          <span />
        </span>
      )}
    </div>
  );
}

interface MessageBubbleProps {
  bubble: ThreadBubble;
  agent?: AgentRecord;
  selected?: boolean;
  onSelect?: () => void;
}

export function MessageBubble({ bubble, agent, selected = false, onSelect }: MessageBubbleProps) {
  const [detailsOpen, setDetailsOpen] = useState(false);
  const [copied, setCopied] = useState(false);

  if (bubble.role === "human") {
    return (
      <div className="flex justify-end">
        <div className="max-w-[82%] space-y-1">
          <div
            className="rounded-[22px] rounded-br-[6px] border px-4 py-3 text-[15px] leading-relaxed whitespace-pre-wrap"
            style={{
              backgroundColor: "var(--pastel-sky)",
              borderColor: "var(--pastel-sky-border)",
              color: "var(--text-primary)",
            }}
          >
            {renderInline(bubble.text, bubble.key)}
          </div>
          <div
            className="flex items-center justify-end gap-2 pr-1 text-[12px] font-medium"
            style={{ color: "var(--text-muted)" }}
          >
            <span>You</span>
            {bubble.createdAtMs && <span>{formatTime(bubble.createdAtMs)}</span>}
          </div>
        </div>
      </div>
    );
  }

  const displayName = agent?.name || bubble.agentName || (bubble.agentHandle ? `@${bubble.agentHandle}` : "Assistant");
  const color = agent?.avatarColor || "#3C8CE7";
  const isRunning = bubble.status === "running" || bubble.status === "queued";
  const isFailed = bubble.status === "failed";

  const handleCopyReply = async () => {
    try {
      await navigator.clipboard.writeText(bubble.text);
      setCopied(true);
      setTimeout(() => setCopied(false), 1500);
    } catch {
      // ignore clipboard errors
    }
  };

  const tickerLines = deriveTickerLines(bubble);
  const toolLines = deriveToolLines(bubble);
  const showPlanTicker = isRunning && !bubble.text && tickerLines.length > 0;
  const hasDetails = Boolean(bubble.reasoning) || toolLines.length > 0;
  const showDetailsToggle = hasDetails;
  const summaryLabel =
    toolLines.length > 0
      ? `${toolLines.length} ${toolLines.length === 1 ? "tool" : "tools"}`
      : bubble.reasoning
        ? "Thinking"
        : "";

  return (
    <article
      className="group flex flex-col gap-1.5 sm:flex-row sm:items-start sm:gap-3"
      onClick={onSelect}
    >
      <div className="mt-0.5 hidden shrink-0 sm:block">
        <AgentAvatar name={displayName} color={color} size="md" running={isRunning} />
      </div>
      <div className="min-w-0 flex-1 space-y-1.5">
        <header className="flex items-center gap-2">
          <span className="shrink-0 sm:hidden">
            <AgentAvatar name={displayName} color={color} size="xs" running={isRunning} />
          </span>
          <span className="font-display text-[15px] font-semibold" style={{ color: "var(--text-primary)" }}>
            {displayName}
          </span>
          {bubble.createdAtMs && (
            <span className="text-[12px] font-medium" style={{ color: "var(--text-muted)" }}>
              {formatTime(bubble.createdAtMs)}
            </span>
          )}
          {showDetailsToggle && (
            <button
              type="button"
              onClick={(e) => {
                e.stopPropagation();
                setDetailsOpen((v) => !v);
              }}
              aria-expanded={detailsOpen}
              className="inline-flex items-center gap-1 rounded-full px-2.5 py-0.5 text-[12px] font-semibold transition-colors hover:bg-[var(--pastel-mint)]"
              style={{
                backgroundColor: detailsOpen ? "var(--pastel-mint)" : "var(--bg-surface)",
                color: detailsOpen ? "var(--pastel-mint-ink)" : "var(--text-secondary)",
              }}
            >
              <span>{summaryLabel}</span>
              {detailsOpen ? <ChevronDown className="h-3.5 w-3.5" /> : <ChevronRight className="h-3.5 w-3.5" />}
            </button>
          )}
          {bubble.text && (
            <button
              type="button"
              onClick={(e) => {
                e.stopPropagation();
                void handleCopyReply();
              }}
              className="touch-reveal ml-auto inline-flex items-center gap-1 rounded-full px-2.5 py-0.5 text-[12px] font-bold"
              style={{
                backgroundColor: copied ? "var(--pastel-mint)" : "var(--bg-surface)",
                color: copied ? "var(--pastel-mint-ink)" : "var(--text-secondary)",
              }}
              aria-label="Copy message"
            >
              {copied ? <Check className="h-3.5 w-3.5" /> : <Copy className="h-3.5 w-3.5" />}
              {copied ? "Copied" : "Copy"}
            </button>
          )}
        </header>

        {showDetailsToggle && detailsOpen && (
          <div
            className="space-y-2 rounded-2xl border px-3.5 py-3 text-[13px]"
            style={{
              borderColor: "var(--border-hairline)",
              backgroundColor: "var(--bg-surface)",
              color: "var(--text-secondary)",
            }}
          >
            {toolLines.length > 0 && (
              <ul className="m-0 list-none space-y-1.5 p-0">
                {toolLines.map((line) => (
                  <li key={line.id} className="flex items-start gap-2 text-[13px] leading-snug">
                    <span
                      className="inline-flex h-5 w-5 shrink-0 items-center justify-center rounded-full border"
                      style={thinkingBadgeStyle(line.kind)}
                    >
                      {renderThinkingIcon(line.kind)}
                    </span>
                    <span className="min-w-0 flex-1 break-words" style={{ color: "var(--text-primary)" }}>
                      {line.label}
                    </span>
                  </li>
                ))}
              </ul>
            )}
            {bubble.reasoning && (
              <div
                className="flex items-start gap-2 rounded-xl px-3 py-2 text-[12.5px] leading-relaxed whitespace-pre-wrap"
                style={{
                  backgroundColor: "var(--pastel-lavender)",
                  color: "var(--text-primary)",
                }}
              >
                <Brain className="mt-0.5 h-3.5 w-3.5 shrink-0" style={{ color: "var(--pastel-lavender-ink)" }} />
                <span>{bubble.reasoning}</span>
              </div>
            )}
          </div>
        )}

        {showPlanTicker && <PlanTicker lines={tickerLines} />}

        {!isFailed && !showPlanTicker && (
          <div
            className="rounded-[22px] rounded-tl-[6px] border px-4.5 py-3.5 text-[15px] leading-relaxed transition-shadow"
            style={{
              backgroundColor: "var(--bg-elevated)",
              borderColor: selected ? "var(--accent-border)" : "var(--border-hairline)",
              boxShadow: selected ? "var(--shadow-float)" : "var(--shadow-card)",
              color: "var(--text-primary)",
            }}
          >
            {bubble.text ? (
              <SafeMarkdown text={bubble.text} streaming={isRunning} />
            ) : isRunning ? (
              <span className="inline-flex items-center text-[14px] font-semibold" style={{ color: "var(--text-secondary)" }}>
                Thinking
                <span className="streaming-dots" aria-label="Generating">
                  <span />
                  <span />
                  <span />
                </span>
              </span>
            ) : (
              <span className="text-[14px]" style={{ color: "var(--text-muted)" }}>
                No response text
              </span>
            )}
          </div>
        )}

        {isFailed && (
          <div
            className="flex items-start gap-2.5 rounded-2xl border px-3.5 py-2.5 text-[13.5px] font-semibold"
            style={{
              backgroundColor: "var(--pastel-rose)",
              borderColor: "var(--pastel-rose-border)",
              color: "var(--pastel-rose-ink)",
            }}
          >
            <AlertTriangle className="mt-0.5 h-4 w-4 shrink-0" />
            <span>{bubble.error || "Something went wrong"}</span>
          </div>
        )}
      </div>
    </article>
  );
}
