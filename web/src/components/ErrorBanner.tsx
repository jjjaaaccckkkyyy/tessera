import { AlertCircle, RefreshCw, X } from "lucide-react";

interface ErrorBannerProps {
  message: string;
  onRetry?: () => void;
  onDismiss?: () => void;
  className?: string;
}

export function ErrorBanner({ message, onRetry, onDismiss, className = "" }: ErrorBannerProps) {
  return (
    <div
      role="alert"
      className={`flex items-center gap-2.5 rounded-lg border px-3 py-2 text-[12.5px] ${className}`}
      style={{
        backgroundColor: "var(--status-error-soft)",
        borderColor: "color-mix(in srgb, var(--status-error) 35%, transparent)",
        color: "var(--text-primary)",
      }}
    >
      <AlertCircle className="h-4 w-4 shrink-0" style={{ color: "var(--status-error)" }} />
      <span className="min-w-0 flex-1 break-words">{message}</span>
      {onRetry && (
        <button
          type="button"
          onClick={onRetry}
          className="inline-flex shrink-0 items-center gap-1 rounded px-2 py-1 text-[12px] font-medium transition-colors"
          style={{
            color: "var(--text-primary)",
            border: "1px solid var(--border-strong)",
            backgroundColor: "var(--bg-elevated)",
          }}
        >
          <RefreshCw className="h-3 w-3" />
          Retry
        </button>
      )}
      {onDismiss && (
        <button
          type="button"
          onClick={onDismiss}
          aria-label="Dismiss error"
          className="shrink-0 rounded p-1 transition-colors hover:opacity-80"
          style={{ color: "var(--text-secondary)" }}
        >
          <X className="h-3.5 w-3.5" />
        </button>
      )}
    </div>
  );
}
