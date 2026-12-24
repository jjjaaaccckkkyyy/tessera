export function SidebarSkeleton() {
  return (
    <div className="space-y-5 px-2 py-2" aria-busy="true" aria-label="Loading workspace">
      {[0, 1].map((section) => (
        <div key={section} className="space-y-2.5">
          <div
            className="h-3 w-20 animate-pulse rounded-full"
            style={{ backgroundColor: "var(--bg-hover)" }}
          />
          {[0, 1, 2].map((row) => (
            <div key={row} className="flex items-center gap-3 px-1.5 py-1">
              <div
                className="h-7 w-7 shrink-0 animate-pulse rounded-[10px]"
                style={{ backgroundColor: "var(--bg-hover)" }}
              />
              <div className="flex-1 space-y-1.5">
                <div
                  className="h-3.5 w-24 animate-pulse rounded-full"
                  style={{ backgroundColor: "var(--bg-hover)" }}
                />
                <div
                  className="h-2.5 w-16 animate-pulse rounded-full"
                  style={{ backgroundColor: "var(--border-hairline)" }}
                />
              </div>
            </div>
          ))}
        </div>
      ))}
    </div>
  );
}

export function MessageListSkeleton() {
  return (
    <div className="mx-auto max-w-2xl space-y-6 px-5 py-6" aria-busy="true" aria-label="Loading messages">
      {[0, 1, 2].map((idx) => (
        <div key={idx} className={idx % 2 === 0 ? "flex justify-end" : "flex items-start gap-3"}>
          {idx % 2 === 1 && (
            <div
              className="h-9 w-9 shrink-0 animate-pulse rounded-[13px]"
              style={{ backgroundColor: "var(--bg-hover)" }}
            />
          )}
          <div
            className={
              idx % 2 === 0
                ? "h-14 w-60 animate-pulse rounded-[22px]"
                : "h-24 flex-1 animate-pulse rounded-[22px]"
            }
            style={{
              backgroundColor: idx % 2 === 0 ? "var(--pastel-sky)" : "var(--bg-surface)",
            }}
          />
        </div>
      ))}
    </div>
  );
}
