export function SidebarSkeleton() {
  return (
    <div className="space-y-4 px-3 py-3" aria-busy="true" aria-label="Loading workspace">
      {[0, 1].map((section) => (
        <div key={section} className="space-y-2">
          <div
            className="h-2.5 w-20 animate-pulse rounded"
            style={{ backgroundColor: "var(--bg-hover)" }}
          />
          {[0, 1, 2].map((row) => (
            <div key={row} className="flex items-center gap-2.5 px-1.5 py-1">
              <div
                className="h-6 w-6 shrink-0 animate-pulse rounded-[6px]"
                style={{ backgroundColor: "var(--bg-hover)" }}
              />
              <div className="flex-1 space-y-1">
                <div
                  className="h-3 w-28 animate-pulse rounded"
                  style={{ backgroundColor: "var(--bg-hover)" }}
                />
                <div
                  className="h-2.5 w-16 animate-pulse rounded"
                  style={{ backgroundColor: "var(--bg-elevated)" }}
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
    <div className="mx-auto max-w-3xl space-y-6 px-4 py-6" aria-busy="true" aria-label="Loading messages">
      {[0, 1, 2].map((idx) => (
        <div key={idx} className={idx % 2 === 0 ? "flex justify-end" : "flex items-start gap-3"}>
          {idx % 2 === 1 && (
            <div
              className="h-7 w-7 shrink-0 animate-pulse rounded-[7px]"
              style={{ backgroundColor: "var(--bg-hover)" }}
            />
          )}
          <div className={idx % 2 === 0 ? "w-56 space-y-2" : "flex-1 space-y-2"}>
            <div
              className="h-3.5 animate-pulse rounded"
              style={{
                width: idx % 2 === 0 ? "100%" : "82%",
                backgroundColor: "var(--bg-hover)",
              }}
            />
            <div
              className="h-3.5 animate-pulse rounded"
              style={{
                width: idx % 2 === 0 ? "68%" : "60%",
                backgroundColor: "var(--bg-elevated)",
              }}
            />
          </div>
        </div>
      ))}
    </div>
  );
}
