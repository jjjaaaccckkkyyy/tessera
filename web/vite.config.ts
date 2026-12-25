import { defineConfig, type ProxyOptions } from "vite";
import react from "@vitejs/plugin-react";
import tailwindcss from "@tailwindcss/vite";

const httpTarget = process.env.TESSERA_HTTP_URL ?? "http://127.0.0.1:18090";
const mcpTarget = process.env.TESSERA_MCP_URL ?? "http://127.0.0.1:18091";
const sseTarget = process.env.TESSERA_SSE_URL ?? "http://127.0.0.1:18094";

function sameOriginProxy(target: string): ProxyOptions {
  // Keep changeOrigin: false so the browser's original Origin/Host headers
  // reach tessera-auth intact for Origin and loopback CSRF validation.
  return {
    target,
    changeOrigin: false,
    ws: false,
  };
}

const proxy: Record<string, ProxyOptions> = {
  "/identity": sameOriginProxy(httpTarget),
  "/oauth": sameOriginProxy(httpTarget),
  "/.well-known": sameOriginProxy(httpTarget),
  "/mcp": sameOriginProxy(mcpTarget),
  "/v1/events": sameOriginProxy(sseTarget),
  "/v1/outlets": sameOriginProxy(sseTarget),
  "/v1": sameOriginProxy(mcpTarget),
};

export default defineConfig({
  plugins: [react(), tailwindcss()],
  server: {
    port: 5173,
    strictPort: true,
    proxy,
  },
  preview: {
    port: 4173,
    strictPort: true,
    proxy,
  },
});
