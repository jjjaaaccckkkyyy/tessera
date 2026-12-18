// The reference MCP server (tessera #26) — dev-only, never in any shipped
// artifact (scripts/ is not packaged). Started with `npm install && npm start`
// (or `npm start -- --port <int>`).
//
// Five fixed deterministic tools — one server-side trigger per machinery and
// fixture behavior the MCP toolset build needs:
//   echo      returns the input verbatim
//   reverse   returns the input reversed (the second deterministic tool —
//             parallel-call/multi-tool fixtures)
//   fail      always answers with the same in-band tool error
//   slow      sleeps 60s — past any configured per-call timeout
//             (MCP_OPERATION_TIMEOUT_MS), exercising the timeout error observation
//   oversized returns 262208 bytes of text — past the result cap
//             (MCP_FALLBACK_TOOL_RESULT_MAX_BYTES, 262144), exercising the over-cap
//             error observation; never truncated by this server
// Every tool definition stays far under the definition cap (16384 bytes).
//
// Startup is operator-style: loopback bind, fixed default port 8108 with a
// `--port` override (0 = kernel-assigned ephemeral), and stdout line one is
// exactly the bound URL (`http://127.0.0.1:<port>/mcp`) — nothing else is
// ever written to stdout. Diagnostics go to stderr.
//
// Wire: Streamable HTTP per the modern spec revision (2026-07-28 per-request
// envelope) with the SDK's stateless 2025-era fallback left on — the official
// server SDK's createMcpHandler serves both eras from one factory.
//
// Port of the daemon's scripts/mcp-reference-server.mjs. Tool surface and
// stdio behavior are identical; only the server name and header changed.
// Run with `npm install && node run.ts` (Node >= 24).
import { createServer } from 'node:http';
import { z } from 'zod';
import { McpServer, createMcpHandler } from '@modelcontextprotocol/server';
import { toNodeHandler } from '@modelcontextprotocol/node';

const DEFAULT_PORT = 8108;
const SLOW_SLEEP_MS = 60_000;
const OVERSIZED_BYTES = 262_144 + 64;

const fail = (message: string): never => {
  console.error(`mcp-reference-server: ${message}`);
  process.exit(2);
};

const argv = process.argv.slice(2);
let port = DEFAULT_PORT;
for (let i = 0; i < argv.length; i++) {
  if (argv[i] !== '--port') {
    fail(`unknown argument '${argv[i]}' (only --port <int> is accepted)`);
  }
  const raw = argv[i + 1];
  if (raw === undefined || !/^\d+$/.test(raw)) {
    fail('--port requires an integer argument (0 = kernel-assigned ephemeral)');
  }
  port = Number(raw);
  i++;
}
const handler = createMcpHandler(() => {
  const server = new McpServer({ name: 'tessera-reference', version: '0.1.0' });
  server.registerTool('echo', {
    description: 'Returns the input verbatim — the round-trip trigger.',
    inputSchema: z.object({ input: z.string() })
  }, async ({ input }: { input: string }) => ({ content: [{ type: 'text', text: input }] }));
  server.registerTool('reverse', {
    description: 'Returns the input reversed for parallel-call fixtures.',
    inputSchema: z.object({ input: z.string() })
  }, async ({ input }: { input: string }) => ({ content: [{ type: 'text', text: Array.from(input).reverse().join('') }] }));
  server.registerTool('fail', {
    description: 'Always answers with the same tool error — the error-observation trigger.'
  }, async () => {
    throw new Error('reference fail: always errors');
  });
  server.registerTool('slow', {
    description: 'Sleeps 60s before answering — outlives any configured per-call timeout.'
  }, async () => {
    const { promise, resolve } = Promise.withResolvers<void>();
    setTimeout(resolve, SLOW_SLEEP_MS);
    await promise;
    return { content: [{ type: 'text', text: `reference slow: slept ${SLOW_SLEEP_MS}ms` }] };
  });
  server.registerTool('oversized', {
    description: 'Returns 262208 bytes of text — past the 262144-byte result cap, identically every call.'
  }, async () => ({ content: [{ type: 'text', text: 'x'.repeat(OVERSIZED_BYTES) }] }));
  return server;
}, { onerror: (error: Error) => console.error(`mcp-reference-server: ${error.message}`) });

const nodeHandler = toNodeHandler(handler);
const httpServer = createServer(nodeHandler);
httpServer.on('clientError', (_err, socket) => { socket.end('HTTP/1.1 400 Bad Request\r\n\r\n'); });

// A parked slow call keeps its sleep timer (and so the event loop) alive, so
// shutdown bounds itself: tear the handler and listener down, and force a
// prompt exit 0 if anything outlives the 250ms grace.
for (const signal of ['SIGINT', 'SIGTERM'] as const) {
  process.on(signal, () => {
    console.error(`mcp-reference-server: ${signal} received, shutting down`);
    const force = setTimeout(() => process.exit(0), 250);
    force.unref();
    void handler.close().then(() => {
      httpServer.close(() => process.exit(0));
    });
  });
}

httpServer.on('error', (error: NodeJS.ErrnoException) => {
  fail(`could not bind 127.0.0.1:${port} (${error.code ?? error.message})`);
});
httpServer.listen(port, '127.0.0.1', () => {
  const bound = httpServer.address();
  if (typeof bound === 'object' && bound !== null) {
    console.log(`http://127.0.0.1:${bound.port}/mcp`);
  } else {
    fail(`could not determine bound address (${String(bound)})`);
  }
});
