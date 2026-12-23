#!/usr/bin/env node
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { chromium } from "playwright-core";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const WEB_DIR = path.resolve(__dirname, "..");
const REPO_ROOT = path.resolve(WEB_DIR, "..");
const SCREENSHOT_DIR =
  process.env.E2E_SCREENSHOT_DIR ||
  path.join(os.tmpdir(), "tessera-e2e-screenshots", `${Date.now().toString(36)}`);

function resolveChromePath() {
  if (process.env.CHROME_PATH) return process.env.CHROME_PATH;
  const candidates = [
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
    "/usr/bin/google-chrome",
    "/usr/bin/chromium",
    "/usr/bin/chromium-browser",
  ];
  return candidates.find((p) => fs.existsSync(p));
}
const CHROME_PATH = resolveChromePath();

const LIVE_ISOQUANT = process.argv.includes("--live-isoquant");
const RUN_ID = `${Date.now().toString(36)}-${crypto.randomBytes(3).toString("hex")}`;
const REDIS_NAME = `tessera-e2e-redis-${RUN_ID}`;
const LS_NAME = `tessera-e2e-localstack-${RUN_ID}`;
const REDIS_PASS = "tessera-e2e-pass";
const AUTH_TABLE = "tessera-auth";
const CONTEXT_TABLE = "tessera-context";
const QUEUE_NAME = "tessera-envelopes";
const CLAIM_BUCKET = "tessera-claim-check";
const ISOQUANT_ROUTING = JSON.stringify([
  { service: "isoquant", model: "deepseek-v4.1-flash", effort: "low" },
]);

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function getFreePort() {
  return new Promise((resolve, reject) => {
    const server = net.createServer();
    server.unref();
    server.on("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const addr = server.address();
      const port = typeof addr === "object" && addr ? addr.port : 0;
      server.close(() => resolve(port));
    });
  });
}

function runDocker(args, { allowFail = false } = {}) {
  try {
    return execFileSync("docker", args, {
      encoding: "utf8",
      stdio: ["ignore", "pipe", "pipe"],
    }).trim();
  } catch (err) {
    if (allowFail) return "";
    const detail = err.stderr ? String(err.stderr).trim() : err.message;
    throw new Error(`docker ${args.join(" ")} failed: ${detail}`);
  }
}

function readEnvValue(filePath, key) {
  const raw = fs.readFileSync(filePath, "utf8");
  for (const line of raw.split(/\r?\n/)) {
    const trimmed = line.trim();
    if (!trimmed || trimmed.startsWith("#")) continue;
    const eq = trimmed.indexOf("=");
    if (eq === -1) continue;
    const k = trimmed.slice(0, eq).trim();
    if (k !== key) continue;
    let v = trimmed.slice(eq + 1).trim();
    if (
      (v.startsWith('"') && v.endsWith('"')) ||
      (v.startsWith("'") && v.endsWith("'"))
    ) {
      v = v.slice(1, -1);
    }
    return v;
  }
  return null;
}

function redact(text, secrets) {
  let out = String(text);
  for (const s of secrets) {
    if (s && s.length >= 6) {
      out = out.split(s).join("[REDACTED]");
    }
  }
  return out;
}

async function waitForHttp(url, timeoutMs = 45_000, label = url) {
  const deadline = Date.now() + timeoutMs;
  let lastErr = "";
  while (Date.now() < deadline) {
    try {
      const resp = await fetch(url, { signal: AbortSignal.timeout(2_000) });
      if (resp.ok) return;
      lastErr = `HTTP ${resp.status}`;
    } catch (err) {
      lastErr = err.message;
    }
    await sleep(300);
  }
  throw new Error(`Timed out waiting for ${label} (${lastErr})`);
}

async function waitForRedis(containerName, timeoutMs = 30_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const out = runDocker(
      ["exec", containerName, "redis-cli", "-a", REDIS_PASS, "--no-auth-warning", "ping"],
      { allowFail: true },
    );
    if (out.includes("PONG")) return;
    await sleep(250);
  }
  throw new Error(`Timed out waiting for Redis container ${containerName}`);
}

async function waitForLocalStack(lsPort, timeoutMs = 60_000) {
  const deadline = Date.now() + timeoutMs;
  const url = `http://127.0.0.1:${lsPort}/_localstack/health`;
  while (Date.now() < deadline) {
    try {
      const resp = await fetch(url, { signal: AbortSignal.timeout(2_000) });
      if (resp.ok) {
        const data = await resp.json();
        const services = data.services ?? {};
        const ok = (name) => services[name] === "available" || services[name] === "running";
        if (ok("sqs") && ok("s3") && ok("dynamodb")) return;
      }
    } catch {
      // retry
    }
    await sleep(500);
  }
  throw new Error("Timed out waiting for LocalStack services (sqs, s3, dynamodb)");
}

function createAwsResources(lsContainer) {
  runDocker([
    "exec",
    lsContainer,
    "awslocal",
    "dynamodb",
    "create-table",
    "--table-name",
    AUTH_TABLE,
    "--billing-mode",
    "PAY_PER_REQUEST",
    "--attribute-definitions",
    "AttributeName=pk,AttributeType=S",
    "AttributeName=sub,AttributeType=S",
    "--key-schema",
    "AttributeName=pk,KeyType=HASH",
    "--global-secondary-indexes",
    JSON.stringify([
      {
        IndexName: "sub-pk-index",
        KeySchema: [
          { AttributeName: "sub", KeyType: "HASH" },
          { AttributeName: "pk", KeyType: "RANGE" },
        ],
        Projection: { ProjectionType: "ALL" },
      },
    ]),
  ]);
  runDocker([
    "exec",
    lsContainer,
    "awslocal",
    "dynamodb",
    "create-table",
    "--table-name",
    CONTEXT_TABLE,
    "--billing-mode",
    "PAY_PER_REQUEST",
    "--attribute-definitions",
    "AttributeName=pk,AttributeType=S",
    "AttributeName=sk,AttributeType=S",
    "--key-schema",
    "AttributeName=pk,KeyType=HASH",
    "AttributeName=sk,KeyType=RANGE",
  ]);
  runDocker([
    "exec",
    lsContainer,
    "awslocal",
    "sqs",
    "create-queue",
    "--queue-name",
    QUEUE_NAME,
  ]);
  runDocker([
    "exec",
    lsContainer,
    "awslocal",
    "s3",
    "mb",
    `s3://${CLAIM_BUCKET}`,
  ]);
}

function queryDynamoContextItems(lsContainer, pk) {
  const out = runDocker([
    "exec",
    lsContainer,
    "awslocal",
    "dynamodb",
    "query",
    "--table-name",
    CONTEXT_TABLE,
    "--key-condition-expression",
    "pk = :pk",
    "--expression-attribute-values",
    JSON.stringify({ ":pk": { S: pk } }),
    "--output",
    "json",
  ]);
  return JSON.parse(out);
}

function createMockMailBridge(mailToken) {
  const emails = [];
  const server = http.createServer((req, res) => {
    if (req.method === "GET" && req.url === "/healthz") {
      res.writeHead(200, { "Content-Type": "text/plain" });
      res.end("ok");
      return;
    }
    if (req.method === "POST" && req.url === "/send") {
      if (req.headers.authorization !== `Bearer ${mailToken}`) {
        res.writeHead(401, { "Content-Type": "text/plain" });
        res.end("unauthorized");
        return;
      }
      const chunks = [];
      req.on("data", (c) => chunks.push(c));
      req.on("end", () => {
        try {
          const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
          emails.push({
            to: String(body.to || "").toLowerCase(),
            code: String(body.code || ""),
            subject: String(body.subject || ""),
            text: String(body.text || ""),
            receivedAt: Date.now(),
          });
          res.writeHead(202, { "Content-Type": "application/json" });
          res.end(JSON.stringify({ accepted: true }));
        } catch {
          res.writeHead(400, { "Content-Type": "text/plain" });
          res.end("bad json");
        }
      });
      return;
    }
    res.writeHead(404);
    res.end();
  });

  return {
    server,
    emails,
    async listen() {
      await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
      return server.address().port;
    },
    async waitForOtp(email, afterIndex = 0, timeoutMs = 10_000) {
      const target = email.toLowerCase();
      const deadline = Date.now() + timeoutMs;
      while (Date.now() < deadline) {
        for (let i = emails.length - 1; i >= afterIndex; i -= 1) {
          if (emails[i].to === target && emails[i].code) {
            return emails[i].code;
          }
        }
        await sleep(100);
      }
      throw new Error(`Timed out waiting for OTP email to ${email}`);
    },
    async close() {
      await new Promise((resolve) => server.close(resolve));
    },
  };
}

function writeSseChunk(res, payload) {
  res.write(`data: ${JSON.stringify(payload)}\n\n`);
}

function extractMessageText(content) {
  if (typeof content === "string") return content;
  if (Array.isArray(content)) {
    return content
      .map((part) => (typeof part === "string" ? part : part?.text || ""))
      .join(" ");
  }
  return "";
}

function createMockLlmServer() {
  const requests = [];
  const server = http.createServer(async (req, res) => {
    if (req.method === "GET" && req.url?.startsWith("/models")) {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ object: "list", data: [{ id: "openai/gpt-4o-mini" }] }));
      return;
    }
    if (req.method !== "POST" || !req.url?.includes("/chat/completions")) {
      res.writeHead(404);
      res.end("not found");
      return;
    }

    const rawChunks = [];
    for await (const chunk of req) rawChunks.push(chunk);
    const body = JSON.parse(Buffer.concat(rawChunks).toString("utf8"));
    const messages = Array.isArray(body.messages) ? body.messages : [];
    const tools = Array.isArray(body.tools) ? body.tools : [];
    const toolNames = tools.map((t) => t?.function?.name).filter(Boolean);
    const allText = messages.map((m) => extractMessageText(m?.content)).join("\n");
    const lastUserMsg = [...messages].reverse().find((m) => m?.role === "user");
    const lastUserText = extractMessageText(lastUserMsg?.content);
    const toolMessages = messages.filter((m) => m?.role === "tool");
    const model = body.model || "openai/gpt-4o-mini";

    requests.push({
      at: Date.now(),
      toolCount: toolMessages.length,
      toolNames,
      lastUserText: lastUserText.slice(0, 200),
      sawSteering: allText.includes("STEER_LATENCY_FOCUS"),
    });

    res.writeHead(200, {
      "Content-Type": "text/event-stream",
      "Cache-Control": "no-cache",
      Connection: "keep-alive",
    });

    const id = `chatcmpl-e2e-${crypto.randomBytes(4).toString("hex")}`;
    const created = Math.floor(Date.now() / 1000);
    const base = { id, object: "chat.completion.chunk", created, model };

    const sendDelta = (delta, finishReason = null) => {
      writeSseChunk(res, {
        ...base,
        choices: [{ index: 0, delta, finish_reason: finishReason }],
      });
    };

    try {
      // Group chat @mention ping-pong mode
      if (lastUserText.includes("[bot @chief")) {
        sendDelta({ role: "assistant", reasoning_content: "Responding to @chief handoff." });
        await sleep(80);
        sendDelta({ content: "Passing back to @chief for review." });
        sendDelta({}, "stop");
      } else if (lastUserText.includes("[bot @researcher")) {
        sendDelta({ role: "assistant", reasoning_content: "Responding to @researcher handoff." });
        await sleep(80);
        sendDelta({ content: "Handing off to @researcher for check." });
        sendDelta({}, "stop");
      } else if (lastUserText.includes("PINGPONG")) {
        sendDelta({ role: "assistant", reasoning_content: "Initiating handoff to @researcher." });
        await sleep(80);
        sendDelta({ content: "Handing off to @researcher for check." });
        sendDelta({}, "stop");
      } else if (lastUserText.toUpperCase().includes("ROUTINE")) {
        sendDelta({ role: "assistant", reasoning_content: "Executing routine check." });
        await sleep(60);
        sendDelta({ content: "Routine check OK" });
        sendDelta({}, "stop");
      } else if (allText.includes("SLOW_STREAM_TEST")) {
        const hasRegisterTask = toolNames.includes("register_task");
        const hasWebFetch = toolNames.includes("web_fetch");
        const hasReportPlan = toolNames.includes("report_plan");

        if (toolMessages.length === 0 && hasRegisterTask) {
          sendDelta({ role: "assistant", reasoning_content: "Step 1: Registering long-running analysis task. " });
          await sleep(600);
          sendDelta({ reasoning_content: "Preparing structured execution plan." });
          await sleep(500);
          const calls = [
            {
              index: 0,
              id: `call_reg_${crypto.randomBytes(3).toString("hex")}`,
              type: "function",
              function: {
                name: "register_task",
                arguments: JSON.stringify({
                  description: "Analyze workspace latency and prepare summary",
                  estimatedTurns: 2,
                }),
              },
            },
          ];
          if (hasWebFetch) {
            calls.push({
              index: 1,
              id: `call_fetch_${crypto.randomBytes(3).toString("hex")}`,
              type: "function",
              function: {
                name: "web_fetch",
                arguments: JSON.stringify({
                  url: "http://127.0.0.1:9/latency-probe",
                  workingLines: "Probing workspace latency status",
                }),
              },
            });
          }
          sendDelta({ tool_calls: calls });
          sendDelta({}, "tool_calls");
        } else if (toolMessages.length > 0 && toolMessages.length <= 2 && hasReportPlan) {
          sendDelta({ role: "assistant", reasoning_content: "Step 2: Reporting current plan progress. " });
          await sleep(900);
          sendDelta({
            tool_calls: [
              {
                index: 0,
                id: `call_plan_${crypto.randomBytes(3).toString("hex")}`,
                type: "function",
                function: {
                  name: "report_plan",
                  arguments: JSON.stringify({
                    text: "Inspecting workspace latency and drafting response",
                  }),
                },
              },
            ],
          });
          sendDelta({}, "tool_calls");
        } else {
          const sawSteering = allText.includes("STEER_LATENCY_FOCUS");
          sendDelta({
            role: "assistant",
            reasoning_content: "Step 3: Streaming multi-chunk response across token rotation boundary. ",
          });
          await sleep(700);
          sendDelta({
            reasoning_content: sawSteering
              ? "Detected mid-turn steering guidance (STEER_LATENCY_FOCUS)."
              : "Completing deterministic stream chunks.",
          });
          await sleep(600);

          const textChunks = [
            "Alpha segment ready. ",
            "Bravo telemetry collected. ",
            "Charlie stream survived refresh. ",
            "Delta token rollover intact. ",
            "Echo ordering verified. ",
            "Foxtrot persistence confirmed. ",
            sawSteering ? "Steering acknowledged: STEER_LATENCY_FOCUS." : "Final marker: OK.",
          ];
          for (const part of textChunks) {
            sendDelta({ content: part });
            await sleep(750);
          }
          sendDelta({}, "stop");
        }
      } else {
        sendDelta({ role: "assistant", content: "Mock assistant ready." });
        sendDelta({}, "stop");
      }

      if (body.stream_options?.include_usage) {
        writeSseChunk(res, {
          ...base,
          choices: [],
          usage: { prompt_tokens: 32, completion_tokens: 24, total_tokens: 56 },
        });
      }
      res.write("data: [DONE]\n\n");
    } catch (err) {
      // client aborted or closed
      void err;
    } finally {
      res.end();
    }
  });

  return {
    server,
    requests,
    async listen() {
      await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
      return server.address().port;
    },
    async close() {
      await new Promise((resolve) => server.close(resolve));
    },
  };
}

function generateAuthConfig({
  origin,
  mailUrl,
  mailToken,
  accessTokenTtlSecs,
  idTokenTtlSecs,
  previewPort,
}) {
  const { privateKey, publicKey } = crypto.generateKeyPairSync("ec", { namedCurve: "P-256" });
  const privateKeyPem = privateKey.export({ type: "pkcs8", format: "pem" });
  const publicKeyPem = publicKey.export({ type: "spki", format: "pem" });
  return {
    origin,
    rpId: "localhost",
    mailUrl,
    mailToken,
    table: AUTH_TABLE,
    cookieSecret: crypto.randomBytes(32).toString("hex"),
    accessTokenTtlSecs,
    idTokenTtlSecs,
    refreshTokenTtlSecs: 3600,
    signingKeys: [
      {
        kid: `e2e-p256-${RUN_ID}`,
        privateKeyPem,
        publicKeyPem,
        active: true,
      },
    ],
    clients: [
      {
        clientId: "tessera-web",
        name: "Tessera Web",
        redirectUris: [
          `http://localhost:${previewPort}/callback`,
          `http://127.0.0.1:${previewPort}/callback`,
        ],
        allowedGrants: ["authorization_code", "refresh_token"],
        allowedScopes: [
          "openid",
          "prompts:write",
          "tasks:read",
          "steering:write",
          "outlets:write",
          "outlets:read",
        ],
      },
    ],
  };
}

function spawnManaged(name, cmd, args, { env, cwd, secrets = [] }) {
  const logs = [];
  const child = spawn(cmd, args, {
    cwd,
    env: { ...process.env, ...env },
    stdio: ["ignore", "pipe", "pipe"],
  });
  const push = (prefix, chunk) => {
    const lines = redact(chunk.toString("utf8"), secrets).split(/\r?\n/);
    for (const line of lines) {
      if (!line.trim()) continue;
      logs.push(`[${name}:${prefix}] ${line}`);
      if (logs.length > 160) logs.shift();
    }
  };
  child.stdout.on("data", (c) => push("out", c));
  child.stderr.on("data", (c) => push("err", c));
  return { name, child, logs };
}

async function stopChild(proc) {
  if (!proc || proc.child.exitCode !== null) return;
  proc.child.kill("SIGTERM");
  await new Promise((resolve) => {
    const timer = setTimeout(() => {
      try {
        proc.child.kill("SIGKILL");
      } catch {
        // ignore
      }
      resolve();
    }, 4_000);
    proc.child.once("exit", () => {
      clearTimeout(timer);
      resolve();
    });
  });
}

function updateCookieJar(jar, headers) {
  const setCookies = typeof headers.getSetCookie === "function" ? headers.getSetCookie() : [];
  for (const raw of setCookies) {
    const first = raw.split(";")[0];
    const eq = first.indexOf("=");
    if (eq === -1) continue;
    jar.set(first.slice(0, eq).trim(), first.slice(eq + 1).trim());
  }
}

function cookieHeader(jar) {
  return [...jar.entries()].map(([k, v]) => `${k}=${v}`).join("; ");
}

async function mintTokensViaHttp({ origin, email, previewPort, mailBridge }) {
  const jar = new Map();
  const afterIdx = mailBridge.emails.length;
  const startResp = await fetch(`${origin}/identity/otp/start`, {
    method: "POST",
    headers: { "Content-Type": "application/json", Origin: origin },
    body: JSON.stringify({ email }),
  });
  assert.equal(startResp.status, 200, `User ${email} otp/start failed: ${startResp.status}`);
  updateCookieJar(jar, startResp.headers);
  const { challengeId } = await startResp.json();
  const code = await mailBridge.waitForOtp(email, afterIdx);

  const verifyResp = await fetch(`${origin}/identity/otp/verify`, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      Origin: origin,
      Cookie: cookieHeader(jar),
    },
    body: JSON.stringify({ challengeId, code }),
  });
  assert.equal(verifyResp.status, 200, `User ${email} otp/verify failed: ${verifyResp.status}`);
  updateCookieJar(jar, verifyResp.headers);

  const verifier = crypto.randomBytes(32).toString("base64url");
  const challenge = crypto.createHash("sha256").update(verifier).digest("base64url");
  const state = crypto.randomBytes(16).toString("base64url");
  const redirectUri = `http://localhost:${previewPort}/callback`;

  const authParams = new URLSearchParams({
    response_type: "code",
    client_id: "tessera-web",
    redirect_uri: redirectUri,
    code_challenge: challenge,
    code_challenge_method: "S256",
    scope: "openid prompts:write tasks:read steering:write outlets:write outlets:read",
    state,
  });

  const authResp = await fetch(`${origin}/oauth/authorize?${authParams.toString()}`, {
    method: "GET",
    headers: { Cookie: cookieHeader(jar) },
    redirect: "manual",
  });
  assert.ok(
    authResp.status === 302 || authResp.status === 303,
    `User ${email} authorize failed: ${authResp.status}`,
  );
  updateCookieJar(jar, authResp.headers);
  const loc = new URL(authResp.headers.get("location"));
  const authCode = loc.searchParams.get("code");
  assert.ok(authCode, `Missing auth code for ${email}`);

  const tokBody = new URLSearchParams({
    grant_type: "authorization_code",
    client_id: "tessera-web",
    redirect_uri: redirectUri,
    code: authCode,
    code_verifier: verifier,
  });
  const tokResp = await fetch(`${origin}/oauth/token`, {
    method: "POST",
    headers: {
      "Content-Type": "application/x-www-form-urlencoded",
      Origin: origin,
      Cookie: cookieHeader(jar),
    },
    body: tokBody.toString(),
  });
  assert.equal(tokResp.status, 200, `User ${email} token exchange failed: ${tokResp.status}`);
  return tokResp.json();
}

function authHeaders(tokens, extra = {}) {
  return {
    Authorization: `Bearer ${tokens.access_token}`,
    "X-Id-Token": tokens.id_token,
    ...extra,
  };
}

async function fetchJsonWithRefresh(baseUrl, pathName, tokens, init = {}) {
  const resp = await fetch(`${baseUrl}${pathName}`, {
    ...init,
    headers: {
      ...authHeaders(tokens),
      ...(init.body ? { "Content-Type": "application/json" } : {}),
      ...(init.headers || {}),
    },
  });
  return resp;
}

async function refreshTokenPair(origin, tokensOrRefreshToken) {
  const rt =
    typeof tokensOrRefreshToken === "string"
      ? tokensOrRefreshToken
      : tokensOrRefreshToken.refresh_token;
  const body = new URLSearchParams({
    grant_type: "refresh_token",
    client_id: "tessera-web",
    refresh_token: rt,
  });
  const resp = await fetch(`${origin}/oauth/token`, {
    method: "POST",
    headers: { "Content-Type": "application/x-www-form-urlencoded", Origin: origin },
    body: body.toString(),
  });
  assert.equal(resp.status, 200, `refresh_token failed: ${resp.status}`);
  const fresh = await resp.json();
  if (typeof tokensOrRefreshToken === "object" && tokensOrRefreshToken) {
    Object.assign(tokensOrRefreshToken, fresh);
  }
  return fresh;
}

async function signInViaBrowser(page, origin, email, mailBridge, screenshotPath) {
  await page.goto(origin, { waitUntil: "domcontentloaded" });
  await page.waitForSelector("#auth-email", { timeout: 15_000 });
  if (screenshotPath) {
    await page.screenshot({ path: screenshotPath, fullPage: true });
  }
  const beforeIdx = mailBridge.emails.length;
  await page.fill("#auth-email", email);
  await page.getByRole("button", { name: "Continue with email" }).click();
  await page.waitForSelector("#auth-otp", { timeout: 15_000 });
  const code = await mailBridge.waitForOtp(email, beforeIdx);
  await page.fill("#auth-otp", code);
  await page.getByRole("button", { name: "Verify and continue" }).click();

  // Wait either for passkey enrollment skip button or direct OAuth redirect into workspace.
  const skipBtn = page.getByRole("button", { name: /Skip for now/i });
  const workspaceReady = page.getByRole("button", { name: "Add starter teammates" }).first();
  const teampanel = page.locator('section[aria-label="Teammates"]');

  await Promise.race([
    skipBtn.waitFor({ state: "visible", timeout: 15_000 }).then(() => "skip"),
    workspaceReady.waitFor({ state: "visible", timeout: 15_000 }).then(() => "ready"),
    teampanel.waitFor({ state: "visible", timeout: 15_000 }).then(() => "ready"),
  ]).then(async (state) => {
    if (state === "skip") {
      await skipBtn.click();
    }
  });

  await page.locator('section[aria-label="Teammates"]').waitFor({ state: "visible", timeout: 20_000 });
}

async function seedAndWaitBots(page) {
  const seedBtn = page.getByRole("button", { name: "Add starter teammates" }).first();
  await seedBtn.waitFor({ state: "visible", timeout: 10_000 });
  await seedBtn.click();
  await page.locator('section[aria-label="Teammates"]').getByText("@chief").waitFor({ timeout: 15_000 });
  await page.locator('section[aria-label="Teammates"]').getByText("@researcher").waitFor({ timeout: 15_000 });
}

async function main() {
  fs.mkdirSync(SCREENSHOT_DIR, { recursive: true });
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), `tessera-e2e-${RUN_ID}-`));
  const procs = [];
  const secrets = [REDIS_PASS];
  let isoquantKey = null;
  if (LIVE_ISOQUANT) {
    isoquantKey = readEnvValue(path.join(REPO_ROOT, ".env"), "ISOQUANT_API_KEY");
    if (!isoquantKey) {
      throw new Error("ISOQUANT_API_KEY missing in ../.env for --live-isoquant run");
    }
    secrets.push(isoquantKey);
  }

  const mailToken = crypto.randomBytes(24).toString("hex");
  secrets.push(mailToken);
  const mailBridge = createMockMailBridge(mailToken);
  const mockLlm = LIVE_ISOQUANT ? null : createMockLlmServer();
  let browser = null;
  const results = [];
  const record = (name, ok, detail = "") => {
    results.push({ name, ok, detail });
    console.log(`${ok ? "PASS" : "FAIL"}: ${name}${detail ? ` — ${detail}` : ""}`);
  };

  try {
    console.log(`Starting Tessera E2E (${LIVE_ISOQUANT ? "LIVE ISOQUANT" : "MOCK"}) run=${RUN_ID}`);
    const [redisPort, lsPort, httpPort, mcpPort, workerHealthPort, previewPort] =
      await Promise.all([
        getFreePort(),
        getFreePort(),
        getFreePort(),
        getFreePort(),
        getFreePort(),
        getFreePort(),
      ]);

    const mailPort = await mailBridge.listen();
    const llmPort = mockLlm ? await mockLlm.listen() : 0;

    // 1. Start Redis + LocalStack
    runDocker([
      "run",
      "-d",
      "--name",
      REDIS_NAME,
      "-p",
      `127.0.0.1:${redisPort}:6379`,
      "redis:7-alpine",
      "redis-server",
      "--requirepass",
      REDIS_PASS,
    ]);
    runDocker([
      "run",
      "-d",
      "--name",
      LS_NAME,
      "-p",
      `127.0.0.1:${lsPort}:4566`,
      "-e",
      "SERVICES=sqs,s3,dynamodb,kms",
      "-e",
      "AWS_DEFAULT_REGION=us-east-1",
      "localstack/localstack:4.14.0",
    ]);

    await Promise.all([waitForRedis(REDIS_NAME), waitForLocalStack(lsPort)]);
    createAwsResources(LS_NAME);

    const lsEndpoint = `http://127.0.0.1:${lsPort}`;
    const queueUrl = `${lsEndpoint}/000000000000/${QUEUE_NAME}`;
    const redisUri = `redis://:${REDIS_PASS}@127.0.0.1:${redisPort}/0`;
    const origin = `http://localhost:${previewPort}`;

    // 2. Write ephemeral auth-config.json
    const authConfigPath = path.join(tmpDir, "auth-config.json");
    const authConfig = generateAuthConfig({
      origin,
      mailUrl: `http://127.0.0.1:${mailPort}/send`,
      mailToken,
      accessTokenTtlSecs: LIVE_ISOQUANT ? 900 : 5,
      idTokenTtlSecs: LIVE_ISOQUANT ? 900 : 5,
      previewPort,
    });
    fs.writeFileSync(authConfigPath, JSON.stringify(authConfig, null, 2));

    const commonAwsEnv = {
      TESSERA_NO_DOTENV: "1",
      AWS_ACCESS_KEY_ID: "test",
      AWS_SECRET_ACCESS_KEY: "test",
      AWS_REGION: "us-east-1",
      AWS_EC2_METADATA_DISABLED: "true",
      AWS_CONFIG_FILE: "/dev/null",
      AWS_SHARED_CREDENTIALS_FILE: "/dev/null",
      RUN_SQS_S3_ENDPOINT_URL: lsEndpoint,
      RUST_LOG: "info",
    };

    // 3. Spawn tessera-http, tessera-mcp-server, tessera-worker, vite preview
    const httpProc = spawnManaged(
      "http",
      path.join(REPO_ROOT, "target/debug/tessera-http"),
      [],
      {
        cwd: REPO_ROOT,
        secrets,
        env: {
          ...commonAwsEnv,
          AUTH_CONFIG_FILE: authConfigPath,
          INTAKE_PORT: String(httpPort),
        },
      },
    );
    procs.push(httpProc);

    const allowedOrigins = [
      `http://localhost:${previewPort}`,
      `http://127.0.0.1:${previewPort}`,
      `http://localhost:${httpPort}`,
      `http://127.0.0.1:${httpPort}`,
      `http://localhost:${mcpPort}`,
      `http://127.0.0.1:${mcpPort}`,
    ].join(",");

    const mcpEnv = {
      ...commonAwsEnv,
      MCP_SERVER_PORT: String(mcpPort),
      MCP_PUBLIC_URL: `http://localhost:${mcpPort}`,
      OAUTH_ISSUER_URL: origin,
      OAUTH_AUDIENCE: origin,
      OAUTH_JWKS_URL: `http://127.0.0.1:${httpPort}/.well-known/jwks.json`,
      MCP_ALLOWED_ORIGINS: allowedOrigins,
      AUTH_TABLE_NAME: AUTH_TABLE,
      CONTEXT_TABLE: CONTEXT_TABLE,
      ENVELOPE_QUEUE_URL: queueUrl,
      S3_CLAIM_CHECK_BUCKET: CLAIM_BUCKET,
      REDIS_URI: redisUri,
      ROUTINE_MIN_INTERVAL_SECS: "5",
      ROUTINE_POLL_INTERVAL_MS: "1000",
    };
    if (LIVE_ISOQUANT) {
      mcpEnv.INTAKE_ENABLED_PROVIDERS = "isoquant";
      mcpEnv.GENERATION_INFERENCE_ROUTING = ISOQUANT_ROUTING;
    } else {
      mcpEnv.INTAKE_ENABLED_PROVIDERS = "openrouter";
    }
    const mcpProc = spawnManaged(
      "mcp",
      path.join(REPO_ROOT, "target/debug/tessera-mcp-server"),
      [],
      { cwd: REPO_ROOT, secrets, env: mcpEnv },
    );
    procs.push(mcpProc);

    const workerEnv = {
      ...commonAwsEnv,
      WORKER_HEALTH_PORT: String(workerHealthPort),
      ENVELOPE_QUEUE_URL: queueUrl,
      S3_CLAIM_CHECK_BUCKET: CLAIM_BUCKET,
      CONTEXT_TABLE: CONTEXT_TABLE,
      REDIS_URI: redisUri,
      GENERATION_CONCURRENCY: "4",
      FETCH_IMPLICIT_BINDING_ENABLED: LIVE_ISOQUANT ? "off" : "on",
      GENERATION_TOTAL_TIMEOUT_DEFAULT_MS: "60000",
      GENERATION_STREAM_IDLE_TIMEOUT_MS: "30000",
    };
    if (LIVE_ISOQUANT) {
      workerEnv.ISOQUANT_API_KEY = isoquantKey;
      workerEnv.GENERATION_INFERENCE_ROUTING = ISOQUANT_ROUTING;
    } else {
      workerEnv.OPENROUTER_API_KEY = "sk-or-e2e-mock-key";
      workerEnv.OPENROUTER_BASE_URL = `http://127.0.0.1:${llmPort}`;
      workerEnv.OPENROUTER_MODEL = "openai/gpt-4o-mini";
    }
    const workerProc = spawnManaged(
      "worker",
      path.join(REPO_ROOT, "target/debug/tessera-worker"),
      [],
      { cwd: REPO_ROOT, secrets, env: workerEnv },
    );
    procs.push(workerProc);

    const previewProc = spawnManaged(
      "vite",
      path.join(WEB_DIR, "node_modules/.bin/vite"),
      ["preview", "--host", "localhost", "--port", String(previewPort), "--strictPort"],
      {
        cwd: WEB_DIR,
        secrets,
        env: {
          TESSERA_HTTP_URL: `http://127.0.0.1:${httpPort}`,
          TESSERA_MCP_URL: `http://127.0.0.1:${mcpPort}`,
        },
      },
    );
    procs.push(previewProc);

    await Promise.all([
      waitForHttp(`http://127.0.0.1:${httpPort}/readyz`, 40_000, "tessera-http /readyz"),
      waitForHttp(`http://127.0.0.1:${mcpPort}/readyz`, 40_000, "tessera-mcp-server /readyz"),
      waitForHttp(`http://127.0.0.1:${workerHealthPort}/readyz`, 40_000, "tessera-worker /readyz"),
      waitForHttp(`${origin}/`, 20_000, "vite preview"),
    ]);

    // 4. Launch real headless Google Chrome
    browser = await chromium.launch({
      ...(CHROME_PATH ? { executablePath: CHROME_PATH } : {}),
      headless: true,
      args: ["--no-sandbox", "--disable-dev-shm-usage"],
    });
    const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
    const page = await context.newPage();

    const consoleErrors = [];
    const expectedAuth401Count = { n: 0 };
    const unexpectedHttpErrors = [];
    const pageErrors = [];
    const steerResponses = [];
    const apiLog = [];
    page.on("console", (msg) => {
      if (msg.type() === "error") {
        const text = redact(msg.text(), secrets);
        // Browser always logs one resource error for the initial signed-out
        // GET /oauth/session -> 401 probe performed by checkOAuthSession().
        if (
          text === "Failed to load resource: the server responded with a status of 401 (Unauthorized)" &&
          expectedAuth401Count.n > 0
        ) {
          expectedAuth401Count.n -= 1;
          return;
        }
        consoleErrors.push(text);
        console.log(`[browser:error] ${text}`);
      }
    });
    page.on("pageerror", (err) => {
      pageErrors.push(redact(err.message || String(err), secrets));
      console.log(`[browser:pageerror] ${redact(err.message || String(err), secrets)}`);
    });
    page.on("response", (resp) => {
      const url = resp.url();
      const pathname = new URL(url).pathname;
      if (pathname === "/oauth/session" && resp.status() === 401) {
        expectedAuth401Count.n += 1;
        return;
      }
      if (resp.status() >= 400) {
        unexpectedHttpErrors.push(`${resp.request().method()} ${pathname} -> ${resp.status()}`);
        console.log(`[net:err] ${resp.request().method()} ${pathname} -> ${resp.status()}`);
      }
      if (url.includes("/steer") || url.includes("/oauth/token") || url.includes("/messages")) {
        apiLog.push(`${resp.request().method()} ${pathname} -> ${resp.status()}`);
      }
      if (url.includes("/steer") && resp.request().method() === "POST") {
        steerResponses.push({ url, status: resp.status() });
      }
    });

    if (LIVE_ISOQUANT) {
      await signInViaBrowser(page, origin, "live-isoquant@tessera.local", mailBridge);
      await seedAndWaitBots(page);

      // Select @chief and wait for header to switch to @chief
      await page.locator('section[aria-label="Teammates"]').getByText("@chief").click();
      await page.locator("main > header").getByText("@chief").waitFor({ timeout: 10_000 });
      const prompt = "Reply with one short sentence confirming you are online via Isoquant.";
      const composer = page.getByLabel("Message composer");
      await composer.fill(prompt);
      await composer.press("Enter");

      // Wait for user prompt bubble and AI reply to settle (status delivered or non-streaming text)
      const meText = page.getByText(prompt);
      await meText.waitFor({ timeout: 15_000 });

      // Wait for reply to appear and settle
      let settledReply = "";
      let settledError = null;
      const deadline = Date.now() + 90_000;
      while (Date.now() < deadline) {
        const articles = page.locator("article");
        const count = await articles.count();
        const aiTexts = [];
        for (let i = 0; i < count; i += 1) {
          const text = await articles.nth(i).innerText();
          if (!text.includes(prompt) && text.trim().length > 0) {
            aiTexts.push(text.trim());
          }
        }
        const stillStreaming = await page
          .getByText(/Steering active turn|Turn running/i)
          .isVisible()
          .catch(() => false);
        if (aiTexts.length > 0 && !stillStreaming) {
          const candidate = aiTexts[aiTexts.length - 1];
          if (candidate.includes("online") || candidate.includes("Isoquant") || candidate.includes("failed") || candidate.length > 15) {
            await sleep(1500);
            const stillRunning2 = await page
              .getByText(/Steering active turn|Turn running/i)
              .isVisible()
              .catch(() => false);
            if (!stillRunning2) {
              settledReply = candidate.split(/\r?\n/).filter((l) => l.trim()).pop() || candidate;
              break;
            }
          }
        }
        await sleep(500);
      }
      assert.ok(settledReply.length > 0, `Live Isoquant reply did not settle in time. Error=${settledError}`);
      assert.ok(
        !/^failed/i.test(settledReply),
        `Live Isoquant generation failed: ${settledReply}`,
      );

      // Open Activity drawer for screenshot provenance
      const actBtn = page.getByRole("button", { name: "Toggle activity drawer" });
      if ((await actBtn.getAttribute("aria-pressed")) !== "true") {
        await actBtn.click();
      }
      await sleep(400);

      // Reload and assert persisted reply survived
      await page.reload({ waitUntil: "domcontentloaded" });
      await page.locator('section[aria-label="Teammates"]').getByText("@chief").waitFor({ timeout: 20_000 });
      await page.locator('section[aria-label="Teammates"]').getByText("@chief").click();
      await page.locator("main > header").getByText("@chief").waitFor({ timeout: 10_000 });
      await sleep(1200);
      const bodyAfterReload = await page.locator("main").innerText();
      assert.ok(bodyAfterReload.includes(prompt), "Prompt missing after reload in live Isoquant mode");

      const firstSnippet = settledReply.trim().slice(0, 24);
      assert.ok(
        firstSnippet.length >= 6 && bodyAfterReload.includes(firstSnippet),
        `Persisted reply snippet "${firstSnippet}" missing after reload`,
      );
      const actBtn2 = page.getByRole("button", { name: "Toggle activity drawer" });
      if ((await actBtn2.getAttribute("aria-pressed")) !== "true") {
        await actBtn2.click();
      }
      await sleep(400);
      const shotPath = path.join(SCREENSHOT_DIR, "07-live-isoquant-desktop.png");
      await page.screenshot({ path: shotPath, fullPage: true });
      record("Live Isoquant E2E proof", true, `reply="${settledReply.slice(0, 120).replace(/\s+/g, " ")}"`);
      record("Zero console.error / pageerror (live)", consoleErrors.length === 0 && pageErrors.length === 0,
        consoleErrors.length || pageErrors.length ? JSON.stringify({ consoleErrors, pageErrors }) : "");
      if (consoleErrors.length || pageErrors.length) {
        throw new Error(`Browser errors: ${JSON.stringify({ consoleErrors, pageErrors })}`);
      }
      console.log(`Screenshot saved: ${shotPath}`);
      return;
    }

    // ════════════════════════════════════════════════════════════════════════
    // MOCK E2E SUITE — ALL 7 ASSERTIONS
    // ════════════════════════════════════════════════════════════════════════

    // Assertion 1: Auth & zero localStorage tokens
    await signInViaBrowser(
      page,
      origin,
      "usera@tessera.local",
      mailBridge,
      path.join(SCREENSHOT_DIR, "01-auth-desktop.png"),
    );
    const currentUrl = page.url();
    assert.ok(
      !currentUrl.includes("code=") && !currentUrl.includes("token=") && !currentUrl.includes("error="),
      `Unexpected auth params in URL: ${currentUrl}`,
    );
    const localStorageKeys = await page.evaluate(() => Object.keys(localStorage));
    const forbiddenKeys = localStorageKeys.filter((k) =>
      /token|auth|session|jwt|refresh|pkce|secret|code/i.test(k),
    );
    assert.equal(
      forbiddenKeys.length,
      0,
      `Forbidden auth keys in localStorage: ${JSON.stringify(forbiddenKeys)}`,
    );
    record("1. Auth & zero localStorage tokens", true, `localStorageKeys=${JSON.stringify(localStorageKeys)}`);

    // Seed starter teammates via UI button
    await seedAndWaitBots(page);

    // Mint User A & User B API tokens for cross-user isolation + DB verification checks
    const userATokens = await mintTokensViaHttp({
      origin,
      email: "usera@tessera.local",
      previewPort,
      mailBridge,
    });
    const userBTokens = await mintTokensViaHttp({
      origin,
      email: "userb@tessera.local",
      previewPort,
      mailBridge,
    });
    const userAMe = await (await fetchJsonWithRefresh(origin, "/v1/workspace/me", userATokens)).json();
    const userABots = (await (await fetchJsonWithRefresh(origin, "/v1/workspace/bots", userATokens)).json()).bots;
    const chiefBot = userABots.find((b) => b.handle === "chief");
    const researcherBot = userABots.find((b) => b.handle === "researcher");
    assert.ok(chiefBot && researcherBot, "Starter bots @chief and @researcher missing");

    // Assertion 3: Slow streaming + forced 5s id_token expiry + mid-turn steering + reload + DynamoDB persistence
    await page.locator('section[aria-label="Teammates"]').getByText("@chief").click();
    await page.locator("main > header").getByText("@chief").waitFor({ timeout: 10_000 });
    const slowPrompt = "SLOW_STREAM_TEST please summarize workspace status.";
    const composer = page.getByLabel("Message composer");
    await composer.waitFor({ timeout: 10_000 });
    // Send slow prompt and wait for POST /messages -> 202 ack so composer is ready to steer
    const sendAckPromise = page.waitForResponse(
      (resp) => resp.url().includes("/messages") && resp.request().method() === "POST",
      { timeout: 15_000 },
    );
    await composer.fill(slowPrompt);
    await composer.press("Enter");
    const sendAck = await sendAckPromise;
    assert.equal(sendAck.status(), 202, `Expected 202 from sendMessage, got ${sendAck.status()}`);

    // Wait until streaming starts (composer switches to steering mode)
    const steerInput = page.getByLabel("Steer running generation");
    await steerInput.waitFor({ state: "visible", timeout: 15_000 });

    // Open Activity drawer while streaming
    const toggleActivityBtn = page.getByRole("button", { name: "Toggle activity drawer" });
    if ((await toggleActivityBtn.getAttribute("aria-pressed")) !== "true") {
      await toggleActivityBtn.click();
    }
    await page.locator('aside[aria-label="Activity panel"]').waitFor({ state: "visible", timeout: 5_000 });

    // Send a mid-turn steering message from the UI composer
    const streamStartMs = Date.now();
    await steerInput.fill("STEER_LATENCY_FOCUS prioritize p99 latency.");
    const steerBtn = page.getByRole("button", { name: "Send steering instruction" });
    await steerBtn.waitFor({ state: "visible", timeout: 5_000 });
    await page.waitForFunction(
      () => {
        const el = document.querySelector('button[aria-label="Send steering instruction"]');
        return el instanceof HTMLButtonElement && !el.disabled;
      },
      { timeout: 5_000 },
    );
    await steerBtn.click();

    // Wait for steer POST to return HTTP 200
    const steerDeadline = Date.now() + 8_000;
    while (steerResponses.length === 0 && Date.now() < steerDeadline) {
      await sleep(100);
    }
    assert.ok(steerResponses.length >= 1, `No steering POST request observed. apiLog=${JSON.stringify(apiLog)} llmReqs=${JSON.stringify(mockLlm?.requests)} steerVal=${JSON.stringify(await steerInput.inputValue().catch(() => "<gone>"))} mainHasBanner=${await page.locator('[role="alert"]').allTextContents().catch(() => [])}`);
    assert.equal(steerResponses[0].status, 200, `Steering returned HTTP ${steerResponses[0].status}`);

    // Wait a moment so streaming + plan/tool/reasoning are visible, take screenshot 02
    await sleep(3_200);
    await page.screenshot({
      path: path.join(SCREENSHOT_DIR, "02-streaming-desktop.png"),
      fullPage: true,
    });

    // Ensure at least >6.2s elapsed from start of stream to guarantee >5s id_token + access_token expiry/rotation!
    const remainingForExpiry = 6_500 - (Date.now() - streamStartMs);
    if (remainingForExpiry > 0) await sleep(remainingForExpiry);

    // Wait for the streamed reply to complete
    const finalReplyMarker = "Foxtrot persistence confirmed.";
    const streamDoneDeadline = Date.now() + 30_000;
    while (Date.now() < streamDoneDeadline) {
      const mainText = await page.locator("main").innerText();
      const stillRunning = await page
        .getByLabel("Steer running generation")
        .isVisible()
        .catch(() => false);
      if (mainText.includes(finalReplyMarker) && !stillRunning) break;
      await sleep(250);
    }

    // Grab text before reload & reload browser!
    const freshATok = await refreshTokenPair(origin, userATokens);
    const userAThreads = (
      await (await fetchJsonWithRefresh(origin, "/v1/workspace/threads", freshATok)).json()
    ).threads;
    const directThread =
      userAThreads.find(
        (t) =>
          t.kind === "direct" &&
          t.participantBotIds.includes(chiefBot.botId) &&
          t.lastMessagePreview?.includes("SLOW_STREAM_TEST"),
      ) ||
      userAThreads.find(
        (t) => t.kind === "direct" && t.participantBotIds.includes(chiefBot.botId),
      );
    assert.ok(directThread, "Direct thread for @chief not found");
    const threadMsgsBefore = await (
      await fetchJsonWithRefresh(
        origin,
        `/v1/workspace/threads/${encodeURIComponent(directThread.threadId)}/messages`,
        freshATok,
      )
    ).json();
    const slowGenMeta = (threadMsgsBefore.generations || []).find((g) =>
      g.prompt?.includes("SLOW_STREAM_TEST"),
    );
    assert.ok(
      slowGenMeta,
      `Generation metadata for SLOW_STREAM_TEST missing. threads=${JSON.stringify(
        userAThreads.map((t) => ({ id: t.threadId, kind: t.kind, bots: t.participantBotIds, preview: t.lastMessagePreview })),
      )} msgs=${JSON.stringify(threadMsgsBefore)}`,
    );

    // Reload browser page and inspect transcript + Activity drawer
    await page.reload({ waitUntil: "domcontentloaded" });
    await page.locator('section[aria-label="Teammates"]').getByText("@chief").waitFor({ timeout: 15_000 });
    await page.locator('section[aria-label="Teammates"]').getByText("@chief").click();
    await page.locator("main > header").getByText("@chief").waitFor({ timeout: 10_000 });
    await page.locator("main").getByText(finalReplyMarker).waitFor({ timeout: 15_000 });

    // Assert zero duplicate reply text
    const mainTextAfterReload = await page.locator("main").innerText();
    const markerOccurrences = mainTextAfterReload.split(finalReplyMarker).length - 1;
    assert.equal(markerOccurrences, 1, `Expected 1 occurrence of final marker after reload, got ${markerOccurrences}`);
    assert.ok(mainTextAfterReload.includes("Alpha segment ready."), "Missing beginning of streamed reply after reload");

    // Verify exact DynamoDB persistence
    const ddbPk = `tessera:context:${userAMe.agentId}:${directThread.threadId}`;
    const ddbItems = queryDynamoContextItems(LS_NAME, ddbPk);
    const joinedDdbText = (ddbItems.Items || [])
      .map((item) => item.text?.S || "")
      .join("\n");
    assert.ok(joinedDdbText.includes("Alpha segment ready."), "DynamoDB context missing start of reply");
    assert.ok(joinedDdbText.includes(finalReplyMarker), "DynamoDB context missing end of reply");

    // Verify Activity drawer shows Plan / Tool / Reasoning / provenance
    const actBtnReload = page.getByRole("button", { name: "Toggle activity drawer" });
    if ((await actBtnReload.getAttribute("aria-pressed")) !== "true") {
      await actBtnReload.click();
    }
    // Click on the AI bubble to focus it in Activity drawer if needed
    await page.locator("main").getByText(finalReplyMarker).click();
    await sleep(300);
    const activityText = await page.locator('aside[aria-label="Activity panel"]').innerText();
    assert.ok(activityText.includes("generationId"), "Activity drawer missing generationId provenance");
    assert.ok(activityText.includes("delivered"), "Activity drawer missing delivered status");
    assert.ok(
      activityText.includes("register_task") || activityText.includes("report_plan") || activityText.includes("Tool calls"),
      `Activity drawer missing tool section: ${activityText.slice(0, 400)}`,
    );
    assert.ok(
      activityText.includes("Plan steps") || activityText.includes("Inspecting workspace latency"),
      `Activity drawer missing plan section: ${activityText.slice(0, 400)}`,
    );
    const hasReasoningInDrawerOrBubble =
      activityText.includes("Reasoning") || mainTextAfterReload.includes("Step 3:");
    record(
      "3. Slow stream + 5s expiry + steering + reload + DynamoDB + Activity",
      true,
      `steer=${steerResponses[0].status}, markerCount=${markerOccurrences}, ddbItems=${(ddbItems.Items || []).length}, reasoning=${hasReasoningInDrawerOrBubble}, llmTurns=${mockLlm.requests.length}`,
    );

    // Assertion 4: Group chat @mention hop-cap (maxHandoffHops: 2)
    await page.getByRole("button", { name: "New group chat" }).click();
    await page.fill("#group-title", "PingPong Hop Cap");
    const groupDialog = page.getByRole("dialog");
    // Ensure @chief and @researcher (not default @builder) are the 2 participants.
    const builderRow = groupDialog.getByRole("button", { name: /@builder/i });
    if (await builderRow.getByText("Added", { exact: true }).isVisible().catch(() => false)) {
      await builderRow.click();
    }
    const chiefRow = groupDialog.getByRole("button", { name: /@chief/i });
    if (!(await chiefRow.getByText("Added", { exact: true }).isVisible().catch(() => false))) {
      await chiefRow.click();
    }
    const researcherRow = groupDialog.getByRole("button", { name: /@researcher/i });
    if (!(await researcherRow.getByText("Added", { exact: true }).isVisible().catch(() => false))) {
      await researcherRow.click();
    }
    await page.locator("#group-hops").fill("2");
    await page.locator("#group-hops").dispatchEvent("input");
    await page.getByRole("button", { name: "Create group" }).click();
    await page.locator('section[aria-label="Group chats"]').getByText("PingPong Hop Cap").waitFor({ timeout: 10_000 });
    await page.locator('section[aria-label="Group chats"]').getByText("PingPong Hop Cap").click();
    await page.locator("main > header").getByText("PingPong Hop Cap").waitFor({ timeout: 10_000 });

    const groupComposer = page.getByLabel("Message composer");
    await groupComposer.fill("PINGPONG @chief ");
    const groupSendAck = page.waitForResponse(
      (resp) => resp.url().includes("/messages") && resp.request().method() === "POST",
      { timeout: 10_000 },
    );
    await page.getByRole("button", { name: "Send message" }).click();
    const groupSendResp = await groupSendAck;
    assert.equal(groupSendResp.status(), 202, `Expected 202 from group sendMessage, got ${groupSendResp.status()}`);

    // Wait for hop 0, 1, 2 to settle and confirm no hop 3+
    const freshATok2 = await refreshTokenPair(origin, userATokens);
    const allThreads2 = (
      await (await fetchJsonWithRefresh(origin, "/v1/workspace/threads", freshATok2)).json()
    ).threads;
    const groupThread = allThreads2.find((t) => t.title === "PingPong Hop Cap");
    assert.ok(groupThread, "Group thread PingPong Hop Cap not found");
    assert.equal(groupThread.maxHandoffHops, 2, `Expected maxHandoffHops=2, got ${groupThread.maxHandoffHops}`);

    let groupMsgs = null;
    const hopDeadline = Date.now() + 30_000;
    while (Date.now() < hopDeadline) {
      const tok = await refreshTokenPair(origin, userATokens);
      groupMsgs = await (
        await fetchJsonWithRefresh(
          origin,
          `/v1/workspace/threads/${encodeURIComponent(groupThread.threadId)}/messages`,
          tok,
        )
      ).json();
      const gens = groupMsgs.generations || [];
      const deliveredHops = gens.filter((g) => g.status === "delivered").map((g) => g.hop);
      if (deliveredHops.includes(0) && deliveredHops.includes(1) && deliveredHops.includes(2)) {
        await sleep(1_500);
        const tok2 = await refreshTokenPair(origin, userATokens);
        groupMsgs = await (
          await fetchJsonWithRefresh(
            origin,
            `/v1/workspace/threads/${encodeURIComponent(groupThread.threadId)}/messages`,
            tok2,
          )
        ).json();
        break;
      }
      await sleep(400);
    }
    const hops = (groupMsgs?.generations || []).map((g) => g.hop).sort((a, b) => a - b);
    assert.ok(hops.includes(0) && hops.includes(1) && hops.includes(2), `Expected hops 0,1,2, got ${JSON.stringify(hops)}`);
    assert.ok(hops.every((h) => h <= 2), `Handoff hop cap violated! Hops: ${JSON.stringify(hops)}`);
    await page.screenshot({
      path: path.join(SCREENSHOT_DIR, "03-group-chat-desktop.png"),
      fullPage: true,
    });
    record("4. Group chat @mention hop-cap (max=2)", true, `hops=${JSON.stringify(hops)}`);

    // Assertion 5: Routine idempotency + automatic interval tick
    let tokR = await refreshTokenPair(origin, userATokens);
    const createRoutineResp = await fetchJsonWithRefresh(origin, "/v1/workspace/routines", tokR, {
      method: "POST",
      body: JSON.stringify({
        name: "E2E Health Pulse",
        botId: chiefBot.botId,
        threadId: directThread.threadId,
        prompt: "ROUTINE health check",
        intervalSecs: 5,
        enabled: true,
      }),
    });
    assert.equal(createRoutineResp.status, 201, `Create routine failed: ${createRoutineResp.status}`);
    const { routine } = await createRoutineResp.json();

    const run1Resp = await fetchJsonWithRefresh(
      origin,
      `/v1/workspace/routines/${encodeURIComponent(routine.routineId)}/run`,
      tokR,
      { method: "POST" },
    );
    const run2Resp = await fetchJsonWithRefresh(
      origin,
      `/v1/workspace/routines/${encodeURIComponent(routine.routineId)}/run`,
      tokR,
      { method: "POST" },
    );
    assert.equal(run1Resp.status, 202, `Routine run 1 failed: ${run1Resp.status}`);
    assert.equal(run2Resp.status, 202, `Routine run 2 failed: ${run2Resp.status}`);
    const run1 = await run1Resp.json();
    const run2 = await run2Resp.json();
    assert.equal(
      run1.generationId,
      run2.generationId,
      `Duplicate routine trigger produced different generationIds: ${run1.generationId} vs ${run2.generationId}`,
    );

    const listAfterManual = await (
      await fetchJsonWithRefresh(origin, "/v1/workspace/routines", tokR)
    ).json();
    const manualLastRun = listAfterManual.routines.find(
      (r) => r.routineId === routine.routineId,
    )?.lastRunAtMs;
    assert.ok(manualLastRun, "lastRunAtMs should be set after manual trigger");

    // Wait for automatic scheduler tick to advance lastRunAtMs
    let tickedLastRun = manualLastRun;
    const tickDeadline = Date.now() + 14_000;
    while (Date.now() < tickDeadline) {
      await sleep(1_000);
      tokR = await refreshTokenPair(origin, userATokens);
      const listResp = await (
        await fetchJsonWithRefresh(origin, "/v1/workspace/routines", tokR)
      ).json();
      const updated = listResp.routines.find((r) => r.routineId === routine.routineId);
      if (updated?.lastRunAtMs && updated.lastRunAtMs > manualLastRun) {
        tickedLastRun = updated.lastRunAtMs;
        break;
      }
    }
    assert.ok(
      tickedLastRun > manualLastRun,
      `Routine scheduler did not advance lastRunAtMs (manual=${manualLastRun}, latest=${tickedLastRun})`,
    );
    record(
      "5. Routine idempotency + interval tick",
      true,
      `generationId=${run1.generationId}, dup=${run2.duplicate}, advancedByMs=${tickedLastRun - manualLastRun}`,
    );

    // Assertion 2: Cross-user isolation (User B cannot access User A's bot/thread/message/steer/routine)
    const freshB = await refreshTokenPair(origin, userBTokens.refresh_token);
    const isolationChecks = [
      ["PATCH bot", "PATCH", `/v1/workspace/bots/${chiefBot.botId}`, { name: "Hijack" }],
      ["DELETE bot", "DELETE", `/v1/workspace/bots/${chiefBot.botId}`],
      ["PATCH thread", "PATCH", `/v1/workspace/threads/${directThread.threadId}`, { title: "Hijack" }],
      ["DELETE thread", "DELETE", `/v1/workspace/threads/${directThread.threadId}`],
      ["GET messages", "GET", `/v1/workspace/threads/${directThread.threadId}/messages`],
      ["POST message", "POST", `/v1/workspace/threads/${directThread.threadId}/messages`, { prompt: "hi" }],
      ["POST steer", "POST", `/v1/workspace/generations/${slowGenMeta.generationId}/steer`, { text: "hijack" }],
      ["PATCH routine", "PATCH", `/v1/workspace/routines/${routine.routineId}`, { enabled: false }],
      ["DELETE routine", "DELETE", `/v1/workspace/routines/${routine.routineId}`],
      ["POST routine run", "POST", `/v1/workspace/routines/${routine.routineId}/run`],
    ];
    for (const [label, method, urlPath, body] of isolationChecks) {
      const resp = await fetchJsonWithRefresh(origin, urlPath, freshB, {
        method,
        ...(body ? { body: JSON.stringify(body) } : {}),
      });
      assert.ok(
        resp.status === 403 || resp.status === 404,
        `Cross-user isolation failed on ${label}: expected 403/404, got ${resp.status}`,
      );
    }
    record("2. Cross-user isolation", true, `all ${isolationChecks.length} endpoints returned 403/404`);

    // Assertion 6: Keyboard UX & Light Mode & Mobile screenshots
    await page.keyboard.press(process.platform === "darwin" ? "Meta+k" : "Control+k");
    const palette = page.getByRole("dialog", { name: "Command palette" });
    await palette.waitFor({ state: "visible", timeout: 5_000 });
    await page.keyboard.press("ArrowDown");
    await page.keyboard.press("Escape");
    await palette.waitFor({ state: "hidden", timeout: 5_000 });

    // Light mode is default; toggle Dark and back to Light to verify switching.
    await page.getByRole("button", { name: /^Dark$/i }).click();
    await sleep(250);
    await page.getByRole("button", { name: /^Light$/i }).click();
    await sleep(300);
    await page.screenshot({
      path: path.join(SCREENSHOT_DIR, "04-light-desktop.png"),
      fullPage: true,
    });

    // Resize to mobile 390x844
    await page.setViewportSize({ width: 390, height: 844 });
    await page.reload({ waitUntil: "domcontentloaded" });
    await page.getByRole("button", { name: "Open navigation" }).waitFor({ timeout: 15_000 });
    await sleep(400);
    await page.screenshot({
      path: path.join(SCREENSHOT_DIR, "05-mobile.png"),
      fullPage: true,
    });

    // Open mobile sidebar & screenshot
    await page.getByRole("button", { name: "Open navigation" }).click();
    await sleep(350);
    await page.screenshot({
      path: path.join(SCREENSHOT_DIR, "06-mobile-sidebar.png"),
      fullPage: true,
    });
    record("6. Keyboard UX, Light mode & Mobile responsive", true, "⌘K + ArrowDown + Esc + Light + 390x844");

    // Assertion 7: Zero console.error / pageerror / unexpected HTTP >= 400
    if (consoleErrors.length > 0 || pageErrors.length > 0 || unexpectedHttpErrors.length > 0) {
      record(
        "7. Zero console.error / pageerror",
        false,
        JSON.stringify({ consoleErrors, pageErrors, unexpectedHttpErrors }),
      );
      throw new Error(
        `Console/page/HTTP errors detected: ${JSON.stringify({ consoleErrors, pageErrors, unexpectedHttpErrors })}`,
      );
    }
    record("7. Zero console.error / pageerror", true, "0 console errors, 0 page errors, 0 unexpected 4xx/5xx");
  } catch (err) {
    console.error("\nE2E FAILURE:", redact(err.stack || err.message, secrets));
    console.error("\n--- Recent service logs ---");
    for (const p of procs) {
      console.error(p.logs.slice(-25).join("\n"));
    }
    process.exitCode = 1;
  } finally {
    if (browser) await browser.close().catch(() => {});
    for (const p of procs) await stopChild(p);
    await mailBridge.close().catch(() => {});
    if (mockLlm) await mockLlm.close().catch(() => {});
    runDocker(["rm", "-f", REDIS_NAME], { allowFail: true });
    runDocker(["rm", "-f", LS_NAME], { allowFail: true });
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
}

await main();
