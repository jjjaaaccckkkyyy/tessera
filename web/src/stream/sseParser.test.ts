import { describe, expect, it } from "vitest";
import { SseParser } from "./sseParser";

describe("SseParser", () => {
  it("parses frames split across arbitrary chunk boundaries", () => {
    const parser = new SseParser();
    expect(parser.push("eve")).toEqual([]);
    expect(parser.push("nt: pl")).toEqual([]);
    expect(parser.push("an\nid: 1700")).toEqual([]);
    expect(parser.push("000001000-0\nda")).toEqual([]);
    expect(parser.push('ta: {"generationId":"g1","text":"hi"}\n')).toEqual([]);

    const frames = parser.push("\n");
    expect(frames).toEqual([
      {
        event: "plan",
        id: "1700000001000-0",
        data: '{"generationId":"g1","text":"hi"}',
      },
    ]);
  });

  it("handles CRLF line endings including split across chunks", () => {
    const parser = new SseParser();
    expect(parser.push("event: delta\r")).toEqual([]);
    expect(parser.push('\ndata: {"generationId":"g1","text":"a"}\r')).toEqual([]);
    expect(parser.push("\n\r")).toEqual([]);
    const frames = parser.push("\n");
    expect(frames).toEqual([
      {
        event: "delta",
        id: null,
        data: '{"generationId":"g1","text":"a"}',
      },
    ]);
  });

  it("joins multi-line data fields with newline", () => {
    const parser = new SseParser();
    const frames = parser.push(
      "event: message\ndata: line one\ndata: line two\ndata: line three\n\n",
    );
    expect(frames).toEqual([
      {
        event: "message",
        id: null,
        data: "line one\nline two\nline three",
      },
    ]);
  });

  it("handles ephemeral frames without id and resets id between frames", () => {
    const parser = new SseParser();
    const frames = parser.push(
      'event: plan\nid: 100-0\ndata: {"generationId":"g1","text":"step"}\n\n' +
        'event: delta\ndata: {"generationId":"g1","text":"chunk"}\n\n',
    );
    expect(frames).toHaveLength(2);
    expect(frames[0].id).toBe("100-0");
    expect(frames[1].id).toBeNull();
    expect(frames[1].event).toBe("delta");
  });

  it("ignores comment/keepalive lines and parses retry directive", () => {
    const parser = new SseParser();
    const frames = parser.push(
      ": keepalive\n: ping\nretry: 1500\nevent: delta\ndata: ok\n\n",
    );
    expect(frames).toEqual([
      {
        event: "delta",
        id: null,
        data: "ok",
        retryMs: 1500,
      },
    ]);
  });
});
