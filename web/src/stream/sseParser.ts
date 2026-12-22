/**
 * Pure incremental Server-Sent Events (SSE) parser.
 *
 * Handles arbitrary UTF-8 chunk splits, CRLF / CR / LF line endings,
 * multi-line `data:` fields, frames with or without `id:`, and `:` comments.
 */

export interface SseFrame {
  event: string;
  id: string | null;
  data: string;
  retryMs?: number;
}

export class SseParser {
  private buffer = "";
  private eventType = "message";
  private lastId: string | null = null;
  private dataLines: string[] = [];
  private retryMs: number | undefined = undefined;
  private hasField = false;

  push(chunk: string): SseFrame[] {
    if (!chunk) return [];
    this.buffer += chunk;
    const frames: SseFrame[] = [];

    let lineStart = 0;
    while (lineStart < this.buffer.length) {
      const nlIdx = this.findLineEnd(this.buffer, lineStart);
      if (nlIdx === -1) break;

      const line = this.buffer.slice(lineStart, nlIdx.end);
      lineStart = nlIdx.next;

      const frame = this.processLine(line);
      if (frame) frames.push(frame);
    }

    this.buffer = this.buffer.slice(lineStart);
    return frames;
  }

  flush(): SseFrame[] {
    const frames: SseFrame[] = [];
    if (this.buffer.length > 0) {
      const frame = this.processLine(this.buffer);
      if (frame) frames.push(frame);
      this.buffer = "";
    }
    const trailing = this.dispatchFrame();
    if (trailing) frames.push(trailing);
    return frames;
  }

  reset(): void {
    this.buffer = "";
    this.eventType = "message";
    this.lastId = null;
    this.dataLines = [];
    this.retryMs = undefined;
    this.hasField = false;
  }

  private findLineEnd(text: string, from: number): { end: number; next: number } | -1 {
    for (let i = from; i < text.length; i += 1) {
      const ch = text.charCodeAt(i);
      if (ch === 10 /* \n */) {
        return { end: i, next: i + 1 };
      }
      if (ch === 13 /* \r */) {
        if (i + 1 === text.length) {
          // Wait for the next chunk in case a \n completes a CRLF split.
          return -1;
        }
        if (text.charCodeAt(i + 1) === 10) {
          return { end: i, next: i + 2 };
        }
        return { end: i, next: i + 1 };
      }
    }
    return -1;
  }

  private processLine(line: string): SseFrame | null {
    if (line === "") {
      return this.dispatchFrame();
    }
    // Comment / keepalive line.
    if (line.startsWith(":")) {
      return null;
    }

    const colonIdx = line.indexOf(":");
    const field = colonIdx === -1 ? line : line.slice(0, colonIdx);
    let value = colonIdx === -1 ? "" : line.slice(colonIdx + 1);
    if (value.startsWith(" ")) {
      value = value.slice(1);
    }

    if (field === "event") {
      this.eventType = value || "message";
      this.hasField = true;
    } else if (field === "data") {
      this.dataLines.push(value);
      this.hasField = true;
    } else if (field === "id") {
      if (!value.includes("\0")) {
        this.lastId = value || null;
        this.hasField = true;
      }
    } else if (field === "retry") {
      if (/^[0-9]+$/.test(value)) {
        this.retryMs = Number(value);
        this.hasField = true;
      }
    }

    return null;
  }

  private dispatchFrame(): SseFrame | null {
    if (!this.hasField || this.dataLines.length === 0) {
      this.eventType = "message";
      this.lastId = null;
      this.dataLines = [];
      this.retryMs = undefined;
      this.hasField = false;
      return null;
    }

    const frame: SseFrame = {
      event: this.eventType,
      id: this.lastId,
      data: this.dataLines.join("\n"),
      ...(this.retryMs !== undefined ? { retryMs: this.retryMs } : {}),
    };

    this.eventType = "message";
    this.lastId = null;
    this.dataLines = [];
    this.retryMs = undefined;
    this.hasField = false;
    return frame;
  }
}
