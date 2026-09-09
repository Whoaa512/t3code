import { describe, expect, it } from "vite-plus/test";

import { PiJsonlDecoder } from "./PiRpc.ts";

describe("PiJsonlDecoder", () => {
  it("preserves UTF-8 and JSON line separators across arbitrary chunks", () => {
    const bytes = new TextEncoder().encode(
      `${JSON.stringify({ text: "🐕 one\u2028two\u2029three" })}\n${JSON.stringify({ ok: true })}\n`,
    );
    const decoder = new PiJsonlDecoder();
    const lines: string[] = [];

    for (const byte of bytes) lines.push(...decoder.push(Uint8Array.of(byte)));
    lines.push(...decoder.finish());

    expect(lines.map((line) => JSON.parse(line))).toEqual([
      { text: "🐕 one\u2028two\u2029three" },
      { ok: true },
    ]);
  });

  it("accepts a final un-terminated frame and ignores blank LF frames", () => {
    const decoder = new PiJsonlDecoder();
    expect(decoder.push(new TextEncoder().encode('\n{"one":1}\n{"two"'))).toEqual([
      '{"one":1}',
    ]);
    expect(decoder.push(new TextEncoder().encode(":2}"))).toEqual([]);
    expect(decoder.finish()).toEqual(['{"two":2}']);
  });
});
