import { expect, it } from "vite-plus/test";

import { PI_COMPATIBILITY_EXTENSION_SOURCE } from "./PiCompatibilityExtension.ts";

it("replaces custom-TUI question tools with RPC dialog methods", () => {
  expect(() =>
    new Function(
      PI_COMPATIBILITY_EXTENSION_SOURCE.replace("export default function", "function"),
    ),
  ).not.toThrow();
  expect(PI_COMPATIBILITY_EXTENSION_SOURCE).toContain('name: "question"');
  expect(PI_COMPATIBILITY_EXTENSION_SOURCE).toContain('name: "questionnaire"');
  expect(PI_COMPATIBILITY_EXTENSION_SOURCE).toContain("ctx.ui.select");
  expect(PI_COMPATIBILITY_EXTENSION_SOURCE).toContain("ctx.ui.input");
  expect(PI_COMPATIBILITY_EXTENSION_SOURCE).toContain("ctx.ui.editor");
  expect(PI_COMPATIBILITY_EXTENSION_SOURCE).not.toContain("ctx.ui.custom");
});
