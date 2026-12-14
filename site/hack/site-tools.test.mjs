import assert from "node:assert/strict";
import test from "node:test";
import { parse } from "yaml";
import { isUnrewrittenMarkdownLink, yamlQuote } from "./site-tools.mjs";

test("GitHub Markdown links require the exact HTTPS host", () => {
  assert.equal(
    isUnrewrittenMarkdownLink(
      "href",
      "https://github.com/agent-primitives/sessions/blob/main/docs/concepts.md",
    ),
    false,
  );
  assert.equal(
    isUnrewrittenMarkdownLink("href", "https://example.test/github.com/docs/concepts.md"),
    true,
  );
});

test("YAML quoting round-trips quotes, backslashes, and newlines", () => {
  const value = 'A "quoted" C:\\docs path\nwith another line';
  assert.deepEqual(parse(`value: ${yamlQuote(value)}\n`), { value });
});
