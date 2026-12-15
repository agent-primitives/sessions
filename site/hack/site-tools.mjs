/** JSON strings are valid YAML double-quoted scalars and escape quotes, backslashes, and controls. */
export function yamlQuote(value) {
  return JSON.stringify(value);
}

function isGitHubLink(href) {
  try {
    const url = new URL(href);
    return url.protocol === "https:" && url.hostname === "github.com";
  } catch {
    return false;
  }
}

export function isUnrewrittenMarkdownLink(attr, href) {
  return attr === "href" && href.includes(".md") && !isGitHubLink(href);
}
