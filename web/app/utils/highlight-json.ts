// A tiny JSON syntax highlighter: no dependency, safe to pass to v-html because the input is
// HTML-escaped before any markup is added.

const TOKEN =
  /("(?:\\u[a-fA-F0-9]{4}|\\[^u]|[^\\"])*"(?:\s*:)?|\b(?:true|false)\b|\bnull\b|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)/g

function escapeHtml(s: string): string {
  return s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
}

export interface FormattedBody {
  html: string
  text: string
  isJson: boolean
}

/** Pretty-prints a body as highlighted JSON, or returns it escaped as-is if it isn't JSON. */
export function formatBody(body: string): FormattedBody {
  let text: string
  try {
    text = JSON.stringify(JSON.parse(body), null, 2)
  } catch {
    return { html: escapeHtml(body), text: body, isJson: false }
  }
  const html = escapeHtml(text).replace(TOKEN, (match) => {
    let cls = 'json-number'
    if (match.startsWith('"')) cls = match.trimEnd().endsWith(':') ? 'json-key' : 'json-string'
    else if (match === 'true' || match === 'false') cls = 'json-bool'
    else if (match === 'null') cls = 'json-null'
    return `<span class="${cls}">${match}</span>`
  })
  return { html, text, isJson: true }
}
