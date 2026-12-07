// Job id of a stored row, as Go sqliteq (outcome.go jobIDOf).

/** Row's Job ID: the job_id column, else the envelope "id" of a JSON object payload; "" when none. */
export function jobIDOf(onceID: string | null, payload: string): string {
  if (onceID !== null) return onceID
  if (payload[0] !== "{") return ""
  // varmq's envelope of a job with no ID: "id" first and empty. Any parse
  // gives "" too, unless a later key folds to "id"
  if (payload.startsWith(noIDPrefix) && !mayBeIDKey(payload.slice(noIDPrefix.length))) return ""
  return envelopeId(payload)
}

const noIDPrefix = `{"id":""`

// A string that could be key "id": starts i, I or an escape. Conservative; false is exact.
function mayBeIDKey(s: string): boolean {
  for (let i = s.indexOf('"'); i >= 0 && i + 1 < s.length; i = s.indexOf('"', i + 1)) {
    const c = s[i + 1]
    if (c === "i" || c === "I" || c === "\\") return true
  }
  return false
}

const isIDKey = (k: string) => k.length === 2 && (k[0] === "i" || k[0] === "I") && (k[1] === "d" || k[1] === "D")

/**
 * What Go's json.Unmarshal into struct{ID string `json:"id"`} leaves in ID.
 * Keys match "id" in ASCII case; the last matching string key in document
 * order wins; null leaves ID alone; any other value type, or invalid JSON, is
 * an error, which jobIDOf reads as "". Checked against Go 1.27.
 * ponytail: JSON.parse only validates; a hand scan of the top-level keys gives
 * the document order it hides. Swap for a streaming parser if payloads get huge.
 */
function envelopeId(text: string): string {
  try {
    JSON.parse(text)
  } catch {
    return ""
  }
  const ws = /[ \t\n\r]*/y
  const skip = (i: number) => ((ws.lastIndex = i), ws.test(text), ws.lastIndex)
  let id = ""
  let i = skip(1)
  while (text[i] !== "}") {
    const keyEnd = stringEnd(text, i)
    const key = JSON.parse(text.slice(i, keyEnd)) as string
    i = skip(skip(keyEnd) + 1) // past the colon
    const end = valueEnd(text, i)
    if (isIDKey(key)) {
      if (text[i] === '"') id = JSON.parse(text.slice(i, end)) as string
      else if (text.slice(i, end) !== "null") return "" // type error
    }
    i = skip(end)
    if (text[i] === ",") i = skip(i + 1)
  }
  return id
}

// Index after the closing quote of the string at i.
function stringEnd(text: string, i: number): number {
  for (i++; text[i] !== '"'; i++) if (text[i] === "\\") i++
  return i + 1
}

// Index after the JSON value at i (the text is valid JSON).
function valueEnd(text: string, i: number): number {
  const c = text[i]
  if (c === '"') return stringEnd(text, i)
  if (c === "{" || c === "[") {
    let depth = 0
    for (; ; i++) {
      const d = text[i]
      if (d === '"') i = stringEnd(text, i) - 1
      else if (d === "{" || d === "[") depth++
      else if (d === "}" || d === "]") if (--depth === 0) return i + 1
    }
  }
  while (i < text.length && !",} \t\n\r".includes(text[i]!)) i++
  return i
}
