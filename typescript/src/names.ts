import { createHash } from "node:crypto"

/** Quotes an identifier, doubling inner quotes. */
export function quoteIdent(name: string): string {
  return `"${name.replaceAll('"', '""')}"`
}

/** Lower-cases ASCII letters only, as SQLite compares table names. */
export function foldName(name: string): string {
  return name.replace(/[A-Z]/g, (c) => c.toLowerCase())
}

/** Folder layout: name becomes a file name. Throws on a bad one. */
export function checkName(name: string): void {
  if (name === "") throw new Error("sqliteq: queue name must not be empty")
  if (name.toLowerCase().startsWith("sqlite_")) {
    throw new Error(`sqliteq: queue name "${name}" must not start with sqlite_`)
  }
  if (!/^[A-Za-z0-9._-]+$/.test(name)) {
    throw new Error(`sqliteq: queue name "${name}" may only contain A-Z a-z 0-9 . _ - (or use singleFile)`)
  }
}

/**
 * sqliteq:<h>:fifo|prio:<name>, <h> the first 8 hex digits of the SHA-256 of
 * the file's resolved path: the same in every process (and in Go) on the file.
 */
export function queueId(path: string, name: string, priority: boolean): string {
  const h = createHash("sha256").update(path).digest("hex").slice(0, 8)
  return `sqliteq:${h}:${priority ? "prio" : "fifo"}:${foldName(name)}`
}
