import { taskJobId, validTaskName, validWorkflowId } from "@goptics/varmq"

// Workflow fields of a stored item, as Go sqliteq workflowTag (workflow.go).

/** The workflow fields of an item a Submit made. */
export interface WfTag {
  wf: string
  task: string
  undo: boolean
}

const fields = ["id", "wf", "task", "undo"]

// strings.EqualFold onto ASCII names: ASCII case, plus U+017F (long s) as s
// and U+212A (Kelvin) as k, the only non-ASCII letters Unicode folds onto
// ASCII letters.
const fold = (k: string): string => k.replace(/[A-Z]/g, (c) => c.toLowerCase()).replace(/ſ/g, "s").replace(/K/g, "k")

/**
 * The workflow fields of item data when they could come from a Submit (spec
 * 3, wftag): wf and task valid names, undo absent, null or a boolean, and id
 * "wf:<wf>:<task>" (":undo" appended for undo true). A key that differs from
 * id, wf, task or undo only in case makes it a plain job, as Go's
 * encoding/json would read it as that field. null: not a workflow item.
 */
export function workflowTag(data: string): WfTag | null {
  if (data[0] !== "{") return null
  let env: Record<string, unknown>
  try {
    env = JSON.parse(data) as Record<string, unknown>
  } catch {
    return null
  }
  for (const k of Object.keys(env)) if (!fields.includes(k) && fields.includes(fold(k))) return null
  const { id, wf, task } = env
  if (typeof id !== "string" || typeof wf !== "string" || typeof task !== "string") return null
  const undo = Object.hasOwn(env, "undo") ? env.undo : null
  if (undo !== null && typeof undo !== "boolean") return null
  if (!validWorkflowId(wf) || !validTaskName(task)) return null
  const tag = { wf, task, undo: undo === true }
  return id === tagJobId(tag) ? tag : null
}

/** The job id a Submit gives the task or its undo. */
export const tagJobId = (t: WfTag): string => taskJobId(t.wf, t.task) + (t.undo ? ":undo" : "")
