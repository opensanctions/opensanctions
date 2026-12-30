import { parse, stringify } from 'yaml'
import { validateExtraction } from './validate.ts'

/** Write an extraction as the YAML a reviewer edits. */
export function toYaml(data: unknown): string {
  return stringify(data, null, { indent: 2, lineWidth: 0 })
}

/**
 * Read a reviewer's YAML back as an extraction, or say why it cannot be saved.
 *
 * The problems are those a save would be refused for, found with the server's own check, so the editor can say
 * so before anything is sent.
 */
export function readDraft(schema: unknown, text: string): { data?: Record<string, unknown>; problems: string[] } {
  let data: unknown
  try {
    data = parse(text)
  } catch (error) {
    return { problems: [`Not valid YAML: ${error instanceof Error ? error.message.split('\n')[0] : error}`] }
  }
  const problems = validateExtraction(schema, data)
  return problems.length > 0 ? { problems } : { data: data as Record<string, unknown>, problems }
}

/** Count the lines by which a draft differs from the original: the more of those added and those taken away. */
export function changedLines(draft: string, original: string): number {
  const lines = (text: string) => text.split('\n').map((line) => line.trimEnd()).filter((line) => line !== '')
  const left = new Map<string, number>()
  for (const line of lines(original)) left.set(line, (left.get(line) ?? 0) + 1)
  let added = 0
  for (const line of lines(draft)) {
    const count = left.get(line) ?? 0
    if (count > 0) left.set(line, count - 1)
    else added++
  }
  const removed = [...left.values()].reduce((sum, count) => sum + count, 0)
  return Math.max(added, removed)
}
