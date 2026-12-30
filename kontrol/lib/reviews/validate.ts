import { compileSchema } from 'json-schema-library'
import type { JsonSchema } from 'json-schema-library'

type Node = Record<string, unknown>

const isNode = (value: unknown): value is Node => typeof value === 'object' && value !== null && !Array.isArray(value)

/** Keywords holding one schema, a list of schemas, or schemas by name. */
const ONE = ['items', 'additionalProperties', 'not', 'if', 'then', 'else', 'contains', 'propertyNames']
const LIST = ['anyOf', 'oneOf', 'allOf', 'prefixItems']
const NAMED = ['properties', '$defs', 'definitions', 'patternProperties', 'dependentSchemas']

/**
 * Copy a schema so that an object allows only the properties it names, unless it says what else it allows.
 *
 * A crawler's schema leaves this open, and its model then drops a misspelt field without a word.
 */
function closed(schema: unknown): unknown {
  if (!isNode(schema)) return schema
  const copy: Node = { ...schema }
  for (const key of ONE) if (key in copy) copy[key] = closed(copy[key])
  for (const key of LIST) if (Array.isArray(copy[key])) copy[key] = copy[key].map(closed)
  for (const key of NAMED) {
    const named = copy[key]
    if (isNode(named)) copy[key] = Object.fromEntries(Object.entries(named).map(([name, sub]) => [name, closed(sub)]))
  }
  if (isNode(copy.properties) && !('additionalProperties' in copy)) copy.additionalProperties = false
  return copy
}

/**
 * Say what is wrong with an extraction, given the JSON Schema its crawler expects; nothing when it fits.
 *
 * Use it before saving a correction, and in the editor for early feedback: a crawler fails on data that does not
 * match, so none may be stored. A field the schema does not name is a problem too, though the schema alone would
 * let it pass.
 */
export function validateExtraction(schema: unknown, data: unknown): string[] {
  const { errors } = compileSchema(closed(schema) as JsonSchema).validate(data)
  return [...new Set(errors.map((error) => error.message))]
}
