import { z } from 'zod'
import { ROLE_NAMES } from './authz.ts'
import { ApiError } from './errors.ts'

const DEFAULT_LIMIT = 10
const MAX_LIMIT = 50

// `Response.json` serialises dates as ISO 8601 strings, which JSON Schema can't express for z.date() without this meta.
export const Timestamp = z.date().meta({ type: 'string', format: 'date-time' })

/** Parse a `limit` query parameter, falling back to the default and capping at the maximum. */
function parseLimit(value: string | null | undefined): number {
  const limit = Number.parseInt(value ?? '', 10)
  if (!Number.isFinite(limit) || limit < 1) return DEFAULT_LIMIT
  return Math.min(limit, MAX_LIMIT)
}

export const Limit = z
  .string()
  .optional()
  .transform(parseLimit)
  .meta({
    type: 'integer',
    minimum: 1,
    maximum: MAX_LIMIT,
    description:
      `Maximum number of results. Invalid values fall back to ${DEFAULT_LIMIT}; ` +
      `larger values are capped at ${MAX_LIMIT}.`,
  })

/** Describe a JSON request body; a field it does not name is refused, so a misnamed one cannot pass for a change. */
export function body<T extends z.ZodRawShape>(shape: T) {
  return z.strictObject(shape, {
    error: (issue) =>
      issue.code === 'unrecognized_keys'
        ? `Unknown field ${issue.keys.join(', ')}; it takes ${Object.keys(shape).join(', ')}`
        : 'Body must be a JSON object',
  })
}

export function requiredText(field: string) {
  return z.string({ error: `Field ${field} is required` }).trim().min(1, `Field ${field} is required`)
}

export const Offset = z.coerce
  .number({ error: 'Parameter offset must be a non-negative integer' })
  .int({ error: 'Parameter offset must be a non-negative integer' })
  .min(0, 'Parameter offset must be a non-negative integer')
  .default(0)
  .meta({ type: 'integer', minimum: 0, description: 'Number of results to skip, for paging.' })

export const ErrorBody = z
  .object({ error: z.string().describe('Human-readable error message.') })
  .meta({ id: 'Error', description: 'Body of every non-2xx response.' })

/** Parse input with a schema, throwing an `ApiError` that lists what is wrong with it. */
export function parse<T extends z.ZodType>(schema: T, value: unknown): z.output<T> {
  const result = schema.safeParse(value)
  if (result.success) return result.data
  throw new ApiError([...new Set(result.error.issues.map((i) => i.message))].join('; '))
}

/** Parse a JSON request body with a schema. */
export async function parseBody<T extends z.ZodType>(request: Request, schema: T): Promise<z.output<T>> {
  return parse(schema, await request.json().catch(() => null))
}

/** Whether a query parameter's schema reads a list, so that the parameter may be repeated. */
function takesList(field: z.ZodType): boolean {
  if (field instanceof z.ZodOptional || field instanceof z.ZodDefault) return takesList(field.unwrap() as z.ZodType)
  // `z.preprocess` is how a schema gathers a repeated parameter into a list.
  return field instanceof z.ZodArray || (field instanceof z.ZodPipe && field.in instanceof z.ZodTransform)
}

/**
 * Parse query parameters with a schema; a repeated parameter becomes a list.
 *
 * A parameter the schema lacks is refused, and so is one repeated where the schema reads a single value.
 */
export function parseQuery<T extends z.ZodObject>(params: URLSearchParams, schema: T): z.output<T> {
  const known = Object.keys(schema.shape)
  const unknown = [...new Set(params.keys())].filter((key) => !known.includes(key))
  if (unknown.length > 0) {
    const accepted = known.length > 0 ? `it takes ${known.join(', ')}` : 'it takes none'
    throw new ApiError(`Unknown parameter ${unknown.join(', ')}; ${accepted}`)
  }
  const twice = known.filter((key) => params.getAll(key).length > 1 && !takesList(schema.shape[key] as z.ZodType))
  if (twice.length > 0) throw new ApiError(`Parameter ${twice.join(', ')} may be given only once`)
  const values = Object.fromEntries(
    [...new Set(params.keys())].map((key) => {
      const all = params.getAll(key)
      return [key, all.length > 1 ? all : all[0]]
    }),
  )
  return parse(schema, values)
}

export const Me = z
  .object({
    id: z.int(),
    kind: z.enum(['user', 'job']).describe('user: a person who signs in to the web UI; job: an automated caller.'),
    name: z.string().describe('How the account is named wherever an author is shown.'),
    email: z.string().nullable().describe('Users only.'),
    roles: z.array(z.string()),
    permissions: z
      .array(z.string())
      .describe('What the roles add up to, each as `resource:action`, e.g. `plan:write`.'),
    has_secret: z.boolean().describe('Whether the account has an API secret.'),
  })
  .meta({ id: 'Me', description: 'The account making the request.' })
export type Me = z.infer<typeof Me>

export const NewSecret = z
  .object({ secret: z.string().describe('The new API secret. It is shown only this once.') })
  .meta({ id: 'NewSecret' })

const Roles = z
  .array(z.enum(ROLE_NAMES, { error: `A role is one of ${ROLE_NAMES.join(', ')}` }), { error: 'Field roles must be a list' })
  .min(1, 'An account needs at least one role')
  .describe('The roles the account holds. A job cannot hold admin.')

export const AccountView = z
  .object({
    id: z.int(),
    kind: z.enum(['user', 'job']),
    name: z.string(),
    email: z.string().nullable().describe('Users only.'),
    roles: z.array(z.string()),
    disabled: z.boolean().describe('A disabled account is refused everywhere; it is never deleted.'),
    signed_in_at: Timestamp.nullable().describe('When a user last opened the web UI; null for jobs.'),
    created_at: Timestamp,
    updated_at: Timestamp,
    has_secret: z.boolean(),
  })
  .meta({ id: 'Account', description: 'An account as an admin sees it.' })
export type AccountView = z.infer<typeof AccountView>

export const JobCreated = AccountView.extend({
  secret: z.string().describe("The job's API secret. It is shown only this once."),
}).meta({ id: 'JobCreated' })

export const NewJobBody = body({ name: requiredText('name').describe('Unique; must not look like an email.'), roles: Roles })

export const AccountChangesBody = body({
  roles: Roles.optional(),
  disabled: z.boolean({ error: 'Field disabled must be true or false' }).optional(),
})

export const AccountIdParams = z.object({ id: z.int().describe('Account id.') })
