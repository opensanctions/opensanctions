import { readFileSync } from 'node:fs'
import path from 'node:path'
import { z } from 'zod'
import { rolesGranting } from './authz.ts'
import type { Permission } from './authz.ts'
import { ErrorBody } from './schemas.ts'

export type Method = 'get' | 'post' | 'put' | 'patch' | 'delete'

export interface Operation {
  method: Method
  path: string
  operationId: string
  /** What the caller must hold. Written only here: routes, server actions and the document all read it. */
  permission: Permission
  tag: string
  summary: string
  description: string
  params?: z.ZodObject
  query?: z.ZodObject
  body?: z.ZodType
  responses: Record<number, { description: string; schema?: z.ZodType }>
}

/**
 * Name an area's operations, so a route or a server action can say which one it is by passing the entry.
 *
 * The key is the operation's id.
 */
export function defineOperations<K extends string>(entries: Record<K, Omit<Operation, 'operationId'>>): Record<K, Operation> {
  const named = {} as Record<K, Operation>
  for (const id of Object.keys(entries) as K[]) named[id] = { ...entries[id], operationId: id }
  return named
}

export interface Tag {
  name: string
  description: string
}

/** The 404 of an operation that looks one thing up. */
export const notFound = (what: string) => ({ description: `${what} not found.`, schema: ErrorBody })

/** The 400 of an operation that takes input. */
export const invalid = { description: 'Invalid request body or parameters.', schema: ErrorBody }

const MAX_SAFE = Number.MAX_SAFE_INTEGER

type JsonSchema = Record<string, unknown>

// z.int() emits the safe-integer range as bounds and z.iso.date() a long regex next to its format: noise to a reader.
function simplify({ jsonSchema }: { jsonSchema: JsonSchema }) {
  if (jsonSchema.minimum === -MAX_SAFE) delete jsonSchema.minimum
  if (jsonSchema.maximum === MAX_SAFE) delete jsonSchema.maximum
  if (jsonSchema.format === 'date') delete jsonSchema.pattern
}

function toJsonSchema(schema: z.ZodType, io: 'input' | 'output'): JsonSchema {
  const json = z.toJSONSchema(schema, { io, unrepresentable: 'any', override: simplify }) as JsonSchema
  delete json.$schema
  delete json.$defs
  return JSON.parse(JSON.stringify(json).replaceAll('"#/$defs/', '"#/components/schemas/'))
}

function schemaRef(schema: z.ZodType, io: 'input' | 'output'): JsonSchema {
  const id = z.globalRegistry.get(schema)?.id
  return id ? { $ref: `#/components/schemas/${id}` } : toJsonSchema(schema, io)
}

function parameters(location: 'path' | 'query', schema: z.ZodObject | undefined): JsonSchema[] {
  if (!schema) return []
  const json = toJsonSchema(schema, 'input')
  const properties = json.properties as Record<string, JsonSchema>
  const required = new Set((json.required as string[] | undefined) ?? [])
  return Object.entries(properties).map(([name, { description, ...property }]) => ({
    name,
    in: location,
    required: location === 'path' || required.has(name),
    ...(description ? { description } : {}),
    schema: property,
  }))
}

function componentSchemas(): Record<string, JsonSchema> {
  const { schemas } = z.toJSONSchema(z.globalRegistry, {
    uri: (id) => `#/components/schemas/${id}`,
    unrepresentable: 'any',
    override: simplify,
  })
  return Object.fromEntries(
    Object.entries(schemas).map(([id, schema]) => {
      const { $schema: _schema, $id: _id, ...rest } = schema as JsonSchema
      return [id, rest]
    }),
  )
}

function operationObject(op: Operation): JsonSchema {
  const responses: Record<string, JsonSchema> = {}
  for (const [status, { description, schema }] of Object.entries(op.responses)) {
    responses[status] = schema
      ? { description, content: { 'application/json': { schema: schemaRef(schema, 'output') } } }
      : { description }
  }
  responses['401'] = { $ref: '#/components/responses/Unauthorized' }
  let requires = 'Open to every account.'
  if (op.permission !== 'any') {
    responses['403'] = { $ref: '#/components/responses/Forbidden' }
    const [resource, action] = op.permission.split(':')
    requires = `Requires ${action} on ${resource}: the role ${rolesGranting(op.permission).join(' or ')}.`
  }
  const params = [...parameters('path', op.params), ...parameters('query', op.query)]
  return {
    operationId: op.operationId,
    tags: [op.tag],
    summary: op.summary,
    description: `${op.description}\n\n${requires}`,
    ...(params.length > 0 ? { parameters: params } : {}),
    ...(op.body
      ? { requestBody: { required: true, content: { 'application/json': { schema: schemaRef(op.body, 'input') } } } }
      : {}),
    responses,
  }
}

/** Build the OpenAPI 3.1 document for the API, with `openapi.md` as its description. */
export function buildOpenApi(operations: Operation[], tags: Tag[]): JsonSchema {
  const paths: Record<string, Record<string, JsonSchema>> = {}
  for (const op of operations) {
    paths[op.path] = { ...paths[op.path], [op.method]: operationObject(op) }
  }
  return {
    openapi: '3.1.0',
    info: {
      title: 'kontrol',
      version: '0.1.0',
      description: readFileSync(path.join(process.cwd(), 'openapi.md'), 'utf8'),
    },
    servers: [{ url: '/' }],
    security: [{ bearer: [] }],
    tags,
    paths,
    components: {
      securitySchemes: {
        bearer: {
          type: 'http',
          scheme: 'bearer',
          description: 'The API secret of a kontrol account; every write is attributed to that account.',
        },
      },
      responses: {
        Unauthorized: {
          description:
            "Missing or unknown API secret, a disabled account, or a user who hasn't signed in to the web UI for over two weeks.",
          content: { 'application/json': { schema: { $ref: '#/components/schemas/Error' } } },
        },
        Forbidden: {
          description: "The account's roles do not grant what the operation requires.",
          content: { 'application/json': { schema: { $ref: '#/components/schemas/Error' } } },
        },
      },
      schemas: componentSchemas(),
    },
  }
}
