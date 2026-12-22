import { readFileSync } from 'node:fs'
import path from 'node:path'
import { z } from 'zod'
import {
  AliasBody,
  AliasQuery,
  Company,
  Customer,
  CustomerDetail,
  DatasetDetail,
  DeliveredDataset,
  DeliveredQuery,
  ErrorBody,
  IssueDetail,
  LimitQuery,
  LookupQuery,
  MergeBody,
  MoveBody,
  NameBody,
  Signal,
  SignalBody,
  SignalChangesBody,
  SignalListQuery,
  SignalPage,
  SourceDetail,
  SourceFacets,
  SourceListQuery,
  SourcePage,
  SourceSummary,
  SyncResult,
  Territory,
  TerritoryBody,
  UnlinkedPage,
  UnlinkedQuery,
} from './schemas.ts'

export type Method = 'get' | 'post' | 'put' | 'patch' | 'delete'

export interface Operation {
  method: Method
  path: string
  operationId: string
  tag: string
  summary: string
  description: string
  params?: z.ZodObject
  query?: z.ZodObject
  body?: z.ZodType
  responses: Record<number, { description: string; schema?: z.ZodType }>
}

const TAGS = [
  {
    name: 'Sources',
    description: 'Find, create, rename, merge and confirm sources, and edit their aliases and territories.',
  },
  { name: 'Links', description: 'Find the source of a dataset or issue, and move them between sources.' },
  { name: 'Customers', description: 'HubSpot companies and the signals recorded, corrected and removed for them.' },
  { name: 'System', description: 'Catalog and GitHub sync, and this spec.' },
]

const SourceIdParams = z.object({
  id: z.int().describe("Source id. A tombstone's id resolves to the source it was merged into."),
})
const SourceList = z.array(SourceSummary)
const SignalIdParams = z.object({ id: z.int().describe('Signal id, as returned by any endpoint that lists signals.') })
const TerritoryCode = z
  .string()
  .describe('Territory code, as in https://data.opensanctions.org/meta/territories.json, e.g. de or gb-sct.')

const notFound = (what: string) => ({ description: `${what} not found.`, schema: ErrorBody })
const invalid = { description: 'Invalid request body or parameters.', schema: ErrorBody }
const hubspotDown = { description: 'HubSpot is not configured on this server.', schema: ErrorBody }

/** Every API operation; `npm run check-openapi` keeps this in step with the route files. */
export const operations: Operation[] = [
  {
    method: 'get',
    path: '/api/sources',
    operationId: 'listSources',
    tag: 'Sources',
    summary: 'List sources',
    description:
      'Pages through all sources except tombstones. Different filters must all match; repeated label or ' +
      'territory values match any of them. Use status=untracked or status=pending to prioritise, and stub=true ' +
      "for stubs. To match a customer's wording to a source, use the lookup instead.",
    query: SourceListQuery,
    responses: { 200: { description: 'One page of sources.', schema: SourcePage }, 400: invalid },
  },
  {
    method: 'get',
    path: '/api/sources/facets',
    operationId: 'getSourceFacets',
    tag: 'Sources',
    summary: 'Count sources by status, label and territory',
    description:
      'The counts behind the filters of the source list, plus the length of the catalog linking queue and the ' +
      'time of the last sync. Use it for an overview before choosing filters.',
    responses: { 200: { description: 'The counts.', schema: SourceFacets } },
  },
  {
    method: 'get',
    path: '/api/sources/{id}',
    operationId: 'getSource',
    tag: 'Sources',
    summary: 'Get a source with everything linked to it',
    description:
      'Everything linked to a source, the tombstones merged into it, and the history of both. Read it before ' +
      'merging, splitting or recording signals on a source you have not looked at yet.',
    params: SourceIdParams,
    responses: { 200: { description: 'The source.', schema: SourceDetail }, 404: notFound('Source') },
  },
  {
    method: 'post',
    path: '/api/sync',
    operationId: 'sync',
    tag: 'System',
    summary: 'Mirror the catalogs and planning issues',
    description:
      'Upserts the datasets (not collections) of the OpenSanctions and KYB catalogs and all planning issues, ' +
      'creates a source for every dataset or issue that has none (stubs for datasets), links each source to the ' +
      "publisher countries of its datasets, and recomputes every source's status and search text. It never " +
      'changes existing links, so it is safe to run at any time. Takes a while; run it before intake if the data ' +
      'may be stale.',
    responses: {
      200: { description: 'Counts of what was seen and created.', schema: SyncResult },
      409: { description: 'Another sync, started from the API or the web UI, is still running.', schema: ErrorBody },
    },
  },
  {
    method: 'get',
    path: '/api/sources/lookup',
    operationId: 'lookupSources',
    tag: 'Sources',
    summary: 'Look up sources by free text',
    description:
      'Returns the sources, best first, where some run of words in the search text closely resembles the whole ' +
      "query. For each requested item, try the customer's wording, the publisher's name and acronym, hostnames " +
      'from any URL, and spelling, language and abbreviation variants, one query each. An empty list means no ' +
      'close match, not that the source is unknown. Scores rank results but are not a confidence level: short ' +
      'or generic queries score high against many sources.',
    query: LookupQuery,
    responses: { 200: { description: 'Matching sources with a score.', schema: SourceList }, 400: invalid },
  },
  {
    method: 'post',
    path: '/api/sources',
    operationId: 'createSource',
    tag: 'Sources',
    summary: 'Create a source',
    description:
      'Creates an untracked, non-stub source with no links. Use it only when lookups found nothing that fits, ' +
      'or as the first step of a split.',
    body: NameBody,
    responses: { 201: { description: 'The new source.', schema: SourceSummary }, 400: invalid },
  },
  {
    method: 'patch',
    path: '/api/sources/{id}',
    operationId: 'renameSource',
    tag: 'Sources',
    summary: 'Rename a source',
    description:
      'Use it when the name the sync derived from a dataset or issue title is unclear; to record a name a ' +
      'customer used, add an alias instead.',
    params: SourceIdParams,
    body: NameBody,
    responses: {
      200: { description: 'The renamed source.', schema: SourceSummary },
      400: invalid,
      404: notFound('Source'),
    },
  },
  {
    method: 'get',
    path: '/api/sources/{id}/similar',
    operationId: 'listSimilarSources',
    tag: 'Sources',
    summary: 'List sources similar to a source',
    description:
      "Other sources that share words with this one's search text, best first. Words count more the rarer they " +
      'are, so sources sharing only common words like "list" or "sanctions" are left out. Use it to find ' +
      'duplicates: for a stub before merging or confirming it, and for a source picked during intake.',
    params: SourceIdParams,
    query: LimitQuery,
    responses: { 200: { description: 'Similar sources with a score.', schema: SourceList }, 404: notFound('Source') },
  },
  {
    method: 'post',
    path: '/api/sources/{id}/aliases',
    operationId: 'addSourceAlias',
    tag: 'Sources',
    summary: 'Add an alias to a source',
    description:
      "Adds the alias to the search text, so later lookups find the source by it. Never add the customer's own " +
      'hostnames, country names, generic words or descriptive prose: they make unrelated sources match. Adding ' +
      'an existing alias is a no-op.',
    params: SourceIdParams,
    body: AliasBody,
    responses: {
      200: { description: 'The source.', schema: SourceSummary },
      400: invalid,
      404: notFound('Source'),
    },
  },
  {
    method: 'delete',
    path: '/api/sources/{id}/aliases',
    operationId: 'removeSourceAlias',
    tag: 'Sources',
    summary: 'Remove an alias from a source',
    description:
      'Removes an alias added by mistake and rebuilds the search text. The alias goes in the query string, ' +
      'since aliases may contain slashes.',
    params: SourceIdParams,
    query: AliasQuery,
    responses: {
      200: { description: 'The source.', schema: SourceSummary },
      400: invalid,
      404: notFound('Source or alias'),
    },
  },
  {
    method: 'post',
    path: '/api/sources/{id}/territories',
    operationId: 'addSourceTerritory',
    tag: 'Sources',
    summary: 'Add a territory to a source',
    description:
      'Records that a jurisdiction publishes the source, for sources whose territories the sync cannot derive ' +
      'from datasets. Adding a linked territory again is a no-op.',
    params: SourceIdParams,
    body: TerritoryBody,
    responses: {
      200: { description: 'All territories of the source.', schema: z.array(Territory) },
      400: { description: 'Invalid body, or an unknown territory code.', schema: ErrorBody },
      404: notFound('Source'),
      503: { description: 'The territory list could not be loaded to check the code.', schema: ErrorBody },
    },
  },
  {
    method: 'delete',
    path: '/api/sources/{id}/territories/{code}',
    operationId: 'removeSourceTerritory',
    tag: 'Sources',
    summary: 'Remove a territory from a source',
    description:
      "Unlinks a territory recorded by mistake. The publisher country of one of the source's datasets cannot be " +
      'removed, since the next sync would link it again.',
    params: SourceIdParams.extend({ code: TerritoryCode }),
    responses: {
      204: { description: 'The territory was unlinked.' },
      404: notFound('Source or territory link'),
      409: { description: 'A linked dataset is published in this territory.', schema: ErrorBody },
    },
  },
  {
    method: 'post',
    path: '/api/sources/{id}/merge',
    operationId: 'mergeSources',
    tag: 'Sources',
    summary: 'Merge sources into a source',
    description:
      'The path names the surviving source; the body lists the sources that become tombstones. Moves every ' +
      'dataset, issue, signal, territory and alias of the listed sources onto the survivor, which keeps its name ' +
      'and stops being a stub. Use it when sources describe the same publication, after the human agreed.',
    params: z.object({ id: z.int().describe('Id of the surviving source; must not be a tombstone.') }),
    body: MergeBody,
    responses: {
      200: { description: 'The surviving source.', schema: SourceSummary },
      400: {
        description: 'Invalid body, or a listed source is unknown, a tombstone or the target.',
        schema: ErrorBody,
      },
      404: notFound('Target source'),
    },
  },
  {
    method: 'post',
    path: '/api/sources/{id}/confirm',
    operationId: 'confirmSource',
    tag: 'Sources',
    summary: 'Confirm a stub as a source',
    description:
      'Clears the stub flag of a stub that duplicates no other source, after the human agreed. Confirming a ' +
      'non-stub source changes nothing.',
    params: SourceIdParams,
    responses: { 200: { description: 'The source.', schema: SourceSummary }, 404: notFound('Source') },
  },
  {
    method: 'get',
    path: '/api/datasets/{name}',
    operationId: 'getDataset',
    tag: 'Links',
    summary: 'Get a dataset and its source',
    description:
      'Use it instead of the lookup when a request names an OpenSanctions dataset, e.g. a vendor file listing ' +
      'dataset names.',
    params: z.object({ name: z.string().describe('Catalog dataset name, e.g. us_ofac_sdn.') }),
    responses: { 200: { description: 'The dataset.', schema: DatasetDetail }, 404: notFound('Dataset') },
  },
  {
    method: 'get',
    path: '/api/datasets/unlinked',
    operationId: 'listUnlinkedDatasets',
    tag: 'Links',
    summary: 'List datasets whose source is a stub',
    description:
      'The catalog linking queue, newest first. For each dataset, list the sources similar to its stub, then ' +
      'merge the stub into the right one or confirm it, after the human agreed.',
    query: UnlinkedQuery,
    responses: { 200: { description: 'One page of unlinked datasets.', schema: UnlinkedPage }, 400: invalid },
  },
  {
    method: 'get',
    path: '/api/datasets/delivered',
    operationId: 'listDeliveredDatasets',
    tag: 'Customers',
    summary: 'List recently published datasets that customers asked for',
    description:
      'Datasets that are not deprecated and were published in the last days, newest first, with the customers ' +
      'who asked for their source: who to tell. The response names customers: never copy it into GitHub.',
    query: DeliveredQuery,
    responses: {
      200: { description: 'Delivered datasets.', schema: z.array(DeliveredDataset) },
      400: invalid,
    },
  },
  {
    method: 'get',
    path: '/api/issues/{number}',
    operationId: 'getIssue',
    tag: 'Links',
    summary: 'Get an issue and its source',
    description:
      "The issue's state and labels are as of the last sync. Use it when a request or a note refers to a " +
      'planning issue.',
    params: z.object({ number: z.int().describe('Planning issue number.') }),
    responses: { 200: { description: 'The issue.', schema: IssueDetail }, 404: notFound('Issue') },
  },
  {
    method: 'put',
    path: '/api/datasets/{name}/source',
    operationId: 'moveDataset',
    tag: 'Links',
    summary: 'Move a dataset to a source',
    description:
      'The target stops being a stub; the old source keeps its other links. Use it to fix a wrong link or to ' +
      'split a source.',
    params: z.object({ name: z.string().describe('Catalog dataset name, e.g. us_ofac_sdn.') }),
    body: MoveBody,
    responses: {
      200: { description: 'The source the dataset now belongs to.', schema: SourceSummary },
      400: invalid,
      404: notFound('Dataset or target source'),
    },
  },
  {
    method: 'put',
    path: '/api/issues/{number}/source',
    operationId: 'moveIssue',
    tag: 'Links',
    summary: 'Move an issue to a source',
    description:
      'The target stops being a stub; the old source keeps its other links. Use it to fix a wrong link, to split ' +
      'a source, or to attach a newly filed issue to the source it was filed for.',
    params: z.object({ number: z.int().describe('Planning issue number.') }),
    body: MoveBody,
    responses: {
      200: { description: 'The source the issue now belongs to.', schema: SourceSummary },
      400: invalid,
      404: notFound('Issue or target source'),
    },
  },
  {
    method: 'get',
    path: '/api/companies/lookup',
    operationId: 'lookupCompanies',
    tag: 'Customers',
    summary: 'Look up HubSpot companies',
    description:
      "Returns companies already cached here first, then searches HubSpot and caches its results; a query of " +
      'digits fetches that HubSpot company id, and a query shorter than three characters searches the cache only. ' +
      "HubSpot has duplicate and incomplete company records: prefer the one whose domain matches the customer's, " +
      'and confirm the pick with the human.',
    query: LookupQuery.extend({ q: LookupQuery.shape.q.describe('Company name or domain.') }),
    responses: {
      200: { description: 'Matching companies.', schema: z.array(Company) },
      400: invalid,
      503: hubspotDown,
    },
  },
  {
    method: 'get',
    path: '/api/signals',
    operationId: 'listSignals',
    tag: 'Customers',
    summary: 'List signals',
    description:
      'Pages through signals, newest request first. The response names customers: never copy it into GitHub.',
    query: SignalListQuery,
    responses: { 200: { description: 'One page of signals.', schema: SignalPage }, 400: invalid },
  },
  {
    method: 'post',
    path: '/api/signals',
    operationId: 'createSignal',
    tag: 'Customers',
    summary: 'Record a customer request for a source',
    description:
      'Only for real customer requests, once the human agreed on the source. Each call adds a new signal; there ' +
      'is no de-duplication. A company not yet cached is fetched from HubSpot.',
    body: SignalBody,
    responses: {
      201: { description: 'The recorded signal.', schema: Signal },
      400: invalid,
      404: notFound('Source or company'),
      503: hubspotDown,
    },
  },
  {
    method: 'patch',
    path: '/api/signals/{id}',
    operationId: 'updateSignal',
    tag: 'Customers',
    summary: 'Correct a recorded signal',
    description:
      'Fixes a wrong source, company, note, url or date, once the human agreed on the correction. Records who ' +
      'made the change and when.',
    params: SignalIdParams,
    body: SignalChangesBody,
    responses: {
      200: { description: 'The corrected signal.', schema: Signal },
      400: invalid,
      404: notFound('Signal, source or company'),
      503: hubspotDown,
    },
  },
  {
    method: 'delete',
    path: '/api/signals/{id}',
    operationId: 'deleteSignal',
    tag: 'Customers',
    summary: 'Remove a recorded signal',
    description:
      'Deletes a signal that should never have been recorded (a duplicate, or not a real customer request), ' +
      'after the human agreed. To fix a wrong field, correct the signal instead.',
    params: SignalIdParams,
    responses: { 204: { description: 'The signal was deleted.' }, 404: notFound('Signal') },
  },
  {
    method: 'get',
    path: '/api/customers',
    operationId: 'listCustomers',
    tag: 'Customers',
    summary: 'List customers and their signals',
    description:
      "Every company with at least one signal, with its signals and their sources' status. Reads kontrol's copy " +
      'of HubSpot and never calls HubSpot. The response names customers: never copy it into GitHub.',
    responses: { 200: { description: 'Customers, by name.', schema: z.array(Customer) } },
  },
  {
    method: 'get',
    path: '/api/customers/{id}',
    operationId: 'getCustomer',
    tag: 'Customers',
    summary: 'Get one customer and what they asked for',
    description:
      'Use it to see what a customer already asked for, or to tell them which requests are now published. Reads ' +
      "kontrol's copy of HubSpot and never calls HubSpot; a company found by the company lookup but without " +
      'signals has an empty signal list. The response names the customer: never copy it into GitHub.',
    params: z.object({ id: z.string().describe('HubSpot company id (digits only).') }),
    responses: {
      200: { description: 'The customer.', schema: CustomerDetail },
      404: notFound('Company'),
    },
  },
  {
    method: 'get',
    path: '/api/openapi',
    operationId: 'getOpenApi',
    tag: 'System',
    summary: 'Get this OpenAPI document',
    description: 'Returns this document, including the explanation of the model, workflows and rules.',
    responses: { 200: { description: 'The OpenAPI 3.1 document.', schema: z.object({}).loose() } },
  },
]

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
  const params = [...parameters('path', op.params), ...parameters('query', op.query)]
  return {
    operationId: op.operationId,
    tags: [op.tag],
    summary: op.summary,
    description: op.description,
    ...(params.length > 0 ? { parameters: params } : {}),
    ...(op.body
      ? { requestBody: { required: true, content: { 'application/json': { schema: schemaRef(op.body, 'input') } } } }
      : {}),
    responses,
  }
}

/** Build the OpenAPI 3.1 document for the API, with `openapi.md` as its description. */
export function buildOpenApi(): JsonSchema {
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
    tags: TAGS,
    paths,
    components: {
      securitySchemes: {
        bearer: {
          type: 'http',
          scheme: 'bearer',
          description: 'The personal API token of a kontrol user; every write is attributed to that user.',
        },
      },
      responses: {
        Unauthorized: {
          description:
            "Missing or unknown API token, or the token's user hasn't signed in to the web UI for over three days.",
          content: { 'application/json': { schema: { $ref: '#/components/schemas/Error' } } },
        },
      },
      schemas: componentSchemas(),
    },
  }
}
