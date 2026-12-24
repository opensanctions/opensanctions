import { z } from 'zod'
import { Offset, Timestamp, body } from '../core/schemas.ts'

const DEFAULT_LIMIT = 50
export const MAX_LIMIT = 1000

export const REVIEW_SORTS = ['modified', '-modified', 'random'] as const
export const REVIEW_STATUSES = ['todo', 'accepted'] as const

const Extraction = z.record(z.string(), z.unknown())

export const ReviewDatasetStats = z
  .object({
    dataset: z.string().describe('Dataset name; it need not be in the catalog.'),
    total: z.int().describe("Reviews the dataset's latest run asked for."),
    todo: z.int().describe('Of those, the ones not accepted yet.'),
    accepted: z.int(),
  })
  .meta({ id: 'ReviewDatasetStats', description: 'How far the review of one dataset has got.' })
export type ReviewDatasetStats = z.infer<typeof ReviewDatasetStats>

export const ReviewRow = z
  .object({
    key: z.string().describe('Identifies the review within its dataset.'),
    accepted: z.boolean(),
    modified_at: Timestamp.describe('When a crawler or a reviewer last changed the review.'),
    modified_by: z.string().describe('Name of the account that made that change; `zavod` for the crawler.'),
    source_url: z.string().nullable(),
    source_label: z.string().nullable().describe('What the source document is, e.g. which field of which file.'),
    extracted_data: Extraction.describe('The extraction as it stands, with any corrections.'),
  })
  .meta({ id: 'ReviewRow', description: 'A review as a list shows it, without its source document.' })
export type ReviewRow = z.infer<typeof ReviewRow>

export const Review = ReviewRow.extend({
  dataset: z.string(),
  source_value: z.string().nullable().describe('The source document: its text, or the URL of an image.'),
  source_mime_type: z.string().nullable().describe('How to read `source_value`, e.g. text/html.'),
  extraction_schema: Extraction.describe('The JSON Schema `extracted_data` must match.'),
  original_extraction: Extraction.describe('What the crawler extracted, before any correction.'),
  origin: z.string().describe('What made the original extraction, e.g. a model name.'),
  last_seen_version: z.string().describe('The last run of the dataset that asked for this review.'),
  current: z
    .boolean()
    .describe("Whether the dataset's latest run asked for this review; one it no longer asks for is in no list."),
  related_entities: z.array(z.string()).describe('Ids of the entities the crawler made from this review.'),
}).meta({ id: 'Review', description: 'A review with its source document.' })
export type Review = z.infer<typeof Review>

/** The view of the index of datasets: the text its filter box holds. */
export const ReviewDatasetsView = z.object({ q: z.string().optional() })

export const ReviewListQuery = z.object({
  q: z
    .string()
    .trim()
    .optional()
    .describe(
      'Words that must all appear in the source document, its URL, the name of who last changed the review, ' +
        'the original extraction or the extracted data.',
    ),
  status: z
    .enum(REVIEW_STATUSES, { error: `Parameter status must be one of ${REVIEW_STATUSES.join(', ')}` })
    .optional()
    .describe('todo: not accepted yet; accepted.'),
  sort: z
    .enum(REVIEW_SORTS, { error: `Parameter sort must be one of ${REVIEW_SORTS.join(', ')}` })
    .optional()
    .describe(
      'modified, -modified: by last change, oldest or newest first. random: a new random draw of the matching ' +
        'reviews on every request, to sample them; offset then selects nothing in particular. Defaults to todo ' +
        'first, then oldest.',
    ),
  limit: z.coerce
    .number({ error: 'Parameter limit must be a positive integer' })
    .int({ error: 'Parameter limit must be a positive integer' })
    .min(1, 'Parameter limit must be a positive integer')
    .max(MAX_LIMIT, `Parameter limit must be at most ${MAX_LIMIT}`)
    .default(DEFAULT_LIMIT)
    .meta({ type: 'integer', minimum: 1, maximum: MAX_LIMIT }),
  offset: Offset,
})
export type ReviewListQuery = z.infer<typeof ReviewListQuery>

export const ReviewPage = z
  .object({ total: z.int(), limit: z.int(), offset: z.int(), reviews: z.array(ReviewRow) })
  .meta({ id: 'ReviewPage' })

export const ReviewChanges = body({
  extracted_data: z
    .record(z.string(), z.unknown(), { error: 'Field extracted_data must be a JSON object' })
    .optional()
    .describe("The corrected extraction, whole. It must match the review's `extraction_schema`, with no field the schema does not name."),
  accepted: z
    .boolean({ error: 'Field accepted must be true or false' })
    .optional()
    .describe('true to accept the extraction as it stands or as sent; false to take the acceptance back.'),
})
export type ReviewChanges = z.infer<typeof ReviewChanges>

export const NextReviewQuery = z.object({
  after: z
    .string()
    .min(1, 'Parameter after must not be empty')
    .optional()
    .describe('Key of the review the caller is on. Without it, the answer is the first review to do.'),
})

export const NextReview = z
  .object({ key: z.string().nullable().describe('Key of the next review to do; null when none is left.') })
  .meta({ id: 'NextReview' })
