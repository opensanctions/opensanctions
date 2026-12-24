import { z } from 'zod'
import type { Tag } from '../core/openapi.ts'
import { defineOperations, invalid, notFound } from '../core/openapi.ts'
import { ErrorBody } from '../core/schemas.ts'
import {
  NextReview,
  NextReviewQuery,
  Review,
  ReviewChanges,
  ReviewDatasetStats,
  ReviewListQuery,
  ReviewPage,
} from './schemas.ts'

export const tags: Tag[] = [
  {
    name: 'Reviews',
    description:
      'Extraction results that a crawler wants a person to check: each review holds a source document and what ' +
      'was extracted from it. The crawler uses an extraction on its next run once it is accepted.',
  },
]

const DatasetParams = z.object({ dataset: z.string().describe('Dataset name, e.g. us_sec_litigation.') })
const ReviewParams = DatasetParams.extend({ key: z.string().describe('Key of the review within the dataset.') })
const zavodDown = { description: "zavod's database is unavailable or has changed shape.", schema: ErrorBody }

/** The reviews operations. */
export const ops = defineOperations({
  listReviewDatasets: {
    method: 'get',
    path: '/api/reviews/datasets',
    permission: 'review:read',
    tag: 'Reviews',
    summary: 'Count reviews by dataset',
    description:
      'Every dataset whose crawler asks for reviews, with how many its latest run asked for and how many of ' +
      'those are still to do; the dataset with most to do first. Not paged: there are few.',
    responses: { 200: { description: 'The counts.', schema: z.array(ReviewDatasetStats) }, 503: zavodDown },
  },
  listReviews: {
    method: 'get',
    path: '/api/reviews/datasets/{dataset}/reviews',
    permission: 'review:read',
    tag: 'Reviews',
    summary: "List a dataset's reviews",
    description:
      "The reviews the dataset's latest run asked for, without their source documents: those to do first, " +
      'then the longest unchanged. A dataset without reviews gives an empty list.',
    params: DatasetParams,
    query: ReviewListQuery,
    responses: { 200: { description: 'A page of reviews.', schema: ReviewPage }, 400: invalid, 503: zavodDown },
  },
  getReview: {
    method: 'get',
    path: '/api/reviews/datasets/{dataset}/reviews/{key}',
    permission: 'review:read',
    tag: 'Reviews',
    summary: 'Get a review',
    description:
      'One review as it stands: the source document, the schema, the original extraction, the extraction with ' +
      'any corrections, and the entities made from it.',
    params: ReviewParams,
    responses: { 200: { description: 'The review.', schema: Review }, 404: notFound('Review'), 503: zavodDown },
  },
  updateReview: {
    method: 'patch',
    path: '/api/reviews/datasets/{dataset}/reviews/{key}',
    permission: 'review:write',
    tag: 'Reviews',
    summary: 'Correct or accept a review',
    description:
      'Send `extracted_data` to correct the extraction, `accepted` to accept it or take that back, or both. ' +
      'Only what the body names changes. A correction replaces the whole extraction and is refused unless it ' +
      "matches the review's `extraction_schema`, or if it has a field the schema does not name. The last save wins: a save is not checked against what the " +
      'caller had read, so read the review just before changing it.',
    params: ReviewParams,
    body: ReviewChanges,
    responses: {
      200: { description: 'The review after the change.', schema: Review },
      400: invalid,
      404: notFound('Review'),
      503: zavodDown,
    },
  },
  getNextReview: {
    method: 'get',
    path: '/api/reviews/datasets/{dataset}/next',
    permission: 'review:read',
    tag: 'Reviews',
    summary: 'Find the next review to do',
    description:
      "The key of the review to do after the one named, or of the first to do when none is named, among those " +
      "of the dataset's latest run. Each account " +
      'is led through them in an order of its own, so two reviewers rarely meet on one review, and the order ' +
      'wraps round: a review that was skipped comes back after the others. The key is null when none is left.',
    params: DatasetParams,
    query: NextReviewQuery,
    responses: { 200: { description: 'The next review.', schema: NextReview }, 400: invalid, 503: zavodDown },
  },
})

export const operations = Object.values(ops)
