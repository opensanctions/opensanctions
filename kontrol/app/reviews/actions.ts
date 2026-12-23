'use server'

import { redirect } from 'next/navigation'
import { z } from 'zod'

import { act } from '@/lib/core/api'
import { parse } from '@/lib/core/schemas'
import { getZavodDb } from '@/lib/core/zavod'
import { ops } from '@/lib/reviews/openapi'
import { nextReviewKey } from '@/lib/reviews/read'
import { ReviewChanges } from '@/lib/reviews/schemas'
import { updateReview } from '@/lib/reviews/write'

const Name = z.string({ error: 'Unknown review' }).min(1, 'Unknown review')

/** Save a review's correction and acceptance as the signed-in account; the page then shows the review as saved. */
export async function saveReviewAction(
  dataset: string,
  key: string,
  changes: z.input<typeof ReviewChanges>,
): Promise<{ error?: string }> {
  const { error } = await act(ops.updateReview, async (account) =>
    updateReview(await getZavodDb('review', 'review_entity'), parse(Name, dataset), parse(Name, key), parse(ReviewChanges, changes), account),
  )
  return { error }
}

/**
 * Accept a review, with its correction if there is one, and open the account's next review to do.
 *
 * When none is left the datasets open instead; a refusal comes back as `{ error }`.
 */
export async function acceptNextAction(
  dataset: string,
  key: string,
  changes: z.input<typeof ReviewChanges>,
): Promise<{ error?: string }> {
  const { result, error } = await act(ops.updateReview, async (account) => {
    const zavod = await getZavodDb('review', 'review_entity')
    const review = await updateReview(
      zavod,
      parse(Name, dataset),
      parse(Name, key),
      { ...parse(ReviewChanges, changes), accepted: true },
      account,
    )
    return { dataset: review.dataset, next: await nextReviewKey(zavod, review.dataset, review.key, account) }
  })
  if (error !== undefined || result === undefined) return { error }
  redirect(result.next === null ? '/reviews' : reviewHref(result.dataset, result.next))
}

function reviewHref(dataset: string, key: string): string {
  return `/reviews/${encodeURIComponent(dataset)}/${encodeURIComponent(key)}`
}
