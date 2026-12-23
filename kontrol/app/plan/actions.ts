'use server'

import { redirect } from 'next/navigation'
import { z } from 'zod'

import { act, ask } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { HubSpotNotConfiguredError, lookupCompanies, searchCachedCompanies } from '@/lib/plan/hubspot'
import { confirmSource, mergeSources } from '@/lib/plan/merge'
import { MergeBody, SignalBody, SignalChangesBody } from '@/lib/plan/schemas'
import { parse } from '@/lib/core/schemas'
import { ops } from '@/lib/plan/openapi'
import type { Company, SourceSummary } from '@/lib/plan/schemas'
import { createSignal, deleteSignal, listSignals, updateSignal } from '@/lib/plan/signals'
import { lookupSources } from '@/lib/plan/sources'
import { syncPlan } from '@/lib/plan/sync'
import type { SyncResult } from '@/lib/plan/sync'

export type SyncState = { result?: SyncResult; error?: string } | null

const Id = z.int({ error: 'Unknown id' })

/** Run the catalog and GitHub sync for the signed-in account and refresh every page. */
export async function syncAction(): Promise<SyncState> {
  try {
    return await act(ops.syncPlan, () => syncPlan(getDb()))
  } catch (error) {
    return { error: error instanceof Error ? error.message : 'Sync failed' }
  }
}

/** Merge sources into a source as the signed-in account. */
export async function mergeAction(id: number, body: z.input<typeof MergeBody>): Promise<{ error?: string }> {
  const { error } = await act(ops.mergeSources, (account) => mergeSources(getDb(), parse(Id, id), parse(MergeBody, body).sources, account))
  return { error }
}

/**
 * Merge a stub into the source its dataset belongs to, as the signed-in account.
 *
 * On success the linking queue opens at its next dataset; a refusal comes back as `{ error }`.
 */
export async function linkStubAction(targetId: number, stubId: number): Promise<{ error?: string }> {
  const { error } = await act(ops.mergeSources, (account) => mergeSources(getDb(), parse(Id, targetId), [parse(Id, stubId)], account))
  if (error !== undefined) return { error }
  redirect('/plan/unlinked')
}

/** Confirm a stub as a source in its own right, as `linkStubAction` merges one. */
export async function confirmStubAction(stubId: number): Promise<{ error?: string }> {
  const { error } = await act(ops.confirmSource, (account) => confirmSource(getDb(), parse(Id, stubId), account))
  if (error !== undefined) return { error }
  redirect('/plan/unlinked')
}

const PICKER_LIMIT = 8

/** Find sources for the Add signal form by free text. */
export async function findSourcesAction(q: string): Promise<SourceSummary[]> {
  if (!q.trim()) return []
  const { result } = await ask(ops.lookupSources, () => lookupSources(getDb(), q.trim(), PICKER_LIMIT))
  return result ?? []
}

export type CompanyResults = { companies: Company[]; warning?: string }

/** Find companies for the Add signal form, falling back to cached ones when HubSpot can't be searched. */
export async function findCompaniesAction(q: string): Promise<CompanyResults> {
  const text = q.trim()
  if (!text) return { companies: [] }
  const db = getDb()
  const { result, error } = await ask(ops.lookupCompanies, async (): Promise<CompanyResults> => {
    try {
      return { companies: await lookupCompanies(db, text, PICKER_LIMIT) }
    } catch (error) {
      const companies = await searchCachedCompanies(db, text, PICKER_LIMIT)
      if (error instanceof HubSpotNotConfiguredError) return { companies, warning: 'HubSpot is not configured' }
      return { companies, warning: 'HubSpot search failed' }
    }
  })
  return result ?? { companies: [], warning: error }
}

/** Return when a company last asked for a source, so the form can flag a repeat request. */
export async function lastRequestedAction(company: string, source: number): Promise<string | null> {
  const { result } = await ask(ops.listSignals, () => listSignals(getDb(), { company, source: parse(Id, source) }, 1, 0))
  return result?.signals[0]?.requested_on ?? null
}

/** Record a signal as the signed-in account and refresh every page. */
export async function addSignalAction(body: z.input<typeof SignalBody>): Promise<{ company?: Company; error?: string }> {
  const { result, error } = await act(ops.createSignal, (account) => createSignal(getDb(), parse(SignalBody, body), account))
  return { company: result?.company, error }
}

/** Correct a signal as the signed-in account and refresh every page. */
export async function updateSignalAction(
  id: number,
  changes: z.input<typeof SignalChangesBody>,
): Promise<{ error?: string }> {
  const { error } = await act(ops.updateSignal, (account) => updateSignal(getDb(), parse(Id, id), parse(SignalChangesBody, changes), account))
  return { error }
}

/** Delete a signal as the signed-in account and refresh every page. */
export async function deleteSignalAction(id: number): Promise<{ error?: string }> {
  const { error } = await act(ops.deleteSignal, (account) => deleteSignal(getDb(), parse(Id, id), account))
  return { error }
}
