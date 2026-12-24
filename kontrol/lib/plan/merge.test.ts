import { beforeEach, expect, test } from 'vitest'
import type { Account } from '../core/db.ts'
import {
  db,
  makeCompany,
  makeDataset,
  makeIssue,
  makeStub,
  makeAccount,
  readSource,
  signalInput,
  stubTerritories,
} from '../../test/fixtures.ts'
import { addSourceAlias, createSource, setDatasetSource, setIssueSource, renameSource } from './links.ts'
import { MergeError, confirmSource, mergeSources } from './merge.ts'
import { createSignal } from './signals.ts'
import { getSource } from './sources.ts'
import { addSourceTerritory } from './territories.ts'

let account: Account
let survivor: number
let merged: number
let company: string

/** Two sources, the second holding one link of every kind. */
beforeEach(async () => {
  account = await makeAccount()
  stubTerritories()
  company = await makeCompany()
  survivor = (await createSource(db(), 'Survivor', account)).id
  merged = (await createSource(db(), 'Merged', account)).id
  await makeDataset('d1', { source_id: merged })
  await makeIssue(3, { source_id: merged })
  await createSignal(db(), signalInput(merged, company), account)
  await addSourceAlias(db(), merged, 'old name', account)
  await addSourceTerritory(db(), merged, 'de', account)
})

test('merging moves every link to the survivor', async () => {
  const summary = await mergeSources(db(), survivor, [merged], account)

  expect(summary).toMatchObject({ id: survivor, datasets: ['d1'], signals: 1, issues: [{ number: 3 }] })
  expect(await getSource(db(), survivor)).toMatchObject({ aliases: ['old name'], territories: [{ code: 'de' }] })
  // the merged source stays as a tombstone
  expect(await readSource(merged)).toMatchObject({ merged_into: survivor, merged_by: account.id })
})

test.for([
  { id: 'read', run: async () => (await getSource(db(), merged)).source.id },
  { id: 'rename', run: async () => (await renameSource(db(), merged, 'Renamed', account)).id },
  { id: 'alias', run: async () => (await addSourceAlias(db(), merged, 'another', account)).id },
  { id: 'confirm', run: async () => (await confirmSource(db(), merged, account)).id },
  { id: 'territory', run: () => addSourceTerritory(db(), merged, 'fr', account) },
  { id: 'dataset move', run: async () => (await setDatasetSource(db(), 'd2', merged, account)).id },
  { id: 'issue move', run: async () => (await setIssueSource(db(), 4, merged, account)).id },
  { id: 'signal', run: async () => (await createSignal(db(), signalInput(merged, company), account)).source.id },
])('a tombstone acts as its survivor: $id', async ({ run }) => {
  await makeDataset('d2')
  await makeIssue(4)
  await mergeSources(db(), survivor, [merged], account)

  expect(await run()).toBe(survivor)
})

test('a tombstone cannot be merged again', async () => {
  const third = (await createSource(db(), 'Third', account)).id
  await mergeSources(db(), survivor, [merged], account)

  await expect(mergeSources(db(), third, [merged], account)).rejects.toThrow(MergeError)
  await expect(mergeSources(db(), merged, [third], account)).rejects.toThrow(MergeError)
})

test.for([
  { id: 'cleared by merging a source into it', run: (stub: number) => mergeSources(db(), stub, [merged], account), stub: false },
  { id: 'cleared by moving a dataset onto it', run: (stub: number) => setDatasetSource(db(), 'd1', stub, account), stub: false },
  { id: 'cleared by moving an issue onto it', run: (stub: number) => setIssueSource(db(), 3, stub, account), stub: false },
  { id: 'cleared by confirming it', run: (stub: number) => confirmSource(db(), stub, account), stub: false },
  { id: 'kept when a signal is recorded on it', run: (stub: number) => createSignal(db(), signalInput(stub, company), account), stub: true },
])('a stub stays one until it is linked or confirmed: $id', async ({ run, stub }) => {
  const id = await makeStub('Stub', account)

  await run(id)

  expect((await readSource(id)).stub).toBe(stub)
})
