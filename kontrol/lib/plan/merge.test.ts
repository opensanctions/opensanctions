import { beforeEach, expect, test } from 'vitest'
import type { User } from '../core/db.ts'
import {
  db,
  makeCompany,
  makeDataset,
  makeIssue,
  makeStub,
  makeUser,
  readSource,
  signalInput,
  stubTerritories,
} from '../../test/fixtures.ts'
import { addAlias, createSource, moveDataset, moveIssue, renameSource } from './links.ts'
import { MergeError, confirmSource, mergeSources } from './merge.ts'
import { createSignal } from './signals.ts'
import { getSourceView } from './sources.ts'
import { addTerritory } from './territories.ts'

let user: User
let survivor: number
let merged: number
let company: string

/** Two sources, the second holding one link of every kind. */
beforeEach(async () => {
  user = await makeUser()
  stubTerritories()
  company = await makeCompany()
  survivor = (await createSource(db(), 'Survivor', user)).id
  merged = (await createSource(db(), 'Merged', user)).id
  await makeDataset('d1', { source_id: merged })
  await makeIssue(3, { source_id: merged })
  await createSignal(db(), signalInput(merged, company), user)
  await addAlias(db(), merged, 'old name', user)
  await addTerritory(db(), merged, 'de', user)
})

test('merging moves every link to the survivor and leaves a tombstone', async () => {
  const summary = await mergeSources(db(), survivor, [merged], user)

  expect(summary).toMatchObject({ id: survivor, datasets: ['d1'], signals: 1, issues: [{ number: 3 }] })
  expect(await getSourceView(db(), survivor)).toMatchObject({ aliases: ['old name'], territories: [{ code: 'de' }] })
  expect(await readSource(merged)).toMatchObject({ merged_into: survivor, merged_by: user.id })
})

test.each([
  { name: 'rename', run: async () => (await renameSource(db(), merged, 'Renamed', user)).id },
  { name: 'alias', run: async () => (await addAlias(db(), merged, 'another', user)).id },
  { name: 'confirm', run: async () => (await confirmSource(db(), merged, user)).id },
  { name: 'territory', run: () => addTerritory(db(), merged, 'fr', user) },
  { name: 'dataset move', run: async () => (await moveDataset(db(), 'd2', merged, user)).id },
  { name: 'issue move', run: async () => (await moveIssue(db(), 4, merged, user)).id },
  { name: 'signal', run: async () => (await createSignal(db(), signalInput(merged, company), user)).source.id },
])('a tombstone given to $name acts on its survivor', async ({ run }) => {
  await makeDataset('d2')
  await makeIssue(4)
  await mergeSources(db(), survivor, [merged], user)

  expect(await run()).toBe(survivor)
})

test('a tombstone cannot be merged again', async () => {
  const third = (await createSource(db(), 'Third', user)).id
  await mergeSources(db(), survivor, [merged], user)

  await expect(mergeSources(db(), third, [merged], user)).rejects.toThrow(MergeError)
  await expect(mergeSources(db(), merged, [third], user)).rejects.toThrow(MergeError)
})

test.each([
  { name: 'cleared by merging a source into it', run: (stub: number) => mergeSources(db(), stub, [merged], user), stub: false },
  { name: 'cleared by moving a dataset onto it', run: (stub: number) => moveDataset(db(), 'd1', stub, user), stub: false },
  { name: 'cleared by moving an issue onto it', run: (stub: number) => moveIssue(db(), 3, stub, user), stub: false },
  { name: 'cleared by confirming it', run: (stub: number) => confirmSource(db(), stub, user), stub: false },
  { name: 'kept when a signal is recorded on it', run: (stub: number) => createSignal(db(), signalInput(stub, company), user), stub: true },
])('a stub is $name', async ({ run, stub }) => {
  const id = await makeStub('Stub', user)

  await run(id)

  expect((await readSource(id)).stub).toBe(stub)
})
