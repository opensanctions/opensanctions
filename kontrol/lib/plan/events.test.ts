import { beforeEach, expect, test } from 'vitest'
import type { User } from '../core/db.ts'
import {
  db,
  eventKinds,
  makeCompany,
  makeDataset,
  makeIssue,
  makeStub,
  makeUser,
  signalInput,
  stubTerritories,
} from '../../test/fixtures.ts'
import { addAlias, createSource, moveDataset, moveIssue, removeAlias, renameSource } from './links.ts'
import { confirmSource, mergeSources } from './merge.ts'
import { createSignal, deleteSignal, updateSignal } from './signals.ts'
import { addTerritory, removeTerritory } from './territories.ts'

let user: User
let target: number
let other: number
let company: string
let signal: number

/** A stub to change, and another source holding a dataset, an issue and a signal to move onto it. */
beforeEach(async () => {
  user = await makeUser()
  stubTerritories()
  company = await makeCompany()
  target = await makeStub('Target', user)
  other = (await createSource(db(), 'Other', user)).id
  await makeDataset('d1', { source_id: other })
  await makeIssue(3, { source_id: other })
  await addAlias(db(), target, 'known as', user)
  await addTerritory(db(), target, 'de', user)
  signal = (await createSignal(db(), signalInput(other, company), user)).id
})

test.each([
  { name: 'creating', run: () => createSource(db(), 'New', user), on: 'created', kinds: ['created'] },
  { name: 'renaming', run: () => renameSource(db(), target, 'Renamed', user), on: 'target', kinds: ['renamed'] },
  { name: 'confirming', run: () => confirmSource(db(), target, user), on: 'target', kinds: ['confirmed'] },
  { name: 'adding an alias', run: () => addAlias(db(), target, 'also', user), on: 'target', kinds: ['alias_added'] },
  { name: 'removing an alias', run: () => removeAlias(db(), target, 'known as', user), on: 'target', kinds: ['alias_removed'] },
  { name: 'adding a territory', run: () => addTerritory(db(), target, 'fr', user), on: 'target', kinds: ['territory_added'] },
  { name: 'removing a territory', run: () => removeTerritory(db(), target, 'de', user), on: 'target', kinds: ['territory_removed'] },
  { name: 'moving a dataset in', run: () => moveDataset(db(), 'd1', target, user), on: 'target', kinds: ['dataset_linked', 'status_changed'] },
  { name: 'moving a dataset away', run: () => moveDataset(db(), 'd1', target, user), on: 'other', kinds: ['dataset_unlinked'] },
  { name: 'moving an issue in', run: () => moveIssue(db(), 3, target, user), on: 'target', kinds: ['issue_linked', 'status_changed'] },
  { name: 'moving an issue away', run: () => moveIssue(db(), 3, target, user), on: 'other', kinds: ['issue_unlinked'] },
  { name: 'merging another in', run: () => mergeSources(db(), target, [other], user), on: 'target', kinds: ['merged_in'] },
  { name: 'being merged away', run: () => mergeSources(db(), target, [other], user), on: 'other', kinds: ['merged_away'] },
  { name: 'recording a signal', run: () => createSignal(db(), signalInput(target, company), user), on: 'target', kinds: ['signal_added'] },
  { name: 'moving a signal in', run: () => updateSignal(db(), signal, { source: target }, user), on: 'target', kinds: ['signal_moved_in'] },
  { name: 'moving a signal away', run: () => updateSignal(db(), signal, { source: target }, user), on: 'other', kinds: ['signal_moved_out'] },
  { name: 'correcting a signal', run: () => updateSignal(db(), signal, { note: 'their wording' }, user), on: 'other', kinds: ['signal_changed'] },
  { name: 'removing a signal', run: () => deleteSignal(db(), signal, user), on: 'other', kinds: ['signal_removed'] },
] as const)('$name leaves its event on the source', async ({ run, on, kinds }) => {
  const existing = on === 'target' ? target : other
  const before = on === 'created' ? 0 : (await eventKinds(existing)).length

  const result = await run()

  const source = on === 'created' ? (result as { id: number }).id : existing
  expect((await eventKinds(source)).slice(before)).toEqual(expect.arrayContaining([...kinds]))
})
