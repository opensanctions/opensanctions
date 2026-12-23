import { beforeEach, expect, test } from 'vitest'
import type { Account } from '../core/db.ts'
import {
  db,
  eventKinds,
  makeCompany,
  makeDataset,
  makeIssue,
  makeStub,
  makeAccount,
  signalInput,
  stubTerritories,
} from '../../test/fixtures.ts'
import { addSourceAlias, createSource, setDatasetSource, setIssueSource, removeSourceAlias, renameSource } from './links.ts'
import { confirmSource, mergeSources } from './merge.ts'
import { createSignal, deleteSignal, updateSignal } from './signals.ts'
import { addSourceTerritory, removeSourceTerritory } from './territories.ts'

let account: Account
let target: number
let other: number
let company: string
let signal: number

/** A stub to change, and another source holding a dataset, an issue and a signal to move onto it. */
beforeEach(async () => {
  account = await makeAccount()
  stubTerritories()
  company = await makeCompany()
  target = await makeStub('Target', account)
  other = (await createSource(db(), 'Other', account)).id
  await makeDataset('d1', { source_id: other })
  await makeIssue(3, { source_id: other })
  await addSourceAlias(db(), target, 'known as', account)
  await addSourceTerritory(db(), target, 'de', account)
  signal = (await createSignal(db(), signalInput(other, company), account)).id
})

test.each([
  { name: 'creating', run: () => createSource(db(), 'New', account), on: 'created', kinds: ['created'] },
  { name: 'renaming', run: () => renameSource(db(), target, 'Renamed', account), on: 'target', kinds: ['renamed'] },
  { name: 'confirming', run: () => confirmSource(db(), target, account), on: 'target', kinds: ['confirmed'] },
  { name: 'adding an alias', run: () => addSourceAlias(db(), target, 'also', account), on: 'target', kinds: ['alias_added'] },
  { name: 'removing an alias', run: () => removeSourceAlias(db(), target, 'known as', account), on: 'target', kinds: ['alias_removed'] },
  { name: 'adding a territory', run: () => addSourceTerritory(db(), target, 'fr', account), on: 'target', kinds: ['territory_added'] },
  { name: 'removing a territory', run: () => removeSourceTerritory(db(), target, 'de', account), on: 'target', kinds: ['territory_removed'] },
  { name: 'moving a dataset in', run: () => setDatasetSource(db(), 'd1', target, account), on: 'target', kinds: ['dataset_linked', 'status_changed'] },
  { name: 'moving a dataset away', run: () => setDatasetSource(db(), 'd1', target, account), on: 'other', kinds: ['dataset_unlinked'] },
  { name: 'moving an issue in', run: () => setIssueSource(db(), 3, target, account), on: 'target', kinds: ['issue_linked', 'status_changed'] },
  { name: 'moving an issue away', run: () => setIssueSource(db(), 3, target, account), on: 'other', kinds: ['issue_unlinked'] },
  { name: 'merging another in', run: () => mergeSources(db(), target, [other], account), on: 'target', kinds: ['merged_in'] },
  { name: 'being merged away', run: () => mergeSources(db(), target, [other], account), on: 'other', kinds: ['merged_away'] },
  { name: 'recording a signal', run: () => createSignal(db(), signalInput(target, company), account), on: 'target', kinds: ['signal_added'] },
  { name: 'moving a signal in', run: () => updateSignal(db(), signal, { source: target }, account), on: 'target', kinds: ['signal_moved_in'] },
  { name: 'moving a signal away', run: () => updateSignal(db(), signal, { source: target }, account), on: 'other', kinds: ['signal_moved_out'] },
  { name: 'correcting a signal', run: () => updateSignal(db(), signal, { note: 'their wording' }, account), on: 'other', kinds: ['signal_changed'] },
  { name: 'removing a signal', run: () => deleteSignal(db(), signal, account), on: 'other', kinds: ['signal_removed'] },
] as const)('$name leaves its event on the source', async ({ run, on, kinds }) => {
  const existing = on === 'target' ? target : other
  const before = on === 'created' ? 0 : (await eventKinds(existing)).length

  const result = await run()

  const source = on === 'created' ? (result as { id: number }).id : existing
  expect((await eventKinds(source)).slice(before)).toEqual(expect.arrayContaining([...kinds]))
})
