import { expect, test } from 'vitest'
import { db, makeCompany, makeAccount, signalInput } from '../../test/fixtures.ts'
import { NotFoundError } from '../core/errors.ts'
import { createSource } from './links.ts'
import { createSignal, deleteSignal, listSignals, updateSignal } from './signals.ts'

test('a recorded signal can be changed', async () => {
  const account = await makeAccount()
  const editor = await makeAccount('grace@example.org')
  const company = await makeCompany()
  const first = await createSource(db(), 'First', account)
  const second = await createSource(db(), 'Second', account)
  const signal = await createSignal(db(), signalInput(first.id, company), account)

  const moved = await updateSignal(db(), signal.id, { source: second.id }, editor)
  const corrected = await updateSignal(
    db(),
    signal.id,
    { note: ' their wording ', url: 'https://tickets.example/1', requested_on: '2026-03-01' },
    editor,
  )

  // moved to another source
  expect(moved.source.id).toBe(second.id)
  // corrected, by another account
  expect(corrected).toMatchObject({
    source: { id: second.id, signals: 1 },
    note: 'their wording',
    url: 'https://tickets.example/1',
    requested_on: '2026-03-01',
    created_by: account.email,
    updated_by: editor.email,
  })

  // removed, once
  await deleteSignal(db(), signal.id, editor)

  expect((await listSignals(db(), {}, 10, 0)).total).toBe(0)
  await expect(deleteSignal(db(), signal.id, editor)).rejects.toThrow(NotFoundError)
})
