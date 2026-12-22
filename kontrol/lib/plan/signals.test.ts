import { expect, test } from 'vitest'
import { db, makeCompany, makeUser, signalInput } from '../../test/fixtures.ts'
import { NotFoundError } from '../core/errors.ts'
import { createSource } from './links.ts'
import { createSignal, deleteSignal, listSignals, updateSignal } from './signals.ts'

test('a signal can be moved, corrected and removed after it is recorded', async () => {
  const user = await makeUser()
  const editor = await makeUser('grace@example.org')
  const company = await makeCompany()
  const first = await createSource(db(), 'First', user)
  const second = await createSource(db(), 'Second', user)
  const signal = await createSignal(db(), signalInput(first.id, company), user)

  const moved = await updateSignal(db(), signal.id, { source: second.id }, editor)
  const corrected = await updateSignal(
    db(),
    signal.id,
    { note: ' their wording ', url: 'https://tickets.example/1', requested_on: '2026-03-01' },
    editor,
  )

  expect(moved.source.id).toBe(second.id)
  expect(corrected).toMatchObject({
    source: { id: second.id, signals: 1 },
    note: 'their wording',
    url: 'https://tickets.example/1',
    requested_on: '2026-03-01',
    created_by: user.email,
    updated_by: editor.email,
  })

  await deleteSignal(db(), signal.id, editor)

  expect((await listSignals(db(), {}, 10, 0)).total).toBe(0)
  await expect(deleteSignal(db(), signal.id, editor)).rejects.toThrow(NotFoundError)
})
