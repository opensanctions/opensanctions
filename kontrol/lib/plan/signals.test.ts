import { expect, test } from 'vitest'
import { db, makeCompany, makeAccount, makeDataset, makeIssue, signalInput } from '../../test/fixtures.ts'
import { NotFoundError } from '../core/errors.ts'
import { createSource } from './links.ts'
import { mergeSources } from './merge.ts'
import { SignalListQuery } from './schemas.ts'
import { createSignal, deleteSignal, getCustomer, listCustomers, listSignals, updateSignal } from './signals.ts'

/** Two companies asking for two sources, the second of which has a tombstone, a dataset and an issue. */
async function signals() {
  const account = await makeAccount()
  const first = (await createSource(db(), 'First', account)).id
  const second = (await createSource(db(), 'Second', account)).id
  const gone = (await createSource(db(), 'Gone', account)).id
  await mergeSources(db(), second, [gone], account)
  await makeDataset('xx_second', { source_id: second })
  await makeIssue(7, { source_id: second })
  const zeta = await makeCompany('1001', 'Zeta Bank')
  const alpha = await makeCompany('1002', 'Alpha Fund')
  await makeCompany('1003', 'Never asked')
  const record = (source: number, company: string, note: string, requested_on: string, url: string | null = null) =>
    createSignal(db(), { source, company, note, url, requested_on }, account)
  await record(first, zeta, 'zeta wants first', '2026-01-10', 'https://tickets.example/1')
  await record(second, alpha, 'alpha wants second', '2026-03-01')
  await record(second, zeta, 'zeta wants second', '2026-02-01')
  return { first, second, gone, zeta, alpha }
}

type Ids = Awaited<ReturnType<typeof signals>>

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

test.for([
  { id: 'nothing asked lists every signal, newest request first', query: () => ({}), found: ['alpha wants second', 'zeta wants second', 'zeta wants first'] },
  { id: 'the URL it was recorded with', query: () => ({ url: 'https://tickets.example/1' }), found: ['zeta wants first'] },
  { id: 'a company', query: ({ zeta }: Ids) => ({ company: zeta }), found: ['zeta wants second', 'zeta wants first'] },
  { id: 'a source', query: ({ first }: Ids) => ({ source: String(first) }), found: ['zeta wants first'] },
  { id: "a tombstone, for its survivor's", query: ({ gone }: Ids) => ({ source: String(gone) }), found: ['alpha wants second', 'zeta wants second'] },
  { id: 'requested on or after a day', query: () => ({ since: '2026-02-01' }), found: ['alpha wants second', 'zeta wants second'] },
  { id: 'filters together', query: ({ zeta }: Ids) => ({ company: zeta, since: '2026-02-01' }), found: ['zeta wants second'] },
])('a filter narrows the signals: $id', async ({ query, found }) => {
  const { limit, offset, ...filter } = SignalListQuery.parse(query(await signals()))

  const page = await listSignals(db(), filter, limit, offset)

  expect(page.signals.map((signal) => signal.note)).toEqual(found)
  expect(page.total).toBe(found.length)
})

test('customers are the companies that asked, by name', async () => {
  const { first, second } = await signals()

  const customers = await listCustomers(db())

  // a company without a signal is not one
  expect(customers.map((customer) => customer.name)).toEqual(['Alpha Fund', 'Zeta Bank'])
  // each with its signals, newest request first
  expect(customers[1].signals.map((signal) => [signal.source.id, signal.requested_on])).toEqual([
    [second, '2026-02-01'],
    [first, '2026-01-10'],
  ])
})

test('a customer is read with what became of each source it asked for', async () => {
  const { first, second, zeta } = await signals()

  const customer = await getCustomer(db(), zeta)

  expect(customer.company).toEqual({ id: zeta, name: 'Zeta Bank', domain: null })
  expect(customer.signals).toMatchObject([
    { note: 'zeta wants second', source: { id: second, status: 'live' }, datasets: [{ name: 'xx_second' }], issues: [{ number: 7, state: 'open' }] },
    { note: 'zeta wants first', source: { id: first, status: 'untracked' }, datasets: [], issues: [] },
  ])
  await expect(getCustomer(db(), '9999')).rejects.toThrow(NotFoundError)
  await expect(getCustomer(db(), 'zeta')).rejects.toThrow(NotFoundError)
})
