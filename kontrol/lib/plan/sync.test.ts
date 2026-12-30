import { expect, test } from 'vitest'
import { db, makeDataset, makeIssue, makeAccount, readSource, stubFetch, ISSUES_URL, CATALOG_URL } from '../../test/fixtures.ts'
import { addSourceAlias, createSource, setDatasetSource } from './links.ts'
import { refreshSources, syncPlan } from './sync.ts'

function stubPipeline(): void {
  stubFetch({
    [`${CATALOG_URL}index.json`]: {
      datasets: [
        {
          name: 'xx_list',
          title: 'XX List',
          type: 'source',
          url: 'https://data.ministry.example/list',
          publisher: { name: 'Ministry', acronym: 'MoX', country: 'xx', url: 'https://www.ministry.example/' },
        },
        { name: 'everything', title: 'Everything', type: 'collection' },
      ],
    },
    [`${CATALOG_URL}kyb/catalog.json`]: { datasets: [] },
    [ISSUES_URL]: [
      {
        number: 7,
        title: 'Add YY register',
        state: 'open',
        labels: [],
        body: 'See https://register.example/yy',
        created_at: '2026-01-01T00:00:00Z',
        updated_at: '2026-01-01T00:00:00Z',
        closed_at: null,
      },
      {
        number: 8,
        title: 'A pull request',
        state: 'open',
        labels: [],
        body: null,
        created_at: '2026-01-01T00:00:00Z',
        updated_at: '2026-01-01T00:00:00Z',
        closed_at: null,
        pull_request: {},
      },
    ],
  })
}

async function sourceOf(table: 'plan_dataset_link' | 'plan_issue'): Promise<number> {
  const row = await db().selectFrom(table).select('source_id').executeTakeFirstOrThrow()
  return row.source_id!
}

test.for([
  { status: 'live', datasets: [false, true], issues: ['open'] },
  { status: 'deprecated', datasets: [true], issues: ['open'] },
  { status: 'pending', datasets: [], issues: ['closed', 'open'] },
  { status: 'closed', datasets: [], issues: ['closed'] },
  { status: 'untracked', datasets: [], issues: [] },
] as const)("a source's status follows its links: $status", async ({ status, datasets, issues }) => {
  const source = await createSource(db(), 'A source', await makeAccount())
  for (const [i, deprecated] of datasets.entries()) await makeDataset(`d${i}`, { source_id: source.id, deprecated })
  for (const [i, state] of issues.entries()) await makeIssue(i + 1, { source_id: source.id, state })

  await refreshSources(db(), [source.id])

  expect((await readSource(source.id)).status).toBe(status)
})

test('the sync makes a source for each dataset and issue without one', async () => {
  stubPipeline()

  const first = await syncPlan(db())

  expect(first).toEqual({ datasets: 1, issues: 1, created: { datasets: 1, issues: 1 } })
  const fromDataset = await readSource(await sourceOf('plan_dataset_link'))
  const fromIssue = await readSource(await sourceOf('plan_issue'))
  expect(fromDataset).toMatchObject({ name: 'XX List', stub: true, status: 'live' })
  expect(fromIssue).toMatchObject({ name: 'Add YY register', stub: false, status: 'pending' })

  // a second sync leaves existing links alone
  await setDatasetSource(db(), 'xx_list', fromIssue.id, await makeAccount())
  const second = await syncPlan(db())

  expect(second.created).toEqual({ datasets: 0, issues: 0 })
  expect(await sourceOf('plan_dataset_link')).toBe(fromIssue.id)
})

test('search text holds names, titles, publishers, hostnames and aliases', async () => {
  stubPipeline()
  await syncPlan(db())
  const fromDataset = await sourceOf('plan_dataset_link')
  await addSourceAlias(db(), fromDataset, 'XX Blacklist', await makeAccount())

  const text = async (id: number) => (await readSource(id)).search_text.split('\n').sort()

  expect(await text(fromDataset)).toEqual(
    ['xx list', 'xx_list', 'ministry', 'mox', 'data.ministry.example', 'ministry.example', 'xx blacklist'].sort(),
  )
  expect(await text(await sourceOf('plan_issue'))).toEqual(['add yy register', 'register.example'])
})
