import { expect, test } from 'vitest'
import { REVIEW_SCHEMA } from '../../test/fixtures.ts'
import { changedLines, readDraft, toYaml } from './draft.ts'

test('an extraction written as YAML reads back as itself', () => {
  const data = { names: ['Ada: the first', 'Ünal'], owner: { name: 'Acme' }, labels: {} }

  expect(readDraft(REVIEW_SCHEMA, toYaml(data))).toEqual({ data, problems: [] })
})

test.for([
  { id: 'YAML that does not parse', text: 'names: [Ada', says: 'Not valid YAML' },
  { id: 'one value where a list belongs', text: 'names: Ada', says: 'array' },
  { id: 'a field the schema does not name', text: 'names: []\nname: Ada', says: 'name' },
  { id: 'nothing at all', text: '', says: 'object' },
])('a draft that could not be saved says why: $id', ({ text, says }) => {
  const read = readDraft(REVIEW_SCHEMA, text)

  // it gives no data
  expect(read.data).toBeUndefined()
  expect(read.problems.join(' ')).toContain(says)
})

test.for([
  { id: 'the same', draft: 'a: 1\nb: 2\n', changed: 0 },
  { id: 'trailing space and blank lines do not count', draft: 'a: 1  \n\nb: 2', changed: 0 },
  { id: 'one line edited', draft: 'a: 1\nb: 3\n', changed: 1 },
  { id: 'one line added', draft: 'a: 1\nb: 2\nc: 3\n', changed: 1 },
  { id: 'one line taken away', draft: 'a: 1\n', changed: 1 },
  { id: 'a repeated line counts each time', draft: 'a: 1\nb: 2\nb: 2\n', changed: 1 },
  { id: 'one edited and one added', draft: 'a: 9\nb: 2\nc: 3\n', changed: 2 },
])('the lines changed from the original are counted: $id', ({ draft, changed }) => {
  expect(changedLines(draft, 'a: 1\nb: 2\n')).toBe(changed)
})
