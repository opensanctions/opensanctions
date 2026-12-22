import { expect, test } from 'vitest'
import { REVIEW_SCHEMA } from '../../test/fixtures.ts'
import { validateExtraction } from './validate.ts'

test.for([
  { id: 'all that is required', data: { names: ['Ada'] }, fits: true },
  { id: 'an optional field left null', data: { names: [], owner: null }, fits: true },
  { id: 'an object the schema refers to', data: { names: [], owner: { name: 'Ada' } }, fits: true },
  { id: 'any key where the schema allows them', data: { names: [], labels: { colour: 'red' } }, fits: true },
  { id: 'a required field missing', data: { owner: null }, fits: false },
  { id: 'one value where a list belongs', data: { names: 'Ada' }, fits: false },
  { id: 'a wrong type inside a list', data: { names: ['Ada', 7] }, fits: false },
  { id: 'a referred object without its required field', data: { names: [], owner: {} }, fits: false },
  { id: 'a field the schema does not name', data: { names: [], name: 'Ada' }, fits: false },
  { id: 'a field a referred object does not name', data: { names: [], owner: { name: 'Ada', alias: 'A' } }, fits: false },
  { id: 'a wrong type where any key is allowed', data: { names: [], labels: { colour: 7 } }, fits: false },
])('an extraction has problems exactly when it does not match its schema: $id', ({ data, fits }) => {
  const problems = validateExtraction(REVIEW_SCHEMA, data)

  expect(problems.length === 0).toBe(fits)
  expect(problems.every((problem) => typeof problem === 'string' && problem.length > 0)).toBe(true)
})
