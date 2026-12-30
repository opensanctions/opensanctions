import { expect, test } from 'vitest'
import { z } from 'zod'
import { body, parse, parseQuery } from './schemas.ts'

const Query = z.object({ q: z.string().optional(), tag: z.array(z.string()).optional() })

test.for([
  { id: 'a parameter given once is a value', url: 'q=mayor', parsed: { q: 'mayor' } },
  { id: 'a parameter given twice is a list', url: 'tag=a&tag=b', parsed: { tag: ['a', 'b'] } },
])('query parameters are read by their schema: $id', ({ url, parsed }) => {
  expect(parseQuery(new URLSearchParams(url), Query)).toEqual(parsed)
})

test('a query parameter the schema lacks is refused', () => {
  const parse = () => parseQuery(new URLSearchParams('q=mayor&topic=gov.soe'), Query)

  // the refusal names the ones it takes
  expect(parse).toThrow(expect.objectContaining({ status: 400, message: 'Unknown parameter topic; it takes q, tag' }))
})

test('a body field the schema lacks is refused', () => {
  const Changes = body({ is_pep: z.boolean().optional(), topics: z.array(z.string()).optional() })

  expect(parse(Changes, { topics: [] })).toEqual({ topics: [] })
  // the refusal names the ones it takes
  expect(() => parse(Changes, { add: ['gov.head'] })).toThrow(
    expect.objectContaining({ status: 400, message: 'Unknown field add; it takes is_pep, topics' }),
  )
})

test('a query parameter that takes one value is refused when repeated', () => {
  const parse = () => parseQuery(new URLSearchParams('q=mayor&q=judge&tag=a&tag=b'), Query)

  expect(parse).toThrow(expect.objectContaining({ status: 400, message: 'Parameter q may be given only once' }))
})
