import { expect, test } from 'vitest'
import { compareIds, isCanonicalId, isNkId, isQid, largestId } from './nomenklatura.ts'

const NK = 'NK-7mzQbsSNixbSdMGZxAbPjh'

test('the kinds of ID are told apart', () => {
  const kinds = (id: string) => ({ qid: isQid(id), nk: isNkId(id), canonical: isCanonicalId(id) })
  const qid = { qid: true, nk: false, canonical: true }
  const nk = { qid: false, nk: true, canonical: true }
  const source = { qid: false, nk: false, canonical: false }

  expect(kinds('Q7747')).toEqual(qid)
  expect(kinds('Q1')).toEqual(qid)
  expect(kinds('Q0')).toEqual(qid)
  expect(kinds('Q007')).toEqual(qid)
  expect(kinds('Q102438511')).toEqual(qid)

  expect(kinds('Q')).toEqual(source)
  expect(kinds('q1')).toEqual(source)
  expect(kinds('Q12a')).toEqual(source)
  expect(kinds('Q 1')).toEqual(source)
  expect(kinds(' Q1')).toEqual(source)
  expect(kinds('Q1 ')).toEqual(source)
  expect(kinds('Q1\n')).toEqual(source)
  expect(kinds('Q-1')).toEqual(source)
  expect(kinds('Q1.5')).toEqual(source)
  expect(kinds('Q١٢')).toEqual(source)
  expect(kinds('P31')).toEqual(source)
  expect(kinds('L123')).toEqual(source)
  expect(kinds('wd-Q7747')).toEqual(source)
  expect(kinds('Q7747-ofac')).toEqual(source)

  expect(kinds(NK)).toEqual(nk)
  expect(kinds('NK-')).toEqual(nk)
  expect(kinds('NK-Q1')).toEqual(nk)
  expect(kinds('NK-a b')).toEqual(nk)

  expect(kinds('nk-7mzQbsSNixbSdMGZxAbPjh')).toEqual(source)
  expect(kinds('Nk-7mzQbsSNixbSdMGZxAbPjh')).toEqual(source)
  expect(kinds('NK7mzQbsSNixbSdMGZxAbPjh')).toEqual(source)
  expect(kinds('NK')).toEqual(source)
  expect(kinds('NK_abc')).toEqual(source)
  expect(kinds(' NK-abc')).toEqual(source)
  expect(kinds('ofac-NK-abc')).toEqual(source)

  expect(kinds('ofac-35096')).toEqual(source)
  expect(kinds('gb-hmt-14196')).toEqual(source)
  expect(kinds('eu-fsf-eu-7306-11')).toEqual(source)
  expect(kinds('ru-egrul-person-770400112233')).toEqual(source)
  expect(kinds('addr-Q1')).toEqual(source)
  expect(kinds('')).toEqual(source)
})

test('the largest ID is the one nomenklatura picks', () => {
  const sign = (a: string, b: string) => Math.sign(compareIds(a, b))

  expect(sign('Q1', NK)).toBe(1)
  expect(sign(NK, 'Q1')).toBe(-1)
  expect(sign('Q1', 'ofac-35096')).toBe(1)
  expect(sign('ofac-35096', 'Q1')).toBe(-1)
  expect(sign(NK, 'ofac-35096')).toBe(1)
  expect(sign('ofac-35096', NK)).toBe(-1)
  expect(sign('Q1', 'zzz')).toBe(1)
  expect(sign('NK-0', 'zzz')).toBe(1)
  expect(sign('Q1', 'NK-zzz')).toBe(1)

  expect(sign('Q7747', 'Q7747')).toBe(0)
  expect(sign(NK, NK)).toBe(0)
  expect(sign('ofac-35096', 'ofac-35096')).toBe(0)
  expect(sign('', '')).toBe(0)

  expect(sign('Q9', 'Q10')).toBe(1)
  expect(sign('Q10', 'Q9')).toBe(-1)
  expect(sign('Q2', 'Q1')).toBe(1)
  expect(sign('Q10', 'Q1')).toBe(1)
  expect(sign('Q1', 'Q10')).toBe(-1)
  expect(sign('Q01', 'Q1')).toBe(-1)
  expect(sign('NK-b', 'NK-a')).toBe(1)
  expect(sign('NK-a', 'NK-B')).toBe(1)
  expect(sign('NK-ab', 'NK-a')).toBe(1)
  expect(sign('NK-', 'NK-a')).toBe(-1)
  expect(sign('ofac-2', 'ofac-10')).toBe(1)
  expect(sign('ofac-1', 'gb-hmt-1')).toBe(1)
  expect(sign('a', 'Z')).toBe(1)
  expect(sign('Z', 'a')).toBe(-1)
  expect(sign('a', '')).toBe(1)
  expect(sign('', 'a')).toBe(-1)
  expect(sign('é', 'z')).toBe(1)
  expect(sign('я', 'é')).toBe(1)

  expect(sign('x-\u{1F600}', 'x-\uFFFD')).toBe(1)
  expect(sign('x-\uFFFD', 'x-\u{1F600}')).toBe(-1)
  expect(sign('x-\u{1F600}', 'x-\uE000')).toBe(1)
  expect(sign('x-\u{1F600}', 'x-\u{1F601}')).toBe(-1)
  expect(sign('x-\u{1F600}a', 'x-\u{1F600}')).toBe(1)
  expect(sign('NK-\u{1F600}', 'NK-\uFFFD')).toBe(1)

  expect(largestId(['ofac-35096'])).toBe('ofac-35096')
  expect(largestId(['Q7747'])).toBe('Q7747')
  expect(largestId([NK])).toBe(NK)
  expect(largestId([''])).toBe('')

  expect(largestId(['ofac-35096', NK, 'Q7747'])).toBe('Q7747')
  expect(largestId(['Q7747', NK, 'ofac-35096'])).toBe('Q7747')
  expect(largestId([NK, 'Q7747', 'ofac-35096'])).toBe('Q7747')
  expect(largestId(['ofac-35096', 'gb-hmt-14196', NK])).toBe(NK)
  expect(largestId([NK, 'zzz-1', 'ofac-35096'])).toBe(NK)
  expect(largestId(['Q7747', 'Q102438511'])).toBe('Q7747')
  expect(largestId(['Q9', 'Q10', 'Q100'])).toBe('Q9')
  expect(largestId(['NK-a', 'NK-b', 'NK-B'])).toBe('NK-b')
  expect(largestId([NK, 'NK-Zk3RnqfTY2pDHcVwX8uLmA'])).toBe('NK-Zk3RnqfTY2pDHcVwX8uLmA')
  expect(largestId(['ofac-35096', 'gb-hmt-14196', 'eu-fsf-eu-7306-11'])).toBe('ofac-35096')
  expect(largestId(['gb-hmt-14196', 'ofac-35096', 'eu-fsf-eu-7306-11'])).toBe('ofac-35096')
  expect(largestId(['q1', 'NK-0'])).toBe('NK-0')
  expect(largestId(['Q12a', 'Q1'])).toBe('Q1')
  expect(largestId(['x-\uFFFD', 'x-\u{1F600}'])).toBe('x-\u{1F600}')

  expect(largestId(['Q7747', 'Q7747'])).toBe('Q7747')
  expect(largestId(['ofac-35096', 'Q7747', 'ofac-35096', 'Q7747'])).toBe('Q7747')

  const members = ['gb-hmt-14196', 'Q7747', NK, 'ofac-35096', 'NK-0', 'Q10', 'eu-fsf-eu-7306-11']
  const sorted = [...members].sort(compareIds)
  expect(sorted).toEqual(['eu-fsf-eu-7306-11', 'gb-hmt-14196', 'ofac-35096', 'NK-0', NK, 'Q10', 'Q7747'])
  expect([...members].reverse().sort(compareIds)).toEqual(sorted)
  expect(largestId(members)).toBe(sorted[sorted.length - 1])
  expect(largestId([...members].reverse())).toBe('Q7747')
  expect(members).toEqual(['gb-hmt-14196', 'Q7747', NK, 'ofac-35096', 'NK-0', 'Q10', 'eu-fsf-eu-7306-11'])
  for (const a of members) for (const b of members) expect(sign(a, b) + sign(b, a)).toBe(0)

  expect(() => largestId([])).toThrow('empty list')
})
