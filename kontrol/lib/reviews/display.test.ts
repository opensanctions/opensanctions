import { expect, test } from 'vitest'
import { extractionBits, shortKey } from './display.ts'

const bit = (label: string, value = '') => ({ label, value })

test.for([
  { id: 'fields in their own order', data: { name: 'Acme', alias: 'AC' }, bits: [bit('name', 'Acme'), bit('alias', 'AC')] },
  { id: 'each value of a list', data: { name: ['Acme', 'Bolt'] }, bits: [bit('name', 'Acme'), bit('name', 'Bolt')] },
  { id: 'a number and a true', data: { count: 0, listed: true }, bits: [bit('count', '0'), bit('listed', 'true')] },
  {
    id: 'what a model defaults to is left out',
    data: { name: null, alias: [], notes: '', keep: false, owner: {}, names: [null, ''], status: 'Filed' },
    bits: [bit('status', 'Filed')],
  },
  {
    id: 'a list of objects under its field, later ones numbered',
    data: { defendants: [{ name: 'Acme', aliases: [] }, { name: 'Ada', status: 'Other' }] },
    bits: [bit('defendants'), bit('name', 'Acme'), bit('[1]'), bit('name', 'Ada'), bit('status', 'Other')],
  },
  { id: 'an object under its field', data: { owner: { name: 'Ada' } }, bits: [bit('owner'), bit('name', 'Ada')] },
  { id: 'an object holding only defaults is left out', data: { owner: { name: null }, items: [{ a: [] }] }, bits: [] },
  { id: 'anything but an object has no fields', data: ['Acme'], bits: [] },
])('an extraction is shown as its fields that say something: $id', ({ data, bits }) => {
  expect(extractionBits(data)).toEqual(bits)
})

test.for([
  { id: 'a hash', key: '55a320eecd901a2573b59c913148d13e315b64e1', short: '55a320eecd…3e315b64e1' },
  { id: 'a short key stays whole', key: 'lr-26281', short: 'lr-26281' },
])('a key is shortened to its ends: $id', ({ key, short }) => {
  expect(shortKey(key)).toBe(short)
})
