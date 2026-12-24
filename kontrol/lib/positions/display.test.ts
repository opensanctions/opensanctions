import { expect, test } from 'vitest'
import { positionLinks, territoryText } from './display.ts'

const names = new Map([
  ['za', 'South Africa'],
  ['de', 'Germany'],
])

test.for([
  { countries: ['za'], areas: [], text: 'South Africa' },
  { countries: ['za'], areas: ['Gauteng'], text: 'Gauteng, South Africa' },
  { countries: ['za', 'de'], areas: ['Gauteng'], text: 'South Africa, Germany (Gauteng)' },
  { countries: ['za'], areas: ['Gauteng', 'Limpopo'], text: 'South Africa (Gauteng, Limpopo)' },
  { countries: ['xx'], areas: [], text: 'xx' },
  { countries: [], areas: [], text: '' },
])('a territory reads as one phrase: $text', ({ countries, areas, text }) => {
  expect(territoryText(countries, areas, names)).toBe(text)
})

test.for([
  { id: 'Q11696', main: 'https://www.wikidata.org/wiki/Q11696' },
  { id: 'dk-pep-minister', main: 'https://www.opensanctions.org/entities/dk-pep-minister/' },
  { id: 'Qatar-emir', main: 'https://www.opensanctions.org/entities/Qatar-emir/' },
])('a position opens on Wikidata only when its id is a QID: $id', ({ id, main }) => {
  expect(positionLinks(id).main).toBe(main)
})
