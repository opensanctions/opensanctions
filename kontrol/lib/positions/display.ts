// How a position reads on screen: its territory as one phrase, and where it is described.
import { isQid } from '../core/nomenklatura.ts'

/**
 * Name a position's territory in one phrase: "Gauteng, South Africa" for one area of one country, else the
 * countries with any areas in brackets.
 */
export function territoryText(countries: string[], areas: string[], names: Map<string, string>): string {
  const labels = countries.map((code) => names.get(code) ?? code)
  if (labels.length === 1 && areas.length === 1) return `${areas[0]}, ${labels[0]}`
  return areas.length > 0 ? `${labels.join(', ')} (${areas.join(', ')})` : labels.join(', ')
}

/** Where a position is described: on Wikidata when its id is a QID, and always on opensanctions.org. */
export function positionLinks(entityId: string): { wikidata?: string; opensanctions: string; main: string } {
  const opensanctions = `https://www.opensanctions.org/entities/${encodeURIComponent(entityId)}/`
  const wikidata = isQid(entityId) ? `https://www.wikidata.org/wiki/${entityId}` : undefined
  return { wikidata, opensanctions, main: wikidata ?? opensanctions }
}

/** The word for a PEP decision. */
export function pepWord(isPep: boolean | null): string {
  return isPep === null ? 'Pending' : isPep ? 'PEP' : 'Not PEP'
}
