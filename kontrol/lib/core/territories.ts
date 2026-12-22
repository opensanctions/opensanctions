const TERRITORIES_URL = 'https://data.opensanctions.org/meta/territories.json'
const DAY = 24 * 60 * 60

/** Map territory codes (as used by the catalog's publisher countries) to their names, cached for a day. */
export async function territoryNames(): Promise<Map<string, string>> {
  const response = await fetch(TERRITORIES_URL, { next: { revalidate: DAY } })
  if (!response.ok) return new Map()
  const { territories } = (await response.json()) as { territories: { code: string; name: string }[] }
  return new Map(territories.map((t) => [t.code, t.name]))
}
