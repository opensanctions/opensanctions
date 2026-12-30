/** One field of an extraction as a list row shows it; a `·` with no value parts the objects of a list. */
export interface ExtractionBit {
  label: string
  value: string
}

const isEmpty = (value: unknown): boolean =>
  value === null ||
  value === undefined ||
  value === '' ||
  value === false ||
  (Array.isArray(value) && value.length === 0) ||
  (typeof value === 'object' && !Array.isArray(value) && Object.values(value as object).every(isEmpty))

/**
 * Lay an extraction out as the fields that say something, in its own order, to show it on a line or two of a list.
 *
 * Only a field with a value of its own is named: one that holds further fields gives way to them. Whatever a
 * crawler's model defaults to (null, false, an empty text, list or object) is left out. No field is
 * taken for a title: every extraction has a shape of its own.
 */
export function extractionBits(data: unknown): ExtractionBit[] {
  if (typeof data !== 'object' || data === null || Array.isArray(data)) return []
  return Object.entries(data).flatMap(([label, value]) => fieldBits(label, value))
}

function fieldBits(label: string, value: unknown): ExtractionBit[] {
  if (isEmpty(value)) return []
  if (Array.isArray(value)) {
    const items = value.filter((item) => !isEmpty(item))
    if (items.every((item) => typeof item !== 'object')) return items.map((item) => ({ label, value: String(item) }))
    return items.flatMap((item, index) => [
      ...(index > 0 ? [{ label: '·', value: '' }] : []),
      ...(typeof item === 'object' ? extractionBits(item) : [{ label, value: String(item) }]),
    ])
  }
  if (typeof value === 'object') return extractionBits(value)
  return [{ label, value: String(value) }]
}

/** Keep the datasets whose name contains the text typed into the index's filter, whatever its case. */
export function matchDatasets<Row extends { dataset: string }>(datasets: Row[], q: string | undefined): Row[] {
  const text = (q ?? '').trim().toLowerCase()
  return datasets.filter((row) => row.dataset.includes(text))
}

/** Where an account starts on a dataset's reviews: the address that opens its first review to do. */
export function startHref(dataset: string): string {
  return `/reviews/${encodeURIComponent(dataset)}/start`
}

/** Shorten a review's key, a 40-character hash, to its two ends. */
export function shortKey(key: string): string {
  return key.length > 23 ? `${key.slice(0, 10)}…${key.slice(-10)}` : key
}
