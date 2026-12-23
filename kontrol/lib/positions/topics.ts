/**
 * The topics the positions screen can set: a position's scope, of which it has one at most, and its roles.
 * A position may carry other topics from its crawler; those are kept and never edited here.
 */
export const TOPICS = [
  { code: 'gov.national', short: 'Nat', key: '1', kind: 'scope' },
  { code: 'gov.state', short: 'Subn', key: '2', kind: 'scope' },
  { code: 'gov.muni', short: 'Local', key: '3', kind: 'scope' },
  { code: 'gov.igo', short: 'IGO', key: '4', kind: 'scope' },
  { code: 'gov.head', short: 'Head', key: 'Q', kind: 'role' },
  { code: 'gov.executive', short: 'Exec', key: 'W', kind: 'role' },
  { code: 'gov.legislative', short: 'Legis', key: 'E', kind: 'role' },
  { code: 'gov.admin', short: 'Adm', key: 'R', kind: 'role' },
  { code: 'gov.judicial', short: 'Juris', key: 'T', kind: 'role' },
  { code: 'gov.security', short: 'Secur', key: 'Y', kind: 'role' },
  { code: 'gov.financial', short: 'Fin', key: 'A', kind: 'role' },
  { code: 'gov.soe', short: 'SOE', key: 'S', kind: 'role' },
  { code: 'role.diplo', short: 'Diplo', key: 'D', kind: 'role' },
  { code: 'pol.party', short: 'Party', key: 'F', kind: 'role' },
  { code: 'gov.religion', short: 'Relig', key: 'G', kind: 'role' },
] as const

export type Topic = (typeof TOPICS)[number]['code']

export const TOPIC_CODES = TOPICS.map((topic) => topic.code) as [Topic, ...Topic[]]
export const SCOPES: readonly string[] = TOPICS.filter((topic) => topic.kind === 'scope').map((topic) => topic.code)

/** The topics a position has after one is switched: on if it was off and off if it was on, a scope taking the place of any other. */
export function toggleTopic(topics: readonly string[], topic: Topic): string[] {
  if (topics.includes(topic)) return topics.filter((held) => held !== topic)
  const kept = SCOPES.includes(topic) ? topics.filter((held) => !SCOPES.includes(held)) : topics
  return [...kept, topic]
}
