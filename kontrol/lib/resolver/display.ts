// How an entity reads on screen: its positive decisions as a tree, the decisions against it, and its history.
import { compareIds, isNkId, isQid } from '../core/nomenklatura.ts'
import type { Judgement } from '../core/nomenklatura.ts'
import type { Entity, EntityDecision, Member, Statement } from './schemas.ts'

/** Show a resolver time to the minute, as text: it is never parsed, so it cannot shift. */
export function shortTime(time: string): string {
  return time.slice(0, 16).replace('T', ' ')
}

/** Show a resolver time in full, for a hover. */
export function fullTime(time: string): string {
  return `${time.replace('T', ' ')} UTC`
}

/** One line of the cluster table: an ID under the ID it was joined to, or a second mention that closes a loop. */
export type Line = {
  id: string
  depth: number
  /** The decision that joined the ID to the line it sits under; none for the canonical ID. */
  decision: EntityDecision | null
  /** The ID already has a line above; this one stands for a further decision on it. */
  again: boolean
}

/**
 * Lay out an entity's live positive decisions as a tree under its canonical ID, each decision exactly once.
 *
 * Which ID is the parent comes from walking outwards from the canonical ID, not from `target` and `source`,
 * which only order a pair.
 */
export function clusterLines(entity: Entity): Line[] {
  const joins = entity.decisions.filter((d) => d.judgement === 'positive' && d.deleted_at === null && d.other_id === null)
  const across = (decision: EntityDecision, id: string) => (decision.target === id ? decision.source : decision.target)
  const touching = (id: string) => joins.filter((d) => d.target === id || d.source === id)

  const joinedBy = new Map<string, { depth: number; decision: EntityDecision | null }>([[entity.canonical_id, { depth: 0, decision: null }]])
  const children = new Map<string, string[]>()
  const queue = [entity.canonical_id]
  for (let id = queue.shift(); id !== undefined; id = queue.shift()) {
    const parent = id
    const found = touching(parent)
      .map((decision) => ({ decision, child: across(decision, parent) }))
      .filter(({ child }) => !joinedBy.has(child))
      .sort((a, b) => compareIds(b.child, a.child))
    for (const { decision, child } of found) {
      if (joinedBy.has(child)) continue
      joinedBy.set(child, { depth: joinedBy.get(parent)!.depth + 1, decision })
      children.set(parent, [...(children.get(parent) ?? []), child])
      queue.push(child)
    }
  }

  const order: string[] = []
  const place = (id: string) => {
    order.push(id)
    for (const child of children.get(id) ?? []) place(child)
  }
  place(entity.canonical_id)

  return order.flatMap((id) => {
    const own = joinedBy.get(id)!
    const loops = touching(id)
      .filter((decision) => {
        const earlier = across(decision, id)
        return decision !== own.decision && decision !== joinedBy.get(earlier)?.decision && order.indexOf(earlier) < order.indexOf(id)
      })
      .map((decision): Line => ({ id: across(decision, id), depth: own.depth + 1, decision, again: true }))
    return [{ id, depth: own.depth, decision: own.decision, again: false }, ...loops]
  })
}

/** Say what kind of member an ID is, and which other canonical IDs its statements were loaded with. */
export function memberNote(member: Member, entity: Entity): { note: string; stale: string[] } {
  const canonical = member.id === entity.canonical_id && entity.members.length > 1
  const connector = isNkId(member.id)
  const note = canonical ? 'canonical' : connector ? 'connector' : ''
  return { note, stale: member.loaded_as.filter((id) => id !== entity.canonical_id) }
}

const PROPS_FIRST = ['name', 'alias', 'birthDate', 'birthPlace', 'nationality', 'gender', 'position', 'topics']

/** A statement as a record lists it: its property is named only on the first of a run of its values. */
export type StatementRow = Statement & { label: string }

/** Order one record's statements for reading, what names it first, and name each property once per run. */
export function recordStatements(statements: Statement[]): StatementRow[] {
  const rank = (prop: string) => (PROPS_FIRST.includes(prop) ? PROPS_FIRST.indexOf(prop) : PROPS_FIRST.length)
  const text = (a: string | null, b: string | null) => ((a ?? '') < (b ?? '') ? -1 : (a ?? '') > (b ?? '') ? 1 : 0)
  const sorted = [...statements].sort(
    (a, b) => rank(a.prop) - rank(b.prop) || text(a.prop, b.prop) || text(a.dataset, b.dataset) || text(a.value, b.value),
  )
  return sorted.map((statement, i) => ({ ...statement, label: i > 0 && sorted[i - 1].prop === statement.prop ? '' : statement.prop }))
}

/** A line with the statements to show under it, and whether it is only there to lead to a line that has some. */
export type FilteredLine = Line & { statements: StatementRow[]; dimmed: boolean }

/**
 * Narrow the cluster table to the statements of one dataset or one property.
 *
 * A line stays when it has a matching statement or leads to a line that has one, so the tree still shows how the
 * matching records are joined; the second mentions that close loops go.
 */
export function filterLines(lines: Line[], statements: Statement[], filter: { dataset?: string; prop?: string }): FilteredLine[] {
  const active = Boolean(filter.dataset || filter.prop)
  const matching = statements.filter(
    (s) => (!filter.dataset || s.dataset === filter.dataset) && (!filter.prop || s.prop === filter.prop),
  )
  const of = (line: Line) => (line.again ? [] : recordStatements(matching.filter((s) => s.entity_id === line.id)))
  if (!active) return lines.map((line) => ({ ...line, statements: of(line), dimmed: false }))

  const own = lines.filter((line) => !line.again).map((line) => ({ ...line, statements: of(line), dimmed: false }))
  const kept = new Set<number>()
  const above: number[] = []
  own.forEach((line, i) => {
    above.length = line.depth
    above.push(i)
    if (line.statements.length > 0) for (const index of above) kept.add(index)
  })
  return own.filter((_, i) => kept.has(i)).map((line) => ({ ...line, dimmed: line.statements.length === 0 }))
}

/** A decision as an entity's tables list it: which of its IDs is in the entity, and which is the other. */
type Sided = { decision: EntityDecision; member: string; other: string; otherCanonical: string }

function sides(decision: EntityDecision, entity: Entity): Sided {
  if (decision.other_id === null) {
    return { decision, member: decision.target, other: decision.source, otherCanonical: entity.canonical_id }
  }
  const member = decision.other_id === decision.target ? decision.source : decision.target
  return { decision, member, other: decision.other_id, otherCanonical: decision.other_canonical_id ?? decision.other_id }
}

export type ApartRow = Sided & { lead: boolean }

/**
 * List the live decisions that keep other records out of an entity: the negative ones, then the unsure ones.
 *
 * Rows that lead to the same other entity sit together, and `lead` marks the first of each run.
 */
export function notTheSame(entity: Entity, filter: { user?: string } = {}): { judgement: Judgement; rows: ApartRow[] }[] {
  return (['negative', 'unsure'] as const)
    .map((judgement) => {
      const rows = entity.decisions
        .filter((d) => d.judgement === judgement && d.deleted_at === null && (!filter.user || d.user === filter.user))
        .map((decision) => sides(decision, entity))
        .sort((a, b) => compareIds(b.otherCanonical, a.otherCanonical))
      return { judgement, rows: rows.map((row, i) => ({ ...row, lead: i === 0 || rows[i - 1].otherCanonical !== row.otherCanonical })) }
    })
    .filter((group) => group.rows.length > 0)
}

export type HistoryRow = Sided & {
  /** The rows this one replaced on the same pair, oldest first. */
  earlier: EntityDecision[]
  state: 'live' | 'deleted'
  /** The other ID is not, or no longer, in the entity. */
  away: boolean
}

/**
 * Tell an entity's decisions as changes, newest first.
 *
 * Changing a decision deletes its row and makes another on the same pair at the same moment; such a row is
 * folded into the one that replaced it. A deleted row that nothing replaced stays a row of its own, as deleted.
 */
export function history(
  entity: Entity,
  filter: { judgement?: Judgement; user?: string; state?: HistoryRow['state'] } = {},
): HistoryRow[] {
  const pair = (d: EntityDecision) => `${d.target}\n${d.source}`
  const replacedBy = new Map<EntityDecision, EntityDecision>()
  for (const old of entity.decisions) {
    if (old.deleted_at === null) continue
    const next = entity.decisions.find((d) => d !== old && pair(d) === pair(old) && d.created_at === old.deleted_at)
    if (next) replacedBy.set(old, next)
  }
  const earlier = (decision: EntityDecision): EntityDecision[] =>
    entity.decisions
      .filter((old) => replacedBy.get(old) === decision)
      .sort((a, b) => (a.created_at < b.created_at ? -1 : 1))
      .flatMap((old) => [...earlier(old), old])
  return entity.decisions
    .filter((decision) => !replacedBy.has(decision))
    .map((decision) => ({
      ...sides(decision, entity),
      earlier: earlier(decision),
      state: decision.deleted_at === null ? ('live' as const) : ('deleted' as const),
      away: decision.other_id !== null,
    }))
    .filter((row) => !filter.user || row.decision.user === filter.user)
    .filter((row) => !filter.state || row.state === filter.state)
    .filter((row) => !filter.judgement || [row.decision, ...row.earlier].some((d) => d.judgement === filter.judgement))
}

/** Sum an entity up for its title bar. Generated IDs are connectors and do not count as source records. */
export function entitySummary(entity: Entity): {
  kind: 'Wikidata ID' | 'generated ID' | 'source ID'
  schemata: string[]
  records: number
  datasets: string[]
  statements: number
} {
  const id = entity.canonical_id
  return {
    kind: isQid(id) ? 'Wikidata ID' : isNkId(id) ? 'generated ID' : 'source ID',
    schemata: [...new Set(entity.members.flatMap((member) => member.schemata))].sort(),
    records: entity.members.filter((member) => !isNkId(member.id)).length,
    datasets: [...new Set(entity.members.flatMap((member) => member.datasets))].sort(),
    statements: entity.members.reduce((sum, member) => sum + member.statements, 0),
  }
}
