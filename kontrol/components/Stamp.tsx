import Hint from '@/components/Hint'
import { formatDay, formatTime } from '@/lib/core/format'

/**
 * Show when something happened: the day, with the minute on hover.
 *
 * The day is what a table or header needs to tell rows apart; the minute is there
 * for the rare question of which write came first.
 */
export default function Stamp({ at }: { at: Date | string }) {
  const iso = new Date(at).toISOString()
  return (
    <Hint text={formatTime(at)}>
      <time className="font-monospace text-body-secondary" dateTime={iso}>
        {formatDay(at)}
      </time>
    </Hint>
  )
}
