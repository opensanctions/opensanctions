import { getDb } from '../lib/core/db.ts'
import { SYNC_HEARTBEAT_URL } from '../lib/core/settings.ts'
import { SyncRunningError, syncPlan } from '../lib/plan/sync.ts'

const db = getDb()
try {
  console.log(JSON.stringify(await syncPlan(db)))
  if (SYNC_HEARTBEAT_URL) {
    // The monitor alerts when heartbeats stop, so one that cannot be sent is only logged.
    await fetch(SYNC_HEARTBEAT_URL, { signal: AbortSignal.timeout(10_000) }).catch((error) =>
      console.error(`The sync heartbeat was not reported: ${error}`),
    )
  }
} catch (error) {
  if (!(error instanceof SyncRunningError)) throw error
  console.log(error.message)
} finally {
  await db.destroy()
}
