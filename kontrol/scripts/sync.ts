import { getDb } from '../lib/core/db.ts'
import { SyncRunningError, syncPlan } from '../lib/plan/sync.ts'

const db = getDb()
try {
  console.log(JSON.stringify(await syncPlan(db)))
} catch (error) {
  if (!(error instanceof SyncRunningError)) throw error
  console.log(error.message)
} finally {
  await db.destroy()
}
