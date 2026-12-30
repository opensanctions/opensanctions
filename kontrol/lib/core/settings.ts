/**
 * Every setting kontrol reads from the environment, in one place.
 *
 * Read lazily where a missing value is an error only for some requests.
 */

/** PostgreSQL connection string of kontrol's own database. */
export const DATABASE_URL = process.env.KONTROL_DATABASE_URL || 'postgresql://localhost/kontrol'

/** The IAP backend service audience the UI checks sign-in assertions against. */
export const IAP_AUDIENCE = process.env.KONTROL_IAP_AUDIENCE || null

/** Development only: email of the user the UI acts as when there is no IAP header. */
export const DEV_USER = process.env.KONTROL_DEV_USER || null

/** HubSpot private app token; company lookup is unavailable without it. */
export const HUBSPOT_API_KEY = process.env.HUBSPOT_API_KEY || null

/** Id of the HubSpot portal companies are linked to; companies show without a link when unset. */
export const HUBSPOT_PORTAL_ID = process.env.HUBSPOT_PORTAL_ID || null

/** Raises the GitHub rate limit for reading planning issues; they are read anonymously without it. */
export const GITHUB_TOKEN = process.env.GITHUB_TOKEN || undefined

/** Requested after each scheduled sync that succeeded, so that a monitor can alert when they stop. */
export const SYNC_HEARTBEAT_URL = process.env.KONTROL_SYNC_HEARTBEAT_URL || null

/**
 * PostgreSQL connection string of zavod's database, which holds positions and reviews. Read when first needed:
 * without it those areas are unavailable and the rest of kontrol works.
 */
export function zavodDatabaseUri(): string | null {
  return process.env.ZAVOD_DATABASE_URI || null
}
