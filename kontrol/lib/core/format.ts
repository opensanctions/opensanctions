/** Format a timestamp as `YYYY-MM-DD HH:MM` in UTC, the way every tool shows times. */
export function formatTime(date: Date | string | null): string {
  if (!date) return ''
  return new Date(date).toISOString().slice(0, 16).replace('T', ' ')
}

/** Format a timestamp as its day in UTC, `YYYY-MM-DD`. */
export function formatDay(date: Date | string): string {
  return new Date(date).toISOString().slice(0, 10)
}

/** Show a URL as a reader names it, without its scheme or `www.`. */
export function formatUrl(url: string): string {
  return url.replace(/^https?:\/\/(www\.)?/, '')
}

/** Format a count with thousands separators. */
export function formatCount(n: number): string {
  return n.toLocaleString('en-US')
}

/** Return a URL's hostname without `www.`, or the URL itself when it does not parse. */
export function hostname(url: string): string {
  try {
    return new URL(url).hostname.replace(/^www\./, '')
  } catch {
    return url
  }
}

/** Describe where a signal's link leads, for its tooltip and accessible name. */
export function linkLabel(url: string): string {
  const host = hostname(url)
  if (host === 'app.hubspot.com') return 'Open HubSpot conversation'
  if (host === 'slack.com' || host.endsWith('.slack.com')) return 'Open Slack thread'
  return `Open link (${host})`
}
