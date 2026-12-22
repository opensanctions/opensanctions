/** Fetch a URL as JSON without caching, failing on any non-2xx answer. */
export async function fetchJson<T>(url: string, headers: Record<string, string> = {}): Promise<{ data: T; response: Response }> {
  const response = await fetch(url, { headers, cache: 'no-store' })
  if (!response.ok) {
    throw new Error(`Fetching ${url} failed: ${response.status} ${response.statusText}`)
  }
  return { data: (await response.json()) as T, response }
}
