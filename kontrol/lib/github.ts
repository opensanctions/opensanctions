const LABELS_URL = 'https://api.github.com/repos/opensanctions/crawler-planning/labels?per_page=100'
const WEEK = 7 * 24 * 60 * 60

/** Map each crawler-planning label name to its GitHub colour (hex, no `#`), cached for a week. */
export async function labelColors(): Promise<Map<string, string>> {
  const colors = new Map<string, string>()
  let url: string | null = LABELS_URL
  while (url) {
    const response: Response = await fetch(url, {
      headers: { Accept: 'application/vnd.github+json', 'X-GitHub-Api-Version': '2022-11-28' },
      next: { revalidate: WEEK },
    })
    if (!response.ok) return colors
    for (const label of (await response.json()) as { name: string; color: string }[]) {
      colors.set(label.name, label.color)
    }
    url = response.headers.get('link')?.match(/<([^>]+)>;\s*rel="next"/)?.[1] ?? null
  }
  return colors
}
