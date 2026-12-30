// A list keeps its search, filters and page in the URL, so a view can be linked,
// reloaded and stepped through with the back button.

/** The query of a view's URL; an absent or empty value is left out. */
export type ViewParams = Record<string, string | number | boolean | readonly (string | number)[] | undefined>

/**
 * Build the URL of a list view, every filter a query parameter.
 *
 * Several values of one filter repeat its key, as the API's lists take them. Callers
 * pass `undefined` for a default, so the bare path is the unfiltered view.
 */
export function viewHref(path: string, params: ViewParams): string {
  const query = new URLSearchParams()
  for (const [key, value] of Object.entries(params)) {
    for (const item of [value].flat()) {
      if (item !== undefined && item !== '') query.append(key, String(item))
    }
  }
  const qs = query.toString()
  return qs ? `${path}?${qs}` : path
}
