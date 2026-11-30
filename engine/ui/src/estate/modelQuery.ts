import { modelFromSearch } from "../router";

/**
 * The query string that names `model` as the open model, keeping every other
 * parameter, or `null` when `search` already says it.
 */
export function modelQueryFor(search: string, model: string | null): string | null {
  if (modelFromSearch(search) === model) return null;
  const params = new URLSearchParams(search);
  if (model === null) params.delete("model");
  else params.set("model", model);
  const query = params.toString().replace(/\+/g, "%20");
  return query === "" ? "" : `?${query}`;
}
