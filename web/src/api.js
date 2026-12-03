// Relative paths only, so nginx or the service can serve this build.

/** FastAPI sends `detail` as a string, or as a list of validation errors. */
function describe(body, path, status) {
  const detail = body?.detail;

  if (typeof detail === 'string') {
    return detail;
  }

  if (Array.isArray(detail) && detail.length) {
    return detail.map((item) => {
      const field = item.loc?.[item.loc.length - 1];
      return field ? `${field}: ${item.msg}` : item.msg;
    }).join('; ');
  }

  return `${path} returned ${status}`;
}

async function json(path, options) {
  let response;

  try {
    response = await fetch(path, options);
  } catch (error) {
    if (error.name === 'AbortError') {
      throw error;
    }
    throw new Error('Could not reach the search service. Is it running?');
  }

  const body = await response.json().catch(() => ({}));

  if (!response.ok) {
    const error = new Error(describe(body, path, response.status));
    error.status = response.status;
    error.retryAfter = Number.parseInt(response.headers.get('Retry-After'), 10) || null;
    throw error;
  }

  return body;
}

export function listLibraries() {
  return json('/api/libraries');
}

export function health() {
  return json('/api/health');
}

export function search({ smiles, library, n }) {
  const query = new URLSearchParams({ smiles, n: String(n) });

  if (library) {
    query.set('library', library);
  }

  // A GET so a result page can be linked and cached; POST for long SMILES.
  if (smiles.length < 1800) {
    return json(`/api/search?${query}`);
  }

  return json('/api/search', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ smiles, library, num_neighbors: n }),
  });
}

/**
 * Many structures in one call. `body` is sent as-is with `type`; options go in
 * the query string, which the service reads for every body type.
 */
export function searchBatch({ body, type, library, n, validateOnly = false, signal }) {
  const query = new URLSearchParams({ format: 'json' });

  if (library) {
    query.set('library', library);
  }
  if (n) {
    query.set('n', String(n));
  }
  if (validateOnly) {
    query.set('validate_only', 'true');
  }

  return json(`/api/search/batch?${query}`, {
    method: 'POST',
    headers: { 'Content-Type': type },
    body,
    signal,
  });
}
