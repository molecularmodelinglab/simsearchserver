// Store pages for catalog IDs, recognized by the ID's own shape rather than by
// library, so any library holding these vendors' compounds gets the links.
const STORES = [
  {
    vendor: 'Enamine',
    pattern: /^Z\d+$/,
    url: (id) => `https://enaminestore.com/catalog/${id}`,
  },
  {
    // Molport accepts any case; capitalized is its standard form.
    vendor: 'Molport',
    pattern: /^molport-\d{3}-\d{3}-\d{3}$/i,
    url: (id) => `https://www.molport.com/shop/compound/Molport-${id.slice(8)}`,
  },
  {
    // Mcule only resolves the upper-case form.
    vendor: 'Mcule',
    pattern: /^mcule-\d+$/i,
    url: (id) => `https://mcule.com/${id.toUpperCase()}`,
  },
];

/** `{ vendor, url }` for an ID with a known store page, otherwise null. */
export function storeLink(identifier) {
  const id = (identifier || '').trim();
  const store = STORES.find((entry) => entry.pattern.test(id));

  return store ? { vendor: store.vendor, url: store.url(id) } : null;
}

/** Whether a CSV of these hits needs a url column at all. */
export function anyStoreLink(hits) {
  return hits.some((hit) => storeLink(hit.identifier));
}
