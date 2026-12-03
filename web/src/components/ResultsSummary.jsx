import InfoHover from './InfoHover';
import { useCopy } from '../clipboard';

export function ms(value) {
  return value >= 100 ? `${Math.round(value)} ms` : `${value.toFixed(1)} ms`;
}

const SORTS = [
  ['similarity', 'Similarity'],
  ['distance', 'Embedding distance'],
];

export function timingStats(timing, libraryName) {
  return [
    ['Library', libraryName],
    ['Mol prep', ms(timing.prepare_ms)],
    ['Embedding', ms(timing.embed_ms)],
    ...(timing.index_ms !== undefined ? [['Index search', ms(timing.index_ms)]] : []),
    ...(timing.index_ms === undefined && timing.search_ms !== undefined
      ? [['Search', ms(timing.search_ms)]] : []),
    ['End to end', ms(timing.total_ms)],
  ];
}

/**
 * What one query's results mean. `failure` replaces the results when the
 * query could not be searched; `extra` adds a sentence about this query.
 */
export default function ResultsSummary({
  searching, ready, hits, libraryName, sort, onSort, exactCount, stale,
  onDownload, idsText, stats, failure, extra, label = 'Results',
}) {
  const [flashed, copy] = useCopy();
  const ranked = hits.some((hit) => hit.similarity !== undefined);
  const done = !searching && ready;

  let headline = 'Searching…';
  if (done) {
    if (failure) {
      headline = "Couldn't read this structure";
    } else if (exactCount > 0) {
      headline = 'Found it';
    } else {
      headline = hits.length ? 'Closest neighbors' : 'No results';
    }
  }

  return (
    <section className="panel summary" aria-live="polite">
      <div className="summary-head">
        <h2 className="panel-label">{label}</h2>
        {done && !failure && (
          <span className="count-pill">{hits.length} {hits.length === 1 ? 'hit' : 'hits'}</span>
        )}
      </div>

      <p className={`headline${exactCount > 0 && done && !failure ? ' is-found' : ''}${failure && done ? ' is-failed' : ''}`}>
        {headline}
      </p>
      {done && failure && <p className="summary-text">{failure}</p>}
      {done && !failure && (
        <p className="summary-text">
          {exactCount > 0
            ? `The query is in ${libraryName}${exactCount > 1 ? ` (${exactCount} entries)` : ''}, marked below, followed by its nearest neighbors.`
            : `The query is not in ${libraryName}. These are its nearest neighbors.`}
          {' '}
          {sort === 'distance'
            ? 'Ordered by embedding distance, as the index returned them.'
            : ranked
              ? 'Ranked by atom-pair Tanimoto similarity to the query.'
              : 'This library stores no fingerprints, so results are in embedding-distance order.'}
          {extra && <> {extra}</>}
        </p>
      )}

      {stats && done && (
        <dl className="stats">
          {stats.map(([name, value]) => (
            <div key={name}><dt>{name}</dt><dd>{value}</dd></div>
          ))}
        </dl>
      )}

      {stale && !searching && (
        <p className="stale">Settings changed since this search. Search again to apply them.</p>
      )}

      <div className="summary-controls">
        <div className="control">
          <span className="control-label">
            Sort by
            <InfoHover text="Similarity is the structural ranking and the default. Embedding distance is the order the index returned, before structural re-ranking." />
          </span>
          <div className="segmented" role="radiogroup" aria-label="Sort by">
            {SORTS.map(([value, label]) => (
              <button key={value} type="button" role="radio" aria-checked={sort === value}
                      className={sort === value ? 'is-on' : ''}
                      onClick={() => onSort(value)} disabled={searching || Boolean(failure)}>
                {label}
              </button>
            ))}
          </div>
        </div>

        <div className="control">
          <span className="control-label">Export</span>
          <div className="button-row">
            <button type="button" className="btn btn-quiet" disabled={searching || !hits.length}
                    onClick={() => copy('ids', idsText())}>
              {flashed === 'ids' ? 'Copied ✓' : flashed === 'ids-failed' ? 'Copy failed' : 'Copy IDs'}
            </button>
            <button type="button" className="btn btn-quiet" disabled={searching || !hits.length}
                    onClick={onDownload}>
              Download CSV
            </button>
          </div>
        </div>
      </div>

      <p className="note">
        IDs may be shortened on the cards. Hover a card for the full ID and SMILES,
        or download the CSV for every detail.
      </p>
    </section>
  );
}
