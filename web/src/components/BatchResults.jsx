import { useEffect, useMemo, useState } from 'react';
import QueryPanel from './QueryPanel';
import QueryPicker from './QueryPicker';
import ResultGrid, { SkeletonGrid } from './ResultGrid';
import ResultsSummary, { ms } from './ResultsSummary';
import { csvText, saveFile } from '../download';
import { rowLabel } from '../batch';
import { anyStoreLink, storeLink } from '../vendors';

const CSV_HEADER = ['row', 'query_id', 'query', 'status', 'canonical', 'duplicate_of',
  'note', 'error', 'rank', 'identifier', 'smiles', 'distance', 'similarity', 'exact_match'];

function fragmentNote(row) {
  return row.note ? 'This is a salt or mixture; only its largest fragment was searched.' : null;
}

/**
 * A finished batch: an overview of the whole run, a picker for one query, and
 * that query's results laid out exactly like a single search.
 */
export default function BatchResults({
  batch, exact, libraryName, sort, onSort, elapsed,
}) {
  const { result, running, runId, stale } = batch;
  const [selected, setSelected] = useState(0);

  const items = useMemo(() => (result?.results || []).map((row, position) => ({
    row, position, exact: exact.found.has(position),
  })), [result, exact]);

  // A new batch opens on its first searchable query.
  useEffect(() => {
    const first = (result?.results || []).findIndex((row) => row.status === 'ok');
    setSelected(Math.max(0, first));
  }, [result]);

  const current = items[selected];
  const row = current?.row;

  const hits = useMemo(() => {
    const list = row?.hits || [];
    return sort === 'distance' ? [...list].sort((a, b) => a.distance - b.distance) : list;
  }, [row, sort]);

  if (running) {
    return (
      <section className="results" aria-label="Batch results">
        <section className="panel batch-overview" aria-live="polite">
          <h2 className="panel-label">Batch</h2>
          <p className="headline">
            Searching {batch.submission?.rows ? `${batch.submission.rows.toLocaleString()} structures` : 'the list'}…
          </p>
          <p className="summary-text">
            {elapsed.toFixed(1)} s so far. A full batch usually takes a few seconds; results for every query arrive together.
          </p>
        </section>
        <div className="panel grid-panel">
          <div className="grid-scroll"><SkeletonGrid count={12} /></div>
        </div>
      </section>
    );
  }

  if (!result) {
    return null;
  }

  const { counts, timing } = result;
  const found = exact.found.size;
  const lines = result.lines;

  function downloadAll() {
    const rows = [];
    const linked = result.results.some((entry) => anyStoreLink(entry.hits || []));
    const header = linked ? [...CSV_HEADER, 'url'] : CSV_HEADER;

    result.results.forEach((entry, position) => {
      const common = [
        position + 1, entry.id ?? '', entry.query, entry.status, entry.canonical ?? '',
        entry.duplicate_of === undefined ? '' : entry.duplicate_of + 1,
        entry.note ?? '', entry.error ?? '',
      ];
      const matches = exact.found.get(position);

      if (entry.status !== 'ok' || !entry.hits?.length) {
        rows.push([...common, '', '', '', '', '', '', ...(linked ? [''] : [])]);
        return;
      }

      entry.hits.forEach((hit, i) => rows.push([
        ...common, i + 1, hit.identifier, hit.smiles, hit.distance.toFixed(4),
        hit.similarity === undefined ? '' : hit.similarity.toFixed(4),
        matches?.has(hit.identifier) ? 'yes' : 'no',
        ...(linked ? [storeLink(hit.identifier)?.url ?? ''] : []),
      ]));
    });

    saveFile(`smallsa-batch-${result.library}.csv`, csvText(header, rows));
  }

  function downloadOne() {
    const matches = exact.found.get(selected);
    const linked = anyStoreLink(hits);
    const rows = hits.map((hit, i) => [
      i + 1, hit.identifier, hit.smiles,
      hit.similarity === undefined ? '' : hit.similarity.toFixed(4),
      hit.distance.toFixed(4),
      matches?.has(hit.identifier) ? 'yes' : 'no',
      ...(linked ? [storeLink(hit.identifier)?.url ?? ''] : []),
    ]);
    const name = (row.id || `query-${selected + 1}`).replace(/[^\w.-]+/g, '_');

    saveFile(`smallsa-${result.library}-${name}.csv`,
      csvText(['rank', 'identifier', 'smiles', 'similarity', 'distance', 'exact_match',
        ...(linked ? ['url'] : [])], rows));
  }

  let extra = null;
  if (row?.duplicate_of !== undefined) {
    extra = `Same molecule as query #${row.duplicate_of + 1} (${rowLabel(row.duplicate_of, lines)}), so it was searched once.`;
  }
  if (row?.note) {
    extra = [extra, fragmentNote(row)].filter(Boolean).join(' ');
  }

  return (
    <section className="results" aria-label="Batch results">
      <section className="panel batch-overview" aria-live="polite">
        <div className="summary-head">
          <h2 className="panel-label">Batch</h2>
          {result.source && <span className="count-pill">{result.source}</span>}
        </div>

        <p className={`headline${found > 0 ? ' is-found' : ''}`}>
          {exact.done
            ? `Found ${found.toLocaleString()} of ${counts.searched.toLocaleString()}`
            : 'Checking for exact matches…'}
        </p>
        <p className="summary-text">
          {exact.done && `${found.toLocaleString()} ${found === 1 ? 'query is' : 'queries are'} in ${libraryName}; the rest show their nearest neighbors. `}
          Pick a query below to see its results. The CSV holds every query&apos;s results in one table.
        </p>

        <dl className="stats">
          <div><dt>Submitted</dt><dd>{counts.submitted.toLocaleString()}</dd></div>
          <div><dt>Unique</dt><dd>{counts.unique.toLocaleString()}</dd></div>
          <div className={counts.failed ? 'is-bad' : ''}><dt>Can&apos;t be read</dt><dd>{counts.failed.toLocaleString()}</dd></div>
          <div><dt>Per query</dt><dd>{counts.unique ? ms(timing.total_ms / counts.unique) : '—'}</dd></div>
          <div><dt>End to end</dt><dd>{ms(timing.total_ms)}</dd></div>
        </dl>

        {stale && (
          <p className="stale">The list or settings changed since this search. Search again to apply them.</p>
        )}

        <div className="batch-overview-foot">
          <QueryPicker items={items} lines={lines} checking={!exact.done}
                       selected={selected} onSelect={setSelected} />
          <div className="control">
            <span className="control-label">Whole batch</span>
            <button type="button" className="btn btn-quiet" onClick={downloadAll}
                    disabled={!exact.done}>
              Download all (CSV)
            </button>
          </div>
        </div>
      </section>

      {row && (
        <>
          <div className="results-top">
            <QueryPanel smiles={row.canonical || row.query} canonical={row.canonical}
                        label={row.id ? `Query #${selected + 1} · ${row.id}` : `Query #${selected + 1}`} />
            <ResultsSummary
              ready
              label="Results for this query"
              hits={hits}
              libraryName={libraryName}
              sort={sort}
              onSort={onSort}
              exactCount={exact.found.get(selected)?.size || 0}
              failure={row.status === 'error' ? `${rowLabel(selected, lines)}: ${row.error}.` : null}
              extra={extra}
              onDownload={downloadOne}
              idsText={() => hits.map((h) => h.identifier).join('\n')}
            />
          </div>

          {row.status === 'ok' && (
            <div className="panel grid-panel">
              <div className="grid-scroll">
                <ResultGrid key={`${runId}-${selected}-${sort}`} hits={hits} sort={sort}
                            exact={exact.found.get(selected) || new Set()} />
              </div>
            </div>
          )}
        </>
      )}
    </section>
  );
}
