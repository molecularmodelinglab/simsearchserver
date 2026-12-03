import { useEffect, useMemo, useRef, useState } from 'react';
import Depiction from './Depiction';
import { rowLabel } from '../batch';

/** Draws only once scrolled into view, so a long list opens at once. */
function LazyDepiction({ smiles }) {
  const box = useRef(null);
  const [seen, setSeen] = useState(false);

  useEffect(() => {
    if (seen || !box.current) {
      return undefined;
    }

    const observer = new IntersectionObserver((entries) => {
      if (entries.some((entry) => entry.isIntersecting)) {
        setSeen(true);
      }
    }, { rootMargin: '120px' });

    observer.observe(box.current);

    return () => observer.disconnect();
  }, [seen]);

  return (
    <div ref={box} className="option-depiction">
      {seen ? <Depiction smiles={smiles} width={120} height={84} /> : <div className="depiction" />}
    </div>
  );
}

export function rowStatus(item, checking) {
  const { row } = item;

  if (row.status === 'error') {
    return ['error', "Can't be read"];
  }
  if (item.exact) {
    return ['found', 'Found'];
  }
  if (checking) {
    return ['pending', '…'];
  }
  return ['neighbors', 'Not in library'];
}

const FILTERS = [
  ['all', 'All', () => true],
  ['found', 'Found', (item) => item.exact],
  ['missing', 'Not found', (item) => item.row.status === 'ok' && !item.exact],
  ['error', "Can't be read", (item) => item.row.status === 'error'],
];

function Option({ item, lines, checking, selected, onPick }) {
  const [tone, status] = rowStatus(item, checking);
  const { row, position } = item;

  return (
    <button type="button" role="option" aria-selected={selected}
            className={`option${selected ? ' is-selected' : ''}`}
            data-position={position}
            onClick={() => onPick(position)}>
      <LazyDepiction smiles={row.canonical || row.query} />
      <span className="option-text">
        <span className="option-title">
          <span className="option-number">#{position + 1}</span>
          {row.id || <span className="option-anon">{rowLabel(position, lines)}</span>}
        </span>
        <code className="option-smiles">{row.query || '(blank)'}</code>
        {row.duplicate_of !== undefined && (
          <span className="option-sub">Same molecule as #{row.duplicate_of + 1}</span>
        )}
      </span>
      <span className={`status-badge is-${tone}`}>{status}</span>
    </button>
  );
}

/**
 * Picks the one query whose results are shown: a dropdown of the submitted
 * structures, with filters, a text search, and previous/next stepping.
 */
export default function QueryPicker({ items, lines, checking, selected, onSelect }) {
  const [open, setOpen] = useState(false);
  const [filter, setFilter] = useState('all');
  const [search, setSearch] = useState('');
  const root = useRef(null);
  const list = useRef(null);
  const searchBox = useRef(null);

  const counts = useMemo(() => Object.fromEntries(
    FILTERS.map(([key, , test]) => [key, items.filter(test).length]),
  ), [items]);

  const shown = useMemo(() => {
    const test = FILTERS.find(([key]) => key === filter)[2];
    const needle = search.trim().toLowerCase();

    return items.filter((item) => test(item) && (!needle
      || (item.row.id || '').toLowerCase().includes(needle)
      || (item.row.query || '').toLowerCase().includes(needle)
      || String(item.position + 1) === needle.replace(/^#/, '')));
  }, [items, filter, search]);

  const current = items[selected];

  useEffect(() => {
    if (!open) {
      return undefined;
    }

    function away(event) {
      if (!root.current?.contains(event.target)) {
        setOpen(false);
      }
    }

    document.addEventListener('pointerdown', away);
    searchBox.current?.focus();
    list.current?.querySelector('.is-selected')?.scrollIntoView({ block: 'nearest' });

    return () => document.removeEventListener('pointerdown', away);
  }, [open]);

  function pick(position) {
    onSelect(position);
    setOpen(false);
  }

  // Steps through every query; the filter only narrows the open list.
  function step(by) {
    onSelect((selected + by + items.length) % items.length);
  }

  function onListKey(event) {
    const options = [...(list.current?.querySelectorAll('.option') || [])];
    const at = options.indexOf(document.activeElement);

    if (event.key === 'ArrowDown' || event.key === 'ArrowUp') {
      event.preventDefault();
      const next = event.key === 'ArrowDown' ? Math.min(options.length - 1, at + 1) : at - 1;
      (next < 0 ? searchBox.current : options[next])?.focus();
    }
  }

  if (!current) {
    return null;
  }

  const [tone, status] = rowStatus(current, checking);

  return (
    <div className="picker" ref={root}
         onKeyDown={(e) => {
           if (e.key === 'Escape' && open) {
             e.stopPropagation();
             setOpen(false);
           }
         }}>
      <span className="control-label">Showing results for</span>

      <div className="picker-row">
        <button type="button" className="picker-step" aria-label="Previous query"
                onClick={() => step(-1)} disabled={items.length < 2}>
          <svg viewBox="0 0 24 24" width="18" height="18" aria-hidden="true">
            <path d="M15 5l-7 7 7 7" fill="none" stroke="currentColor" strokeWidth="2.2" strokeLinecap="round" strokeLinejoin="round" />
          </svg>
        </button>

        <button type="button" className={`picker-trigger${open ? ' is-open' : ''}`}
                aria-haspopup="listbox" aria-expanded={open}
                onClick={() => setOpen((on) => !on)}>
          <Depiction smiles={current.row.canonical || current.row.query} width={120} height={84}
                     className="option-depiction" />
          <span className="option-text">
            <span className="option-title">
              <span className="option-number">#{selected + 1} of {items.length.toLocaleString()}</span>
              {current.row.id || <span className="option-anon">{rowLabel(selected, lines)}</span>}
            </span>
            <code className="option-smiles">{current.row.query || '(blank)'}</code>
          </span>
          <span className={`status-badge is-${tone}`}>{status}</span>
          <svg className="chevron" viewBox="0 0 24 24" width="18" height="18" aria-hidden="true">
            <path d="M6 9l6 6 6-6" fill="none" stroke="currentColor" strokeWidth="2.2" strokeLinecap="round" strokeLinejoin="round" />
          </svg>
        </button>

        <button type="button" className="picker-step" aria-label="Next query"
                onClick={() => step(1)} disabled={items.length < 2}>
          <svg viewBox="0 0 24 24" width="18" height="18" aria-hidden="true">
            <path d="M9 5l7 7-7 7" fill="none" stroke="currentColor" strokeWidth="2.2" strokeLinecap="round" strokeLinejoin="round" />
          </svg>
        </button>
      </div>

      {open && (
        <div className="picker-pop">
          <div className="picker-tools">
            <input ref={searchBox} type="search" value={search}
                   onChange={(e) => setSearch(e.target.value)}
                   onKeyDown={(e) => {
                     if (e.key === 'ArrowDown') {
                       e.preventDefault();
                       list.current?.querySelector('.option')?.focus();
                     }
                     if (e.key === 'Enter') {
                       e.preventDefault();
                       if (shown[0]) {
                         pick(shown[0].position);
                       }
                     }
                   }}
                   placeholder="Search by ID, SMILES or #number"
                   aria-label="Search the queries" />
            <div className="segmented segmented-small" role="radiogroup" aria-label="Show">
              {FILTERS.map(([key, label]) => (
                <button key={key} type="button" role="radio" aria-checked={filter === key}
                        className={filter === key ? 'is-on' : ''}
                        disabled={key !== 'all' && checking && key !== 'error'}
                        onClick={() => setFilter(key)}>
                  {label} <span className="filter-count">{counts[key].toLocaleString()}</span>
                </button>
              ))}
            </div>
          </div>

          <div className="picker-list" role="listbox" aria-label="Queries" ref={list} onKeyDown={onListKey}>
            {shown.length === 0 && <p className="picker-empty">Nothing matches.</p>}
            {shown.map((item) => (
              <Option key={item.position} item={item} lines={lines} checking={checking}
                      selected={item.position === selected} onPick={pick} />
            ))}
          </div>
        </div>
      )}
    </div>
  );
}
