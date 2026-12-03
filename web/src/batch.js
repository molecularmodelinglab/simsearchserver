import { useCallback, useEffect, useMemo, useState } from 'react';
import { searchBatch } from './api';
import { canonicalize, rdkit } from './rdkit';

const TABLE_TYPES = { csv: 'text/csv', tsv: 'text/tsv' };
const VALIDATE_DELAY = 450;

/**
 * One structure per line, optionally followed by an id; blanks and `#`
 * comments are skipped. The same rules as the service's text/plain reader,
 * kept here so each entry remembers the line it came from.
 */
export function parseLines(text) {
  const entries = [];
  const lines = [];

  text.split(/\r?\n/).forEach((raw, i) => {
    const line = raw.trim();

    if (!line || line.startsWith('#')) {
      return;
    }

    const smiles = line.split(/\s+/, 1)[0];
    const id = line.slice(smiles.length).trim();

    entries.push(id ? { smiles, id } : { smiles });
    lines.push(i + 1);
  });

  return { entries, lines };
}

function tableType(name, text) {
  const extension = name.toLowerCase().split('.').pop();

  if (TABLE_TYPES[extension]) {
    return TABLE_TYPES[extension];
  }

  // Unknown extension: a header naming a smiles column marks a table.
  const header = text.split(/\r?\n/, 1)[0].toLowerCase();

  if (/(^|[,\t;])\s*"?smiles"?\s*([,\t;]|$)/.test(header) && /[,\t;]/.test(header)) {
    return header.includes('\t') ? TABLE_TYPES.tsv : TABLE_TYPES.csv;
  }

  return null;
}

export function formatBytes(bytes) {
  if (bytes < 1024) {
    return `${bytes} B`;
  }
  if (bytes < 1024 * 1024) {
    return `${(bytes / 1024).toFixed(1)} kB`;
  }
  return `${(bytes / 1024 / 1024).toFixed(1)} MB`;
}

/** Seconds since `running` turned on, ticking while it stays on. */
export function useElapsed(running) {
  const [elapsed, setElapsed] = useState(0);

  useEffect(() => {
    if (!running) {
      return undefined;
    }

    const started = performance.now();
    setElapsed(0);
    const timer = setInterval(() => setElapsed((performance.now() - started) / 1000), 100);

    return () => clearInterval(timer);
  }, [running]);

  return elapsed;
}

/**
 * The list being assembled, its dry-run check, and the batch search itself.
 *
 * A pasted list goes to the service as JSON entries rather than as text/plain:
 * the service reads any body starting with `[` as JSON, and so would refuse a
 * list whose first SMILES is bracketed, such as `[NH4+]`. A CSV or TSV file is
 * sent untouched, so the service's table reader stays the only one.
 */
export function useBatch({ library, count, limits }) {
  const [text, setText] = useState('');
  const [file, setFile] = useState(null);
  const [check, setCheck] = useState({ state: 'idle' });
  const [running, setRunning] = useState(false);
  const [error, setError] = useState(null);
  const [result, setResult] = useState(null);
  const [runId, setRunId] = useState(0);

  const submission = useMemo(() => {
    if (file) {
      return { type: file.type, body: file.content, bytes: file.size, rows: null, lines: null, label: file.name };
    }

    const { entries, lines } = parseLines(text);

    if (!entries.length) {
      return null;
    }

    const body = JSON.stringify({ smiles: entries });

    return { type: 'application/json', body, bytes: new Blob([body]).size, rows: entries.length, lines, label: null };
  }, [text, file]);

  let blocker = null;
  if (submission && submission.bytes > limits.max_body_bytes) {
    blocker = `This list is ${formatBytes(submission.bytes)}; the limit is ${formatBytes(limits.max_body_bytes)}.`;
  } else if (submission?.rows > limits.max_batch_size) {
    blocker = `This list has ${submission.rows.toLocaleString()} structures; the limit is ${limits.max_batch_size.toLocaleString()} per search.`;
  }

  // A dry run on every change, so unreadable rows show up before the search.
  useEffect(() => {
    if (!submission || blocker) {
      setCheck({ state: 'idle' });
      return undefined;
    }

    const controller = new AbortController();
    setCheck((previous) => ({ ...previous, state: 'checking' }));

    const timer = setTimeout(() => {
      searchBatch({
        body: submission.body, type: submission.type, library, validateOnly: true,
        signal: controller.signal,
      })
        .then((body) => setCheck({ state: 'done', body, lines: submission.lines }))
        .catch((e) => {
          if (e.name !== 'AbortError') {
            setCheck({ state: 'error', message: e.message });
          }
        });
    }, VALIDATE_DELAY);

    return () => {
      clearTimeout(timer);
      controller.abort();
    };
  }, [submission, blocker, library]);

  const loadFile = useCallback(async (chosen) => {
    setError(null);

    if (chosen.size > limits.max_body_bytes) {
      setError(`${chosen.name} is ${formatBytes(chosen.size)}; the limit is ${formatBytes(limits.max_body_bytes)}.`);
      return;
    }

    let content;
    try {
      content = await chosen.text();
    } catch {
      setError(`Could not read ${chosen.name}.`);
      return;
    }

    const type = tableType(chosen.name, content);

    if (type) {
      setFile({ name: chosen.name, size: chosen.size, type, content });
    } else {
      // A plain list goes into the box, where it can still be edited.
      setFile(null);
      setText(content.replace(/^\uFEFF/, ''));
    }
  }, [limits.max_body_bytes]);

  const addStructure = useCallback((smiles) => {
    setText((current) => {
      const kept = current.replace(/\s+$/, '');
      return kept ? `${kept}\n${smiles}` : smiles;
    });
  }, []);

  const run = useCallback(async () => {
    if (!submission) {
      setError('Add at least one structure: paste SMILES, choose a file, or draw one and add it to the list.');
      return;
    }

    if (blocker) {
      setError(blocker);
      return;
    }

    setRunning(true);
    setError(null);

    try {
      const body = await searchBatch({
        body: submission.body, type: submission.type, library, n: count,
      });

      setResult({
        ...body,
        requested: count,
        lines: submission.lines,
        source: submission.label,
        submitted: submission.body,
      });
      setRunId((id) => id + 1);
    } catch (e) {
      // The previous results stay on screen; only the error is new.
      setError(e.status === 429
        ? `Another batch is running on the server. Try again in about ${e.retryAfter || 15} seconds.`
        : e.message);
    } finally {
      setRunning(false);
    }
  }, [submission, blocker, library, count]);

  const stale = Boolean(result) && (
    result.library !== library
    || result.requested !== count
    || result.submitted !== submission?.body);

  return {
    text, setText, file, removeFile: () => setFile(null), loadFile, addStructure,
    submission, blocker, check, running, error, setError, result, runId, run, stale,
  };
}

/**
 * Which hits are the query itself, per row, by canonical SMILES from this
 * RDKit build on both sides. Worked through in slices so a large batch does
 * not freeze the page.
 */
export function useExactMatches(result) {
  const [state, setState] = useState({ found: new Map(), done: true });

  useEffect(() => {
    let live = true;
    setState({ found: new Map(), done: !result });

    if (!result) {
      return undefined;
    }

    const rows = result.results;

    rdkit().then((module) => {
      const found = new Map();
      const memo = new Map();
      let i = 0;

      const step = () => {
        if (!live) {
          return;
        }

        const end = Math.min(rows.length, i + 25);

        for (; i < end; i += 1) {
          const row = rows[i];

          if (row.status !== 'ok' || !row.hits?.length) {
            continue;
          }

          let matches = memo.get(row.canonical);

          if (!matches) {
            matches = new Set();
            const query = canonicalize(module, row.canonical);

            if (query) {
              row.hits.forEach((hit) => {
                // A shared structure always scores 1.0, so only those need parsing.
                if (hit.similarity !== undefined && hit.similarity < 0.999) {
                  return;
                }
                if (canonicalize(module, hit.smiles) === query) {
                  matches.add(hit.identifier);
                }
              });
            }

            memo.set(row.canonical, matches);
          }

          if (matches.size) {
            found.set(i, matches);
          }
        }

        if (i < rows.length) {
          setTimeout(step, 0);
        } else {
          setState({ found, done: true });
        }
      };

      step();
    }).catch(() => live && setState({ found: new Map(), done: true }));

    return () => {
      live = false;
    };
  }, [result]);

  return state;
}

/** Where a row came from, in the words the submitter would use. */
export function rowLabel(position, lines) {
  return lines ? `line ${lines[position]}` : `row ${position + 1}`;
}
