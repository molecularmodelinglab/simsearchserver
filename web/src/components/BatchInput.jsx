import { useRef, useState } from 'react';
import { formatBytes, rowLabel } from '../batch';

const ACCEPT = '.smi,.smiles,.txt,.csv,.tsv,text/plain,text/csv,text/tab-separated-values';
const SHOWN_PROBLEMS = 50;

function CheckLine({ batch }) {
  const { check, blocker, submission } = batch;

  if (blocker) {
    return <p className="check is-bad" role="alert">{blocker}</p>;
  }

  if (!submission) {
    return null;
  }

  if (check.state === 'error') {
    return <p className="check is-bad" role="alert">{check.message}</p>;
  }

  if (check.state !== 'done') {
    return <p className="check is-checking">Checking the list…</p>;
  }

  const { counts, results } = check.body;
  const repeats = counts.searched - counts.unique;
  const salts = results.filter((row) => row.note).length;
  const problems = results
    .map((row, position) => ({ row, position }))
    .filter(({ row }) => row.status === 'error');

  return (
    <div className={`check${counts.failed ? ' has-problems' : ' is-good'}`} aria-live="polite">
      <p className="check-counts">
        <strong>{counts.submitted.toLocaleString()}</strong> {counts.submitted === 1 ? 'structure' : 'structures'}
        {' · '}<strong>{counts.unique.toLocaleString()}</strong> unique
        {repeats > 0 && <> · {repeats.toLocaleString()} {repeats === 1 ? 'repeat' : 'repeats'}, searched once</>}
        {salts > 0 && <> · {salts} reduced to the largest fragment</>}
        {counts.failed > 0
          ? <> · <span className="check-bad">{counts.failed.toLocaleString()} can&apos;t be read</span></>
          : <> · <span className="check-ok">all readable</span></>}
      </p>

      {problems.length > 0 && (
        <details className="check-problems" open={problems.length <= 5}>
          <summary>
            {problems.length === 1 ? 'Show the row that will be skipped' : `Show the ${problems.length} rows that will be skipped`}
          </summary>
          <ul>
            {problems.slice(0, SHOWN_PROBLEMS).map(({ row, position }) => (
              <li key={position}>
                <span className="problem-where">{rowLabel(position, check.lines)}</span>
                <code>{row.query || '(blank)'}</code>
                <span className="problem-why">{row.error}</span>
              </li>
            ))}
          </ul>
          {problems.length > SHOWN_PROBLEMS && (
            <p className="note">…and {problems.length - SHOWN_PROBLEMS} more. They are listed in the CSV after the search.</p>
          )}
        </details>
      )}
    </div>
  );
}

export default function BatchInput({ batch, drawn, limits, elapsed }) {
  const picker = useRef(null);
  const [over, setOver] = useState(false);
  const { text, setText, file, removeFile, loadFile, addStructure, submission, running, error } = batch;
  const rows = submission?.rows;

  function onDrop(event) {
    event.preventDefault();
    setOver(false);
    const chosen = event.dataTransfer.files?.[0];
    if (chosen) {
      loadFile(chosen);
    }
  }

  return (
    <form className="batch" onSubmit={(e) => {
      e.preventDefault();
      batch.run();
    }}>
      <div className="drawn-row">
        <span className="control-label">From the editor</span>
        <code className="drawn-smiles" title={drawn}>{drawn || 'Draw a structure above'}</code>
        <button type="button" className="btn btn-secondary btn-small"
                disabled={!drawn || Boolean(file) || running}
                title={file ? 'Remove the file to edit the list' : 'Append the drawn structure to the list'}
                onClick={() => addStructure(drawn)}>
          + Add to list
        </button>
      </div>

      {file ? (
        <div className="file-chip">
          <svg viewBox="0 0 24 24" width="22" height="22" aria-hidden="true">
            <path d="M6 2.5h8l4.5 4.5v14.5H6z" fill="none" stroke="currentColor" strokeWidth="1.7" strokeLinejoin="round" />
            <path d="M14 2.5V7h4.5M9 12h6M9 15.5h6" fill="none" stroke="currentColor" strokeWidth="1.7" strokeLinecap="round" />
          </svg>
          <span className="file-name">{file.name}</span>
          <span className="file-meta">{file.type === 'text/tsv' ? 'TSV' : 'CSV'} · {formatBytes(file.size)}</span>
          <button type="button" className="chip-button" onClick={removeFile} disabled={running}>
            Remove
          </button>
        </div>
      ) : (
        <div className={`list-field${over ? ' is-over' : ''}`}
             onDragOver={(e) => {
               e.preventDefault();
               setOver(true);
             }}
             onDragLeave={() => setOver(false)}
             onDrop={onDrop}>
          <textarea
            value={text}
            onChange={(e) => setText(e.target.value)}
            placeholder={'One SMILES per line, optionally followed by an ID:\nCC(=O)Oc1ccccc1C(=O)O aspirin\nCN1C=NC2=C1C(=O)N(C(=O)N2C)C caffeine'}
            spellCheck={false}
            autoComplete="off"
            aria-label="SMILES list"
            rows={8}
            disabled={running}
          />
          <span className={`list-count${rows > limits.max_batch_size ? ' is-over' : ''}`}>
            {(rows || 0).toLocaleString()}/{limits.max_batch_size.toLocaleString()}
          </span>
          {over && <div className="drop-hint">Drop the file to load it</div>}
        </div>
      )}

      <div className="batch-actions">
        <input ref={picker} type="file" accept={ACCEPT} hidden
               onChange={(e) => {
                 const chosen = e.target.files?.[0];
                 e.target.value = '';
                 if (chosen) {
                   loadFile(chosen);
                 }
               }} />
        <button type="button" className="btn btn-secondary" disabled={running}
                onClick={() => picker.current?.click()}>
          Choose file…
        </button>
        {!file && text && (
          <button type="button" className="btn btn-secondary" disabled={running}
                  onClick={() => setText('')}>
            Clear
          </button>
        )}
        <span className="batch-formats">
          .smi or .txt (SMILES then ID), or .csv / .tsv with a <code>smiles</code> column
          and an optional <code>id</code> or <code>name</code>. Drag a file onto the box.
        </span>
        <button type="submit" className="btn btn-primary" disabled={running}>
          <svg viewBox="0 0 24 24" width="17" height="17" aria-hidden="true">
            <circle cx="10.5" cy="10.5" r="6.5" fill="none" stroke="currentColor" strokeWidth="2.2" />
            <path d="M15.5 15.5L21 21" stroke="currentColor" strokeWidth="2.4" strokeLinecap="round" />
          </svg>
          {running ? `Searching… ${elapsed.toFixed(1)} s` : 'Find the needles'}
        </button>
      </div>

      {error && <p className="error" role="alert">{error}</p>}
      <CheckLine batch={batch} />
    </form>
  );
}
