import { BookOpenCheck, Compass, SearchX, SlidersHorizontal, X } from 'lucide-react';
import type { SearchResponseDto, WorkerResponseMeta } from '../types/search';
import { BookCard } from './BookCard';

interface ResultsListProps {
  result: SearchResponseDto | null;
  meta: WorkerResponseMeta | null;
  loading: boolean;
  hasSearched: boolean;
  onSelectBook: (bookId: number) => void;
  onRemoveFilter: (key: 'author' | 'language' | 'year') => void;
  onJumpFirstPage: () => void;
  onQuickQuery: (term: string) => void;
}

export function ResultsList({
  result,
  meta,
  loading,
  hasSearched,
  onSelectBook,
  onRemoveFilter,
  onJumpFirstPage,
  onQuickQuery,
}: ResultsListProps) {
  if (loading) {
    return (
      <div className="space-y-3" aria-busy="true" aria-label="Loading search results">
        <div className="h-10 w-64 animate-pulse rounded-xl bg-slate-200/80 dark:bg-slate-800/80" />
        <div className="grid gap-4 sm:grid-cols-2">
          {Array.from({ length: 6 }).map((_, idx) => (
            <div
              key={idx}
              className="h-40 animate-pulse rounded-2xl border border-slate-200/80 bg-white/70 p-4 dark:border-slate-800 dark:bg-slate-900/50"
            />
          ))}
        </div>
      </div>
    );
  }

  if (!hasSearched && !result) {
    return (
      <div className="rounded-2xl border border-dashed border-slate-300 bg-white/70 p-8 text-center dark:border-slate-800 dark:bg-slate-900/40 sm:p-12">
        <span className="mx-auto flex h-12 w-12 items-center justify-center rounded-2xl bg-indigo-500/10 text-indigo-500">
          <Compass className="h-6 w-6" />
        </span>
        <h2 className="mt-4 text-lg font-semibold text-slate-900 dark:text-white">
          Query the Distributed Inverted Index
        </h2>
        <p className="mx-auto mt-2 max-w-lg text-sm text-slate-600 dark:text-slate-400">
          Every query travels strictly through the public Nginx gateway (<code className="font-mono">/search</code>,{' '}
          <code className="font-mono">/books/&#123;id&#125;</code>,{' '}
          <code className="font-mono">/search/filters</code>) to Consul-discovered ready workers and
          exposes live worker attribution (<code className="font-mono">X-Worker-Id</code>,{' '}
          <code className="font-mono">X-Node-Host</code>,{' '}
          <code className="font-mono">X-Served-Version</code>).
        </p>
        <div className="mt-5 flex flex-wrap items-center justify-center gap-2">
          {['love', 'whale', 'commonterm'].map((term) => (
            <button
              key={term}
              type="button"
              onClick={() => onQuickQuery(term)}
              className="rounded-xl border border-indigo-500/30 bg-indigo-500/10 px-3.5 py-2 font-mono text-xs font-semibold text-indigo-700 transition hover:bg-indigo-500/20 dark:text-indigo-300"
            >
              Try q=&quot;{term}&quot;
            </button>
          ))}
        </div>
      </div>
    );
  }

  if (!result) {
    return null;
  }

  const appliedEntries = (
    ['author', 'language', 'year'] as const
  ).filter((k) => Boolean(result.filters[k]));

  const rangeStart = result.results.length > 0 ? result.offset + 1 : 0;
  const rangeEnd = result.offset + result.results.length;

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-2 rounded-2xl border border-slate-200/80 bg-white px-4 py-3 text-xs shadow-sm dark:border-slate-800 dark:bg-slate-900/70">
        <div className="flex flex-wrap items-center gap-2">
          <BookOpenCheck className="h-4 w-4 text-indigo-500" />
          <span className="font-medium text-slate-700 dark:text-slate-200">
            {result.total === 0 ? (
              <>
                No matches for <code className="font-mono font-semibold">&quot;{result.query}&quot;</code>
              </>
            ) : result.results.length === 0 ? (
              <>
                Empty page (offset {result.offset}) ·{' '}
                <span className="font-mono font-semibold text-indigo-600 dark:text-indigo-300">
                  {result.total}
                </span>{' '}
                total matches
              </>
            ) : (
              <>
                Showing{' '}
                <span className="font-mono font-semibold">
                  {rangeStart}–{rangeEnd}
                </span>{' '}
                of{' '}
                <span className="font-mono font-semibold text-indigo-600 dark:text-indigo-300">
                  {result.total}
                </span>{' '}
                matches for <code className="font-mono font-semibold">&quot;{result.query}&quot;</code>
              </>
            )}
          </span>
        </div>

        {meta && (
          <div className="flex flex-wrap items-center gap-1.5 font-mono text-[11px] text-slate-500 dark:text-slate-400">
            {meta.workerId && (
              <span
                title={meta.workerId}
                className="max-w-[14rem] truncate rounded-md bg-slate-100 px-2 py-0.5 text-slate-700 dark:bg-slate-800 dark:text-slate-200"
              >
                {meta.workerId}
              </span>
            )}
            {meta.servedVersion && (
              <span className="rounded-md bg-indigo-500/10 px-2 py-0.5 text-indigo-600 dark:text-indigo-300">
                v{meta.servedVersion}
              </span>
            )}
            <span className="rounded-md bg-emerald-500/10 px-2 py-0.5 text-emerald-700 dark:text-emerald-300">
              {meta.latencyMs}ms
            </span>
          </div>
        )}
      </div>

      {appliedEntries.length > 0 && (
        <div className="flex flex-wrap items-center gap-2 text-xs">
          <span className="inline-flex items-center gap-1 text-slate-500 dark:text-slate-400">
            <SlidersHorizontal className="h-3.5 w-3.5" />
            Active filters:
          </span>
          {appliedEntries.map((key) => (
            <span
              key={key}
              className="inline-flex items-center gap-1.5 rounded-full border border-indigo-500/30 bg-indigo-500/10 px-2.5 py-0.5 font-mono text-xs text-indigo-700 dark:text-indigo-300"
            >
              {key}={result.filters[key]}
              <button
                type="button"
                onClick={() => onRemoveFilter(key)}
                aria-label={`Remove ${key} filter`}
                className="rounded-full p-0.5 hover:bg-indigo-500/20"
              >
                <X className="h-3 w-3" />
              </button>
            </span>
          ))}
        </div>
      )}

      {result.results.length === 0 && result.total > 0 && (
        <div className="rounded-2xl border border-amber-500/30 bg-amber-500/10 p-6 text-center">
          <p className="text-sm font-semibold text-amber-900 dark:text-amber-200">
            Offset {result.offset} is past the last result, but {result.total} matching books exist.
          </p>
          <p className="mt-1 text-xs text-amber-800/80 dark:text-amber-300/80">
            Verified exact global count preserved by both Design A and Design B backends.
          </p>
          <button
            type="button"
            onClick={onJumpFirstPage}
            className="mt-3 rounded-xl bg-amber-600 px-4 py-2 text-xs font-semibold text-white transition hover:bg-amber-500"
          >
            Jump to page 1
          </button>
        </div>
      )}

      {result.results.length === 0 && result.total === 0 && (
        <div className="rounded-2xl border border-slate-200/90 bg-white p-8 text-center dark:border-slate-800 dark:bg-slate-900/60">
          <SearchX className="mx-auto h-10 w-10 text-slate-400" />
          <h3 className="mt-3 text-base font-semibold text-slate-900 dark:text-white">
            No books matched your query
          </h3>
          <p className="mx-auto mt-1 max-w-md text-xs text-slate-500 dark:text-slate-400">
            Note: stop-words and tokens shorter than 3 letters normalize to an empty term in{' '}
            <code className="font-mono">BodyTokenizer</code>. Try a different term or relax active
            filters.
          </p>
        </div>
      )}

      {result.results.length > 0 && (
        <div className="grid gap-4 sm:grid-cols-2">
          {result.results.map((book, idx) => (
            <BookCard
              key={book.book_id}
              book={book}
              rank={result.offset + idx + 1}
              onSelect={onSelectBook}
            />
          ))}
        </div>
      )}
    </div>
  );
}
