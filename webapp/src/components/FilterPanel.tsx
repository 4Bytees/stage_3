import { Filter, RefreshCw, RotateCcw } from 'lucide-react';
import {
  formatLanguageLabel,
  SUPPORTED_LANGUAGES,
  type SearchQueryParams,
} from '../types/search';

interface FilterPanelProps {
  params: SearchQueryParams;
  availableLanguages: string[];
  availableYears: number[];
  facetsLoading: boolean;
  facetsError: string | null;
  onUpdate: (patch: Partial<SearchQueryParams>, runImmediately?: boolean) => void;
  onRefreshFacets: () => void;
  onClearFilters: () => void;
}

const PAGE_SIZE_OPTIONS = [10, 20, 50, 100];

export function FilterPanel({
  params,
  availableLanguages,
  availableYears,
  facetsLoading,
  facetsError,
  onUpdate,
  onRefreshFacets,
  onClearFilters,
}: FilterPanelProps) {
  const activeFilterCount = [params.author.trim(), params.language.trim(), params.year.trim()].filter(
    Boolean
  ).length;

  const languageOptions =
    availableLanguages.length > 0 ? availableLanguages : [...SUPPORTED_LANGUAGES];

  const yearError =
    params.year.trim().length > 0 &&
    (!/^\d{4}$/.test(params.year.trim()) ||
      Number(params.year.trim()) < 1000 ||
      Number(params.year.trim()) > 9999);

  return (
    <aside className="rounded-2xl border border-slate-200/90 bg-white p-4 shadow-sm dark:border-slate-800 dark:bg-slate-900/75">
      <div className="mb-4 flex items-center justify-between gap-2">
        <div className="flex items-center gap-2">
          <Filter className="h-4 w-4 text-indigo-500" />
          <h2 className="text-sm font-semibold text-slate-900 dark:text-white">
            Faceted Filters
          </h2>
          {activeFilterCount > 0 && (
            <span className="rounded-full bg-indigo-500/15 px-2 py-0.5 font-mono text-[11px] font-semibold text-indigo-600 dark:text-indigo-300">
              {activeFilterCount}
            </span>
          )}
        </div>
        <div className="flex items-center gap-1">
          <button
            type="button"
            onClick={onRefreshFacets}
            disabled={facetsLoading}
            title="Reload facets from GET /search/filters"
            aria-label="Refresh facets"
            className="rounded-lg p-1.5 text-slate-500 transition hover:bg-slate-100 hover:text-slate-900 disabled:opacity-50 dark:text-slate-400 dark:hover:bg-slate-800 dark:hover:text-slate-100"
          >
            <RefreshCw className={`h-3.5 w-3.5 ${facetsLoading ? 'animate-spin' : ''}`} />
          </button>
          {activeFilterCount > 0 && (
            <button
              type="button"
              onClick={onClearFilters}
              title="Clear filters"
              aria-label="Clear filters"
              className="rounded-lg p-1.5 text-slate-500 transition hover:bg-slate-100 hover:text-rose-600 dark:text-slate-400 dark:hover:bg-slate-800 dark:hover:text-rose-400"
            >
              <RotateCcw className="h-3.5 w-3.5" />
            </button>
          )}
        </div>
      </div>

      {facetsError && (
        <p className="mb-3 rounded-lg border border-amber-500/30 bg-amber-500/10 px-2.5 py-2 text-xs text-amber-800 dark:text-amber-300">
          Facets unavailable ({facetsError}). Showing supported ISO language defaults.
        </p>
      )}

      <div className="space-y-4">
        <div>
          <label
            htmlFor="filter-author"
            className="mb-1.5 block text-xs font-medium text-slate-700 dark:text-slate-300"
          >
            Author (literal substring)
          </label>
          <input
            id="filter-author"
            type="text"
            value={params.author}
            onChange={(e) => onUpdate({ author: e.target.value, offset: 0 }, false)}
            onKeyDown={(e) => {
              if (e.key === 'Enter' && params.q.trim()) {
                e.preventDefault();
                onUpdate({ offset: 0 }, true);
              }
            }}
            placeholder="e.g. Melville, Austen, Émile…"
            className="w-full rounded-xl border border-slate-200 bg-slate-50 px-3 py-2 text-sm text-slate-900 placeholder:text-slate-400 focus:border-indigo-500 focus:bg-white focus:outline-none focus:ring-2 focus:ring-indigo-500/20 dark:border-slate-700 dark:bg-slate-950/70 dark:text-slate-100 dark:focus:bg-slate-950"
          />
          <p className="mt-1 text-[11px] text-slate-500 dark:text-slate-400">
            Case-insensitive Unicode match; <code className="font-mono">%</code>,{' '}
            <code className="font-mono">_</code>, quotes treated literally.
          </p>
        </div>

        <div>
          <div className="mb-1.5 flex items-center justify-between">
            <label
              htmlFor="filter-language"
              className="text-xs font-medium text-slate-700 dark:text-slate-300"
            >
              Language (ISO-639-1)
            </label>
            {availableLanguages.length > 0 && (
              <span className="font-mono text-[10px] text-slate-400">
                {availableLanguages.length} indexed
              </span>
            )}
          </div>
          <select
            id="filter-language"
            value={params.language}
            onChange={(e) => onUpdate({ language: e.target.value, offset: 0 }, true)}
            className="w-full rounded-xl border border-slate-200 bg-slate-50 px-3 py-2 text-sm text-slate-900 focus:border-indigo-500 focus:bg-white focus:outline-none focus:ring-2 focus:ring-indigo-500/20 dark:border-slate-700 dark:bg-slate-950/70 dark:text-slate-100 dark:focus:bg-slate-950"
          >
            <option value="">All languages</option>
            {languageOptions.map((code) => (
              <option key={code} value={code}>
                {formatLanguageLabel(code)}
              </option>
            ))}
          </select>
        </div>

        <div>
          <div className="mb-1.5 flex items-center justify-between">
            <label
              htmlFor="filter-year"
              className="text-xs font-medium text-slate-700 dark:text-slate-300"
            >
              Publication Year
            </label>
            {availableYears.length > 0 && (
              <span className="font-mono text-[10px] text-slate-400">
                {availableYears[0]}–{availableYears[availableYears.length - 1]}
              </span>
            )}
          </div>
          <input
            id="filter-year"
            type="text"
            inputMode="numeric"
            list="indexed-years-list"
            value={params.year}
            onChange={(e) => onUpdate({ year: e.target.value, offset: 0 }, false)}
            onKeyDown={(e) => {
              if (e.key === 'Enter' && params.q.trim()) {
                e.preventDefault();
                onUpdate({ offset: 0 }, true);
              }
            }}
            placeholder="4-digit year (e.g. 1851)"
            className={`w-full rounded-xl border bg-slate-50 px-3 py-2 font-mono text-sm text-slate-900 placeholder:font-sans placeholder:text-slate-400 focus:bg-white focus:outline-none focus:ring-2 dark:bg-slate-950/70 dark:text-slate-100 dark:focus:bg-slate-950 ${
              yearError
                ? 'border-rose-500 focus:border-rose-500 focus:ring-rose-500/20'
                : 'border-slate-200 focus:border-indigo-500 focus:ring-indigo-500/20 dark:border-slate-700'
            }`}
          />
          <datalist id="indexed-years-list">
            {availableYears.map((y) => (
              <option key={y} value={String(y)} />
            ))}
          </datalist>
          {yearError && (
            <p className="mt-1 text-[11px] text-rose-600 dark:text-rose-400">
              Must be a 4-digit integer between 1000 and 9999.
            </p>
          )}
          {availableYears.length > 0 && (
            <div className="mt-2 flex flex-wrap gap-1.5">
              {availableYears.slice(0, 8).map((y) => {
                const selected = params.year === String(y);
                return (
                  <button
                    key={y}
                    type="button"
                    onClick={() =>
                      onUpdate({ year: selected ? '' : String(y), offset: 0 }, true)
                    }
                    className={`rounded-md border px-2 py-0.5 font-mono text-[11px] transition ${
                      selected
                        ? 'border-indigo-500 bg-indigo-600 text-white'
                        : 'border-slate-200 bg-slate-50 text-slate-600 hover:border-indigo-400 dark:border-slate-700 dark:bg-slate-800/70 dark:text-slate-300'
                    }`}
                  >
                    {y}
                  </button>
                );
              })}
            </div>
          )}
        </div>

        <div className="border-t border-slate-200/80 pt-4 dark:border-slate-800">
          <label
            htmlFor="filter-limit"
            className="mb-1.5 block text-xs font-medium text-slate-700 dark:text-slate-300"
          >
            Results per page (<code className="font-mono">limit</code>)
          </label>
          <select
            id="filter-limit"
            value={params.limit}
            onChange={(e) =>
              onUpdate({ limit: Number.parseInt(e.target.value, 10), offset: 0 }, true)
            }
            className="w-full rounded-xl border border-slate-200 bg-slate-50 px-3 py-2 font-mono text-sm text-slate-900 focus:border-indigo-500 focus:bg-white focus:outline-none focus:ring-2 focus:ring-indigo-500/20 dark:border-slate-700 dark:bg-slate-950/70 dark:text-slate-100 dark:focus:bg-slate-950"
          >
            {PAGE_SIZE_OPTIONS.map((size) => (
              <option key={size} value={size}>
                {size} books / page
              </option>
            ))}
          </select>
        </div>

        <button
          type="button"
          onClick={() => onUpdate({ offset: 0 }, true)}
          disabled={!params.q.trim() || yearError}
          className="w-full rounded-xl border border-indigo-500/30 bg-indigo-500/10 px-3 py-2 text-xs font-semibold text-indigo-700 transition hover:bg-indigo-500/20 disabled:cursor-not-allowed disabled:opacity-45 dark:text-indigo-300"
        >
          Apply filters
        </button>
      </div>
    </aside>
  );
}
