import { useCallback, useState } from 'react';
import { BookDetailModal } from '../components/BookDetailModal';
import { ErrorBanner } from '../components/ErrorBanner';
import { FilterPanel } from '../components/FilterPanel';
import { HeaderBar } from '../components/HeaderBar';
import { ObservabilityPanel } from '../components/ObservabilityPanel';
import { Pagination } from '../components/Pagination';
import { ResultsList } from '../components/ResultsList';
import { SearchBar } from '../components/SearchBar';
import { useFilters } from '../hooks/useFilters';
import { useLiveProbe } from '../hooks/useLiveProbe';
import { useSearch } from '../hooks/useSearch';
import { useTheme } from '../hooks/useTheme';

export function SearchWorkspace() {
  const { theme, toggleTheme } = useTheme();
  const liveProbe = useLiveProbe(3_000);
  const filters = useFilters(liveProbe.recordTrace);
  const search = useSearch(liveProbe.recordTrace);
  const [selectedBookId, setSelectedBookId] = useState<number | null>(null);

  const handleQuickQuery = useCallback(
    (term: string) => {
      search.executeSearch({
        ...search.params,
        q: term,
        offset: 0,
      });
    },
    [search]
  );

  const handleClearFilters = useCallback(() => {
    search.updateParams({ author: '', language: '', year: '', offset: 0 }, true);
  }, [search]);

  const handleRemoveFilter = useCallback(
    (key: 'author' | 'language' | 'year') => {
      search.updateParams({ [key]: '', offset: 0 }, true);
    },
    [search]
  );

  return (
    <div className="bg-grid-subtle flex min-h-screen flex-col">
      <HeaderBar
        theme={theme}
        onToggleTheme={toggleTheme}
        gatewayHealth={liveProbe.gatewayHealth}
        onLookupBookId={setSelectedBookId}
        onResetWorkspace={search.resetAll}
      />

      <main className="mx-auto w-full max-w-7xl flex-1 px-4 py-6 sm:px-6">
        <SearchBar
          query={search.params.q}
          loading={search.loading}
          onQueryChange={(q) => search.updateParams({ q }, false)}
          onSubmit={() => search.executeSearch({ ...search.params, offset: 0 })}
          onQuickQuery={handleQuickQuery}
        />

        <div className="mt-6 grid grid-cols-1 gap-6 lg:grid-cols-12">
          <div className="lg:col-span-3">
            <FilterPanel
              params={search.params}
              availableLanguages={filters.languages}
              availableYears={filters.years}
              facetsLoading={filters.loading}
              facetsError={filters.error ? filters.error.errorTitle : null}
              onUpdate={search.updateParams}
              onRefreshFacets={filters.refresh}
              onClearFilters={handleClearFilters}
            />
          </div>

          <div className="space-y-4 lg:col-span-6">
            {search.error && <ErrorBanner error={search.error} onRetry={search.retry} />}

            <ResultsList
              result={search.result}
              meta={search.meta}
              loading={search.loading}
              hasSearched={search.hasSearched}
              onSelectBook={setSelectedBookId}
              onRemoveFilter={handleRemoveFilter}
              onJumpFirstPage={() => search.updateParams({ offset: 0 }, true)}
              onQuickQuery={handleQuickQuery}
            />

            {search.result && search.result.total > 0 && (
              <Pagination
                total={search.result.total}
                offset={search.result.offset}
                limit={search.result.limit}
                onPageChange={(nextOffset) => search.updateParams({ offset: nextOffset }, true)}
              />
            )}
          </div>

          <div className="lg:col-span-3">
            <ObservabilityPanel
              gatewayHealth={liveProbe.gatewayHealth}
              traces={liveProbe.traces}
              latestTrace={liveProbe.latestTrace}
              distribution={liveProbe.distribution}
              polling={liveProbe.polling}
              probing={liveProbe.probing}
              burstRunning={liveProbe.burstRunning}
              activeQuery={search.params.q}
              onTogglePolling={liveProbe.togglePolling}
              onProbeOnce={() => void liveProbe.probeOnce()}
              onRunBurst={() => void liveProbe.runLoadBalanceBurst(search.params.q, 6)}
              onClearTraces={liveProbe.clearTraces}
            />
          </div>
        </div>
      </main>

      <footer className="border-t border-slate-200/80 bg-white/60 py-4 text-center text-xs text-slate-500 dark:border-slate-800/80 dark:bg-slate-950/40 dark:text-slate-400">
        4Bytees · Stage 3 Distributed Search Engine (ULPGC) · Strictly isolated public API client (
        <code className="font-mono">/search</code>, <code className="font-mono">/books/&#123;id&#125;</code>,{' '}
        <code className="font-mono">/search/filters</code>,{' '}
        <code className="font-mono">/gateway/health</code>)
      </footer>

      <BookDetailModal
        bookId={selectedBookId}
        onClose={() => setSelectedBookId(null)}
        onTrace={liveProbe.recordTrace}
      />
    </div>
  );
}
