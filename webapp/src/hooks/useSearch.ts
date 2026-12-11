import { useCallback, useEffect, useRef, useState } from 'react';
import { isAbortError, searchBooks, SearchApiError } from '../api/client';
import {
  DEFAULT_SEARCH_PARAMS,
  type SearchQueryParams,
  type SearchResponseDto,
  type WorkerResponseMeta,
} from '../types/search';

export function readParamsFromUrl(searchString: string): SearchQueryParams {
  const qs = new URLSearchParams(searchString);
  const rawOffset = Number.parseInt(qs.get('offset') ?? '0', 10);
  const rawLimit = Number.parseInt(qs.get('limit') ?? '20', 10);
  return {
    q: qs.get('q') ?? '',
    author: qs.get('author') ?? '',
    language: qs.get('language') ?? '',
    year: qs.get('year') ?? '',
    offset: Number.isFinite(rawOffset) && rawOffset >= 0 ? rawOffset : 0,
    limit: Number.isFinite(rawLimit) && rawLimit >= 1 && rawLimit <= 100 ? rawLimit : 20,
  };
}

function syncParamsToUrl(params: SearchQueryParams): void {
  if (typeof window === 'undefined') return;
  const qs = new URLSearchParams();
  if (params.q.trim()) qs.set('q', params.q.trim());
  if (params.author.trim()) qs.set('author', params.author.trim());
  if (params.language.trim()) qs.set('language', params.language.trim());
  if (params.year.trim()) qs.set('year', params.year.trim());
  if (params.offset > 0) qs.set('offset', String(params.offset));
  if (params.limit !== 20) qs.set('limit', String(params.limit));
  const query = qs.toString();
  const nextUrl = query ? `${window.location.pathname}?${query}` : window.location.pathname;
  window.history.replaceState(null, '', nextUrl);
}

export interface UseSearchReturn {
  params: SearchQueryParams;
  result: SearchResponseDto | null;
  meta: WorkerResponseMeta | null;
  loading: boolean;
  error: SearchApiError | null;
  hasSearched: boolean;
  executeSearch: (next: SearchQueryParams) => void;
  updateParams: (patch: Partial<SearchQueryParams>, runImmediately?: boolean) => void;
  resetAll: () => void;
  retry: () => void;
}

export function useSearch(onTrace?: (meta: WorkerResponseMeta) => void): UseSearchReturn {
  const [params, setParams] = useState<SearchQueryParams>(() =>
    typeof window !== 'undefined' ? readParamsFromUrl(window.location.search) : DEFAULT_SEARCH_PARAMS
  );
  const [result, setResult] = useState<SearchResponseDto | null>(null);
  const [meta, setMeta] = useState<WorkerResponseMeta | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<SearchApiError | null>(null);
  const [hasSearched, setHasSearched] = useState(false);

  const abortRef = useRef<AbortController | null>(null);
  const paramsRef = useRef(params);
  paramsRef.current = params;
  const onTraceRef = useRef(onTrace);
  onTraceRef.current = onTrace;

  const runFetch = useCallback((target: SearchQueryParams) => {
    abortRef.current?.abort();
    const trimmedQ = target.q.trim();
    if (!trimmedQ) {
      setError(
        new SearchApiError({
          kind: 'bad_request',
          status: 400,
          errorTitle: 'Query Required',
          detail: "Enter a search term in parameter 'q' (minimum 3 characters recommended).",
          meta: null,
        })
      );
      setResult(null);
      setLoading(false);
      return;
    }

    const controller = new AbortController();
    abortRef.current = controller;
    setLoading(true);
    setError(null);
    setHasSearched(true);
    syncParamsToUrl(target);

    searchBooks(target, controller.signal)
      .then((res) => {
        if (controller.signal.aborted) {
          return;
        }
        setResult(res.data);
        setMeta(res.meta);
        onTraceRef.current?.(res.meta);
      })
      .catch((err: unknown) => {
        if (controller.signal.aborted || isAbortError(err)) {
          return;
        }
        if (err instanceof SearchApiError) {
          setError(err);
          setResult(null);
          if (err.meta) {
            setMeta(err.meta);
            onTraceRef.current?.(err.meta);
          }
          return;
        }
        setError(
          new SearchApiError({
            kind: 'server_error',
            status: 0,
            errorTitle: 'Unexpected Search Error',
            detail: 'An unexpected client error occurred while executing the search.',
            meta: null,
          })
        );
        setResult(null);
      })
      .finally(() => {
        if (!controller.signal.aborted) {
          setLoading(false);
        }
      });
  }, []);

  // Automatically run if URL already contains ?q=...
  useEffect(() => {
    if (paramsRef.current.q.trim()) {
      runFetch(paramsRef.current);
    }
    return () => abortRef.current?.abort();
  }, [runFetch]);

  const executeSearch = useCallback(
    (next: SearchQueryParams) => {
      setParams(next);
      runFetch(next);
    },
    [runFetch]
  );

  const updateParams = useCallback(
    (patch: Partial<SearchQueryParams>, runImmediately = false) => {
      const merged: SearchQueryParams = { ...paramsRef.current, ...patch };
      setParams(merged);
      if (runImmediately && merged.q.trim()) {
        runFetch(merged);
      }
    },
    [runFetch]
  );

  const resetAll = useCallback(() => {
    abortRef.current?.abort();
    setParams(DEFAULT_SEARCH_PARAMS);
    setResult(null);
    setError(null);
    setHasSearched(false);
    setLoading(false);
    syncParamsToUrl(DEFAULT_SEARCH_PARAMS);
  }, []);

  const retry = useCallback(() => {
    runFetch(paramsRef.current);
  }, [runFetch]);

  return {
    params,
    result,
    meta,
    loading,
    error,
    hasSearched,
    executeSearch,
    updateParams,
    resetAll,
    retry,
  };
}
