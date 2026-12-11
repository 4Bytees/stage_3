import { act, renderHook } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  buildSearchEndpoint,
  extractWorkerMeta,
  fetchBookById,
  fetchGatewayHealth,
  searchBooks,
  SearchApiError,
} from '../api/client';
import { computeWorkerDistribution, useLiveProbe } from '../hooks/useLiveProbe';
import { DEFAULT_SEARCH_PARAMS } from '../types/search';

describe('API client & header telemetry contract', () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it('builds exact SearchHandlers query parameters without empty optional filters', () => {
    const endpoint = buildSearchEndpoint({
      ...DEFAULT_SEARCH_PARAMS,
      q: '  whale ',
      author: 'Émile O\'Brien 100%_',
      language: 'FR',
      year: '1885',
      offset: 20,
      limit: 50,
    });
    expect(endpoint).toBe(
      '/search?q=whale&author=%C3%89mile+O%27Brien+100%25_&language=fr&year=1885&offset=20&limit=50'
    );

    const minimal = buildSearchEndpoint({
      ...DEFAULT_SEARCH_PARAMS,
      q: 'love',
    });
    expect(minimal).toBe('/search?q=love&offset=0&limit=20');
  });

  it('extracts all five real worker response headers cleanly', () => {
    const response = new Response('{}', {
      status: 200,
      headers: {
        'X-Request-Id': 'req-abc',
        'X-Node-Id': 'w3',
        'X-Worker-Id': 'worker-w3',
        'X-Node-Host': '192.168.1.103',
        'X-Served-Version': '7',
      },
    });
    const meta = extractWorkerMeta(response, '/search?q=love', 14.37);
    expect(meta.status).toBe(200);
    expect(meta.ok).toBe(true);
    expect(meta.latencyMs).toBe(14.4);
    expect(meta.requestId).toBe('req-abc');
    expect(meta.nodeId).toBe('w3');
    expect(meta.workerId).toBe('worker-w3');
    expect(meta.nodeHost).toBe('192.168.1.103');
    expect(meta.servedVersion).toBe('7');
  });

  it('parses HTTP 200 SearchResponseDto and classifies 400, 404, 502, and 503 errors', async () => {
    const fetchMock = vi.spyOn(globalThis, 'fetch');

    // 200 OK
    fetchMock.mockResolvedValueOnce(
      new Response(
        JSON.stringify({
          query: 'whale',
          filters: { language: 'en' },
          total: 1,
          offset: 0,
          limit: 20,
          results: [
            {
              book_id: 2701,
              title: 'Moby Dick',
              author: 'Herman Melville',
              language: 'en',
              year: 1851,
            },
          ],
        }),
        {
          status: 200,
          headers: {
            'Content-Type': 'application/json',
            'X-Worker-Id': 'worker-w3',
            'X-Node-Host': 'w3',
            'X-Served-Version': '2',
          },
        }
      )
    );

    const ok = await searchBooks({ ...DEFAULT_SEARCH_PARAMS, q: 'whale', language: 'en' });
    expect(ok.data.total).toBe(1);
    expect(ok.data.results[0]?.book_id).toBe(2701);
    expect(ok.meta.workerId).toBe('worker-w3');

    // 502 Bad Gateway (HTML from Nginx when 0 ready search workers)
    fetchMock.mockResolvedValueOnce(
      new Response('<html>502 Bad Gateway</html>', {
        status: 502,
        headers: { 'Content-Type': 'text/html' },
      })
    );
    await expect(
      searchBooks({ ...DEFAULT_SEARCH_PARAMS, q: 'whale' })
    ).rejects.toMatchObject({
      kind: 'bad_gateway',
      status: 502,
    });

    // 503 Service Unavailable (sanitized ApiErrors JSON)
    fetchMock.mockResolvedValueOnce(
      new Response(
        JSON.stringify({
          error: 'Service Unavailable',
          message: 'Storage backend is temporarily unavailable.',
        }),
        {
          status: 503,
          headers: {
            'Content-Type': 'application/json',
            'X-Worker-Id': 'worker-w4',
          },
        }
      )
    );
    await expect(
      searchBooks({ ...DEFAULT_SEARCH_PARAMS, q: 'whale' })
    ).rejects.toMatchObject({
      kind: 'service_unavailable',
      status: 503,
      detail: 'Storage backend is temporarily unavailable.',
    });

    // 404 Not Found on /books/999999
    fetchMock.mockResolvedValueOnce(
      new Response(
        JSON.stringify({
          error: 'Not Found',
          message: 'Book with ID 999999 was not found.',
        }),
        { status: 404, headers: { 'Content-Type': 'application/json' } }
      )
    );
    await expect(fetchBookById(999999)).rejects.toBeInstanceOf(SearchApiError);
  });

  it('handles gateway health success and network offline cleanly', async () => {
    const fetchMock = vi.spyOn(globalThis, 'fetch');
    fetchMock.mockResolvedValueOnce(new Response('ok\n', { status: 200 }));
    const healthy = await fetchGatewayHealth();
    expect(healthy.ok).toBe(true);
    expect(healthy.body).toBe('ok');

    fetchMock.mockRejectedValueOnce(new TypeError('Failed to fetch'));
    const offline = await fetchGatewayHealth();
    expect(offline.ok).toBe(false);
    expect(offline.status).toBe(0);
  });

  it('computes worker routing distribution keeping newest X-Served-Version from newest-first traces', () => {
    // traces buffer is newest-first ([latest, ..., oldest]) as produced by recordTrace
    const dist = computeWorkerDistribution([
      {
        endpoint: '/search?q=love',
        status: 200,
        latencyMs: 12,
        timestampIso: '2026-01-01T00:00:02Z',
        requestId: 'r3',
        nodeId: 'w4',
        workerId: 'worker-w4',
        nodeHost: 'w4',
        servedVersion: '4',
        ok: true,
      },
      {
        endpoint: '/search?q=love',
        status: 200,
        latencyMs: 20,
        timestampIso: '2026-01-01T00:00:01Z',
        requestId: 'r2',
        nodeId: 'w3',
        workerId: 'worker-w3',
        nodeHost: 'w3',
        servedVersion: '4',
        ok: true,
      },
      {
        endpoint: '/search?q=love',
        status: 200,
        latencyMs: 10,
        timestampIso: '2026-01-01T00:00:00Z',
        requestId: 'r1',
        nodeId: 'w3',
        workerId: 'worker-w3',
        nodeHost: 'w3',
        servedVersion: '3',
        ok: true,
      },
    ]);

    expect(dist).toHaveLength(2);
    expect(dist[0]).toMatchObject({
      workerId: 'worker-w3',
      count: 2,
      avgLatencyMs: 15,
      lastServedVersion: '4',
    });
    expect(dist[1]).toMatchObject({
      workerId: 'worker-w4',
      count: 1,
      avgLatencyMs: 12,
      lastServedVersion: '4',
    });
  });

  it('prevents overlapping concurrent probeOnce() executions while a probe is in flight', async () => {
    let resolveSlowHealth: ((res: Response) => void) | null = null;
    const fetchMock = vi.spyOn(globalThis, 'fetch');

    // Initial mount health check resolves immediately
    fetchMock.mockResolvedValueOnce(new Response('ok\n', { status: 200 }));

    const { result, unmount } = renderHook(() => useLiveProbe(3_000));
    await act(async () => {
      await Promise.resolve();
    });

    // Next probeOnce() hangs on /api/gateway/health until released
    fetchMock.mockImplementationOnce(
      () =>
        new Promise<Response>((resolve) => {
          resolveSlowHealth = resolve;
        })
    );
    fetchMock.mockResolvedValueOnce(
      new Response(JSON.stringify({ languages: ['en'], years: [2024] }), {
        status: 200,
        headers: { 'Content-Type': 'application/json', 'X-Worker-Id': 'worker-w3', 'X-Served-Version': '5' },
      })
    );

    await act(async () => {
      const p1 = result.current.probeOnce();
      // Trigger overlapping second call while first is still in flight — must be skipped by inFlightRef
      const p2 = result.current.probeOnce();
      // Only 1 initial mount call + 1 slow health call should have fired (NOT 2 overlapping probes)
      expect(fetchMock).toHaveBeenCalledTimes(2);
      resolveSlowHealth!(new Response('ok\n', { status: 200 }));
      await Promise.all([p1, p2]);
    });

    // Initial mount (1) + probeOnce health (1) + probeOnce filters (1) = 3 total calls
    expect(fetchMock).toHaveBeenCalledTimes(3);
    unmount();
  });

  it('prevents overlapping concurrent runLoadBalanceBurst() executions while a burst is in flight', async () => {
    // Arrange
    let resolveFirstSearch: ((res: Response) => void) | null = null;
    const fetchMock = vi.spyOn(globalThis, 'fetch');
    fetchMock.mockResolvedValueOnce(new Response('ok\n', { status: 200 }));

    const { result, unmount } = renderHook(() => useLiveProbe(3_000));
    await act(async () => {
      await Promise.resolve();
    });

    const searchPayload = JSON.stringify({
      query: 'love',
      total: 1,
      offset: 0,
      limit: 1,
      results: [],
    });
    const headers = {
      'Content-Type': 'application/json',
      'X-Worker-Id': 'worker-w2',
      'X-Served-Version': '5',
    };

    fetchMock.mockImplementationOnce(
      () =>
        new Promise<Response>((resolve) => {
          resolveFirstSearch = resolve;
        })
    );
    fetchMock.mockResolvedValueOnce(new Response(searchPayload, { status: 200, headers }));

    // Act & Assert
    await act(async () => {
      const p1 = result.current.runLoadBalanceBurst('love', 2);
      const p2 = result.current.runLoadBalanceBurst('love', 2);
      expect(fetchMock).toHaveBeenCalledTimes(2);
      resolveFirstSearch!(new Response(searchPayload, { status: 200, headers }));
      await Promise.all([p1, p2]);
    });

    expect(fetchMock).toHaveBeenCalledTimes(3);
    unmount();
  });

  it('classifies invalid JSON on HTTP 200 as server_error while preserving response metadata', async () => {
    // Arrange
    const fetchMock = vi.spyOn(globalThis, 'fetch');
    fetchMock.mockResolvedValueOnce(
      new Response('<html>unexpected html</html>', {
        status: 200,
        headers: {
          'Content-Type': 'text/html',
          'X-Worker-Id': 'worker-w2',
          'X-Served-Version': '7',
        },
      })
    );

    // Act
    let caught: unknown;
    try {
      await searchBooks({ q: 'love', author: '', language: '', year: '', offset: 0, limit: 10 });
    } catch (err) {
      caught = err;
    }

    // Assert
    expect(caught).toBeInstanceOf(SearchApiError);
    const apiErr = caught as SearchApiError;
    expect(apiErr.kind).toBe('server_error');
    expect(apiErr.meta?.workerId).toBe('worker-w2');
    expect(apiErr.meta?.servedVersion).toBe('7');
  });

  it('recognizes cross-realm AbortError on caller cancellation without misclassifying as network_error', async () => {
    // Arrange
    const controller = new AbortController();
    const crossRealmAbort = Object.assign(new Error('Aborted'), { name: 'AbortError' });
    const fetchMock = vi.spyOn(globalThis, 'fetch');
    fetchMock.mockImplementationOnce(() => {
      controller.abort();
      return Promise.reject(crossRealmAbort);
    });

    // Act
    let caught: unknown;
    try {
      await searchBooks(
        { q: 'love', author: '', language: '', year: '', offset: 0, limit: 10 },
        controller.signal
      );
    } catch (err) {
      caught = err;
    }

    // Assert
    expect(caught).toBe(crossRealmAbort);
    expect(caught).not.toBeInstanceOf(SearchApiError);
  });

  it('rejects non-positive or non-integer book IDs in fetchBookById without calling fetch', async () => {
    // Arrange
    const fetchMock = vi.spyOn(globalThis, 'fetch');

    // Act & Assert
    await expect(fetchBookById(0)).rejects.toThrow();
    await expect(fetchBookById(-5)).rejects.toThrow();
    await expect(fetchBookById(1.5)).rejects.toThrow();
    await expect(fetchBookById(Number.NaN)).rejects.toThrow();
    expect(fetchMock).not.toHaveBeenCalled();
  });
});
