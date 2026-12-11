import { useCallback, useEffect, useRef, useState } from 'react';
import { fetchFilters, fetchGatewayHealth, searchBooks, SearchApiError } from '../api/client';
import type { GatewayHealthDto, WorkerResponseMeta } from '../types/search';

const MAX_HISTORY = 24;

export interface WorkerDistributionEntry {
  workerId: string;
  nodeHost: string;
  count: number;
  lastServedVersion: string | null;
  avgLatencyMs: number;
}

export interface UseLiveProbeReturn {
  gatewayHealth: GatewayHealthDto | null;
  traces: WorkerResponseMeta[];
  latestTrace: WorkerResponseMeta | null;
  distribution: WorkerDistributionEntry[];
  polling: boolean;
  probing: boolean;
  burstRunning: boolean;
  recordTrace: (meta: WorkerResponseMeta) => void;
  clearTraces: () => void;
  togglePolling: () => void;
  probeOnce: () => Promise<void>;
  runLoadBalanceBurst: (query: string, count?: number) => Promise<void>;
}

export function computeWorkerDistribution(traces: WorkerResponseMeta[]): WorkerDistributionEntry[] {
  const map = new Map<
    string,
    { workerId: string; nodeHost: string; count: number; totalLatency: number; lastServedVersion: string | null }
  >();
  for (const trace of traces) {
    if (!trace.workerId) continue;
    const key = `${trace.workerId}::${trace.nodeHost ?? ''}`;
    const existing = map.get(key);
    if (existing) {
      existing.count += 1;
      existing.totalLatency += trace.latencyMs;
      // traces is newest-first ([latest, ..., oldest]): preserve the newest non-null servedVersion
      if (existing.lastServedVersion === null && trace.servedVersion !== null) {
        existing.lastServedVersion = trace.servedVersion;
      }
    } else {
      map.set(key, {
        workerId: trace.workerId,
        nodeHost: trace.nodeHost ?? 'unknown',
        count: 1,
        totalLatency: trace.latencyMs,
        lastServedVersion: trace.servedVersion,
      });
    }
  }
  return Array.from(map.values())
    .map((entry) => ({
      workerId: entry.workerId,
      nodeHost: entry.nodeHost,
      count: entry.count,
      lastServedVersion: entry.lastServedVersion,
      avgLatencyMs: Math.round((entry.totalLatency / entry.count) * 10) / 10,
    }))
    .sort((a, b) => b.count - a.count || a.workerId.localeCompare(b.workerId));
}

export function useLiveProbe(intervalMs = 3_000): UseLiveProbeReturn {
  const [gatewayHealth, setGatewayHealth] = useState<GatewayHealthDto | null>(null);
  const [traces, setTraces] = useState<WorkerResponseMeta[]>([]);
  const [polling, setPolling] = useState(false);
  const [probing, setProbing] = useState(false);
  const [burstRunning, setBurstRunning] = useState(false);
  const mountedRef = useRef(true);
  const inFlightRef = useRef(false);
  const burstInFlightRef = useRef(false);

  const recordTrace = useCallback((meta: WorkerResponseMeta) => {
    setTraces((prev) => [meta, ...prev].slice(0, MAX_HISTORY));
  }, []);

  const clearTraces = useCallback(() => {
    setTraces([]);
  }, []);

  const probeOnce = useCallback(async () => {
    if (inFlightRef.current) return;
    inFlightRef.current = true;
    setProbing(true);
    try {
      const health = await fetchGatewayHealth();
      if (!mountedRef.current) return;
      setGatewayHealth(health);

      try {
        const filtersRes = await fetchFilters(undefined, 5_000);
        if (mountedRef.current) {
          recordTrace(filtersRes.meta);
        }
      } catch (err) {
        if (mountedRef.current && err instanceof SearchApiError && err.meta) {
          recordTrace(err.meta);
        }
      }
    } finally {
      inFlightRef.current = false;
      if (mountedRef.current) {
        setProbing(false);
      }
    }
  }, [recordTrace]);

  const runLoadBalanceBurst = useCallback(
    async (query: string, count = 6) => {
      if (burstInFlightRef.current) return;
      burstInFlightRef.current = true;
      const effectiveQuery = query.trim() || 'love';
      setBurstRunning(true);
      try {
        for (let i = 0; i < count; i += 1) {
          if (!mountedRef.current) break;
          try {
            const res = await searchBooks(
              { q: effectiveQuery, author: '', language: '', year: '', offset: 0, limit: 1 },
              undefined,
              5_000
            );
            if (mountedRef.current) {
              recordTrace(res.meta);
            }
          } catch (err) {
            if (mountedRef.current && err instanceof SearchApiError && err.meta) {
              recordTrace(err.meta);
            }
          }
        }
      } finally {
        burstInFlightRef.current = false;
        if (mountedRef.current) {
          setBurstRunning(false);
        }
      }
    },
    [recordTrace]
  );

  // Initial gateway liveness check on mount
  useEffect(() => {
    mountedRef.current = true;
    fetchGatewayHealth()
      .then((health) => {
        if (mountedRef.current) setGatewayHealth(health);
      })
      .catch(() => {
        // handled inside fetchGatewayHealth
      });
    return () => {
      mountedRef.current = false;
    };
  }, []);

  // Optional live polling loop (e.g. during failover / chaos live demo)
  useEffect(() => {
    if (!polling) return;
    void probeOnce();
    const id = window.setInterval(() => {
      void probeOnce();
    }, intervalMs);
    return () => window.clearInterval(id);
  }, [polling, intervalMs, probeOnce]);

  const togglePolling = useCallback(() => {
    setPolling((prev) => !prev);
  }, []);

  return {
    gatewayHealth,
    traces,
    latestTrace: traces[0] ?? null,
    distribution: computeWorkerDistribution(traces),
    polling,
    probing,
    burstRunning,
    recordTrace,
    clearTraces,
    togglePolling,
    probeOnce,
    runLoadBalanceBurst,
  };
}
