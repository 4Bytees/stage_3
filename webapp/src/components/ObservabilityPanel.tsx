import { useState } from 'react';
import {
  Activity,
  Check,
  Copy,
  Layers,
  Pause,
  Play,
  Radio,
  Server,
  Trash2,
  Zap,
} from 'lucide-react';
import type { WorkerDistributionEntry } from '../hooks/useLiveProbe';
import type { GatewayHealthDto, WorkerResponseMeta } from '../types/search';

interface ObservabilityPanelProps {
  gatewayHealth: GatewayHealthDto | null;
  traces: WorkerResponseMeta[];
  latestTrace: WorkerResponseMeta | null;
  distribution: WorkerDistributionEntry[];
  polling: boolean;
  probing: boolean;
  burstRunning: boolean;
  activeQuery: string;
  onTogglePolling: () => void;
  onProbeOnce: () => void;
  onRunBurst: () => void;
  onClearTraces: () => void;
}

export function ObservabilityPanel({
  gatewayHealth,
  traces,
  latestTrace,
  distribution,
  polling,
  probing,
  burstRunning,
  activeQuery,
  onTogglePolling,
  onProbeOnce,
  onRunBurst,
  onClearTraces,
}: ObservabilityPanelProps) {
  const [selectedIndex, setSelectedIndex] = useState(0);
  const [copiedId, setCopiedId] = useState<string | null>(null);

  const inspected: WorkerResponseMeta | null = traces[selectedIndex] ?? latestTrace;
  const totalRouted = distribution.reduce((acc, item) => acc + item.count, 0);

  const handleCopy = (value: string) => {
    if (navigator.clipboard) {
      void navigator.clipboard.writeText(value);
      setCopiedId(value);
      window.setTimeout(() => setCopiedId(null), 1500);
    }
  };

  return (
    <aside className="space-y-4">
      <section className="rounded-2xl border border-slate-200/90 bg-white p-4 shadow-sm dark:border-slate-800 dark:bg-slate-900/75">
        <div className="flex items-center justify-between gap-2">
          <div className="flex items-center gap-2">
            <Activity className="h-4 w-4 text-cyan-500" />
            <h2 className="text-sm font-semibold text-slate-900 dark:text-white">
              Live Telemetry
            </h2>
          </div>
          <span className="font-mono text-[10px] uppercase tracking-wider text-slate-400">
            Real Headers
          </span>
        </div>

        <div className="mt-3 rounded-xl border border-slate-200 bg-slate-50 p-3 dark:border-slate-800 dark:bg-slate-950/60">
          <div className="flex items-center justify-between text-xs">
            <span className="font-medium text-slate-600 dark:text-slate-300">
              Nginx Gateway
            </span>
            <span
              className={`inline-flex items-center gap-1.5 font-mono text-[11px] font-semibold ${
                gatewayHealth?.ok
                  ? 'text-emerald-600 dark:text-emerald-400'
                  : 'text-rose-600 dark:text-rose-400'
              }`}
            >
              <span
                className={`h-2 w-2 rounded-full ${
                  gatewayHealth?.ok ? 'bg-emerald-500' : 'bg-rose-500'
                }`}
              />
              {gatewayHealth === null
                ? 'PENDING'
                : gatewayHealth.ok
                  ? `200 OK · ${gatewayHealth.latencyMs}ms`
                  : 'UNREACHABLE'}
            </span>
          </div>

          <div className="mt-3 grid grid-cols-2 gap-2">
            <button
              type="button"
              onClick={onTogglePolling}
              aria-pressed={polling}
              className={`inline-flex items-center justify-center gap-1.5 rounded-lg border px-2.5 py-1.5 text-xs font-semibold transition ${
                polling
                  ? 'border-emerald-500/40 bg-emerald-500/15 text-emerald-700 dark:text-emerald-300'
                  : 'border-slate-200 bg-white text-slate-700 hover:border-indigo-400 dark:border-slate-700 dark:bg-slate-900 dark:text-slate-200'
              }`}
            >
              {polling ? <Pause className="h-3.5 w-3.5" /> : <Play className="h-3.5 w-3.5" />}
              {polling ? 'Polling 3s' : 'Live Probe'}
            </button>

            <button
              type="button"
              onClick={onProbeOnce}
              disabled={probing}
              className="inline-flex items-center justify-center gap-1.5 rounded-lg border border-slate-200 bg-white px-2.5 py-1.5 text-xs font-semibold text-slate-700 transition hover:border-indigo-400 disabled:opacity-50 dark:border-slate-700 dark:bg-slate-900 dark:text-slate-200"
            >
              <Radio className={`h-3.5 w-3.5 ${probing ? 'animate-pulse text-cyan-500' : ''}`} />
              Probe now
            </button>
          </div>

          <button
            type="button"
            onClick={onRunBurst}
            disabled={burstRunning}
            title={`Dispatch 6 real GET /search?q=${activeQuery.trim() || 'love'}&limit=1 calls to observe Nginx round-robin`}
            className="mt-2 inline-flex w-full items-center justify-center gap-1.5 rounded-lg border border-indigo-500/30 bg-indigo-500/10 px-3 py-1.5 text-xs font-semibold text-indigo-700 transition hover:bg-indigo-500/20 disabled:opacity-50 dark:text-indigo-300"
          >
            <Zap className={`h-3.5 w-3.5 ${burstRunning ? 'animate-bounce' : ''}`} />
            {burstRunning ? 'Sending 6× burst…' : '6× Round-Robin Load Check'}
          </button>
        </div>

        <div className="mt-4">
          <div className="mb-2 flex items-center justify-between">
            <span className="text-xs font-semibold text-slate-700 dark:text-slate-300">
              Request Header Trace
            </span>
            {inspected && (
              <span
                className={`rounded-md px-1.5 py-0.5 font-mono text-[10px] font-semibold ${
                  inspected.ok
                    ? 'bg-emerald-500/15 text-emerald-700 dark:text-emerald-300'
                    : 'bg-rose-500/15 text-rose-700 dark:text-rose-300'
                }`}
              >
                HTTP {inspected.status} · {inspected.latencyMs}ms
              </span>
            )}
          </div>

          {inspected ? (
            <dl className="space-y-1.5 rounded-xl border border-slate-200 bg-slate-50/80 p-3 font-mono text-[11px] dark:border-slate-800 dark:bg-slate-950/60">
              <TraceRow label="Endpoint" value={inspected.endpoint} />
              <TraceRow label="X-Worker-Id" value={inspected.workerId} highlight />
              <TraceRow label="X-Node-Host" value={inspected.nodeHost} />
              <TraceRow label="X-Node-Id" value={inspected.nodeId} />
              <TraceRow
                label="X-Served-Version"
                value={inspected.servedVersion ? `v${inspected.servedVersion}` : null}
              />
              <div className="flex items-center justify-between gap-2 pt-0.5">
                <dt className="text-slate-400">X-Request-Id</dt>
                <dd className="flex items-center gap-1 truncate text-slate-800 dark:text-slate-200">
                  <span className="truncate">{inspected.requestId ?? '—'}</span>
                  {inspected.requestId && (
                    <button
                      type="button"
                      onClick={() => handleCopy(inspected.requestId!)}
                      aria-label="Copy X-Request-Id"
                      className="rounded p-0.5 text-slate-400 hover:text-indigo-500"
                    >
                      {copiedId === inspected.requestId ? (
                        <Check className="h-3 w-3 text-emerald-500" />
                      ) : (
                        <Copy className="h-3 w-3" />
                      )}
                    </button>
                  )}
                </dd>
              </div>
            </dl>
          ) : (
            <p className="rounded-xl border border-dashed border-slate-200 p-3 text-center text-xs text-slate-400 dark:border-slate-800">
              Run a search or probe to inspect live worker headers.
            </p>
          )}
        </div>
      </section>

      <section className="rounded-2xl border border-slate-200/90 bg-white p-4 shadow-sm dark:border-slate-800 dark:bg-slate-900/75">
        <div className="mb-3 flex items-center justify-between">
          <div className="flex items-center gap-2">
            <Server className="h-4 w-4 text-indigo-500" />
            <h3 className="text-sm font-semibold text-slate-900 dark:text-white">
              Worker Attribution
            </h3>
          </div>
          <span className="font-mono text-[11px] text-slate-400">{totalRouted} reqs</span>
        </div>

        {distribution.length === 0 ? (
          <p className="text-xs text-slate-500 dark:text-slate-400">
            No attributed worker responses captured yet in this session.
          </p>
        ) : (
          <div className="space-y-3">
            {distribution.map((worker) => {
              const pct = totalRouted > 0 ? Math.round((worker.count / totalRouted) * 100) : 0;
              return (
                <div key={`${worker.workerId}-${worker.nodeHost}`} className="space-y-1">
                  <div className="flex items-center justify-between gap-2 font-mono text-[11px]">
                    <span
                      title={`${worker.workerId} (${worker.nodeHost})`}
                      className="truncate font-semibold text-slate-800 dark:text-slate-100"
                    >
                      {worker.workerId}
                      <span className="ml-1 font-normal text-slate-400">({worker.nodeHost})</span>
                    </span>
                    <span className="shrink-0 text-slate-500 dark:text-slate-400">
                      {worker.count} ({pct}%) · {worker.avgLatencyMs}ms
                    </span>
                  </div>
                  <div className="h-2 w-full overflow-hidden rounded-full bg-slate-100 dark:bg-slate-800">
                    <div
                      className="h-full rounded-full bg-gradient-to-r from-indigo-500 to-cyan-400 transition-all"
                      style={{ width: `${pct}%` }}
                    />
                  </div>
                  {worker.lastServedVersion && (
                    <p className="font-mono text-[10px] text-slate-400">
                      last X-Served-Version: v{worker.lastServedVersion}
                    </p>
                  )}
                </div>
              );
            })}
          </div>
        )}
      </section>

      <section className="rounded-2xl border border-slate-200/90 bg-white p-4 shadow-sm dark:border-slate-800 dark:bg-slate-900/75">
        <div className="mb-3 flex items-center justify-between">
          <div className="flex items-center gap-2">
            <Layers className="h-4 w-4 text-emerald-500" />
            <h3 className="text-sm font-semibold text-slate-900 dark:text-white">
              Recent Requests
            </h3>
          </div>
          {traces.length > 0 && (
            <button
              type="button"
              onClick={() => {
                setSelectedIndex(0);
                onClearTraces();
              }}
              aria-label="Clear request history"
              className="rounded-md p-1 text-slate-400 transition hover:bg-slate-100 hover:text-rose-500 dark:hover:bg-slate-800"
            >
              <Trash2 className="h-3.5 w-3.5" />
            </button>
          )}
        </div>

        {traces.length === 0 ? (
          <p className="text-xs text-slate-500 dark:text-slate-400">
            Completed public API calls appear here in real time.
          </p>
        ) : (
          <ul className="max-h-56 space-y-1.5 overflow-y-auto pr-1">
            {traces.map((trace, idx) => {
              const selected = idx === selectedIndex;
              return (
                <li key={`${trace.timestampIso}-${idx}`}>
                  <button
                    type="button"
                    onClick={() => setSelectedIndex(idx)}
                    aria-pressed={selected}
                    className={`flex w-full items-center justify-between gap-2 rounded-lg border px-2.5 py-1.5 text-left font-mono text-[11px] transition ${
                      selected
                        ? 'border-indigo-500/50 bg-indigo-500/10 text-indigo-900 dark:text-indigo-200'
                        : 'border-transparent bg-slate-50 text-slate-700 hover:border-slate-200 dark:bg-slate-950/50 dark:text-slate-300 dark:hover:border-slate-800'
                    }`}
                  >
                    <span className="flex min-w-0 items-center gap-1.5">
                      <span
                        className={`h-2 w-2 shrink-0 rounded-full ${
                          trace.ok
                            ? 'bg-emerald-500'
                            : trace.status >= 500
                              ? 'bg-rose-500'
                              : 'bg-amber-500'
                        }`}
                      />
                      <span title={trace.workerId ?? undefined} className="truncate">
                        {trace.workerId ?? `HTTP ${trace.status}`}
                      </span>
                    </span>
                    <span className="shrink-0 text-[10px] text-slate-400">
                      {trace.status} · {trace.latencyMs}ms
                    </span>
                  </button>
                </li>
              );
            })}
          </ul>
        )}
      </section>
    </aside>
  );
}

function TraceRow({
  label,
  value,
  highlight = false,
}: {
  label: string;
  value: string | null;
  highlight?: boolean;
}) {
  return (
    <div className="flex items-center justify-between gap-2">
      <dt className="shrink-0 text-slate-400">{label}</dt>
      <dd
        className={`truncate ${
          highlight
            ? 'font-semibold text-indigo-600 dark:text-indigo-300'
            : 'text-slate-800 dark:text-slate-200'
        }`}
        title={value ?? undefined}
      >
        {value ?? '—'}
      </dd>
    </div>
  );
}
