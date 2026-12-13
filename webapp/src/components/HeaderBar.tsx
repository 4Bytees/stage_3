import { useState, type FormEvent } from 'react';
import { BookOpen, Hash, Moon, ShieldCheck, Sun } from 'lucide-react';
import type { Theme } from '../hooks/useTheme';
import type { GatewayHealthDto } from '../types/search';

interface HeaderBarProps {
  theme: Theme;
  onToggleTheme: () => void;
  gatewayHealth: GatewayHealthDto | null;
  onLookupBookId: (bookId: number) => void;
  onResetWorkspace: () => void;
}

export function HeaderBar({
  theme,
  onToggleTheme,
  gatewayHealth,
  onLookupBookId,
  onResetWorkspace,
}: HeaderBarProps) {
  const [bookIdInput, setBookIdInput] = useState('');
  const [idError, setIdError] = useState<string | null>(null);

  const handleLookup = (e: FormEvent) => {
    e.preventDefault();
    const parsed = Number.parseInt(bookIdInput.trim(), 10);
    if (!Number.isFinite(parsed) || parsed <= 0 || String(parsed) !== bookIdInput.trim()) {
      setIdError('Positive integer ID required');
      return;
    }
    setIdError(null);
    onLookupBookId(parsed);
    setBookIdInput('');
  };

  const healthDotClass =
    gatewayHealth === null
      ? 'bg-slate-400'
      : gatewayHealth.ok
        ? 'bg-emerald-500 shadow-[0_0_8px_rgba(16,185,129,0.75)]'
        : 'bg-rose-500 shadow-[0_0_8px_rgba(244,63,94,0.75)]';

  const healthLabel =
    gatewayHealth === null
      ? 'Checking gateway…'
      : gatewayHealth.ok
        ? `Gateway OK · ${gatewayHealth.latencyMs}ms`
        : 'Gateway offline';

  return (
    <header className="sticky top-0 z-30 border-b border-slate-200/80 bg-white/85 backdrop-blur-md dark:border-slate-800/80 dark:bg-[#0B101B]/85">
      <div className="mx-auto flex max-w-7xl flex-wrap items-center justify-between gap-3 px-4 py-3 sm:px-6">
        <div className="flex items-center gap-3">
          <button
            type="button"
            onClick={onResetWorkspace}
            aria-label="Reset search workspace"
            className="group flex items-center gap-2.5 rounded-xl text-left focus:outline-none focus-visible:ring-2 focus-visible:ring-indigo-500/60 focus-visible:ring-offset-2 dark:focus-visible:ring-offset-[#0B101B]"
            title="Reset search workspace"
          >
            <span className="flex h-9 w-9 items-center justify-center rounded-xl bg-gradient-to-br from-indigo-500 to-cyan-500 text-white shadow-sm transition-transform group-hover:scale-105">
              <BookOpen className="h-5 w-5" />
            </span>
            <div>
              <div className="flex items-center gap-2">
                <span className="text-sm font-bold tracking-tight text-slate-900 dark:text-white sm:text-base">
                  4Bytees Search
                </span>
                <span className="rounded-md border border-indigo-500/30 bg-indigo-500/10 px-1.5 py-0.5 font-mono text-[10px] font-semibold uppercase tracking-wider text-indigo-600 dark:text-indigo-300">
                  Stage 3
                </span>
              </div>
              <p className="hidden text-xs text-slate-500 dark:text-slate-400 sm:block">
                Distributed Search Engine · Public Gateway Console
              </p>
            </div>
          </button>
        </div>

        <div className="flex flex-wrap items-center gap-2 sm:gap-3">
          <form onSubmit={handleLookup} className="relative flex items-center" aria-label="Lookup book by ID">
            <Hash className="pointer-events-none absolute left-2.5 h-3.5 w-3.5 text-slate-400" />
            <input
              type="text"
              inputMode="numeric"
              value={bookIdInput}
              onChange={(e) => {
                setBookIdInput(e.target.value);
                if (idError) setIdError(null);
              }}
              placeholder="Book ID…"
              aria-label="Lookup book by ID"
              className="w-28 rounded-lg border border-slate-200 bg-slate-50 py-1.5 pl-7 pr-2 font-mono text-xs text-slate-900 placeholder:text-slate-400 focus:border-indigo-500 focus:bg-white focus:outline-none focus:ring-2 focus:ring-indigo-500/20 dark:border-slate-700/80 dark:bg-slate-900/70 dark:text-slate-100 dark:focus:bg-slate-900 sm:w-32"
            />
            <button
              type="submit"
              className="ml-1.5 rounded-lg border border-slate-200 bg-white px-2.5 py-1.5 text-xs font-medium text-slate-700 transition hover:border-indigo-500/50 hover:text-indigo-600 dark:border-slate-700 dark:bg-slate-900 dark:text-slate-200 dark:hover:border-indigo-400/50 dark:hover:text-indigo-300"
            >
              Open
            </button>
            {idError && (
              <span
                role="alert"
                className="absolute left-0 top-full mt-1 whitespace-nowrap rounded-md bg-rose-600 px-2 py-0.5 text-[11px] font-medium text-white shadow"
              >
                {idError}
              </span>
            )}
          </form>

          <div
            className="hidden items-center gap-2 rounded-lg border border-slate-200 bg-slate-50 px-2.5 py-1.5 font-mono text-xs text-slate-700 dark:border-slate-800 dark:bg-slate-900/70 dark:text-slate-300 md:flex"
            title="Live Nginx gateway health (GET /gateway/health)"
          >
            <span className={`h-2 w-2 rounded-full ${healthDotClass}`} />
            <span>{healthLabel}</span>
          </div>

          <span
            className="hidden items-center gap-1 rounded-lg border border-emerald-500/25 bg-emerald-500/10 px-2 py-1.5 font-mono text-[11px] text-emerald-700 dark:text-emerald-300 lg:inline-flex"
            title="Public API isolation enforced by Nginx gateway (403 on internal routes)"
          >
            <ShieldCheck className="h-3.5 w-3.5" />
            Public API
          </span>

          <button
            type="button"
            onClick={onToggleTheme}
            aria-label={theme === 'dark' ? 'Switch to light theme' : 'Switch to dark theme'}
            className="flex h-8 w-8 items-center justify-center rounded-lg border border-slate-200 bg-white text-slate-600 transition hover:border-indigo-500/50 hover:text-indigo-600 dark:border-slate-700 dark:bg-slate-900 dark:text-slate-300 dark:hover:text-indigo-300"
          >
            {theme === 'dark' ? <Sun className="h-4 w-4" /> : <Moon className="h-4 w-4" />}
          </button>
        </div>
      </div>
    </header>
  );
}
