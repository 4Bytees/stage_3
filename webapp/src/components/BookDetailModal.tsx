import { useEffect, useState } from 'react';
import { BookOpen, Calendar, ExternalLink, Globe, Hash, Loader2, Server, User, X } from 'lucide-react';
import { fetchBookById, SearchApiError } from '../api/client';
import { formatLanguageLabel, type BookDto, type WorkerResponseMeta } from '../types/search';
import { ErrorBanner } from './ErrorBanner';

interface BookDetailModalProps {
  bookId: number | null;
  onClose: () => void;
  onTrace?: (meta: WorkerResponseMeta) => void;
}

export function BookDetailModal({ bookId, onClose, onTrace }: BookDetailModalProps) {
  const [book, setBook] = useState<BookDto | null>(null);
  const [meta, setMeta] = useState<WorkerResponseMeta | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<SearchApiError | null>(null);

  useEffect(() => {
    if (bookId === null) return;
    const controller = new AbortController();
    setLoading(true);
    setError(null);
    setBook(null);
    setMeta(null);

    fetchBookById(bookId, controller.signal)
      .then((res) => {
        setBook(res.data);
        setMeta(res.meta);
        onTrace?.(res.meta);
      })
      .catch((err: unknown) => {
        if (err instanceof DOMException && err.name === 'AbortError') return;
        if (err instanceof SearchApiError) {
          setError(err);
          if (err.meta) {
            setMeta(err.meta);
            onTrace?.(err.meta);
          }
        }
      })
      .finally(() => {
        if (!controller.signal.aborted) {
          setLoading(false);
        }
      });

    return () => controller.abort();
  }, [bookId, onTrace]);

  useEffect(() => {
    if (bookId === null) return;
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') onClose();
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, [bookId, onClose]);

  if (bookId === null) {
    return null;
  }

  return (
    <div
      role="dialog"
      aria-modal="true"
      aria-label={`Book ${bookId} details`}
      className="fixed inset-0 z-50 flex items-center justify-center bg-slate-950/70 p-4 backdrop-blur-sm"
      onClick={onClose}
    >
      <div
        className="w-full max-w-xl rounded-2xl border border-slate-200 bg-white shadow-2xl dark:border-slate-800 dark:bg-[#0F172A]"
        onClick={(e) => e.stopPropagation()}
      >
        <div className="flex items-center justify-between border-b border-slate-200 px-5 py-4 dark:border-slate-800">
          <div className="flex items-center gap-2">
            <span className="flex h-8 w-8 items-center justify-center rounded-lg bg-indigo-500/15 text-indigo-500">
              <BookOpen className="h-4 w-4" />
            </span>
            <div>
              <h2 className="text-sm font-semibold text-slate-900 dark:text-white">
                Book Record Inspector
              </h2>
              <p className="font-mono text-[11px] text-slate-500 dark:text-slate-400">
                GET /books/{bookId}
              </p>
            </div>
          </div>

          <button
            type="button"
            onClick={onClose}
            aria-label="Close modal"
            className="rounded-lg p-1.5 text-slate-400 hover:bg-slate-100 hover:text-slate-700 dark:hover:bg-slate-800 dark:hover:text-slate-200"
          >
            <X className="h-4 w-4" />
          </button>
        </div>

        <div className="space-y-4 p-5">
          {loading && (
            <div className="flex items-center justify-center gap-2 py-10 text-sm text-slate-500">
              <Loader2 className="h-5 w-5 animate-spin text-indigo-500" />
              Fetching book #{bookId} from cluster…
            </div>
          )}

          {error && <ErrorBanner error={error} />}

          {book && (
            <>
              <div>
                <h3 className="break-words text-xl font-bold leading-snug text-slate-900 dark:text-white">
                  {book.title ?? `Untitled Book #${book.book_id}`}
                </h3>
                <p className="mt-1 flex items-center gap-1.5 break-words text-sm text-slate-600 dark:text-slate-300">
                  <User className="h-4 w-4 shrink-0 text-slate-400" />
                  <span>{book.author ?? 'Unknown author'}</span>
                </p>
              </div>

              <dl className="grid grid-cols-3 gap-3 rounded-xl border border-slate-200 bg-slate-50 p-3 text-xs dark:border-slate-800 dark:bg-slate-950/60">
                <div>
                  <dt className="flex items-center gap-1 text-slate-500 dark:text-slate-400">
                    <Hash className="h-3 w-3" /> book_id
                  </dt>
                  <dd className="mt-1 font-mono font-semibold text-slate-900 dark:text-white">
                    {book.book_id}
                  </dd>
                </div>
                <div>
                  <dt className="flex items-center gap-1 text-slate-500 dark:text-slate-400">
                    <Globe className="h-3 w-3" /> language
                  </dt>
                  <dd className="mt-1 font-mono font-semibold text-slate-900 dark:text-white">
                    {book.language ? formatLanguageLabel(book.language) : 'n/a'}
                  </dd>
                </div>
                <div>
                  <dt className="flex items-center gap-1 text-slate-500 dark:text-slate-400">
                    <Calendar className="h-3 w-3" /> year
                  </dt>
                  <dd className="mt-1 font-mono font-semibold text-slate-900 dark:text-white">
                    {book.year ?? 'n/a'}
                  </dd>
                </div>
              </dl>

              <div className="flex flex-wrap items-center justify-between gap-2">
                <a
                  href={`https://www.gutenberg.org/ebooks/${book.book_id}`}
                  target="_blank"
                  rel="noreferrer"
                  className="inline-flex items-center gap-1.5 rounded-xl bg-indigo-600 px-3.5 py-2 text-xs font-semibold text-white transition hover:bg-indigo-500"
                >
                  Open on Project Gutenberg
                  <ExternalLink className="h-3.5 w-3.5" />
                </a>
                <span className="font-mono text-[11px] text-slate-400">
                  gutenberg.org/ebooks/{book.book_id}
                </span>
              </div>
            </>
          )}

          {meta && (
            <div className="rounded-xl border border-slate-200/80 bg-slate-50/70 p-3 dark:border-slate-800 dark:bg-slate-900/80">
              <div className="mb-2 flex items-center gap-1.5 text-[11px] font-semibold uppercase tracking-wider text-slate-500 dark:text-slate-400">
                <Server className="h-3.5 w-3.5 text-cyan-500" />
                Response Attribution Headers
              </div>
              <div className="grid grid-cols-2 gap-2 font-mono text-[11px]">
                <div className="min-w-0 truncate" title={meta.workerId ?? undefined}>
                  <span className="text-slate-400">X-Worker-Id: </span>
                  <span className="text-slate-800 dark:text-slate-200">{meta.workerId ?? '—'}</span>
                </div>
                <div className="min-w-0 truncate" title={meta.nodeHost ?? undefined}>
                  <span className="text-slate-400">X-Node-Host: </span>
                  <span className="text-slate-800 dark:text-slate-200">{meta.nodeHost ?? '—'}</span>
                </div>
                <div>
                  <span className="text-slate-400">X-Served-Version: </span>
                  <span className="text-slate-800 dark:text-slate-200">
                    {meta.servedVersion ?? '—'}
                  </span>
                </div>
                <div>
                  <span className="text-slate-400">RTT / HTTP: </span>
                  <span className="text-slate-800 dark:text-slate-200">
                    {meta.latencyMs}ms · {meta.status}
                  </span>
                </div>
              </div>
            </div>
          )}
        </div>
      </div>
    </div>
  );
}
