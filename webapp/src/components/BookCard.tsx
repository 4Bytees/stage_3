import { ArrowUpRight, Calendar, Globe, User } from 'lucide-react';
import type { BookDto } from '../types/search';

interface BookCardProps {
  book: BookDto;
  rank: number;
  onSelect: (bookId: number) => void;
}

export function BookCard({ book, rank, onSelect }: BookCardProps) {
  const title = book.title && book.title.trim().length > 0 ? book.title : `Untitled Book #${book.book_id}`;
  const author = book.author && book.author.trim().length > 0 ? book.author : 'Unknown author';

  return (
    <article className="group flex flex-col justify-between rounded-2xl border border-slate-200/90 bg-white p-4 shadow-sm transition hover:-translate-y-0.5 hover:border-indigo-400/60 hover:shadow-md dark:border-slate-800 dark:bg-slate-900/75 dark:hover:border-indigo-400/50">
      <div>
        <div className="mb-2.5 flex items-center justify-between gap-2">
          <div className="flex items-center gap-2">
            <span className="rounded-md bg-slate-100 px-2 py-0.5 font-mono text-[11px] font-semibold text-slate-600 dark:bg-slate-800 dark:text-slate-300">
              #{rank}
            </span>
            <span className="font-mono text-xs text-slate-400 dark:text-slate-500">
              book_id:{book.book_id}
            </span>
          </div>

          <div className="flex items-center gap-1.5">
            {book.language && (
              <span className="inline-flex items-center gap-1 rounded-md border border-cyan-500/30 bg-cyan-500/10 px-2 py-0.5 font-mono text-[11px] font-medium uppercase text-cyan-700 dark:text-cyan-300">
                <Globe className="h-3 w-3" />
                {book.language}
              </span>
            )}
            {book.year !== null && book.year > 0 && (
              <span className="inline-flex items-center gap-1 rounded-md border border-slate-200 bg-slate-50 px-2 py-0.5 font-mono text-[11px] text-slate-600 dark:border-slate-700 dark:bg-slate-800 dark:text-slate-300">
                <Calendar className="h-3 w-3" />
                {book.year}
              </span>
            )}
          </div>
        </div>

        <button
          type="button"
          onClick={() => onSelect(book.book_id)}
          className="rounded-md text-left focus:outline-none focus-visible:ring-2 focus-visible:ring-indigo-500/60"
        >
          <h3
            title={title}
            className="line-clamp-2 break-words text-base font-semibold leading-snug text-slate-900 transition group-hover:text-indigo-600 dark:text-white dark:group-hover:text-indigo-300"
          >
            {title}
          </h3>
        </button>

        <p className="mt-1.5 flex items-center gap-1.5 text-sm text-slate-600 dark:text-slate-400">
          <User className="h-3.5 w-3.5 shrink-0 text-slate-400" />
          <span title={author} className="truncate">{author}</span>
        </p>
      </div>

      <div className="mt-4 flex items-center justify-between border-t border-slate-100 pt-3 dark:border-slate-800/80">
        <span className="font-mono text-[11px] text-slate-400">
          GET /books/{book.book_id}
        </span>
        <button
          type="button"
          onClick={() => onSelect(book.book_id)}
          aria-label={`Inspect ${title}`}
          className="inline-flex items-center gap-1 rounded-md text-xs font-semibold text-indigo-600 transition hover:text-indigo-500 dark:text-indigo-400 dark:hover:text-indigo-300"
        >
          Inspect
          <ArrowUpRight className="h-3.5 w-3.5" />
        </button>
      </div>
    </article>
  );
}
