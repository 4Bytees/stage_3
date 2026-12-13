export const SUPPORTED_LANGUAGES = [
  'en',
  'es',
  'fr',
  'de',
  'it',
  'pt',
  'la',
  'nl',
  'ru',
  'zh',
  'ja',
  'el',
] as const;

export type SupportedLanguage = (typeof SUPPORTED_LANGUAGES)[number];

export const LANGUAGE_LABELS: Record<SupportedLanguage, string> = {
  en: 'English',
  es: 'Spanish',
  fr: 'French',
  de: 'German',
  it: 'Italian',
  pt: 'Portuguese',
  la: 'Latin',
  nl: 'Dutch',
  ru: 'Russian',
  zh: 'Chinese',
  ja: 'Japanese',
  el: 'Greek',
};

export function formatLanguageLabel(code: string): string {
  const normalized = code.trim().toLowerCase() as SupportedLanguage;
  const label = LANGUAGE_LABELS[normalized];
  return label ? `${normalized.toUpperCase()} · ${label}` : code.toUpperCase();
}

export interface BookDto {
  book_id: number;
  title: string | null;
  author: string | null;
  language: string | null;
  year: number | null;
}

export interface SearchFiltersApplied {
  author?: string;
  language?: string;
  year?: string;
}

export interface SearchResponseDto {
  query: string;
  filters: SearchFiltersApplied;
  total: number;
  offset: number;
  limit: number;
  results: BookDto[];
}

export interface FiltersResponseDto {
  languages: string[];
  years: number[];
}

export interface ApiErrorBody {
  error: string;
  message?: string;
}

export interface SearchQueryParams {
  q: string;
  author: string;
  language: string;
  year: string;
  offset: number;
  limit: number;
}

export const DEFAULT_SEARCH_PARAMS: SearchQueryParams = {
  q: '',
  author: '',
  language: '',
  year: '',
  offset: 0,
  limit: 20,
};

export interface WorkerResponseMeta {
  endpoint: string;
  status: number;
  latencyMs: number;
  timestampIso: string;
  requestId: string | null;
  nodeId: string | null;
  workerId: string | null;
  nodeHost: string | null;
  servedVersion: string | null;
  ok: boolean;
}

export interface GatewayHealthDto {
  ok: boolean;
  status: number;
  body: string;
  latencyMs: number;
  timestampIso: string;
}

export interface ApiSuccess<T> {
  data: T;
  meta: WorkerResponseMeta;
}

export type ApiErrorKind =
  | 'bad_request'
  | 'not_found'
  | 'bad_gateway'
  | 'service_unavailable'
  | 'server_error'
  | 'timeout'
  | 'network';
