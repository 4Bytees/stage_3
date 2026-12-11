import type {
  ApiErrorBody,
  ApiErrorKind,
  ApiSuccess,
  BookDto,
  FiltersResponseDto,
  GatewayHealthDto,
  SearchQueryParams,
  SearchResponseDto,
  WorkerResponseMeta,
} from '../types/search';

export const API_BASE_PATH = '/api';
export const DEFAULT_TIMEOUT_MS = 10_000;

export class SearchApiError extends Error {
  readonly kind: ApiErrorKind;
  readonly status: number;
  readonly errorTitle: string;
  readonly detail: string;
  readonly meta: WorkerResponseMeta | null;

  constructor(params: {
    kind: ApiErrorKind;
    status: number;
    errorTitle: string;
    detail: string;
    meta: WorkerResponseMeta | null;
  }) {
    super(params.detail);
    this.name = 'SearchApiError';
    this.kind = params.kind;
    this.status = params.status;
    this.errorTitle = params.errorTitle;
    this.detail = params.detail;
    this.meta = params.meta;
  }
}

export function isAbortError(err: unknown): boolean {
  if (!err || typeof err !== 'object') {
    return false;
  }
  return 'name' in err && (err as { name?: unknown }).name === 'AbortError';
}

export function extractWorkerMeta(
  response: Response,
  endpoint: string,
  latencyMs: number
): WorkerResponseMeta {
  const header = (name: string): string | null => {
    const val = response.headers.get(name);
    return val && val.trim().length > 0 ? val.trim() : null;
  };

  return {
    endpoint,
    status: response.status,
    latencyMs: Math.round(latencyMs * 10) / 10,
    timestampIso: new Date().toISOString(),
    requestId: header('X-Request-Id'),
    nodeId: header('X-Node-Id'),
    workerId: header('X-Worker-Id'),
    nodeHost: header('X-Node-Host'),
    servedVersion: header('X-Served-Version'),
    ok: response.ok,
  };
}

function createRequestId(): string {
  const randomPart =
    typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function'
      ? crypto.randomUUID().slice(0, 8)
      : Math.random().toString(36).slice(2, 10);
  return `ui-${randomPart}`;
}

function classifyHttpError(
  status: number,
  body: ApiErrorBody | null,
  endpoint: string
): { kind: ApiErrorKind; errorTitle: string; detail: string } {
  if (status === 400) {
    return {
      kind: 'bad_request',
      errorTitle: body?.error ?? 'Bad Request',
      detail: body?.message ?? 'The query parameters were rejected by the search worker.',
    };
  }
  if (status === 404) {
    return {
      kind: 'not_found',
      errorTitle: body?.error ?? 'Not Found',
      detail: body?.message ?? `Resource not found at ${endpoint}.`,
    };
  }
  if (status === 502) {
    return {
      kind: 'bad_gateway',
      errorTitle: 'Bad Gateway (HTTP 502)',
      detail:
        'Nginx gateway is reachable, but Consul currently reports zero ready search-worker instances or upstream routing is converging.',
    };
  }
  if (status === 503) {
    return {
      kind: 'service_unavailable',
      errorTitle: body?.error ?? 'Service Unavailable (HTTP 503)',
      detail:
        body?.message ??
        'The search backend or storage layer is temporarily unavailable. Please retry in a moment.',
    };
  }
  return {
    kind: 'server_error',
    errorTitle: body?.error ?? `HTTP ${status}`,
    detail: body?.message ?? 'An unexpected error occurred on the search backend.',
  };
}

async function safeReadErrorBody(response: Response): Promise<ApiErrorBody | null> {
  const contentType = response.headers.get('content-type') ?? '';
  if (!contentType.includes('application/json')) {
    return null;
  }
  try {
    const parsed: unknown = await response.json();
    if (parsed && typeof parsed === 'object' && 'error' in parsed) {
      const record = parsed as Record<string, unknown>;
      return {
        error: typeof record.error === 'string' ? record.error : `HTTP ${response.status}`,
        message: typeof record.message === 'string' ? record.message : undefined,
      };
    }
    return null;
  } catch {
    return null;
  }
}

async function requestJson<T>(
  endpoint: string,
  options: { timeoutMs?: number; signal?: AbortSignal } = {}
): Promise<ApiSuccess<T>> {
  const timeoutMs = options.timeoutMs ?? DEFAULT_TIMEOUT_MS;
  const controller = new AbortController();
  let timedOut = false;

  const timerId = setTimeout(() => {
    timedOut = true;
    controller.abort();
  }, timeoutMs);

  const onExternalAbort = () => controller.abort();
  if (options.signal) {
    if (options.signal.aborted) {
      clearTimeout(timerId);
      throw new DOMException('Request aborted', 'AbortError');
    }
    options.signal.addEventListener('abort', onExternalAbort, { once: true });
  }

  const startedAt = performance.now();
  try {
    const response = await fetch(`${API_BASE_PATH}${endpoint}`, {
      method: 'GET',
      headers: {
        Accept: 'application/json',
        'X-Request-Id': createRequestId(),
      },
      signal: controller.signal,
    });
    const latencyMs = performance.now() - startedAt;
    const meta = extractWorkerMeta(response, endpoint, latencyMs);

    if (!response.ok) {
      const errorBody = await safeReadErrorBody(response);
      const classified = classifyHttpError(response.status, errorBody, endpoint);
      throw new SearchApiError({
        kind: classified.kind,
        status: response.status,
        errorTitle: classified.errorTitle,
        detail: classified.detail,
        meta,
      });
    }

    let data: T;
    try {
      data = (await response.json()) as T;
    } catch {
      throw new SearchApiError({
        kind: 'server_error',
        status: response.status,
        errorTitle: 'Invalid JSON Response',
        detail: `Received a malformed or non-JSON payload from ${endpoint}.`,
        meta,
      });
    }
    return { data, meta };
  } catch (err) {
    if (err instanceof SearchApiError) {
      throw err;
    }
    if (isAbortError(err)) {
      if (timedOut) {
        throw new SearchApiError({
          kind: 'timeout',
          status: 0,
          errorTitle: 'Request Timed Out',
          detail: `No complete response received from ${endpoint} within ${Math.round(timeoutMs / 1000)}s.`,
          meta: null,
        });
      }
      throw err;
    }
    throw new SearchApiError({
      kind: 'network',
      status: 0,
      errorTitle: 'Gateway Unreachable',
      detail:
        'Could not connect to the public search gateway. Verify Docker Compose or the gateway proxy on port 7000.',
      meta: null,
    });
  } finally {
    clearTimeout(timerId);
    options.signal?.removeEventListener('abort', onExternalAbort);
  }
}

export function buildSearchEndpoint(params: SearchQueryParams): string {
  const qs = new URLSearchParams();
  qs.set('q', params.q.trim());
  if (params.author.trim()) {
    qs.set('author', params.author.trim());
  }
  if (params.language.trim()) {
    qs.set('language', params.language.trim().toLowerCase());
  }
  if (params.year.trim()) {
    qs.set('year', params.year.trim());
  }
  qs.set('offset', String(Math.max(0, params.offset)));
  qs.set('limit', String(Math.min(100, Math.max(1, params.limit))));
  return `/search?${qs.toString()}`;
}

export async function searchBooks(
  params: SearchQueryParams,
  signal?: AbortSignal,
  timeoutMs = DEFAULT_TIMEOUT_MS
): Promise<ApiSuccess<SearchResponseDto>> {
  const endpoint = buildSearchEndpoint(params);
  return requestJson<SearchResponseDto>(endpoint, { signal, timeoutMs });
}

export async function fetchFilters(
  signal?: AbortSignal,
  timeoutMs = DEFAULT_TIMEOUT_MS
): Promise<ApiSuccess<FiltersResponseDto>> {
  return requestJson<FiltersResponseDto>('/search/filters', { signal, timeoutMs });
}

export async function fetchBookById(
  bookId: number,
  signal?: AbortSignal,
  timeoutMs = DEFAULT_TIMEOUT_MS
): Promise<ApiSuccess<BookDto>> {
  if (!Number.isInteger(bookId) || bookId <= 0) {
    throw new SearchApiError({
      kind: 'bad_request',
      status: 400,
      errorTitle: 'Invalid Book ID',
      detail: 'Book ID must be a positive integer.',
      meta: null,
    });
  }
  return requestJson<BookDto>(`/books/${encodeURIComponent(String(bookId))}`, {
    signal,
    timeoutMs,
  });
}

export async function fetchGatewayHealth(
  signal?: AbortSignal,
  timeoutMs = 5_000
): Promise<GatewayHealthDto> {
  const controller = new AbortController();
  const timerId = setTimeout(() => controller.abort(), timeoutMs);
  const onExternalAbort = () => controller.abort();
  if (signal) {
    if (signal.aborted) {
      clearTimeout(timerId);
      throw new DOMException('Aborted', 'AbortError');
    }
    signal.addEventListener('abort', onExternalAbort, { once: true });
  }
  const startedAt = performance.now();
  try {
    const response = await fetch(`${API_BASE_PATH}/gateway/health`, {
      method: 'GET',
      signal: controller.signal,
    });
    const latencyMs = Math.round((performance.now() - startedAt) * 10) / 10;
    const body = (await response.text()).trim();
    return {
      ok: response.ok,
      status: response.status,
      body,
      latencyMs,
      timestampIso: new Date().toISOString(),
    };
  } catch (err) {
    if (isAbortError(err) && signal?.aborted) {
      throw err;
    }
    return {
      ok: false,
      status: 0,
      body: 'unreachable',
      latencyMs: Math.round((performance.now() - startedAt) * 10) / 10,
      timestampIso: new Date().toISOString(),
    };
  } finally {
    clearTimeout(timerId);
    signal?.removeEventListener('abort', onExternalAbort);
  }
}
