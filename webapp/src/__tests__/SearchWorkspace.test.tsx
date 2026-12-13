import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { App } from '../App';

function jsonResponse(body: unknown, status = 200, headers: Record<string, string> = {}) {
  return new Response(JSON.stringify(body), {
    status,
    headers: {
      'Content-Type': 'application/json',
      'X-Request-Id': 'req-test-1',
      'X-Node-Id': 'w3',
      'X-Worker-Id': 'worker-w3',
      'X-Node-Host': 'w3',
      'X-Served-Version': '5',
      ...headers,
    },
  });
}

describe('SearchWorkspace end-to-end UI interactions', () => {
  beforeEach(() => {
    window.history.replaceState(null, '', '/');
    window.localStorage.clear();
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it('loads gateway health and facets, executes search, opens book detail modal, and displays worker attribution', async () => {
    const user = userEvent.setup();
    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url = String(input);
      if (url.endsWith('/gateway/health')) {
        return new Response('ok\n', { status: 200 });
      }
      if (url.endsWith('/search/filters')) {
        return jsonResponse({ languages: ['en', 'fr'], years: [1813, 1851, 1885] });
      }
      if (url.includes('/search?q=whale')) {
        return jsonResponse({
          query: 'whale',
          filters: {},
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
        });
      }
      if (url.endsWith('/books/2701')) {
        return jsonResponse(
          {
            book_id: 2701,
            title: 'Moby Dick',
            author: 'Herman Melville',
            language: 'en',
            year: 1851,
          },
          200,
          { 'X-Worker-Id': 'worker-w4', 'X-Node-Host': 'w4', 'X-Served-Version': '5' }
        );
      }
      return jsonResponse({ error: 'Not Found' }, 404);
    });

    render(<App />);

    expect(await screen.findByText(/200 OK/i)).toBeInTheDocument();
    expect(await screen.findByRole('option', { name: /EN · English/i })).toBeInTheDocument();

    const searchInput = screen.getByRole('searchbox', { name: /search query/i });
    await user.type(searchInput, 'whale');
    await user.click(screen.getByRole('button', { name: /^search$/i }));

    expect(await screen.findByText('Moby Dick')).toBeInTheDocument();
    expect(screen.getByText('Herman Melville')).toBeInTheDocument();
    expect(screen.getAllByText('worker-w3').length).toBeGreaterThan(0);

    await user.click(screen.getByRole('button', { name: /inspect/i }));
    const dialog = await screen.findByRole('dialog');
    expect(dialog).toHaveTextContent('Moby Dick');
    expect(dialog).toHaveTextContent('worker-w4');
    expect(dialog).toHaveTextContent('gutenberg.org/ebooks/2701');

    await user.click(screen.getByRole('button', { name: /close modal/i }));
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument());
  });

  it('handles HTTP 502 Bad Gateway gracefully and renders round-robin worker distribution on 6x burst', async () => {
    const user = userEvent.setup();
    let burstCall = 0;

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url = String(input);
      if (url.endsWith('/gateway/health')) {
        return new Response('ok\n', { status: 200 });
      }
      if (url.endsWith('/search/filters')) {
        return jsonResponse({ languages: ['en'], years: [1851] });
      }
      if (url.includes('/search?q=broken')) {
        return new Response('<html>502 Bad Gateway</html>', {
          status: 502,
          headers: { 'Content-Type': 'text/html' },
        });
      }
      if (url.includes('/search?q=love')) {
        burstCall += 1;
        const worker = burstCall % 2 === 0 ? 'worker-w4' : 'worker-w3';
        const host = burstCall % 2 === 0 ? 'w4' : 'w3';
        return jsonResponse(
          { query: 'love', filters: {}, total: 2, offset: 0, limit: 1, results: [] },
          200,
          { 'X-Worker-Id': worker, 'X-Node-Host': host, 'X-Served-Version': '6' }
        );
      }
      return jsonResponse({ error: 'Not Found' }, 404);
    });

    render(<App />);

    const input = screen.getByRole('searchbox', { name: /search query/i });
    await user.type(input, 'broken');
    await user.click(screen.getByRole('button', { name: /^search$/i }));
    expect(await screen.findByText(/Bad Gateway \(HTTP 502\)/i)).toBeInTheDocument();
    expect(screen.getByRole('button', { name: /retry/i })).toBeInTheDocument();

    await user.clear(input);
    await user.click(screen.getByRole('button', { name: /6× Round-Robin Load Check/i }));

    await waitFor(() => {
      expect(screen.getAllByText(/worker-w3/i).length).toBeGreaterThan(0);
      expect(screen.getAllByText(/worker-w4/i).length).toBeGreaterThan(0);
    });
  });

  it('displays exact total when offset is past the last page and supports theme toggle', async () => {
    const user = userEvent.setup();
    window.history.replaceState(null, '', '/?q=voyage&offset=100&limit=20');

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url = String(input);
      if (url.endsWith('/gateway/health')) {
        return new Response('ok\n', { status: 200 });
      }
      if (url.endsWith('/search/filters')) {
        return jsonResponse({ languages: ['fr'], years: [1870] });
      }
      if (url.includes('/search?q=voyage') && url.includes('offset=100')) {
        return jsonResponse({
          query: 'voyage',
          filters: {},
          total: 12,
          offset: 100,
          limit: 20,
          results: [],
        });
      }
      return jsonResponse({
        query: 'voyage',
        filters: {},
        total: 12,
        offset: 0,
        limit: 20,
        results: [
          { book_id: 10, title: 'Around the World', author: 'Jules Verne', language: 'fr', year: 1873 },
        ],
      });
    });

    render(<App />);

    expect(await screen.findByText(/Offset 100 is past the last result, but 12 matching books exist/i)).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: /Jump to page 1/i }));
    expect(await screen.findByText('Around the World')).toBeInTheDocument();

    const initiallyDark = document.documentElement.classList.contains('dark');
    const toggleBtn = screen.getByRole('button', { name: /switch to (light|dark) theme/i });
    await user.click(toggleBtn);
    expect(document.documentElement.classList.contains('dark')).toBe(!initiallyDark);
  });
});
