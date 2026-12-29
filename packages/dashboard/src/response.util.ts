const COMMON_HEADERS = {
  'x-content-type-options': 'nosniff',
  // With `no-referrer` a browser may leave the origin out of a request too.
  'referrer-policy': 'same-origin',
  'cross-origin-resource-policy': 'same-origin',
} as const;

export function jsonResponse(value: unknown, status = 200): Response {
  return new Response(JSON.stringify(value), {
    status,
    headers: { ...COMMON_HEADERS, 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' },
  });
}

export function errorResponse(status: number, error: string): Response {
  return jsonResponse({ error }, status);
}

/** A stored value as a file, which no browser shows as a page. */
export function fileResponse(text: string, name: string): Response {
  // The name is for a header, so everything but plain characters goes.
  const file = name.replaceAll(/[^\w.-]+/g, '_').slice(-100);
  return new Response(text, {
    headers: {
      ...COMMON_HEADERS,
      'content-type': 'application/json; charset=utf-8',
      'content-disposition': `attachment; filename="${file}"`,
      'cache-control': 'no-store',
    },
  });
}

export type PageAsset = {
  readonly html: string;
  /** Of the script and the style in it, as a Content-Security-Policy names them: `sha256-...`. */
  readonly scriptHash: string;
  readonly styleHash: string;
};

/**
 * The page may run its one script and its one style, and ask its own server. Trusted Types make every way of turning a text
 * into HTML throw, so what is in a job cannot become a part of the page even by a mistake in the script.
 */
export function pageResponse(page: PageAsset, request: Request): Response {
  const headers = {
    ...COMMON_HEADERS,
    'content-security-policy': [
      "default-src 'none'",
      `script-src '${page.scriptHash}'`,
      `style-src '${page.styleHash}'`,
      "connect-src 'self'",
      'img-src data:',
      "base-uri 'none'",
      "form-action 'none'",
      "frame-ancestors 'none'",
      "require-trusted-types-for 'script'",
      "trusted-types 'none'",
    ].join('; '),
    'x-frame-options': 'DENY',
    'cross-origin-opener-policy': 'same-origin',
    'permissions-policy': 'camera=(), geolocation=(), microphone=()',
    'content-type': 'text/html; charset=utf-8',
    // Asked for each time, so that whoever lost access loses the page, but not sent again.
    'cache-control': 'private, no-cache',
    etag: `"${page.scriptHash.slice(7, 23)}${page.styleHash.slice(7, 23)}"`,
  };
  return request.headers.get('if-none-match') === headers.etag
    ? new Response(null, { status: 304, headers })
    : new Response(request.method === 'HEAD' ? null : page.html, { headers });
}
