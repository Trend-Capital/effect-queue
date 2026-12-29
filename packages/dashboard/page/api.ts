import type { ActionRequest } from '../src/action.definition.ts';
import type { ActionResponse, ErrorResponse } from '../src/api.type.ts';

/** Where the page is, without a slash at its end. Everything is asked for below this, so any path will do. */
const base = location.pathname.replace(/\/+$/, '');

export class ApiError extends Error {
  public readonly status: number;

  constructor(status: number, message: string) {
    super(message);
    this.status = status;
  }
}

/** The address of a part of the API. A field that is empty or undefined is left out. */
export function url(
  name: string,
  fields: Readonly<Record<string, string | number | undefined | ReadonlyArray<string>>> = {},
): string {
  const parameters = new URLSearchParams();
  for (const [field, value] of Object.entries(fields)) {
    for (const item of Array.isArray(value) ? (value as ReadonlyArray<string>) : [value as string | undefined]) {
      if (item !== undefined && item !== '') {
        parameters.append(field, String(item));
      }
    }
  }
  const query = parameters.toString();
  return `${base}/queue-api/${name}${query === '' ? '' : `?${query}`}`;
}

async function answerOf(response: Response): Promise<unknown> {
  if (!(response.headers.get('content-type') ?? '').startsWith('application/json')) {
    throw new ApiError(
      response.status,
      'The server did not answer as expected. If you were logged out, reload the page.',
    );
  }
  const body: unknown = await response.json();
  if (!response.ok) {
    throw new ApiError(response.status, (body as ErrorResponse).error);
  }
  return body;
}

export async function read(address: string): Promise<unknown> {
  let response: Response;
  try {
    response = await fetch(address, { headers: { accept: 'application/json' } });
  } catch {
    throw new ApiError(0, 'The server cannot be reached.');
  }
  return await answerOf(response);
}

export async function act(action: ActionRequest): Promise<ActionResponse> {
  let response: Response;
  try {
    response = await fetch(url('action'), {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(action),
    });
  } catch {
    throw new ApiError(0, 'The server cannot be reached. It is not known whether this was done.');
  }
  return (await answerOf(response)) as ActionResponse;
}
