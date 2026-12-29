// The address of a view is in the part after `#`, which never reaches the server. So a view can be linked to and gone
// back to, and names may have any character.

export type Route = {
  readonly path: ReadonlyArray<string>;
  readonly query: URLSearchParams;
};

export function currentRoute(): Route {
  const [path = '', query = ''] = location.hash.replace(/^#\/?/, '').split('?', 2);
  return { path: path === '' ? [] : path.split('/').map(decode), query: new URLSearchParams(query) };
}

function decode(part: string): string {
  try {
    return decodeURIComponent(part);
  } catch {
    return part;
  }
}

export function link(
  path: ReadonlyArray<string>,
  query: Readonly<Record<string, string | number | undefined>> | URLSearchParams = {},
): string {
  const parameters = new URLSearchParams(query instanceof URLSearchParams ? query : undefined);
  if (!(query instanceof URLSearchParams)) {
    for (const [field, value] of Object.entries(query)) {
      if (value !== undefined && value !== '') {
        parameters.set(field, String(value));
      }
    }
  }
  const text = parameters.toString();
  return `#/${path.map(encodeURIComponent).join('/')}${text === '' ? '' : `?${text}`}`;
}

/** The address of the current view with some of its query changed. */
export function linkWith(changes: Readonly<Record<string, string | undefined>>): string {
  const { path, query } = currentRoute();
  const next = new URLSearchParams(query);
  for (const [field, value] of Object.entries(changes)) {
    if (value === undefined || value === '') {
      next.delete(field);
    } else {
      next.set(field, value);
    }
  }
  return link(path, next);
}

export const queueLink = (queue: string, state?: string): string =>
  link(['queue', queue, ...(state === undefined ? [] : [state])]);
export const jobLink = (queue: string, id: string): string => link(['job', queue, id]);
