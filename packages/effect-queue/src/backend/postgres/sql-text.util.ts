export function quoteIdentifier(name: string): string {
  return `"${name.replaceAll('"', '""')}"`;
}

export function quoteText(text: string): string {
  return `'${text.replaceAll("'", "''")}'`;
}

/**
 * Postgres text cannot hold a NUL character, nor its JSON half a surrogate pair, and a failure reason comes from
 * whatever a handler threw. Replacing them keeps a job with such a reason from being impossible to settle.
 */
export function storable(text: string): string {
  return (text.includes('\u0000') ? text.replaceAll('\u0000', '\ufffd') : text).toWellFormed();
}
