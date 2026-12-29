import { describe, expect, it } from '@effect/vitest';
import { apiName, crossOriginReason, queryOf, readJson } from './request.util.ts';

const URL_OF_ACTIONS = 'http://localhost:3000/queues/queue-api/action';

function post(headers: Record<string, string>, body = '{}') {
  return new Request(URL_OF_ACTIONS, { method: 'POST', headers, body });
}

describe('the path of a request', () => {
  it.each([
    ['/', undefined],
    ['/queues', undefined],
    ['/queues/', undefined],
    ['/queues/queue-api/jobs', 'jobs'],
    ['/queue-api/jobs/', 'jobs'],
    ['/api/v1/admin/queue-api/jobs', 'jobs'],
    ['/api/admin/queues', undefined],
    // Below the prefix that many apps have, at a path that is also the name of something in the API.
    ['/api/queues', undefined],
    ['/api/jobs', undefined],
    ['/queues/my-queue-api/jobs', undefined],
    ['/queues/queue-api/', ''],
  ])('%s', (path, name) => {
    expect(apiName(path)).toBe(name);
  });
});

describe('where a change comes from', () => {
  it.each<[string, Record<string, string>, ReadonlyArray<string> | undefined, boolean]>([
    ['the same origin, says the browser', { 'sec-fetch-site': 'same-origin' }, undefined, true],
    ['another site', { 'sec-fetch-site': 'cross-site', origin: 'http://localhost:3000' }, undefined, false],
    ['another subdomain', { 'sec-fetch-site': 'same-site' }, undefined, false],
    ['the address bar', { 'sec-fetch-site': 'none' }, undefined, false],
    ['the same host', { origin: 'http://localhost:3000', host: 'localhost:3000' }, undefined, true],
    ['another port', { origin: 'http://localhost:4000', host: 'localhost:3000' }, undefined, false],
    ['a sandboxed frame', { origin: 'null', host: 'localhost:3000' }, undefined, false],
    ['no header at all', { host: 'localhost:3000' }, undefined, false],
    [
      'a listed origin',
      { origin: 'https://ops.example.com', 'sec-fetch-site': 'same-origin' },
      ['https://ops.example.com'],
      true,
    ],
    ['one that is not listed', { origin: 'https://evil.example' }, ['https://ops.example.com'], false],
    ['no origin, with a list', { 'sec-fetch-site': 'same-origin' }, ['https://ops.example.com'], false],
  ])('%s', (_, headers, origins, isTaken) => {
    expect(crossOriginReason(post(headers), origins) === undefined).toBe(isTaken);
  });
});

describe('the body of an action', () => {
  const json = { 'content-type': 'application/json; charset=utf-8' };

  it('is JSON', async () => {
    expect(await readJson(post(json, '{"a":"é"}'))).toEqual({ a: 'é' });
    await expect(readJson(post(json, '{'))).rejects.toMatchObject({ status: 400 });
  });

  // A form of another site can send these without the browser asking first.
  it.each(['text/plain', 'application/x-www-form-urlencoded', 'multipart/form-data', ''])('is not %j', async (type) => {
    await expect(readJson(post({ 'content-type': type }))).rejects.toMatchObject({ status: 415 });
  });

  it('is read no further than an action can be long', async () => {
    let sent = 0;
    const body = new ReadableStream({
      pull: (controller) => {
        sent += 1;
        controller.enqueue(new Uint8Array(10_000).fill(32));
      },
    });
    await expect(readJson(new Request(URL_OF_ACTIONS, { method: 'POST', headers: json, body }))).rejects.toMatchObject({
      status: 413,
    });
    expect(sent).toBeLessThan(20);
  });
});

describe('the query of a request', () => {
  const query = queryOf(new URLSearchParams('a=5&b=x&c=&d=-1&e=99999999999999999999'));

  it('has numbers and words that fit, or is refused', () => {
    expect(query.integer('a', 1, 3)).toBe(3);
    expect(query.integer('c', 1, 3)).toBe(1);
    expect(() => query.integer('b', 1, 3)).toThrow('b must be a whole number');
    expect(() => query.integer('d', 1, 3)).toThrow('d must be');
    expect(() => query.integer('e', 1, 3)).toThrow('e must be');
    expect(query.oneOf('b', ['x', 'y'])).toBe('x');
    expect(() => query.oneOf('b', ['y'])).toThrow('b must be one of y');
    expect(() => query.required('c')).toThrow('c is missing');
  });
});
