import { describe, expect, it } from '@effect/vitest';
import {
  indexedValues,
  invalidFields,
  invalidMetadata,
  mergeMetadata,
  packTags,
  unpackMetadata,
  unpackTags,
} from './job-metadata.util.ts';

describe('invalidMetadata', () => {
  it('accepts what every store can keep', () => {
    expect(invalidMetadata({})).toBeUndefined();
    expect(invalidMetadata({ 'a.b-c_D9': '', b: 'x'.repeat(512), c: ' a\nb:c,d;e%f 😀' })).toBeUndefined();
  });

  it('says which field is wrong', () => {
    expect(invalidMetadata({ ok: 'x', note: 'x'.repeat(513) })).toMatch(/^metadata\.note: /);
    expect(invalidMetadata({ note: 'a\u0000b' })).toMatch(/^metadata\.note: /);
    expect(invalidMetadata({ 'a b': 'x' })).toContain('"a b"');
    expect(invalidFields(['ok', ''])).toContain('""');
  });
});

describe('mergeMetadata', () => {
  it('lets a later part win, except with undefined, and is undefined without any value', () => {
    expect(mergeMetadata({ a: '1', b: '1' }, { b: '2', a: undefined }, undefined)).toEqual({ a: '1', b: '2' });
    expect(mergeMetadata({ a: undefined }, {}, undefined)).toBeUndefined();
  });
});

describe('packTags', () => {
  it('marks what is indexed, and returns only the metadata', () => {
    const packed = packTags({ metadata: { tenant: 'acme', note: 'n' }, index: ['tenant', 'other'], name: 'mail' });
    expect(packed).toBe('+:mail,+tenant:acme,-note:n');
    expect(unpackMetadata(packed)).toEqual({ tenant: 'acme', note: 'n' });
    expect(unpackMetadata(packTags({ name: 'mail' }))).toBeUndefined();
    expect(unpackTags(packed)).toEqual({ metadata: { tenant: 'acme', note: 'n' }, index: ['tenant'], name: 'mail' });
    expect(unpackTags(packTags({ name: 'a;b' }))).toEqual({ metadata: undefined, index: [], name: 'a;b' });
  });

  it('keeps any value apart from what separates it', () => {
    for (const value of ['', ',', ';', '%', '%2C', 'a:b', '+a:b,-c;d%', '%253B', '\n']) {
      const packed = packTags({ metadata: { a: value, b: 'x' } });
      expect(packed).not.toContain(';');
      expect(unpackMetadata(packed)).toEqual({ a: value, b: 'x' });
    }
  });
});

describe('indexedValues', () => {
  it('has the name under the empty field, and leaves out fields that the job has no value for', () => {
    expect(indexedValues({ metadata: { a: '1', b: '2' }, index: ['a', 'c'], name: 'mail' })).toEqual({
      '': 'mail',
      a: '1',
    });
    expect(indexedValues({ metadata: { a: '1' } })).toEqual({});
  });
});
