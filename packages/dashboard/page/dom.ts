// Builds elements, and brings a part of the page up to date with new ones. Every text goes in as a text node or an
// attribute, never as HTML: the Content-Security-Policy makes the browser refuse that anyway.

export type Child = Node | string | number | false | null | undefined | ReadonlyArray<Child>;
type Handler = (event: never) => void;
export type Props = Readonly<Record<string, string | number | boolean | null | undefined | Handler>>;

const HANDLERS = [
  'onclick',
  'oninput',
  'onchange',
  'onkeydown',
  'onpointermove',
  'onpointerleave',
  'onsubmit',
  'onblur',
];
const SVG = 'http://www.w3.org/2000/svg';

function fill<E extends Element>(element: E, props: Props | null, children: ReadonlyArray<Child>): E {
  for (const [name, value] of Object.entries(props ?? {})) {
    if (typeof value === 'function') {
      Reflect.set(element, name, value);
    } else if (value !== undefined && value !== null && value !== false) {
      element.setAttribute(name, value === true ? '' : String(value));
    }
  }
  append(element, children);
  return element;
}

function append(element: Element, children: ReadonlyArray<Child>): void {
  for (const child of children) {
    if (Array.isArray(child)) {
      append(element, child as ReadonlyArray<Child>);
    } else if (child instanceof Node) {
      element.append(child);
    } else if (typeof child === 'string' || typeof child === 'number') {
      element.append(String(child));
    }
  }
}

export function h<K extends keyof HTMLElementTagNameMap>(
  tag: K,
  props: Props | null = null,
  ...children: ReadonlyArray<Child>
): HTMLElementTagNameMap[K] {
  return fill(document.createElement(tag), props, children);
}

export function svg<K extends keyof SVGElementTagNameMap>(
  tag: K,
  props: Props | null = null,
  ...children: ReadonlyArray<Child>
): SVGElementTagNameMap[K] {
  return fill(document.createElementNS(SVG, tag) as SVGElementTagNameMap[K], props, children);
}

function keyOf(node: Node | null): string | undefined {
  return node instanceof Element ? (node.getAttribute('data-key') ?? undefined) : undefined;
}

function isAlike(left: Node, right: Node): boolean {
  return left.nodeName === right.nodeName && keyOf(left) === keyOf(right);
}

/**
 * Makes `old` like `next` and leaves alone what is the same, so that the focus, the selection, the scroll position and an
 * open `<details>` survive a refresh. Elements in a list have a `data-key` to be told apart by.
 */
export function morph(old: Node, next: Node): void {
  if (!(old instanceof Element && next instanceof Element)) {
    if (old.nodeValue !== next.nodeValue) {
      old.nodeValue = next.nodeValue;
    }
    return;
  }
  for (const { name } of Array.from(old.attributes)) {
    if (!next.hasAttribute(name) && name !== 'open') {
      old.removeAttribute(name);
    }
  }
  for (const { name, value } of Array.from(next.attributes)) {
    if (old.getAttribute(name) !== value && !(name === 'open' && old.tagName === 'DETAILS')) {
      old.setAttribute(name, value);
    }
  }
  for (const name of HANDLERS) {
    const handler: unknown = Reflect.get(next, name);
    if (Reflect.get(old, name) !== handler) {
      Reflect.set(old, name, handler);
    }
  }
  morphChildren(old, Array.from(next.childNodes));
  if (old instanceof HTMLSelectElement && next instanceof HTMLSelectElement && old !== document.activeElement) {
    old.value = next.value;
  }
}

export function morphChildren(parent: Element, next: ReadonlyArray<Node>): void {
  const keyed = new Map<string, Node>();
  for (const child of parent.childNodes) {
    const key = keyOf(child);
    if (key !== undefined) {
      keyed.set(key, child);
    }
  }
  let at = parent.firstChild;
  for (const node of next) {
    const key = keyOf(node);
    const match = key === undefined ? at : (keyed.get(key) ?? null);
    if (match === null || !isAlike(match, node)) {
      parent.insertBefore(node, at);
      continue;
    }
    if (match === at) {
      at = at.nextSibling;
    } else {
      parent.insertBefore(match, at);
    }
    morph(match, node);
  }
  while (at !== null) {
    const rest = at.nextSibling;
    at.remove();
    at = rest;
  }
}
