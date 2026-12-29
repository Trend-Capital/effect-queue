import type { Child } from './dom.ts';

/** What was read for a view, by its address. Undefined until it is there. */
export type Data = <A>(address: string) => A | undefined;

export type View = {
  readonly title: string;
  /** What to read, at every refresh. It is asked again once the first of it is there, which can show that there is more. */
  readonly needs: (data: Data) => ReadonlyArray<string>;
  readonly render: (data: Data) => Child;
};
