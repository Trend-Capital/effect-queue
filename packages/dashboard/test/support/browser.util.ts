import { spawn } from 'node:child_process';
import { existsSync } from 'node:fs';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';

/** Where a Chrome is, or undefined. The tests that need one are left out without it. */
export const CHROME = [
  process.env['CHROME_PATH'],
  '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',
  '/usr/bin/google-chrome',
  '/usr/bin/chromium',
  '/usr/bin/chromium-browser',
].find((file) => file !== undefined && existsSync(file));

type Message = {
  readonly id?: number;
  readonly sessionId?: string;
  readonly method?: string;
  readonly params?: Readonly<Record<string, unknown>>;
  readonly result?: unknown;
  readonly error?: { readonly message: string };
};

type AxNode = {
  readonly ignored: boolean;
  readonly role?: { readonly value: string };
  readonly name?: { readonly value: string };
};

export type Tab = Awaited<ReturnType<Browser['open']>>;
export type Browser = Awaited<ReturnType<typeof launch>>;

/** A headless Chrome of our own, spoken to over its DevTools protocol, so that no browser library is needed. */
export async function launch() {
  if (CHROME === undefined) {
    throw new Error('There is no Chrome. Set CHROME_PATH.');
  }
  const profile = await fs.mkdtemp(path.join(os.tmpdir(), 'effect-queue-chrome-'));
  const chrome = spawn(
    CHROME,
    [
      '--headless=new',
      '--remote-debugging-port=0',
      `--user-data-dir=${profile}`,
      '--no-first-run',
      '--no-sandbox',
      '--hide-scrollbars',
      'about:blank',
    ],
    { stdio: 'ignore' },
  );
  const exited = new Promise<void>((resolve) => chrome.once('exit', () => resolve()));
  const portFile = path.join(profile, 'DevToolsActivePort');
  // The first start on a machine can take half a minute.
  for (let i = 0; i < 1_200 && !existsSync(portFile); i++) {
    if (chrome.exitCode !== null) {
      throw new Error(`Chrome ended with exit code ${chrome.exitCode}`);
    }
    await sleep(50);
  }
  await sleep(50);
  const [port, address] = (await fs.readFile(portFile, 'utf8')).split('\n');
  const socket = new WebSocket(`ws://127.0.0.1:${port}${address}`);
  await new Promise((resolve, reject) => {
    socket.onopen = resolve;
    socket.onerror = reject;
  });

  let lastId = 0;
  const pending = new Map<number, (message: Message) => void>();
  const listeners = new Map<string, (message: Message) => void>();
  socket.onmessage = ({ data }) => {
    const message = JSON.parse(String(data)) as Message;
    if (message.id === undefined) {
      listeners.get(message.sessionId ?? '')?.(message);
    } else {
      pending.get(message.id)?.(message);
      pending.delete(message.id);
    }
  };
  async function send<A>(method: string, params: object = {}, sessionId?: string): Promise<A> {
    const id = ++lastId;
    const answer = new Promise<Message>((resolve) => pending.set(id, resolve));
    socket.send(JSON.stringify({ id, method, params, sessionId }));
    const { error, result } = await answer;
    if (error !== undefined) {
      throw new Error(`${method}: ${error.message}`);
    }
    return result as A;
  }

  async function open(url: string, view: { width?: number; height?: number; isDark?: boolean } = {}) {
    const { height = 900, isDark = false, width = 1280 } = view;
    const { targetId } = await send<{ targetId: string }>('Target.createTarget', { url: 'about:blank' });
    const { sessionId } = await send<{ sessionId: string }>('Target.attachToTarget', { targetId, flatten: true });
    const call = async <A>(method: string, params?: object) => await send<A>(method, params, sessionId);
    /** Whatever the console said, and every exception. A page that works says nothing. */
    const complaints: Array<string> = [];
    listeners.set(sessionId, ({ method, params }) => {
      if (
        method === 'Runtime.exceptionThrown' ||
        method === 'Log.entryAdded' ||
        method === 'Runtime.consoleAPICalled'
      ) {
        complaints.push(JSON.stringify(params).slice(0, 1_000));
      }
    });
    await call('Runtime.enable');
    await call('Log.enable');
    await call('Page.enable');
    await call('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile: width < 600 });
    await call('Emulation.setEmulatedMedia', {
      features: [{ name: 'prefers-color-scheme', value: isDark ? 'dark' : 'light' }],
    });
    await call('Page.navigate', { url });

    async function evaluate<A>(expression: string): Promise<A> {
      const { exceptionDetails, result } = await call<{
        result: { value: A };
        exceptionDetails?: { exception?: { description?: string } };
      }>('Runtime.evaluate', {
        expression,
        awaitPromise: true,
        returnByValue: true,
        userGesture: true,
        allowUnsafeEvalBlockedByCSP: false,
      });
      if (exceptionDetails !== undefined) {
        throw new Error(`${exceptionDetails.exception?.description ?? 'failed'}\nin ${expression}`);
      }
      return result.value;
    }
    /** Waits until an expression is true in the page. */
    async function until(expression: string, timeoutMs = 10_000): Promise<void> {
      for (const deadline = Date.now() + timeoutMs; Date.now() < deadline; await sleep(25)) {
        if (await evaluate<boolean>(`Boolean(${expression})`).catch(() => false)) {
          return;
        }
      }
      throw new Error(
        `Still not true: ${expression}\nThe page says: ${await evaluate<string>('document.body.innerText.slice(0, 500)')}`,
      );
    }
    return {
      complaints,
      evaluate,
      until,
      goTo: async (hash: string) => await evaluate(`location.hash = ${JSON.stringify(hash)}`),
      /** What a screen reader gets no name for, among the things that it stops at. */
      unnamed: async () => {
        const { nodes } = await call<{ nodes: ReadonlyArray<AxNode> }>('Accessibility.getFullAXTree');
        const roles =
          /^(button|link|textbox|searchbox|spinbutton|combobox|checkbox|image|table|dialog|navigation|region)$/;
        return nodes
          .filter(({ ignored, name, role }) => !ignored && roles.test(role?.value ?? '') && !name?.value)
          .map(({ role }) => role?.value);
      },
      /** Clicks the first button or link in `within` with exactly this text. */
      click: async (text: string, within = 'body') => {
        const found = `[...document.querySelectorAll(${JSON.stringify(within)} + ' :is(button, a, summary)')].find((e) => e.textContent.trim() === ${JSON.stringify(text)})`;
        await until(found);
        await evaluate(`${found}.click()`);
      },
      press: async (key: string, code = key) => {
        const windowsVirtualKeyCode = { Tab: 9, Enter: 13, Escape: 27, ArrowLeft: 37, ArrowRight: 39 }[key] ?? 0;
        const text = key === 'Enter' ? '\r' : undefined;
        await call('Input.dispatchKeyEvent', { type: 'keyDown', key, code, windowsVirtualKeyCode, text });
        await call('Input.dispatchKeyEvent', { type: 'keyUp', key, code, windowsVirtualKeyCode });
      },
      screenshot: async (file: string, isWhole = false) => {
        const { data } = await call<{ data: string }>('Page.captureScreenshot', {
          captureBeyondViewport: isWhole,
          ...(isWhole
            ? {
                clip: { ...(await call<{ cssContentSize: object }>('Page.getLayoutMetrics')).cssContentSize, scale: 1 },
              }
            : {}),
        });
        await fs.writeFile(file, Buffer.from(data, 'base64'));
      },
      close: async () => await send('Target.closeTarget', { targetId }),
    };
  }

  return {
    open,
    close: async () => {
      socket.close();
      chrome.kill();
      await exited;
      await fs.rm(profile, { recursive: true, force: true, maxRetries: 5 });
    },
  };
}
