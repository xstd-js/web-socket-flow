import { WebSocketError } from '@xstd/custom-error';
import { getAsyncEnumeratorNextValue } from '@xstd/enumerable';
import {
  Drain,
  ReadableFlow,
  type PushBridge,
  type PushToPullOptions,
  type ReadableFlowContext,
  type ReadableFlowForkOptions,
  type ReadableFlowIterator,
} from '@xstd/flow';
import { closeWebSocket } from './functions.private/close-web-socket.js';
import { untilWebSocketClosed } from './functions.private/until-web-socket-closed.js';
import { untilWebSocketFlushed } from './functions.private/until-web-socket-flushed.js';
import { untilWebSocketOpened } from './functions.private/until-web-socket-opened.js';
import { type WebSocketDownValue } from './types/web-socket-down-value.js';
import { type WebSocketUpValue } from './types/web-socket-up-value.js';

export interface WebSocketFlowOptions extends ReadableFlowForkOptions {
  readonly protocols?: string | readonly string[];
}

export class WebSocketFlow {
  readonly #up: Drain<WebSocketUpValue>;
  readonly #down: ReadableFlow<WebSocketDownValue>;

  constructor(url: string | URL, { protocols, ...forkOptions }: WebSocketFlowOptions = {}) {
    const sharedWebSocketFlow = new ReadableFlow<WebSocket>(async function* ({
      signal,
    }: ReadableFlowContext): ReadableFlowIterator<WebSocket> {
      signal.throwIfAborted();

      await using stack: AsyncDisposableStack = new AsyncDisposableStack();

      const webSocket: WebSocket = new WebSocket(url, protocols as string[]);
      webSocket.binaryType = 'arraybuffer';

      stack.defer((): Promise<any> => {
        closeWebSocket(webSocket, signal.reason);
        return untilWebSocketClosed(webSocket, { signal });
      });

      await untilWebSocketOpened(webSocket, { signal });

      while (webSocket.readyState === WebSocket.OPEN) {
        yield webSocket;
        signal.throwIfAborted();
      }

      throw new Error('WebSocket closed.');
    }).fork(forkOptions);

    this.#up = new Drain<WebSocketUpValue>(
      async (flow: ReadableFlow<WebSocketUpValue>, signal: AbortSignal): Promise<void> => {
        signal.throwIfAborted();

        await using stack: AsyncDisposableStack = new AsyncDisposableStack();

        const webSocket: WebSocket = await getAsyncEnumeratorNextValue(
          stack.use(sharedWebSocketFlow.open(signal)),
        );

        for await (const value of flow.open(signal)) {
          webSocket.send(value);
          await untilWebSocketFlushed(webSocket, { signal });
        }
      },
    );

    this.#down = sharedWebSocketFlow.flatMap(
      (webSocket: WebSocket): ReadableFlow<WebSocketDownValue, [options?: PushToPullOptions]> => {
        return ReadableFlow.fromPushSource<WebSocketDownValue>(
          ({ next, error, complete, signal }: PushBridge<WebSocketDownValue>): void => {
            webSocket.addEventListener(
              'message',
              (event: MessageEvent): void => {
                next(event.data);
              },
              { signal },
            );

            webSocket.addEventListener(
              'error',
              (): void => {
                error(new WebSocketError());
              },
              { signal },
            );

            webSocket.addEventListener(
              'close',
              (event: CloseEvent): void => {
                if (event.wasClean) {
                  complete();
                } else {
                  error(WebSocketError.fromCloseEvent(event));
                }
              },
              { signal },
            );
          },
        );
      },
    );
  }

  get up(): Drain<WebSocketUpValue> {
    return this.#up;
  }

  get down(): ReadableFlow<WebSocketDownValue, [options?: PushToPullOptions]> {
    return this.#down;
  }
}
