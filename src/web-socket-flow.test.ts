import { describe, expect, it } from 'vitest';
import { WebSocketFlow } from './web-socket-flow.js';

describe('WebSocketFlow', () => {
  it('should work', () => {
    expect(new WebSocketFlow('wss://echo.websocket.org')).toBeDefined();
  });
});
