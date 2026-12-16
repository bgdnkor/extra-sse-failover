/**
 * Streamed LLM failover gateway (reference implementation).
 *
 * Key idea: HTTP 200 = accepted, first content delta = committed.
 * Before commit we can transparently try the next model. After commit we can
 * only emit an in-band error event and let the client retry the turn.
 */

export type ChatRequest = {
  model?: string;
  messages: unknown[];
  stream: true;
  [key: string]: unknown;
};

export type ModelTarget = {
  name: string;
  url: string;
  apiKey?: string;
  headers?: Record<string, string>;
};

export type GatewayOptions = {
  models: ModelTarget[];
  ttftMs?: number;
  fetchImpl?: typeof fetch;
  /** Skip a model after this many consecutive in-stream failures. */
  breakerThreshold?: number;
  breakerCooldownMs?: number;
};

type AttemptResult =
  | { kind: "committed"; response: Response; reader: ReadableStreamDefaultReader<Uint8Array>; model: string; pending: Uint8Array[] }
  | { kind: "retryable"; reason: string }
  | { kind: "fatal"; status: number; body: string };

class CircuitBreaker {
  private failures = new Map<string, number>();
  private openUntil = new Map<string, number>();
  constructor(private threshold: number, private cooldownMs: number) {}

  available(model: string, now = Date.now()): boolean {
    return (this.openUntil.get(model) ?? 0) <= now;
  }

  success(model: string) {
    this.failures.delete(model);
    this.openUntil.delete(model);
  }

  failure(model: string, now = Date.now()) {
    const n = (this.failures.get(model) ?? 0) + 1;
    this.failures.set(model, n);
    if (n >= this.threshold) this.openUntil.set(model, now + this.cooldownMs);
  }
}

const encoder = new TextEncoder();
const decoder = new TextDecoder();

/** Split complete SSE events out of a byte buffer. */
function drainEvents(buffer: Uint8Array): { events: string[]; rest: Uint8Array } {
  const text = decoder.decode(buffer, { stream: true });
  const parts = text.split(/\r?\n\r?\n/);
  const restText = parts.pop() ?? "";
  return {
    events: parts.filter((p) => p.trim().length > 0),
    rest: encoder.encode(restText),
  };
}

function parseEvent(event: string): { data: string | null; comment: boolean } {
  let data: string[] = [];
  let comment = false;
  for (const line of event.split(/\r?\n/)) {
    if (line.startsWith(":")) comment = true;
    else if (line.startsWith("data:")) data.push(line.slice(5).trimStart());
  }
  return { data: data.length ? data.join("\n") : null, comment };
}

function isContentDelta(payload: unknown): boolean {
  const choices = (payload as any)?.choices;
  if (!Array.isArray(choices)) return false;
  for (const choice of choices) {
    const delta = choice?.delta;
    if (!delta) continue;
    if (typeof delta.content === "string" && delta.content.length > 0) return true;
    if (Array.isArray(delta.tool_calls) && delta.tool_calls.length > 0) return true;
  }
  return false;
}

function isErrorPayload(payload: unknown): boolean {
  return Boolean((payload as any)?.error);
}

function isRetryableStatus(status: number): boolean {
  return status === 408 || status === 409 || status === 425 || status === 429 || status >= 500;
}

async function attemptModel(
  target: ModelTarget,
  body: ChatRequest,
  ttftMs: number,
  fetchImpl: typeof fetch,
): Promise<AttemptResult> {
  const controller = new AbortController();
  let timedOut = false;
  const timer = setTimeout(() => {
    timedOut = true;
    controller.abort("ttft");
  }, ttftMs);

  let res: Response;
  try {
    res = await fetchImpl(target.url, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        accept: "text/event-stream",
        ...(target.apiKey ? { authorization: `Bearer ${target.apiKey}` } : {}),
        ...target.headers,
      },
      body: JSON.stringify({ ...body, model: target.name }),
      signal: controller.signal,
    });
  } catch (err) {
    clearTimeout(timer);
    return { kind: "retryable", reason: `fetch failed: ${String(err)}` };
  }

  if (!res.ok) {
    clearTimeout(timer);
    const text = await res.text().catch(() => "");
    if (isRetryableStatus(res.status)) return { kind: "retryable", reason: `HTTP ${res.status}` };
    return { kind: "fatal", status: res.status, body: text };
  }

  const contentType = res.headers.get("content-type") ?? "";
  if (!contentType.includes("text/event-stream")) {
    // Some OpenAI-compatible providers return a JSON error body with HTTP 200.
    const text = await res.text().catch(() => "");
    clearTimeout(timer);
    let payload: unknown = null;
    try { payload = JSON.parse(text); } catch { /* ignore */ }
    if (isErrorPayload(payload)) return { kind: "retryable", reason: "200 JSON error body" };
    return { kind: "fatal", status: 200, body: text };
  }

  if (!res.body) {
    clearTimeout(timer);
    return { kind: "retryable", reason: "empty body" };
  }

  const reader = res.body.getReader();
  let buffer = new Uint8Array(0);
  const pending: Uint8Array[] = [];

  while (true) {
    let chunk: ReadableStreamReadResult<Uint8Array>;
    try {
      chunk = await reader.read();
    } catch (err) {
      clearTimeout(timer);
      await reader.cancel().catch(() => {});
      return { kind: "retryable", reason: `read failed: ${String(err)}` };
    }

    if (chunk.done) {
      clearTimeout(timer);
      return { kind: "retryable", reason: "stream closed before content" };
    }

    const merged = new Uint8Array(buffer.length + chunk.value.length);
    merged.set(buffer);
    merged.set(chunk.value, buffer.length);
    buffer = merged;

    const { events, rest } = drainEvents(buffer);
    buffer = rest;

    for (const event of events) {
      const { data } = parseEvent(event);
      if (data === null) continue; // keepalive comment
      if (data === "[DONE]") {
        clearTimeout(timer);
        return { kind: "retryable", reason: "DONE before content" };
      }
      let payload: unknown;
      try { payload = JSON.parse(data); } catch {
        clearTimeout(timer);
        return { kind: "retryable", reason: "invalid JSON before content" };
      }
      if (isErrorPayload(payload)) {
        clearTimeout(timer);
        return { kind: "retryable", reason: "in-stream error before content" };
      }
      if (isContentDelta(payload)) {
        clearTimeout(timer);
        pending.push(encoder.encode(`data: ${data}\n\n`));
        return { kind: "committed", response: res, reader, model: target.name, pending };
      }
      // Role-only delta or metadata: hold it until we know the model works.
      pending.push(encoder.encode(`data: ${data}\n\n`));
    }

    if (timedOut) {
      clearTimeout(timer);
      await reader.cancel().catch(() => {});
      return { kind: "retryable", reason: "TTFT timeout" };
    }
  }
}

/**
 * Returns an SSE Response. Before the first content delta it transparently
 * fails over across models. After commit it forwards events and converts a
 * later in-stream error into a final error event + [DONE].
 */
export async function handleChat(
  body: ChatRequest,
  opts: GatewayOptions,
): Promise<Response> {
  const fetchImpl = opts.fetchImpl ?? fetch;
  const ttftMs = opts.ttftMs ?? 20_000;
  const breaker = new CircuitBreaker(opts.breakerThreshold ?? 3, opts.breakerCooldownMs ?? 60_000);

  let lastReason = "no models configured";
  let fatal: { status: number; body: string } | null = null;

  for (const target of opts.models) {
    if (!breaker.available(target.name)) continue;
    const result = await attemptModel(target, body, ttftMs, fetchImpl);
    if (result.kind === "fatal") {
      fatal = { status: result.status, body: result.body };
      break;
    }
    if (result.kind === "retryable") {
      breaker.failure(target.name);
      lastReason = `${target.name}: ${result.reason}`;
      continue;
    }

    breaker.success(target.name);
    const { reader, pending } = result;
    const stream = new ReadableStream<Uint8Array>({
      async start(controller) {
        for (const p of pending) controller.enqueue(p);
        let buffer = new Uint8Array(0);
        try {
          while (true) {
            const { done, value } = await reader.read();
            if (done) break;
            const merged = new Uint8Array(buffer.length + value.length);
            merged.set(buffer);
            merged.set(value, buffer.length);
            buffer = merged;
            const { events, rest } = drainEvents(buffer);
            buffer = rest;
            for (const event of events) {
              const { data } = parseEvent(event);
              if (data === null) { controller.enqueue(encoder.encode(event + "\n\n")); continue; }
              let payload: unknown = null;
              try { payload = JSON.parse(data); } catch { /* forward raw */ }
              if (isErrorPayload(payload)) {
                controller.enqueue(encoder.encode(`data: ${JSON.stringify({ error: (payload as any).error, failed_over: false, model: result.model })}\n\n`));
                controller.enqueue(encoder.encode("data: [DONE]\n\n"));
                await reader.cancel().catch(() => {});
                controller.close();
                return;
              }
              controller.enqueue(encoder.encode(`data: ${data}\n\n`));
            }
          }
          if (buffer.length) controller.enqueue(buffer);
          controller.close();
        } catch (err) {
          controller.enqueue(encoder.encode(`data: ${JSON.stringify({ error: { message: String(err), type: "stream_error" }, model: result.model })}\n\n`));
          controller.enqueue(encoder.encode("data: [DONE]\n\n"));
          controller.close();
        }
      },
      cancel() {
        reader.cancel().catch(() => {});
      },
    });

    return new Response(stream, {
      status: 200,
      headers: {
        "content-type": "text/event-stream; charset=utf-8",
        "cache-control": "no-cache, no-transform",
        "x-accel-buffering": "no",
        "x-model-used": result.model,
      },
    });
  }

  if (fatal) {
    return new Response(fatal.body, { status: fatal.status, headers: { "content-type": "application/json" } });
  }
  return new Response(JSON.stringify({ error: { message: `all models failed: ${lastReason}`, type: "upstream_unavailable" } }), {
    status: 503,
    headers: { "content-type": "application/json" },
  });
}
