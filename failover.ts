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
  /** Abort when the downstream client disconnects. */
  signal?: AbortSignal;
};

type AttemptResult =
  | {
      kind: "committed";
      response: Response;
      reader: ReadableStreamDefaultReader<Uint8Array>;
      model: string;
      pending: string[];
      abort: () => void;
    }
  | { kind: "retryable"; reason: string }
  | { kind: "fatal"; status: number; body: string };

class CircuitBreaker {
  private failures = new Map<string, number>();
  private openUntil = new Map<string, number>();
  private threshold: number;
  private cooldownMs: number;

  constructor(threshold: number, cooldownMs: number) {
    this.threshold = threshold;
    this.cooldownMs = cooldownMs;
  }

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

/**
 * Incremental SSE parser that works on complete events, never on raw reads.
 * A read() may split an event or a multi-byte UTF-8 character in half.
 */
class SseParser {
  private decoder = new TextDecoder();
  private buffer = "";

  push(chunk: Uint8Array): string[] {
    this.buffer += this.decoder.decode(chunk, { stream: true });
    return this.drain();
  }

  flush(): string[] {
    this.buffer += this.decoder.decode();
    const events = this.drain();
    if (this.buffer.trim().length > 0) {
      events.push(this.buffer);
      this.buffer = "";
    }
    return events;
  }

  private drain(): string[] {
    const events: string[] = [];
    let match = /\r?\n\r?\n/.exec(this.buffer);
    while (match) {
      const event = this.buffer.slice(0, match.index);
      this.buffer = this.buffer.slice(match.index + match[0].length);
      if (event.trim().length > 0) events.push(event);
      match = /\r?\n\r?\n/.exec(this.buffer);
    }
    return events;
  }
}

function parseEvent(event: string): { data: string | null; comment: boolean } {
  const data: string[] = [];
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

/** Reject as soon as the signal aborts, even if the body stream ignores it. */
function readWithAbort(
  reader: ReadableStreamDefaultReader<Uint8Array>,
  signal: AbortSignal,
): Promise<ReadableStreamReadResult<Uint8Array>> {
  if (signal.aborted) return Promise.reject(signal.reason ?? new Error("aborted"));
  return new Promise((resolve, reject) => {
    const onAbort = () => reject(signal.reason ?? new Error("aborted"));
    signal.addEventListener("abort", onAbort, { once: true });
    reader.read().then(
      (result) => {
        signal.removeEventListener("abort", onAbort);
        resolve(result);
      },
      (err) => {
        signal.removeEventListener("abort", onAbort);
        reject(err);
      },
    );
  });
}

async function attemptModel(
  target: ModelTarget,
  body: ChatRequest,
  ttftMs: number,
  fetchImpl: typeof fetch,
  clientSignal?: AbortSignal,
): Promise<AttemptResult> {
  const controller = new AbortController();
  let timedOut = false;
  const timer = setTimeout(() => {
    timedOut = true;
    controller.abort(new Error("ttft"));
  }, ttftMs);
  const onClientAbort = () => controller.abort(clientSignal?.reason ?? new Error("client disconnected"));
  if (clientSignal) {
    if (clientSignal.aborted) onClientAbort();
    else clientSignal.addEventListener("abort", onClientAbort, { once: true });
  }
  const cleanup = () => {
    clearTimeout(timer);
    clientSignal?.removeEventListener("abort", onClientAbort);
  };
  const abort = () => controller.abort(new Error("failover"));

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
    cleanup();
    return { kind: "retryable", reason: `fetch failed: ${String(err)}` };
  }

  if (!res.ok) {
    cleanup();
    const text = await res.text().catch(() => "");
    if (isRetryableStatus(res.status)) return { kind: "retryable", reason: `HTTP ${res.status}` };
    return { kind: "fatal", status: res.status, body: text };
  }

  const contentType = res.headers.get("content-type") ?? "";
  if (!contentType.includes("text/event-stream")) {
    // Some OpenAI-compatible providers return a JSON error body with HTTP 200.
    const text = await res.text().catch(() => "");
    cleanup();
    let payload: unknown = null;
    try { payload = JSON.parse(text); } catch { /* ignore */ }
    if (isErrorPayload(payload)) return { kind: "retryable", reason: "200 JSON error body" };
    return { kind: "fatal", status: 200, body: text };
  }

  if (!res.body) {
    cleanup();
    return { kind: "retryable", reason: "empty body" };
  }

  const reader = res.body.getReader();
  const parser = new SseParser();
  const pending: string[] = [];

  while (true) {
    let chunk: ReadableStreamReadResult<Uint8Array>;
    try {
      chunk = await readWithAbort(reader, controller.signal);
    } catch (err) {
      cleanup();
      abort();
      await reader.cancel().catch(() => {});
      return { kind: "retryable", reason: timedOut ? "TTFT timeout" : `read failed: ${String(err)}` };
    }

    if (chunk.done) {
      cleanup();
      if (timedOut) {
        abort();
        return { kind: "retryable", reason: "TTFT timeout" };
      }
      return { kind: "retryable", reason: "stream closed before content" };
    }

    for (const event of parser.push(chunk.value)) {
      const { data } = parseEvent(event);
      if (data === null) {
        pending.push(event); // keepalive comment or non-data field
        continue;
      }
      if (data === "[DONE]") {
        cleanup();
        abort();
        await reader.cancel().catch(() => {});
        return { kind: "retryable", reason: "DONE before content" };
      }
      let payload: unknown;
      try { payload = JSON.parse(data); } catch {
        cleanup();
        abort();
        await reader.cancel().catch(() => {});
        return { kind: "retryable", reason: "invalid JSON before content" };
      }
      if (isErrorPayload(payload)) {
        cleanup();
        abort();
        await reader.cancel().catch(() => {});
        return { kind: "retryable", reason: "in-stream error before content" };
      }
      if (isContentDelta(payload)) {
        cleanup();
        pending.push(event);
        return { kind: "committed", response: res, reader, model: target.name, pending, abort };
      }
      // Role-only delta or metadata: hold it until we know the model works.
      pending.push(event);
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
    const result = await attemptModel(target, body, ttftMs, fetchImpl, opts.signal);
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
    const { reader, pending, abort } = result;
    const stream = new ReadableStream<Uint8Array>({
      async start(controller) {
        const enc = new TextEncoder();
        const parser = new SseParser();
        const emit = (s: string) => controller.enqueue(enc.encode(s));
        const finishWithError = async (error: unknown) => {
          emit(`data: ${JSON.stringify({ error, failed_over: false, model: result.model })}\n\n`);
          emit("data: [DONE]\n\n");
          abort();
          await reader.cancel().catch(() => {});
          controller.close();
        };
        for (const event of pending) emit(`${event}\n\n`);
        try {
          while (true) {
            const { done, value } = await readWithAbort(reader, opts.signal ?? new AbortController().signal);
            if (done) break;
            for (const event of parser.push(value)) {
              const { data } = parseEvent(event);
              if (data === null) { emit(`${event}\n\n`); continue; }
              let payload: unknown = null;
              try { payload = JSON.parse(data); } catch { /* forward raw */ }
              if (isErrorPayload(payload)) {
                await finishWithError((payload as any).error);
                return;
              }
              emit(`${event}\n\n`);
              if (data === "[DONE]") {
                controller.close();
                return;
              }
            }
          }
          for (const event of parser.flush()) emit(`${event}\n\n`);
          controller.close();
        } catch (err) {
          await finishWithError({ message: String(err), type: "stream_error" });
        }
      },
      cancel() {
        abort();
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
