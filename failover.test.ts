import test from "node:test";
import assert from "node:assert/strict";
import { handleChat, type ChatRequest, type ModelTarget } from "./failover.ts";

const body: ChatRequest = { messages: [{ role: "user", content: "hi" }], stream: true };

function sse(chunks: string[], opts: { hang?: boolean } = {}): Response {
  const enc = new TextEncoder();
  const stream = new ReadableStream<Uint8Array>({
    start(controller) {
      for (const c of chunks) controller.enqueue(enc.encode(c));
      if (!opts.hang) controller.close();
    },
  });
  return new Response(stream, { status: 200, headers: { "content-type": "text/event-stream" } });
}

function model(name: string): ModelTarget {
  return { name, url: `https://example.test/${name}` };
}

async function readAll(res: Response): Promise<string> {
  return await res.text();
}

test("role-only delta followed by in-stream error fails over transparently", async () => {
  let aborted = false;
  const fetchImpl = (async (url: any, init: any) => {
    const u = String(url);
    if (u.endsWith("/a")) {
      init.signal.addEventListener("abort", () => { aborted = true; });
      return sse([
        'data: {"choices":[{"delta":{"role":"assistant"}}]}\n\n',
        'data: {"error":{"message":"overloaded"}}\n\n',
        "data: [DONE]\n\n",
      ]);
    }
    return sse([
      'data: {"choices":[{"delta":{"content":"hello"}}]}\n\n',
      "data: [DONE]\n\n",
    ]);
  }) as typeof fetch;

  const res = await handleChat(body, { models: [model("a"), model("b")], fetchImpl });
  const text = await readAll(res);
  assert.equal(res.headers.get("x-model-used"), "b");
  assert.match(text, /hello/);
  assert.doesNotMatch(text, /role/);
  assert.equal(aborted, true);
});

test("HTTP 200 JSON error body fails over", async () => {
  const fetchImpl = (async (url: any) => {
    if (String(url).endsWith("/a")) {
      return new Response(JSON.stringify({ error: { message: "bad upstream" } }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    }
    return sse(['data: {"choices":[{"delta":{"content":"ok"}}]}\n\n', "data: [DONE]\n\n"]);
  }) as typeof fetch;

  const res = await handleChat(body, { models: [model("a"), model("b")], fetchImpl });
  assert.equal(res.headers.get("x-model-used"), "b");
  assert.match(await readAll(res), /ok/);
});

test("TTFT timeout on keepalive-only stream fails over", async () => {
  const fetchImpl = (async (url: any) => {
    if (String(url).endsWith("/a")) return sse([": ping\n\n"], { hang: true });
    return sse(['data: {"choices":[{"delta":{"content":"fast"}}]}\n\n', "data: [DONE]\n\n"]);
  }) as typeof fetch;

  const res = await handleChat(body, { models: [model("a"), model("b")], fetchImpl, ttftMs: 30 });
  assert.equal(res.headers.get("x-model-used"), "b");
  assert.match(await readAll(res), /fast/);
});

test("partial SSE events and split UTF-8 characters are reassembled", async () => {
  const enc = new TextEncoder();
  const full = 'data: {"choices":[{"delta":{"content":"привіт"}}]}\n\ndata: [DONE]\n\n';
  const bytes = enc.encode(full);
  const cut = bytes.indexOf(0xd0) + 1; // split inside a 2-byte UTF-8 character
  const fetchImpl = (async () => {
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(bytes.slice(0, cut));
        controller.enqueue(bytes.slice(cut, cut + 7));
        controller.enqueue(bytes.slice(cut + 7));
        controller.close();
      },
    });
    return new Response(stream, { status: 200, headers: { "content-type": "text/event-stream" } });
  }) as typeof fetch;

  const res = await handleChat(body, { models: [model("a")], fetchImpl });
  const text = await readAll(res);
  assert.match(text, /привіт/);
});

test("post-commit error emits an in-band error event and [DONE]", async () => {
  let aborted = false;
  const fetchImpl = (async (_url: any, init: any) => {
    init.signal.addEventListener("abort", () => { aborted = true; });
    return sse([
      'data: {"choices":[{"delta":{"content":"partial"}}]}\n\n',
      'data: {"error":{"message":"reset"}}\n\n',
    ]);
  }) as typeof fetch;

  const res = await handleChat(body, { models: [model("a"), model("b")], fetchImpl });
  const text = await readAll(res);
  assert.equal(res.headers.get("x-model-used"), "a");
  assert.match(text, /partial/);
  assert.match(text, /"error"/);
  assert.match(text, /data: \[DONE\]/);
  assert.equal(aborted, true);
});

test("400-class content error is fatal and does not fail over", async () => {
  let calls = 0;
  const fetchImpl = (async () => {
    calls++;
    return new Response(JSON.stringify({ error: { message: "context too long" } }), {
      status: 400,
      headers: { "content-type": "application/json" },
    });
  }) as typeof fetch;

  const res = await handleChat(body, { models: [model("a"), model("b")], fetchImpl });
  assert.equal(res.status, 400);
  assert.equal(calls, 1);
});

test("client disconnect aborts the upstream attempt", async () => {
  const client = new AbortController();
  let aborted = false;
  const fetchImpl = (async (_url: any, init: any) => {
    init.signal.addEventListener("abort", () => { aborted = true; });
    return sse(['data: {"choices":[{"delta":{"content":"x"}}]}\n\n'], { hang: true });
  }) as typeof fetch;

  const res = await handleChat(body, { models: [model("a")], fetchImpl, signal: client.signal });
  const reader = res.body!.getReader();
  await reader.read();
  client.abort();
  await reader.cancel();
  await new Promise((r) => setTimeout(r, 10));
  assert.equal(aborted, true);
});
