/**
 * ACP/HTTP Transport — enables ACP over HTTP (POST + SSE)
 *
 * Two exports:
 *   httpStream(endpoint)       — Client side: connect to an ACP/HTTP server
 *   acpHttpMiddleware(factory) — Server side: Express router serving ACP/HTTP
 *
 * Protocol:
 *   Client → Server:  POST /         (JSON-RPC request/notification body)
 *   Server → Client:  GET  /stream   (SSE: JSON-RPC responses + notifications)
 */
import type { AnyMessage, AnyRequest, AnyNotification } from "./jsonrpc.js";
import type { Stream } from "./stream.js";

// ────────────────────────────────────────────────────────────────────────────
// Client side: httpStream
// ────────────────────────────────────────────────────────────────────────────

/**
 * Creates an ACP Stream backed by HTTP transport.
 *
 * Messages TO the server are sent via HTTP POST.
 * Messages FROM the server are received via SSE on /stream.
 *
 * Usage:
 *   const stream = httpStream("http://localhost:41242/acp");
 *   const conn = new ClientSideConnection(() => new MyClient(), stream);
 */
export function httpStream(endpoint: string): Stream {
    const baseUrl = endpoint.replace(/\/$/, "");
    const abortController = new AbortController();

    // ── Writable: POST each message to the server ──
    const writable = new WritableStream<AnyMessage>({
        async write(message) {
            const resp = await fetch(baseUrl, {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify(message),
                signal: abortController.signal,
            });
            if (!resp.ok) {
                console.error(`ACP/HTTP POST error: ${resp.status} ${resp.statusText}`);
            }
        },
        close() {
            abortController.abort();
        },
    });

    // ── Readable: SSE from /stream ──
    const readable = new ReadableStream<AnyMessage>({
        async start(controller) {
            try {
                const resp = await fetch(`${baseUrl}/stream`, {
                    headers: { Accept: "text/event-stream" },
                    signal: abortController.signal,
                });
                if (!resp.ok || !resp.body) {
                    controller.close();
                    return;
                }
                const reader = resp.body.getReader();
                const decoder = new TextDecoder();
                let buffer = "";

                while (true) {
                    const { done, value } = await reader.read();
                    if (done) break;
                    buffer += decoder.decode(value, { stream: true });

                    // Parse SSE events: "data: {...}\n\n"
                    const parts = buffer.split("\n\n");
                    buffer = parts.pop() || "";

                    for (const part of parts) {
                        for (const line of part.split("\n")) {
                            if (line.startsWith("data: ")) {
                                const jsonStr = line.slice(6).trim();
                                if (jsonStr) {
                                    try {
                                        const message = JSON.parse(jsonStr) as AnyMessage;
                                        controller.enqueue(message);
                                    } catch {
                                        // skip malformed
                                    }
                                }
                            }
                        }
                    }
                }
            } catch (err) {
                if ((err as Error).name !== "AbortError") {
                    console.error("ACP/HTTP SSE error:", err);
                }
            } finally {
                controller.close();
            }
        },
    });

    return { readable, writable };
}

// ────────────────────────────────────────────────────────────────────────────
// Server side: acpHttpMiddleware - Framework-agnostic handlers
// ────────────────────────────────────────────────────────────────────────────

/**
 * Handler functions for integrating ACP/HTTP into any HTTP framework.
 *
 * Returns two handlers:
 *   handlePost(body)  — Process an incoming JSON-RPC message (from HTTP POST)
 *   handleStream()    — Returns an async iterator of SSE events
 *
 * The caller is responsible for wiring these into their HTTP framework.
 *
 * Usage with Express:
 *   const { stream, handlePost, toClient } = acpHttpHandler(agentFactory);
 *   app.post('/acp', (req, res) => { handlePost(req.body); res.sendStatus(202); });
 *   app.get('/acp/stream', (req, res) => {
 *     res.setHeader('Content-Type', 'text/event-stream');
 *     const writer = ... // write SSE events from stream.readable
 *   });
 *   const conn = new AgentSideConnection(toClient, stream);
 */
export function acpHttpHandler(): {
    /** The ACP Stream to pass to AgentSideConnection */
    stream: Stream;
    /** Call this with each incoming JSON-RPC message body */
    handlePost: (body: AnyMessage) => void;
} {
    // Messages from client (POST bodies) → agent reads from this
    let incomingController: ReadableStreamDefaultController<AnyMessage> | null =
        null;
    const incoming = new ReadableStream<AnyMessage>({
        start(controller) {
            incomingController = controller;
        },
    });

    // Messages from agent → sent to client via SSE
    // We use a simple queue + notify pattern
    const outgoingQueue: AnyMessage[] = [];
    const outgoingWaiters: Array<() => void> = [];

    const outgoing = new WritableStream<AnyMessage>({
        write(message) {
            outgoingQueue.push(message);
            // Wake up any waiting SSE readers
            while (outgoingWaiters.length > 0) {
                outgoingWaiters.shift()!();
            }
        },
    });

    // Expose the outgoing queue for SSE streaming
    (outgoing as any).__queue = outgoingQueue;
    (outgoing as any).__waiters = outgoingWaiters;

    const stream: Stream = {
        readable: incoming,
        writable: outgoing,
    };

    return {
        stream,
        handlePost(body: AnyMessage) {
            if (incomingController) {
                incomingController.enqueue(body);
            }
        },
    };
}

/**
 * Create an SSE response writer for the ACP/HTTP stream.
 *
 * This reads from the agent's outgoing writable stream and yields SSE-formatted
 * data events. The caller should write these to the HTTP response.
 *
 * @param stream — The stream returned from acpHttpHandler()
 * @param signal — AbortSignal to stop streaming
 */
export async function* sseEvents(
    stream: Stream,
    signal?: AbortSignal,
): AsyncGenerator<string> {
    const writable = stream.writable as any;
    const queue: AnyMessage[] = writable.__queue;
    const waiters: Array<() => void> = writable.__waiters;

    while (!signal?.aborted) {
        if (queue.length > 0) {
            const message = queue.shift()!;
            yield `data: ${JSON.stringify(message)}\n\n`;
        } else {
            // Wait for new messages
            await new Promise<void>((resolve) => {
                if (signal) {
                    const onAbort = () => resolve();
                    signal.addEventListener("abort", onAbort, { once: true });
                }
                waiters.push(resolve);
            });
        }
    }
}

// ────────────────────────────────────────────────────────────────────────────
// Helper: check if a JSON-RPC message is a request (has 'id')
// ────────────────────────────────────────────────────────────────────────────
function isRequest(msg: AnyMessage): msg is AnyRequest {
    return "id" in msg && "method" in msg;
}

function isNotification(msg: AnyMessage): msg is AnyNotification {
    return !("id" in msg) && "method" in msg;
}
