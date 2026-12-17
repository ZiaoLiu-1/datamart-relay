// A streaming fetch lets us retain the cursor even across non-200 reconnects.
// The API emits UTF-8 event-stream blocks; the heartbeat is an SSE comment.
export async function consume(path, signal, cursor, onEvent) {
  const headers = {"X-Relay-View":"browser",Accept: "text/event-stream"};
  if (cursor) headers["Last-Event-ID"] = cursor;
  const deadline = new AbortController();
  const cancel = () => deadline.abort();
  signal.addEventListener("abort", cancel, {once: true});
  let timer;
  const reset = () => {
    clearTimeout(timer);
    timer = setTimeout(cancel, 40000);
  };
  reset();
  try {
    const response = await fetch("./api/" + path, {
      headers, signal: deadline.signal, credentials: "omit",
      cache: "no-store", mode: "same-origin", redirect: "error"
    });
    if (!response.ok || !response.body ||
        response.headers.get("content-type")?.split(";")[0] !== "text/event-stream") {
      throw new Error("Stream unavailable");
    }
    onEvent("open");
    const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
    let pending = "";
    let eventName = "", eventID = "", data = [];
    while (!signal.aborted) {
      const {value, done} = await reader.read();
      if (done) break;
      reset();
      pending += value;
      let boundary;
      while ((boundary = pending.indexOf("\n")) >= 0) {
        const line = pending.slice(0, boundary).replace(/\r$/, "");
        pending = pending.slice(boundary + 1);
        if (line === "") {
          const name = eventName || "message";
          if (data.length || ["error", "end", "reset"].includes(name)) {
            if (onEvent(name, data.join("\n"), eventID) === false) return;
          }
          eventName = eventID = "";
          data = [];
        } else if (!line.startsWith(":")) {
          const colon = line.indexOf(":");
          const field = colon < 0 ? line : line.slice(0, colon);
          const text = colon < 0 ? "" : line.slice(colon + 1).replace(/^ /, "");
          if (field === "event") eventName = text;
          if (field === "id") eventID = text;
          if (field === "data") data.push(text);
        }
        if (data.length > 64 || line.length > 65536) throw new Error("Invalid frame");
      }
      if (pending.length > 65536) throw new Error("Incomplete frame");
    }
    if (!signal.aborted) throw new Error("Stream closed");
  } finally {
    clearTimeout(timer);
    signal.removeEventListener("abort", cancel);
    deadline.abort();
  }
}

// Keep a bounded sample for each one-second paint. Prefer sparse CAP notices
// over bursts of observations. This never changes the cursor or the total.
export function sample() {
  const queue = [];
  let total = 0;
  return {
    get length() { return queue.length; },
    offer(e) {
      total++;
      queue.push(e);
      if (queue.length > 5) {
        const oldestObs = queue.findIndex(item => item.kind === "obs");
        queue.splice(Math.max(0, oldestObs), 1);
      }
    },
    take() { return queue.splice(0); },
    get total() { return total; }
  };
}

// Keep sub-millisecond differences in Go's RFC3339Nano timestamps. A Go zero
// time is a missing reading, not an elapsed interval since the year 1.
function timestamp(value) {
  const t = Date.parse(value);
  if (!(t > 0)) return NaN;
  const extra = value.match(/\.\d{3}(\d+)/);
  return extra ? t + Number("0." + extra[1]) : t;
}

export function parseNotice(value, eventID) {
  const e = typeof value === "string" ? JSON.parse(value) : value;
  if (!e || !["alerts", "obs"].includes(e.kind) || e.topic !== "dd.notify." + e.kind ||
      !Number.isSafeInteger(e.partition) || e.partition < 0 ||
      !Number.isSafeInteger(e.offset) || e.offset < 0) throw new Error("Invalid record");
  const id = e.topic + "-" + e.partition + ":" + e.offset;
  if ((eventID && id !== eventID) || (e.id && e.id !== id)) throw new Error("Wrong cursor");
  // Never put raw notification data, CAP text or server errors into the page.
  return {
    id, partition: e.partition, offset: e.offset, kind: e.kind,
    key: typeof e.key === "string" ? e.key.slice(0, 100) : "",
    requeued: Boolean(e.requeued_from), duplicate: Boolean(e.duplicate), redelivered: Boolean(e.redelivered),
    published: timestamp(e.published_at), received: timestamp(e.received_at),
    acked: timestamp(e.acked_at), api: timestamp(e.api_at)
  };
}
