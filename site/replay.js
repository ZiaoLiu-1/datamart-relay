"use strict";

// This is a walkthrough of a specific fixture, not a generic log viewer.
// The narrative is only applicable to a verified run with these events.
const $ = id => document.getElementById(id);
const write = (id, value) => { $(id).textContent = value; };
const list = ids => ids.length ? ids.join(", ") : "None";
const ms = value => value.toLocaleString("en-CA", { maximumFractionDigits: 2 }) + " ms";
const same = (a, b) => Array.isArray(a) && a.length === b.length && a.every((v, i) => v === b[i]);
const finite = n => Number.isFinite(n) && n >= 0;
const sequence = ["A", "B", "U", "C", "D", "E", "U", "F", "G"];
const outcomes = ["activated", "activated", "updated", "cancelled", "cancelled", "suppressed", "duplicate", "expired", "activated"];

function valid(run) {
  const { recovery: r, events } = run;
  return run.schema === 1 && run.engine === "Apache Kafka" && run.input === "synthetic" &&
    run.verified === true && run.deliveries === 9 && run.unique_messages === 8 &&
    run.duplicates === 1 && run.missing === 0 && run.mismatches === 0 &&
    same(run.expected, ["B", "G"]) && same(run.legacy, ["B", "E", "G", "U"]) &&
    [run.rebuilt, run.baseline, run.resumed].every(ids => same(ids, run.expected)) &&
    r.resumed_offset === 3 && r.committed_offset === 3 && r.backlog === 5 &&
    finite(r.offline_ms) && finite(r.catch_up_ms) &&
    events.length === sequence.length && events.every((e, i) =>
      e.seq === i + 1 && e.id === sequence[i] && e.outcome === outcomes[i] &&
      e.partition === 0 && e.offset === i && e.offline === (i >= 3 && i < 8) &&
      Array.isArray(e.active) && Array.isArray(e.legacy_active) && finite(e.produced_ms) && e.consumed_ms >= e.produced_ms &&
      finite(e.consumed_ms)) && events[2].sha256 === events[6].sha256;
}

function makeSteps({ events, recovery: rec, as_of: asOf }) {
  const cutoff = new Date(asOf).toISOString().slice(11, 16);
  const notes = [
    ["The first alert arrives.", "Kafka stores A. The consumer reads it and adds A to its list of active alerts."],
    ["A second alert arrives.", "B is independent of A. Both alerts stay active as the consumer follows the log."],
    ["The consumer stops.", "Update U replaces A. The reader saves its state, commits offset " + rec.committed_offset + " as its next position and disconnects."],
    ["A cancellation waits.", "C cancels A and its update U. Kafka records the cancellation, but the offline consumer still lists U as active."],
    ["A cancellation arrives early.", "D cancels E before the original alert reaches Kafka. The reader will need to remember that cancellation when it catches up."],
    ["The late alert arrives.", "E was issued before D, yet it arrives after its own cancellation. Using arrival order alone would put E back on the list."],
    ["An update arrives twice.", "The bytes match the earlier U, but Kafka gives this copy a new offset. The reader checks message identity to avoid reviving U."],
    ["Five records are waiting.", "F expires at " + cutoff + " UTC, exactly at the test cutoff. The consumer has been offline for " + ms(rec.offline_ms) + " by the time it begins to reconnect."],
    ["The list is current again.", "G arrives after recovery. Only B and G remain active, matching the reader that stayed online. See how the faulty rule compares below."]
  ];
  const steps = events.map((e, i) => ({
    written: e,
    read: e.offline ? events[rec.committed_offset - 1] : e,
    offline: e.offline,
    phase: (e.offline ? "Offline" : "Connected") + "  /  " + e.type + " " + e.id,
    title: notes[i][0], detail: notes[i][1]
  }));
  const lastWaiting = events[rec.committed_offset + rec.backlog - 1];
  steps.splice(lastWaiting.seq, 0, {
    written: lastWaiting, read: lastWaiting, catchUp: true,
    phase: "Reconnected  /  Offset " + rec.resumed_offset,
    title: "The consumer catches up.",
    detail: "In " + ms(rec.catch_up_ms) + " from restart, the reader processes all five waiting records. It clears U, suppresses E, skips the duplicate and excludes expired F."
  });
  return steps;
}

function setupPlayer(steps) {
  const timeline = $("timeline");
  const toggle = $("toggle");
  const last = steps.length - 1;
  const firstOffline = steps.findIndex(step => step.offline);
  const recovery = steps.findIndex(step => step.catchUp);
  timeline.style.setProperty("--gap-start", (firstOffline / steps.length * 100) + "%");
  timeline.style.setProperty("--gap-end", ((steps.length - recovery) / steps.length * 100) + "%");

  let index = 0;
  let timer = null;
  const stops = steps.map((step, i) => {
    const button = document.createElement("button");
    button.type = "button";
    button.className = "stop" + (step.offline ? " offline" : step.catchUp ? " catch" : "");
    button.setAttribute("aria-label", "Step " + (i + 1) + ". " + step.phase + ". " + step.title);
    button.title = step.title;
    for (const style of ["tick", "tick", "name"]) {
      const span = document.createElement("span");
      span.className = style;
      if (style === "name") span.textContent = step.catchUp ? "↻" : step.written.id;
      button.append(span);
    }
    button.addEventListener("click", () => seek(i));
    timeline.append(button);
    return button;
  });

  function draw() {
    const step = steps[index];
    for (const [i, button] of stops.entries()) {
      if (i === index) button.setAttribute("aria-current", "step");
      else button.removeAttribute("aria-current");
      button.classList.toggle("idle", i > index);
      button.tabIndex = i === index ? 0 : -1;
    }
    write("phase", step.phase);
    write("story-title", step.title);
    write("story-detail", step.detail);
    write("written", step.written.offset);
    write("read", step.read.offset);
    write("backlog", step.written.seq - step.read.seq);
    write("current-state", list(step.read.active));
    write("legacy-state", list(step.read.legacy_active));
    $("legacy-state").classList.toggle("extra", !same(step.read.active, step.read.legacy_active));
    write("counter", (index + 1) + " / " + steps.length);
    write("mode", timer !== null ? "Pause" : index === last ? "Replay" : "Play");
    toggle.classList.toggle("is-playing", timer !== null);
    $("prev").disabled = index === 0;
    $("next").disabled = index === last;
  }

  function seek(i) {
    clearTimeout(timer);
    timer = null;
    index = Math.max(0, Math.min(last, i));
    draw();
    const step = steps[index];
    write("announcement", step.title + " " + step.detail);
  }

  function play(i) {
    if (i === last) return seek(last);
    index = i;
    // A fixed reading pace keeps sub-millisecond events inspectable.
    timer = setTimeout(() => play(index + 1), steps[index].catchUp ? 3800 : 2700);
    draw();
  }

  toggle.addEventListener("click", () => {
    if (timer !== null) seek(index);
    else play(index === last ? 0 : index);
  });
  $("prev").addEventListener("click", () => seek(index - 1));
  $("next").addEventListener("click", () => seek(index + 1));
  timeline.addEventListener("keydown", event => {
    const positions = { ArrowRight: index + 1, ArrowLeft: index - 1, Home: 0, End: last };
    if (!Object.hasOwn(positions, event.key)) return;
    event.preventDefault();
    seek(positions[event.key]);
    stops[index].focus({ preventScroll: true });
  });
  document.addEventListener("visibilitychange", () => {
    if (document.hidden && timer !== null) seek(index);
  });
  $("watch").addEventListener("click", event => {
    event.preventDefault();
    clearTimeout(timer);
    $("experiment").scrollIntoView({ block: "start" });
    toggle.focus({ preventScroll: true });
    play(0);
  });
  draw();
}

function addRow(id, values) {
  const row = $(id).insertRow();
  values.forEach((value, i) => {
    const cell = document.createElement(i === 0 ? "th" : "td");
    if (i === 0) cell.scope = "row";
    cell.textContent = value;
    row.append(cell);
  });
  return row;
}

function fillResults(run) {
  const date = new Intl.DateTimeFormat("en-GB", { day: "numeric", month: "short", year: "numeric", timeZone: "UTC" });
  write("run-date", "Run  /  " + date.format(new Date(run.recorded_at)) + " UTC");
  write("asof", new Date(run.as_of).toISOString().slice(11, 16) + " UTC");
  write("verdict", "Two stale alerts, one fix.");
  write("problem", "The old rule read every record but ignored cancellations. It kept U after it was cancelled and accepted E even though its cancellation had already arrived.");
  write("solution", "A new consumer replayed the log from offset 0 and remembered which messages had been cancelled. It recovered the expected list without fetching the alerts again.");
  write("measured", "In this run the reader was offline for " + ms(run.recovery.offline_ms) +
    ". Restarting, restoring the checkpoint and committing the five waiting records took " +
    ms(run.recovery.catch_up_ms) + ".");
  const tx = run.transactions;
  if (tx && tx.before_abort_offset === tx.after_abort_offset &&
      tx.reprocessed_offset === tx.after_abort_offset && same(tx.restored_active, run.expected) &&
      tx.read_uncommitted_offsets.includes(tx.aborted_output_offset) &&
      !tx.read_committed_offsets.includes(tx.aborted_output_offset)) {
    write("abort-detail", "The test aborted a Kafka transaction at input offset " +
      tx.before_abort_offset + ". The committed input position stayed there, so the consumer could retry. " +
      "A read_uncommitted reader saw output offsets " + tx.read_uncommitted_offsets.join(", ") +
      ". A read_committed reader saw only " + tx.read_committed_offsets.join(" and ") +
      ", skipping the aborted write and restoring " + tx.restored_active.join(" and ") + ".");
    $("transaction").hidden = false;
  }
  const readers = [
    ["Expected", run.expected], ["Always online", run.baseline], ["After restart", run.resumed],
    ["Old rule", run.legacy], ["Rebuilt", run.rebuilt]
  ];
  for (const [name, ids] of readers) {
    const extra = ids.filter(id => !run.expected.includes(id));
    const row = addRow("comparison", [name, list(ids), extra.length ? list(extra) : "—"]);
    if (extra.length) row.lastElementChild.classList.add("extra");
  }
  for (const e of run.events) {
    addRow("records", [e.offset, e.id, e.type, e.references?.join(", ") || "—", ms(e.produced_ms), ms(e.consumed_ms), e.outcome, list(e.active)]);
  }
  write("topology", "Apache Kafka  ·  " + run.brokers + (run.brokers === 1 ? " broker" : " brokers") +
    " on one host  ·  1 input partition  ·  Replication factor " + run.replication_factor);
  $("results").hidden = false;
}

async function readJSON(path) {
  const response = await fetch(path, { cache: "no-cache", signal: AbortSignal.timeout(12000) });
  if (!response.ok) throw new Error("Could not load " + path);
  return response.json();
}

async function loadRun() {
  $("pending").hidden = false;
  $("error").hidden = true;
  try {
    const run = await readJSON("./run.json");
    if (!valid(run)) throw new Error("Invalid run");
    const steps = makeSteps(run);
    fillResults(run);
    setupPlayer(steps);
    $("player").hidden = false;
  } catch {
    $("error").hidden = false;
  } finally {
    $("pending").hidden = true;
  }
}

$("retry").addEventListener("click", loadRun);
loadRun();
readJSON("./repeats.json").then(data => {
  const times = data.runs.map(r => r.catch_up_ms).sort((a, b) => a - b);
  if (data.verified_runs !== 20 || times.length !== 20 || !times.every(finite) ||
      new Set(data.runs.map(r => r.sha256)).size !== 20 || times[0] !== data.min_ms ||
      times[19] !== data.max_ms || Math.abs((times[9] + times[10]) / 2 - data.median_ms) > 0.00001) throw new Error("Invalid repeats");
  write("repeat-detail", "All 20 additional runs reached the expected state. Restoring the consumer and committing the five waiting records took a median of " +
    ms(data.median_ms) + " (range " + ms(data.min_ms) + " to " + ms(data.max_ms) +
    "). These local timings exclude the offline interval and the time it takes to publish a weather alert.");
}).catch(() => write("repeat-detail", "The repeated runs could not be verified."));
readJSON("./share.json").then(s => {
  const retry = s.actions.filter(a => a.task === "fetch-retry");
  if (!s.verified || s.broker_dlq_task !== "fetch-invalid" || !same(s.ordinary_reader, ["fetch-ok", "fetch-retry", "fetch-invalid"]) ||
      !same(retry.map(a => a.ack), ["RELEASE", "ACCEPT"]) || retry[0].offset !== retry[1].offset ||
      retry[1].delivery_count !== 2 || !s.actions.some(a => a.task === s.broker_dlq_task && a.ack === "REJECT")) throw new Error("Invalid share run");
  write("share-detail", "A Kafka 4.4 share group released a synthetic job for retry. The broker delivered the same offset a second time and routed a rejected job to its dead-letter queue. A separate reader could still read all three original jobs. No HTTP downloads ran in this test.");
}).catch(() => write("share-detail", "The share group recording could not be verified."));
readJSON("./boundary.json").then(b => {
  const [normal, interruption] = b.trials;
  if (!b.verified || !b.trials.every(t => t.acked_on_amqp === 9 && t.remaining_on_queue === 0 &&
      same(t.active_ids, ["B", "G"])) || normal.replayed_from_kafka !== 9 ||
      interruption.replayed_from_kafka !== 10) throw new Error("Invalid handoff trial");
  write("boundary-detail", "After nine acknowledgements, the local RabbitMQ queue was empty. " +
    "Kafka still held all nine records. In a second trial the bridge closed its AMQP channel after Kafka confirmed U but before RabbitMQ received its acknowledgement. " +
    "RabbitMQ delivered U again, bringing the replay to ten records. Both trials ended with B and G active.");
}).catch(() => write("boundary-detail", "The message handoff recording could not be verified."));
readJSON("./failover.json").then(f => {
  if (!f.verified || !finite(f.last_ack_to_next_ack_ms) || f.before.leader === f.during.leader ||
      f.read_back !== f.acked_before_stop + f.acked_while_down) throw new Error("Invalid failover");
  write("failure-detail", "Broker " + f.during.leader + " took over from broker " + f.before.leader +
    ". The in-sync replica count fell from " + f.before.isr.length + " to " + f.during.isr.length +
    " and returned to " + f.after.isr.length + " after restart. All " + f.read_back.toLocaleString("en-CA") +
    " numbered test records matched on readback. The " + (f.last_ack_to_next_ack_ms / 1000).toFixed(2) +
    " s gap between write acknowledgements includes the Docker command and client retries.");
}).catch(() => write("failure-detail", "The separate failover recording could not be verified."));
readJSON("./cap.json").then(c => {
  if (!c.readback_verified || !c.source_size_verified || !c.source_digest_verified ||
      !c.binding.includes("alerts.cap") || !Number.isInteger(c.cap_bytes) || c.cap_bytes <= 0 ||
      !/^[a-f0-9]{64}$/.test(c.cap_sha256)) throw new Error("Invalid CAP receipt");
  write("cap-detail", "The bridge received a real Datamart notification and fetched the " +
    c.cap_bytes.toLocaleString("en-CA") + "-byte CAP document. Its size and checksum matched the source. " +
    "A fresh Kafka reader retrieved the same bytes without contacting Datamart. The document contained " +
    c.info_blocks + " information blocks and " + c.references +
    " references to earlier messages. The receipt omits the alert text. The replay above uses separate synthetic messages.");
}).catch(() => write("cap-detail", "The CAP receipt could not be verified."));
readJSON("./source.json").then(s => {
  if (!s.readback_verified || !s.binding.includes("observations.swob-ml") ||
      !Number.isInteger(s.notice_bytes) || s.notice_bytes <= 0) throw new Error("Invalid notice");
  write("source-detail", "The bridge received one real " + s.notice_bytes +
    "-byte notice for a weather observation file. It wrote the notice to Kafka before acknowledging it over AMQPS. An independent reader recovered the same bytes. This check covered the notification only. The alerts in the replay are synthetic.");
}).catch(() => write("source-detail", "The observation notice recording could not be verified."));
