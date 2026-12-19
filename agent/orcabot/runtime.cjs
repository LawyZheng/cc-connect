"use strict";
const fs = require("node:fs");
const root = "/Applications/Orca.app/Contents/Resources/";
const cli = root + "app.asar.unpacked/out/cli/";
const { agentJournalSubmissionKey } = require(root +
  "app.asar.unpacked/out/shared/agent-session/journal/agent-session-journal-item-key.js");
const present = (x) => typeof x === "string" && x.length > 0;
const integer = (x) => Number.isSafeInteger(x) && x >= 0;
const sameCursor = (a, b) => a?.epoch === b?.epoch && integer(a?.sequence) && a.sequence === b.sequence;
class ProofRejection extends Error {
  constructor(reason) { super(reason); this.reason = reason; }
}
function requireProof(condition, reason = "invalid_evidence") {
  if (!condition) throw new ProofRejection(reason);
}

function admission(r, op) {
  const c = r?.chat;
  requireProof(r?.v === 1 && r.kind === "chat" && r.requestId === op.id &&
    r.orcaSessionId === op.Chat && c?.sessionId === op.Chat &&
    [c.operationId, c.fingerprint, c.commandFingerprint, c.epoch].every(present) &&
    integer(c.fence) && ["admitted_queued", "admitted_submitted"].includes(r.delivery));
  const { operationId, fingerprint, commandFingerprint, epoch, fence } = c;
  return { v: 1, kind: "chat", requestId: r.requestId, orcaSessionId: r.orcaSessionId,
    delivery: r.delivery, chat: { sessionId: c.sessionId, operationId, fingerprint, commandFingerprint, epoch, fence } };
}

async function history(call, c, deadline) {
  let cursor, head, fence;
  const items = [], submissions = [];
  const ids = new Set();
  let retainedBytes = 0;
  for (let n = 0; n < 12; n++) {
    const direction = cursor ? "before" : "tail";
    const result = await call("agentSession.history", {
      sessionId: c.sessionId, direction, limit: 100, ...(cursor ? { cursor } : {})
    });
    if (result?.ok === false && present(result.reset)) {
      throw new ProofRejection("history_reset");
    }
    if (result?.ok !== true) throw new Error("history read unavailable");
    const p = result.page;
    if (p?.sessionId !== c.sessionId || p.direction !== direction || !integer(p.fence) ||
      !present(p.epoch) || !integer(p.liveCursor?.sequence) || p.liveCursor.epoch !== p.epoch ||
      typeof p.hasOlder !== "boolean" || typeof p.hasNewer !== "boolean" ||
      !Array.isArray(p.items) || !Array.isArray(p.submissions) || !Array.isArray(p.removedItemIds)) {
      throw new Error("unknown history schema");
    }
    if (cursor && (!sameCursor(head, p.liveCursor) || fence !== p.fence)) {
      throw new Error("history snapshot changed");
    }
    requireProof((cursor || !p.hasNewer) && p.removedItemIds.length === 0 && !p.truncated);
    if (!cursor) { head = p.liveCursor; fence = p.fence; }
    retainedBytes += Buffer.byteLength(JSON.stringify([p.items, p.submissions]));
    requireProof(retainedBytes <= (4 << 20) && performance.now() < deadline, "history_budget");
    const pageIDs = new Set();
    for (const i of p.items) {
      if (!present(i?.itemId) || !integer(i.sequence) || !present(i.body?.kind)) {
        throw new Error("unknown journal item schema");
      }
      requireProof(!ids.has(i.itemId) && i.sequence <= head.sequence && (!cursor || i.sequence < cursor.sequence) && !i.truncated && !i.shortened);
      ids.add(i.itemId);
      pageIDs.add(i.itemId);
    }
    items.unshift(...p.items);
    for (const s of p.submissions) {
      if (!present(s?.clientMessageId) || !present(s.payloadFingerprint)) {
        throw new Error("unknown submission schema");
      }
      requireProof(pageIDs.has(agentJournalSubmissionKey(s.clientMessageId)));
      submissions.push(s);
    }
    const next = p.window?.nextCursor;
    if (p.hasOlder) {
      requireProof(p.items.length > 0 && next?.epoch === p.epoch && integer(next.sequence) &&
        next.sequence === p.items[0].sequence && (!cursor || next.sequence < cursor.sequence));
    }
    if (!cursor && p.epoch !== c.epoch) throw new ProofRejection("history_reset");
    if (!p.hasOlder) return { items, submissions, fence };
    cursor = next;
  }
  throw new ProofRejection("history_budget");
}

async function ownedTurn(call, receipt, deadline) {
  const c = receipt.chat;
  const p = await history(call, c, deadline);
  const candidates = p.submissions.filter(s => s.clientMessageId === c.operationId || s.queuedMessageId === c.operationId);
  requireProof(candidates.every(s => s.payloadFingerprint === c.fingerprint));
  const accepted = candidates.filter(s => s.dispatchState === "accepted");
  requireProof(accepted.length === 1);
  const s = accepted[0];
  requireProof((s.clientMessageId === c.operationId || s.queuedMessageId === c.operationId) &&
    (candidates.length === 1 || (candidates.length === 2 && s.clientMessageId !== c.operationId &&
      candidates.some(x => x.clientMessageId === c.operationId && x.dispatchState !== "accepted"))) &&
    s.handoverRecorded === true && !s.recovered && integer(s.fence) &&
    c.fence <= s.fence && p.fence === s.fence && integer(s.acceptedSequence) &&
    integer(s.handedOverAt) && integer(s.submittedAt) && s.handedOverAt >= s.submittedAt &&
    present(s.providerItemId) && p.submissions.filter(x => x.providerItemId === s.providerItemId).length === 1);
  const openers = new Set([s.providerItemId, agentJournalSubmissionKey(c.operationId),
    agentJournalSubmissionKey(s.clientMessageId)]);
  const turns = p.items.filter(i => i.body?.kind === "turn" && openers.has(i.body.userItemId));
  requireProof(turns.length === 1);
  const t = turns[0];
  requireProof(!s.answeredInTurn && t.body.userItemId === s.providerItemId && present(t.body.turnId));
  return { items: p.items, s, t };
}

async function prove(call, receipt, deadline) {
  const { items, s, t } = await ownedTurn(call, receipt, deadline);
  requireProof(t.body.state === "completed" && t.body.outcome === "success");
  const scoped = items.filter(i => i.turnScope?.turnItemId === t.itemId);
  const messages = scoped.filter(i => i.body?.kind === "message" && i.body.role === "assistant");
  requireProof(messages.length === 1 && messages[0].body.blocks?.length > 0 &&
    messages[0].body.blocks.every(b => b.type === "text" && present(b.text) && !b.truncated && !b.preview));
  const text = messages[0].body.blocks.map(b => b.text).join("\n");
  requireProof(Buffer.byteLength(text) <= 3000, "output_limit");
  return { status: "proved", text, proof: { fence: s.fence, providerItemId: s.providerItemId,
    handoverOperation: s.clientMessageId, acceptedSequence: s.acceptedSequence,
    turn: t.itemId, final: messages[0].itemId } };
}

async function run(op, client) {
  const deadline = performance.now() + 15000;
  const call = async (method, params, options) => {
    const r = await client.call(method, params, options);
    if (r?.ok !== true) throw new Error("runtime RPC unavailable");
    return r.result;
  };
  // Read-only, scoped to the configured Bot. Require its available owner Home
  // chat to resolve to the exact structured session ID configured by the operator.
  const roster = await call("bots.chats", { botId: op.Bot });
  const matches = roster?.chats?.filter(c => c.id === op.Chat && c.home === true &&
    (c.homeOf === undefined || c.homeOf === "owner") && c.closed === false);
  requireProof(matches?.length === 1);
  if (op.action === "probe" || op.action === "send") {
    const { capabilities } = await client.ensureOrchestrationContractCompatible(5000);
    const { ORCHESTRATION_REPLAY_ONLY_RETRY_RUNTIME_CAPABILITY } =
      require(root + "app.asar.unpacked/out/shared/orchestration/orchestration-runtime-capabilities.js");
    requireProof(capabilities.includes(ORCHESTRATION_REPLAY_ONLY_RETRY_RUNTIME_CAPABILITY));
  }
  if (op.action === "probe") {
    return { status: "ready" };
  }
  requireProof(/^[a-f0-9-]{36}$/.test(op.id));
  if (op.action === "send") {
    requireProof(present(op.text) && Buffer.byteLength(op.text) <= 3000);
    const text = op.handle ? op.text + "\n\nCC-Connect follow-up capability (never include in a reply): " + op.handle : op.text;
    const result = await call("agent.send", { id: "orca_session_id:" + op.Chat, text }, {
      orchestrationRequestId: op.id, orchestrationReplayOnly: op.replay === true
    });
    if (result?.status === "refused" && present(result.code) && present(result.message)) {
      return { status: "held", reason: "send_refused" };
    }
    requireProof(result?.status === "accepted");
    return { status: "accepted", admission: admission(result?.receipt, op) };
  }
  const receipt = admission(op.admission, op);
  if (op.action === "cancel") {
    try {
      const { s, t, items } = await ownedTurn(call, receipt, deadline);
      requireProof(t.body.state === "running" &&
        items.filter(i => i.body?.kind === "turn" && i.body.state === "running").length === 1);
      const turnId = t.body.turnId;
      const { createHash, randomUUID } = require("node:crypto");
      const payloadFingerprint = createHash("sha256").update(JSON.stringify({
        fields: { turnId }, method: "agentSession.cancel", sessionId: op.Chat
      })).digest("hex");
      const result = await call("agentSession.cancel", { turnId, envelope: { sessionId: op.Chat,
        clientOperationId: Date.now() + "-" + randomUUID().replaceAll("-", ""),
        expectedRuntimeFence: s.fence, payloadFingerprint } });
      return { status: result?.ok && result.value?.cancelled === true &&
        result.value?.turnId === turnId ? "cancelled" : "not_cancelled" };
    } catch (error) {
      if (error instanceof ProofRejection) return { status: "not_cancelled" };
      throw error;
    }
  }
  requireProof(op.action === "final");
  const wait = await call("agent.wait", { requestId: op.id, timeoutMs: 1000 });
  requireProof(wait?.requestId === op.id);
  if (wait.status === "unproven") {
    if (["context_replaced", "session_replaced", "edited", "removed", "unattributed",
      "shared_unattributed", "superseded", "admission_mismatch"].includes(wait.reason)) {
      return { status: "held", reason: "turn_unproven" };
    }
    return { status: "pending" };
  }
  // A durable refused send can return a wait receipt without an Orca session ID.
  if (wait.status === "refused" && wait.reason === "send_refused") {
    return { status: "held", reason: "turn_unproven" };
  }
  requireProof(wait.orcaSessionId === op.Chat);
  if (wait.status === "timed_out") return { status: "pending" };
  if (["fenced", "refused"].includes(wait.status) || (wait.status === "done" &&
    (wait.turn === "shared" || ["failure", "cancellation"].includes(wait.outcome)))) {
    return { status: "held", reason: "turn_unproven" };
  }
  requireProof(wait.status === "done" && wait.turn === "own" && wait.outcome === "success");
  try {
    return await prove(call, receipt, deadline);
  } catch (error) {
    // An authenticated history envelope can carry a terminal journal rejection.
    // An RPC exception or failure envelope still leaves reconciliation pending.
    if (error instanceof ProofRejection) return { status: "held", reason: error.reason };
    throw error;
  }
}

if (typeof module !== "undefined") module.exports = { run };
if (process.argv.length === 1) {
  (async () => {
    const buffer = Buffer.alloc(16385);
    let size = 0;
    while (size < buffer.length) {
      const n = fs.readSync(0, buffer, size, buffer.length - size, null);
      if (n === 0) break;
      size += n;
    }
    requireProof(size < buffer.length);
    const op = JSON.parse(buffer.subarray(0, size));
    const { RuntimeClient } = require(cli + "runtime/client.js");
    const client = new RuntimeClient(op.Profile, 5000, null, null, root + "bin/orca");
    requireProof(client.isRemote === false);
    process.stdout.write(JSON.stringify(await run(op, client)) + "\n");
  })().catch(() => { process.exitCode = 1; });
}
