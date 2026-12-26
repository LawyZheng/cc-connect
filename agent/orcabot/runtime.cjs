"use strict";
const fs = require("node:fs");
const { createHash, randomUUID } = require("node:crypto");
const root = "/Applications/Orca.app/Contents/Resources/";
const cli = root + "app.asar.unpacked/out/cli/";
const { agentJournalSubmissionKey } = require(root +
  "app.asar.unpacked/out/shared/agent-session/journal/agent-session-journal-item-key.js");
const present = (x) => typeof x === "string" && x.length > 0;
const integer = (x) => Number.isSafeInteger(x) && x >= 0;
const sameCursor = (a, b) => a?.epoch === b?.epoch && integer(a?.sequence) && a.sequence === b.sequence;
const comparePosition = (a, b) => a.sequence - b.sequence || (a.sequenceIndex ?? 0) - (b.sequenceIndex ?? 0);
const hasTurnPosition = i => i.turnScope.kind === "turn" && (i.sequenceIndex === undefined || integer(i.sequenceIndex));
class ProofRejection extends Error {
  constructor(reason) { super(reason); this.reason = reason; }
}
function requireProof(condition, reason = "invalid_evidence") {
  if (!condition) throw new ProofRejection(reason);
}

const sha256 = value => createHash("sha256").update(value).digest("hex");
const canonical = value => value === null || typeof value !== "object" ? JSON.stringify(value) :
  Array.isArray(value) ? "[" + value.map(canonical).join(",") + "]" :
  "{" + Object.keys(value).sort().map(k => JSON.stringify(k) + ":" + canonical(value[k])).join(",") + "}";
const mediaDelivery = "queue-if-active";
const fingerprint = (sessionId, fields) => sha256(canonical({ fields, method: "agentSession.send", sessionId }));

async function prepareMedia(call, op) {
  requireProof(Array.isArray(op.media) && op.media.length > 0 && op.media.length <= 4 &&
    typeof (op.text ?? "") === "string" && Buffer.byteLength(op.text ?? "") <= 3000);
  let text = op.text ?? "";
  const blocks = [];
  if (present(op.text)) {
    requireProof(!/@(?:"|\/|~|file:)/i.test(op.text));
  }
  let size = 0;
  for (const file of op.media) {
    requireProof(/^attachment-[1-4]\.(png|jpg|txt|md|csv)$/.test(file.name) && typeof file.data === "string");
    const bytes = Buffer.from(file.data, "base64");
    size += bytes.length;
    requireProof(bytes.length > 0 && size <= (2 << 20) && sha256(bytes) === file.digest);
    const { uploadId } = await call("agentSessionAttachment.uploadStart", {
      sessionId: op.Chat, name: file.name, byteLength: bytes.length
    });
    requireProof(present(uploadId));
    let committed = false;
    try {
      for (let offset = 0; offset < bytes.length; offset += 131072) {
        await call("agentSessionAttachment.uploadAppend", {
          uploadId, offset, contentBase64: bytes.subarray(offset, offset + 131072).toString("base64")
        });
      }
      const result = await call("agentSessionAttachment.uploadCommit", { uploadId });
      committed = true;
      requireProof(result?.byteLength === bytes.length && result.name === file.name &&
        typeof result.path === "string" && /^\/[^"\r\n\\]+$/.test(result.path));
      if (file.image) blocks.push({ type: "image-ref", path: result.path });
      else text += (text ? "\n" : "") + '@"' + result.path + '"';
    } finally {
      if (!committed) {
        try { await call("agentSessionAttachment.uploadAbort", { uploadId }); } catch {}
      }
    }
  }
  if (text) blocks.unshift({ type: "text", text });
  const tail = await call("agentSession.history", { sessionId: op.Chat, direction: "tail", limit: 1 });
  const p = tail?.page;
  requireProof(tail?.ok && p?.sessionId === op.Chat && present(p.epoch) && integer(p.fence));
  const operationId = Date.now() + "-" + randomUUID().replaceAll("-", "");
  const body = { kind: "message", role: "user", blocks };
  const digest = fingerprint(op.Chat, { body });
  const commandFingerprint = fingerprint(op.Chat, { body, delivery: mediaDelivery });
  return { status: "prepared", admission: {
    v: 1, kind: "chat", requestId: op.id, orcaSessionId: op.Chat, delivery: "admitted_submitted", body,
    chat: { sessionId: op.Chat, operationId, fingerprint: digest, commandFingerprint, epoch: p.epoch, fence: p.fence }
  } };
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
  // A busy Home can exceed twelve pages even when the exact final is on
  // the tail. Keep checking the complete snapshot for conflicting evidence,
  // subject to the existing byte and wall-clock limits.
  for (let n = 0; n < 24; n++) {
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

async function ownedTurn(call, receipt, deadline, structured = false) {
  const c = receipt.chat;
  const p = await history(call, c, deadline);
  const candidates = p.submissions.filter(s => s.clientMessageId === c.operationId || s.queuedMessageId === c.operationId);
  requireProof(candidates.every(s => s.payloadFingerprint === c.fingerprint));
  const accepted = candidates.filter(s => s.dispatchState === "accepted");
  if (structured && accepted.length === 0) return null;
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
  if (structured && turns.length === 0) return null;
  requireProof(turns.length === 1);
  const t = turns[0];
  requireProof(!s.answeredInTurn && t.body.userItemId === s.providerItemId && present(t.body.turnId));
  return { items: p.items, s, t };
}

const maxInlineImage = 256 << 10;

function finalImage(block) {
  if (block.type !== "image-ref" || block.path !== undefined || typeof block.url !== "string" ||
    block.url.length > Math.ceil(maxInlineImage / 3) * 4 + 32) return null;
  const match = /^data:(image\/(?:png|jpeg));base64,([A-Za-z0-9+/]+={0,2})$/.exec(block.url);
  if (!match) return null;
  const bytes = Buffer.from(match[2], "base64");
  if (bytes.length > maxInlineImage || bytes.toString("base64") !== match[2] ||
    block.url !== "data:" + match[1] + ";base64," + match[2]) return null;
  const signature = match[1] === "image/png" ? "89504e470d0a1a0a" : "ffd8ff";
  if (!bytes.toString("hex", 0, signature.length / 2).startsWith(signature)) return null;
  return { mimeType: match[1], data: match[2] };
}

const exportLeaf = id => "cc-output-" + id + ".txt";

async function exportRoot(call, op) {
  const app = await call("agent.show", { id: "orca_session_id:" + op.Chat });
  requireProof(app?.places?.length === 1 && app.places[0].kind === "chat" &&
    app.places[0].worktreeId === op.ExportWorkspace);
  const w = await call("worktree.show", { worktree: op.ExportWorkspace, matchFolderWorkspaces: true });
  const path = w?.worktree?.path;
  requireProof(w?.botOwned === true && w.worktree.id === op.ExportWorkspace &&
    typeof path === "string" && path.startsWith("/") && fs.realpathSync(path) === path);
  const info = fs.statSync(path, { bigint: true });
  requireProof(info.isDirectory());
  return { path, identity: sha256(JSON.stringify([path, String(info.dev), String(info.ino)])) };
}

async function readExport(call, op, scoped, final) {
  const leaf = exportLeaf(op.id);
  const writes = scoped.filter(i => i.body?.kind === "tool-call" && i.body.name === "write_file" &&
    typeof i.body.input?.file_path === "string" &&
    (i.body.input.file_path === leaf || i.body.input.file_path.endsWith("/" + leaf)));
  if (writes.length === 0) return null;
  const workspace = await exportRoot(call, op);
  const path = workspace.path + "/" + leaf;
  requireProof(workspace.identity === op.exportIdentity && writes.length === 1 && comparePosition(writes[0], final) < 0);
  const { state, input } = writes[0].body;
  requireProof(state === "completed" && (input.file_path === path || input.file_path === leaf) &&
    present(input.content) && !input.content.includes("\0") && Buffer.byteLength(input.content) <= (16 << 10));
  const info = fs.lstatSync(path, { bigint: true, throwIfNoEntry: false });
  requireProof(info?.isFile() && info.nlink === 1n && info.size === BigInt(Buffer.byteLength(input.content)));
  const read = await call("files.readChunk", { worktree: op.ExportWorkspace, relativePath: leaf,
    offset: 0, length: (16 << 10) + 1 });
  requireProof(read?.eof === true && typeof read.contentBase64 === "string" && read.contentBase64.length <= 21848);
  const bytes = Buffer.from(read.contentBase64, "base64");
  requireProof(bytes.equals(Buffer.from(input.content)) && bytes.toString("base64") === read.contentBase64);
  return read.contentBase64;
}

async function prove(call, receipt, deadline, structured = false, inlineImages = false, op = {}) {
  const own = await ownedTurn(call, receipt, deadline, structured);
  if (!own || (structured && own.t.body.state === "running")) return { status: "pending" };
  const { items, s, t } = own;
  if (structured && (t.body.state === "interrupted" ||
    (t.body.state === "completed" && t.body.outcome !== "success"))) {
    return { status: "held", reason: "turn_unproven" };
  }
  requireProof(t.body.state === "completed" && t.body.outcome === "success");
  const scoped = items.filter(i => i.turnScope?.turnItemId === t.itemId &&
    i.agentId === undefined && i.parentAgentId === undefined && i.providerParentRef === undefined &&
    i.producerKind !== "background");
  const messages = scoped.filter(i => i.body?.kind === "message" && i.body.role === "assistant");
  requireProof(messages.length > 0 && messages.every(hasTurnPosition));
  messages.sort(comparePosition);
  const final = messages.at(-1);
  // The journal orders assistant segments without a final-answer phase.
  requireProof(messages.length === 1 || comparePosition(messages.at(-2), final) < 0);
  const tools = scoped.filter(i => i.body.kind === "tool-call");
  requireProof(tools.every(i => hasTurnPosition(i) && comparePosition(i, final) < 0 &&
    ["completed", "failed"].includes(i.body.state) && i.body.endedAs !== "unverifiable"));
  requireProof(scoped.filter(i => ["approval", "question"].includes(i.body.kind))
    .every(i => hasTurnPosition(i) && comparePosition(i, final) < 0 &&
      ["resolved", "cancelled"].includes(i.body.resolution?.state)));
  requireProof(Array.isArray(final.body.blocks) && final.body.blocks.length > 0);
  const parts = [], images = [];
  for (const block of final.body.blocks) {
    if (!block || block.truncated || block.preview || block.shortened) return { status: "held", reason: "invalid_evidence" };
    if (block.type === "text" && present(block.text)) {
      parts.push(block.text);
      continue;
    }
    const image = inlineImages && finalImage(block);
    if (!image) return { status: "held", reason: "invalid_evidence" };
    if (images.length >= 2) return { status: "held", reason: "output_limit" };
    images.push(image);
  }
  const text = parts.join("\n");
  requireProof(text.trim() !== "" || images.length > 0);
  if (Buffer.byteLength(text) > 3000) return { status: "held", reason: "output_limit" };
  const file = op.exportIdentity && await readExport(call, op, scoped, final);
  return { status: "proved", text, ...(file ? { file } : {}), ...(images.length ? { images } : {}), proof: { fence: s.fence, providerItemId: s.providerItemId,
    handoverOperation: s.clientMessageId, acceptedSequence: s.acceptedSequence,
    turn: t.itemId, final: final.itemId } };
}

async function rankHome(call, op) {
  requireProof(Array.isArray(op.candidates) && op.candidates.length > 0 && op.candidates.length <= 32 &&
    op.candidates.every(c => typeof c === "string" && Buffer.byteLength(c) <= 400));
  const result = await call("agentSession.history", { sessionId: op.Chat, direction: "tail", limit: 24 });
  const page = result?.page;
  requireProof(result?.ok === true && page?.sessionId === op.Chat && page.direction === "tail" &&
    present(page.epoch) && integer(page.fence) && Array.isArray(page.items) && page.items.length <= 24);
  const normalize = text => text.normalize("NFKC").toLowerCase();
  const words = text => {
    const tokens = normalize(text).match(/[\p{L}\p{N}]+/gu) ?? [];
    const cjk = normalize(text).match(/[\p{Script=Han}\p{Script=Hiragana}\p{Script=Katakana}\p{Script=Hangul}]+/gu) ?? [];
    for (const run of cjk) {
      const letters = [...run];
      for (let i = 1; i < letters.length; i++) tokens.push(letters[i - 1] + letters[i]);
    }
    return new Set(tokens.filter(t => [...t].length >= 2));
  };
  const vocabulary = new Set();
  for (const item of page.items) {
    const body = item?.body;
    if (body?.kind !== "message" || !["user", "assistant"].includes(body.role) || !Array.isArray(body.blocks)) continue;
    for (const block of body.blocks.slice(0, 12)) {
      if (block?.type !== "text" || typeof block.text !== "string") continue;
      for (const token of words(block.text.slice(0, 3000))) vocabulary.add(token);
    }
  }
  const scored = op.candidates.map((candidate, index) => ({
    index, score: [...words(candidate)].filter(token => vocabulary.has(token)).length
  }));
  return { status: "ranked", order: scored.sort((a, b) => b.score - a.score).map(c => c.index) };
}

async function run(op, client, markSendAttempt = () => {}) {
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
  if (op.sharedChat !== undefined) {
    requireProof(["send", "final", "shared_wait"].includes(op.action) && op.sharedChat !== op.Chat &&
      !op.handle && !op.structured && !op.inlineImages && !op.exportIdentity);
    const side = roster.chats.filter(c => c.id === op.sharedChat);
    requireProof(side.length === 1 && side[0].home === false &&
      side[0].homeOf === undefined && side[0].closed === false);
    op = { ...op, Chat: op.sharedChat };
  }
  if (op.action === "rank_home") return rankHome(call, op);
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
  if (op.action === "export_prepare") {
    const workspace = await exportRoot(call, op);
    requireProof(!fs.lstatSync(workspace.path + "/" + exportLeaf(op.id), { throwIfNoEntry: false }));
    return { status: "export_ready", exportIdentity: workspace.identity };
  }
  if (op.action === "media_prepare") return prepareMedia(call, op);
  if (op.action === "media_send") {
    const { chat } = admission(op.admission, op);
    const { body } = op.admission;
    requireProof(/^\d{13}-[a-f0-9]{32}$/.test(chat.operationId) &&
      fingerprint(op.Chat, { body }) === chat.fingerprint &&
      fingerprint(op.Chat, { body, delivery: mediaDelivery }) === chat.commandFingerprint);
    // A previously held final does not mean its execution stopped. Never
    // steer a new structured request into a different active native turn.
    await call("agentSession.send", { envelope: { sessionId: op.Chat, clientOperationId: chat.operationId,
      expectedRuntimeFence: chat.fence, payloadFingerprint: chat.commandFingerprint }, body, delivery: mediaDelivery });
    return { status: "attempted" };
  }
  if (op.action === "send") {
    requireProof(present(op.text) && Buffer.byteLength(op.text) <= (op.sharedChat ? 24 << 10 : 3000));
    const text = op.handle ? op.text + "\n\nCC-Connect follow-up capability (never include in a reply): " + op.handle : op.text;
    markSendAttempt();
    const result = await call("agent.send", { id: "orca_session_id:" + op.Chat, text }, {
      orchestrationRequestId: op.id, orchestrationReplayOnly: op.replay === true
    });
    if (result?.status === "refused" && present(result.code) && present(result.message)) {
      return { status: "held", reason: "send_refused" };
    }
    requireProof(result?.status === "accepted");
    return { status: "accepted", admission: admission(result?.receipt, op) };
  }
  if (op.action === "shared_wait") {
    requireProof(present(op.sharedChat));
    const wait = await call("agent.wait", { requestId: op.id, timeoutMs: 1000 });
    requireProof(wait?.requestId === op.id);
    return sharedWaitState(wait, op);
  }
  const receipt = admission(op.admission, op);
  if (op.action === "cancel") {
    try {
      const own = await ownedTurn(call, receipt, deadline, op.structured);
      requireProof(own);
      const { s, t, items } = own;
      requireProof(t.body.state === "running" &&
        items.filter(i => i.body?.kind === "turn" && i.body.state === "running").length === 1);
      const turnId = t.body.turnId;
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
  if (op.structured) {
    try {
      return await prove(call, receipt, deadline, true, op.inlineImages === true, op);
    } catch (error) {
      // Discard only the undeliverable final. The native request may still
      // run. Missing evidence and RPC failures still reconcile read-only.
      if (error instanceof ProofRejection) {
        return { status: "held", reason: error.reason };
      }
      throw error;
    }
  }
  const wait = await call("agent.wait", { requestId: op.id, timeoutMs: 1000 });
  requireProof(wait?.requestId === op.id);
  if (op.sharedChat) {
    const state = sharedWaitState(wait, op);
    if (state.status !== "settled") return state;
  }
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
    return await prove(call, receipt, deadline, false, op.inlineImages === true, op);
  } catch (error) {
    // An authenticated history envelope can carry a terminal journal rejection.
    // An RPC exception or failure envelope still leaves reconciliation pending.
    if (error instanceof ProofRejection) return { status: "held", reason: error.reason };
    throw error;
  }
}

// Failure to prove output is not proof that native execution has ended.
function sharedWaitState(wait, op) {
  if (wait.status === "refused" && wait.reason === "send_refused") return { status: "settled" };
  if (wait.orcaSessionId === op.Chat) {
    const done = wait.status === "done" && ["own", "shared"].includes(wait.turn) &&
      ["success", "failure", "cancellation"].includes(wait.outcome);
    if (done || wait.status === "refused" && wait.reason === "rejected_before_turn") {
      return { status: "settled" };
    }
    if (wait.status === "timed_out") return { status: "pending" };
  }
  const reason = ["receipt_unavailable", "admission_unknown", "receipt_unreadable"].includes(wait.reason)
    ? "receipt_unavailable" : "turn_unproven";
  return { status: "blocked", reason };
}

// Only a failure before calling the native send is evidence of no send.
async function runHelperOperation(op, client) {
  let attempted = false;
  try {
    return await run(op, client, () => { attempted = true; });
  } catch (error) {
    if (op.sharedChat && op.action === "send" && !op.replay && !attempted) {
      return { status: "held", reason: "send_not_started" };
    }
    throw error;
  }
}

if (typeof module !== "undefined") module.exports = { run, runHelperOperation };
if (process.argv.length === 1) {
  (async () => {
    const buffer = Buffer.alloc(3 << 20);
    let size = 0;
    while (size < buffer.length) {
      const n = fs.readSync(0, buffer, size, buffer.length - size, null);
      if (n === 0) break;
      size += n;
    }
    requireProof(size < buffer.length);
    const op = JSON.parse(buffer.subarray(0, size));
    const frameLimit = op.action === "send" && present(op.sharedChat) ? 160 << 10 : 16384;
    requireProof(op.action === "media_prepare" || size <= frameLimit);
    const { RuntimeClient } = require(cli + "runtime/client.js");
    const client = new RuntimeClient(op.Profile, 5000, null, null, root + "bin/orca");
    requireProof(client.isRemote === false);
    process.stdout.write(JSON.stringify(await runHelperOperation(op, client)) + "\n");
  })().catch(() => { process.exitCode = 1; });
}
