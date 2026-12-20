//go:build darwin

package orcabot

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestRuntimeProofRejectsAmbiguousEvidence(t *testing.T) {
	if _, err := os.Stat(electron); os.IsNotExist(err) {
		t.Skip("packaged Orca runtime is unavailable for helper proof fixtures")
	}
	helperPath := filepath.Join(t.TempDir(), "helper.cjs")
	if err := os.WriteFile(helperPath, []byte(helper), 0600); err != nil {
		t.Fatal(err)
	}
	const script = `
const {run} = require(process.argv[1]);
const a = require("node:assert/strict");
const id = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
const op = {action:"final", Chat:"chat", id, admission:{kind:"chat", v:1, requestId:id,
  orcaSessionId:"chat", delivery:"admitted_queued", chat:{sessionId:"chat", operationId:"op",
  fingerprint:"payload", commandFingerprint:"command", epoch:"epoch", fence:3}}};
const page = {sessionId:"chat", epoch:"epoch", direction:"tail", fence:4, hasOlder:false, hasNewer:false,
  liveCursor:{epoch:"epoch", sequence:3}, removedItemIds:[],
  submissions:[{clientMessageId:"dispatch", queuedMessageId:"op", payloadFingerprint:"payload",
    dispatchState:"accepted", providerItemId:"provider", handoverRecorded:true, acceptedSequence:1,
    handedOverAt:2, submittedAt:1, fence:4}],
  items:[{itemId:"orca:dispatch", revision:1, observedAt:1, sequence:1, body:{kind:"message", role:"user", blocks:[{type:"text", text:"input"}]}},
    {itemId:"turn", revision:1, observedAt:1, sequence:2, body:{kind:"turn", userItemId:"provider", turnId:"turn",
    state:"completed", outcome:"success"}},
    {itemId:"final", revision:1, observedAt:1, sequence:3, turnScope:{kind:"turn", turnItemId:"turn"}, body:{kind:"message", role:"assistant",
     blocks:[{type:"text", text:"bound"}]}}]};
const fake = (p, turn="own") => ({call:async (method) => ({ok:true, result:{
  "bots.chats":{chats:[{id:"chat", home:true, closed:false}]},
  "agent.wait":{requestId:id, orcaSessionId:"chat", status:"done", turn, outcome:"success"},
  "agentSession.history":{ok:true, page:p}
}[method]})});
(async () => {
  a.equal((await run(op, fake(page))).text, "bound");
  const fs = require("node:fs"), os = require("node:os");
  const dir = fs.realpathSync(fs.mkdtempSync(os.tmpdir() + "/cc-orca-export-"));
  const leaf = "cc-output-" + id + ".txt", name = dir + "/" + leaf;
  try {
    const evidence = structuredClone(page);
    const extra = { ...evidence.items[2], sequence:3, itemId:"write",
      body:{kind:"tool-call", name:"write_file", state:"completed", input:{file_path:name,content:"export bytes"}} };
    evidence.items[2].sequence = 4;
    evidence.items.splice(2,0,extra);
    evidence.liveCursor.sequence = 4;
    let reads = 0, bytes = Buffer.from("export bytes").toString("base64");
    const workspace = "folder:fixture", originalCall = fake(evidence).call;
    const fakeExport = {call:async (method, params) => {
      if (method === "agent.show") return {ok:true,result:{places:[{kind:"chat",worktreeId:workspace}]}};
      if (method === "worktree.show") return {ok:true,result:{botOwned:true,worktree:{id:workspace,path:dir}}};
      if (method === "files.readChunk") {
        a.equal(params.relativePath,leaf);
        a.equal(params.worktree,workspace);
        reads++;
        return {ok:true,result:{eof:true,contentBase64:bytes}};
      }
      return originalCall(method);
    }};
    const prep = {...op, action:"export_prepare", ExportWorkspace:workspace};
    const ready = await run(prep,fakeExport);
    a.equal(ready.status,"export_ready");
    const final = {...op, ExportWorkspace:workspace, exportIdentity:ready.exportIdentity};
    fs.writeFileSync(name, "export bytes");
    await a.rejects(run(prep,fakeExport));
    a.equal((await run(final,fakeExport)).file,bytes);
    extra.turnScope = {kind:"turn",turnItemId:"unrelated"};
    a.equal((await run(final,fakeExport)).file,undefined);
    a.equal(reads,1);
    extra.turnScope.turnItemId = "turn";
    extra.body.input.file_path = "/unrelated/" + leaf;
    a.equal((await run(final,fakeExport)).status,"held");
    a.equal(reads,1);
    extra.body.input.file_path = name;
    bytes = Buffer.from("wrong bytes!").toString("base64");
    a.equal((await run(final,fakeExport)).status,"held");
    fs.unlinkSync(name);
    fs.symlinkSync("missing",name);
    a.equal((await run(final,fakeExport)).status,"held");
    a.equal(reads,2);
  } finally {
    fs.rmSync(dir,{recursive:true,force:true});
  }

  const pixels = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+kJyEAAAAASUVORK5CYII=";
  const imageBlock = {type:"image-ref", url:"data:image/png;base64,"+pixels};
  const withImage = structuredClone(page);
  withImage.items[2].body.blocks.push(imageBlock);
  const imageOp = {...op, inlineImages:true};
  const mixed = await run(imageOp, fake(withImage));
  a.equal(mixed.text, "bound");
  a.deepEqual(mixed.images, [{mimeType:"image/png", data:pixels}]);
  a.equal(mixed.proof.final, "final");
  a.equal((await run(op, fake(withImage))).status, "held");
  withImage.items[2].body.blocks = [imageBlock];
  const only = await run({...imageOp, structured:true}, fake(withImage));
  a.equal(only.text, "");
  a.deepEqual(only.images, mixed.images);
  for (const bad of [
    {...imageBlock, path:"/untrusted.png"},
    {...imageBlock, url:"https://example.test/image.png"},
    {...imageBlock, url:"data:image/png;base64,YQ=="},
    {...imageBlock, url:imageBlock.url+"\n"},
    {...imageBlock, url:"data:image/jpeg;base64,"+pixels},
    {...imageBlock, url:"data:image/png;base64,"+Buffer.concat([Buffer.from(pixels,"base64"), Buffer.alloc(256*1024)]).toString("base64")},
    {...imageBlock, truncated:true},
  ]) {
    withImage.items[2].body.blocks = [bad];
    a.equal((await run(imageOp, fake(withImage))).status, "held");
  }
  withImage.items[2].body.blocks = [imageBlock];
  withImage.items[2].turnScope.turnItemId = "unrelated";
  a.equal((await run(imageOp, fake(withImage))).status, "held");
  a.equal((await run(op, fake(page, "shared"))).status, "held");
  const running = structuredClone(page);
  running.items[1].body.state = "running";
  let interrupts = 0;
  const canceller = fake(running);
  const historyRPC = canceller.call;
  canceller.call = async (method, params) => {
    if (method !== "agentSession.cancel") return historyRPC(method);
    interrupts++;
    a.equal(params.turnId, "turn");
    a.equal(params.envelope.sessionId, "chat");
    a.equal(params.envelope.expectedRuntimeFence, 4);
    a.match(params.envelope.payloadFingerprint, /^[a-f0-9]{64}$/);
    return {ok:true, result:{ok:true, value:{cancelled:true, turnId:"turn"}}};
  };
  a.equal((await run({...op, action:"cancel"}, canceller)).status, "cancelled");
  running.items[1].body.userItemId = "unrelated";
  a.equal((await run({...op, action:"cancel"}, canceller)).status, "not_cancelled");
  a.equal(interrupts, 1);
  const rpcFailure = fake(page);
  const rpc = rpcFailure.call;
  rpcFailure.call = (method) => method === "agentSession.history" ? {ok:false} : rpc(method);
  await a.rejects(run(op, rpcFailure));
  const reset = fake(page);
  reset.call = (method) => method === "agentSession.history" ?
    {ok:true, result:{ok:false, reset:"epoch_changed"}} : rpc(method);
  a.equal((await run(op, reset)).reason, "history_reset");
  const large = structuredClone(page);
  large.items[2].body.blocks[0].text = "a".repeat(3001);
  a.equal((await run(op, fake(large))).reason, "output_limit");
  const drift = structuredClone(page);
  drift.epoch = drift.liveCursor.epoch = "new";
  a.equal((await run(op, fake(drift))).reason, "history_reset");
  drift.sessionId = "wrong";
  await a.rejects(run(op, fake(drift)));
  const twoRows = structuredClone(page);
  twoRows.items.unshift({...twoRows.items[0], itemId:"orca:op", sequence:0});
  twoRows.submissions.unshift({clientMessageId:"op", payloadFingerprint:"payload",
    dispatchState:"pending", handoverRecorded:true});
  a.equal((await run(op, fake(twoRows))).status, "proved");
  const olderConflict = fake(page);
  let conflict = false;
  const tail = {...page, items:page.items.map(i => ({...i, sequence:i.sequence+20})),
    liveCursor:{epoch:"epoch", sequence:23}, hasOlder:true, window:{nextCursor:{epoch:"epoch", sequence:21}}};
  olderConflict.call = (method, params) => method !== "agentSession.history" ? rpc(method) :
    {ok:true, result:{ok:true, page:params.direction === "tail" ? tail : {...tail, direction:"before",
      hasOlder:false, hasNewer:true, items:[{...page.items[0], itemId:"orca:other"}],
      submissions:conflict ? [{...page.submissions[0], clientMessageId:"other", queuedMessageId:"other"}] : []}}};
  a.equal((await run(op, olderConflict)).status, "proved");
  conflict = true;
  a.equal((await run(op, olderConflict)).status, "held");
  const budget = fake(page);
  budget.call = (method, params) => {
    if (method !== "agentSession.history") return rpc(method);
    const seq = params.cursor ? params.cursor.sequence - 1 : 100;
    return {ok:true, result:{ok:true, page:{...page, direction:params.direction,
      items:[{...page.items[0], itemId:"older-"+seq, sequence:seq}], submissions:[],
      hasOlder:true, hasNewer:!!params.cursor, liveCursor:{epoch:"epoch", sequence:100},
      window:{nextCursor:{epoch:"epoch", sequence:seq}}}}};
  };
  for (const mutate of [p => p.liveCursor.sequence++, p => p.fence++]) {
    const changing = fake(page);
    changing.call = async (method, params) => {
      const r = await budget.call(method, params);
      if (method === "agentSession.history" && params.direction === "before") mutate(r.result.page);
      return r;
    };
    await a.rejects(run(op, changing), /history snapshot changed/);
  }
  a.equal((await run(op, budget)).reason, "history_budget");
  const mediaFinal = {...op, structured:true};
  const interrupted = structuredClone(page);
  interrupted.items[1].body.state = "interrupted";
  interrupted.items[1].body.outcome = "cancellation";
  const result = await run(mediaFinal, fake(interrupted));
  a.deepEqual(result, {status:"held", reason:"turn_unproven"});
  interrupted.fence++;
  a.deepEqual(await run(mediaFinal, fake(interrupted)), {status:"held", reason:"invalid_evidence"});
  a.deepEqual(await run(mediaFinal, budget), {status:"held", reason:"history_budget"});
  const malformed = structuredClone(page);
  malformed.submissions[0].payloadFingerprint = "wrong";
  a.deepEqual(await run(mediaFinal, fake(malformed)), {status:"held", reason:"invalid_evidence"});
  const runningMedia = structuredClone(page);
  runningMedia.items[1].body.state = "running";
  delete runningMedia.items[1].body.outcome;
  a.deepEqual(await run(mediaFinal, fake(runningMedia)), {status:"pending"});
  runningMedia.submissions = [];
  a.deepEqual(await run(mediaFinal, fake(runningMedia)), {status:"pending"});
  await a.rejects(run(mediaFinal, rpcFailure), /runtime RPC unavailable/);
  const badSchema = structuredClone(page);
  badSchema.sessionId = "wrong";
  await a.rejects(run(mediaFinal, fake(badSchema)), /unknown history schema/);
  for (const mutate of [
    p => p.fence++,
    p => p.submissions[0].payloadFingerprint = "other",
    p => p.submissions[0].queuedMessageId = "different",
    p => p.submissions[0].handoverRecorded = false,
    p => p.items[2].turnScope.turnItemId = "different",
    p => p.items[2].body.blocks[0].truncated = true,
    p => p.items.push(p.items[2]),
    p => p.hasOlder = true
  ]) {
    const changed = structuredClone(page);
    mutate(changed);
    a.equal((await run(op, fake(changed))).status, "held");
  }
})().catch(err => { console.error(err); process.exitCode = 1; });`
	cmd := exec.Command(electron, "-e", script, helperPath)
	cmd.Env = []string{"ELECTRON_RUN_AS_NODE=1"}
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("bundled executable proof fixtures: %v\n%s", err, output)
	}
}
