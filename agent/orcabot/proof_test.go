//go:build darwin

package orcabot

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func writeProofTestHelper(t *testing.T) string {
	t.Helper()
	if _, err := os.Stat(electron); os.IsNotExist(err) {
		t.Skip("packaged Orca runtime is unavailable for helper proof fixtures")
	}
	helperPath := filepath.Join(t.TempDir(), "helper.cjs")
	if err := os.WriteFile(helperPath, []byte(helper), 0600); err != nil {
		t.Fatal(err)
	}
	return helperPath
}

const runtimeProofFixture = `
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
const fake = (p, turn="own", requestId=id) => ({call:async (method) => ({ok:true, result:{
  "bots.chats":{chats:[{id:"chat", home:true, closed:false}]},
  "agent.wait":{requestId, orcaSessionId:"chat", status:"done", turn, outcome:"success"},
  "agentSession.history":{ok:true, page:p}
}[method]})});
`

const multiAssistantTurn = `
function multiAssistantPage() {
  const evidence = structuredClone(page);
  const final = evidence.items.pop();
  const assistant = (itemId, sequence, text) => ({...final, itemId, sequence,
    body:{kind:"message", role:"assistant", blocks:[{type:"text", text}]}});
  const tool = (itemId, sequence) => ({...final, itemId, sequence,
    body:{kind:"tool-call", name:"read_context", state:"completed"}});
  final.sequence = 9;
  final.body.blocks[0].text = "terminal answer";
  evidence.items.push(assistant("commentary-1", 3, "first commentary"), tool("read-1", 4),
    assistant("commentary-2", 5, "second commentary"), tool("read-2", 6), final);
  evidence.liveCursor.sequence = 9;
  return evidence;
}
`

func TestRuntimeProofDeliversTerminalParentSegment(t *testing.T) {
	const script = runtimeProofFixture + multiAssistantTurn + `
(async () => {
  for (const structured of [false, true]) {
    const request = {...op, structured};
    const evidence = multiAssistantPage();
    const final = evidence.items.at(-1);
    const commentary = evidence.items.find(i => i.itemId === "commentary-2");
    Object.assign(evidence.items.find(i => i.itemId === "read-1").body,
      {state:"failed", endedAs:"interrupted"});
    final.sequenceIndex = 1;
    commentary.sequence = final.sequence;
    // The ordered position decides the result, including rows with the same sequence.
    evidence.items.reverse();
    evidence.items.push(
      {...final, itemId:"prior-question", sequence:7, body:{kind:"question",
        resolution:{state:"resolved", selectedOptionId:"yes", resolvedBy:"user", resolvedAt:7}}},
      {...final, itemId:"prior-approval", sequence:8, body:{kind:"approval",
        resolution:{state:"cancelled", selectedOptionId:null, resolvedBy:"user", resolvedAt:8}}},
      {...final, itemId:"foreign", sequence:10, turnScope:{kind:"turn", turnItemId:"foreign"}},
      {...final, itemId:"child", sequence:11, agentId:"child", producerKind:"agent"},
      {...final, itemId:"background", sequence:12, producerKind:"background",
        body:{kind:"tool-call", name:"background", state:"running"}}
    );
    evidence.liveCursor.sequence = 12;
    const result = await run(request, fake(evidence));
    a.equal(result.status, "proved", JSON.stringify(result));
    a.equal(result.text, "terminal answer");
    a.equal(result.proof.final, "final");

    const heldCases = [
      ["ambiguous position", (p, last) => p.items.push({...last, itemId:"same position"})],
      ["invalid position", (_, last) => { last.sequenceIndex = -1; }],
      ["uncertain turn scope", (_, last) => { last.turnScope.kind = "unknown"; }],
      ["empty terminal", (_, last) => { last.body.blocks = []; }],
      ["whitespace terminal", (_, last) => { last.body.blocks[0].text = " "; }],
      ["unsupported terminal", (_, last) => { last.body.blocks = [{type:"tool-call"}]; }],
      ["shortened terminal", (_, last) => { last.shortened = true; }],
      ["truncated terminal block", (_, last) => { last.body.blocks[0].truncated = true; }],
      ["later foreground tool", p => {
        p.items.find(i => i.itemId === "read-2").sequence = 10;
        p.liveCursor.sequence = 10;
      }],
      ["running foreground tool", p => { p.items.find(i => i.itemId === "read-2").body.state = "running"; }],
      ["unverifiable tool", p => {
        Object.assign(p.items.find(i => i.itemId === "read-2").body, {state:"failed", endedAs:"unverifiable"});
      }],
      ["unknown tool state", p => { p.items.find(i => i.itemId === "read-2").body.state = "unknown"; }],
      ["pending question", p => {
        p.items.find(i => i.itemId === "read-2").body = {kind:"question", resolution:{state:"pending"}};
      }],
      ["unknown approval resolution", p => {
        p.items.find(i => i.itemId === "read-2").body = {kind:"approval", resolution:{state:"unknown"}};
      }],
      ["resolved question at terminal position", (p, last) => {
        p.items.push({...last, itemId:"late-question", body:{kind:"question",
          resolution:{state:"resolved", selectedOptionId:"yes", resolvedBy:"user", resolvedAt:10}}});
      }],
      ["cancelled approval after terminal position", (p, last) => {
        p.items.push({...last, itemId:"late-approval", sequenceIndex:1, body:{kind:"approval",
          resolution:{state:"cancelled", selectedOptionId:null, resolvedBy:"user", resolvedAt:10}}});
      }]
    ];
    for (const [name, mutate] of heldCases) {
      const held = multiAssistantPage();
      mutate(held, held.items.at(-1));
      a.deepEqual(await run(request, fake(held)), {status:"held", reason:"invalid_evidence"}, name);
    }
  }
})().catch(err => { console.error(err); process.exitCode = 1; });`
	cmd := exec.Command(electron, "-e", script, writeProofTestHelper(t))
	cmd.Env = []string{"ELECTRON_RUN_AS_NODE=1"}
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("terminal parent segment proof: %v\n%s", err, output)
	}
}

func TestRuntimeProofRejectsAmbiguousEvidence(t *testing.T) {
	const script = runtimeProofFixture + `
(async () => {
  a.equal((await run(op, fake(page))).text, "bound");
  const fs = require("node:fs"), os = require("node:os");
  const dir = fs.realpathSync(fs.mkdtempSync(os.tmpdir() + "/cc-orca-export-"));
  const leaf = "cc-output-" + id + ".txt", name = dir + "/" + leaf;
  try {
    const evidence = structuredClone(page);
    const extra = { ...evidence.items[2], sequence:4, sequenceIndex:1, itemId:"write",
      body:{kind:"tool-call", name:"write_file", state:"completed", input:{file_path:name,content:"export bytes"}} };
    evidence.items[2].sequence = 4;
    evidence.items[2].sequenceIndex = 2;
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
    const exported = await run(final,fakeExport);
    a.equal(exported.status, "proved", "same-sequence export must precede final by index");
    a.equal(exported.file,bytes);
    for (const index of [2, 3]) {
      extra.sequenceIndex = index;
      a.deepEqual(await run(final,fakeExport), {status:"held", reason:"invalid_evidence"});
    }
    extra.sequenceIndex = 1;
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
  let pages = 0;
  budget.call = (method, params) => {
    if (method !== "agentSession.history") return rpc(method);
    pages++;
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
  pages = 0;
  a.equal((await run(op, budget)).reason, "history_budget");
  a.equal(pages, 24);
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
	cmd := exec.Command(electron, "-e", script, writeProofTestHelper(t))
	cmd.Env = []string{"ELECTRON_RUN_AS_NODE=1"}
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("bundled executable proof fixtures: %v\n%s", err, output)
	}
}

func TestRuntimeProofRanksShareableCandidatesWithReadOnlyHome(t *testing.T) {
	const script = runtimeProofFixture + `
(async () => {
  page.items[0].body.blocks[0].text = "Home-only Q7, 北区, PRIVATE_HOME_CANARY";
  const calls = [];
  const op = {action:"rank_home", Chat:"chat", candidates:["general schedule", "北区 rollout", "Q7 milestone"]};
  const result = await run(op, {call:async (method, params) => {
    calls.push(method);
    if (method === "agentSession.history") {
      a.deepEqual(params, {sessionId:"chat", direction:"tail", limit:24});
      return {ok:true, result:{ok:true,page}};
    }
    a.equal(method, "bots.chats");
    return {ok:true, result:{chats:[{id:"chat", home:true, homeOf:"owner", closed:false}]}};
  }});
  a.deepEqual(calls, ["bots.chats", "agentSession.history"]);
  a.deepEqual(result,{status:"ranked",order:[1,2,0]});
  a.ok(!JSON.stringify(result).includes("PRIVATE_HOME_CANARY"));
  await a.rejects(run({...op, Chat:"other"}, fake(page)));
})().catch(error => { console.error(error); process.exitCode=1; });
`
	cmd := exec.Command(electron, "-e", script, writeProofTestHelper(t))
	cmd.Env = append(os.Environ(), "ELECTRON_RUN_AS_NODE=1")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("rank fixture: %v\n%s", err, out)
	}
}

func TestRuntimeProofSharedChat(t *testing.T) {
	const script = runtimeProofFixture + `
(async () => {
  const request = {...op, Chat:"home", sharedChat:"chat"};
  const home = {id:"home", home:true, closed:false};
  const side = {id:"chat", home:false, closed:false};
  const send = await run({...request, action:"send", text:"长".repeat(3200)}, {
    ensureOrchestrationContractCompatible: async () => ({capabilities:[
      require("/Applications/Orca.app/Contents/Resources/app.asar.unpacked/out/shared/orchestration/orchestration-runtime-capabilities.js").ORCHESTRATION_REPLAY_ONLY_RETRY_RUNTIME_CAPABILITY
    ]}),
    call: async (method, params, options) => {
      if (method === "bots.chats") return {ok:true, result:{chats:[home,side]}};
      a.equal(method,"agent.send");
      a.deepEqual(params,{id:"orca_session_id:chat",text:"长".repeat(3200)});
      a.equal(options.orchestrationRequestId,id);
      return {ok:true,result:{status:"accepted",receipt:op.admission}};
    }
  });
  a.equal(send.admission.orcaSessionId,"chat");
  const waited = await run({...request, action:"shared_wait"}, {
    call: async (method, params) => {
      if (method === "bots.chats") return {ok:true, result:{chats:[home,side]}};
      a.equal(method,"agent.wait");
      a.equal(params.requestId,id);
      return {ok:true,result:{requestId:id,orcaSessionId:"chat",status:"done",turn:"own",outcome:"success"}};
    }
  });
  a.equal(waited.status,"settled");
  for (const [roster, proved] of [
    [[home, side], true],
    [[home], false],
    [[home, {...side, home:true}], false],
    [[home, {...side, closed:true}], false],
    [[home, {...side, homeOf:"other"}], false],
    [[home, side, side], false],
  ]) {
    const downstream = fake(page);
    const calls = [];
    const client = {call: async (method, params) => {
      calls.push(method);
      if (method === "bots.chats") return {ok:true,result:{chats:roster}};
      if (method === "agentSession.history") a.equal(params.sessionId, "chat");
      return downstream.call(method);
    }};
    if (proved) a.equal((await run(request, client)).text, "bound");
    else {
      await a.rejects(run(request, client));
      a.deepEqual(calls, ["bots.chats"]);
    }
  }
})().catch(err => {console.error(err);process.exitCode=1});
`
	command := exec.Command(electron, "-e", script, writeProofTestHelper(t))
	command.Env = []string{"ELECTRON_RUN_AS_NODE=1"}
	if out, err := command.CombinedOutput(); err != nil {
		t.Fatalf("shared chat proof: %v: %s", err, out)
	}
}

func TestSharedWaitUnprovenHoldsDeliveryAndExecution(t *testing.T) {
	const script = runtimeProofFixture + `
const {runHelperOperation} = require(process.argv[1]);
(async () => {
  const request = {...op, Chat:"home", sharedChat:"chat"};
  const send = {...request, action:"send", text:"exact original"};
  const withoutTransport = await runHelperOperation(send, {
    call: async () => { throw Error("fixture preflight failed"); }
  });
  a.deepEqual(withoutTransport,{status:"held",reason:"send_not_started"});
  await a.rejects(runHelperOperation(send,{
    ensureOrchestrationContractCompatible: async () => ({capabilities:[
      require("/Applications/Orca.app/Contents/Resources/app.asar.unpacked/out/shared/orchestration/orchestration-runtime-capabilities.js").ORCHESTRATION_REPLAY_ONLY_RETRY_RUNTIME_CAPABILITY
    ]}),
    call: async (method) => {
      if (method==="bots.chats") return {ok:true,result:{chats:[
        {id:"home",home:true,closed:false},{id:"chat",home:false,closed:false}
      ]}};
      a.equal(method,"agent.send");
      throw Error("send may have reached host");
    }
  }));
  for (const [wait, expected] of [
    [{status:"fenced",reason:"context_replaced"}, "blocked"],
    [{status:"done",turn:"own",outcome:"success",orcaSessionId:"wrong-chat"}, "blocked"],
    [{status:"timed_out",stage:"turn_running"}, "pending"],
    [{status:"refused",reason:"send_refused",orcaSessionId:undefined}, "settled"],
    [{status:"refused",reason:"rejected_before_turn"}, "settled"],
    [{status:"done",turn:"own",outcome:"cancellation"}, "settled"],
    ...["session_replaced","edited","removed","superseded","admission_mismatch","receipt_unavailable"]
      .map(reason => [{status:"unproven",reason}, "blocked"]),
  ]) {
    for (const action of ["final","shared_wait"]) {
      const calls = [];
      const result = await run({...request,action}, {call:async (method) => {
        calls.push(method);
        return {ok:true,result:method==="bots.chats"
          ? {chats:[{id:"home",home:true,closed:false},{id:"chat",home:false,closed:false}]}
          : {requestId:id,orcaSessionId:"chat",...wait}};
      }});
      a.equal(result.status,expected==="settled" && action==="final" ? "held" : expected);
      a.deepEqual(calls,["bots.chats","agent.wait"]);
    }
  }
})().catch(err => {console.error(err);process.exitCode=1});
`
	command := exec.Command(electron, "-e", script, writeProofTestHelper(t))
	command.Env = []string{"ELECTRON_RUN_AS_NODE=1"}
	if out, err := command.CombinedOutput(); err != nil {
		t.Fatalf("shared ambiguous wait: %v: %s", err, out)
	}
}
