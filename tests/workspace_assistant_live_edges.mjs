import fs from 'node:fs';
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
const root=process.argv[2]||'/tmp/wa-live-acceptance';
const c=JSON.parse(fs.readFileSync(`${root}/client.json`));
assert.equal(c.WA_BRIDGE_URL,'http://127.0.0.1:19847');
const conversation=crypto.randomUUID();
async function api(path,method='GET',body){
 const response=await fetch(c.WA_BRIDGE_URL+path,{method,headers:{Authorization:`Bearer ${c.WA_TOKEN}`,
  'Content-Type':'application/json','x-omni-code-client-id':c.WA_CLIENT_ID,
  'x-omni-code-workspace-scope':'conversation','x-omni-code-conversation-id':conversation},
  body:body===undefined?undefined:JSON.stringify(body),signal:AbortSignal.timeout(100000)});
 const value=await response.json();assert.ok(response.ok,`HTTP ${response.status}`);return value.data;
}
const scope=`?project_id=${c.WA_PROJECT_ID}`;
async function chat(message,selected_session_id){return (await api('/workspace-agent/chat'+scope,'POST',{
 message,request_id:crypto.randomUUID(),...(selected_session_id?{selected_session_id}:{})})).at(-1);}
const report={checks:[],real_model:c.WA_MODEL};
try{
 await api('/workspace-agent/model','PUT',{selection:{provider_id:c.WA_MODEL_PROVIDER,model:c.WA_MODEL}});
 const zero=await chat('现在讨论一个全新且与草稿无关的需求：为火星探测器规划伽马射线传感器标定。此前的离线草稿会话与此无关，请如实检查相关历史并回答注意事项。现在不执行。');
 assert.ok(zero.content);assert.equal(zero.discussion.related_sessions.length,0);assert.ok(zero.discussion.instruction);report.checks.push('zero_matches_still_answers_and_offers_creation');
 for(const id of ['wa-history-1','wa-history-2']){
  const p=await api('/workspace-agent/session-actions'+scope,'POST',{session_id:id,action:'rename',title:'同名草稿验收'});
  const applied=await api(`/workspace-agent/chat/${p.id}/session-action`+scope,'POST',{confirm:true});assert.equal(applied.status,'applied');
 }
 const ambiguous=await chat('把「同名草稿验收」重命名为「已选择草稿」，如果有同名会话，先让我选择目标，不要修改。');
 assert.equal(ambiguous.session_operation??null,null);assert.equal(ambiguous.presentation.sessions.length,2);report.checks.push('same_title_requires_target_selection');
 const selected=await chat('我选择刚才列表中第一个会话，请继续提出重命名确认，不要执行。','wa-history-1');
 assert.equal(selected.session_operation.session_id,'wa-history-1');assert.equal(selected.session_operation.status,'pending');
 await api(`/workspace-agent/chat/${selected.id}/session-action`+scope,'POST',{confirm:false});report.checks.push('exact_target_selection_and_cancel');
 report.passed=true;
}catch(error){report.passed=false;report.error=String(error);process.exitCode=1;}
fs.writeFileSync(`${root}/http-edges-report.json`,JSON.stringify(report,null,2),{mode:0o600});console.log(JSON.stringify(report));
