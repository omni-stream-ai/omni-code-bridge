// Opt-in acceptance against live_acceptance.rs. Never use a production origin.
import fs from 'node:fs';
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
const directory=process.argv[2]||'/tmp/wa-live-acceptance';
const config=JSON.parse(fs.readFileSync(`${directory}/client.json`));
assert.equal(config.WA_BRIDGE_URL,'http://127.0.0.1:19847');
const conversation=crypto.randomUUID();
async function call(path,method='GET',body){
 const response=await fetch(config.WA_BRIDGE_URL+path,{method,headers:{
  Authorization:`Bearer ${config.WA_TOKEN}`,'Content-Type':'application/json',
  'x-omni-code-client-id':config.WA_CLIENT_ID,'x-omni-code-workspace-scope':'conversation',
  'x-omni-code-conversation-id':conversation,
 },body:body===undefined?undefined:JSON.stringify(body),signal:AbortSignal.timeout(100000)});
 const value=await response.json();assert.equal(response.ok,true,`HTTP ${response.status}: ${JSON.stringify(value)}`);return value.data;
}
const scope=`?project_id=${encodeURIComponent(config.WA_PROJECT_ID)}`;
await call('/workspace-agent/model','PUT',{selection:{provider_id:config.WA_MODEL_PROVIDER,model:config.WA_MODEL}});
const key='external/mcp/default/acceptance_echo/%2Fenabled';
async function catalog(){const data=await call('/v2/mcp/config?profile_id=default');return [{key,label:'MCP acceptance_echo · 启用',value:data.servers.acceptance_echo.enabled??true,editable:true,default_value:true,scope:'当前 Bridge · MCP 配置 default'}];}
async function chat(message){const data=await call('/workspace-agent/chat'+scope,'POST',{message,request_id:crypto.randomUUID(),client_settings:await catalog()});const answer=data.at(-1);assert.equal(answer.role,'assistant');return answer;}
const report={real_model:config.WA_MODEL,checks:[]};
try{
 const answer=await chat('本项目的新需求是：只回复「收到离线草稿验收」，不要读写文件或执行命令。请先回答离线草稿恢复的注意事项，列出本项目全部相关历史会话，保留该需求草稿。现在只讨论，不执行。');
 assert.ok(answer.content.length>0);assert.equal(answer.discussion.project_id,config.WA_PROJECT_ID);
 assert.ok(answer.discussion.related_sessions.length>0);assert.ok(answer.discussion.instruction.includes('不要')||answer.discussion.instruction.includes('不'));
 report.requirement_message_id=answer.id;report.related_sessions=answer.discussion.related_sessions.length;report.checks.push('real_model_history_and_requirement');
 const queried=await chat('请查询当前 Bridge 版本，以及 MCP 服务 acceptance_echo 是否启用，只查看不修改。');
 assert.ok(queried.presentation.settings.some(item=>item.key===key));assert.ok(queried.presentation.settings.some(item=>item.key==='bridge/version'));
 report.checks.push('real_model_mcp_and_version_query');
 const proposed=await chat('把它关闭，其他不变，先预览等我确认。');
 assert.equal(proposed.managed_settings.changes.length,1);assert.equal(proposed.managed_settings.changes[0].key,key);assert.equal(proposed.managed_settings.changes[0].value,false);
 assert.equal((await catalog())[0].value,true);report.checks.push('contextual_followup_does_not_write');
 const cancelled=await call(`/workspace-agent/chat/${proposed.id}/settings`+scope,'POST',{confirm:false});assert.equal(cancelled.cancelled,true);assert.equal((await catalog())[0].value,true);report.checks.push('cancel_preserves_actual_mcp_config');
 const next=await chat('请重新生成关闭刚才这个服务的待确认方案，其他不变。');
 const operation=crypto.randomUUID();
 const reserved=await call(`/workspace-agent/chat/${next.id}/settings`+scope,'POST',{confirm:true,prepare:true,execution_id:operation,client_settings:await catalog()});assert.equal(reserved.execution_id,operation);
 const current=await call('/v2/mcp/config?profile_id=default');
 await call('/v2/mcp/servers/acceptance_echo?profile_id=default','PUT',{config:{...current.servers.acceptance_echo,enabled:false},expected_revision:current.revision});
 const applied=await call(`/workspace-agent/chat/${next.id}/settings`+scope,'POST',{confirm:true,execution_id:operation,local_results:{[key]:'applied'},client_settings:await catalog()});
 assert.equal(applied.changes[0].status,'applied');assert.equal((await catalog())[0].value,false);report.checks.push('confirmed_mcp_write_and_requery');
 for(const action of ['rename','archive','restore']){
  const proposal=await call('/workspace-agent/session-actions'+scope,'POST',{session_id:'wa-history-0',action,...(action==='rename'?{title:'离线草稿恢复方案 0 · 已核对'}:{})});
  const result=await call(`/workspace-agent/chat/${proposal.id}/session-action`+scope,'POST',{confirm:true});assert.equal(result.status,'applied');report.checks.push(`confirmed_session_${action}`);
 }
 report.passed=true;
}catch(error){report.passed=false;report.error=String(error);process.exitCode=1;}
fs.writeFileSync(`${directory}/http-report.json`,JSON.stringify(report,null,2),{mode:0o600});
console.log(JSON.stringify(report));
