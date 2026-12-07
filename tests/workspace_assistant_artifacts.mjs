// Local authenticated evidence sink; survives Flutter's test-app uninstall.
import fs from 'node:fs';
import http from 'node:http';
import path from 'node:path';
const root=process.argv[2]||'/tmp/wa-live-acceptance-v2';
const c=JSON.parse(fs.readFileSync(path.join(root,'client.json')));
const destination='/data/code/code/.cache/workspace-agent-live/native';
fs.mkdirSync(destination,{recursive:true});
const allowed=new Set(['wa-native-empty.png','wa-native-draft.png','wa-native-discussion.png','wa-native-settings-applied.png','wa-native-report.json']);
http.createServer(async(req,res)=>{
 if(req.method!=='POST'||req.headers.authorization!==`Bearer ${c.WA_TOKEN}`){res.writeHead(403).end();return;}
 const name=req.url.slice(1);if(!allowed.has(name)){res.writeHead(404).end();return;}
 try{const parts=[];let size=0;for await(const part of req){size+=part.length;if(size>8000000)throw Error('too large');parts.push(part);}const data=Buffer.concat(parts);
  if(name.endsWith('.png')){if(!data.subarray(0,8).equals(Buffer.from([137,80,78,71,13,10,26,10])))throw Error('invalid PNG');}
  else{const value=JSON.parse(data);if(!value.passed||!value.captured_at)throw Error('invalid success report');}
  fs.writeFileSync(path.join(destination,name),data);console.log('Saved validated evidence:',name);res.writeHead(201).end();
 }catch{res.writeHead(400).end();}
}).listen(19848,'127.0.0.1',()=>console.log('Acceptance evidence sink ready on port 19848'));
