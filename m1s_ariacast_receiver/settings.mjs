import { createServer } from 'node:http';
import { randomUUID } from 'node:crypto';
import { readFileSync, writeFileSync, renameSync } from 'node:fs';
import { isSwitchId } from './membership.mjs';

const page = readFileSync(new URL('./settings.html',import.meta.url));
export const validEntity=id=>typeof id==='string' && /^media_player\.[a-z0-9_]{1,242}$/.test(id);
const valid = r => r && typeof r.id==='string' && /^(group|hub:[a-zA-Z0-9_-]{1,128})$/.test(r.id) &&
  typeof r.active==='boolean' && typeof r.name==='string' && r.name.length<=48 &&
  !/[\x00-\x1f\x7f]/.test(r.name) &&
  (r.groupSwitch===undefined || r.id!=='group' && (r.groupSwitch===''||isSwitchId(r.groupSwitch))) &&
  (r.playerEntity===undefined || r.id!=='group' && (r.playerEntity===''||validEntity(r.playerEntity)));

// Separate Home Assistant ingress listener. Never expose the editor on the
// audio port or trust a forwarded address supplied by a LAN client.
export function createSettings({path,bind='172.30.32.1',peer='172.30.32.2',port=12890},
  {catalog,busy,invalidate}) {
  let revision=randomUUID(), rules=new Map();
  try {
    const saved=JSON.parse(readFileSync(path,'utf8'));
    if (!Array.isArray(saved) || !saved.every(valid) ||
        new Set(saved.map(r=>r.id)).size!==saved.length) throw Error('Invalid M1S settings');
    rules=new Map(saved.map(r=>[r.id,r]));
  } catch (error) {
    if(error.code!=='ENOENT')throw error;
  }
  const active=id=>rules.get(id)?.active!==false;
  const title=(id,defaultName)=>rules.get(id)?.name || defaultName;
  const groupSwitch=entry=>rules.get('hub:'+entry)?.groupSwitch||'';
  const playerEntity=entry=>rules.get('hub:'+entry)?.playerEntity||'';
  // null means the group cannot run. An array names only the selected
  // switches that a group cast must temporarily release.
  function groupExclusions(state) {
    if (!active('group')) return null;
    if (![...rules.values()].some(r=>!r.active)) return [];
    const a=state.attributes??{};
    const members=Object.entries(a.member_diagnostics_by_entry_id??{});
    const excluded=[];
    if (!Array.isArray(a.selected_hubs)||new Set(a.selected_hubs).size!==a.selected_hubs.length)return null;
    for(const label of a.selected_hubs){
      const match=members.filter(([,m])=>m?.name && m.host && m.name+'@'+m.host===label);
      if(match.length!==1)return null;
      const entry=match[0][0];
      if(!active('hub:'+entry))excluded.push({entry,label});
    }
    return excluded.length===a.selected_hubs.length?null:excluded;
  }
  const server=createServer(async (req,res)=>{
    const reply=(code,data)=>{
      res.writeHead(code,{'Content-Type':'application/json; charset=utf-8'});
      res.end(JSON.stringify(data));
    };
    res.setHeader('Cache-Control','no-store');
    res.setHeader('X-Content-Type-Options','nosniff');
    res.setHeader('Referrer-Policy','no-referrer');
    if(req.socket.remoteAddress!==peer)return reply(403,{error:'ingress'});
    const route=req.url.split('?')[0];
    if(req.method==='GET' && route==='/'){
      res.writeHead(200,{'Content-Type':'text/html; charset=utf-8',
        'Content-Security-Policy':"default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; frame-ancestors 'self'; base-uri 'none'; form-action 'none'"});
      return res.end(page);
    }
    if(route!=='/settings')return reply(404,{error:'missing'});
    try {
      if(req.method==='GET'){
        const rows=(await catalog()).map(row=>({...row,active:active(row.id),name:title(row.id,''),
          playerEntity:row.id==='group'?undefined:rules.get(row.id)?.playerEntity||'',
          groupSwitch:row.id==='group'?undefined:rules.get(row.id)?.groupSwitch||''}));
        return reply(200,{revision,rows,busy:busy()});
      }
      if(req.method!=='POST' || req.headers['content-type']!=='application/json' ||
         req.headers['x-m1s-revision']!==revision)return reply(409,{error:'reload'});
      const parts=[];let size=0;
      for await(const part of req){
        if((size+=part.length)>65536)return reply(413,{error:'size'});
        parts.push(part);
      }
      let updates;
      try {updates=JSON.parse(Buffer.concat(parts).toString('utf8'));} catch {return reply(400,{error:'invalid'});}
      if(!Array.isArray(updates)||!updates.length||!updates.every(valid)||
          new Set(updates.map(r=>r.id)).size!==updates.length)return reply(400,{error:'invalid'});
      const rows=new Map((await catalog()).map(row=>[row.id,row]));
      if(req.headers['x-m1s-revision']!==revision||updates.some(r=>!rows.has(r.id)))return reply(409,{error:'reload'});
      if(busy())return reply(409,{error:'busy'});
      const next=new Map(rules);
      for(const {id,name,active,groupSwitch,playerEntity} of updates){
        const row=rows.get(id);
        const previous=rules.get(id)?.groupSwitch||'';
        const chosen=groupSwitch??previous;
        const oldPlayer=rules.get(id)?.playerEntity||'';
        const player=playerEntity??oldPlayer;
        if(row.returnPending&&(player!==oldPlayer||chosen!==previous))return reply(409,{error:'pending',id});
        if(player!==oldPlayer && player && !row.players.some(p=>p.id===player&&p.available))
          return reply(400,{error:'player',id});
        if(chosen!==previous && chosen){
          if(!row.players.some(p=>p.id===(player||row.autoPlayer)&&p.available))
            return reply(400,{error:'player',id});
          if(!row.switches.some(s=>s.id===chosen&&s.available))return reply(400,{error:'switch',id});
        }
        if(active&&!name.trim()&&!chosen&&!player)next.delete(id);
        else next.set(id,{id,name:name.trim(),active,...(chosen?{groupSwitch:chosen}:{}),
          ...(player?{playerEntity:player}:{})});
      }
      writeFileSync(path+'.new',JSON.stringify([...next.values()]),{mode:0o600});
      renameSync(path+'.new',path);
      rules=next;
      revision=randomUUID();
      invalidate();
      return reply(200,{revision});
    } catch {return reply(503,{error:'unavailable'});}
  });
  return {active,title,groupExclusions,groupSwitch,playerEntity,
    listen:()=>new Promise((resolve,reject)=>{
      server.once('error',reject);
      server.listen(port,bind,()=>resolve(server.address().port));
    }),
    close:()=>{server.closeAllConnections();server.close();}};
}
