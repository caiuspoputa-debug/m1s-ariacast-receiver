import {createReceiver} from './receiver.mjs';
import {WebSocket} from 'ws';
import {get} from 'node:http';
import {once} from 'node:events';
import {randomUUID} from 'node:crypto';
import {setTimeout as delay} from 'node:timers/promises';
import assert from 'node:assert/strict';

const group='media_player.m1s_media_group';
const ids=['media_player.a','media_player.b','media_player.c'];
const [a,b]=ids;
const device=randomUUID();
const headers={'X-M1S-Device':device};
const opts={target_entity:group,receiver_name:'Local transfer test',stream_host:'127.0.0.1',
  sender_ip:'',allow_lan_safe_start:true,max_start_volume:.03,max_control_volume:1,tcpPort:0,udpPort:0};
const label=m=>m.name+'@'+m.host;
async function test(name,run,overrides={}){
  const logs=[],calls=[],sockets=[],requests=[],timers=[],states={},entries={},members={},hooks={};
  for(const [i,id] of ids.entries()){
    const entry='entry'+i;
    entries[id]=entry;
    members[entry]={name:'Player '+i,host:'192.0.2.'+(i+1),state:i<2?'excluded':'idle',ready_for_fanout:false};
    states[id]={entity_id:id,state:'idle',attributes:{single_request_policy:'latest_request_wins',
      volume_apply_mode:'hub_alsa_softvol',play_intent_generation:28,volume_level:.02,resume_after_reconnect:false}};
  }
  const ga={transport:'clocked_shared_pcm_timeline',volume_level:.02,media_intent_generation:24,
    selected_hubs:[label(members.entry2)],active_hubs:[],ready_hubs:[],source_rebuffering:false,
    resume_after_restart:false,priority_sound_hubs:[],individual_hubs:[],waiting_for_sync:[],
    offline_hubs:[],member_diagnostics_by_entry_id:members};
  states[group]={entity_id:group,state:'idle',attributes:ga};
  const mark=(id,state)=>{
    const m=members[entries[id]];m.state=state;
    for(const [key,flag] of [['individual_hubs','playing_individual'],['priority_sound_hubs','playing_sound'],['offline_hubs','offline']])
      ga[key]=Object.values(members).filter(x=>x.state===flag).map(label);
  };
  const receiver=createReceiver({...opts,...overrides},{log:l=>logs.push(l),api:async(path,body)=>{
    if(path==='/template')return entries;
    if(path.startsWith('/states/'))return structuredClone(states[path.slice(8)]);
    const id=body.entity_id,action=path.split('/').pop();
    calls.push([action,id]);
    const p=states[id];
    if(action==='play_media'){
      p.state='playing';
      p.attributes.media_content_id=body.media_content_id;
      if(id===group){ga.media_intent_generation++;ga.resume_after_restart=true;}
      else {
        p.attributes.play_intent_generation++;p.attributes.resume_after_reconnect=true;
        mark(id,hooks.marker??'excluded');
      }
      if(!hooks.noReader){
        const req=get(body.media_content_id,{headers:{'User-Agent':'Lavf/60'}},r=>{r.on('error',()=>{});r.resume();});
        req.on('error',()=>{}); requests.push(req);
      }
      hooks.onPlay?.(id);
    }else if(action==='media_stop'){
      const stop=()=>{
        p.state='idle';
        if(id===group){ga.media_intent_generation++;ga.resume_after_restart=false;}
        else {p.attributes.play_intent_generation++;p.attributes.resume_after_reconnect=false;}
      };
      if(hooks.stopLag)timers.push(setTimeout(stop,hooks.stopLag));
      else stop();
    }else if(action==='volume_set')p.attributes.volume_level=body.volume_level;
    else assert.fail('Unexpected service: '+action);
    return [];
  }});
  const {tcp}=await receiver.listen(),base='http://127.0.0.1:'+tcp;
  const check=async (id,phone=device)=>(await (await fetch(base+'/availability?target='+id,
    {headers:{'X-M1S-Device':phone}})).json()).status;
  const start=async (id,expectActive=true)=>{
    assert.equal(await check(id),'available',logs.join('\n'));
    const ws=new WebSocket('ws://127.0.0.1:'+tcp+'/audio',{headers:{...headers,'X-M1S-Target':id}});
    sockets.push(ws);
    const [hello]=await once(ws,'message'),key=JSON.parse(hello).session_token;
    const control=async body=>(await (await fetch(base+'/session',{headers:{...headers,'X-M1S-Session':key},
      method:body?'POST':'GET',body:body?JSON.stringify(body):undefined})).json()).status;
    const send=()=>{if(ws.readyState===1)ws.send(Buffer.alloc(3840));};
    const timer=setInterval(send,20);ws.once('close',()=>clearInterval(timer));send();
    if(expectActive){
      for(let n=0;n<75;n++){
        if(await control()==='active')return {control,ws};
        await delay(20);
      }
      assert.fail('No confirmation: '+logs.join('\n'));
    }
    return {control,ws};
  };
  try{await run({check,start,states,calls,logs,ga,mark,hooks});console.log('PASS '+name);}
  finally{
    for(const w of sockets)w.terminate();
    for(const r of requests)r.destroy();
    for(const t of timers)clearTimeout(t);
    await receiver.close();
  }
}
await test('A -> B -> A -> B immediately with excluded diagnostics, exact stream and FFmpeg',async t=>{
  for(const id of [a,b,a,b]){
    const c=await t.start(id);
    assert.equal(await c.control({volume:.0214}),'active');
    assert.equal(await c.control({action:'stop'}),'stopped');
  }
  assert.equal(t.logs.filter(l=>l.includes('HA FFmpeg attached')).length,4);
  assert.deepEqual(t.calls,[a,b,a,b].flatMap(id=>[['play_media',id],['volume_set',id],['media_stop',id]]));
},{allow_lan_safe_start:false});
await test('stale excluded markers allow immediate individual switches and group only after both are idle',async t=>{
  t.hooks.marker='playing_individual';
  for(const id of [a,b,a]){
    const c=await t.start(id);
    assert.equal(await c.control({action:'stop'}),'stopped');
  }
  assert.equal(t.ga.individual_hubs.length,2);
  const c=await t.start(group);
  assert.equal(await c.control({action:'stop'}),'stopped');
  assert.equal(t.ga.individual_hubs.length,2);
  assert.equal(t.calls.length,8);
});
await test('wait for a delayed stop on the exact returning destination without retrying play',async t=>{
  t.hooks.stopLag=270;
  const c=await t.start(a);
  assert.equal(await c.control({action:'stop'}),'stopped');
  assert.equal(await t.check(a,randomUUID()),'target_busy');
  const next=await t.start(a);
  t.hooks.stopLag=0;
  assert.equal(await next.control({action:'stop'}),'stopped');
  assert.deepEqual(t.calls,[['play_media',a],['media_stop',a],['play_media',a],['media_stop',a]]);
});
await test('A -> B -> A while the first Stop still propagates, no waiting on unrelated B',async t=>{
  const first=await t.start(a);
  t.hooks.stopLag=900;
  assert.equal(await first.control({action:'stop'}),'stopped');
  t.hooks.stopLag=0;
  const second=await t.start(b);
  assert.equal(t.states[a].state,'playing');
  assert.equal(await second.control({action:'stop'}),'stopped');
  const third=await t.start(a);
  assert.equal(await third.control({action:'stop'}),'stopped');
  assert.deepEqual(t.calls,[a,b,a].flatMap(id=>[['play_media',id],['media_stop',id]]));
});
await test('while waiting for A, a new source claims A and remains untouched',async t=>{
  const c=await t.start(a);
  t.hooks.stopLag=1800;
  assert.equal(await c.control({action:'stop'}),'stopped');
  const wait=t.check(a);
  await delay(120);
  t.states[a].attributes.play_intent_generation++;
  t.states[a].attributes.media_content_id='radio://other';
  assert.equal(await wait,'target_busy');
  assert.deepEqual(t.calls,[['play_media',a],['media_stop',a]]);
});
await test('priority, real individual stream and unavailable targets never bypass ownership',async t=>{
  const c=await t.start(a);
  t.mark(a,'playing_sound');
  assert.equal(await c.control({volume:.025}),'session_not_owned');
  assert.equal(await c.control({action:'stop'}),'session_not_owned');
  c.ws.terminate();await delay(200);
  assert.deepEqual(t.calls,[['play_media',a]]);
});
await test('missing FFmpeg connection cannot confirm an excluded member',async t=>{
  t.hooks.noReader=true;
  const c=await t.start(a,false);
  await delay(200);
  assert.equal(await c.control(),'not_ready');
  assert.equal(await c.control({action:'stop'}),'not_ready');
  assert.deepEqual(t.calls,[['play_media',a]]);
});
await test('a foreign source or a new intent blocks stale recovery and controls',async t=>{
  const c=await t.start(a);
  t.states[a].attributes.play_intent_generation++;
  t.states[a].attributes.media_content_id='radio://other';
  assert.equal(await c.control({volume:.025}),'session_not_owned');
  assert.equal(await c.control({action:'stop'}),'session_not_owned');
  assert.deepEqual(t.calls,[['play_media',a]]);
});
await test('group refuses a truly active excluded player and a stale marker with a different source',async t=>{
  t.mark(a,'playing_individual');
  t.states[a].state='playing';
  t.states[a].attributes.resume_after_reconnect=true;
  t.states[a].attributes.media_content_id='radio://other';
  assert.equal(await t.check(group),'target_busy');
  t.states[a].state='idle';t.states[a].attributes.resume_after_reconnect=false;
  assert.equal(await t.check(group),'target_busy');
  assert.equal(t.calls.length,0);
});
