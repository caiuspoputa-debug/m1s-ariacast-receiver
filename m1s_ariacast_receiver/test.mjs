import { createReceiver } from './receiver.mjs';
import { WebSocket } from 'ws';
import { createSocket } from 'node:dgram';
import { once } from 'node:events';
import { spawn } from 'node:child_process';
import assert from 'node:assert/strict';
import { setTimeout as sleep } from 'node:timers/promises';

const options = {target_entity:'media_player.m1s_media_group', receiver_name:'Test',
  stream_host:'127.0.0.1', sender_ip:'127.0.0.1', max_start_volume:0.03, tcpPort:0, udpPort:0};
const free = () => ({state:'idle', attributes:{
  transport:'clocked_shared_pcm_timeline', resume_after_restart:false, source_rebuffering:false,
  active_hubs:[], ready_hubs:[], individual_hubs:[], priority_sound_hubs:[], offline_hubs:[], waiting_for_sync:[],
  selected_hubs:['A'], member_diagnostics_by_entry_id:{a:{state:'idle'}},
  media_intent_generation:4, volume_level:0.02}});
const playing = () => ({state:'playing',attributes:{...free().attributes,
  active_hubs:['A'], ready_hubs:['A'], member_diagnostics_by_entry_id:{a:{state:'playing_group'}},
  resume_after_restart:true, media_content_id:'radio://original', media_title:'Radio'}});
async function scenario(label, run) {
  let state = free(), calls = [], decoder;
  let delayFirst = false;
  const output = [];
  const receiver = createReceiver(options, {api: async (path, body) => {
    if (!body) {
      if (delayFirst) await sleep(250);
      return structuredClone(state);
    }
    calls.push(body);
    if(path.endsWith("/media_stop")){state=free();return [];}
    state = {state:'playing',attributes:{...free().attributes, resume_after_restart:true,
      media_intent_generation:5, media_content_id:body.media_content_id}};
    const metadataProbe=await fetch(body.media_content_id, {
      headers:{'User-Agent':'Python/3.14 aiohttp/3.13','Icy-MetaData':'1'}
    });
    assert.equal(metadataProbe.status,404);
    await metadataProbe.text();
    decoder = spawn('ffmpeg',['-hide_banner','-loglevel','error','-i',body.media_content_id,
      '-ac','1','-ar','32000','-c:a','pcm_s32le','-f','s32le','pipe:1']);
    decoder.stdout.on('data',d => output.push(d));
    decoder.stderr.resume();
    return [];
  }});
  const sockets = [];
  const {tcp, udp} = await receiver.listen();
  async function connect(path, token) {
    const ws = new WebSocket('ws://127.0.0.1:'+tcp+path,
      token ? {headers:{'X-M1S-Takeover':token}} : {});
    sockets.push(ws);
    const [hello] = await once(ws,'message');
    assert.equal(JSON.parse(hello).status,'READY');
    return ws;
  }
  try {
    await run({connect,tcp,udp,calls,output,get decoder(){return decoder;},
      setState:s=>state=s, delay:()=>delayFirst=true});
    console.log('PASS '+label);
  } finally {
    for(const ws of sockets) ws.terminate();
    receiver.close();
    if(decoder?.exitCode===null) decoder.kill();
  }
}
await scenario('read-only preflight rejects busy target without a session', async t=>{
  const query=()=>fetch('http://127.0.0.1:'+t.tcp+'/availability');
  const idle=await query(); assert.equal(idle.status,200);
  assert.equal((await idle.json()).status,'available');
  const busy=free(); busy.state='playing'; t.setState(busy);
  const refused=await query(); assert.equal(refused.status,409);
  assert.equal((await refused.json()).status,'target_busy');
  assert.equal(t.calls.length,0);
  t.setState(free());
  assert.equal((await query()).status,200);
});
async function offer(t) {
  const response=await fetch('http://127.0.0.1:'+t.tcp+'/availability');
  assert.equal(response.status,409);
  return response.json();
}
await scenario('request to replace current group requires explicit approval and an audio frame',async t=>{
  t.setState(playing());
  const permission=await offer(t);
  assert.equal(permission.status,'takeover_available');
  assert.equal(permission.title,'Radio');
  assert.ok(permission.token);
  assert.equal(t.calls.length,0); // merely showing the confirmation changes nothing
  const a=await t.connect('/audio',permission.token);
  await sleep(100); assert.equal(t.calls.length,0);
  a.send(Buffer.alloc(3840));
  await sleep(400);
  assert.equal(t.calls.length,1);
  assert.equal(t.calls[0].entity_id,options.target_entity);
  assert.match(t.calls[0].media_content_id,/\/audio\/ariacast\/[^/]+\/[0-9]+$/);
  const duplicate=new WebSocket('ws://127.0.0.1:'+t.tcp+'/audio',
    {headers:{'X-M1S-Takeover':permission.token}});
  const [,r]=await once(duplicate,'unexpected-response');
  assert.equal(r.statusCode,403);r.resume();
});
await scenario('no approval means busy source is untouched even after viewing confirmation',async t=>{
  t.setState(playing());assert.equal((await offer(t)).status,'takeover_available');
  const a=await t.connect('/audio');const closed=once(a,'close');
  a.send(Buffer.alloc(3840));await closed;
  assert.equal(t.calls.length,0);
});
await scenario('changed source after approval cannot be replaced',async t=>{
  t.setState(playing());const permission=await offer(t);
  const changed=playing();changed.attributes.media_content_id='radio://second';
  changed.attributes.media_intent_generation=5;t.setState(changed);
  const a=await t.connect('/audio',permission.token);
  const closed=once(a,'close');a.send(Buffer.alloc(3840));
  const [code,reason]=await closed;
  assert.equal(code,1008);assert.equal(reason.toString(),'takeover source changed');
  assert.equal(t.calls.length,0);
});
await scenario('individual, priority sound, and missing members cannot be replaced',async t=>{
  for(const key of ['individual_hubs','priority_sound_hubs','offline_hubs','waiting_for_sync']){
    const state=playing();state.attributes[key]=['A'];t.setState(state);
    const response=await offer(t);
    assert.notEqual(response.status,'takeover_available');assert.equal(response.token,undefined);
  }
  const state=playing();state.attributes.ready_hubs=[];t.setState(state);
  assert.notEqual((await offer(t)).status,'takeover_available');
  assert.equal(t.calls.length,0);
});
await scenario('discovery and full PCM conversion, owned source released after sender disconnect', async t=>{
  const phone = createSocket('udp4');
  phone.bind(0,'127.0.0.1'); await once(phone,'listening');
  const response = once(phone,'message');
  phone.send('DISCOVER_AUDIOCAST',t.udp,'127.0.0.1');
  const [packet] = await response; phone.close();
  assert.equal(JSON.parse(packet).port,t.tcp);
  const a = await t.connect('/audio');
  const c = await t.connect('/control');
  c.send(JSON.stringify({command:'volume_set',level:99}));
  await sleep(100); assert.equal(t.calls.length,0);
  const dupe = new WebSocket('ws://127.0.0.1:'+t.tcp+'/audio');
  const [,refusal] = await once(dupe,'unexpected-response'); assert.equal(refusal.statusCode,403); refusal.resume();
  const stats = new WebSocket('ws://127.0.0.1:'+t.tcp+'/stats');
  const report = once(stats,'message');
  const pcm = Buffer.alloc(3840); for(let i=0;i<960;i++) {
    pcm.writeInt16LE(Math.round(4000*Math.sin(2*Math.PI*440*i/48000)),4*i);
    pcm.writeInt16LE(Math.round(4000*Math.sin(2*Math.PI*440*i/48000)),4*i+2);
  }
  for (let i=0;i<200;i++) {a.send(pcm); await sleep(20);}
  assert.ok(JSON.parse((await report)[0]).receivedFrames>0); stats.terminate();
  const end = once(t.decoder,'close');
  a.close(); await end;
  assert.equal(Buffer.concat(t.output).length,4*32000*4);
  assert.equal(t.calls.length,2);assert.equal(t.calls[1].entity_id,options.target_entity);
});
for (const [label, update] of [
  ['busy group',s=>s.state='playing'],
  ['individual busy',s=>s.attributes.individual_hubs=['A']],
  ['offline member',s=>s.attributes.offline_hubs=['A']],
  ['unsafe volume',s=>s.attributes.volume_level=0.2],
  ['unknown state',s=>delete s.attributes.resume_after_restart]
]) await scenario(label,async t=>{
  const s=free(); update(s); t.setState(s);
  const a=await t.connect('/audio'); const closed=once(a,'close');
  a.send(Buffer.alloc(3840)); const [code, reason]=await closed;
  assert.equal(code,1008); assert.equal(reason.toString(),"target busy or uncertain");
  assert.equal(t.calls.length,0);
  const retry=new WebSocket('ws://127.0.0.1:'+t.tcp+'/audio');
  const [,r]=await once(retry,'unexpected-response'); assert.equal(r.statusCode,403); r.resume();
});
await scenario('disconnect during HA check cancels pending command', async t=>{
  t.delay();const a=await t.connect('/audio');
  a.send(Buffer.alloc(3840)); await sleep(50); a.close(); await sleep(400);
  assert.equal(t.calls.length,0);
});
await scenario('takeover closes stream, no stop or volume',async t=>{
  const a=await t.connect('/audio');
  a.send(Buffer.alloc(3840)); await sleep(200);
  assert.equal(t.calls.length,1);
  const s=free(); s.state='playing'; s.attributes.media_content_id='radio'; t.setState(s);
  const closed=once(a,'close'); await closed; assert.equal(t.calls.length,1);
  const retry=new WebSocket('ws://127.0.0.1:'+t.tcp+'/audio');
  const [,r]=await once(retry,'unexpected-response'); assert.equal(r.statusCode,403); r.resume();
});
