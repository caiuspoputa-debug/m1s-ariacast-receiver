import {createReceiver} from './receiver.mjs';
import {WebSocket} from 'ws';
import {once} from 'node:events';
import assert from 'node:assert/strict';
import {setTimeout as sleep} from 'node:timers/promises';
import {randomUUID} from 'node:crypto';

const group='media_player.m1s_media_group', a='media_player.a', b='media_player.b';
const device=randomUUID(), options={target_entity:group,receiver_name:'Test',stream_host:'127.0.0.1',
  sender_ip:'127.0.0.1',max_start_volume:.03,max_control_volume:1,tcpPort:0,udpPort:0};
const hub=(entity_id,volume_level)=>({entity_id,state:'idle',attributes:{
  single_request_policy:'latest_request_wins',volume_apply_mode:'hub_alsa_softvol',
  play_intent_generation:9,volume_level,resume_after_reconnect:false}});

async function until(check){
  for(let n=0;n<150;n++){if(await check())return;await sleep(20);}
  assert.fail('timeout');
}
async function scenario(label,run,overrides={}){
  const members={A:{name:'One',host:'192.0.2.1',state:'waiting_for_sync'},B:{name:'Two',host:'192.0.2.2',state:'idle'}};
  const g={entity_id:group,state:'idle',attributes:{
    transport:'clocked_shared_pcm_timeline',resume_after_restart:false,source_rebuffering:false,
    media_intent_generation:11,volume_level:.0285,selected_hubs:['One@192.0.2.1','Two@192.0.2.2'],
    active_hubs:[],ready_hubs:[],individual_hubs:[],priority_sound_hubs:[],offline_hubs:[],
    waiting_for_sync:['One@192.0.2.1'],member_diagnostics_by_entry_id:members}};
  const states={[a]:hub(a,.41),[b]:hub(b,.0285),[group]:g};
  const calls=[],hooks={},sockets=[];
  const receiver=createReceiver({...options,...overrides},{log:()=>{},api:async(path,body)=>{
    if(path==='/template')return {[a]:'A',[b]:'B'};
    if(path.startsWith('/states/'))return structuredClone(states[path.slice(8)]);
    const service=path.split('/').pop(),entity=body.entity_id;
    calls.push([service,entity,body.volume_level]);
    if(service==='volume_set'){
      if(hooks.volume)return hooks.volume();
      const targets=entity===group?[group,a,b]:[entity].flat();
      for(const id of targets)states[id].attributes.volume_level=body.volume_level;
    }else{
      const s=states[entity],playing=service==='play_media';
      s.state=playing?'playing':'idle';
      s.attributes.media_content_id=body.media_content_id;
      if(entity===group){
        s.attributes.media_intent_generation++;
        s.attributes.resume_after_restart=playing;
      }else{
        s.attributes.play_intent_generation++;
        s.attributes.resume_after_reconnect=playing;
        members.A.state=playing?'playing_individual':'waiting_for_sync';
      }
      if(playing && hooks.play)await hooks.play();
    }
    return [];
  }});
  const {tcp}=await receiver.listen(),base='http://127.0.0.1:'+tcp;
  const preflight=async(target=a,id=device)=>(await fetch(base+'/availability?target='+target,
    {headers:{'X-M1S-Device':id}})).json();
  const connect=async(target=a,id=device)=>{
    const ws=new WebSocket('ws://127.0.0.1:'+tcp+'/audio',{headers:{'X-M1S-Target':target,'X-M1S-Device':id}});
    sockets.push(ws);
    const [hello]=await once(ws,'message');
    const key=JSON.parse(hello).session_token;
    const control=async body=>(await fetch(base+'/session',{headers:{'X-M1S-Session':key},
      method:body?'POST':'GET',body:body?JSON.stringify(body):undefined})).json();
    return {ws,send:()=>ws.send(Buffer.alloc(3840)),control};
  };
  try{
    await run({calls,hooks,preflight,connect,g,members,first:states[a],second:states[b],base});
    console.log('PASS '+label);
  }finally{for(const socket of sockets)socket.terminate();receiver.close();}
}
await scenario('41% idle hub, restart after app exit, raise to 100%, disconnect and repeat',async t=>{
  for(let n=0;n<2;n++){
    const before=t.calls.length;
    assert.deepEqual(await t.preflight(),{status:'available',start_volume_limit:.03});
    const c=await t.connect();
    assert.equal(t.calls.length,before);
    c.send();
    await until(async()=> (await c.control()).status==='active');
    assert.equal((await c.control()).volume,.03);
    assert.deepEqual(t.calls.slice(before),[['volume_set',a,.03],['play_media',a,undefined]]);
    assert.equal((await c.control({volume:1})).volume,1);
    c.ws.terminate();
    await until(()=>t.first.state==='idle');
    assert.equal(t.second.attributes.volume_level,.0285);
    assert.equal(t.g.attributes.volume_level,.0285);
  }
});
await scenario('no PCM and immediate retry leave remembered gain untouched',async t=>{
  await t.preflight();
  const c=await t.connect();c.ws.terminate();
  await until(async()=> (await t.preflight()).status==='available');
  assert.equal(t.calls.length,0);
});
await scenario('group at 2.85% caps only its single louder member',async t=>{
  assert.equal((await t.preflight(group)).start_volume_limit,.03);
  const c=await t.connect(group);c.send();
  await until(async()=> (await c.control()).status==='active');
  assert.deepEqual(t.calls,[['volume_set',[a],.03],['play_media',group,undefined]]);
  assert.equal(t.second.attributes.volume_level,.0285);
});
await scenario('group at 81% cannot raise a quieter member',async t=>{
  t.g.attributes.volume_level=.81;
  assert.equal((await t.preflight(group)).start_volume_limit,.0285);
  const c=await t.connect(group);c.send();
  await until(async()=> (await c.control()).status==='active');
  assert.deepEqual(t.calls,[['volume_set',group,.0285],['play_media',group,undefined]]);
});
await scenario('already safe or muted hub keeps its volume',async t=>{
  t.first.attributes.volume_level=0;
  assert.deepEqual(await t.preflight(),{status:'available'});
  const c=await t.connect();c.send();
  await until(async()=> (await c.control()).status==='active');
  assert.deepEqual(t.calls,[['play_media',a,undefined]]);
});
await scenario('high external source, priority sound, offline and invalid volume stay protected',async t=>{
  t.first.state='playing';
  Object.assign(t.first.attributes,{resume_after_reconnect:true,media_content_id:'radio://original'});
  t.members.A.state='playing_individual';
  assert.equal((await t.preflight()).status,'target_busy');
  t.first.state='idle';t.first.attributes.resume_after_reconnect=false;
  for(const state of ['playing_sound','offline']){
    t.members.A.state=state;
    assert.notEqual((await t.preflight()).status,'available');
    assert.notEqual((await t.preflight(group)).status,'available');
  }
  t.members.A.state='idle';t.first.attributes.volume_level=1.1;
  assert.notEqual((await t.preflight()).status,'available');
  assert.equal(t.calls.length,0);
});
await scenario('no automatic reduction without a configured sender',async t=>{
  assert.equal((await t.preflight()).status,'target_unavailable');
  assert.equal(t.calls.length,0);
},{sender_ip:''});
for(const variant of ['different device','new generation','different gain','changed membership','no preflight']){
  await scenario('reject stale start with '+variant,async t=>{
    const target=variant==='changed membership'?group:a;
    if(variant!=='no preflight')await t.preflight(target);
    if(variant==='new generation')t.first.attributes.play_intent_generation++;
    if(variant==='different gain')t.first.attributes.volume_level=.47;
    if(variant==='changed membership')t.g.attributes.selected_hubs.pop();
    const c=await t.connect(target,variant==='different device'?randomUUID():device);
    const closed=once(c.ws,'close');c.send();await closed;
    assert.equal(t.calls.length,0);
  });
}
for(const change of ['ignored volume','other source','HA failure','sender closed']){
  await scenario('never play after '+change+' during gain reduction',async t=>{
    await t.preflight();const c=await t.connect();
    t.hooks.volume=async()=>{
      if(change==='HA failure')throw Error('offline');
      if(change==='sender closed'){c.ws.terminate();await sleep(100);}
      if(change==='other source'){
        t.first.state='playing';
        Object.assign(t.first.attributes,{volume_level:.03,media_content_id:'radio://other',resume_after_reconnect:true});
      }
    };
    const closed=once(c.ws,'close');c.send();await closed;await sleep(150);
    assert.deepEqual(t.calls,[['volume_set',a,.03]]);
  });
}
await scenario('app killed while HA play is pending releases owned playback and allows restart',async t=>{
  await t.preflight();const c=await t.connect();
  t.hooks.play=async()=>{c.ws.terminate();await sleep(100);};
  c.send();await until(()=>t.calls.length===3);
  assert.deepEqual(t.calls[2],['media_stop',a,undefined]);
  assert.equal((await t.preflight()).status,'available');
});
await scenario('app killed after external takeover never stops another source',async t=>{
  await t.preflight();const c=await t.connect();c.send();
  await until(async()=> (await c.control()).status==='active');
  t.first.attributes.media_content_id='radio://other';
  t.first.attributes.play_intent_generation++;
  c.ws.terminate();await sleep(250);
  assert.deepEqual(t.calls,[['volume_set',a,.03],['play_media',a,undefined]]);
});
await scenario('network timeout releases the owned hub without locking',async t=>{
  await t.preflight();const c=await t.connect();
  const closed=once(c.ws,'close');c.send();
  await closed;
  assert.equal(t.first.state,'idle');
  assert.equal((await t.preflight()).status,'available');
  assert.equal(t.calls.filter(call=>call[0]==='media_stop').length,1);
});
await scenario('expired AriaCast source at high gain is rechecked and capped',async t=>{
  const old=t.base+'/audio/ariacast/'+randomUUID()+'/1234';
  t.first.state='buffering';t.members.A.state='playing_individual';
  Object.assign(t.first.attributes,{resume_after_reconnect:true,last_failure_kind:'source_unavailable',
    media_content_id:old,last_media_id:old});
  assert.equal((await t.preflight()).start_volume_limit,.03);
  const c=await t.connect();c.send();
  await until(async()=> (await c.control()).status==='active');
  assert.deepEqual(t.calls,[['volume_set',a,.03],['play_media',a,undefined]]);
});
