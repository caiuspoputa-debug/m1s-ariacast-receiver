import {createReceiver} from './receiver.mjs';
import {groupSwitch} from './test-group-switch.mjs';
import {WebSocket} from 'ws';
import {once} from 'node:events';
import assert from 'node:assert/strict';
import {setTimeout as sleep} from 'node:timers/promises';

const group='media_player.m1s_media_group', individual='media_player.m1s_room';
const options={target_entity:group,receiver_name:'Test',stream_host:'127.0.0.1',
  sender_ip:'127.0.0.1',max_start_volume:.03,max_control_volume:.1,tcpPort:0,udpPort:0};
const groupState=()=>({entity_id:group,state:'playing',attributes:{
  transport:'clocked_shared_pcm_timeline',resume_after_restart:true,source_rebuffering:false,
  media_content_id:'radio://group',media_title:'Existing group radio',media_intent_generation:9,
  volume_level:.02,selected_hubs:['Room@192.0.2.1','B'],active_hubs:['Room@192.0.2.1','B'],ready_hubs:['Room@192.0.2.1','B'],
  individual_hubs:[],priority_sound_hubs:[],offline_hubs:[],waiting_for_sync:[],
  member_diagnostics_by_entry_id:{a:{name:'Room',host:'192.0.2.1',state:'playing_group'},b:{state:'playing_group'}}}});
const individualState=()=>({entity_id:individual,state:'idle',attributes:{
  friendly_name:'Room A',single_request_policy:'latest_request_wins',volume_apply_mode:'hub_alsa_softvol',
  play_intent_generation:7,volume_level:.02,resume_after_reconnect:false}});

async function waitActive(t,key){
  for(let n=0;n<100;n++){
    if((await t.status(key)).status==='active')return;
    await sleep(20);
  }
  assert.fail('Timed out waiting for confirmed playback');
}
async function scenario(label,run){
  let g=groupState(),i=individualState();
  const memberSwitch=groupSwitch(g,'a');
  const calls=[];
  const receiver=createReceiver(options,{api:async(path,body)=>{
    if(path==='/template')return {[individual]:'a','media_player.coordinator':'coordinator',[memberSwitch.id]:'a'};
    if(path==='/states/'+memberSwitch.id)return structuredClone(memberSwitch.sw);
    if(path.startsWith('/services/switch/'))return memberSwitch.service(path,body);
    if(path==='/states')return structuredClone([g,i,{entity_id:'media_player.coordinator',state:'idle',attributes:{}}]);
    if(path==='/states/'+group)return structuredClone(g);
    if(path==='/states/'+individual)return structuredClone(i);
    if(path==='/states/media_player.coordinator')return {entity_id:'media_player.coordinator',state:'idle',attributes:{}};
    calls.push({path,body});
    if(body.entity_id===group){
      if(path.endsWith('/play_media')){
        g.state='playing';
        Object.assign(g.attributes,{media_content_id:body.media_content_id,
          media_intent_generation:g.attributes.media_intent_generation+1,resume_after_restart:true});
      }
      else if(path.endsWith('/volume_set'))g.attributes.volume_level=body.volume_level;
      else if(path.endsWith('/media_stop')){g.state='idle';g.attributes.resume_after_restart=false;}
      return [];
    }
    assert.equal(body.entity_id,individual);
    if(path.endsWith('/play_media')){
      i.state='playing';Object.assign(i.attributes,{media_content_id:body.media_content_id,
        resume_after_reconnect:true,play_intent_generation:i.attributes.play_intent_generation+1});
      g.attributes.member_diagnostics_by_entry_id.a.state='playing_individual';
      if(g.state==='playing'){g.attributes.active_hubs=['B'];g.attributes.ready_hubs=['B'];}
      g.attributes.individual_hubs=['Room@192.0.2.1'];
    }else if(path.endsWith('/volume_set')) i.attributes.volume_level=body.volume_level;
    else if(path.endsWith('/media_stop')){
      i.state='idle';i.attributes.resume_after_reconnect=false;i.attributes.play_intent_generation++;
      g.attributes.member_diagnostics_by_entry_id.a.state='waiting_for_sync';
      g.attributes.individual_hubs=[];
      g.attributes.waiting_for_sync=['Room@192.0.2.1'];
    }
    return [];
  }});
  const {tcp}=await receiver.listen();
  const base='http://127.0.0.1:'+tcp;
  const sockets=[];
  const request=async(path,options)=>{const response=await fetch(base+path,options);return {code:response.status,...await response.json()};};
  const availability=()=>request('/availability?target='+individual);
  const connect=async(token,entity=individual)=>{
    const headers={'X-M1S-Target':entity};
    if(token)headers['X-M1S-Takeover']=token;
    const ws=new WebSocket('ws://127.0.0.1:'+tcp+'/audio',{headers});
    sockets.push(ws);
    const [hello]=await once(ws,'message');
    const ready=JSON.parse(hello);
    return {ws,key:ready.session_token};
  };
  const command=(key,value)=>request('/session',{method:'POST',
    headers:{'X-M1S-Session':key,'Content-Type':'application/json'},body:JSON.stringify(value)});
  const status=key=>request('/session',{headers:{'X-M1S-Session':key}});
  try{await run({g,i,calls,availability,connect,command,status,request,base,memberSwitch});console.log('PASS '+label);}
  finally{for(const socket of sockets)socket.terminate();await receiver.close();}
}

await scenario('player discovery excludes coordinator and only lists real media players',async t=>{
  const result=await t.request('/players');
  assert.equal(result.code,200);
  assert.deepEqual(result.players.map(p=>p.entity),[group,individual]);
  assert.equal(result.players[1].in_active_group,true);
  assert.equal(result.players[1].player_id,"hub:a");
  assert.equal(result.players[0].player_id,"group:"+group);
  assert.match(result.receiver_id,/^[0-9a-f-]{36}$/);
  assert.equal((await t.request("/players")).receiver_id,result.receiver_id);
  t.g.attributes.member_diagnostics_by_entry_id.a.state="playing_individual";
  assert.equal((await t.request("/players")).players[1].in_active_group,false);
  assert.equal((await t.request('/availability?target=media_player.coordinator')).code,503);
  assert.equal(t.calls.length,0);
});
await scenario('individual takeover keeps remaining group source and controls only owned destination',async t=>{
  const offer=await t.availability();
  assert.equal(offer.status,'takeover_available');assert.match(offer.title,/doar acest hub/);
  assert.equal(t.calls.length,0);
  const {ws,key}=await t.connect(offer.token);
  assert.equal((await t.status(key)).status,'not_ready');
  ws.send(Buffer.alloc(3840));await waitActive(t,key);
  assert.equal((await t.status(key)).status,'active');
  assert.equal(t.g.attributes.media_content_id,'radio://group');
  assert.equal(t.g.attributes.media_intent_generation,9);
  assert.deepEqual(t.g.attributes.active_hubs,['B']);
  assert.equal((await t.command('invalid',{volume:.03})).code,403);
  assert.equal((await t.command(key,{volume:.2})).code,400);
  const volume=await t.command(key,{volume:.025});
  assert.equal(volume.volume,.025);assert.equal(t.i.attributes.volume_level,.025);
  assert.equal(t.g.attributes.volume_level,.02);
  assert.equal((await t.command(key,{action:'stop'})).status,'stopped');
  assert.equal(t.i.state,'idle');assert.equal(t.g.state,'playing');
  assert.deepEqual(t.memberSwitch.calls,['turn_off','turn_on']);
  assert.deepEqual(t.calls.map(c=>c.path),[
    '/services/media_player/play_media','/services/media_player/volume_set','/services/media_player/media_stop']);
});
await scenario('individual approval fails if original group source changed',async t=>{
  const offer=await t.availability();t.g.attributes.media_intent_generation++;
  const {ws}=await t.connect(offer.token);const closed=once(ws,'close');
  ws.send(Buffer.alloc(3840));await closed;assert.equal(t.calls.length,0);
});
await scenario('individual volume refused if other source owns the hub',async t=>{
  const offer=await t.availability();const {ws,key}=await t.connect(offer.token);
  ws.send(Buffer.alloc(3840));await waitActive(t,key);
  t.i.attributes.media_content_id='radio://other'; t.i.attributes.play_intent_generation++;
  const result=await t.command(key,{volume:.03});
  assert.ok([403,409].includes(result.code));assert.equal(t.calls.length,1);
});
await scenario('group volume and stop address MP Group only',async t=>{
  const offer=await t.request('/availability?target='+group);
  assert.equal(offer.status,'takeover_available');
  const {ws,key}=await t.connect(offer.token,group);
  ws.send(Buffer.alloc(3840));await waitActive(t,key);
  assert.equal((await t.command(key,{volume:.025})).volume,.025);
  assert.equal(t.g.attributes.volume_level,.025);
  assert.equal(t.i.attributes.volume_level,.02);
  assert.equal((await t.command(key,{action:'stop'})).status,'stopped');
  assert.ok(t.calls.every(call=>call.body.entity_id===group));
});
await scenario('priority sound prevents individual takeover',async t=>{
  t.g.attributes.member_diagnostics_by_entry_id.a.state='playing_sound';
  const result=await t.availability();assert.notEqual(result.status,'takeover_available');assert.equal(t.calls.length,0);
});
await scenario('detach a selected idle member and restore on every stop including immediate restart',async t=>{
  t.g.state='idle';
  Object.assign(t.g.attributes,{resume_after_restart:false,active_hubs:[],ready_hubs:[],
    waiting_for_sync:[]});
  t.g.attributes.member_diagnostics_by_entry_id.a.state='idle';
  t.g.attributes.member_diagnostics_by_entry_id.b.state='idle';
  assert.equal((await t.availability()).status,'available');
  let connection=await t.connect();
  assert.deepEqual(t.memberSwitch.calls,[]);
  connection.ws.send(Buffer.alloc(3840));await waitActive(t,connection.key);
  assert.deepEqual(t.memberSwitch.calls,['turn_off']);
  assert.equal(t.memberSwitch.sw.state,'off');
  assert.equal((await t.command(connection.key,{action:'stop'})).status,'stopped');
  assert.equal(t.g.attributes.member_diagnostics_by_entry_id.a.state,'waiting_for_sync');
  assert.deepEqual(t.memberSwitch.calls,['turn_off','turn_on']);
  assert.equal((await t.availability()).status,'available');
  connection=await t.connect();
  connection.ws.send(Buffer.alloc(3840));await waitActive(t,connection.key);
  assert.equal((await t.status(connection.key)).status,'active');
  assert.equal(t.calls.filter(call=>call.path.endsWith('play_media')).length,2);
  assert.deepEqual(t.memberSwitch.calls,['turn_off','turn_on','turn_off']);
  await t.command(connection.key,{action:'stop'});
  assert.deepEqual(t.memberSwitch.calls,['turn_off','turn_on','turn_off','turn_on']);
  const groupAvailability=await t.request('/availability?target='+group);
  assert.equal(groupAvailability.status,'available');
});
await scenario('waiting member of an active group remains protected',async t=>{
  t.g.attributes.member_diagnostics_by_entry_id.a.state='waiting_for_sync';
  t.g.attributes.active_hubs=['B'];t.g.attributes.ready_hubs=['B'];
  t.g.attributes.waiting_for_sync=['Room@192.0.2.1'];
  const result=await t.availability();
  assert.equal(result.status,'target_unavailable');
  assert.equal(t.calls.length,0);
});

function expired(t){
  t.g.state='idle';
  Object.assign(t.g.attributes,{resume_after_restart:false,active_hubs:[],ready_hubs:[],individual_hubs:['Room@192.0.2.1']});
  t.g.attributes.member_diagnostics_by_entry_id.a.state='playing_individual';
  const url=t.base+'/audio/ariacast/12345678-1234-1234-1234-123456789abc/12345';
  t.i.state='buffering';
  Object.assign(t.i.attributes,{media_content_id:url,last_media_id:url,resume_after_reconnect:true,
    last_failure_kind:'source_unavailable'});
}
await scenario('restart same hub after disconnected cast leaves failed buffering source',async t=>{
  expired(t);
  assert.equal((await t.availability()).status,'available');
  assert.equal(t.calls.length,0);
  const old=t.i.attributes.media_content_id;
  const {ws,key}=await t.connect();
  ws.send(Buffer.alloc(3840));await waitActive(t,key);
  assert.equal((await t.status(key)).status,'active');
  assert.notEqual(t.i.attributes.media_content_id,old);
  assert.equal(t.calls.length,1);assert.equal(t.calls[0].path,'/services/media_player/play_media');
  assert.equal((await t.command(key,{action:'stop'})).status,'stopped');
});
await scenario('failed external or priority audio cannot be recovered as AriaCast',async t=>{
  expired(t);
  t.i.attributes.media_content_id=t.i.attributes.last_media_id='http://127.0.0.1:8098/stream/radio.wav';
  assert.equal((await t.availability()).status,'target_busy');
  expired(t);t.g.attributes.member_diagnostics_by_entry_id.a.state='playing_sound';
  assert.equal((await t.availability()).status,'target_busy');
  assert.equal(t.calls.length,0);
});
await scenario('new source after stale preflight is protected',async t=>{
  expired(t);assert.equal((await t.availability()).status,'available');
  t.i.attributes.media_content_id=t.i.attributes.last_media_id='radio://new';
  t.i.attributes.play_intent_generation++;
  const {ws}=await t.connect();const closed=once(ws,'close');
  ws.send(Buffer.alloc(3840));await closed;assert.equal(t.calls.length,0);
});
function expiredGroup(t){
  t.g.state='buffering';
  Object.assign(t.g.attributes,{media_content_id:t.base+'/audio/ariacast/12345678-1234-1234-1234-123456789abc/12345',
    last_failure:'group has no aligned receiver after prefill',watchdog_restart_attempts:3,stream_sequence:0,
    active_hubs:[],ready_hubs:[],waiting_for_sync:['Room@192.0.2.1','B'],individual_hubs:[],offline_hubs:[],priority_sound_hubs:[]});
  t.g.attributes.member_diagnostics_by_entry_id.a.state='waiting_for_sync';
  t.g.attributes.member_diagnostics_by_entry_id.b.state='waiting_for_sync';
}
await scenario('recover expired group after Android update',async t=>{
  expiredGroup(t);t.g.attributes.watchdog_restart_attempts=0;
  const old=t.g.attributes.media_content_id;
  assert.equal((await t.request('/availability?target='+group)).status,'available');
  assert.equal(t.calls.length,0);
  const {ws,key}=await t.connect(null,group);
  ws.send(Buffer.alloc(3840));await waitActive(t,key);
  assert.equal((await t.status(key)).status,'active');
  assert.notEqual(t.g.attributes.media_content_id,old);
  assert.equal((await t.command(key,{action:'stop'})).status,'stopped');
});
await scenario('release only expired group when selecting an individual hub',async t=>{
  expiredGroup(t);
  assert.equal((await t.availability()).status,'available');
  assert.equal(t.calls.length,0);
  const {ws,key}=await t.connect();
  ws.send(Buffer.alloc(3840));await waitActive(t,key);
  assert.equal((await t.status(key)).status,'active');
  assert.deepEqual(t.calls.map(c=>[c.path,c.body.entity_id]),[
    ['/services/media_player/media_stop',group],['/services/media_player/play_media',individual]]);
  await t.command(key,{action:'stop'});
});
await scenario('failed radio group or offline member remains protected',async t=>{
  expiredGroup(t);t.g.attributes.media_content_id='radio://original';
  assert.equal((await t.request('/availability?target='+group)).status,'target_busy');
  assert.notEqual((await t.availability()).status,'available');
  expiredGroup(t);t.g.attributes.offline_hubs=['B'];
  assert.equal((await t.request('/availability?target='+group)).status,'target_busy');
  assert.equal(t.calls.length,0);
});
await scenario('sender disconnect cleans only owned individual and permits repeat start',async t=>{
  t.g.state='idle';Object.assign(t.g.attributes,{resume_after_restart:false,active_hubs:[],ready_hubs:[],waiting_for_sync:[]});
  t.g.attributes.member_diagnostics_by_entry_id.a.state='idle';
  t.g.attributes.member_diagnostics_by_entry_id.b.state='idle';
  const {ws,key}=await t.connect();ws.send(Buffer.alloc(3840));await waitActive(t,key);
  assert.equal((await t.status(key)).status,'active');
  ws.close();await sleep(350);
  assert.equal(t.i.state,'idle');
  assert.deepEqual(t.memberSwitch.calls,['turn_off','turn_on']);
  assert.equal((await t.availability()).status,'available');
  assert.deepEqual(t.calls.map(c=>c.path),['/services/media_player/play_media','/services/media_player/media_stop']);
});
await scenario('recover expired group while HA is retrying prefill',async t=>{
  expiredGroup(t);t.g.attributes.source_rebuffering=true;t.g.attributes.active_hubs=['Room@192.0.2.1','B'];
  t.g.attributes.member_diagnostics_by_entry_id.a.ready_for_fanout=false;
  t.g.attributes.member_diagnostics_by_entry_id.b.ready_for_fanout=false;
  assert.equal((await t.request('/availability?target='+group)).status,'available');
  assert.equal((await t.availability()).status,'available');
  const {ws,key}=await t.connect(null,group);ws.send(Buffer.alloc(3840));await waitActive(t,key);
  assert.equal((await t.status(key)).status,'active');
  await t.command(key,{action:'stop'});
});
await scenario('stale URL with ready or foreign group member is protected',async t=>{
  expiredGroup(t);t.g.attributes.active_hubs=['Room@192.0.2.1','foreign'];
  assert.equal((await t.request('/availability?target='+group)).status,'target_busy');
  expiredGroup(t);t.g.attributes.ready_hubs=['Room@192.0.2.1'];
  assert.equal((await t.request('/availability?target='+group)).status,'target_busy');
  assert.equal(t.calls.length,0);
});
