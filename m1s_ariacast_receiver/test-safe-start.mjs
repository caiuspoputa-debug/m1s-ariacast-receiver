import {createReceiver} from './receiver.mjs';
import {groupSwitch} from './test-group-switch.mjs';
import {WebSocket} from 'ws';
import {once} from 'node:events';
import assert from 'node:assert/strict';
import {setTimeout as sleep} from 'node:timers/promises';
import {randomUUID} from 'node:crypto';
import {mkdtempSync,unlinkSync,rmdirSync,readFileSync,writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';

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
async function scenario(label,run,overrides={},editor,switchId,membershipPath,setup){
  const members={A:{name:'One',host:'192.0.2.1',state:'waiting_for_sync'},B:{name:'Two',host:'192.0.2.2',state:'idle'}};
  const g={entity_id:group,state:'idle',attributes:{
    transport:'clocked_shared_pcm_timeline',resume_after_restart:false,source_rebuffering:false,
    media_intent_generation:11,volume_level:.0285,selected_hubs:['One@192.0.2.1','Two@192.0.2.2'],
    active_hubs:[],ready_hubs:[],individual_hubs:[],priority_sound_hubs:[],offline_hubs:[],
    waiting_for_sync:['One@192.0.2.1'],member_diagnostics_by_entry_id:members}};
  const states={[a]:hub(a,.41),[b]:hub(b,.0285),[group]:g};
  const calls=[],hooks={},sockets=[],switches=[];
  const memberSwitch=groupSwitch(g,'A',switchId);
  switches.push(memberSwitch);
  const addSwitch=(entry,id)=>{
    const sw=groupSwitch(g,entry,id);switches.push(sw);return sw;
  };
  setup?.(memberSwitch,{g,members,addSwitch,states});
  const receiver=createReceiver({...options,...overrides},{editor,membershipPath,log:()=>{},api:async(path,body)=>{
    if(path==='/template')return {[a]:'A',[b]:'B',...Object.fromEntries(switches.map(sw=>[sw.id,sw.entry])),...hooks.extraSwitches};
    const sw=switches.find(sw=>path==='/states/'+sw.id);
    if(sw)return structuredClone(sw.sw);
    if(path.startsWith('/services/switch/'))return switches.find(x=>x.id===body.entity_id).service(path,body);
    if(path==='/states')return structuredClone([...Object.values(states),...switches.map(x=>x.sw)]);
    if(path.startsWith('/states/'))return structuredClone(states[path.slice(8)]);
    const service=path.split('/').pop(),entity=body.entity_id;
    calls.push([service,entity,body.volume_level]);
    if(service==='volume_set'){
      if(hooks.volume)return hooks.volume();
      const selected=entry=>g.attributes.selected_hubs.includes(members[entry].name+'@'+members[entry].host);
      const targets=entity===group?[group,...(selected('A')?[a]:[]),...(selected('B')?[b]:[])]:[entity].flat();
      for(const id of targets)states[id].attributes.volume_level=body.volume_level;
    }else{
      const s=states[entity],playing=service==='play_media';
      if(service==='media_stop' && hooks.stop)return hooks.stop();
      s.state=playing?'playing':'idle';
      s.attributes.media_content_id=body.media_content_id;
      if(entity===group){
        s.attributes.media_intent_generation++;
        s.attributes.resume_after_restart=playing;
        if(!playing){s.attributes.ready_hubs=[];s.attributes.active_hubs=[];}
      }else{
        s.attributes.play_intent_generation++;
        s.attributes.resume_after_reconnect=playing;
        members.A.state=playing?'playing_individual':'waiting_for_sync';
      }
      if(playing && hooks.play)await hooks.play();
    }
    return [];
  }});
  const {tcp,admin}=await receiver.listen(),base='http://127.0.0.1:'+tcp;
  const preflight=async(target=a,id=device)=>(await fetch(base+'/availability?target='+target,
    {headers:{'X-M1S-Device':id}})).json();
  const connect=async(target=a,id=device,token)=>{
    const ws=new WebSocket('ws://127.0.0.1:'+tcp+'/audio',{headers:{'X-M1S-Target':target,'X-M1S-Device':id,
      ...(token?{'X-M1S-Takeover':token}:{})}});
    sockets.push(ws);
    const [hello]=await once(ws,'message');
    const key=JSON.parse(hello).session_token;
    const control=async body=>(await fetch(base+'/session',{headers:{'X-M1S-Session':key},
      method:body?'POST':'GET',body:body?JSON.stringify(body):undefined})).json();
    return {ws,send:()=>ws.send(Buffer.alloc(3840)),control};
  };
  try{
    await run({calls,hooks,memberSwitch,addSwitch,preflight,connect,g,members,first:states[a],second:states[b],states,base,admin:'http://127.0.0.1:'+admin});
    console.log('PASS '+label);
  }finally{for(const socket of sockets)socket.terminate();await receiver.close();}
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
    await until(()=>t.first.state==='idle' && t.memberSwitch.sw.state==='on');
    assert.deepEqual(t.memberSwitch.calls.slice(-2),['turn_off','turn_on']);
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
const lan={sender_ip:'',allow_lan_safe_start:true};
await scenario('idle suspended group member is detached before play and restored after three stops',async t=>{
  t.first.attributes.volume_level=.02;
  for(let n=0;n<3;n++){
    assert.equal((await t.preflight()).status,'available');
    const c=await t.connect();
    assert.equal(t.memberSwitch.calls.length,2*n);
    t.hooks.play=()=>{assert.equal(t.memberSwitch.sw.state,'off');assert.deepEqual(t.g.attributes.selected_hubs,['Two@192.0.2.2']);};
    c.send();
    await until(async()=> (await c.control()).status==='active');
    assert.equal((await c.control({action:'stop'})).status,'stopped');
    assert.equal(t.memberSwitch.sw.state,'on');
    assert.equal(t.members.A.state,'waiting_for_sync');
    assert.deepEqual(t.memberSwitch.calls.slice(-2),['turn_off','turn_on']);
    assert.equal(t.g.attributes.selected_hubs.length,2);
    assert.equal(t.first.attributes.volume_level,.02);
  }
  assert.ok(t.calls.every(([,id])=>id===a));
},lan);
await scenario('selected idle hub is detached only on PCM and restored after HA ends playback',async t=>{
  t.first.attributes.volume_level=.02;
  t.members.A.state='idle';t.g.attributes.waiting_for_sync=[];
  assert.equal((await t.preflight()).status,'available');
  const c=await t.connect();
  assert.deepEqual(t.memberSwitch.calls,[]);
  t.hooks.play=()=>assert.equal(t.memberSwitch.sw.state,'off');
  c.send();
  await until(async()=> (await c.control()).status==='active');
  await sleep(600);
  assert.deepEqual(t.memberSwitch.calls,['turn_off']);
  const closed=once(c.ws,'close');
  t.first.state='idle';t.first.attributes.resume_after_reconnect=false;
  t.first.attributes.play_intent_generation++;t.members.A.state='excluded';
  await closed;
  assert.equal((await t.preflight()).status,'available');
  assert.deepEqual(t.memberSwitch.calls,['turn_off','turn_on']);
  assert.deepEqual(t.calls.map(c=>c[0]),['play_media']);
  assert.equal((await t.preflight(group)).status,'available');
},lan);
await scenario('wait for delayed HA stop before putting an idle member back, no duplicate stop',async t=>{
  t.first.attributes.volume_level=.02;
  t.members.A.state='idle';t.g.attributes.waiting_for_sync=[];
  assert.equal((await t.preflight()).status,'available');
  const c=await t.connect();c.send();
  await until(async()=> (await c.control()).status==='active');
  t.hooks.stop=()=>{
    setTimeout(()=>{
      t.first.state='idle';t.first.attributes.resume_after_reconnect=false;
      t.first.attributes.play_intent_generation++;
    },320);
    return [];
  };
  t.memberSwitch.hooks.changed=on=>{if(on)assert.equal(t.first.state,'idle');};
  assert.equal((await c.control({action:'stop'})).status,'stopped');
  assert.deepEqual(t.memberSwitch.calls,['turn_off','turn_on']);
  assert.deepEqual(t.calls.map(c=>c[0]),['play_media','media_stop']);
},lan);
await scenario('a member already excluded at the start stays out on disconnect',async t=>{
  t.memberSwitch.change(false);
  t.first.attributes.volume_level=.02;
  assert.equal((await t.preflight()).status,'available');
  const c=await t.connect();c.send();
  await until(async()=> (await c.control()).status==='active');
  c.ws.terminate();
  await until(()=>t.first.state==='idle');
  assert.deepEqual(t.memberSwitch.calls,[]);
  assert.equal(t.memberSwitch.sw.state,'off');
},lan);
await scenario('a player already outside the group stays out after cast',async t=>{
  t.memberSwitch.change(false);
  for(let n=0;n<2;n++){
    assert.equal((await t.preflight()).status,'available');
    const c=await t.connect();c.send();
    await until(async()=> (await c.control()).status==='active');
    assert.equal((await c.control({action:'stop'})).status,'stopped');
    t.members.A.state='playing_individual';
    t.g.attributes.individual_hubs=['One@192.0.2.1'];
  }
  assert.deepEqual(t.memberSwitch.calls,[]);
  assert.equal(t.memberSwitch.sw.state,'off');
},lan);
for(const variant of ['ambiguous','unavailable','ignored','manual change','priority','disconnected','failed play']){
  await scenario('switch protection on '+variant,async t=>{
    const sw=t.memberSwitch;
    t.first.attributes.volume_level=.02;
    if(variant==='ambiguous')t.hooks.extraSwitches={'switch.extra_include_in_m1s_media_group':'A'};
    if(variant==='unavailable')sw.sw.state='unavailable';
    if(variant==='ignored')sw.hooks.ignore=true;
    if(variant==='failed play')t.hooks.play=()=>{
      t.first.state='idle';t.first.attributes.resume_after_reconnect=false;
      throw Error('HA play error');
    };
    await t.preflight();
    const c=await t.connect();const closed=once(c.ws,'close');
    sw.hooks.changed=async on=>{
      if(on)return;
      if(variant==='manual change'){sw.change(true);sw.change(false);}
      if(variant==='priority'){t.members.A.state='playing_sound';t.g.attributes.priority_sound_hubs=['One@192.0.2.1'];}
      if(variant==='disconnected'){c.ws.terminate();await sleep(100);}
    };
    c.send();await closed;await sleep(180);
    if (variant!=='failed play')assert.deepEqual(t.calls,[]);
    if(['ambiguous','unavailable'].includes(variant))assert.deepEqual(sw.calls,[]);
    else if(['disconnected','failed play'].includes(variant))assert.deepEqual(sw.calls,['turn_off','turn_on']);
    else assert.deepEqual(sw.calls,['turn_off']);
  },lan);
}
await scenario('manual reselect during Cast is never undone',async t=>{
  await t.preflight();const c=await t.connect();c.send();
  await until(async()=> (await c.control()).status==='active');
  t.memberSwitch.change(true);
  t.first.state='idle';t.first.attributes.resume_after_reconnect=false;
  t.first.attributes.play_intent_generation++;
  c.ws.terminate();await sleep(150);
  assert.deepEqual(t.memberSwitch.calls,['turn_off']);
  assert.ok(!t.calls.some(([cmd])=>cmd==='media_stop'));
},lan);
const dir=mkdtempSync(join(tmpdir(),'m1s-settings-'));
const editor={bind:'127.0.0.1',peer:'127.0.0.1',port:0,path:join(dir,'players.json')};
const save=(t,revision,updates)=>fetch(t.admin+'/settings',{method:'POST',
  headers:{'content-type':'application/json','x-m1s-revision':revision},body:JSON.stringify(updates)});
const readSettings=async t=>(await fetch(t.admin+'/settings')).json();
const readPlayers=async t=>(await (await fetch(t.base+'/players')).json()).players;
await scenario('web settings require the ingress peer, regardless of forwarded headers',async t=>{
  assert.equal((await fetch(t.admin+'/',{headers:{'X-Forwarded-For':'172.30.32.2'}})).status,403);
  assert.equal((await fetch(t.base+'/settings')).status,404);
},lan,{...editor,peer:'172.30.32.2'});
await scenario('web editor denies stale edits and protects disabled destinations against direct audio',async t=>{
  const page=await (await fetch(t.admin+'/')).text();
  assert.match(page,/Playere M1S Cast/);
  assert.match(page,/Comutator de grup/);
  assert.match(page,/Entitate media player/);
  new Function(page.split('<script>')[1].split('</script>')[0]);
  const data=await readSettings(t);
  assert.equal(data.rows.length,3);
  assert.equal((await save(t,data.revision,[{id:'hub:missing',name:'',active:false}])).status,409);
  assert.equal((await save(t,data.revision,[{id:'hub:A',name:'',active:'false'}])).status,400);
  assert.equal((await t.preflight()).status,'available');
  const changes=[{id:'hub:A',name:'Birou',active:false},{id:'hub:B',name:'Bucătărie',active:true}];
  assert.equal((await save(t,data.revision,changes)).status,200);
  assert.equal((await save(t,data.revision,changes)).status,409);
  assert.deepEqual((await readPlayers(t)).map(p=>p.name),[group,'Bucătărie']);
  assert.equal((await t.preflight()).status,'target_unavailable');
  assert.deepEqual(await t.preflight(group),{status:'available',eligible_count:1,skipped_count:1});
  assert.deepEqual(t.memberSwitch.calls,[]);
  const c=await t.connect(a,'');const closed=once(c.ws,'close');c.send();await closed;
  assert.equal(t.calls.length,0);
},lan,editor);
await scenario('exclusion persists after restart, prior nonmember stays out, manual rejoin prevents group controls',async t=>{
  const data=await readSettings(t);
  assert.equal(data.rows.find(r=>r.id==='hub:A').active,false);
  assert.equal((await t.preflight(group)).status,'available');
  assert.equal(t.g.attributes.selected_hubs.length,2);
  t.g.attributes.selected_hubs.shift();t.members.A.state='excluded';
  assert.equal((await t.preflight(group)).status,'available');
  const c=await t.connect(group);c.send();
  await until(async()=> (await c.control()).status==='active');
  assert.equal((await save(t,data.revision,[{id:'hub:A',name:'',active:true}])).status,409);
  t.g.attributes.selected_hubs.push('One@192.0.2.1');
  assert.equal((await c.control({volume:1})).status,'session_not_owned');
  await until(()=>t.g.state==='idle');
  assert.deepEqual(t.calls,[['play_media',group,undefined],['media_stop',group,undefined]]);
  assert.deepEqual(t.memberSwitch.calls,[]);
},lan,editor);
await scenario('reenable a player without restarting, disable only the central group',async t=>{
  const data=await readSettings(t);
  assert.equal((await save(t,data.revision,[{id:'hub:A',name:'Birou',active:true},{id:'group',name:'',active:false}])).status,200);
  assert.equal((await t.preflight(group)).status,'target_unavailable');
  assert.equal((await t.preflight(a)).status,'available');
  assert.equal((await readPlayers(t)).find(p=>p.entity===a).name,'Birou');
  const c=await t.connect(group,'');const closed=once(c.ws,'close');c.send();await closed;
  assert.equal(t.calls.length,0);
},lan,editor);
unlinkSync(editor.path);
const alias='switch.grup_baie',other='switch.grup_balcon';
const leaseFile=join(dir,'detached.json');
const mapping=(groupSwitch,id='hub:A')=>({id,active:true,name:'',groupSwitch});
const rowA=data=>data.rows.find(r=>r.id==='hub:A');
const renamed=sw=>{sw.sw.attributes.friendly_name='Baie în grup';};
async function disableHubs(t,...entries){
  const data=await readSettings(t);
  assert.equal((await save(t,data.revision,entries.map(entry=>({id:'hub:'+entry,name:'',active:false})))).status,200);
}
async function startSubset(t){
  assert.equal((await t.preflight(group)).status,'available');
  const c=await t.connect(group);c.send();
  await until(async()=> (await c.control()).status==='active');
  return c;
}
let savedExclusion;
await scenario('unchecked member leaves only on PCM, before master gain and play, returns after two stops',async t=>{
  await disableHubs(t,'A');
  t.g.attributes.volume_level=.80;
  assert.deepEqual(await t.preflight(group),{status:'available',start_volume_limit:.0285,eligible_count:1,skipped_count:1});
  const pending=await t.connect(group);pending.ws.terminate();
  await until(async()=> (await t.preflight(group)).status==='available');
  assert.deepEqual(t.memberSwitch.calls,[]);
  t.memberSwitch.hooks.changed=on=>{
    if(on)assert.equal(t.g.state,'idle');
    else assert.equal(t.calls.length,0);
  };
  t.hooks.play=()=>assert.deepEqual(t.g.attributes.selected_hubs,['Two@192.0.2.2']);
  const c=await startSubset(t);
  savedExclusion=readFileSync(leaseFile,'utf8');
  assert.equal(JSON.parse(savedExclusion)[0].forGroup,true);
  assert.deepEqual(t.memberSwitch.calls,['turn_off']);
  assert.deepEqual(t.calls,[['volume_set',group,.0285],['play_media',group,undefined]]);
  assert.equal((await c.control({volume:.35})).status,'active');
  assert.equal(t.first.attributes.volume_level,.41);
  assert.equal((await c.control({action:'stop'})).status,'stopped');
  assert.deepEqual(t.memberSwitch.calls,['turn_off','turn_on']);
  assert.equal(t.g.attributes.selected_hubs.length,2);
  t.memberSwitch.hooks.changed=null;
  const next=await startSubset(t);
  assert.equal((await next.control({action:'stop'})).status,'stopped');
  assert.deepEqual(t.memberSwitch.calls,['turn_off','turn_on','turn_off','turn_on']);
  assert.equal(t.first.attributes.volume_level,.41);
},lan,editor,alias,leaseFile);
writeFileSync(leaseFile,savedExclusion);
await scenario('an interrupted group cast restores only the recorded switch on restart',async t=>{
  assert.deepEqual(t.memberSwitch.calls,['turn_on']);
  assert.deepEqual(JSON.parse(readFileSync(leaseFile,'utf8')),[]);
},lan,editor,alias,leaseFile,sw=>sw.change(false));
unlinkSync(leaseFile);
await scenario('request from a raw sender cannot bypass exclusions, disconnect restores the member',async t=>{
  const c=await t.connect(group,'');c.send();
  await until(async()=> (await c.control()).status==='active');
  assert.deepEqual(t.memberSwitch.calls,['turn_off']);
  c.ws.terminate();
  await until(()=>t.memberSwitch.sw.state==='on');
  assert.deepEqual(t.calls.map(x=>x[0]),['play_media','media_stop']);
},lan,editor,alias);
await scenario('HA-side group stop returns the excluded member without issuing another stop',async t=>{
  await startSubset(t);
  t.g.state='idle';t.g.attributes.resume_after_restart=false;t.g.attributes.media_intent_generation++;
  await until(()=>t.memberSwitch.sw.state==='on');
  assert.deepEqual(t.calls.map(x=>x[0]),['play_media']);
},lan,editor,alias);
await scenario('manual off/on/off overrides group restoration',async t=>{
  const c=await startSubset(t);
  t.memberSwitch.change(true);t.memberSwitch.change(false);
  assert.equal((await c.control({action:'stop'})).status,'stopped');
  assert.deepEqual(t.memberSwitch.calls,['turn_off']);
  assert.equal(t.memberSwitch.sw.state,'off');
},lan,editor,alias);
await scenario('a new source playing on the group receives neither a stop nor an extra member',async t=>{
  const c=await startSubset(t);
  t.g.attributes.media_content_id='radio://replacement';t.g.attributes.media_intent_generation++;
  c.ws.terminate();await sleep(180);
  assert.deepEqual(t.memberSwitch.calls,['turn_off']);
  assert.deepEqual(t.calls.map(x=>x[0]),['play_media']);
},lan,editor,alias);
await scenario('manual rejoin of a previously excluded member while HA is starting cancels only the owned stream',async t=>{
  t.memberSwitch.change(false);
  t.hooks.play=()=>t.memberSwitch.change(true);
  assert.equal((await t.preflight(group)).status,'available');
  const c=await t.connect(group),closed=once(c.ws,'close');c.send();await closed;
  await until(()=>t.g.state==='idle');
  assert.deepEqual(t.calls.map(x=>x[0]),['play_media','media_stop']);
  assert.deepEqual(t.memberSwitch.calls,[]);
},lan,editor,alias);
await scenario('cancel during exclusion restores the selection without starting group audio',async t=>{
  assert.equal((await t.preflight(group)).status,'available');
  const c=await t.connect(group);
  t.memberSwitch.hooks.changed=async on=>{if(!on){c.ws.terminate();await sleep(100);}};
  c.send();await until(()=>t.memberSwitch.calls.length===2);
  assert.deepEqual(t.memberSwitch.calls,['turn_off','turn_on']);
  assert.deepEqual(t.calls,[]);
},lan,editor,alias);
await scenario('failed group play restores the original selection, no blind stop',async t=>{
  t.hooks.play=()=>{
    t.g.state='idle';t.g.attributes.resume_after_restart=false;throw Error('play failed');
  };
  assert.equal((await t.preflight(group)).status,'available');
  const c=await t.connect(group),closed=once(c.ws,'close');c.send();await closed;
  await until(()=>t.memberSwitch.sw.state==='on');
  assert.deepEqual(t.memberSwitch.calls,['turn_off','turn_on']);
  assert.deepEqual(t.calls.map(x=>x[0]),['play_media']);
},lan,editor,alias);
await scenario('a delayed confirmed stop restores the member only after idle',async t=>{
  const c=await startSubset(t);
  t.hooks.stop=()=>{setTimeout(()=>{
    t.g.state='idle';t.g.attributes.resume_after_restart=false;t.g.attributes.media_intent_generation++;
  },230);};
  t.memberSwitch.hooks.changed=on=>{if(on)assert.equal(t.g.state,'idle');};
  assert.equal((await c.control({action:'stop'})).status,'stopped');
  assert.deepEqual(t.memberSwitch.calls,['turn_off','turn_on']);
},lan,editor,alias);
await scenario('missing switch, priority sound or no remaining eligible hub prevents group commands',async t=>{
  t.memberSwitch.sw.state='unavailable';
  assert.equal((await t.preflight(group)).reason,'group_switch');
  t.memberSwitch.sw.state='on';
  t.members.A.state='playing_sound';t.g.attributes.priority_sound_hubs=[t.g.attributes.selected_hubs[0]];
  assert.notEqual((await t.preflight(group)).status,'available');
  t.members.A.state='idle';t.g.attributes.priority_sound_hubs=[];
  await disableHubs(t,'B');
  assert.equal((await t.preflight(group)).status,'target_unavailable');
  assert.equal((await readPlayers(t))[0].name,'Grup inactiv');
  assert.deepEqual(t.calls,[]);assert.deepEqual(t.memberSwitch.calls,[]);
},lan,editor,alias);
for(const failure of [false,true]){
  await scenario('multiple exclusions, '+(failure?'second switch fails and first rolls back':'both return after verified stop'),async t=>{
    const swB=t.addSwitch('B',other);
    t.members.C={name:'Three',host:'192.0.2.3',state:'idle'};
    t.g.attributes.selected_hubs.push('Three@192.0.2.3');
    t.states['media_player.c']=hub('media_player.c',.02);
    t.hooks.extraSwitches={'media_player.c':'C'};
    assert.deepEqual(await t.preflight(group),{status:'available',skipped_count:2,eligible_count:1});
    swB.hooks.ignore=failure;
    if(failure){
      const c=await t.connect(group),closed=once(c.ws,'close');c.send();await closed;
      await until(()=>t.memberSwitch.sw.state==='on');
      assert.deepEqual(t.calls,[]);
      assert.deepEqual(swB.calls,['turn_off']);
    }else{
      const c=await startSubset(t);
      assert.deepEqual(t.g.attributes.selected_hubs,['Three@192.0.2.3']);
      assert.equal((await c.control({action:'stop'})).status,'stopped');
      assert.deepEqual(swB.calls,['turn_off','turn_on']);
    }
    assert.deepEqual(t.memberSwitch.calls,['turn_off','turn_on']);
    assert.equal(t.g.attributes.selected_hubs.length,3);
  },lan,editor,alias);
}
unlinkSync(editor.path);
await scenario('explicit takeover isolates only the unchecked member after permission',async t=>{
  await disableHubs(t,'A');
  t.g.state='playing';
  Object.assign(t.g.attributes,{media_content_id:'radio://original',resume_after_restart:true,
    active_hubs:[...t.g.attributes.selected_hubs],ready_hubs:[...t.g.attributes.selected_hubs],waiting_for_sync:[]});
  t.members.A.state=t.members.B.state='playing_group';
  const offer=await t.preflight(group);
  assert.equal(offer.status,'takeover_available');assert.deepEqual(t.memberSwitch.calls,[]);
  const c=await t.connect(group,device,offer.token);c.send();
  await until(async()=> (await c.control()).status==='active');
  assert.deepEqual(t.g.attributes.selected_hubs,['Two@192.0.2.2']);
  assert.equal((await c.control({action:'stop'})).status,'stopped');
  assert.deepEqual(t.memberSwitch.calls,['turn_off','turn_on']);
}, {},editor,alias);
unlinkSync(editor.path);
let recoveryLease;
await scenario('auto resolves a renamed group switch, waits for slow HA and confirms again before play',async t=>{
  t.first.attributes.volume_level=.02;
  t.hooks.extraSwitches={[other]:'B','switch.siren':'A'};
  t.states[other]={...t.memberSwitch.sw,entity_id:other};
  t.states['switch.siren']={...t.memberSwitch.sw,entity_id:'switch.siren',attributes:{friendly_name:'Siren'}};
  const data=await readSettings(t);
  assert.equal(rowA(data).autoSwitch,alias);
  assert.equal(rowA(data).groupSwitch,'');
  assert.deepEqual(rowA(data).switches.map(s=>s.id),[alias]);
  assert.equal(data.rows[0].switches,undefined);
  assert.equal((await t.preflight()).status,'available');
  const c=await t.connect();
  assert.deepEqual(t.memberSwitch.calls,[]);
  let excludedAt;
  t.memberSwitch.hooks.changed=on=>{
    if(on)return;
    const ga=t.g.attributes;
    t.members.A.state='waiting_for_sync';
    ga.selected_hubs.push('One@192.0.2.1');
    setTimeout(()=>{
      excludedAt=performance.now();
      ga.selected_hubs=ga.selected_hubs.filter(x=>x!=='One@192.0.2.1');
      t.members.A.state='excluded';
    },420);
  };
  t.hooks.play=()=>assert.ok(performance.now()-excludedAt>=295);
  c.send();
  await until(async()=> (await c.control()).status==='active');
  assert.deepEqual(t.calls,[['play_media',a,undefined]]);
  recoveryLease=readFileSync(leaseFile,'utf8');
  assert.equal(JSON.parse(recoveryLease)[0].id,alias);
  assert.equal((await c.control({action:'stop'})).status,'stopped');
  assert.deepEqual(t.memberSwitch.calls,['turn_off','turn_on']);
  assert.deepEqual(JSON.parse(readFileSync(leaseFile,'utf8')),[]);
},lan,editor,alias,leaseFile);
writeFileSync(leaseFile,recoveryLease);
await scenario('restart restores verified renamed switch from saved receipt',async t=>{
  assert.deepEqual(t.memberSwitch.calls,['turn_on']);
  assert.equal(t.memberSwitch.sw.state,'on');
  assert.deepEqual(JSON.parse(readFileSync(leaseFile,'utf8')),[]);
},lan,editor,alias,leaseFile,sw=>sw.change(false));
unlinkSync(leaseFile);
await scenario('editor rejects an unrelated switch, a different hub and a mapping on the group row atomically',async t=>{
  t.hooks.extraSwitches={[other]:'B','switch.siren':'A'};
  t.states[other]={...t.memberSwitch.sw,entity_id:other};
  t.states['switch.siren']={...t.memberSwitch.sw,entity_id:'switch.siren',attributes:{friendly_name:'Siren'}};
  const data=await readSettings(t);
  for(const id of [other,'switch.siren','switch.missing','switch.a/turn_off','light.other',null]){
    const result=await save(t,data.revision,[{id:'hub:B',active:false,name:'Test'},mapping(id)]);
    assert.equal(result.status,400);
  }
  assert.equal((await save(t,data.revision,[mapping(alias,'group')])).status,400);
  assert.deepEqual(await readSettings(t),data);
  assert.deepEqual(t.memberSwitch.calls,[]);
  assert.deepEqual(t.calls,[]);
},lan,editor,alias);
await scenario('explicit ID selects a renamed switch even after its display name changed',async t=>{
  const data=await readSettings(t);
  assert.equal(rowA(data).autoSwitch,'');
  assert.deepEqual(await t.preflight(),{status:'target_unavailable',reason:'group_switch'});
  assert.equal((await save(t,data.revision,[mapping(alias)])).status,200);
  assert.equal(rowA(await readSettings(t)).groupSwitch,alias);
  assert.equal((await t.preflight()).status,'available');
  assert.deepEqual(t.memberSwitch.calls,[]);
  assert.deepEqual(t.calls,[]);
},lan,editor,alias,undefined,renamed);
await scenario('manual mapping persists across restart and name-only edits, clear returns to auto',async t=>{
  const data=await readSettings(t);
  assert.equal(rowA(data).groupSwitch,alias);
  assert.equal((await save(t,data.revision,[{id:'hub:A',name:'Baie',active:true}])).status,200);
  const edited=await readSettings(t);
  assert.equal(rowA(edited).groupSwitch,alias);
  t.first.attributes.volume_level=.02;
  assert.equal((await t.preflight()).status,'available');
  const c=await t.connect();c.send();
  await until(async()=> (await c.control()).status==='active');
  assert.equal((await save(t,edited.revision,[mapping('')])).status,409);
  assert.equal((await c.control({action:'stop'})).status,'stopped');
  assert.deepEqual(t.memberSwitch.calls,['turn_off','turn_on']);
  assert.equal((await save(t,edited.revision,[mapping('')])).status,200);
  assert.equal(rowA(await readSettings(t)).groupSwitch,'');
  assert.equal((await t.preflight()).reason,'group_switch');
},lan,editor,alias,undefined,renamed);
await scenario('manual mapping can resolve ambiguity and never falls back to another switch',async t=>{
  t.hooks.extraSwitches={[other]:'A'};
  t.states[other]={...t.memberSwitch.sw,entity_id:other};
  const data=await readSettings(t);
  assert.equal(rowA(data).autoSwitch,'');
  assert.equal((await t.preflight()).reason,'group_switch');
  assert.equal((await save(t,data.revision,[mapping(alias)])).status,200);
  assert.equal((await t.preflight()).status,'available');
  t.hooks.extraSwitches[alias]='B';
  const c=await t.connect(),closed=once(c.ws,'close');c.send();await closed;
  assert.deepEqual(t.calls,[]);
  assert.deepEqual(t.memberSwitch.calls,[]);
},lan,editor,alias);
await scenario('missing assigned switch protects a selected hub while previously excluded player stays usable',async t=>{
  t.hooks.extraSwitches={[alias]:'B'};
  t.first.attributes.volume_level=.02;
  assert.equal((await t.preflight()).reason,'group_switch');
  t.memberSwitch.change(false);
  assert.equal((await t.preflight()).status,'available');
  const c=await t.connect();c.send();
  await until(async()=> (await c.control()).status==='active');
  assert.equal((await c.control({action:'stop'})).status,'stopped');
  assert.deepEqual(t.memberSwitch.calls,[]);
  assert.equal(t.memberSwitch.sw.state,'off');
},lan,editor,alias);
unlinkSync(editor.path);
const terrace='media_player.terasa';
function addTerrace(t,entry='A'){
  t.states[terrace]=hub(terrace,.02);
  t.states[terrace].attributes.friendly_name='Boxa de afară';
  t.hooks.extraSwitches={[terrace]:entry};
}
const setPlayer=playerEntity=>({id:'hub:A',name:'',active:true,playerEntity});
await scenario('auto follows renamed M1S player and preserves the stable Android identity',async t=>{
  assert.equal(rowA(await readSettings(t)).autoPlayer,a);
  addTerrace(t);
  t.hooks.extraSwitches[a]=null;
  const row=rowA(await readSettings(t));
  assert.equal(row.autoPlayer,terrace);
  assert.equal(row.playerEntity,'');
  const p=(await readPlayers(t)).find(p=>p.player_id==='hub:A');
  assert.equal(p.entity,terrace);
  assert.equal(p.name,'Boxa de afară');
  assert.equal((await t.preflight(a)).reason,'player_entity');
  assert.equal((await t.preflight(terrace)).status,'available');
  assert.deepEqual(t.calls,[]);
},lan,editor,alias);
await scenario('foreign, unavailable, group, invalid and incompatible player IDs reject the entire edit',async t=>{
  addTerrace(t);
  t.states[terrace].state='unavailable';
  const bad='media_player.something_else';
  t.states[bad]={entity_id:bad,state:'idle',attributes:{}};
  t.hooks.extraSwitches[bad]='A';
  const data=await readSettings(t);
  for(const id of [b,group,bad,terrace,alias,'media_player.missing','media_player.x/abc',null]){
    const res=await save(t,data.revision,[{id:'hub:B',name:'Changed',active:false},setPlayer(id)]);
    assert.equal(res.status,400);
  }
  assert.equal((await save(t,data.revision,[{...setPlayer(a),id:'group'}])).status,400);
  assert.deepEqual(await readSettings(t),data);
  assert.deepEqual(t.memberSwitch.calls,[]);
  assert.deepEqual(t.calls,[]);
},lan,editor,alias);
await scenario('two players require a choice, save both fields together, no stale direct playback',async t=>{
  addTerrace(t);
  const data=await readSettings(t);
  assert.deepEqual(rowA(data).players.map(p=>p.id),[a,terrace]);
  assert.equal(rowA(data).autoPlayer,'');
  assert.ok(!(await readPlayers(t)).some(p=>p.player_id==='hub:A'));
  assert.equal((await t.preflight(a)).reason,'player_entity');
  assert.equal((await save(t,data.revision,[{...setPlayer(terrace),groupSwitch:alias}])).status,200);
  const row=rowA(await readSettings(t));
  assert.equal(row.playerEntity,terrace);
  assert.equal(row.groupSwitch,alias);
  assert.equal(row.entity,terrace);
  assert.deepEqual((await readPlayers(t)).filter(p=>p.player_id==='hub:A').map(p=>p.entity),[terrace]);
  assert.equal((await t.preflight(a)).reason,'player_entity');
  const stale=await t.connect(a,''),closed=once(stale.ws,'close');stale.send();await closed;
  assert.deepEqual(t.memberSwitch.calls,[]);
  assert.deepEqual(t.calls,[]);
},lan,editor,alias);
await scenario('saved entity survives restart, name edit and active playback, only that player gets commands',async t=>{
  addTerrace(t);
  const data=await readSettings(t);
  assert.equal(rowA(data).playerEntity,terrace);
  assert.equal((await save(t,data.revision,[{id:'hub:A',name:'Terasă',active:true}])).status,200);
  const edited=await readSettings(t);
  assert.equal(rowA(edited).groupSwitch,alias);
  assert.equal(rowA(edited).playerEntity,terrace);
  assert.equal((await t.preflight(terrace)).status,'available');
  const c=await t.connect(terrace);c.send();
  await until(async()=> (await c.control()).status==='active');
  assert.equal((await save(t,edited.revision,[setPlayer(a)])).status,409);
  assert.equal((await c.control({volume:.021})).status,'active');
  assert.equal((await c.control({action:'stop'})).status,'stopped');
  assert.deepEqual(t.calls.map(([cmd,id])=>[cmd,id]),[['play_media',terrace],['volume_set',terrace],['media_stop',terrace]]);
  assert.deepEqual(t.memberSwitch.calls,['turn_off','turn_on']);
  assert.equal(t.first.attributes.volume_level,.41);
},lan,editor,alias);
await scenario('group startup reduction and partial volume use only the assigned individual entity',async t=>{
  addTerrace(t);
  const ga=t.g.attributes;
  t.states[terrace].attributes.volume_level=.5;
  t.members.B.state='offline';ga.offline_hubs=[ga.selected_hubs[1]];
  assert.equal((await t.preflight(group)).status,'available');
  t.hooks.play=()=>{t.members.A.state='playing_group';ga.active_hubs=[ga.selected_hubs[0]];ga.ready_hubs=[...ga.active_hubs];};
  const c=await t.connect(group);c.send();
  await until(async()=> (await c.control()).status==='active');
  assert.equal((await c.control({volume:.02})).status,'active');
  assert.equal((await c.control({action:'stop'})).status,'stopped');
  assert.deepEqual(t.calls.filter(([cmd])=>cmd==='volume_set'),[['volume_set',[terrace],.03],['volume_set',[terrace],.02]]);
  assert.equal(t.first.attributes.volume_level,.41);
  assert.deepEqual(t.memberSwitch.calls,[]);
},lan,editor,alias);
await scenario('reassigned manual ID after preflight cannot start a different hub',async t=>{
  addTerrace(t);
  assert.equal((await t.preflight(terrace)).status,'available');
  t.hooks.extraSwitches[terrace]='B';
  assert.ok(!(await readPlayers(t)).some(p=>p.entity===terrace||p.entity===a));
  const c=await t.connect(terrace),closed=once(c.ws,'close');c.send();await closed;
  assert.deepEqual(t.calls,[]);
  assert.deepEqual(t.memberSwitch.calls,[]);
},lan,editor,alias);
await scenario('missing manual ID never silently falls back, clearing it restores automatic assignment',async t=>{
  const data=await readSettings(t);
  assert.equal(rowA(data).playerEntity,terrace);
  assert.equal(rowA(data).entity,'');
  assert.equal(rowA(data).autoPlayer,a);
  assert.equal((await t.preflight(a)).reason,'player_entity');
  assert.equal((await t.preflight(terrace)).reason,'player_entity');
  assert.equal((await save(t,data.revision,[setPlayer('')])).status,200);
  const row=rowA(await readSettings(t));
  assert.equal(row.entity,a);
  assert.equal(row.groupSwitch,alias);
  assert.equal((await t.preflight(a)).status,'available');
  assert.deepEqual(t.calls,[]);
},lan,editor,alias);
unlinkSync(editor.path);rmdirSync(dir);
await scenario('a manual rejoin during the 300 ms confirmation cancels playback',async t=>{
  t.first.attributes.volume_level=.02;
  t.memberSwitch.hooks.changed=on=>{if(!on)setTimeout(()=>t.memberSwitch.change(true),120);};
  assert.equal((await t.preflight()).status,'available');
  const c=await t.connect(),closed=once(c.ws,'close');c.send();await closed;
  assert.deepEqual(t.memberSwitch.calls,['turn_off']);
  assert.equal(t.memberSwitch.sw.state,'on');
  assert.deepEqual(t.calls,[]);
},lan,undefined,'switch.grup_dormitor');
await scenario('a manual off/on between preflight and audio invalidates the remembered gain offer',async t=>{
  assert.equal((await t.preflight()).status,'available');
  t.memberSwitch.change(false);
  t.memberSwitch.change(true);
  const c=await t.connect(),closed=once(c.ws,'close');c.send();await closed;
  assert.deepEqual(t.calls,[]);
  assert.deepEqual(t.memberSwitch.calls,[]);
  assert.equal(t.first.attributes.volume_level,.41);
},lan,undefined,'switch.grup_camera_de_oaspeti');
for (const protection of ['offline','playing_sound']) {
  await scenario('LAN group skips '+protection+' and unselected alerts, including volume at 100%',async t=>{
    const ga=t.g.attributes, one=ga.selected_hubs[0], two=ga.selected_hubs[1];
    t.members.C={name:'Alarm',host:'192.0.2.3',state:'playing_sound'};
    ga.priority_sound_hubs.push('Alarm@192.0.2.3');
    t.members.B.state=protection;
    t.second.attributes.volume_level=.51;
    t.first.attributes.friendly_name='Aqara M1S Zigbee Router - 192.0.2.1 Camera - 192.0.2.1 Media Player';
    if(protection==='offline') { t.second.state='unavailable';ga.offline_hubs.push(two); }
    else ga.priority_sound_hubs.push(two);
    const list=await (await fetch(t.base+'/players')).json();
    assert.deepEqual(list.players.map(p=>p.entity),[group,a]);
    assert.equal(list.players[1].name,'Camera');
    assert.notEqual((await t.preflight(b)).status,'available');
    assert.deepEqual(await t.preflight(group),{status:'available',start_volume_limit:.03,eligible_count:1,skipped_count:1});
    t.hooks.play=()=>{t.members.A.state='playing_group';ga.active_hubs=[one];ga.ready_hubs=[one];};
    const c=await t.connect(group);
    assert.equal(t.calls.length,0);
    c.send();
    await until(async()=> (await c.control()).status==='active');
    assert.equal((await c.control({volume:1})).volume,1);
    await sleep(550);
    assert.equal((await c.control()).volume,1);
    assert.equal(t.second.attributes.volume_level,.51);
    assert.deepEqual(t.calls,[['volume_set',[a],.03],['play_media',group,undefined],['volume_set',[a],1]]);
    t.members.A.state='playing_sound';ga.active_hubs=[];ga.ready_hubs=[];ga.priority_sound_hubs.push(one);
    assert.equal((await c.control({volume:0})).status,'volume_busy');
    assert.equal(t.calls.length,3);
    assert.equal((await c.control({action:'stop'})).status,'stopped');
    assert.notEqual((await t.preflight(group)).status,'available');
  },lan);
}
await scenario('mixed group cannot broadcast gain or bypass preflight from a raw sender',async t=>{
  t.g.attributes.offline_hubs=[t.g.attributes.selected_hubs[1]];t.members.B.state='offline';
  t.g.attributes.volume_level=.25;
  assert.notEqual((await t.preflight(group)).status,'available');
  t.g.attributes.volume_level=.02;
  assert.notEqual((await t.preflight(group,'')).status,'available');
  const c=await t.connect(group,'');const closed=once(c.ws,'close');c.send();await closed;
  assert.equal(t.calls.length,0);
},lan);
await scenario('delayed HA group diagnostics confirm the same individual without repeating play',async t=>{
  t.first.attributes.volume_level=.02;
  t.hooks.play=()=>{t.members.A.state='waiting_for_sync';setTimeout(()=>t.members.A.state='playing_individual',180);};
  await t.preflight();const c=await t.connect();c.send();
  await until(async()=> (await c.control()).status==='active');
  assert.deepEqual(t.calls,[['play_media',a,undefined]]);
},lan);
await scenario('unconfirmed playback requires new preflight, never a permanent lock or blind stop',async t=>{
  t.first.attributes.volume_level=.02;
  const before=structuredClone(t.first);
  t.hooks.play=()=>{Object.assign(t.first,before);t.members.A.state='idle';};
  await t.preflight();const c=await t.connect();
  const closed=once(c.ws,'close');c.send();await closed;
  assert.deepEqual(t.calls,[['play_media',a,undefined]]);
  assert.equal((await t.preflight()).status,'receiver_cooldown');
  assert.deepEqual(t.memberSwitch.calls,['turn_off','turn_on']);
  await sleep(2100);
  await assert.rejects(t.connect(),/403/);
  assert.equal((await t.preflight()).status,'available');
  t.hooks.play=null;
  const second=await t.connect();second.send();
  await until(async()=> (await second.control()).status==='active');
  assert.deepEqual(t.calls,[['play_media',a,undefined],['play_media',a,undefined]]);
},lan);
await scenario('a competing source during confirmation never receives a volume or stop command',async t=>{
  t.first.attributes.volume_level=.02;
  t.hooks.play=()=>{t.first.attributes.media_content_id='radio://other';};
  await t.preflight();const c=await t.connect();const closed=once(c.ws,'close');c.send();await closed;
  assert.deepEqual(t.calls,[['play_media',a,undefined]]);
  assert.deepEqual(t.memberSwitch.calls,['turn_off']);
},lan);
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
