import assert from 'node:assert/strict';
import {mkdtempSync,writeFileSync,existsSync,unlinkSync,rmdirSync} from 'node:fs';
import {join} from 'node:path';
import {tmpdir} from 'node:os';
import {setTimeout as delay} from 'node:timers/promises';
import {createReceiver} from './receiver.mjs';

const group='media_player.m1s_media_group',player='media_player.terasa',sw='switch.grup_gradina';
const second='media_player.balcon',other='switch.grup_balcon';
const create='/services/persistent_notification/create',dismiss='/services/persistent_notification/dismiss';
const rule={id:'hub:A',playerEntity:player,groupSwitch:sw,active:true,name:'Boxa de afară'};
const automatic={id:'hub:A',active:true,name:''};
async function until(check){
  for(let i=0;i<400;i++){if(check())return;await delay(5);}
  assert.fail('Timed out waiting for assignment scan');
}
async function scenario(label,run,{saved=rule,marker=false,intervalMs=36,confirmMs=18}={}){
  const dir=mkdtempSync(join(tmpdir(),'m1s-alerts-'));
  const file=join(dir,'settings.json'),path=join(dir,'alert');
  if(marker)writeFileSync(path,'1');
  writeFileSync(file,JSON.stringify([saved]));
  const entries={[player]:'A',[sw]:'A',[second]:'B',[other]:'B'};
  const members={A:{name:'Terasă',host:'192.0.2.1',state:'waiting_for_sync'},
    B:{name:'Balcon',host:'192.0.2.2',state:'idle'}};
  const ga={transport:'clocked_shared_pcm_timeline',selected_hubs:['Terasă@192.0.2.1','Balcon@192.0.2.2'],
    member_diagnostics_by_entry_id:members};
  const hub=entity_id=>({entity_id,state:'idle',attributes:{single_request_policy:'latest_request_wins',
    volume_apply_mode:'hub_alsa_softvol',play_intent_generation:9,volume_level:.02}});
  const toggle=entity_id=>({entity_id,state:'on',last_changed:'before',attributes:{
    friendly_name:'Aqara Include in M1S Media Group',icon:'mdi:speaker-multiple'}});
  const states={[group]:{entity_id:group,state:'idle',attributes:ga},[player]:hub(player),[sw]:toggle(sw),
    [second]:hub(second),[other]:toggle(other)};
  const calls=[],unexpected=[],hooks={},logs=[];
  let scans=0;
  const receiver=createReceiver({target_entity:group,receiver_name:'Test',stream_host:'127.0.0.1',
    sender_ip:'127.0.0.1',max_start_volume:.03,tcpPort:0,udpPort:0},{
    log:m=>logs.push(m),editor:{bind:'127.0.0.1',peer:'127.0.0.1',port:0,path:file},
    alerts:{path,startupMs:12,intervalMs,confirmMs,editMs:5},
    api:async(route,data)=>{
      if(route==='/template')return structuredClone(entries);
      if(route==='/states'){
        scans++;
        if(hooks.down)throw Error('HA offline');
        if(hooks.wait)await hooks.wait;
        return structuredClone(Object.values(states));
      }
      if(route!==create&&route!==dismiss){unexpected.push(route);throw Error('Unexpected service');}
      if(hooks.fail){hooks.fail=false;throw Error('HA notification service not ready');}
      calls.push({route,...data});
      return [];
    }});
  try{
    const {admin}=await receiver.listen(),url='http://127.0.0.1:'+admin+'/settings';
    const save=async update=>{
      const {revision}=await (await fetch(url)).json();
      const result=await fetch(url,{method:'POST',headers:{'Content-Type':'application/json','X-M1S-Revision':revision},
        body:JSON.stringify([update])});
      assert.equal(result.status,200);
    };
    const waitScans=n=>{const target=scans+n;return until(()=>scans>=target);};
    const waitCalls=n=>until(()=>calls.length>=n);
    await run({members,ga,entries,states,hub,toggle,calls,waitScans,waitCalls,save,path,hooks,logs});
    assert.deepEqual(unexpected,[]);
    assert.ok(calls.every(c=>c.notification_id==='m1s_ariacast_assignments'));
    console.log('PASS '+label);
  }finally{
    await receiver.close();
    for(const f of [file,path])if(existsSync(f))unlinkSync(f);
    rmdirSync(dir);
  }
}

await scenario('different names, normal exclusion and transient outage do not raise a mismatch',async t=>{
  t.states[sw].state='off';t.ga.selected_hubs.shift();t.members.A.state='excluded';
  await t.waitScans(2);
  t.states[sw].state='on';
  await t.waitScans(1);
  t.states[sw].state='off';t.states[player].state='unavailable';
  await t.waitScans(3);
  assert.deepEqual(t.calls,[]);
});
await scenario('both saved IDs moved to another hub, suggestions, single update and automatic dismissal',async t=>{
  t.entries[player]=t.entries[sw]='B';
  const p='media_player.terasa_nou',s='switch.grup_terasa';
  t.entries[p]=t.entries[s]='A';t.states[p]=t.hub(p);t.states[s]=t.toggle(s);
  await t.waitScans(1);assert.deepEqual(t.calls,[]);
  await t.waitCalls(1);
  const first=t.calls[0];
  assert.equal(first.route,create);
  for(const name of ['Boxa de afară','Terasă','192.0.2.1','Balcon',player,sw,p,s,'Comutator de grup','Media player'])
    assert.ok(first.message.includes(name),first.message);
  assert.ok(existsSync(t.path));
  await t.waitScans(3);assert.equal(t.calls.length,1);
  t.entries[sw]='A';
  await t.waitCalls(2);
  assert.equal(t.calls[1].route,create);
  assert.ok(!t.calls[1].message.includes(sw));
  t.entries[player]='A';
  await t.waitCalls(3);
  assert.deepEqual(t.calls[2],{route:dismiss,notification_id:first.notification_id});
  assert.equal(existsSync(t.path),false);
  await t.waitScans(2);assert.equal(t.calls.length,3);
});
await scenario('Auto reports multiple player candidates and missing switch in one alert',async t=>{
  const extra='media_player.vara';
  t.entries[extra]='A';t.states[extra]=t.hub(extra);
  delete t.states[other];delete t.entries[other];
  await t.waitCalls(1);
  const message=t.calls[0].message;
  for(const name of ['Terasă',player,extra,'mai multe','Balcon','Comutator de grup'])assert.ok(message.includes(name));
  assert.equal(t.calls.length,1);
},{saved:automatic});
await scenario('missing configured ID clears promptly after correcting the assignment in the editor',async t=>{
  delete t.entries[player];delete t.states[player];
  t.entries['media_player.nou']='A';t.states['media_player.nou']=t.hub('media_player.nou');
  await t.waitCalls(1);
  assert.match(t.calls[0].message,/ID-ul salvat nu mai există/);
  await t.save({...rule,playerEntity:'media_player.nou'});
  await t.waitCalls(2);
  assert.equal(t.calls[1].route,dismiss);
},{intervalMs:60000});
await scenario('an unchecked selected hub still needs a working switch, an unused hub is ignored',async t=>{
  t.states[sw].state='off';
  await t.waitCalls(1);
  assert.match(t.calls[0].message,/off.*în grup/);
  t.ga.selected_hubs.shift();delete t.states[player];delete t.states[sw];
  await t.waitCalls(2);assert.equal(t.calls[1].route,dismiss);
},{saved:{...rule,active:false}});
await scenario('HA errors, priority sounds and offline members never clear a known mismatch',async t=>{
  t.states[player].attributes={};t.hooks.fail=true;
  await t.waitCalls(1);
  assert.ok(t.logs.some(x=>x.includes('notification service not ready')));
  assert.match(t.calls[0].message,/compatibil/);
  t.hooks.down=true;
  await t.waitScans(2);
  t.hooks.down=false;t.states[player]=t.hub(player);
  t.members.A.state='offline';await t.waitScans(2);
  t.members.A.state='playing_sound';await t.waitScans(2);
  assert.equal(t.calls.length,1);
  t.members.A.state='idle';await t.waitCalls(2);
  assert.equal(t.calls[1].route,dismiss);
});
await scenario('startup clears stale own alert only after a healthy confirmation',async t=>{
  t.members.A.state='offline';await t.waitScans(3);
  assert.deepEqual(t.calls,[]);
  t.members.A.state='idle';
  await t.waitCalls(1);assert.equal(t.calls[0].route,dismiss);
  assert.equal(existsSync(t.path),false);
},{marker:true});
await scenario('automatic lookup accepts unrelated names and eligible ID changes, even with no app open',async t=>{
  t.entries['media_player.pavilion']='A';
  t.states['media_player.pavilion']=t.hub('media_player.pavilion');
  delete t.entries[player];delete t.states[player];
  await t.waitScans(3);assert.deepEqual(t.calls,[]);
  delete t.entries['media_player.pavilion'];delete t.states['media_player.pavilion'];
  await t.waitCalls(1);
  assert.match(t.calls[0].message,/Terasă.*\n- Media player .*nicio entitate/);
  assert.ok(!t.calls[0].message.includes('Comutator de grup'));
},{saved:automatic});
await scenario('retired switch ID includes precise switch and a valid suggested replacement',async t=>{
  delete t.states[sw];delete t.entries[sw];
  const replacement='switch.terasa_nou';
  t.entries[replacement]='A';t.states[replacement]=t.toggle(replacement);
  await t.waitCalls(1);
  assert.ok(t.calls[0].message.includes(sw));
  assert.ok(t.calls[0].message.includes(replacement));
  assert.ok(!t.calls[0].message.includes('Media player'));
});
await scenario('disconnected group switch role is reported with the exact entity ID',async t=>{
  t.states[sw].attributes={friendly_name:'Alt rol'};
  await t.waitCalls(1);
  assert.ok(t.calls[0].message.includes(sw));
  assert.match(t.calls[0].message,/rolul de comutator/);
});
await scenario('offline or priority-only hubs generate no new assignment alerts',async t=>{
  delete t.states[player];delete t.states[sw];t.members.A.state='offline';
  await t.waitScans(2);
  t.members.A.state='playing_sound';await t.waitScans(2);
  assert.deepEqual(t.calls,[]);
});
