import {readFileSync,writeFileSync,renameSync} from 'node:fs';
import {setTimeout as delay} from 'node:timers/promises';
import {createHash} from 'node:crypto';

const switchId=/^switch\.[a-z0-9_]*include_in_m1s_media_group(?:_\d+)?$/;
const label=m=>m.name+'@'+m.host;
const digest=value=>createHash('sha256').update(String(value??'')).digest('hex');
const selected=c=>c.group.attributes.selected_hubs.includes(label(c.member));
const blocked=c=>{
  const a=c.group.attributes;
  return !c.member?.name || !c.member.host ||
    !['selected_hubs','priority_sound_hubs','offline_hubs','active_hubs','ready_hubs'].every(k=>Array.isArray(a[k])) ||
    Object.values(a.member_diagnostics_by_entry_id).filter(m=>label(m)===label(c.member)).length!==1 ||
    a.offline_hubs.includes(label(c.member)) || a.priority_sound_hubs.includes(label(c.member)) ||
    ['offline','playing_sound'].includes(c.member.state) || ['unknown','unavailable'].includes(c.state.state);
};
const separate=c=>!selected(c) &&
  !c.group.attributes.active_hubs.includes(label(c.member)) &&
  !c.group.attributes.ready_hubs.includes(label(c.member));
const samePlayer=(before,after)=>before.entry===after.entry && before.entity===after.entity &&
  before.state.state===after.state.state &&
  ['play_intent_generation','media_content_id','resume_after_reconnect','volume_level']
    .every(k=>before.state.attributes[k]===after.state.attributes[k]);
const sameGroup=(before,after)=>before.group.state===after.group.state &&
  ['media_intent_generation','media_content_id','resume_after_restart','source_rebuffering']
    .every(k=>before.group.attributes[k]===after.group.attributes[k]);

// MP Group in 0.37.43 can keep an individual suspended even with an idle
// group. Use its own membership switch, never a stop on the whole group.
export function createMembership({api,registry,context,log,path,canStart}) {
  const pending=new Map();
  if (path) {
    try {
      for (const r of JSON.parse(readFileSync(path,'utf8'))) {
        if (!switchId.test(r.id) || !r.changed || !r.entry || !Number.isInteger(r.generation))
          throw Error('Invalid saved group membership');
        pending.set(r.entry,r);
      }
    } catch (e) { if(e.code!=='ENOENT')throw e; }
  }
  function persist() {
    if(!path)return;
    writeFileSync(path+'.new',JSON.stringify([...pending.values()]),{mode:0o600});
    renameSync(path+'.new',path);
  }
  async function identify(entity,entry) {
    const ids=await registry();
    const matches=Object.keys(ids).filter(k=>switchId.test(k)&&ids[k]===entry);
    if(ids[entity]!==entry || matches.length!==1)throw Error('Missing or ambiguous M1S group switch');
    return matches[0];
  }
  async function observe(entity,entry,id) {
    const [c,sw]=await Promise.all([context(entity,entry),api('/states/'+id)]);
    if(sw?.entity_id!==id || !['on','off'].includes(sw.state) || !sw.last_changed)
      throw Error('Group membership switch unavailable');
    return {c,sw};
  }
  async function detach(s,before,authorized) {
    if (blocked(before)||pending.has(before.entry))return null;
    if (!selected(before))return separate(before) ? before : null;
    // A normal idle member can be claimed directly by the integration.
    // Only the suspended waiting marker or an approved live group member
    // needs a temporary change to its inclusion switch.
    if(before.member.state==='idle' && before.group.state==='idle' &&
       before.group.attributes.resume_after_restart===false &&
       !before.group.attributes.active_hubs.length && !before.group.attributes.ready_hubs.length)return before;
    if(before.member.state==='playing_individual')return before;
    if (!Number.isInteger(before.group.attributes.media_intent_generation))return null;
    const id=await identify(before.entity,before.entry);
    const {c,sw}=await observe(before.entity,before.entry,id);
    if(!canStart(s)||blocked(c)||!selected(c)||sw.state!=='on'||!authorized(c)||
       !sameGroup(before,c)||!samePlayer(before,c))return null;
    if(c.group.state==='playing' && c.member.state==='playing_group' &&
       !c.group.attributes.ready_hubs.some(x=>x!==label(c.member)))return null;
    const a=c.state.attributes,ga=c.group.attributes;
    const lease={id,entry:c.entry,entity:c.entity,generation:a.play_intent_generation,
      source:digest(a.media_content_id),cast:digest(s.url),groupSource:digest(ga.media_content_id),
      groupGeneration:ga.media_intent_generation,groupState:c.group.state};
    // The HA service response is the receipt for *our* on -> off transition.
    // A cached or manually changed off state is never permission to turn on.
    const result=await api('/services/switch/turn_off',{entity_id:id});
    const receipt=Array.isArray(result)&&result.find(x=>x.entity_id===id&&x.state==='off');
    if(!receipt?.last_changed||receipt.last_changed===sw.last_changed)
      throw Error('No receipt for group detach; check membership in HA');
    lease.changed=receipt.last_changed;
    s.lease=lease;
    pending.set(c.entry,lease);
    persist();
    for(let n=0;n<12&&canStart(s);n++) {
      const after=await observe(c.entity,c.entry,id);
      const next=after.c;
      if(!canStart(s)||after.sw.state!=='off'||after.sw.last_changed!==lease.changed||
          blocked(next)||!samePlayer(c,next)||!sameGroup(c,next))return null;
      if(separate(next)&&next.member.state==='excluded'){
        log('Detached from MP Group: '+c.entity);
        return next;
      }
      await delay(100);
    }
    return null;
  }

  // Verify a fresh off timestamp and an idle, unclaimed individual twice.
  // Never attach someone else's media to a group, or undo a manual edit.
  async function restore(r,stopOwned) {
    if(pending.get(r.entry)!==r)return;
    const done=reason=>{
      log(reason+': '+r.entity);
      pending.delete(r.entry);
      persist();
    };
    try {
      const id=await identify(r.entity,r.entry);
      if(id!==r.id)return done('Changed group switch, leaving it untouched');
      let confirmations=0;
      for(let n=0;n<12;n++){
        const {c,sw}=await observe(r.entity,r.entry,id);
        if(sw.state!=='off'||sw.last_changed!==r.changed)
          return done('Group switch changed in HA, respecting current selection');
        if(blocked(c))break;
        const a=c.state.attributes,ga=c.group.attributes;
        const gen=a.play_intent_generation;
        if(!separate(c)){confirmations=0;await delay(100);continue;}
        const ours=digest(a.media_content_id)===r.cast && gen===r.generation+1 &&
          ['playing','buffering'].includes(c.state.state) && a.resume_after_reconnect===true &&
          c.member.state==='playing_individual';
        if(ours&&stopOwned){
          if(!await stopOwned(c))break;
          stopOwned=null;
          confirmations=0;
          continue;
        }
        if(c.state.state!=='idle'||a.resume_after_reconnect!==false){
          if(ours && n<5){await delay(120);continue;}
          break;
        }
        if(gen<r.generation||gen>r.generation+2||
           (a.media_content_id && ![r.cast,r.source].includes(digest(a.media_content_id))))
          return done('Individual source changed, leaving membership untouched');
        if(!['idle','excluded','waiting_for_sync','playing_individual'].includes(c.member.state))break;
        if(c.group.state!=='idle'||ga.resume_after_restart!==false){
          if(r.groupState!=='playing'||c.group.state!=='playing'||ga.resume_after_restart!==true||
             ga.media_intent_generation!==r.groupGeneration||digest(ga.media_content_id)!==r.groupSource||
             ga.source_rebuffering!==false)break;
        }
        if(++confirmations<2)continue;
        await api('/services/switch/turn_on',{entity_id:id});
        for(let i=0;i<10;i++){
          const after=await observe(r.entity,r.entry,id);
          if(after.sw.state==='on'&&selected(after.c))return done('Restored to MP Group');
          await delay(100);
        }
        break;
      }
      log('Group return deferred, target not safe: '+r.entity);
    } catch(err) {log('Group return pending: '+r.entity+' ('+err.message+')');}
  }
  return {detach,restore,waiting:entry=>pending.has(entry),hasPending:()=>pending.size>0,
    async recover(){for(const r of [...pending.values()])await restore(r);}};
}
