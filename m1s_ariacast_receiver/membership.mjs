import {readFileSync,writeFileSync,renameSync} from 'node:fs';
import {setTimeout as delay} from 'node:timers/promises';
import {createHash} from 'node:crypto';

export const isSwitchId=id=>typeof id==='string' && /^switch\.[a-z0-9_]{1,248}$/.test(id);
const standardId=/(?:\.|_)include_in_m1s_media_group(?:_\d+)?$/;
const settleMs=300;
export class GroupSwitchError extends Error {}
const switchIds=(ids,entry)=>Object.keys(ids).filter(id=>isSwitchId(id)&&ids[id]===entry);

// Only inspect switches owned by the player's M1S config entry. A user can
// rename the entity ID independently of its display name and icon in HA.
function candidate(id,sw) {
  if(sw?.entity_id!==id)return null;
  const name=String(sw.attributes?.friendly_name??'').trim();
  const named=/(?:^|\s)Include in M1S Media Group$/i.test(name);
  const icon=sw.attributes?.icon==='mdi:speaker-multiple';
  const auto=standardId.test(id)||(named&&icon);
  if(!auto&&!named&&!icon)return null;
  return {id,name,auto,available:['on','off'].includes(sw.state)&&!!sw.last_changed};
}
export function groupSwitchOptions(ids,entry,byId) {
  const switches=switchIds(ids,entry).map(id=>candidate(id,byId.get(id))).filter(Boolean);
  const automatic=switches.filter(x=>x.auto);
  return {switches,autoSwitch:automatic.length===1?automatic[0].id:''};
}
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
const separate=c=>!selected(c) && c.member.ready_for_fanout!==true &&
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
export function createMembership({api,registry,context,log,path,canStart,configured=()=>''}) {
  const pending=new Map();
  if (path) {
    try {
      for (const r of JSON.parse(readFileSync(path,'utf8'))) {
        if (!isSwitchId(r.id) || !r.changed || !r.entry || !Number.isInteger(r.generation))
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
    if(!entry||ids[entity]!==entry)throw Error('M1S player registration changed');
    const manual=configured(entry);
    if(manual){
      if(!isSwitchId(manual)||ids[manual]!==entry)throw Error('Configured group switch no longer belongs to this hub');
      return manual;
    }
    const keys=switchIds(ids,entry);
    if(keys.length===1)return keys[0]; // readSwitch still verifies the role and state.
    const states=await Promise.all(keys.map(id=>api('/states/'+id)));
    if(states.some((sw,i)=>sw?.entity_id!==keys[i]))throw Error('Cannot verify M1S group switches');
    const {autoSwitch}=groupSwitchOptions(ids,entry,new Map(states.map(sw=>[sw.entity_id,sw])));
    if(!autoSwitch)throw Error('Missing or ambiguous M1S group switch, check M1S Cast settings');
    return autoSwitch;
  }
  async function readSwitch(entry,id) {
    const sw=await api('/states/'+id);
    const match=candidate(id,sw);
    if(!match?.available || (!match.auto&&configured(entry)!==id))
      throw Error('Group membership switch unavailable or unverified: '+id);
    return sw;
  }
  async function inspect(c) {
    if(c.kind!=='individual'||!selected(c))return null;
    try {
      const id=await identify(c.entity,c.entry);
      const sw=await readSwitch(c.entry,id);
      if(sw.state!=='on')throw Error('Group selection and switch disagree: '+id);
      return {id,changed:sw.last_changed};
    } catch (e) {throw new GroupSwitchError(c.entity+' - '+e.message);}
  }
  async function observe(entity,entry,id) {
    const [c,sw]=await Promise.all([context(entity,entry),readSwitch(entry,id)]);
    return {c,sw};
  }
  // Read every excluded hub before changing the first one. A disabled
  // destination may still have its own audio or a priority sound.
  async function inspectExclusion(entity,entry,expectedLabel,group){
    const c=await context(entity,entry);
    if(pending.has(entry)||blocked(c)||!selected(c)||label(c.member)!==expectedLabel||
       !sameGroup({group},c)||c.state.state!=='idle'||c.state.attributes.resume_after_reconnect!==false||
       !['idle','waiting_for_sync','playing_group'].includes(c.member.state)||
       (c.member.state==='playing_group'&&group.state!=='playing'))return null;
    const a=c.state.attributes;
    return {entry,entity,label:expectedLabel,groupSwitch:await inspect(c),
      generation:a.play_intent_generation,source:digest(a.media_content_id),volume:a.volume_level};
  }
  async function verifyExclusions(s){
    for(const r of s.groupLeases){
      if(!canStart(s)||pending.get(r.entry)!==r||await identify(r.entity,r.entry)!==r.id)return false;
      const {c,sw}=await observe(r.entity,r.entry,r.id);
      if(!canStart(s)||blocked(c)||!separate(c)||c.member.state!=='excluded'||
         label(c.member)!==r.label||sw.state!=='off'||sw.last_changed!==r.changed||
         c.state.state!=='idle'||c.state.attributes.resume_after_reconnect!==false||
         c.state.attributes.play_intent_generation!==r.generation||
         digest(c.state.attributes.media_content_id)!==r.source)return false;
    }
    return true;
  }
  async function detach(s,before,authorized,exclusion=null) {
    if (blocked(before)||pending.has(before.entry))return null;
    if (!selected(before))return !exclusion&&separate(before) ? before : null;
    // Selection, rather than a transient idle/waiting marker, determines whether
    // this session needs a switch change. Never claim a pre-existing exclusion.
    if (!Number.isInteger(before.group.attributes.media_intent_generation))return null;
    const id=await identify(before.entity,before.entry);
    const {c,sw}=await observe(before.entity,before.entry,id);
    const expected=exclusion?.groupSwitch??s.startOffer?.snapshot.groupSwitch;
    if(expected&&(expected.id!==id||expected.changed!==sw.last_changed))return null;
    if(!canStart(s)||blocked(c)||!selected(c)||sw.state!=='on'||!authorized(c)||
       !sameGroup(before,c)||!samePlayer(before,c))return null;
    if(c.group.state==='playing' && c.member.state==='playing_group' &&
       !c.group.attributes.ready_hubs.some(x=>x!==label(c.member)))return null;
    const a=c.state.attributes,ga=c.group.attributes;
    if(exclusion&&(c.entry!==exclusion.entry||c.entity!==exclusion.entity||label(c.member)!==exclusion.label||
       c.state.state!=='idle'||a.resume_after_reconnect!==false||a.play_intent_generation!==exclusion.generation||
       digest(a.media_content_id)!==exclusion.source||a.volume_level!==exclusion.volume||
       !['idle','waiting_for_sync','playing_group'].includes(c.member.state)))return null;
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
    if(exclusion){
      lease.forGroup=true;
      lease.label=exclusion.label;
      s.groupLeases.push(lease);
    }else s.lease=lease;
    pending.set(c.entry,lease);
    persist();
    log('Waiting for MP Group to release '+c.entity+' via '+id);
    let confirming=false;
    for(let n=0;n<21&&canStart(s);n++) {
      if(confirming&&await identify(c.entity,c.entry)!==id)return null;
      const after=await observe(c.entity,c.entry,id);
      const next=after.c;
      if(!canStart(s)||after.sw.state!=='off'||after.sw.last_changed!==lease.changed||
          blocked(next)||!samePlayer(c,next)||!sameGroup(c,next))return null;
      if(separate(next)&&next.member.state==='excluded'){
        // A group batch gets a shared settling interval and second check.
        if(confirming||exclusion){
          log('Detached from MP Group: '+c.entity+' via '+id);
          return next;
        }
        confirming=true;
        await delay(settleMs);
        continue;
      }
      if(confirming)return null;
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
        if(confirmations&&await identify(r.entity,r.entry)!==id)
          return done('Changed group switch, leaving it untouched');
        const {c,sw}=await observe(r.entity,r.entry,id);
        if(sw.state!=='off'||sw.last_changed!==r.changed)
          return done('Group switch changed in HA, respecting current selection');
        if(blocked(c))break;
        const a=c.state.attributes,ga=c.group.attributes;
        const gen=a.play_intent_generation;
        if(!separate(c)){confirmations=0;await delay(100);continue;}
        const ours=digest(a.media_content_id)===r.cast && gen===r.generation+1 &&
          ['playing','buffering'].includes(c.state.state) && a.resume_after_reconnect===true &&
          ['playing_individual','excluded'].includes(c.member.state);
        if(ours&&stopOwned){
          if(!await stopOwned(c))break;
          stopOwned=null;
          confirmations=0;
          continue;
        }
        if(c.state.state!=='idle'||a.resume_after_reconnect!==false){
          if(ours && n<10){confirmations=0;await delay(120);continue;}
          break;
        }
        if(gen<r.generation||gen>r.generation+2||
           (a.media_content_id && ![r.cast,r.source].includes(digest(a.media_content_id))))
          return done('Individual source changed, leaving membership untouched');
        if(!['idle','excluded','waiting_for_sync','playing_individual'].includes(c.member.state))break;
        if(r.forGroup){
          if(label(c.member)!==r.label||gen!==r.generation)
            return done('Excluded hub changed, leaving membership untouched');
          const idle=c.group.state==='idle'&&ga.resume_after_restart===false&&ga.source_rebuffering===false&&
            !ga.active_hubs.length&&!ga.ready_hubs.length;
          const original=r.groupState==='playing'&&c.group.state==='playing'&&
            ga.media_intent_generation===r.groupGeneration&&digest(ga.media_content_id)===r.groupSource;
          if(!idle&&!original){
            if(n<10&&(digest(ga.media_content_id)===r.cast||c.group.state==='idle')){
              confirmations=0;await delay(120);continue;
            }
            break;
          }
        }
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
  return {inspect,inspectExclusion,verifyExclusions,detach,restore,waiting:entry=>pending.has(entry),hasPending:()=>pending.size>0,
    async recover(){for(const r of [...pending.values()])await restore(r);}};
}
