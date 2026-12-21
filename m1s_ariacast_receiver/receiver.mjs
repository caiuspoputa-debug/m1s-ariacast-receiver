import { createServer } from 'node:http';
import { createSocket } from 'node:dgram';
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { isIP } from 'node:net';
import { readFileSync, writeFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';
import { isDeepStrictEqual } from 'node:util';
import { setTimeout as delay } from 'node:timers/promises';
import { WebSocketServer } from 'ws';
import { createSettings, validEntity } from './settings.mjs';
import { createAssignmentAlerts } from './assignment-alerts.mjs';
import { createMembership, groupSwitchOptions, GroupSwitchError } from './membership.mjs';

const FRAME_BYTES = 3840;
const MAX_PENDING = 250;
const MAX_START_PENDING = 750;
const TAKEOVER_TTL_MS = 90000;

const memberLabel = m => m.name + '@' + m.host;

// Only skip an offline or priority receiver when both HA diagnostics agree.
// The receiver additionally isolates unchecked members before group playback.
function groupPlan(state) {
  const a = state.attributes ?? {};
  const selected = a.selected_hubs;
  const diagnostics = a.member_diagnostics_by_entry_id;
  if (!Array.isArray(selected) || !selected.length || new Set(selected).size !== selected.length ||
      !diagnostics || Object.keys(diagnostics).length < selected.length ||
      !['offline_hubs','priority_sound_hubs','active_hubs','ready_hubs','individual_hubs']
        .every(k => Array.isArray(a[k])) || a.individual_hubs.length) return null;
  const skip = new Set([...a.offline_hubs, ...a.priority_sound_hubs]);
  if (skip.size) {
    const members = Object.values(diagnostics);
    if (skip.size !== a.offline_hubs.length + a.priority_sound_hubs.length ||
        members.some(m => !m?.name || !m.host) ||
        new Set(members.map(memberLabel)).size !== members.length ||
        !selected.every(label => members.some(m => memberLabel(m) === label)) ||
        !sameMembers(a.offline_hubs,members.filter(m => m.state==='offline').map(memberLabel)) ||
        !sameMembers(a.priority_sound_hubs,members.filter(m => m.state==='playing_sound').map(memberLabel)) ||
        [...a.ready_hubs,...a.active_hubs].some(label => skip.has(label))) return null;
  } else if (Object.values(diagnostics).some(m => ['playing_sound','offline'].includes(m?.state))) return null;
  const eligible = selected.filter(label => !skip.has(label));
  if (!eligible.length) return null;
  return {eligible, skipped:selected.filter(label => skip.has(label)).sort()};
}

function playableHub(state, member) {
  return !!state && ['idle','playing','paused','buffering'].includes(state.state) &&
    individualContract(state) && ['idle','excluded','waiting_for_sync','playing_group','playing_individual'].includes(member?.state);
}

function displayName(state) {
  const name=state.attributes?.friendly_name || state.entity_id;
  if (!/^Aqara M1S Zigbee Router\b/i.test(name)) return name;
  // Some HA installations put the same product prefix before every room.
  return name.replace(/^Aqara M1S Zigbee Router\b/i,'')
    .replace(/\s*-?\s*\b(?:\d{1,3}\.){3}\d{1,3}\b/g,' ')
    .replace(/\s*Media Player\s*$/i,'').trim() || name;
}

function idleGroupTransport(state) {
  const a = state.attributes ?? {};
  return state.state === 'idle' &&
    a.transport === 'clocked_shared_pcm_timeline' &&
    a.resume_after_restart === false &&
    a.source_rebuffering === false &&
    ['active_hubs', 'ready_hubs'].every(key => Array.isArray(a[key]) && !a[key].length);
}

function safeGroup(state, options) {
  const a = state.attributes ?? {};
  // Releasing an individual player marks its member waiting_for_sync even
  // when the group has no transport. Such a marker is not a live reservation.
  return idleGroupTransport(state) && groupPlan(state) !== null &&
    Array.isArray(a.waiting_for_sync) &&
    Number.isInteger(a.media_intent_generation) &&
    Number.isFinite(a.volume_level) && a.volume_level >= 0 &&
    a.volume_level <= options.max_start_volume;
}

function sameMembers(first, second) {
  if (!Array.isArray(first) || !Array.isArray(second) || first.length !== second.length)
    return false;
  const sortedSecond = [...second].sort();
  return [...first].sort().every((member, index) => member === sortedSecond[index]);
}

// Only an intact group playback can be intentionally replaced.
function safeTakeover(state, options) {
  const a = state.attributes ?? {};
  const plan = groupPlan(state);
  return state.state === 'playing' &&
    a.transport === 'clocked_shared_pcm_timeline' &&
    a.resume_after_restart === true &&
    a.source_rebuffering === false &&
    plan !== null && Array.isArray(a.waiting_for_sync) && !a.waiting_for_sync.length &&
    sameMembers(plan.eligible, a.active_hubs) &&
    sameMembers(plan.eligible, a.ready_hubs) &&
    typeof a.media_content_id === 'string' && a.media_content_id.length > 0 &&
    Number.isInteger(a.media_intent_generation) &&
    Number.isFinite(a.volume_level) && a.volume_level >= 0 &&
    a.volume_level <= options.max_start_volume;
}

function matchesTakeover(state, authority, options) {
  const a = state.attributes ?? {};
  return Date.now() <= authority.expires && safeTakeover(state, options) &&
    a.media_content_id === authority.mediaId &&
    a.media_intent_generation === authority.generation &&
    sameMembers(a.selected_hubs, authority.members) &&
    sameMembers(groupPlan(state).eligible, authority.eligible);
}

class PlayerMappingError extends Error {}

function individualContract(state) {
  const a = state.attributes ?? {};
  return a.single_request_policy === 'latest_request_wins' &&
    a.volume_apply_mode === 'hub_alsa_softvol' &&
    Number.isInteger(a.play_intent_generation) &&
    Number.isFinite(a.volume_level);
}

// Being excluded from the group does not exclude an individual cast.
// Check the exact member, not the room name alone.
function outsideGroup(group,member) {
  const a=group?.attributes;
  if(!a || !member?.name || !member.host || member.ready_for_fanout===true) return false;
  const label=memberLabel(member);
  return Object.values(a.member_diagnostics_by_entry_id??{}).filter(m=>m && memberLabel(m)===label).length===1 &&
    ['selected_hubs','active_hubs','ready_hubs','offline_hubs','priority_sound_hubs']
      .every(k=>Array.isArray(a[k])&&!a[k].includes(label));
}
function protectedMember(c) {
  const a=c.group.attributes;
  return ['playing_sound','offline'].includes(c.member.state) ||
    ['priority_sound_hubs','offline_hubs'].some(k=>!Array.isArray(a[k])||a[k].includes(memberLabel(c.member)));
}

function individualStart(context, options) {
  const { state, member, group } = context;
  const a = state.attributes ?? {};
  // 0.37.43 clears the intent on stop but only updates the member marker
  // for selected players. An already excluded idle player can retain it.
  const staleExcluded=member.state==='playing_individual' && outsideGroup(group,member);
  return individualContract(state) && state.state === 'idle' && !protectedMember(context) &&
    a.resume_after_reconnect === false &&
    a.volume_level >= 0 && a.volume_level <= options.max_start_volume &&
    (member.state==='idle' || member.state==='excluded' && outsideGroup(group,member) || staleExcluded ||
      member.state === 'waiting_for_sync' && idleGroupTransport(group));
}

function individualTakeover(context, options) {
  const { state, group, member } = context;
  const a = state.attributes ?? {};
  if (protectedMember(context) || !individualContract(state) || a.volume_level < 0 ||
      a.volume_level > options.max_start_volume)
    return null;
  if (state.state === 'playing' && a.resume_after_reconnect === true &&
      member.state === 'playing_individual' && typeof a.media_content_id === 'string')
    return { kind: 'individual', mediaId: a.media_content_id, generation: a.play_intent_generation,
      title: a.media_title || 'Sursa individuală actuală' };
  const ga = group.attributes ?? {};
  if (state.state === 'idle' && a.resume_after_reconnect === false &&
      member.state === 'playing_group' && group.state === 'playing' &&
      ga.resume_after_restart === true && ga.source_rebuffering === false &&
      typeof ga.media_content_id === 'string' && Number.isInteger(ga.media_intent_generation))
    return { kind: 'group_member', mediaId: ga.media_content_id, generation: ga.media_intent_generation,
      individualGeneration: a.play_intent_generation,
      title: (ga.media_title || 'MP Group') + ' (doar acest hub)' };
  return null;
}

function individualMatches(context, authority, options) {
  const proposal = individualTakeover(context, options);
  return proposal !== null && Date.now() <= authority.expires &&
    proposal.kind === authority.kind && proposal.mediaId === authority.mediaId &&
    proposal.generation === authority.generation &&
    proposal.individualGeneration === authority.individualGeneration &&
    context.entry === authority.entry;
}

export function createReceiver(options, { api, log = console.log, editor, membershipPath, alerts } = {}) {
  const { target_entity: groupTarget, receiver_name: name, stream_host: host,
    sender_ip: sender, max_start_volume: maxVolume } = options;
  const maxControlVolume = options.max_control_volume ?? 0.1;
  const receiverId = options.receiver_id ?? randomUUID();
  if (isIP(host) !== 4 || (sender && isIP(sender) !== 4) ||
      !validEntity(groupTarget) ||
      !Number.isFinite(maxControlVolume) || maxControlVolume < 0 || maxControlVolume > 1 ||
      !Number.isFinite(maxVolume) || maxVolume < 0 || maxVolume > 0.1)
    throw Error('Invalid receiver configuration');
  const tcpPort = options.tcpPort ?? 12889;
  const udpPort = options.udpPort ?? 12888;
  const bind = options.bind ?? host;
  const socketServer = new WebSocketServer({ noServer: true, maxPayload: 8192 });
  const udp = createSocket('udp4');
  let session = null;
  let needsPreflight = false;
  let restartOffer = null;
  let cooldown = 0;
  const recentReleases = new Map();
  function pruneReleases() {
    for (const [id,r] of recentReleases) if(r.until<=Date.now())recentReleases.delete(id);
  }
  let stopping = false;
  let takeoverOffer = null;
  let startOffer = null;
  const peer = req => req.socket.remoteAddress?.replace(/^::ffff:/, '');
  // An installation UUID correlates preflight and audio. It is not a
  // credential and can never authorize takeover on an open LAN.
  const installation = req => /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/.test(req.headers['x-m1s-device'] ?? '')
    ? req.headers['x-m1s-device'] : null;
  const deviceFor = req => (sender || options.allow_lan_safe_start === true) && permitted(peer(req)) ? installation(req) : null;
  const takeoverEnabled = Boolean(sender) && options.allow_takeover !== false;
  const sameLan = ip => isIP(ip ?? '') === 4 && ip.startsWith(host.split('.').slice(0, 3).join('.') + '.');
  const permitted = ip => sender ? ip === sender : sameLan(ip);
  const current = s => session === s && !s.closed && !stopping;
  const membership=createMembership({api,registry,context,log,path:membershipPath,
    configured:entry=>settings?.groupSwitch(entry)??'',
    canStart:s=>current(s)&&!s.detached});
  let recovery=null, recoveryTimer;
  function recover() {
    if(stopping || session || recovery || !membership.hasPending())return;
    recovery=membership.recover().catch(e=>log('Membership check failed: '+e.message))
      .finally(()=>{recovery=null;});
    return recovery;
  }
  const getState = entity => api('/states/' + entity);
  const settings=editor && createSettings(editor,{
    catalog:async()=>(await readCatalog()).rows, busy:()=>!!session||!!recovery||stopping,
    invalidate:()=>{
      takeoverOffer=null;startOffer=null;restartOffer=null;
      log('M1S player settings saved');
      assignmentAlerts?.changed();
    }
  });
  const assignmentAlerts=settings&&createAssignmentAlerts({
    api,settings,log,read:readCatalog,paused:()=>!!(stopping||recovery||session?.starting||
      session?.cleanup||session?.userStopping),...alerts
  });
  const enabled=entry=>settings?.active('hub:'+entry)!==false;
  const exclusions=state=>settings?settings.groupExclusions(state):[];
  function groupBlocked(state,playing=false){
    const omit=exclusions(state);
    if(!omit)return true;
    if(!omit.length)return false;
    if(playing)return true;
    return !groupPlan(state)?.eligible.some(label=>!omit.some(x=>x.label===label));
  }
  const blocked=c=>c.kind==='group' ? groupBlocked(c.state,session?.entity===groupTarget&&session.requested) : !enabled(c.entry) ||
    (membership.waiting(c.entry) && session?.lease?.entry!==c.entry);

  // Resolve by HA config entry, independent of room names, aliases and IPs.
  // Keep the full set for editing, but expose a single verified ID per hub
  // to discovery, direct playback, membership checks and group volume.
  function playerBindings(entries) {
    const bindings=new Map(),claimed=new Map();
    for(const entry of new Set(Object.values(entries))){
      if(typeof entry!=='string'||!entry)continue;
      const manual=settings?.playerEntity(entry)||'';
      bindings.set(entry,{ids:[],manual});
      if(manual)claimed.set(manual,entry);
    }
    for(const [id,entry] of Object.entries(entries)){
      if(id===groupTarget || !validEntity(id) || !bindings.has(entry))continue;
      if(claimed.has(id)&&claimed.get(id)!==entry)continue;
      bindings.get(entry).ids.push(id);
    }
    for(const binding of bindings.values()){
      const {ids,manual}=binding;
      binding.autoPlayer=ids.length===1?ids[0]:'';
      binding.entity=manual?(ids.includes(manual)?manual:''):binding.autoPlayer;
    }
    return bindings;
  }
  async function readCatalog() {
    const [entries,states]=await Promise.all([registeredEntities(),api('/states')]);
    const bindings=playerBindings(entries);
    const byId=new Map(states.map(s=>[s.entity_id,s]));
    const group=byId.get(groupTarget);
    const a=group?.attributes;
    if(a?.transport!=='clocked_shared_pcm_timeline'||!Array.isArray(a.selected_hubs)||!a.member_diagnostics_by_entry_id)
      throw Error('M1S unavailable');
    const rows=Object.entries(a.member_diagnostics_by_entry_id).map(([entry,m])=>{
      const {entity='',ids=[],autoPlayer=''}=bindings.get(entry)??{};
      const players=ids.map(id=>{
        const p=byId.get(id);
        return {id,name:p?.attributes?.friendly_name||id,available:!!p&&individualContract(p)&&
          ['idle','playing','paused','buffering'].includes(p.state)};
      });
      const state=byId.get(entity);
      const label=state && state.attributes?.friendly_name ? displayName(state) : m.name;
      const status=m.state==='playing_sound'?'Sunet prioritar':m.state==='offline'?'Indisponibil':
        !entity&&ids.length?'Alege entitatea':!state?'Fără player în HA':!playableHub(state,m)?'Indisponibil':
        m.state==='playing_individual'||m.state==='playing_group'?'În redare':'Disponibil';
      return {id:'hub:'+entry,entity,players,autoPlayer,host:m.host,label:label||m.host,status,selected:a.selected_hubs.includes(memberLabel(m)),
        ...groupSwitchOptions(entries,entry,byId),returnPending:membership.waiting(entry)};
    }).sort((x,y)=>x.label.localeCompare(y.label,'ro'));
    rows.unshift({id:'group',entity:groupTarget,label:'Grup M1S',status:a.selected_hubs.length+' huburi selectate în HA'});
    return {rows,entries,byId,members:a.member_diagnostics_by_entry_id};
  }
  async function registeredEntities() {
    return api('/template', {template:
      "{% set ns = namespace(items=[]) %}{% for e in integration_entities('aqara_m1s_zigbee_router') if e.startswith('media_player.') or e.startswith('switch.') %}{% set ns.items = ns.items + [[e, config_entry_id(e)]] %}{% endfor %}{{ dict(ns.items) | to_json }}"});
  }
  async function registry() {
    const entries=await registeredEntities();
    const bindings=playerBindings(entries);
    return Object.fromEntries(Object.entries(entries).filter(([id,entry])=>
      !validEntity(id)||id===groupTarget||bindings.get(entry)?.entity===id));
  }
  // An excluded player's diagnostic can remain playing_individual after
  // Stop. Only clear our own expired, stopped streams in this local view.
  // HA receives no edits. Recheck on every group ownership or start read.
  async function checkedGroup() {
    const state=await getState(groupTarget);
    const a=state.attributes;
    if(!Array.isArray(a?.individual_hubs)||!a.individual_hubs.length)return state;
    const members=Object.entries(a.member_diagnostics_by_entry_id??{});
    const stale=[];
    for(const label of a.individual_hubs){
      const matches=members.filter(([,m])=>m?.state==='playing_individual' && memberLabel(m)===label);
      if(matches.length!==1||!outsideGroup(state,matches[0][1]))return state;
      stale.push(matches[0][0]);
    }
    const ids=await registry();
    const players=[];
    for(const entry of stale){
      const matches=Object.keys(ids).filter(id=>validEntity(id)&&id!==groupTarget&&ids[id]===entry);
      if(matches.length!==1)return state;
      players.push(matches[0]);
    }
    const actual=await Promise.all(players.map(getState));
    if(!actual.every((p,i)=>p?.entity_id===players[i]&&individualContract(p)&&p.state==='idle'&&
       p.attributes.resume_after_reconnect===false&&expiredUrl(p.attributes.media_content_id)))return state;
    const latest=await getState(groupTarget);
    const b=latest.attributes;
    if(state.state!==latest.state||a.media_intent_generation!==b.media_intent_generation||
       !sameMembers(a.individual_hubs,b.individual_hubs)||stale.some(entry=>{
         const m=b.member_diagnostics_by_entry_id?.[entry];
         return m?.state!=='playing_individual'||!b.individual_hubs.includes(memberLabel(m))||!outsideGroup(latest,m);
       }))return latest;
    return {...latest,attributes:{...b,individual_hubs:[]}};
  }
  async function context(entity, entry = null) {
    if (!validEntity(entity)) throw Error('Invalid destination');
    if (entity === groupTarget) return {kind:'group', entity, state:await checkedGroup()};
    if (!entry || settings?.playerEntity(entry)) {
      const entries = await registry();
      if(!entries?.[entity] || (entry && entries[entity]!==entry))
        throw new PlayerMappingError('Check M1S player assignment for '+entity);
      entry = entries?.[entity];
    }
    if (typeof entry !== 'string' || !entry) throw Error('Destination is not an M1S integration player');
    const [state, group] = await Promise.all([getState(entity), getState(groupTarget)]);
    const member = group.attributes?.member_diagnostics_by_entry_id?.[entry];
    if (state?.entity_id!==entity || !individualContract(state) || group.attributes?.transport !== 'clocked_shared_pcm_timeline' || !member)
      throw Error('Destination membership could not be verified');
    return {kind:'individual', entity, entry, state, group, member};
  }
  const generation = c => c.kind === 'group'
    ? c.state.attributes?.media_intent_generation : c.state.attributes?.play_intent_generation;
  // An old single-use AriaCast URL cannot receive more audio after its session
  // closes. HA may nevertheless retain buffering and resume_after_reconnect.
  // Recover only that failed source on an explicit request for this same hub.
  function expiredUrl(mediaId) {
    if (typeof mediaId !== 'string') return false;
    try {
      const url = new URL(mediaId);
      const origin = 'http://' + host + ':' + http.address().port;
      return url.origin === origin && !url.search && !url.hash && !url.username && !url.password &&
        /^\/audio\/ariacast\/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\/\d+$/.test(url.pathname) &&
        url.href !== session?.url;
    } catch { return false; }
  }
  function expiredIndividual(c, limits = options) {
    if (c.kind !== 'individual') return false;
    const a = c.state.attributes ?? {};
    return c.state.state === 'buffering' && individualContract(c.state) &&
      !protectedMember(c) && (c.member.state === 'playing_individual' ||
        c.member.state==='excluded' && outsideGroup(c.group,c.member)) && a.resume_after_reconnect === true &&
      a.last_failure_kind === 'source_unavailable' && a.media_content_id === a.last_media_id &&
      a.volume_level >= 0 && a.volume_level <= limits.max_start_volume &&
      expiredUrl(a.media_content_id);
  }
  // The actual failed group state observed after Android was updated while a
  // cast was connected: all selected routers waiting, no transport or decoder.
  function expiredGroup(state, limits = options) {
    const a=state.attributes ?? {};
    const plan=groupPlan(state);
    return state.state === 'buffering' && a.transport === 'clocked_shared_pcm_timeline' &&
      a.last_failure === 'group has no aligned receiver after prefill' &&
      Number.isInteger(a.watchdog_restart_attempts) && a.watchdog_restart_attempts >= 0 &&
      a.stream_sequence === 0 &&
      plan !== null && a.active_hubs.every(hub=>plan.eligible.includes(hub)) && !a.ready_hubs.length &&
      sameMembers(plan.eligible,a.waiting_for_sync) &&
      Object.values(a.member_diagnostics_by_entry_id ?? {}).filter(m=>m.state==='waiting_for_sync' && m.ready_for_fanout!==true).length>=plan.eligible.length &&
      Number.isInteger(a.media_intent_generation) &&
      Number.isFinite(a.volume_level) && a.volume_level>=0 && a.volume_level<=limits.max_start_volume &&
      expiredUrl(a.media_content_id);
  }
  function individualAfterExpiredGroup(c, limits = options) {
    const a=c.state.attributes ?? {};
    return c.kind==='individual' && individualContract(c.state) && c.state.state==='idle' &&
      a.resume_after_reconnect===false && a.volume_level>=0 && a.volume_level<=limits.max_start_volume &&
      c.member.state==='waiting_for_sync' && expiredGroup(c.group,limits);
  }
  const allowed = (c, authority, limits = options) => !blocked(c) && (c.kind === 'group'
    ? authority ? matchesTakeover(c.state, authority, options) : safeGroup(c.state, limits) || expiredGroup(c.state, limits)
    : authority ? individualMatches(c, authority, options) : individualStart(c, limits) || expiredIndividual(c, limits) || individualAfterExpiredGroup(c, limits));

  // A higher remembered volume can only be *lowered* for a fresh M1S Cast
  // request from a permitted phone. Never use these limits for play_media.
  const inspectLimits = {max_start_volume: 1};
  async function exclusionPlan(state,entries){
    const omit=exclusions(state);
    if(!omit)return null;
    if(!omit.length)return [];
    entries??=Object.entries(await registry());
    const plan=[];
    for(const {entry,label} of omit){
      const ids=entries.filter(([id,e])=>e===entry&&validEntity(id)&&id!==groupTarget);
      if(ids.length!==1)return null;
      const item=await membership.inspectExclusion(ids[0][0],entry,label,state);
      if(!item)return null;
      plan.push(item);
    }
    return plan.sort((a,b)=>a.entry.localeCompare(b.entry));
  }
  async function startSnapshot(c) {
    if (!allowed(c, null, inspectLimits)) return null;
    const a = c.state.attributes;
    const group = c.group?.attributes;
    const snapshot = {
      entity: c.entity, entry: c.entry, generation: generation(c), state: c.state.state,
      source: a.media_content_id, volume: a.volume_level,
      groupGeneration: group?.media_intent_generation, groupSource: group?.media_content_id,
      members: []
    };
    if (c.kind === 'individual') {
      snapshot.selected=group.selected_hubs?.includes(memberLabel(c.member));
      snapshot.member=c.member.state;
      snapshot.groupSwitch=await membership.inspect(c);
      return snapshot;
    }

    // Group gain can differ from a member's last individual gain. Identify
    // selected routers by the integration's diagnostic name and entry ID.
    const plan = groupPlan(c.state);
    if (!plan) return null;
    snapshot.skipped = plan.skipped;
    // Never use HA's broadcast gain command to lower a protected member.
    if (plan.skipped.length && snapshot.volume > maxVolume) return null;
    const entries = Object.entries(await registry()).filter(([id]) => id !== groupTarget && validEntity(id));
    snapshot.exclusions=await exclusionPlan(c.state,entries);
    if(!snapshot.exclusions)return null;
    const eligible=plan.eligible.filter(label=>!snapshot.exclusions.some(item=>item.label===label));
    if(!eligible.length)return null;
    for (const [entry, m] of Object.entries(a.member_diagnostics_by_entry_id)) {
      const label = memberLabel(m);
      if (!eligible.includes(label)) continue;
      const found = entries.filter(([,id]) => id === entry);
      if (found.length !== 1 || !['idle','waiting_for_sync'].includes(m.state)) return null;
      snapshot.members.push({entity:found[0][0], entry, label});
    }
    if (!sameMembers(snapshot.members.map(m => m.label), eligible)) return null;
    snapshot.members.sort((x,y) => x.entry.localeCompare(y.entry));
    const states = await Promise.all(snapshot.members.map(m => getState(m.entity)));
    for (const [index, state] of states.entries()) {
      if (!individualContract(state) || state.state !== 'idle' || state.attributes.resume_after_reconnect !== false ||
          state.attributes.volume_level < 0 || state.attributes.volume_level > 1) return null;
      Object.assign(snapshot.members[index], {volume:state.attributes.volume_level,
        generation:state.attributes.play_intent_generation});
    }
    return snapshot;
  }
  // A raw client cannot reduce a volume or skip verification of a partial
  // group by omitting the app header.
  async function rawGroupReady(c) {
    if (c.kind !== 'group' || (!groupPlan(c.state)?.skipped.length && !exclusions(c.state)?.length)) return true;
    const snapshot = await startSnapshot(c);
    return !!snapshot && !reduction(snapshot);
  }
  function reduction(snapshot) {
    if (snapshot.volume > maxVolume) {
      // The HA group service writes every selected member, so never choose
      // a value above even the quietest of them.
      const level = Math.min(maxVolume, ...snapshot.members.map(m => m.volume));
      return {entity_id:snapshot.entity, volume_level:Math.floor(level * 10000 + 1e-9) / 10000};
    }
    const high = snapshot.members.filter(m => m.volume > maxVolume);
    if (!high.length) return null;
    return {entity_id:high.map(m => m.entity), volume_level:Math.floor(maxVolume * 10000 + 1e-9) / 10000};
  }
  function own(s, c) {
    const state = c.state, a = state.attributes ?? {};
    if (a.media_content_id !== s.url || !['playing', 'buffering'].includes(state.state) ||
        generation(c) !== s.generation + 1) return false;
    return c.kind === 'group'
      ? a.resume_after_restart === true && Array.isArray(a.individual_hubs) && !a.individual_hubs.length &&
        Array.isArray(a.priority_sound_hubs)
      : a.resume_after_reconnect === true && !protectedMember(c) && c.entry===s.entry &&
        (c.member.state === 'playing_individual' ||
         c.member.state==='excluded' && outsideGroup(c.group,c.member) &&
         s.response && !s.response.destroyed && s.muxer && s.muxer.exitCode===null && !s.muxer.killed);
  }

  function individualEnded(s,c) {
    if(c.kind!=='individual'||c.entry!==s.entry||protectedMember(c))return false;
    const a=c.state.attributes;
    return c.state.state==='idle' && a.resume_after_reconnect===false &&
      [s.generation+1,s.generation+2].includes(generation(c)) &&
      (!a.media_content_id || a.media_content_id===s.url);
  }
  function finish(s, reason, requireCheck = false, graceful = false) {
    if (s.closed) return;
    s.closed = true;
    if (requireCheck) needsPreflight = true;
    restartOffer = null;
    const normal = ['explicit user stop','sender disconnected','sender disconnected; owned playback stopped',
      'individual playback ended'];
    pruneReleases();
    if(s.requested && s.installation && (normal.includes(reason)||reason==='ownership not confirmed')){
      recentReleases.set(s.entity,{ip:s.ip,installation:s.installation,entity:s.entity,label:s.label,url:s.url,
        generation:s.generation+1,until:Date.now()+6000});
    }else recentReleases.delete(s.entity);
    cooldown = Date.now() + (normal.includes(reason) ? 0 : reason==='ownership not confirmed' ? 2000 : 15000);
    clearInterval(s.monitor);
    clearTimeout(s.timeout);
    s.queue.length = 0;
    for (const ws of s.channels) {
      if (ws.readyState === 1) {
        ws.close(1008, reason.slice(0, 100));
        const timer = setTimeout(() => ws.terminate(), 500);
        timer.unref();
      } else ws.terminate();
    }
    if (s.muxer) {
      if (graceful) {
        s.muxer.stdin.end();
        const timer = setTimeout(() => s.muxer.kill(), 3000);
        timer.unref();
      } else {
        s.response?.destroy();
        s.muxer.kill();
      }
    }
    if (!s.muxer || !graceful) s.response?.destroy();
    if (s.lease || s.detaching || s.groupLeases?.length || s.cancelGroup) {
      // Keep the reservation until the switch transaction and any delayed
      // play_media have settled. A second phone must not race the return.
      s.cleanup=(async()=>{
        await s.startTask;
        if(s.groupLeases?.length||s.cancelGroup){
          // A disconnect can arrive while HA is starting playback. Never
          // stop the former radio or a replacement stream to restore hubs.
          try{
            if(s.requested&&!s.stopSent&&own(s,await context(groupTarget))&&own(s,await context(groupTarget))){
              s.stopSent=true;
              await api('/services/media_player/media_stop',{entity_id:groupTarget});
            }
          }finally{
            for(const r of s.groupLeases??[])await membership.restore(r);
          }
          return;
        }
        if(!s.lease)return;
        await membership.restore(s.lease,s.stopSent ? null : async observed=>{
          if(!s.requested||s.stopSent||!own(s,observed))return false;
          const latest=await context(s.entity,s.entry);
          if(!own(s,latest))return false;
          s.stopSent=true;
          await api('/services/media_player/media_stop',{entity_id:s.entity});
          return true;
        });
      })().catch(e=>log('Release failed: '+e.message))
        .finally(()=>{if(session===s)session=null;});
    } else if (session === s) session = null;
    log('Session ended: ' + reason + (requireCheck ? ' (fresh preflight required)' : '') +
      '; target=' + s.entity + '; PCM frames received=' + s.count);
  }

  async function disconnected(s) {
    if (!current(s) || s.userStopping) return;
    // Keep the reservation until an in-flight HA call settles. If play_media
    // already started, confirm ownership before cleaning up the lost sender.
    if (s.starting) { s.detached = true; return; }
    if (!s.confirmed) return finish(s,'sender disconnected',!!s.requested,true);
    // Keep ownership reserved while the HA stop is in flight. If a volume
    // command is already pending, let it complete before checking ownership.
    s.userStopping=true;
    try {
      for(let attempts=0;s.volumeChanging && attempts<20;attempts++)
        await new Promise(resolve=>setTimeout(resolve,100));
      if(!current(s))return;
      if(s.volumeChanging)return finish(s,'sender disconnected; control busy',false,true);
      const c=await context(s.entity,s.entry);
      if(!current(s))return;
      if(individualEnded(s,c))return finish(s,'individual playback ended',true,true);
      if(!own(s,c))return finish(s,'sender disconnected; ownership lost',false,true);
      const latest=await context(s.entity,s.entry);
      if(!current(s))return;
      if(individualEnded(s,latest))return finish(s,'individual playback ended',true,true);
      if(!own(s,latest))return finish(s,'sender disconnected; ownership lost',false,true);
      s.stopSent=true;
      await api('/services/media_player/media_stop',{entity_id:s.entity});
      if(current(s))finish(s,'sender disconnected; owned playback stopped',false,true);
    } catch(error) {
      if(current(s))finish(s,'sender disconnected; stop not confirmed: '+error.message,false,true);
    }
  }

  // Only after PCM and authorization. Keep one receipt per hub, even when
  // a later switch fails or the sender leaves while HA is responding.
  async function isolateGroup(s,before,plan){
    if(!plan)return null;
    if(!plan.length)return before;
    const original=before.state.attributes;
    let remaining=[...original.selected_hubs];
    const valid=state=>{
      const a=state.attributes;
      return current(s)&&!s.detached&&(!s.startOffer||Date.now()<=s.startOffer.expires)&&
        state.state===before.state.state&&a.media_intent_generation===original.media_intent_generation&&
        a.media_content_id===original.media_content_id&&a.volume_level===original.volume_level&&
        sameMembers(a.selected_hubs,remaining)&&
        allowed({kind:'group',state},s.authority,s.startOffer?inspectLimits:options);
    };
    if(!valid(before.state)||!sameMembers(exclusions(before.state).map(x=>x.label),plan.map(x=>x.label)))return null;
    s.groupLeases=[];
    s.detaching=true;
    try{
      for(const item of plan){
        const c=await context(item.entity,item.entry);
        if(!valid(c.group)||enabled(item.entry))return null;
        const after=await membership.detach(s,c,next=>valid(next.group),item);
        if(!after)return null;
        remaining=remaining.filter(label=>label!==item.label);
        // The authorized radio has not changed. Adjust only the membership
        // change just acknowledged by HA, never accept a new source.
        if(s.authority)s.authority={...s.authority,members:remaining,
          eligible:s.authority.eligible.filter(label=>label!==item.label)};
        if(!valid(after.group))return null;
      }
      await delay(300);
      if(!await membership.verifyExclusions(s))return null;
      const latest=await context(groupTarget);
      return valid(latest.state)&&!exclusions(latest.state).length?latest:null;
    }finally{s.detaching=false;}
  }

  async function prepareVolume(s) {
    const offer = s.startOffer;
    const read = async () => {
      const c = await context(s.entity);
      const snapshot = await startSnapshot(c);
      if (!snapshot || !current(s) || s.detached || Date.now() > offer.expires) return null;
      return {c, snapshot};
    };
    const matches = data => data && isDeepStrictEqual(data.snapshot, offer.snapshot);
    if (!matches(await read())) return null;
    let latest = await read();
    if (!matches(latest)) return null;
    if(latest.snapshot.exclusions?.length){
      const before=latest.snapshot;
      if(!await isolateGroup(s,latest.c,before.exclusions))return null;
      latest=await read();
      if(!latest||!isDeepStrictEqual(latest.snapshot,{...before,exclusions:[]}))return null;
    }
    const change = reduction(latest.snapshot);
    if (!change) return latest.c;
    log('Lowering remembered volume before playback on ' + s.entity + ' to ' + change.volume_level);
    await api('/services/media_player/volume_set', change);
    if (!current(s) || s.detached) return null;
    const expected = latest.snapshot;
    if (change.entity_id === s.entity) expected.volume = change.volume_level;
    for (const m of expected.members) {
      if (change.entity_id === s.entity || change.entity_id.includes(m.entity)) m.volume = change.volume_level;
    }
    const verified = await read();
    if (!verified || !isDeepStrictEqual(verified.snapshot, expected) ||
        reduction(verified.snapshot)) return null;
    return verified.c;
  }

  // HA publishes the player and its group diagnostics separately. Wait only
  // for state propagation. Never retry play_media or control an unowned URL.
  async function confirmPlayback(s, before) {
    const until = Math.min(s.deadline, Date.now()+3500);
    let attempts=0;
    while (current(s)) {
      const observed=await context(s.entity,s.entry);
      if (!current(s)) return null;
      attempts++;
      if (own(s,observed)) {
        if(observed.member?.state==='excluded')log('Confirmed individual stream outside MP Group on '+s.entity);
        if (attempts>1) log('HA confirmed '+s.entity+' after '+attempts+' state checks');
        return observed;
      }
      const a=observed.state.attributes ?? {};
      const gen=generation(observed);
      const sameSource=a.media_content_id===s.url;
      const prior=a.media_content_id===before.state.attributes?.media_content_id;
      const conflict=(!sameSource && !prior) ||
        ![s.generation,s.generation+1].includes(gen) ||
        ['playing_sound','offline'].includes(observed.member?.state) ||
        ['unavailable','unknown'].includes(observed.state.state);
      if (conflict || Date.now()>=until || attempts>=16) {
        log('Cannot confirm '+s.entity+' state='+observed.state.state+' generation='+gen+
          ' expected='+(s.generation+1)+' source='+(sameSource?'ours':prior?'prior':'changed')+
          ' member='+(observed.member?.state ?? 'group')+' checks='+attempts);
        return null;
      }
      await new Promise(resolve=>setTimeout(resolve,Math.min(300,80*attempts)));
    }
    return null;
  }

  async function start(s) {
    s.starting = true;
    try {
      let latest;
      if (s.startOffer) {
        latest = await prepareVolume(s);
        if (!current(s) || s.detached) return;
        if (!latest) return finish(s, 'target changed during check');
      } else {
        if (s.device && !s.authority) return finish(s,'target changed during check');
        const first = await context(s.entity);
        if (!current(s) || s.detached) return;
        if (!allowed(first, s.authority) || (!s.authority && !await rawGroupReady(first)))
          return finish(s, s.authority ? 'takeover source changed' : 'target busy or uncertain', false);
        if (!current(s) || s.detached) return;
        latest = await context(s.entity,first.entry);
        if (!current(s) || s.detached) return;
        if (!allowed(latest, s.authority) || generation(first) !== generation(latest) ||
            (!s.authority && !await rawGroupReady(latest)) ||
            ((expiredIndividual(first) || first.kind==="group" && expiredGroup(first.state)) && first.state.attributes.media_content_id !== latest.state.attributes.media_content_id) ||
            (individualAfterExpiredGroup(first) && (first.group.attributes.media_content_id !== latest.group.attributes.media_content_id || first.group.attributes.media_intent_generation !== latest.group.attributes.media_intent_generation)))
          return finish(s, s.authority ? 'takeover source changed' : 'target changed during check', false);
      }
      if (expiredIndividual(latest) || latest.kind==="group" && expiredGroup(latest.state)) log("Recovering expired AriaCast source on " + s.entity);
      if(individualAfterExpiredGroup(latest, s.startOffer ? inspectLimits : options)){
        await membership.inspect(latest);
        if(!current(s)||s.detached)return;
        log("Releasing expired AriaCast group before " + s.entity);
        await api("/services/media_player/media_stop",{entity_id:groupTarget});
        if(!current(s) || s.detached)return;
        const released=await context(s.entity,latest.entry);
        if(!current(s) || s.detached)return;
        if(!individualStart(released,options) || generation(released)!==generation(latest))return finish(s,"target changed during group release");
        latest=released;
      }
      if (!current(s) || s.detached) return;
      if (!allowed(latest, s.authority)) return finish(s,'target changed during check');
      s.entry=latest.entry;
      if(latest.kind==='individual'){
        s.detaching=true;
        try {
          latest=await membership.detach(s,latest,c=>allowed(c,s.authority));
        } finally {s.detaching=false;}
        if(!current(s)||s.detached)return;
        if(!latest||blocked(latest)||(s.authority && Date.now()>s.authority.expires))
          return finish(s,'individual group detach not confirmed',true);
      }
      if (latest.kind==='group') {
        if(!s.startOffer){
          const omit=s.authority?.exclusions??await exclusionPlan(latest.state);
          if(!omit)return finish(s,'group exclusion unavailable',true);
          if(omit.length){
            latest=await isolateGroup(s,latest,omit);
            if(!current(s)||s.detached)return;
            if(!latest||(!s.authority&&!await rawGroupReady(latest)))
              return finish(s,'group exclusion not confirmed',true);
          }
        }
        if(!current(s)||s.detached)return;
        if(groupBlocked(latest.state,true)||!allowed(latest,s.authority))
          return finish(s,'group changed before playback',true);
        const plan=groupPlan(latest.state);
        log('Starting group: eligible='+plan.eligible.length+' excluded='+(s.groupLeases?.length??0)+' skipped='+plan.skipped.length+
          ' priority='+latest.state.attributes.priority_sound_hubs.length);
      }
      s.generation = generation(latest);
      s.entry = latest.entry;
      s.label = latest.member && memberLabel(latest.member);
      s.requested = true;
      s.deadline = Date.now() + 22000;
      if (s.authority) log('Authorized source replacement on ' + s.entity);
      await api('/services/media_player/play_media', {
        entity_id: s.entity, media_content_id: s.url, media_content_type: 'music',
        extra: { title: 'M1S AriaCast' }
      });
      if (!current(s)) return;
      const state = await confirmPlayback(s,latest);
      if (!current(s)) return;
      if (!state) return finish(s, 'ownership not confirmed', true);
      if(state.kind==='group'&&blocked(state)){
        s.cancelGroup=true;
        return finish(s,'excluded hub rejoined before confirmation',true);
      }
      s.confirmed = true;
      needsPreflight = false;
      s.volume = state.state.attributes?.volume_level;
      log('Playback owned by AriaCast on '+s.entity);
    } catch (error) {
      if (current(s)) finish(s, 'HA request failed: ' + error.message, !!s.requested);
    } finally {
      s.starting = false;
      if (s.detached && current(s)) void disconnected(s);
    }
  }

  function writeFrame(s, data) {
    if (!s.muxer || s.waitingDrain) {
      if (s.queue.length >= s.queueLimit)
        return finish(s, 'audio queue overflow', true);
      s.queue.push(Buffer.from(data));
    } else if (!s.muxer.stdin.write(data)) {
      s.waitingDrain = true;
    }
  }
  function drain(s) {
    s.waitingDrain = false;
    while (current(s) && s.queue.length && !s.waitingDrain) {
      if (!s.muxer.stdin.write(s.queue.shift())) s.waitingDrain = true;
    }
    if (s.queue.length <= MAX_PENDING) s.queueLimit = MAX_PENDING;
  }

  function json(res, code, body) {
    res.writeHead(code, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' });
    res.end(JSON.stringify(body));
  }
  async function listPlayers(req, res) {
    if (!permitted(peer(req))) return json(res,403,{status:'sender_not_allowed'});
    try {
      const [entries, states] = await Promise.all([registry(), api('/states')]);
      const byId = new Map(states.map(state => [state.entity_id,state]));
      const group = byId.get(groupTarget);
      if (group?.attributes?.transport !== 'clocked_shared_pcm_timeline')
        return json(res,503,{status:'ha_unavailable'});
      const player = (state,id) => ({entity:state.entity_id, name:settings?.title(id,displayName(state)) ?? displayName(state),
        state:state.state, volume:state.attributes?.volume_level ?? null});
      const individuals = [];
      for (const [entity,entry] of Object.entries(entries ?? {})) {
        const state = byId.get(entity);
        const member=group.attributes.member_diagnostics_by_entry_id?.[entry];
        if (entity !== groupTarget && validEntity(entity) && enabled(entry) && playableHub(state,member))
          individuals.push({...player(state,'hub:'+entry),player_id:"hub:"+entry,in_active_group:group.state === "playing" &&
            group.attributes.member_diagnostics_by_entry_id[entry].state === "playing_group"});
      }
      individuals.sort((a,b)=>a.name.localeCompare(b.name));
      // Android 0.3.7 reserves the first position for the central group.
      // Never promote an individual into that slot if the group is disabled.
      const center={...player(group,'group'),player_id:'group:'+groupTarget};
      if (groupBlocked(group)) Object.assign(center,{name:'Grup inactiv',state:'unavailable',volume:null});
      return json(res,200,{receiver_id:receiverId,receiver_name:name,players:[center,...individuals]});
    } catch { return json(res,503,{status:'ha_unavailable'}); }
  }

  // Only wait for a just-stopped session from the same phone. Never retry
  // a command, extend consent, or wait out somebody else's source.
  async function afterRelease(req,entity) {
    let c=await context(entity);
    pruneReleases();
    const phone=installation(req),ip=peer(req);
    if(!phone||!recentReleases.size)return c;
    const until=Date.now()+2200;
    for(let n=0;n<12 && Date.now()<until && !session && !stopping && !req.destroyed;n++){
      const state=c.state,a=state.attributes;
      if(c.kind==='individual'&&protectedMember(c))break;
      const settling=[...recentReleases.values()].some(r=>{
        if(r.ip!==ip||r.installation!==phone||r.until<=Date.now())return false;
        if(r.entity===entity)return a.media_content_id===r.url && generation(c)===r.generation &&
          ['playing','buffering'].includes(state.state) && !expiredIndividual(c,inspectLimits);
        if(r.entity===groupTarget && c.kind==='individual')return state.state==='idle' &&
          a.resume_after_reconnect===false && ['playing_group','waiting_for_sync'].includes(c.member.state) &&
          c.group.attributes.media_content_id===r.url &&
          [r.generation,r.generation+1].includes(c.group.attributes.media_intent_generation) &&
          !idleGroupTransport(c.group);
        return entity===groupTarget && state.state==='idle' && a.resume_after_restart===false &&
          a.individual_hubs?.length===1 && r.label && a.individual_hubs[0]===r.label;
      });
      if(!settling)break;
      await delay(Math.min(240,60*(n+1),until-Date.now()));
      c=await context(entity);
    }
    return c;
  }
  // A read-only preflight for M1S Cast. Capturing audio is unnecessary while the target is busy.
  async function availability(req, res, entity) {
    const reply = (code, status, extra = {}) => {
      res.writeHead(code, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' });
      res.end(JSON.stringify({ status, ...extra }));
    };
    if (!permitted(peer(req))) return reply(403, 'sender_not_allowed');
    if (stopping) return reply(503, 'receiver_unavailable');
    const previous=session;
    if((previous?.userStopping || previous?.cleanup) && previous.ip===peer(req) && previous.installation &&
        previous.installation===installation(req)){
      for(let n=0;n<20 && session===previous && !stopping;n++)await delay(60);
    }
    if (session || recovery || stopping) return reply(409, 'receiver_busy');
    if (Date.now() < cooldown) return reply(409, 'receiver_cooldown');
    try {
      const c = await afterRelease(req,entity);
      const state = c.state;
      if(blocked(c))return reply(409,'target_unavailable',{reason:'disabled_in_settings'});
      if (stopping || session || Date.now() < cooldown)
        return reply(409, 'receiver_busy');
      takeoverOffer = null;
      startOffer = null;
      restartOffer = null;
      const permitRestart=()=>{
        if (needsPreflight) restartOffer={ip:peer(req),device:deviceFor(req),entity,expires:Date.now()+TAKEOVER_TTL_MS};
      };
      const a = state.attributes ?? {};
      const proposal = c.kind === 'group'
        ? safeTakeover(state, options) ? {kind:'group',mediaId:a.media_content_id,
          generation:a.media_intent_generation,members:[...a.selected_hubs],eligible:groupPlan(state).eligible,
          title:a.media_title || a.media_channel || 'Sursa actuală'} : null
        : individualTakeover(c,options);
      if (takeoverEnabled && proposal) {
        await membership.inspect(c);
        if(c.kind==='group'){
          proposal.exclusions=await exclusionPlan(state);
          if(!proposal.exclusions)return reply(409,'target_unavailable',{reason:'group_switch'});
        }
        if(stopping||session||Date.now()<cooldown)return reply(409,'receiver_busy');
        takeoverOffer = {
          token: randomUUID(), ip: peer(req), expires: Date.now() + TAKEOVER_TTL_MS,
          entity, entry:c.entry, ...proposal
        };
        return reply(409, 'takeover_available', {
          token: takeoverOffer.token,
          title: String(proposal.title).slice(0, 120)
        });
      }
      const device = deviceFor(req);
      if (device && allowed(c, null, inspectLimits)) {
        const snapshot = await startSnapshot(c);
        if (stopping || session || Date.now() < cooldown) return reply(409, 'receiver_busy');
        if (!snapshot) {
          log('Cannot verify safe startup for '+entity);
          return reply(409, 'target_unavailable');
        }
        startOffer = {device, ip:peer(req), entity, snapshot, expires:Date.now() + TAKEOVER_TTL_MS};
        permitRestart();
        const change = reduction(snapshot);
        const details=change ? {start_volume_limit:change.volume_level} : {};
        if (snapshot.skipped?.length || snapshot.exclusions?.length) {
          details.eligible_count=snapshot.members.length;
          details.skipped_count=snapshot.skipped.length+snapshot.exclusions.length;
        }
        return reply(200, 'available', details);
      }
      if (!allowed(c,null)) {
        const status = ['playing', 'buffering', 'paused'].includes(state.state) ||
          a.resume_after_restart === true || a.resume_after_reconnect === true ||
          c.kind === 'individual' && ['playing_group','playing_individual','playing_sound'].includes(c.member.state) ||
          ['active_hubs', 'individual_hubs', 'priority_sound_hubs'].some(key =>
            Array.isArray(a[key]) && a[key].length)
          ? 'target_busy' : 'target_unavailable';
        log('Availability refused: ' + status + ' on ' + entity+' state='+state.state+
          ' member='+(c.member?.state??'group')+' individual='+(a.individual_hubs?.length??0)+
          ' priority='+(a.priority_sound_hubs?.length??0));
        return reply(409, status);
      }
      if (!await rawGroupReady(c)) return reply(409,'target_unavailable');
      await membership.inspect(c);
      if (stopping || session || Date.now() < cooldown) return reply(409,'receiver_busy');
      permitRestart();
      return reply(200, 'available');
    } catch (error) {
      log('Availability check failed: ' + error.message);
      if(error instanceof PlayerMappingError)return reply(409,'target_unavailable',{reason:'player_entity'});
      if(error instanceof GroupSwitchError)return reply(409,'target_unavailable',{reason:'group_switch'});
      return reply(503, 'ha_unavailable');
    }
  }
  // HA's master gain writes all selected members, even an offline one or a
  // speaker that has just started a priority sound. In a partial group only
  // change verified, playing receivers. Never edit HA membership.
  function volumeMembers(state, entries) {
    const plan=groupPlan(state);
    if (!plan) return null;
    if (!plan.skipped.length) return groupTarget;
    if (!entries) return null;
    const a=state.attributes;
    const targets=[];
    for (const [entry,m] of Object.entries(a.member_diagnostics_by_entry_id)) {
      const label=memberLabel(m);
      if (!plan.eligible.includes(label) || !a.ready_hubs.includes(label) ||
          !a.active_hubs.includes(label) || m.state!=='playing_group') continue;
      const ids=Object.keys(entries).filter(id=>id!==groupTarget && validEntity(id) && entries[id]===entry);
      if (ids.length!==1) return null;
      targets.push(ids[0]);
    }
    return targets.length ? targets.sort() : null;
  }
  async function volumeTargets(s,c) {
    if (c.kind!=='group') return s.entity;
    if (volumeMembers(c.state)===groupTarget) return groupTarget;
    const entries=await registry();
    const targets=volumeMembers(c.state,entries);
    if (!Array.isArray(targets)) return null;
    const states=await Promise.all(targets.map(getState));
    if (!states.every(st=>st.state==='idle' && individualContract(st) &&
      st.attributes.resume_after_reconnect===false)) return null;
    const latest=await context(s.entity);
    return own(s,latest) && sameMembers(targets,volumeMembers(latest.state,entries)) ? targets : null;
  }
  async function controlSession(req,res) {
    const s = session;
    if (!s || !current(s) || s.ip !== peer(req) || req.headers['x-m1s-session'] !== s.controlToken)
      return json(res,403,{status:'session_not_owned'});
    if (!s.confirmed) return json(res,409,{status:'not_ready'});
    if (req.method === 'GET') return json(res,200,{status:'active',volume:s.volume,max:maxControlVolume});
    if (req.method !== 'POST') return json(res,405,{status:'invalid_method'});
    if (s.volumeChanging || s.userStopping) return json(res,409,{status:'volume_busy'});
    s.volumeChanging = true;
    try {
      let body = '';
      for await (const chunk of req) {
        body += chunk;
        if (body.length > 1024) return json(res,413,{status:'invalid_volume'});
      }
      let request;
      try { request=JSON.parse(body); } catch { return json(res,400,{status:'invalid_volume'}); }
      if (request?.action === 'stop') {
        const c = await context(s.entity,s.entry);
        if (!current(s) || !own(s,c)) return json(res,409,{status:'session_not_owned'});
        s.userStopping = true;
        s.stopSent = true;
        await api('/services/media_player/media_stop',{entity_id:s.entity});
        if (current(s)) finish(s,'explicit user stop');
        await s.cleanup;
        return json(res,200,{status:'stopped'});
      }
      const level=request?.volume;
      if (!Number.isFinite(level) || level < 0 || level > maxControlVolume)
        return json(res,400,{status:'invalid_volume'});
      const c = await context(s.entity,s.entry);
      if (!current(s) || s.userStopping || !own(s,c) || blocked(c)) return json(res,409,{status:'session_not_owned'});
      const targets=await volumeTargets(s,c);
      if (!targets || !current(s) || s.userStopping) return json(res,409,{status:'volume_busy'});
      await api('/services/media_player/volume_set',{entity_id:targets,volume_level:level});
      if (!current(s)) return json(res,409,{status:'session_not_owned'});
      if (Array.isArray(targets)) {
        const states=await Promise.all(targets.map(getState));
        if (!states.every(st=>st.attributes?.volume_level===level)) return json(res,409,{status:'volume_busy'});
      }
      const updated = await context(s.entity,s.entry);
      if (!current(s) || !own(s,updated)) return json(res,409,{status:'session_not_owned'});
      s.partialVolume = Array.isArray(targets) ? level : undefined;
      s.volume = s.partialVolume ?? updated.state.attributes?.volume_level;
      return json(res,200,{status:'active',volume:s.volume,max:maxControlVolume});
    } catch {
      if(current(s) && s.userStopping) finish(s,'user stop request failed',true);
      return json(res,503,{status:'ha_unavailable'});
    }
    finally { s.volumeChanging = false; }
  }
  const http = createServer(async (req, res) => {
    const url = new URL(req.url,'http://localhost');
    if (req.method === 'GET' && url.pathname === '/players') return listPlayers(req,res);
    if (req.method === 'GET' && url.pathname === '/availability')
      return availability(req,res,url.searchParams.get('target') || groupTarget);
    if (req.url === '/session') return controlSession(req,res);
    const s = session;
    if (s && current(s) && s.requested && req.method === 'GET' &&
        req.url === s.path && !s.muxer && [host, '127.0.0.1'].includes(peer(req))) {
      // The integration may probe ICY metadata separately. Only its FFmpeg
      // decoder can claim the single-use PCM stream, never an HTTP metadata probe.
      if (!/^Lavf\//i.test(String(req.headers['user-agent'] ?? ''))) {
        log('Ignored non-FFmpeg audio URL probe');
        return res.writeHead(404).end();
      }
      log('HA FFmpeg attached to audio stream');
      s.response = res;
      res.writeHead(200, { 'Content-Type': 'audio/x-matroska', 'Cache-Control': 'no-store' });
      const muxer = spawn('ffmpeg', ['-hide_banner', '-loglevel', 'warning',
        '-probesize', '32', '-f', 's16le', '-ar', '48000', '-ac', '2',
        '-i', 'pipe:0', '-c:a', 'copy', '-cluster_time_limit', '60',
        '-f', 'matroska', '-flush_packets', '1', 'pipe:1'], { windowsHide: true });
      s.muxer = muxer;
      muxer.stdin.on('error', () => { if (!s.userStopping) finish(s, 'muxer stdin failed', true); });
      muxer.on('error', () => { if (!s.userStopping) finish(s, 'muxer failed', true); });
      muxer.on('exit', () => { if (current(s) && !s.userStopping) finish(s, 'muxer exited', true); });
      muxer.stderr.resume();
      muxer.stdout.pipe(res);
      res.on('close', () => {
        if (current(s) && !s.userStopping) finish(s, 'HA stream disconnected', true);
      });
      muxer.stdin.on('drain', () => drain(s));
      drain(s);
      return;
    }
    if (req.url === '/metadata' && req.method === 'POST' && permitted(peer(req)) &&
        (!s || s.ip === peer(req))) {
      let size = 0;
      for await (const chunk of req) {
        size += chunk.length;
        if (size > 65536) return res.writeHead(413).end();
      }
      return res.writeHead(200).end();
    }
    res.writeHead(404).end();
  });

  http.on('upgrade', (req, socket, head) => {
    const ip = peer(req);
    const audio = req.url === '/audio';
    const entity = req.headers['x-m1s-target'] || groupTarget;
    const suppliedToken = req.headers['x-m1s-takeover'];
    const authority = audio && suppliedToken && takeoverOffer &&
      takeoverOffer.token === suppliedToken && takeoverOffer.ip === ip &&
      takeoverOffer.entity === entity && takeoverOffer.expires >= Date.now() ? takeoverOffer : null;
    const checked=restartOffer && restartOffer.ip===ip && restartOffer.entity===entity &&
      restartOffer.device===deviceFor(req) && Date.now()<=restartOffer.expires;
    if (!permitted(ip) || stopping ||
      (audio && needsPreflight && !checked && !authority) ||
      (audio && !validEntity(entity)) ||
      (suppliedToken && !authority) ||
      (audio && (session || recovery || Date.now() < cooldown)) ||
      (!audio && (!['/control', '/stats'].includes(req.url) || (session && session.ip !== ip)))) {
      return socket.end('HTTP/1.1 403 Forbidden\r\nConnection: close\r\nContent-Length: 0\r\n\r\n');
    }
    const prepared = audio && !authority && startOffer && startOffer.ip === ip && startOffer.entity === entity &&
      startOffer.device === deviceFor(req) && Date.now() <= startOffer.expires ? startOffer : null;
    if (audio) { takeoverOffer = null; startOffer = null; restartOffer = null; }
    socketServer.handleUpgrade(req, socket, head, ws => {
      ws.on('error', () => ws.terminate());
      if (!audio) {
        if (req.url === '/control') {
          ws.send(JSON.stringify({status:'READY', volume_available:false, current_volume:-1}));
          ws.on('message', () => {}); // No HA commands from control connections.
        } else {
          const timer = setInterval(() => {
            if (ws.readyState === 1) ws.send(JSON.stringify({
              receivedFrames: session?.ip === ip ? session.count : 0,
              bufferedFrames: session?.ip === ip ? session.queue.length : 0, droppedFrames: 0
            }));
          }, 1000);
          ws.on('close', () => clearInterval(timer));
        }
        return;
      }
      // Match the integration's existing single-client Cast URL exclusion
      // (/audio/<receiver>/<token>/<sequence>), without changing the container.
      const path = '/audio/ariacast/' + randomUUID() + '/' + Date.now();
      const s = { ip, path, url: 'http://' + host + ':' + http.address().port + path,
        entity, authority, device:deviceFor(req), installation:installation(req), startOffer:prepared, controlToken:randomUUID(),
        channels: new Set([ws]), queue: [], queueLimit: MAX_START_PENDING,
        count: 0, closed: false, lastFrame: Date.now() };
      session = s;
      ws.send(JSON.stringify({status:'READY', sample_rate:48000, channels:2, frame_size:FRAME_BYTES,
        session_token:s.controlToken}));
      ws.on('message', (data, binary) => {
        if (!current(s) || !binary) return;
        if (data.length !== FRAME_BYTES) return finish(s, 'invalid PCM size', true);
        s.lastFrame = Date.now();
        s.count++;
        writeFrame(s, data);
        if (s.count === 1 && current(s)) s.startTask=start(s);
      });
      ws.on('close', () => {
        if (!s.userStopping) void disconnected(s);
      });
      s.monitor = setInterval(async () => {
        if (!current(s)) return;
        if (s.userStopping) return;
        if (Date.now() - s.lastFrame > 5000) return disconnected(s);
        if (s.requested && !s.confirmed && Date.now() > s.deadline)
          return finish(s, 'HA confirmation timed out', true);
        if (!s.confirmed || s.checking) return;
        s.checking = true;
        try {
          const state = await context(s.entity,s.entry);
          if (current(s) && !s.userStopping && individualEnded(s,state))
            finish(s, 'individual playback ended', true);
          else if (current(s) && !s.userStopping && !own(s, state)) finish(s, 'HA ownership lost', true);
          else if (current(s) && !s.userStopping && blocked(state)) await disconnected(s);
          else if (current(s) && !s.volumeChanging) s.volume=s.partialVolume ?? state.state.attributes?.volume_level;
        } catch { if (current(s) && !s.userStopping) finish(s, 'HA state unavailable', true); }
        finally { s.checking = false; }
      }, 500);
    });
  });
  udp.on('message', (data, from) => {
    if ((permitted(from.address) || sameLan(from.address)) && data.toString().trim() === 'DISCOVER_AUDIOCAST')
      udp.send(JSON.stringify({server_name:name, receiver_id:receiverId, receiver_type:"m1s_ariacast_receiver", ip:host, port:http.address().port,
        samplerate:48000, channels:2}), from.port, from.address);
  });
  async function listen() {
    await recover();
    recoveryTimer=setInterval(recover,30000);
    recoveryTimer.unref();
    const admin=await settings?.listen();
    await new Promise((resolve,reject) => {
      http.once('error',reject); http.listen(tcpPort,bind,resolve);
    });
    try {
      await new Promise((resolve,reject) => {
        udp.once('error',reject); udp.bind(udpPort,'0.0.0.0',resolve);
      });
    } catch (error) { http.close(); throw error; }
    log('AriaCast listening on ' + host + ':' + http.address().port);
    assignmentAlerts?.start();
    return {tcp:http.address().port, udp:udp.address().port, admin};
  }
  function close() {
    stopping = true;
    clearInterval(recoveryTimer);
    assignmentAlerts?.close();
    settings?.close();
    if (session) finish(session, 'receiver shutdown');
    for (const ws of socketServer.clients) ws.terminate();
    socketServer.close(); http.closeAllConnections(); http.close(); udp.close();
    return session?.cleanup ?? recovery;
  }
  return { listen, close };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const options = JSON.parse(readFileSync('/data/options.json','utf8'));
  const identityPath = '/data/receiver-id';
  try {
    options.receiver_id = readFileSync(identityPath,'utf8').trim();
  } catch (error) {
    if (error.code !== 'ENOENT') throw error;
    const generated = randomUUID();
    try { writeFileSync(identityPath,generated,{flag:'wx',mode:0o600}); }
    catch (writeError) { if (writeError.code !== 'EEXIST') throw writeError; }
    options.receiver_id = readFileSync(identityPath,'utf8').trim();
  }
  if (!/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(options.receiver_id))
    throw Error('Invalid persisted receiver identity');
  const token = process.env.SUPERVISOR_TOKEN;
  if (!token) throw Error('Missing Supervisor token');
  async function api(path, body) {
    const response = await fetch('http://supervisor/core/api' + path, {
      method: body ? 'POST' : 'GET',
      headers: { Authorization: 'Bearer ' + token, 'Content-Type': 'application/json' },
      body: body ? JSON.stringify(body) : undefined, signal: AbortSignal.timeout(body ? 20000 : 8000)
    });
    if (!response.ok) throw Error('HA HTTP ' + response.status);
    return response.json();
  }
  const receiver = createReceiver(options, { api, editor:{path:'/data/m1s-players.json'},
    alerts:{path:'/data/m1s-assignment-alert'},
    membershipPath:'/data/m1s-detached.json' });
  await receiver.listen();
  for (const signal of ['SIGINT','SIGTERM']) process.once(signal, () => receiver.close());
}
