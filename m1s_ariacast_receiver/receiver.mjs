import { createServer } from 'node:http';
import { createSocket } from 'node:dgram';
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { isIP } from 'node:net';
import { readFileSync, writeFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';
import { isDeepStrictEqual } from 'node:util';
import { WebSocketServer } from 'ws';

const FRAME_BYTES = 3840;
const MAX_PENDING = 250;
const MAX_START_PENDING = 750;
const TAKEOVER_TTL_MS = 90000;

// Only the known group entity contract is supported in this initial build.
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
  return idleGroupTransport(state) &&
    ['individual_hubs', 'priority_sound_hubs', 'offline_hubs']
      .every(key => Array.isArray(a[key]) && !a[key].length) &&
    Array.isArray(a.waiting_for_sync) &&
    Array.isArray(a.selected_hubs) && a.selected_hubs.length > 0 &&
    Object.values(a.member_diagnostics_by_entry_id ?? {}).length >= a.selected_hubs.length &&
    Number.isFinite(a.media_intent_generation) &&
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
  return state.state === 'playing' &&
    a.transport === 'clocked_shared_pcm_timeline' &&
    a.resume_after_restart === true &&
    a.source_rebuffering === false &&
    ['individual_hubs', 'priority_sound_hubs', 'offline_hubs', 'waiting_for_sync']
      .every(key => Array.isArray(a[key]) && !a[key].length) &&
    Array.isArray(a.selected_hubs) && a.selected_hubs.length > 0 &&
    sameMembers(a.selected_hubs, a.active_hubs) &&
    sameMembers(a.selected_hubs, a.ready_hubs) &&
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
    sameMembers(a.selected_hubs, authority.members);
}

function validEntity(entity) {
  return typeof entity === 'string' && /^media_player\.[a-z0-9_]+$/.test(entity);
}

function individualContract(state) {
  const a = state.attributes ?? {};
  return a.single_request_policy === 'latest_request_wins' &&
    a.volume_apply_mode === 'hub_alsa_softvol' &&
    Number.isInteger(a.play_intent_generation) &&
    Number.isFinite(a.volume_level);
}

function individualStart(context, options) {
  const { state, member, group } = context;
  const a = state.attributes ?? {};
  return individualContract(state) && state.state === 'idle' &&
    a.resume_after_reconnect === false &&
    a.volume_level >= 0 && a.volume_level <= options.max_start_volume &&
    (['idle', 'excluded'].includes(member.state) ||
      member.state === 'waiting_for_sync' && idleGroupTransport(group));
}

function individualTakeover(context, options) {
  const { state, group, member } = context;
  const a = state.attributes ?? {};
  if (!individualContract(state) || a.volume_level < 0 ||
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

export function createReceiver(options, { api, log = console.log } = {}) {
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
  let locked = false;
  let cooldown = 0;
  let stopping = false;
  let takeoverOffer = null;
  let startOffer = null;
  const peer = req => req.socket.remoteAddress?.replace(/^::ffff:/, '');
  const deviceFor = req => sender && peer(req) === sender &&
    /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/.test(req.headers['x-m1s-device'] ?? '')
    ? req.headers['x-m1s-device'] : null;
  const takeoverEnabled = Boolean(sender) && options.allow_takeover !== false;
  const sameLan = ip => isIP(ip ?? '') === 4 && ip.startsWith(host.split('.').slice(0, 3).join('.') + '.');
  const permitted = ip => sender ? ip === sender : sameLan(ip);
  const current = s => session === s && !s.closed && !stopping;
  const getState = entity => api('/states/' + entity);
  async function registry() {
    return api('/template', {template:
      "{% set ns = namespace(items=[]) %}{% for e in integration_entities('aqara_m1s_zigbee_router') if e.startswith('media_player.') %}{% set ns.items = ns.items + [[e, config_entry_id(e)]] %}{% endfor %}{{ dict(ns.items) | to_json }}"});
  }
  async function context(entity, entry = null) {
    if (!validEntity(entity)) throw Error('Invalid destination');
    if (entity === groupTarget) return {kind:'group', entity, state:await getState(entity)};
    if (!entry) {
      const entries = await registry();
      entry = entries?.[entity];
    }
    if (typeof entry !== 'string' || !entry) throw Error('Destination is not an M1S integration player');
    const [state, group] = await Promise.all([getState(entity), getState(groupTarget)]);
    const member = group.attributes?.member_diagnostics_by_entry_id?.[entry];
    if (!individualContract(state) || group.attributes?.transport !== 'clocked_shared_pcm_timeline' || !member)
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
      c.member.state === 'playing_individual' && a.resume_after_reconnect === true &&
      a.last_failure_kind === 'source_unavailable' && a.media_content_id === a.last_media_id &&
      a.volume_level >= 0 && a.volume_level <= limits.max_start_volume &&
      expiredUrl(a.media_content_id);
  }
  // The actual failed group state observed after Android was updated while a
  // cast was connected: all selected routers waiting, no transport or decoder.
  function expiredGroup(state, limits = options) {
    const a=state.attributes ?? {};
    return state.state === 'buffering' && a.transport === 'clocked_shared_pcm_timeline' &&
      a.last_failure === 'group has no aligned receiver after prefill' &&
      Number.isInteger(a.watchdog_restart_attempts) && a.watchdog_restart_attempts >= 0 &&
      a.stream_sequence === 0 &&
      Array.isArray(a.active_hubs) && Array.isArray(a.selected_hubs) &&
      a.active_hubs.every(hub=>a.selected_hubs.includes(hub)) &&
      ['ready_hubs','individual_hubs','priority_sound_hubs','offline_hubs']
        .every(key=>Array.isArray(a[key]) && !a[key].length) &&
      Array.isArray(a.selected_hubs) && a.selected_hubs.length>0 &&
      sameMembers(a.selected_hubs,a.waiting_for_sync) &&
      Object.values(a.member_diagnostics_by_entry_id ?? {}).filter(m=>m.state==='waiting_for_sync' && m.ready_for_fanout!==true).length>=a.selected_hubs.length &&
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
  const allowed = (c, authority, limits = options) => c.kind === 'group'
    ? authority ? matchesTakeover(c.state, authority, options) : safeGroup(c.state, limits) || expiredGroup(c.state, limits)
    : authority ? individualMatches(c, authority, options) : individualStart(c, limits) || expiredIndividual(c, limits) || individualAfterExpiredGroup(c, limits);

  // A higher remembered volume can only be *lowered* for a fresh M1S Cast
  // request from the configured phone. Never use these limits for play_media.
  const inspectLimits = {max_start_volume: 1};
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
    if (c.kind === 'individual') return snapshot;

    // Group gain can differ from a member's last individual gain. Identify
    // selected routers by the integration's diagnostic name and entry ID.
    const entries = Object.entries(await registry()).filter(([id]) => id !== groupTarget && validEntity(id));
    for (const [entry, m] of Object.entries(a.member_diagnostics_by_entry_id)) {
      const label = m.name + '@' + m.host;
      if (!a.selected_hubs.includes(label)) continue;
      const found = entries.filter(([,id]) => id === entry);
      if (found.length !== 1 || !['idle','waiting_for_sync'].includes(m.state)) return null;
      snapshot.members.push({entity:found[0][0], entry, label});
    }
    if (!sameMembers(snapshot.members.map(m => m.label), a.selected_hubs)) return null;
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
      ? a.resume_after_restart === true && ['individual_hubs', 'priority_sound_hubs'].every(k =>
        Array.isArray(a[k]) && !a[k].length)
      : a.resume_after_reconnect === true && c.member.state === 'playing_individual';
  }

  function finish(s, reason, lock = false, graceful = false) {
    if (s.closed) return;
    s.closed = true;
    locked ||= lock;
    cooldown = Date.now() + (['explicit user stop','sender disconnected','sender disconnected; owned playback stopped'].includes(reason) ? 0 : 15000);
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
    if (session === s) session = null;
    log('Session ended: ' + reason + (lock ? ' (receiver locked until addon restart)' : '') +
      '; PCM frames received=' + s.count);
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
      if(!own(s,c))return finish(s,'sender disconnected; ownership lost',false,true);
      const latest=await context(s.entity,s.entry);
      if(!current(s))return;
      if(!own(s,latest))return finish(s,'sender disconnected; ownership lost',false,true);
      await api('/services/media_player/media_stop',{entity_id:s.entity});
      if(current(s))finish(s,'sender disconnected; owned playback stopped',false,true);
    } catch(error) {
      if(current(s))finish(s,'sender disconnected; stop not confirmed: '+error.message,false,true);
    }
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
    const latest = await read();
    if (!matches(latest)) return null;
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
        if (!allowed(first, s.authority)) return finish(s, s.authority ? 'takeover source changed' : 'target busy or uncertain', false);
        latest = await context(s.entity,first.entry);
        if (!current(s) || s.detached) return;
        if (!allowed(latest, s.authority) || generation(first) !== generation(latest) ||
            ((expiredIndividual(first) || first.kind==="group" && expiredGroup(first.state)) && first.state.attributes.media_content_id !== latest.state.attributes.media_content_id) ||
            (individualAfterExpiredGroup(first) && (first.group.attributes.media_content_id !== latest.group.attributes.media_content_id || first.group.attributes.media_intent_generation !== latest.group.attributes.media_intent_generation)))
          return finish(s, s.authority ? 'takeover source changed' : 'target changed during check', false);
      }
      if (expiredIndividual(latest) || latest.kind==="group" && expiredGroup(latest.state)) log("Recovering expired AriaCast source on " + s.entity);
      if(individualAfterExpiredGroup(latest, s.startOffer ? inspectLimits : options)){
        log("Releasing expired AriaCast group before " + s.entity);
        await api("/services/media_player/media_stop",{entity_id:groupTarget});
        if(!current(s) || s.detached)return;
        const released=await context(s.entity,latest.entry);
        if(!current(s) || s.detached)return;
        if(!individualStart(released,options) || generation(released)!==generation(latest))return finish(s,"target changed during group release");
        latest=released;
      }
      if (!allowed(latest, s.authority)) return finish(s,'target changed during check');
      s.generation = generation(latest);
      s.entry = latest.entry;
      s.requested = true;
      s.deadline = Date.now() + 22000;
      if (s.authority) log('Authorized source replacement on ' + s.entity);
      await api('/services/media_player/play_media', {
        entity_id: s.entity, media_content_id: s.url, media_content_type: 'music',
        extra: { title: 'M1S AriaCast' }
      });
      if (!current(s)) return;
      const state = await context(s.entity,s.entry);
      if (!current(s)) return;
      if (!own(s, state)) return finish(s, 'ownership not confirmed', true);
      s.confirmed = true;
      s.volume = state.state.attributes?.volume_level;
      log('Playback owned by AriaCast');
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
      const player = state => ({entity:state.entity_id, name:state.attributes?.friendly_name || state.entity_id,
        state:state.state, volume:state.attributes?.volume_level ?? null});
      const individuals = [];
      for (const [entity,entry] of Object.entries(entries ?? {})) {
        const state = byId.get(entity);
        if (entity !== groupTarget && validEntity(entity) && state && individualContract(state) &&
            group.attributes.member_diagnostics_by_entry_id?.[entry])
          individuals.push({...player(state),player_id:"hub:"+entry,in_active_group:group.state === "playing" &&
            group.attributes.member_diagnostics_by_entry_id[entry].state === "playing_group"});
      }
      individuals.sort((a,b)=>a.name.localeCompare(b.name));
      return json(res,200,{receiver_id:receiverId,receiver_name:name,players:[{...player(group),player_id:"group:"+groupTarget},...individuals]});
    } catch { return json(res,503,{status:'ha_unavailable'}); }
  }

  // A read-only preflight for M1S Cast. Capturing audio is unnecessary while the target is busy.
  async function availability(req, res, entity) {
    const reply = (code, status, extra = {}) => {
      res.writeHead(code, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' });
      res.end(JSON.stringify({ status, ...extra }));
    };
    if (!permitted(peer(req))) return reply(403, 'sender_not_allowed');
    if (stopping) return reply(503, 'receiver_unavailable');
    if (session) return reply(409, 'receiver_busy');
    if (locked) return reply(423, 'receiver_locked');
    if (Date.now() < cooldown) return reply(409, 'receiver_cooldown');
    try {
      const c = await context(entity);
      const state = c.state;
      if (stopping || locked || session || Date.now() < cooldown)
        return reply(409, 'receiver_busy');
      takeoverOffer = null;
      startOffer = null;
      const a = state.attributes ?? {};
      const proposal = c.kind === 'group'
        ? safeTakeover(state, options) ? {kind:'group',mediaId:a.media_content_id,
          generation:a.media_intent_generation,members:[...a.selected_hubs],
          title:a.media_title || a.media_channel || 'Sursa actuală'} : null
        : individualTakeover(c,options);
      if (takeoverEnabled && proposal) {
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
        if (stopping || locked || session || Date.now() < cooldown) return reply(409, 'receiver_busy');
        if (!snapshot) return reply(409, 'target_unavailable');
        startOffer = {device, entity, snapshot, expires:Date.now() + TAKEOVER_TTL_MS};
        const change = reduction(snapshot);
        return reply(200, 'available', change ? {start_volume_limit:change.volume_level} : {});
      }
      if (!allowed(c,null)) {
        const status = ['playing', 'buffering', 'paused'].includes(state.state) ||
          a.resume_after_restart === true || a.resume_after_reconnect === true ||
          c.kind === 'individual' && ['playing_group','playing_individual','playing_sound'].includes(c.member.state) ||
          ['active_hubs', 'individual_hubs', 'priority_sound_hubs'].some(key =>
            Array.isArray(a[key]) && a[key].length)
          ? 'target_busy' : 'target_unavailable';
        log('Availability refused: ' + status + ' on ' + entity);
        return reply(409, status);
      }
      return reply(200, 'available');
    } catch (error) {
      log('Availability check failed: ' + error.message);
      return reply(503, 'ha_unavailable');
    }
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
        await api('/services/media_player/media_stop',{entity_id:s.entity});
        if (current(s)) finish(s,'explicit user stop');
        return json(res,200,{status:'stopped'});
      }
      const level=request?.volume;
      if (!Number.isFinite(level) || level < 0 || level > maxControlVolume)
        return json(res,400,{status:'invalid_volume'});
      const c = await context(s.entity,s.entry);
      if (!current(s) || s.userStopping || !own(s,c)) return json(res,409,{status:'session_not_owned'});
      await api('/services/media_player/volume_set',{entity_id:s.entity,volume_level:level});
      if (!current(s)) return json(res,409,{status:'session_not_owned'});
      const updated = await context(s.entity,s.entry);
      if (!current(s) || !own(s,updated)) return json(res,409,{status:'session_not_owned'});
      s.volume = updated.state.attributes?.volume_level;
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
    if (!permitted(ip) || locked || stopping ||
      (audio && !validEntity(entity)) ||
      (suppliedToken && !authority) ||
      (audio && (session || Date.now() < cooldown)) ||
      (!audio && (!['/control', '/stats'].includes(req.url) || (session && session.ip !== ip)))) {
      return socket.end('HTTP/1.1 403 Forbidden\r\nConnection: close\r\nContent-Length: 0\r\n\r\n');
    }
    const prepared = audio && !authority && startOffer && startOffer.entity === entity &&
      startOffer.device === deviceFor(req) && Date.now() <= startOffer.expires ? startOffer : null;
    if (audio) { takeoverOffer = null; startOffer = null; }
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
        entity, authority, device:deviceFor(req), startOffer:prepared, controlToken:randomUUID(),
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
        if (s.count === 1 && current(s)) void start(s);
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
          if (current(s) && !s.userStopping && !own(s, state)) finish(s, 'HA ownership lost', true);
          else if (current(s)) s.volume=state.state.attributes?.volume_level;
        } catch { if (current(s) && !s.userStopping) finish(s, 'HA state unavailable', true); }
        finally { s.checking = false; }
      }, 500);
    });
  });
  udp.on('message', (data, from) => {
    if (!locked && (permitted(from.address) || sameLan(from.address)) && data.toString().trim() === 'DISCOVER_AUDIOCAST')
      udp.send(JSON.stringify({server_name:name, receiver_id:receiverId, receiver_type:"m1s_ariacast_receiver", ip:host, port:http.address().port,
        samplerate:48000, channels:2}), from.port, from.address);
  });
  async function listen() {
    await new Promise((resolve,reject) => {
      http.once('error',reject); http.listen(tcpPort,bind,resolve);
    });
    try {
      await new Promise((resolve,reject) => {
        udp.once('error',reject); udp.bind(udpPort,'0.0.0.0',resolve);
      });
    } catch (error) { http.close(); throw error; }
    log('AriaCast listening on ' + host + ':' + http.address().port);
    return {tcp:http.address().port, udp:udp.address().port};
  }
  function close() {
    stopping = true;
    if (session) finish(session, 'receiver shutdown');
    for (const ws of socketServer.clients) ws.terminate();
    socketServer.close(); http.closeAllConnections(); http.close(); udp.close();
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
  const receiver = createReceiver(options, { api });
  await receiver.listen();
  for (const signal of ['SIGINT','SIGTERM']) process.once(signal, () => receiver.close());
}
