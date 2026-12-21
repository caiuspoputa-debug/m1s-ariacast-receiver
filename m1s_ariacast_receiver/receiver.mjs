import { createServer } from 'node:http';
import { createSocket } from 'node:dgram';
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { isIP } from 'node:net';
import { readFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';
import { WebSocketServer } from 'ws';

const FRAME_BYTES = 3840;
const MAX_PENDING = 250;
const MAX_START_PENDING = 750;
const TAKEOVER_TTL_MS = 90000;

// Only the known group entity contract is supported in this initial build.
function safeGroup(state, options) {
  const a = state.attributes ?? {};
  return state.state === 'idle' &&
    a.transport === 'clocked_shared_pcm_timeline' &&
    a.resume_after_restart === false &&
    a.source_rebuffering === false &&
    ['active_hubs', 'individual_hubs', 'priority_sound_hubs', 'offline_hubs',
      'waiting_for_sync'].every(key => Array.isArray(a[key]) && !a[key].length) &&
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

export function createReceiver(options, { api, log = console.log } = {}) {
  const { target_entity: target, receiver_name: name, stream_host: host,
    sender_ip: sender, max_start_volume: maxVolume } = options;
  if (isIP(host) !== 4 || (sender && isIP(sender) !== 4) ||
      !/^media_player\.[a-z0-9_]+$/.test(target) ||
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
  const takeoverEnabled = Boolean(sender) && options.allow_takeover !== false;
  const peer = req => req.socket.remoteAddress?.replace(/^::ffff:/, '');
  const permitted = ip => sender ? ip === sender : ip?.startsWith(host.split('.').slice(0, 3).join('.') + '.');
  const current = s => session === s && !s.closed && !stopping;
  const getState = () => api('/states/' + target);
  const own = (s, state) => state.attributes?.media_content_id === s.url &&
    ['playing', 'buffering'].includes(state.state) &&
    state.attributes?.resume_after_restart === true &&
    state.attributes?.media_intent_generation === s.generation + 1 &&
    ['individual_hubs', 'priority_sound_hubs'].every(k =>
      Array.isArray(state.attributes[k]) && !state.attributes[k].length);

  function finish(s, reason, lock = false, graceful = false) {
    if (s.closed) return;
    s.closed = true;
    locked ||= lock;
    cooldown = Date.now() + 15000;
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

  async function start(s) {
    try {
      const first = await getState();
      if (!current(s)) return;
      const allowed = state => s.authority
        ? matchesTakeover(state, s.authority, options)
        : safeGroup(state, options);
      if (!allowed(first)) return finish(s, s.authority ? 'takeover source changed' : 'target busy or uncertain', !s.authority);
      const latest = await getState();
      if (!current(s)) return;
      if (!allowed(latest) ||
          first.attributes.media_intent_generation !== latest.attributes.media_intent_generation)
        return finish(s, s.authority ? 'takeover source changed' : 'target changed during check', !s.authority);
      s.generation = latest.attributes.media_intent_generation;
      s.requested = true;
      s.deadline = Date.now() + 22000;
      if (s.authority) log('Authorized group source replacement');
      await api('/services/media_player/play_media', {
        entity_id: target, media_content_id: s.url, media_content_type: 'music',
        extra: { title: 'M1S AriaCast' }
      });
      if (!current(s)) return;
      const state = await getState();
      if (!current(s)) return;
      if (!own(s, state)) return finish(s, 'ownership not confirmed', true);
      s.confirmed = true;
      log('Playback owned by AriaCast');
    } catch (error) {
      if (current(s)) finish(s, 'HA request failed: ' + error.message, true);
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

  // A read-only preflight for M1S Cast. Capturing audio is unnecessary while the target is busy.
  async function availability(req, res) {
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
      const state = await getState();
      if (stopping || locked || session || Date.now() < cooldown)
        return reply(409, 'receiver_busy');
      takeoverOffer = null;
      if (takeoverEnabled && safeTakeover(state, options)) {
        const a = state.attributes;
        takeoverOffer = {
          token: randomUUID(), ip: peer(req), expires: Date.now() + TAKEOVER_TTL_MS,
          mediaId: a.media_content_id, generation: a.media_intent_generation,
          members: [...a.selected_hubs]
        };
        return reply(409, 'takeover_available', {
          token: takeoverOffer.token,
          title: String(a.media_title || a.media_channel || 'Sursa actuală').slice(0, 120)
        });
      }
      if (!safeGroup(state, options)) {
        const a = state.attributes ?? {};
        const status = ['playing', 'buffering', 'paused'].includes(state.state) ||
          a.resume_after_restart === true ||
          ['active_hubs', 'individual_hubs', 'priority_sound_hubs'].some(key =>
            Array.isArray(a[key]) && a[key].length)
          ? 'target_busy' : 'target_unavailable';
        log('Availability refused: ' + status);
        return reply(409, status);
      }
      return reply(200, 'available');
    } catch (error) {
      log('Availability check failed: ' + error.message);
      return reply(503, 'ha_unavailable');
    }
  }
  const http = createServer(async (req, res) => {
    if (req.method === 'GET' && req.url === '/availability') return availability(req, res);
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
      muxer.stdin.on('error', () => finish(s, 'muxer stdin failed', true));
      muxer.on('error', () => finish(s, 'muxer failed', true));
      muxer.on('exit', () => { if (current(s)) finish(s, 'muxer exited', true); });
      muxer.stderr.resume();
      muxer.stdout.pipe(res);
      res.on('close', () => { if (current(s)) finish(s, 'HA stream disconnected', true); });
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
    const suppliedToken = req.headers['x-m1s-takeover'];
    const authority = audio && suppliedToken && takeoverOffer &&
      takeoverOffer.token === suppliedToken && takeoverOffer.ip === ip &&
      takeoverOffer.expires >= Date.now() ? takeoverOffer : null;
    if (!permitted(ip) || locked || stopping ||
      (suppliedToken && !authority) ||
      (audio && (session || Date.now() < cooldown)) ||
      (!audio && (!['/control', '/stats'].includes(req.url) || (session && session.ip !== ip)))) {
      return socket.end('HTTP/1.1 403 Forbidden\r\nConnection: close\r\nContent-Length: 0\r\n\r\n');
    }
    if (audio) takeoverOffer = null;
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
        authority, channels: new Set([ws]), queue: [], queueLimit: MAX_START_PENDING,
        count: 0, closed: false, lastFrame: Date.now() };
      session = s;
      ws.send(JSON.stringify({status:'READY', sample_rate:48000, channels:2, frame_size:FRAME_BYTES}));
      ws.on('message', (data, binary) => {
        if (!current(s) || !binary) return;
        if (data.length !== FRAME_BYTES) return finish(s, 'invalid PCM size', true);
        s.lastFrame = Date.now();
        s.count++;
        writeFrame(s, data);
        if (s.count === 1 && current(s)) void start(s);
      });
      ws.on('close', () => finish(s, 'sender disconnected', !s.confirmed && s.requested, true));
      s.monitor = setInterval(async () => {
        if (!current(s)) return;
        if (Date.now() - s.lastFrame > 5000) return finish(s, 'sender timed out', true);
        if (s.requested && !s.confirmed && Date.now() > s.deadline)
          return finish(s, 'HA confirmation timed out', true);
        if (!s.confirmed || s.checking) return;
        s.checking = true;
        try {
          const state = await getState();
          if (current(s) && !own(s, state)) finish(s, 'HA ownership lost', true);
        } catch { if (current(s)) finish(s, 'HA state unavailable', true); }
        finally { s.checking = false; }
      }, 500);
    });
  });
  udp.on('message', (data, from) => {
    if (!locked && permitted(from.address) && data.toString().trim() === 'DISCOVER_AUDIOCAST')
      udp.send(JSON.stringify({server_name:name, ip:host, port:http.address().port,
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
