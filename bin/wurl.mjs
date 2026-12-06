#!/usr/bin/env node
// wurl: curl for WebRTC. Join a PSP site's network and room as a browserless
// peer and report every step: relay, registration, discovery, WebRTC
// negotiation, data channel, round trips.
import { parseArgs } from 'node:util';
import { containWeriftErrors, installWebRTC, weriftErrors } from '../src/webrtc.js';
import { resolveTarget } from '../src/target.js';
import { startPeer } from '../src/peer.js';
import { costDelta, formatCost, readCost } from '../src/cost.js';

function isLocalRelay(url) {
  try {
    const host = new URL(url).hostname.replace(/^\[|\]$/g, '').toLowerCase();
    // .test is reserved (RFC 2606): never a public relay, so test hostnames count as local.
    return host === 'localhost' || host.endsWith('.localhost') || host.endsWith('.local') || host.endsWith('.test') || host === '::1'
      || host === 'host.docker.internal' || /^127\./.test(host) || /^10\./.test(host) || /^192\.168\./.test(host)
      || /^172\.(1[6-9]|2\d|3[01])\./.test(host);
  } catch {
    return false;
  }
}

// Many peers against a public relay can use up its daily limits and slow every app on it (a
// 50-peer test spent the free plan's 100,000 requests in an hour). Up to this many is a test;
// more needs a relay on this machine or network, or a relay of yours and its owner's load-test
// pass (--load-pass, from console.peerpigeon.io). Relays also limit what one address may do on
// their own (freertc src/relay-limits.js).
const PUBLIC_PEER_LIMIT = 5;

const HELP = `usage: wurl [options] <url>

  <url>  a PSP site, e.g. "https://decentralize.ooo/?network=network:test&room=room-1",
         or a relay URL (wss://host/ws). network and room come from the URL's
         ?network= and ?room= (also networkName / sessionId), else network:test / room:test.

options:
  -n, --network <name>   network to join (overrides the URL)
  -r, --room <id>        room to join (overrides the URL)
      --signal <url>     relay to use instead of the one the URL implies; a comma-separated
                         list spreads the peers over several relays (peer i uses the i-th, round robin)
      --cost <urls>      comma-separated Node relays (freertc scripts/node-relay.mjs) to read
                         /debug/cost from before and after the run: the Worker requests,
                         Durable Object requests and messages, and D1 queries the run cost them,
                         as Cloudflare would bill the same relay code
  -p, --peers <n>        run n peers in this process (default 1, or 10 with --messages); they also
                         connect to each other.
                         More than ${PUBLIC_PEER_LIMIT} need a home relay (the federation lists it as relay_kind
                         local), a relay on this machine or network, or --load-pass
      --load-pass <pass> load-test a public relay of yours: the pass console.peerpigeon.io makes for it
                         (Relays → the relay → Load test), with --signal naming that relay. Only its
                         owner can make one; it runs out when the console said, and the relay keeps
                         the test's peers to itself (nothing reaches other relays)
  -c, --connect <n>      connections each peer dials, at most (default 4)
  -t, --time <s>         longest run, in seconds (default 20); wurl stops sooner once
                         every peer has settled (connected or failed, round trips measured)
  -d, --data <text>      send this on each data channel when it opens
  -v, --verbose          also show freertc's own signaling and WebRTC log
  -s, --silent           only the summary
  -m, --messages         PeerPigeon test: every peer broadcasts once and sends one direct message
                         to a peer it is usually not linked to; reports delivery and latency.
                         Peers join at their own random times; once the mesh is formed and settled
                         (one group, minPeers links each, held for --settle), each sends at its own
                         random times
      --join-window <s>  with --messages: peers join at random times within this (default 20)
      --send-spread <s>  with --messages: each send waits a random 0..s after the last (default 10)
      --phased           with --messages: the old lockstep test instead (all join at once, the mesh
                         forms and holds for --settle, then all broadcasts, then all direct messages)
                         The topology comes from the URL, as on PeerPigeon's page:
                         ?topology=token-ring|star|partial-mesh|dense-mesh (default token-ring),
                         or ?minPeers= ?maxPeers= ?tolerantPeers= directly
      --min-links <n>    with --messages: override minPeers
      --max-links <n>    with --messages: override maxPeers
      --tolerant <n>     with --messages: override tolerantPeers
      --soak <s>         with --messages: a long run instead. The peers join and stay for s seconds
                         (28800 is 8 hours). Every --round seconds each peer sends one broadcast and one
                         direct message, and wurl reports how many arrived; once a minute it reports the
                         mesh (seconds in one group, most groups, links that went down). Run it on
                         several machines in the same room to soak one mesh across them
      --round <s>        with --soak: seconds between rounds of messages (default 300; 0 for none)
      --hold             the peers join and stay until Ctrl-C: no messages, no pass or fail, one
                         status line updating in place. For testing the mesh by hand
      --wait <s>         with --messages: how long to wait for messages to arrive (default 20)
      --chess            PigeonChess computer players: -p bots (default 2), each a PeerPigeon peer in
                         PigeonChess's mesh with a key of its own (kept in ~/.wurl/chess-bots), that sign
                         up for tournaments and play their games with Stockfish, until Ctrl-C. The mesh
                         is pigeonchess / global unless -n / -r say otherwise. The bots use only the relay
                         --signal names; with none, the relay on this machine or a home relay, never a
                         cloud relay (billed for every hour a connection stays open)
      --level <name>     with --chess: easy, medium, hard, master, or mixed (each bot a different one;
                         default)
      --join <name|id|all>  with --chess: the tournaments to sign up for: every open one with room (all,
                         the default), or the one with this name (any case) or id
      --create <name>    with --chess: the first bot creates a tournament by this name, and all sign up
      --players <n>      with --create: it starts when n have signed up (default: the number of bots)
      --clock <m+i>      with --create: its time control (default 3+2; 0 for no clock)
      --format <f>       with --create: round-robin (default; up to 16), swiss or arena (up to 100)
      --rounds <n>       with --format swiss: how many rounds (default 5)
      --duration <min>   with --format arena: how long it runs, in minutes (default 60; 5 to 1440)
      --settle <s>       with --messages: how long the formed mesh must hold steady before anyone sends (default 3)
      --webrtc <engine>  with --messages: native (node-datachannel, C++), werift (JavaScript), or auto:
                         native when node-datachannel is installed, else werift (default auto).
                         Each peer runs in its own Node process
      --json             the summary as JSON
  -h, --help

exit status: 0 every peer registered and connected to at least one other peer
  (with --messages: one mesh, and every broadcast and direct message arrived; else 1);
  6 the relay couldn't be reached; 7 signaling failed before registering;
  52 registered, but nobody else is in the room; 28 peers were found but none connected.
`;

let args;
try {
  args = parseArgs({
    allowPositionals: true,
    options: {
      network: { type: 'string', short: 'n' },
      room: { type: 'string', short: 'r' },
      signal: { type: 'string' },
      peers: { type: 'string', short: 'p' },
      messages: { type: 'boolean', short: 'm', default: false },
      'min-links': { type: 'string' },
      'max-links': { type: 'string' },
      tolerant: { type: 'string' },
      wait: { type: 'string', default: '20' },
      settle: { type: 'string', default: '3' },
      phased: { type: 'boolean', default: false },
      soak: { type: 'string' },
      round: { type: 'string', default: '300' },
      'join-window': { type: 'string', default: '20' },
      webrtc: { type: 'string', default: 'auto' },
      'send-spread': { type: 'string', default: '10' },
      connect: { type: 'string', short: 'c', default: '4' },
      time: { type: 'string', short: 't', default: '20' },
      data: { type: 'string', short: 'd' },
      verbose: { type: 'boolean', short: 'v', default: false },
      silent: { type: 'boolean', short: 's', default: false },
      json: { type: 'boolean', default: false },
      'load-pass': { type: 'string' },
      hold: { type: 'boolean', default: false },
      chess: { type: 'boolean', default: false },
      level: { type: 'string', default: 'mixed' },
      join: { type: 'string', default: 'all' },
      create: { type: 'string' },
      players: { type: 'string' },
      clock: { type: 'string', default: '3+2' },
      format: { type: 'string', default: 'round-robin' },
      rounds: { type: 'string' },
      duration: { type: 'string' },
      cost: { type: 'string' },
      help: { type: 'boolean', short: 'h', default: false },
    },
  });
} catch (error) {
  console.error(`wurl: ${error.message}\n\n${HELP}`);
  process.exit(2);
}
const { values: opt, positionals } = args;
// --hold: the peers join and stay until Ctrl-C. No messages, no pass or fail;
// one status line that updates in place. For testing the mesh by hand.
if (opt.hold) {
  opt.messages = true;
  opt.soak = opt.soak ?? String(7 * 24 * 3600); // a week (setTimeout tops out near 24 days)
  opt.round = '0';
}
if (opt.help || positionals.length !== 1) {
  (opt.help ? console.log : console.error)(HELP);
  process.exit(opt.help ? 0 : 2);
}

let target;
try {
  target = resolveTarget(positionals[0], {
    network: opt.network, room: opt.room, signal: opt.signal,
    minPeers: opt['min-links'], maxPeers: opt['max-links'], tolerantPeers: opt.tolerant,
  });
} catch (error) {
  console.error(`wurl: ${error.message}`);
  process.exit(2);
}

const PEERS = Math.max(opt.messages || opt.chess ? 2 : 1, Number.parseInt(opt.peers ?? '', 10) || (opt.messages ? 10 : opt.chess ? 2 : 1));
const CONNECT = Math.max(1, Number.parseInt(opt.connect, 10) || 4);
const TIME_S = Math.max(1, Number(opt.time) || 20);
const quiet = opt.silent || opt.json;

// With no relay named, --messages peers choose their own, as browsers on the
// page do: relays in the DNS relay directory first (home relays, reached
// with no cloud relay in the way). Only when none is listed do they use the
// relay the URL implies.
if (target.auto && (opt.messages || opt.chess)) {
  const { lookupDirectRelays, directoryRecordUrl } = await import('freertc/client');
  const listed = await lookupDirectRelays({ network: target.network, room: target.room }).catch(() => []);
  if (listed.length) {
    if (!quiet) {
      console.error(`wurl: relays from the DNS directory (peers choose; each falls back on its own):`);
      for (const record of listed) console.error(`  ${record.name || record.node_id.slice(0, 8)}  ${directoryRecordUrl(record).split('&tunnel=')[0]}`);
    }
    if (PEERS > PUBLIC_PEER_LIMIT || opt.chess) {
      // A stress run, or computer players (which stay for hours): a relay on this machine, else
      // directory relays on this network, never a cloud relay, a tunnel, or anyone else's relay.
      const { networkInterfaces } = await import('node:os');
      const mine = Object.values(networkInterfaces()).flat().filter((entry) => entry && entry.family === 'IPv4' && !entry.internal).map((entry) => entry.address);
      const lanHosts = (record) => (record.lan || []).map((endpoint) => endpoint.split(':')[0]);
      const subnet = (ip) => ip.split('.').slice(0, 3).join('.');
      const here = listed.filter((record) => lanHosts(record).some((host) => mine.includes(host)));
      const nearby = listed.filter((record) => lanHosts(record).some((host) => mine.some((ip) => subnet(ip) === subnet(host))));
      // Which relays this machine can actually reach. The relay on this
      // machine first, by its loopback port (no router, UDP or firewall rule
      // in the way), when it answers and is federated; then every directory
      // relay that opens a direct channel from here, tried now in parallel:
      // the one on this machine, then this network, then the rest. A relay
      // that is listed but does not answer is left out.
      const local = await fetch('http://127.0.0.1:8788/health', { signal: AbortSignal.timeout(2_000) })
        .then((r) => (r.ok ? r.json() : null)).catch(() => null);
      const localUrl = String(local?.relay_url || '');
      const localFree = /^ws:\/\//.test(localUrl) && !/^ws:\/\/(127\.|localhost|10\.|192\.168\.|172\.(1[6-9]|2\d|3[01])\.)/.test(localUrl);
      if (local && !localFree && !quiet) console.error(`wurl: the relay on this machine is ${localUrl.startsWith('wss:') ? `federated through a cloud tunnel (${localUrl})` : `not federated yet (${localUrl})`}; not using it`);
      const noTunnel = (record) => directoryRecordUrl({ ...record, tunnel: null });
      const { installWebRTC } = await import('../src/webrtc.js');
      await installWebRTC({ engine: ['native', 'werift', 'auto'].includes(opt.webrtc) ? opt.webrtc : 'auto' });
      const { directRelayChannel } = await import('freertc/client');
      const reaches = async (record) => {
        try {
          const { pc } = await directRelayChannel(noTunnel(record), { timeoutMs: 6_000 });
          try { pc.close(); } catch {}
          return true;
        } catch {
          return false;
        }
      };
      const rank = (record) => (here.includes(record) ? 0 : nearby.includes(record) ? 1 : 2);
      // Only this machine's and this network's: someone else's relay is theirs to load-test.
      const answered = await Promise.all(listed.map((record) => (rank(record) < 2 ? reaches(record) : false)));
      const reachable = listed.filter((_, i) => answered[i]);
      reachable.sort((a, b) => rank(a) - rank(b));
      if (!quiet) {
        for (const [i, record] of listed.entries()) {
          console.error(`  ${answered[i] ? 'reachable  ' : rank(record) < 2 ? 'no answer  ' : 'not yours  '} ${record.name || record.node_id.slice(0, 8)} ${noTunnel(record).split('?')[0].replace(/\/sha256\/.*/, '')}${here.includes(record) ? ' (this machine)' : nearby.includes(record) ? ' (this network)' : ''}`);
        }
      }
      if (localFree) {
        target.signalUrls = ['ws://127.0.0.1:8788/ws'];
      } else if (reachable.length) {
        const best = rank(reachable[0]);
        target.signalUrls = reachable.filter((record) => rank(record) === best).map(noTunnel);
      } else {
        console.error('wurl: no relay on this machine or network answers; start one (FREERTC_FEDERATION=off npx freertc dev),');
        console.error('  or load-test a relay of yours with --signal <it> --load-pass <its pass from console.peerpigeon.io>');
        process.exit(6);
      }
      target.nearby = new Set(target.signalUrls);
      target.signalUrl = target.signalUrls[0];
      target.chosen = true;
      if (!quiet) console.error(`wurl: stress run: peers use ${localFree ? `the relay on this machine, at ws://127.0.0.1:8788 (federated as ${localUrl})` : `${target.signalUrls.length === 1 ? 'the reachable relay' : 'the reachable relays'} ${rank(reachable[0]) === 0 ? 'on this machine' : rank(reachable[0]) === 1 ? 'on this network' : 'elsewhere'}`} only, no cloud relay or tunnel`);
    } else {
      target.signalUrl = 'auto';
      target.signalUrls = ['auto'];
    }
  } else if (PEERS <= PUBLIC_PEER_LIMIT) {
    // Not in the DNS directory: every federated relay is a bootstrap, so ask the federation which relays
    // there are (GET /api/v1/relays, one request) and use the home relays (relay_kind 'local', not a
    // cloud relay) that answer from here: no Cloudflare request limit on those.
    const base = String(target.signalUrl || '').replace(/^ws(s?):\/\//, 'http$1://').replace(/\/ws(\?.*)?$/, '');
    const federated = await fetch(`${base}/api/v1/relays`, { signal: AbortSignal.timeout(5_000) })
      .then((r) => (r.ok ? r.json() : null)).catch(() => null);
    const homes = (Array.isArray(federated?.relays) ? federated.relays : Array.isArray(federated) ? federated : [])
      .filter((relay) => relay?.relay_kind === 'local' && /^wss?:\/\//.test(String(relay.url || '')));
    const answers = await Promise.all(homes.map((relay) => fetch(`${relay.url.replace(/^ws(s?):\/\//, 'http$1://').replace(/\/ws$/, '')}/health`, { signal: AbortSignal.timeout(4_000) })
      .then((r) => r.ok).catch(() => false)));
    const reachable = homes.filter((_, i) => answers[i]).map((relay) => relay.url);
    if (!quiet) {
      console.error(`wurl: no relay in the DNS directory; federated home relays${homes.length ? '' : ': none'}`);
      for (const [i, relay] of homes.entries()) console.error(`  ${answers[i] ? 'reachable  ' : 'no answer  '} ${relay.name || String(relay.node_id || '').slice(0, 8)} ${relay.url}`);
    }
    if (reachable.length) {
      target.signalUrls = reachable;
      target.signalUrl = reachable[0];
      target.chosen = true;
      if (!quiet) console.error(`wurl: peers use ${reachable.length === 1 ? 'the federated home relay' : 'the federated home relays'} ${reachable.join(', ')}`);
    } else if (opt.chess) {
      // Computer players stay for hours: never on a cloud relay (it is billed for every hour a
      // connection stays open), unless --signal names one.
      console.error('wurl: no relay on this machine or a federated home relay answers; start one (npx freertc dev),');
      console.error('  or name one with --signal');
      process.exit(6);
    } else if (!quiet) {
      console.error(`wurl: no federated home relay answers; using ${target.signalUrl}`);
    }
  }
}

// A load test of a relay of yours: the pass must be for the relay --signal names, signed by the
// key it was claimed with, and running. The peers then carry it (?load_test=), and the relay lets
// them past its limits and keeps them to itself.
let loadPass = null;
if (opt['load-pass']) {
  const [nodeId, until, sig] = String(opt['load-pass']).trim().split('.');
  loadPass = { nodeId, until: Number(until), sig };
  if (!/^[0-9a-f]{64}$/.test(nodeId || '') || !Number.isSafeInteger(loadPass.until) || !sig) {
    console.error('wurl: that is not a load-test pass; copy it from console.peerpigeon.io (Relays → the relay → Load test)');
    process.exit(2);
  }
  if (!opt.signal) {
    console.error('wurl: --load-pass needs --signal <the relay it is for>');
    process.exit(2);
  }
  const { verifyOwnerProof } = await import('freertc/relay-owner');
  const { formatLoadTestPass, loadTestText } = await import('freertc/relay-limits');
  const { verifyMessage } = await import('unsea');
  const { randomBytes } = await import('node:crypto');
  const problem = async (url) => {
    if (loadPass.until <= Date.now()) return 'the pass has run out; make another in the console';
    const nonce = randomBytes(16).toString('hex');
    const base = url.replace(/^ws(s?):\/\//, 'http$1://').replace(/\/ws(\?.*)?$/, '');
    const answer = await fetch(`${base}/api/v1/owner?nonce=${nonce}`, { signal: AbortSignal.timeout(8_000) }).then((r) => r.json()).catch(() => null);
    if (!answer?.ok) return 'it does not say who owns it (an older relay, or not reachable)';
    if (!answer.owner) return 'nobody has claimed it (npx freertc claim <account key>)';
    if (!(await verifyOwnerProof(answer, { nonce, owner: answer.owner }))) return 'its answer about its owner does not check out';
    if (answer.node_id !== loadPass.nodeId) return 'the pass is for another relay';
    try {
      if (!(await verifyMessage(loadTestText(loadPass.nodeId, loadPass.until), loadPass.sig, answer.owner))) return 'the pass is not signed by its owner';
    } catch { return 'the pass is not signed by its owner'; }
    return null;
  };
  for (const url of target.signalUrls) {
    if (isLocalRelay(url)) continue;
    const why = await problem(url);
    if (why) {
      console.error(`wurl: not load-testing ${url}: ${why}`);
      process.exit(2);
    }
  }
  const query = formatLoadTestPass(loadPass.until, loadPass.sig);
  target.signalUrls = target.signalUrls.map((url) => {
    const u = new URL(url);
    u.searchParams.set('load_test', query);
    return u.toString();
  });
  target.signalUrl = target.signalUrls[0];
  if (!quiet) console.error(`wurl: load test of your relay ${opt.signal}, until ${new Date(loadPass.until).toLocaleString()}; its peers stay on it`);
}

// A home relay (the federation lists it as relay_kind 'local': a relay someone runs on their own machine,
// not a Cloudflare one) can take more than a few peers too. Asked of the relay itself (its own list of the
// federation), so not even this question goes to a cloud relay.
const baseOf = (url) => url.replace(/^ws(s?):\/\//, 'http$1://').replace(/\/ws(\?.*)?$/, '').replace(/\?.*$/, '');
async function isHomeRelay(url) {
  const base = baseOf(url);
  // Its own word first (/health: a cloud relay says 'cloud'), then the federation's list.
  const health = await fetch(`${base}/health`, { signal: AbortSignal.timeout(5_000) }).then((r) => (r.ok ? r.json() : null)).catch(() => null);
  if (health?.relay_kind === 'local') return true;
  if (health?.relay_kind === 'cloud') return false;
  const listed = await fetch(`${base}/api/v1/relays`, { signal: AbortSignal.timeout(5_000) })
    .then((r) => (r.ok ? r.json() : null)).catch(() => null);
  const relays = Array.isArray(listed?.relays) ? listed.relays : Array.isArray(listed) ? listed : [];
  return relays.some((relay) => relay?.relay_kind === 'local' && baseOf(String(relay.url || '')) === base);
}
if (PEERS > PUBLIC_PEER_LIMIT && !loadPass) {
  for (const url of target.signalUrls) {
    if (isLocalRelay(url) || target.nearby?.has(url)) continue;
    if (await isHomeRelay(url)) {
      (target.nearby ??= new Set()).add(url);
      if (!quiet) console.error(`wurl: ${baseOf(url)} is a home relay (relay_kind local): no Cloudflare limit on its peers`);
    }
  }
}

if (PEERS > PUBLIC_PEER_LIMIT && !loadPass && !target.signalUrls.every((url) => isLocalRelay(url) || target.nearby?.has(url))) {
  console.error(`wurl: ${PEERS} peers on ${target.signalUrl}: more than ${PUBLIC_PEER_LIMIT} only on a home relay (relay_kind local), a relay on this machine or network,`);
  console.error(`  or on a relay of yours with its load-test pass: --signal <your relay> --load-pass <pass from console.peerpigeon.io>.`);
  console.error(`  A local relay: FREERTC_FEDERATION=off npx freertc dev, then --signal ws://127.0.0.1:8788/ws`);
  process.exit(2);
}
const many = PEERS > 1;
const short = (peerId) => String(peerId || '').slice(0, 8) || '?';
const t = (seconds) => `${seconds.toFixed(2)}s`;
// The status line redraws in place on a terminal; piped or redirected, each
// update is its own line, so a log still reads in order.
const LIVE = process.stderr.isTTY === true;
let statusLine = null;

/**
 * A line redrawn in place on a terminal, shown whole: a line wider than the
 * terminal wraps onto the rows below, and the next draw clears all of them.
 * (It used to be cut at the terminal's width, so the end was lost.)
 */
function liveLine(stream) {
  let rows = 0;
  const rowsOf = (text) => {
    const columns = stream.columns || 0;
    const width = [...text.replace(/\x1b\[[0-9;]*[A-Za-z]/g, '')].length;
    return columns > 0 ? Math.max(1, Math.ceil(width / columns)) : 1;
  };
  const clear = () => {
    if (rows > 1) stream.write(`\x1b[${rows - 1}A`);
    if (rows > 0) stream.write('\r\x1b[J');
    rows = 0;
  };
  return {
    draw(text) {
      clear();
      stream.write(text);
      rows = rowsOf(text);
    },
    clear,
    /** Leave the line where it is and move below it. */
    end() {
      if (rows > 0) stream.write('\n');
      rows = 0;
    },
  };
}

const statusDisplay = liveLine(process.stderr);
const say = (line) => {
  if (quiet) return;
  if (LIVE && statusLine !== null) statusDisplay.clear();
  process.stderr.write(`${line}\n`);
  if (LIVE && statusLine !== null) statusDisplay.draw(statusLine);
};
const status = (line) => {
  if (quiet) return;
  if (!LIVE) { process.stderr.write(`${line}\n`); return; }
  statusLine = line;
  statusDisplay.draw(line);
};
const endStatus = () => {
  if (LIVE && statusLine !== null && !quiet) statusDisplay.end();
  statusLine = null;
};

await installWebRTC();
containWeriftErrors();

const COST_URLS = opt.cost ? opt.cost.split(',').map((url) => url.trim()).filter(Boolean) : [];
const costBefore = COST_URLS.length ? await readCost(COST_URLS) : null;
async function reportCost({ peers, links, json }) {
  if (!costBefore) return null;
  // Let in-flight federation work (provider publishes, queued forwards) land first.
  await new Promise((resolve) => setTimeout(resolve, 1500));
  const rows = costDelta(costBefore, await readCost(COST_URLS));
  if (json) console.log(JSON.stringify({ cost: rows, peers, links }, null, 2));
  else for (const line of formatCost(rows, { peers, links })) console.log(line);
  return rows;
}

// --chess: PigeonChess computer players, until Ctrl-C.
if (opt.chess) {
  const { runChessBots, parseClock, LEVELS } = await import('../src/chess.js');
  if (opt.level !== 'mixed' && !LEVELS.includes(opt.level)) {
    console.error(`wurl: --level is one of ${LEVELS.join(', ')} or mixed`);
    process.exit(2);
  }
  const named = (key) => new URL(positionals[0].includes('://') ? positionals[0] : `https://${positionals[0]}`).searchParams.has(key);
  const network = opt.network ?? (named('network') || named('networkName') ? target.network : 'pigeonchess');
  const room = opt.room ?? (named('room') || named('sessionId') ? target.room : 'global');
  let create = null;
  try {
    if (opt.create) {
      if (!['round-robin', 'swiss', 'arena'].includes(opt.format)) throw new Error(`--format: round-robin, swiss or arena, not ${opt.format}`);
      const players = Math.max(2, Number.parseInt(opt.players ?? '', 10) || PEERS);
      create = {
        name: opt.create, format: opt.format, timeControl: parseClock(opt.clock), start: { kind: 'players', players },
        // Round robin: as many as start it; Swiss and arena: room for others to join (arena: even late).
        maxPlayers: opt.format === 'round-robin' ? Math.min(16, Math.max(PEERS, players)) : 100,
        ...(opt.format === 'swiss' ? { rounds: Number.parseInt(opt.rounds ?? '', 10) || 5 } : {}),
        ...(opt.format === 'arena' ? { minutes: Number.parseInt(opt.duration ?? '', 10) || 60 } : {}),
      };
    }
  } catch (error) {
    console.error(`wurl: ${error.message}`);
    process.exit(2);
  }
  const say = (text) => console.log(text);
  say(`* wurl --chess: ${PEERS} computer players (${opt.level}) on ${target.signalUrls.join(', ')}, ${network} / ${room}; ${create ? `creating "${create.name}"` : `signing up for ${opt.join === 'all' ? 'every open tournament' : `"${opt.join}"`}`}. Ctrl-C to stop.`);
  const run = runChessBots({
    bots: PEERS, level: opt.level, join: opt.join, create, prefix: 'wurlbot',
    // The relays found above (this machine's, else a home relay's), or the one --signal names: never a cloud relay by default.
    signalUrls: target.signalUrls, network, room, engine: opt.webrtc, say,
  });
  process.on('SIGINT', () => { say('* stopping'); run.stop(); setTimeout(() => process.exit(0), 3000).unref(); });
  await run.done;
  process.exit(0);
}

if (opt.messages && opt.soak !== undefined) {
  const soakS = Number(opt.soak);
  if (!Number.isFinite(soakS) || soakS < 60) {
    console.error('wurl: --soak takes the number of seconds to run, at least 60 (28800 is 8 hours)');
    process.exit(2);
  }
  // --round 0: no messages at all, only the mesh report (for watching the mesh by hand).
  const roundS = opt.round === '0' ? 0 : Math.max(30, Number(opt.round) || 300);
  const { runSoakTest, clock } = await import('../src/soak.js');
  const tp = target.topology;
  const line = (text) => console.log(`* ${text}`);
  // --hold on a terminal: the mesh reports overwrite one line instead of adding lines.
  const live = opt.hold && process.stdout.isTTY;
  const holdDisplay = liveLine(process.stdout);
  const report = live ? (text) => holdDisplay.draw(`* ${text}`) : line;
  if (opt.hold) {
    for (const signal of ['SIGINT', 'SIGTERM']) process.on(signal, () => { if (live) holdDisplay.end(); console.log('* stopped; the peers are leaving'); process.exit(0); });
  }
  line(`wurl ${opt.hold ? '--hold' : '--messages --soak'}: ${PEERS} PeerPigeon peers on ${target.signalUrls.join(', ')}, network ${target.network}, room ${target.room}${opt.hold ? '' : `, for ${clock(soakS)}`}`);
  line(`topology ${tp.name}: minPeers ${tp.minPeers}, maxPeers ${tp.maxPeers}, tolerantPeers ${tp.tolerantPeers} (from ${tp.source})`);
  line(opt.hold
    ? `peers join at random times within ${opt['join-window']}s and stay until Ctrl-C; no messages; the mesh ${process.stdout.isTTY ? 'on one line, updated every minute' : 'reported every minute'}`
    : `peers join at random times within ${opt['join-window']}s and stay; ${roundS ? `a round of messages every ${roundS}s` : 'no messages'}, a mesh report every minute`);
  const result = await runSoakTest({
    target,
    peers: PEERS,
    soakS,
    roundS,
    waitS: Math.max(1, Number(opt.wait) || 20),
    joinWindowS: Math.max(0, Number(opt['join-window'] ?? 20)),
    sendSpreadS: Math.max(0, Number(opt['send-spread'] ?? 10)),
    webrtc: ['native', 'werift', 'auto'].includes(opt.webrtc) ? opt.webrtc : 'auto',
    onLine: report,
  });
  if (opt.hold) process.exit(0);
  const pct = (got, want) => (want ? `${((100 * got) / want).toFixed(2)}%` : '-');
  const perfect = result.rounds.filter((r) => r.bGot === r.bWant && r.dGot === r.dWant).length;
  const worst = result.rounds.reduce((low, r) => {
    const rate = (r.bGot + r.dGot) / Math.max(1, r.bWant + r.dWant);
    return !low || rate < low.rate ? { round: r.round + 1, rate } : low;
  }, null);
  if (opt.json) {
    console.log(JSON.stringify(result, null, 2));
  } else {
    console.log(`mesh       formed at ${result.firstFormedAt === null ? 'never' : clock(result.firstFormedAt)}; one group ${result.measuredSeconds ? `${((100 * result.oneGroupSeconds) / result.measuredSeconds).toFixed(2)}% of the time` : '-'} (most ${result.maxGroups} groups); ${result.linkDowns} links went down${Object.keys(result.linkDownReasons).length ? ` (${Object.entries(result.linkDownReasons).sort((a, b) => b[1] - a[1]).map(([why, n]) => `${why} ${n}`).join(', ')})` : ''}`);
    const dials = Object.entries(result.dialReasons ?? {}).sort((x, y) => y[1] - x[1]);
    console.log(`dials      ${dials.reduce((n, [, c]) => n + c, 0)}${dials.length ? ` (${dials.map(([why, c]) => `${why} ${c}`).join(', ')}; @max: the peer already had maxPeers links)` : ''}`);
    console.log(`rounds     ${result.rounds.length}, ${perfect} with every message delivered${worst && perfect < result.rounds.length ? `; worst round ${worst.round} (${(100 * worst.rate).toFixed(1)}%)` : ''}`);
    console.log(`broadcast  ${result.broadcast.got}/${result.broadcast.want} deliveries (${pct(result.broadcast.got, result.broadcast.want)})`);
    console.log(`direct     ${result.direct.got}/${result.direct.want} delivered (${pct(result.direct.got, result.direct.want)})`);
    const ok = result.rounds.length > 0 && perfect === result.rounds.length;
    console.log(`result     ${ok ? 'OK' : 'FAIL'} (${clock(result.ranS)})`);
  }
  process.exit(result.rounds.length > 0 && perfect === result.rounds.length ? 0 : 1);
}

if (opt.messages) {
  const { runMessageTest } = await import('../src/messages.js');
  const tp = target.topology;
  say(`* wurl --messages: ${PEERS} PeerPigeon peers on ${target.signalUrls.join(', ')}, network ${target.network}, room ${target.room}`);
  say(`* topology ${tp.name}: minPeers ${tp.minPeers}, maxPeers ${tp.maxPeers}, tolerantPeers ${tp.tolerantPeers} (from ${tp.source})`);
  say(opt.phased
    ? `* phased: all join at once, the mesh must hold for ${opt.settle}s, then all broadcasts, then all direct messages`
    : `* peers join at random times within ${opt['join-window']}s; once the mesh is formed and has held for ${opt.settle}s, each sends at its own random times (0..${opt['send-spread']}s apart)`);
  const result = await runMessageTest({
    target,
    peers: PEERS,
    timeS: TIME_S,
    waitS: Math.max(1, Number(opt.wait) || 20),
    settleS: Math.max(0, Number(opt.settle ?? 3)),
    phased: opt.phased,
    joinWindowS: Math.max(0, Number(opt['join-window'] ?? 20)),
    sendSpreadS: Math.max(0, Number(opt['send-spread'] ?? 10)),
    webrtc: ['native', 'werift', 'auto'].includes(opt.webrtc) ? opt.webrtc : 'auto',
    onProgress: (line) => (/^\[\d/.test(line) ? status(`* ${line}`) : say(`* ${line}`)),
  });
  const ms = (list) => {
    if (!list.length) return '-';
    const sorted = [...list].sort((a, b) => a - b);
    const at = (q) => Math.round(sorted[Math.min(sorted.length - 1, Math.floor(q * sorted.length))]);
    return `median ${at(0.5)} ms, p95 ${at(0.95)} ms, max ${Math.round(sorted[sorted.length - 1])} ms`;
  };
  endStatus();
  const { mesh, broadcast, direct, ids } = result;
  const n = ids.length;
  const meshOk = mesh.groups.length === 1 && mesh.groups[0] === n;
  const fullB = broadcast.filter((m) => m.arrived.length === m.to.size).length;
  const deliveredB = broadcast.reduce((sum, m) => sum + m.arrived.length, 0);
  const totalB = broadcast.reduce((sum, m) => sum + m.to.size, 0);
  const deliveredD = direct.filter((m) => m.arrived.length === 1);
  const routedD = direct.filter((m) => !m.neighbour).length;
  const overLimit = mesh.own.filter((c) => c > mesh.maxLinks + mesh.tolerantPeers).length;
  const ok = meshOk && fullB === n && deliveredD.length === n && overLimit === 0;
  if (opt.json) {
    console.log(JSON.stringify({
      relay: target.signalUrl, network: target.network, room: target.room, peers: n, ok, topology: target.topology, mode: result.mode,
      mesh,
      broadcast: { senders_complete: fullB, delivered: deliveredB, expected: totalB, latencies_ms: broadcast.flatMap((m) => m.latencies.map(Math.round)) },
      direct: { delivered: deliveredD.length, expected: n, routed: routedD, failed: direct.filter((m) => m.arrived.length === 0).map((m) => ({ from: ids[m.from], to: ids[m.toIndex], sent: m.sent })) },
    }, null, 2));
  } else {
    const short = (i) => (ids[i] || '?').slice(0, 8);
    const links = mesh.degrees.length ? mesh.degrees : [0];
    console.log('');
    const own = mesh.own.length ? mesh.own : [0];
    const over = mesh.own.filter((c) => c > mesh.maxLinks).length;
    const overTolerant = mesh.own.filter((c) => c > mesh.maxLinks + mesh.tolerantPeers).length;
    console.log(`topology   ${target.topology.name}: minPeers ${mesh.minLinks}, maxPeers ${mesh.maxLinks}, tolerantPeers ${mesh.tolerantPeers} (from ${target.topology.source})`);
    console.log(`links      each peer's own count min ${Math.min(...own)}, avg ${(own.reduce((a, b) => a + b, 0) / own.length).toFixed(1)}, max ${Math.max(...own)}; ${over ? `${over} over maxPeers${overTolerant ? `, ${overTolerant} over maxPeers + tolerantPeers` : ''}` : 'none over maxPeers'}`);
    console.log(`mesh       ${n} peers: ${meshOk ? 'one group' : `${mesh.groups.length} groups (${mesh.groups.join(', ')})`}${mesh.formedAt === null ? ', never fully formed' : `, formed in ${mesh.formedAt.toFixed(1)}s`}; counting a link if either end lists it: min ${Math.min(...links)}, avg ${(links.reduce((a, b) => a + b, 0) / links.length).toFixed(1)}, max ${Math.max(...links)}${mesh.outside ? `; ${mesh.outside} peer(s) in the mesh that are not wurl's` : ''}`);
    if (result.mode === 'async') {
      const early = [...broadcast, ...direct].filter((m) => m.beforeMesh).length;
      const late = broadcast.reduce((sum, m) => sum + m.lateReceivers.length, 0);
      const lateGot = broadcast.reduce((sum, m) => sum + m.lateArrived.length, 0);
      if (result.processes) console.log(`peers      ${result.processes} Node processes, one per peer; WebRTC ${Object.entries(result.engines || {}).map(([engine, n]) => `${engine} ${n}`).join(', ') || 'unknown'}`);
      console.log(`async      joins spread over ${result.joinWindowS}s, all ${n} joined at ${result.allJoinedAt === null ? 'never' : `${result.allJoinedAt.toFixed(1)}s`} and all had a link at ${result.allLinkedAt === null ? 'never' : `${result.allLinkedAt.toFixed(1)}s`}; mesh settled at ${result.settledAt === null ? 'never' : `${result.settledAt.toFixed(1)}s`} (held ${result.settleS}s); then sends at random times up to ${result.sendSpreadS}s apart; ${early}/${broadcast.length + direct.length} messages sent before the mesh settled`);
    }
    console.log(`broadcast  ${fullB}/${n} reached all ${n - 1} others; ${deliveredB}/${totalB} deliveries (${totalB ? ((deliveredB / totalB) * 100).toFixed(1) : 0}%); ${ms(broadcast.flatMap((m) => m.latencies))}`);
    const missed = ids.map((_, i) => ({ i, missed: broadcast.filter((m) => m.to.has(i) && !m.arrived.includes(i)).length })).filter((r) => r.missed).sort((a, b) => b.missed - a.missed);
    if (missed.length) console.log(`           missed broadcasts: ${missed.slice(0, 10).map((r) => `${short(r.i)} ${r.missed}`).join(', ')}${missed.length > 10 ? ` (+${missed.length - 10} more)` : ''}`);
    console.log(`direct     ${deliveredD.length}/${n} delivered (${routedD} routed through the mesh, ${n - routedD} to a neighbour); ${ms(direct.flatMap((m) => m.latencies))}`);
    for (const m of direct.filter((d) => d.arrived.length === 0).slice(0, 10)) {
      console.log(`           ${short(m.from)} -> ${short(m.toIndex)} not delivered${m.sent ? '' : ' (send refused)'}${m.neighbour ? ' (the target was a neighbour)' : ''}`);
      for (const hop of m.trace ?? []) {
        const name = (x) => (typeof x === 'number' ? short(x) : String(x).slice(0, 8));
        console.log(`             ${name(hop.from)} -> ${name(hop.to)}: ${hop.sent ? (hop.arrived ? 'arrived' : 'sent, never arrived') : `refused (${hop.error})`}; link ${hop.link} when sent`);
      }
      if (m.trace && m.trace.length === 0) console.log('             no frame for it left any peer');
    }
    { const errors = result.werift ?? weriftErrors; if (errors.count) console.log(`werift     ${errors.count} internal error(s) contained, e.g. ${errors.last}`); }
    console.log(`result     ${ok ? 'OK' : 'FAILED'} (${result.seconds.toFixed(1)}s)`);
  }
  await reportCost({ peers: n, links: Math.round(mesh.own.reduce((a, b) => a + b, 0) / 2), json: opt.json });
  setTimeout(() => process.exit(ok ? 0 : 1), 300).unref();
  process.exitCode = ok ? 0 : 1;
} else {

say(`* wurl ${target.site}`);
say(`* relay ${target.signalUrls.join(', ')}, network ${target.network}, room ${target.room}${many ? `, ${PEERS} peers` : ''}`);

const peers = [];
let lastChange = performance.now();
const onEvent = (event) => {
  if (event.type !== 'log' && event.type !== 'rtt') lastChange = performance.now();
  if (quiet || (many && !opt.verbose)) return;
  const who = many ? `${short(event.peer)} ` : '';
  const stamp = `[${t(event.at)}]`;
  switch (event.type) {
    case 'status':
      if (event.status === 'connecting') say(`* ${stamp} ${who}connecting to the relay`);
      else if (event.status === 'connected') say(`* ${stamp} ${who}relay connected`);
      else if (event.status === 'error') say(`* ${stamp} ${who}relay error`);
      break;
    case 'registered': say(`* ${stamp} ${who}registered and announced in ${target.network} / ${target.room}`); break;
    case 'peers': say(`* ${stamp} ${who}found ${event.peers.length} peer(s): ${event.peers.map(short).join(' ')} (${event.total} so far)`); break;
    case 'dial': say(`> ${stamp} ${who}offer to ${short(event.to)}`); break;
    case 'connected': say(`* ${stamp} ${who}data channel open with ${short(event.to)}${event.incoming ? ' (they dialed us)' : ` after ${t(event.took)}`}`); break;
    case 'failed': say(`! ${stamp} ${who}${event.to ? `${short(event.to)}: ` : ''}${event.reason}`); break;
    case 'closed': say(`* ${stamp} ${who}${short(event.to)} closed`); break;
    case 'sent': say(`> ${stamp} ${who}sent ${event.bytes} bytes to ${short(event.to)}`); break;
    case 'data': say(`< ${stamp} ${who}${short(event.from)}: ${event.text}${event.bytes > 200 ? '…' : ''} (${event.bytes} bytes)`); break;
    case 'log': say(`  ${stamp} ${who}${event.message}`); break;
    default: break;
  }
};

for (let i = 0; i < PEERS; i += 1) {
  peers.push(await startPeer({ target: { ...target, signalUrl: target.signalUrls[i % target.signalUrls.length] }, maxConnect: CONNECT, payload: opt.data ?? null, verbose: opt.verbose, onEvent }));
}

const started = performance.now();
const elapsed = () => (performance.now() - started) / 1000;
let progress = null;
if (many && !quiet && !opt.verbose) {
  progress = setInterval(() => {
    const registered = peers.filter((p) => p.state.registeredAt !== null).length;
    const links = peers.map((p) => p.state.connected.size);
    status(`* [${t(elapsed())}] registered ${registered}/${PEERS}; links per peer min ${Math.min(...links)} avg ${(links.reduce((a, b) => a + b, 0) / PEERS).toFixed(1)} max ${Math.max(...links)}`);
  }, 2000);
}

// When to stop: at --time, or as soon as every peer has settled: registered,
// every peer it dialed connected or failed, a round trip measured over each
// link that answers pings, and nothing new for QUIET_S. A room with nobody
// else in it settles QUIET_S after registering.
const QUIET_S = 2;
const settled = ({ state }) => {
  if (state.registeredAt === null) return false;
  if (state.seen.size === 0) return elapsed() - state.registeredAt >= QUIET_S;
  const dialedDone = [...state.dialed.keys()].every((peerId) => state.connected.has(peerId) || state.failed.has(peerId));
  if (!dialedDone || state.connected.size + state.failed.size === 0) return false;
  // Other wurl peers answer pings; browsers usually don't, so a link to one only
  // has to have been open a moment.
  const localLinks = [...state.connected.keys()].filter((peerId) => localIds.has(peerId));
  return localLinks.every((peerId) => state.rtt.has(peerId));
};
const localIds = new Set(peers.map((p) => p.id));
await new Promise((resolve) => {
  const check = setInterval(() => {
    const quietFor = (performance.now() - lastChange) / 1000;
    if (elapsed() >= TIME_S || (quietFor >= QUIET_S && peers.every(settled))) {
      clearInterval(check);
      resolve();
    }
  }, 100);
});
clearInterval(progress);
endStatus();

// Summary.
const results = peers.map((p) => ({
  id: p.id,
  relay_connected_s: p.state.signalingAt,
  registered_s: p.state.registeredAt,
  peers_found: p.state.seen.size,
  connected: [...p.state.connected.entries()].map(([peerId, s]) => ({
    peer: peerId,
    at_s: s,
    took_s: p.state.dialed.has(peerId) ? s - p.state.dialed.get(peerId) : null,
    rtt_ms: p.state.rtt.has(peerId) ? Math.round(p.state.rtt.get(peerId)) : null,
    local: localIds.has(peerId),
  })),
  failed: [...p.state.failed.entries()].map(([peerId, reason]) => ({ peer: peerId, reason })),
  received: p.state.received.length,
}));

let exit = 0;
const registeredCount = results.filter((r) => r.registered_s !== null).length;
const relayCount = results.filter((r) => r.relay_connected_s !== null).length;
const connectedCount = results.filter((r) => r.connected.length > 0).length;
if (relayCount === 0) exit = 6;
else if (registeredCount < PEERS) exit = 7;
else if (results.every((r) => r.peers_found === 0)) exit = 52;
else if (connectedCount < PEERS) exit = 28;

if (opt.json) {
  console.log(JSON.stringify({ site: target.site, relay: target.signalUrl, network: target.network, room: target.room, seconds: elapsed(), exit, peers: results }, null, 2));
} else if (!many) {
  const r = results[0];
  console.log('');
  console.log(`relay      ${target.signalUrl} ${r.relay_connected_s === null ? 'NOT REACHED' : `connected ${t(r.relay_connected_s)}`}`);
  console.log(`registered ${r.registered_s === null ? 'no' : t(r.registered_s)} in ${target.network} / ${target.room}`);
  console.log(`peers      ${r.peers_found} found, ${r.connected.length} connected, ${r.failed.length} failed`);
  for (const c of r.connected) {
    console.log(`  ${short(c.peer)}  open ${c.took_s === null ? '(incoming)' : `in ${t(c.took_s)}`}${c.rtt_ms === null ? '' : `, rtt ${c.rtt_ms} ms`}`);
  }
  for (const f of r.failed) console.log(`  ${short(f.peer)}  FAILED: ${f.reason}`);
  if (r.received) console.log(`received   ${r.received} message(s)`);
} else {
  const links = results.map((r) => r.connected.length);
  const opens = results.flatMap((r) => r.connected.map((c) => c.took_s).filter((v) => v !== null)).sort((a, b) => a - b);
  const rtts = results.flatMap((r) => r.connected.map((c) => c.rtt_ms).filter((v) => v !== null)).sort((a, b) => a - b);
  const median = (list) => (list.length ? list[Math.floor(list.length / 2)] : null);
  // Mesh among this process's peers.
  const adjacency = new Map(results.map((r) => [r.id, new Set(r.connected.filter((c) => c.local).map((c) => c.peer))]));
  for (const [id, set] of adjacency) for (const other of set) adjacency.get(other)?.add(id);
  const groups = [];
  const seen = new Set();
  for (const id of adjacency.keys()) {
    if (seen.has(id)) continue;
    const queue = [id]; seen.add(id); let size = 0;
    while (queue.length) { const next = queue.shift(); size += 1; for (const o of adjacency.get(next)) if (!seen.has(o)) { seen.add(o); queue.push(o); } }
    groups.push(size);
  }
  groups.sort((a, b) => b - a);
  const failures = results.reduce((sum, r) => sum + r.failed.length, 0);
  console.log('');
  console.log(`relay      ${target.signalUrls.join(', ')}: ${relayCount}/${PEERS} connected, ${registeredCount}/${PEERS} registered in ${target.network} / ${target.room}`);
  console.log(`links      per peer min ${Math.min(...links)}, avg ${(links.reduce((a, b) => a + b, 0) / PEERS).toFixed(1)}, max ${Math.max(...links)}; ${connectedCount}/${PEERS} peers have at least one`);
  console.log(`mesh       ${groups.length === 1 ? `one group of all ${PEERS} wurl peers` : `${groups.length} groups: ${groups.join(', ')}`}`);
  console.log(`timing     data channel open median ${median(opens) === null ? '-' : t(median(opens))}, rtt median ${median(rtts) === null ? '-' : `${Math.round(median(rtts))} ms`}`);
  if (failures) console.log(`failures   ${failures}: ${[...new Set(results.flatMap((r) => r.failed.map((f) => f.reason)))].join('; ')}`);
  if (weriftErrors.count) console.log(`werift     ${weriftErrors.count} internal error(s) contained, e.g. ${weriftErrors.last}`);
}

for (const p of peers) p.stop();
{
  const pairs = new Set(results.flatMap((r) => r.connected.map((c) => [r.id, c.peer].sort().join(':'))));
  await reportCost({ peers: PEERS, links: pairs.size, json: opt.json });
}
setTimeout(() => process.exit(exit), 300).unref();
process.exitCode = exit;
}
