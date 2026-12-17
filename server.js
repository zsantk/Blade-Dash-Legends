'use strict';
/*
 * BLADE DASH LEGENDS: Monster Forest — servidor próprio, tudo num link só.
 *
 * Um único arquivo, só módulos nativos do Node.js (http, crypto, fs, zlib):
 * nenhuma dependência pra instalar. Dentro dele moram:
 *   /            o jogo principal completo (HTML embutido, comprimido)
 *   /vs          PvP + CO-OP "carregar pra minha fase" (salas por
 *                código, servidor é o juiz; boneco/arma do perfil)
 *   /api/ranking ranking global DA SEMANA, ACUMULATIVO por jogador
 *                (uma linha por apelido, soma de todas as partidas da
 *                semana; top 5 + lista completa; nº 1 ganha 50.000
 *                moedas ao fechar)
 *   /api/pix/*   loja Pix: pedido pendente -> Leo confere no banco e
 *                aprova em /pix-admin (chave PIX_ADMIN_KEY) -> jogador
 *                resgata as moedas. Nada é liberado sem aprovação.
 *   /pix-admin   painel do Leo pra aprovar pedidos Pix
 *   /health      checagem de saúde pro Render
 *
 * Persistência: com UPSTASH_REDIS_REST_URL + UPSTASH_REDIS_REST_TOKEN
 * no ambiente, ranking semanal (com o prêmio) e pedidos Pix ficam no
 * Upstash Redis (grátis, via REST) e sobrevivem a restart/redeploy do
 * Render. Sem as variáveis, volta pro arquivo temporário ao lado do
 * servidor (ranking.json / pix-orders.json), que no plano grátis pode
 * resetar num redeploy — o progresso de cada jogador fica no celular
 * dele, então ninguém perde boneco/moeda, só a tabela/pedidos.
 */
const http = require('http');
const https = require('https');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const zlib = require('zlib');

const PORT = process.env.PORT || 3000;
const DATA_FILE = process.env.RANKING_FILE || path.join(__dirname, 'ranking.json');

/* ---------- persistência externa: Upstash Redis (REST, sem dependência) ----------
   Ligada só com as DUAS variáveis no ambiente. Falha de rede nunca
   derruba o jogo: o estado segue na memória + arquivo local, e a
   gravação no Redis tenta de novo na próxima mudança. Pra não apagar
   dado bom com estado velho, só grava depois de carregar/mesclar o
   que já estava no Redis (redisReady). */
const REDIS_URL = String(process.env.UPSTASH_REDIS_REST_URL || '').replace(/\/+$/, '');
const REDIS_TOKEN = String(process.env.UPSTASH_REDIS_REST_TOKEN || '');
const redisOn = !!(REDIS_URL && REDIS_TOKEN);
const REDIS_KEYS = { ranking: 'bladedash:ranking', pix: 'bladedash:pix-orders' };
let redisReady = false;
let redisLoadPromise = null;

function redisCmd(args) {
  return new Promise((resolve, reject) => {
    let u;
    try { u = new URL(REDIS_URL); } catch (e) { return reject(e); }
    const body = JSON.stringify(args);
    const lib = u.protocol === 'http:' ? http : https;
    const req = lib.request({
      hostname: u.hostname,
      port: u.port || (u.protocol === 'http:' ? 80 : 443),
      path: u.pathname === '/' ? '/' : u.pathname,
      method: 'POST',
      headers: {
        Authorization: 'Bearer ' + REDIS_TOKEN,
        'Content-Type': 'application/json',
        'Content-Length': Buffer.byteLength(body),
      },
      timeout: 5000,
    }, (res) => {
      let data = '';
      res.on('data', (c) => { data += c; if (data.length > 4 * 1024 * 1024) req.destroy(); });
      res.on('end', () => {
        let parsed;
        try { parsed = JSON.parse(data); } catch (_) { return reject(new Error('resposta inválida do Redis')); }
        if (res.statusCode >= 400 || parsed.error)
          return reject(new Error('Redis ' + res.statusCode + ': ' + (parsed.error || 'erro')));
        resolve(parsed.result);
      });
    });
    req.on('timeout', () => req.destroy(new Error('Redis demorou demais')));
    req.on('error', reject);
    req.end(body);
  });
}

const redisSaveTimers = {};
function redisSave(which, getValue) {
  if (!redisOn) return;
  clearTimeout(redisSaveTimers[which]);
  redisSaveTimers[which] = setTimeout(async () => {
    try {
      if (!redisReady) await redisLoadState(); // mescla antes de gravar
      if (!redisReady) return; // rede fora: tenta na próxima mudança
      await redisCmd(['SET', REDIS_KEYS[which], JSON.stringify(getValue())]);
    } catch (e) { console.error('redis: não consegui salvar ' + which, e.message); }
  }, 250);
}

/* Mesclas: união por id, sem perder avanço de nenhum dos lados. */
function mergeRanking(remote) {
  const byId = new Map();
  for (const e of remote) if (validStoredEntry(e)) byId.set(e.runId, e);
  for (const e of ranking) {
    const r = byId.get(e.runId);
    if (r && r.prizeClaimedAt && !e.prizeClaimedAt) e.prizeClaimedAt = r.prizeClaimedAt;
    byId.set(e.runId, e);
  }
  ranking = [...byId.values()].sort((a, b) => (b.ts || 0) - (a.ts || 0)).slice(0, 5000);
}
function mergePixOrders(remote) {
  const byId = new Map();
  for (const o of remote) if (o && typeof o.id === 'string') byId.set(o.id, o);
  for (const o of pixOrders) {
    const r = byId.get(o.id);
    if (r) { /* fica com o estado mais avançado dos dois lados */
      if (r.status === 'approved') o.status = 'approved';
      for (const f of ['approvedAt', 'claimedAt', 'deliveredAt', 'clientDeliveredAt'])
        if (r[f] && (!o[f] || r[f] < o[f])) o[f] = r[f];
    }
    byId.set(o.id, o);
  }
  pixOrders = [...byId.values()]
    .sort((a, b) => (a.createdAt || 0) - (b.createdAt || 0)).slice(-1000);
}

function redisLoadState() {
  if (!redisOn || redisReady) return Promise.resolve(redisReady);
  if (redisLoadPromise) return redisLoadPromise;
  redisLoadPromise = (async () => {
    try {
      const [rankRaw, pixRaw] = await Promise.all([
        redisCmd(['GET', REDIS_KEYS.ranking]),
        redisCmd(['GET', REDIS_KEYS.pix]),
      ]);
      const remoteRanking = rankRaw ? JSON.parse(rankRaw) : null;
      const remotePix = pixRaw ? JSON.parse(pixRaw) : null;
      if (Array.isArray(remoteRanking)) mergeRanking(remoteRanking);
      if (Array.isArray(remotePix)) mergePixOrders(remotePix);
      redisReady = true;
      /* semeia/atualiza o Redis com o estado mesclado (cobre a
         primeira vez, quando ele está vazio e o arquivo tinha dado) */
      await Promise.all([
        redisCmd(['SET', REDIS_KEYS.ranking, JSON.stringify(ranking)]),
        redisCmd(['SET', REDIS_KEYS.pix, JSON.stringify(pixOrders)]),
      ]);
      console.log('persistência: Upstash Redis ligado (ranking + pedidos Pix permanentes)');
    } catch (e) {
      console.error('redis: não consegui carregar, sigo no arquivo local', e.message);
    } finally { redisLoadPromise = null; }
    return redisReady;
  })();
  return redisLoadPromise;
}

/* ---------- páginas embutidas (gzip + base64) ---------- */
const GAME_GZ = Buffer.from(
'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'
, 'base64');
const VS_GZ = Buffer.from(
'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' +
'r722gVbL04syUk09vAbfPFS7UnffWondt0aktfnW9i235OIUZydHQ0tFVnxA+G+7HdYQA/4buNEVUwe6z2HfGO+qi43aiGffsX46' +
'UnVz1fkBPsP48nz8/OjiYnyqI2/B+zFhz7CuBs56OqVKPnLH17s3pSKrtzXTbU5dcK3LvDs7MZWAckSCbSDVm6ItGiAhNDfovPRM' +
'TSgbZglG+UirFHxAVtvszGlbWqJ+u036YF2ndUqOL8+Pv352OSFHPzs4eXZx/HxSN0iOYdRa3R45Fq0TojWPq6ycdy9iX6NoiWwZ' +
'MLL5r5BuvK4v0tjaFsnTL2BCsRkYyuVxlla9vbK5EY+wn69idAHvvGZ0maXjsswn6Tdxee8ncZLc7SMoBXEUc0y+3XxPSkjctt/+' +
'Tm0NjVpvI2FRdRtS6dzlHdI/X8XAEeQKGnZICg0ZUCmHbXElyHWfp7qLNO/1FJV5bLWQ20grLUyfvI206KnACvvoxb6+kzQ86PZ2' +
'kq4bWbDUDV2R2mbSClS3spl01a+CJemqHZLXoveN/VvcT7rumcVi8ejFfseW0tDl9slbSosHYckXWKLeVXrf2L/dXaUVrhDFWrVF' +
'UVZq929pY+mqs4dXTYE16r2l943929pbWmNAUdIcvdjXt5fW2iA/bnvpmvNEhRF7m9UdpnVuuJUdpqsmWSzwjV7stzaZBh759E2m' +
'xWN4oQzp1LXPNDYDfvo+0+JhVe0KoKq2mtYx+JFbTVc4w4oRaIjGbtP6Qz54t+n69XmFRnTuYRu4ZLJP33C6auytahrYp6jvOQ36' +
'7qP3nFZ0gUztAy3Ubad1VfCJ205X3aZVanz0Yl/feXrf2L/dnae1NuU62YyN+9rm0zVHfPLm09WKhDp1qijYKm+6/4n7TzfwKPOK' +
'tdITW1DrjP7RW1BXnddKIg6ZXt2FWn/UbexCrfCnyFeNXuy3N6KWLdkfshF1BVKdYBGMr+5FvW/sf9xe1DUPiPAd3Ty5HbWOqg/Z' +
'jroydFpAPXqx37kjNbTsfuKO1CoJMtGc296UuoLnf7hNqXkXLu+Lbbfhvq7bcOlD1UN/8VppxaV335PXfVqWOfbhUuzD5QewCZcq' +
'Tbj3viQH1STfEYCRZus6nTyjBUOIwzjk9WvHRrcmK8AvrlpuswLDPDbL8sUqwTXMMWxfE1L+BXjcNvHOhSEqzYtlDuDHOercapgw' +
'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'
, 'base64');

function sendPage(req, res, gz) {
  const acceptsGzip = /\bgzip\b/.test(req.headers['accept-encoding'] || '');
  const headers = { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' };
  if (acceptsGzip) {
    headers['Content-Encoding'] = 'gzip';
    res.writeHead(200, headers);
    return res.end(gz);
  }
  res.writeHead(200, headers);
  res.end(zlib.gunzipSync(gz));
}
function sendJson(res, status, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Cache-Control': 'no-store',
    'Access-Control-Allow-Origin': '*',
  });
  res.end(body);
}

/* ================= RANKING GLOBAL =================
   Apelido + recorde (pontos/abates/nível/fase/duração). O resultado só
   entra com um token de início de partida emitido por este servidor, e
   passa por checagem de plausibilidade contra o relógio do servidor —
   nada de digitar número nem de mandar recorde de partida que não houve.
   Não é anti-trapaça perfeito (o jogo roda no aparelho do jogador), mas
   barra o abuso casual e o recorde inventado do nada. */
let ranking = [];
try {
  const raw = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
  if (Array.isArray(raw)) ranking = raw.filter(validStoredEntry).slice(0, 5000);
} catch (_) { ranking = []; }

function validStoredEntry(e) {
  return e && typeof e.nick === 'string' && e.nick.length >= 3 &&
    Number.isFinite(e.score) && Number.isFinite(e.kills) &&
    Number.isFinite(e.level) && Number.isFinite(e.phase) &&
    Number.isFinite(e.duration) && typeof e.runId === 'string';
}
let saveTimer = null;
function persistRanking() {
  redisSave('ranking', () => ranking);
  clearTimeout(saveTimer);
  saveTimer = setTimeout(() => {
    try {
      const tmp = DATA_FILE + '.tmp';
      fs.writeFileSync(tmp, JSON.stringify(ranking));
      fs.renameSync(tmp, DATA_FILE);
    } catch (e) { console.error('ranking: não consegui salvar', e.message); }
  }, 250);
}
function cleanNick(n) {
  return String(n || '').replace(/[^A-Za-zÀ-ÖØ-öø-ÿ0-9 _.\-]/g, '')
    .trim().replace(/\s+/g, ' ').slice(0, 16);
}
function sortedRanking(metric, list) {
  const m = ['score', 'kills', 'level'].includes(metric) ? metric : 'score';
  return (list || ranking).slice().sort((a, b) =>
    (b[m] - a[m]) || (b.score - a.score) || (b.kills - a.kills) || (a.ts - b.ts));
}
/* Semana do ranking: segunda a domingo no horário de Brasília
   (UTC-3 fixo, sem horário de verão). A chave é a data da segunda. */
function weekKey(ts) {
  const d = new Date((ts || Date.now()) - 3 * 60 * 60 * 1000);
  const day = (d.getUTCDay() + 6) % 7; /* 0 = segunda */
  d.setUTCDate(d.getUTCDate() - day);
  return d.toISOString().slice(0, 10);
}
function weekEntries(week) {
  return ranking.filter((e) => (e.week || weekKey(e.ts)) === week);
}
/* ACUMULATIVO por jogador (pedido do Leo, 17/12): por dentro guardamos
   cada partida (runId único — é o que faz a mescla arquivo/Upstash e a
   prova do prêmio funcionarem sem duplicar), mas a tabela mostra UMA
   linha por apelido com a SOMA de pontos/abates/duração de todas as
   partidas da semana; nível/fase são o maior alcançado. Quem já jogou
   não perde nada: as entradas antigas no Upstash somam sozinhas aqui. */
function aggregateEntries(list) {
  const byNick = new Map();
  for (const e of list) {
    const key = e.nick.trim().toLowerCase();
    let a = byNick.get(key);
    if (!a) {
      a = { nick: e.nick, score: 0, kills: 0, level: 0, phase: 0,
        duration: 0, ts: 0, matches: 0, runIds: [], prizeClaimedAt: 0,
        charId: null, swordId: null, lookTs: 0 };
      byNick.set(key, a);
    }
    a.score += e.score; a.kills += e.kills; a.duration += e.duration;
    a.matches++;
    a.level = Math.max(a.level, e.level);
    a.phase = Math.max(a.phase, e.phase);
    if ((e.ts || 0) >= a.ts) { a.ts = e.ts || 0; a.nick = e.nick; }
    /* vitrine do perfil (17/12): visual = boneco/arma da partida mais
       recente que trouxe os ids; entrada antiga sem ids não apaga */
    if ((e.charId || e.swordId) && (e.ts || 0) >= a.lookTs) {
      a.lookTs = e.ts || 0;
      if (e.charId) a.charId = e.charId;
      if (e.swordId) a.swordId = e.swordId;
    }
    a.runIds.push(e.runId);
    if (e.prizeClaimedAt)
      a.prizeClaimedAt = a.prizeClaimedAt ? Math.min(a.prizeClaimedAt, e.prizeClaimedAt) : e.prizeClaimedAt;
  }
  return [...byNick.values()];
}
function weekPlayers(week) { return aggregateEntries(weekEntries(week)); }
function playerStanding(week, nick) {
  const players = sortedRanking('score', weekPlayers(week));
  const key = nick.trim().toLowerCase();
  const idx = players.findIndex((e) => e.nick.trim().toLowerCase() === key);
  return { players, position: idx + 1, total: players.length,
    totalScore: idx >= 0 ? players[idx].score : 0,
    matches: idx >= 0 ? players[idx].matches : 0 };
}
function lastWeekInfo() {
  const cur = weekKey(Date.now());
  const prev = weekKey(Date.now() - 7 * 24 * 60 * 60 * 1000);
  if (prev === cur) return null;
  const top = sortedRanking('score', weekPlayers(prev))[0];
  if (!top) return { week: prev, winner: null };
  return { week: prev, winner: { nick: top.nick, score: top.score,
    prizeCoins: 50000, prizeClaimed: !!top.prizeClaimedAt } };
}

/* tokens de partida: emitidos no início, valem uma vez, expiram em 4h */
const runTokens = new Map(); // token -> instante de emissão (ms)
setInterval(() => {
  const limit = Date.now() - 4 * 60 * 60 * 1000;
  for (const [t, at] of runTokens) if (at < limit) runTokens.delete(t);
}, 10 * 60 * 1000).unref();

/* jogadores online: heartbeat leve do cliente a cada ~20s; sessão
   conta como online por 50s sem sinal. Só memória, nada guardado. */
const onlineSessions = new Map(); // id da sessão -> último sinal (ms)
function onlineCount() {
  const limit = Date.now() - 50000;
  for (const [id, at] of onlineSessions) if (at < limit) onlineSessions.delete(id);
  return onlineSessions.size;
}

/* limite simples de envios por endereço, contra enxurrada */
const submitHits = new Map(); // ip -> [instantes]
function rateLimited(ip) {
  const now = Date.now();
  const hits = (submitHits.get(ip) || []).filter((t) => now - t < 60 * 1000);
  hits.push(now);
  submitHits.set(ip, hits);
  return hits.length > 12;
}

function handleRankingSubmit(req, res, body) {
  let data;
  try { data = JSON.parse(body); } catch (_) { return sendJson(res, 400, { ok: false, error: 'json-invalido' }); }
  const ip = (req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
  if (rateLimited(ip)) return sendJson(res, 429, { ok: false, error: 'muitos-envios' });

  const token = String(data.token || '');
  const issuedAt = runTokens.get(token);
  if (!issuedAt) return sendJson(res, 400, { ok: false, error: 'sem-token-de-partida' });

  const nick = cleanNick(data.nick);
  const score = Math.floor(Number(data.score));
  const kills = Math.floor(Number(data.kills));
  const level = Math.floor(Number(data.level));
  const phase = Math.floor(Number(data.phase));
  const duration = Math.floor(Number(data.duration));
  const runId = String(data.runId || '');
  const cleanId = (v) => (/^[a-z0-9-]{1,32}$/.test(String(v || '')) ? String(v) : null);
  const charId = cleanId(data.charId), swordId = cleanId(data.swordId);
  if (nick.length < 3) return sendJson(res, 400, { ok: false, error: 'apelido-curto' });
  if (![score, kills, level, phase, duration].every(Number.isFinite))
    return sendJson(res, 400, { ok: false, error: 'numeros-invalidos' });
  if (runId.length < 6 || runId.length > 64)
    return sendJson(res, 400, { ok: false, error: 'runid-invalido' });
  const dupEntry = ranking.find((e) => e.runId === runId);
  if (dupEntry) { /* mesma partida de novo: não soma duas vezes */
    const st = playerStanding(dupEntry.week || weekKey(dupEntry.ts), dupEntry.nick);
    return sendJson(res, 200, { ok: true, duplicate: true, position: st.position,
      total: st.total, totalScore: st.totalScore, matches: st.matches });
  }

  /* plausibilidade: o relógio do servidor é a testemunha da partida.
     O teto de pontos acompanha a fase: boss vale 3600 + 800×fase e o
     multiplicador de combo (1 + combo/10×0,5) passa de 50× num perfil
     forte — o teto antigo (20 mil/abate) recusaria o Leo na fase ~960.
     O teto de ABATES também acompanha fase/nível (17/12): o fixo de
     30/s+300 recusava as partidas fortes legítimas do Leo (2.036
     abates em 47s na fase 502 = 43/s, com horda cheia, especial que
     limpa a tela, clones e chuva de espadas). Perfil fraco continua
     no teto de ~30/s; o forte ganha até +30/s. Cada recusa diz o
     motivo, pra tela de resumo mostrar claro em vez de "implausível". */
  const serverSeconds = (Date.now() - issuedAt) / 1000;
  const killRate = 30 + Math.min(30, phase / 30 + level / 500);
  let refuse = null;
  if (!(level >= 1 && level <= 100000 && phase >= 1 && phase <= 9999))
    refuse = 'nivel-fase-invalidos';
  else if (!(duration >= 8 && duration <= 4 * 60 * 60))
    refuse = 'duracao-curta';
  else if (!(serverSeconds >= 6 && duration <= serverSeconds + 20))
    refuse = 'tempo-incompativel'; // não jogou mais tempo do que passou
  else if (!(kills >= 1 && kills <= duration * killRate + 300))
    refuse = 'abates-demais';
  else if (!(score >= 0 && score <= kills * 20000 + (3600 + 800 * phase) * 100 + 100000))
    refuse = 'pontos-demais';
  if (refuse) return sendJson(res, 400, { ok: false, error: refuse });

  runTokens.delete(token); // token vale uma vez só
  const entry = { nick, score, kills, level, phase, duration, runId, ts: Date.now(), week: weekKey(Date.now()) };
  if (charId) entry.charId = charId;
  if (swordId) entry.swordId = swordId;
  ranking.push(entry);
  /* guarda a semana atual e a anterior (pro prêmio); o resto sai */
  const keepWeeks = [weekKey(Date.now()), weekKey(Date.now() - 7 * 24 * 60 * 60 * 1000)];
  ranking = ranking.filter((e) => keepWeeks.includes(e.week || weekKey(e.ts)))
    .sort((a, b) => (b.ts || 0) - (a.ts || 0)).slice(0, 5000);
  persistRanking();
  const st = playerStanding(entry.week, nick);
  return sendJson(res, 200, { ok: true, position: st.position, total: st.total,
    totalScore: st.totalScore, addedScore: score, matches: st.matches, week: entry.week });
}

/* ================= LOJA PIX =================
   Pacotes de moedas e itens lendários pagos via Pix (chave do Leo, a mesma da vaquinha —
   ela fica só no cliente, pra gerar o copia-e-cola; o servidor nunca
   recebe nem guarda dado bancário).
   Fluxo honesto, sem confirmação automática ainda:
   1. jogador escolhe o pacote -> servidor cria PEDIDO PENDENTE com
      código (vai como txid no Pix, pra aparecer no extrato do Leo);
   2. jogador paga no banco dele;
   3. Leo confere o recebimento e aprova em /pix-admin, com a chave
      secreta da variável de ambiente PIX_ADMIN_KEY (sem ela, o painel
      fica desligado e nenhum pedido pode ser aprovado);
   4. jogador resgata: as moedas caem no perfil dele;
   5. depois de creditar/desbloquear e salvar no aparelho, o jogo
      confirma a entrega (POST /api/pix/delivered) e o servidor grava
      deliveredAt — é isso que o /pix-admin mostra como ENTREGUE.
   "Já paguei" NÃO libera nada sozinho — só consulta o status.
   claimedAt = resgate iniciado; deliveredAt = aparelho confirmou
   que creditou. São coisas diferentes de propósito.
   O resgate é idempotente e amarrado a um token secreto do pedido,
   então apertar duas vezes não duplica moeda.
   Futuro: trocar a aprovação manual por webhook de um PSP
   (Mercado Pago/Efí/etc.) chamando o mesmo approvePixOrder(). */
const PIX_PACKS = [
  { id: 'p199', kind: 'coins', priceCents: 199, coins: 5000 },
  { id: 'p499', kind: 'coins', priceCents: 499, coins: 15000 },
  { id: 'p999', kind: 'coins', priceCents: 999, coins: 35000 },
  { id: 'p1999', kind: 'coins', priceCents: 1999, coins: 80000 },
];
/* Conjuntos personagem + arma do nível dele (17/12): preço pelo Poder,
   teto R$ 19,99, força até o meio do jogo (Poder 14). O topo (O Mal,
   Arco Estelar, lendários) NÃO entra barato: continua só nas moedas.
   O servidor valida id/preço nesta tabela — o cliente não inventa. */
const PIX_CHAR_PACKS = {
  samurai:    { priceCents: 199,  swordId: 'arco',          label: 'Samurai Carmesim + Arco do Vento' },
  cyborg:     { priceCents: 199,  swordId: 'bastao',        label: 'Ciborgue Neon + Bastão do Monge' },
  ronin:      { priceCents: 199,  swordId: 'solar',         label: 'Ronin Sakura + Lâmina Solar Dourada' },
  shogun:     { priceCents: 499,  swordId: 'sakura',        label: 'Shogun Dourado + Katana Sakura' },
  demonio:    { priceCents: 499,  swordId: 'void',          label: 'Demônio Neon + Espada Void Roxa' },
  imperador:  { priceCents: 499,  swordId: 'arcodragao',    label: 'Imperador Void + Arco do Dragão' },
  fenix:      { priceCents: 999,  swordId: 'odachi',        label: 'Fênix Renascida + Odachi Titã' },
  tita:       { priceCents: 999,  swordId: 'bastaotrovao',  label: 'Titã de Obsidiana + Bastão do Deus Trovão' },
  tempestade: { priceCents: 999,  swordId: 'soqueira',      label: 'Deus da Tempestade + Soqueira Sísmica' },
  cosmico:    { priceCents: 1499, swordId: 'facas',         label: 'Avatar Galáctico + Facas Gêmeas Fantasma' },
  prisma:     { priceCents: 1499, swordId: 'lanca',         label: 'Guardião Prisma + Lança do Abismo' },
  eclipse:    { priceCents: 1999, swordId: 'machado',       label: 'Rainha do Eclipse + Machado Vulcânico' },
  primordial: { priceCents: 1999, swordId: 'foice',         label: 'Deus Neon Primordial + Foice do Eclipse' },
};
const PIX_SWORD_PACKS = {
  arco: 199, bastao: 199, solar: 199, sakura: 499, void: 499, arcodragao: 499,
  odachi: 999, bastaotrovao: 999, soqueira: 999, facas: 1499, lanca: 1499,
  machado: 1999, foice: 1999,
};
function pixResolvePack(packId) {
  const base = PIX_PACKS.find((p) => p.id === packId);
  if (base) return base;
  if (packId.startsWith('charpack-')) {
    const charId = packId.slice('charpack-'.length);
    const c = PIX_CHAR_PACKS[charId];
    if (!c) return null;
    return { id: packId, kind: 'charpack', itemId: charId, itemName: c.label,
      item2Id: c.swordId, priceCents: c.priceCents, coins: 0 };
  }
  if (packId.startsWith('swordpack-')) {
    const swordId = packId.slice('swordpack-'.length);
    const price = PIX_SWORD_PACKS[swordId];
    if (!price) return null;
    return { id: packId, kind: 'sword', itemId: swordId,
      itemName: 'Arma ' + swordId, priceCents: price, coins: 0 };
  }
  return null;
}
const PIX_FILE = process.env.PIX_ORDERS_FILE || path.join(__dirname, 'pix-orders.json');
let pixOrders = [];
try {
  const raw = JSON.parse(fs.readFileSync(PIX_FILE, 'utf8'));
  if (Array.isArray(raw)) pixOrders = raw.filter((o) => o && typeof o.id === 'string').slice(-1000);
} catch (_) { pixOrders = []; }
/* carrega ranking + pedidos do Redis (se ligado) e mescla com o arquivo */
redisLoadState();
let pixSaveTimer = null;
function persistPix() {
  redisSave('pix', () => pixOrders);
  clearTimeout(pixSaveTimer);
  pixSaveTimer = setTimeout(() => {
    try {
      const tmp = PIX_FILE + '.tmp';
      fs.writeFileSync(tmp, JSON.stringify(pixOrders));
      fs.renameSync(tmp, PIX_FILE);
    } catch (e) { console.error('pix: não consegui salvar', e.message); }
  }, 250);
}
function pixHash(token) {
  return crypto.createHash('sha256').update(String(token || '')).digest('hex');
}
function pixDeliveryState(o) {
  if (o.status === 'pending') return 'pending';
  if (o.deliveredAt) return 'delivered';
  if (o.claimedAt) return 'claiming';
  return 'approved-waiting-player';
}
function pixPublic(o) {
  return {
    id: o.id, packId: o.packId, kind: o.kind || 'coins',
    itemId: o.itemId || null, itemName: o.itemName || null,
    item2Id: o.item2Id || null,
    priceCents: o.priceCents, coins: o.coins || 0,
    nick: o.nick, status: o.status, createdAt: o.createdAt,
    approvedAt: o.approvedAt || null, claimedAt: o.claimedAt || null,
    deliveredAt: o.deliveredAt || null,
    clientDeliveredAt: o.clientDeliveredAt || null,
    deliveryState: pixDeliveryState(o),
  };
}
function approvePixOrder(order) {
  if (order.status === 'pending') {
    order.status = 'approved';
    order.approvedAt = Date.now();
    persistPix();
  }
  return order;
}
function pixAdminOk(req) {
  const key = process.env.PIX_ADMIN_KEY || '';
  if (!key) return false;
  const given = String(req.headers['x-admin-key'] || '');
  if (given.length !== key.length) return false;
  return crypto.timingSafeEqual(Buffer.from(given), Buffer.from(key));
}
function readBody(req, res, cb) {
  let body = '';
  req.on('data', (chunk) => {
    body += chunk;
    if (body.length > 16384) req.destroy();
  });
  req.on('end', () => cb(body));
}
function handlePix(req, res, pathname, url) {
  if (pathname === '/api/pix/packs' && req.method === 'GET') {
    return sendJson(res, 200, { ok: true, packs: PIX_PACKS });
  }
  if (pathname === '/api/pix/order' && req.method === 'POST') {
    return readBody(req, res, (body) => {
      let data;
      try { data = JSON.parse(body); } catch (_) { return sendJson(res, 400, { ok: false, error: 'json-invalido' }); }
      const ip = (req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
      if (rateLimited(ip)) return sendJson(res, 429, { ok: false, error: 'muitos-envios' });
      const pack = pixResolvePack(String(data.packId || ''));
      if (!pack) return sendJson(res, 400, { ok: false, error: 'pacote-invalido' });
      const nick = cleanNick(data.nick) || 'Jogador';
      let id;
      do {
        id = 'BD' + crypto.randomBytes(4).toString('hex').toUpperCase();
      } while (pixOrders.some((o) => o.id === id));
      const claimToken = crypto.randomBytes(24).toString('base64url');
      const order = {
        id, packId: pack.id, kind: pack.kind || 'coins',
        itemId: pack.itemId || null, itemName: pack.itemName || null,
        item2Id: pack.item2Id || null,
        priceCents: pack.priceCents, coins: pack.coins || 0,
        nick, status: 'pending', createdAt: Date.now(),
        claimHash: pixHash(claimToken), approvedAt: null, claimedAt: null,
        deliveredAt: null, clientDeliveredAt: null,
      };
      pixOrders.push(order);
      pixOrders = pixOrders.slice(-1000);
      persistPix();
      return sendJson(res, 200, { ok: true, order: pixPublic(order), claimToken });
    });
  }
  if (pathname === '/api/pix/history' && req.method === 'POST') {
    /* histórico de compras: o cliente manda código+token dos pedidos
       dele e recebe o status conferido de cada um (token errado ou
       pedido esquecido simplesmente não volta na lista). */
    return readBody(req, res, (body) => {
      let data;
      try { data = JSON.parse(body); } catch (_) { return sendJson(res, 400, { ok: false, error: 'json-invalido' }); }
      const wanted = Array.isArray(data.orders) ? data.orders.slice(0, 50) : [];
      const orders = [];
      for (const w of wanted) {
        const order = pixOrders.find((o) => o.id === String((w && w.id) || ''));
        if (order && order.claimHash === pixHash(w && w.token)) orders.push(pixPublic(order));
      }
      return sendJson(res, 200, { ok: true, orders });
    });
  }
  if (pathname === '/api/pix/status' && req.method === 'GET') {
    const order = pixOrders.find((o) => o.id === String(url.searchParams.get('id') || ''));
    if (!order || order.claimHash !== pixHash(url.searchParams.get('token')))
      return sendJson(res, 404, { ok: false, error: 'pedido-nao-encontrado' });
    return sendJson(res, 200, { ok: true, order: pixPublic(order) });
  }
  if (pathname === '/api/pix/claim' && req.method === 'POST') {
    return readBody(req, res, (body) => {
      let data;
      try { data = JSON.parse(body); } catch (_) { return sendJson(res, 400, { ok: false, error: 'json-invalido' }); }
      const order = pixOrders.find((o) => o.id === String(data.id || ''));
      if (!order || order.claimHash !== pixHash(data.token))
        return sendJson(res, 404, { ok: false, error: 'pedido-nao-encontrado' });
      if (order.status === 'pending')
        return sendJson(res, 200, { ok: true, order: pixPublic(order), credited: 0 });
      const already = !!order.claimedAt;
      if (!already) { order.claimedAt = Date.now(); persistPix(); }
      /* idempotente: o cliente credita uma vez só, pelo livro-caixa
         local dele (bd-pix-credited); repetir aqui não duplica. */
      return sendJson(res, 200, {
        ok: true, order: pixPublic(order), credited: order.coins || 0,
        unlocked: order.itemId ? { kind: order.kind, itemId: order.itemId, itemName: order.itemName, item2Id: order.item2Id || null } : null,
        alreadyClaimed: already,
      });
    });
  }
  if (pathname === '/api/pix/delivered' && req.method === 'POST') {
    /* Confirmação de entrega vinda do aparelho do comprador, DEPOIS
       que o jogo creditou/desbloqueou e salvou no perfil. É este
       registro (deliveredAt) que prova pro Leo que o jogador
       realmente recebeu — claimedAt sozinho só diz que o resgate
       começou. Idempotente: a primeira confirmação fica. */
    return readBody(req, res, (body) => {
      let data;
      try { data = JSON.parse(body); } catch (_) { return sendJson(res, 400, { ok: false, error: 'json-invalido' }); }
      const order = pixOrders.find((o) => o.id === String(data.id || ''));
      if (!order || order.claimHash !== pixHash(data.token))
        return sendJson(res, 404, { ok: false, error: 'pedido-nao-encontrado' });
      if (order.status === 'pending')
        return sendJson(res, 409, { ok: false, error: 'pedido-nao-aprovado', order: pixPublic(order) });
      const already = !!order.deliveredAt;
      if (!already) {
        const now = Date.now();
        if (!order.claimedAt) order.claimedAt = now;
        order.deliveredAt = now;
        const clientAt = Number(data.clientDeliveredAt);
        order.clientDeliveredAt = (clientAt > 0 && clientAt <= now + 5 * 60 * 1000)
          ? Math.floor(clientAt) : now;
        persistPix();
      }
      return sendJson(res, 200, { ok: true, order: pixPublic(order), alreadyDelivered: already });
    });
  }
  if (pathname === '/api/pix/admin/orders' && req.method === 'GET') {
    if (!process.env.PIX_ADMIN_KEY)
      return sendJson(res, 503, { ok: false, error: 'admin-desligado', hint: 'Defina PIX_ADMIN_KEY no Render pra aprovar pedidos.' });
    if (!pixAdminOk(req)) return sendJson(res, 401, { ok: false, error: 'chave-errada' });
    return sendJson(res, 200, {
      ok: true,
      orders: pixOrders.slice(-200).reverse().map(pixPublic),
    });
  }
  if (pathname === '/api/pix/admin/approve' && req.method === 'POST') {
    if (!process.env.PIX_ADMIN_KEY)
      return sendJson(res, 503, { ok: false, error: 'admin-desligado', hint: 'Defina PIX_ADMIN_KEY no Render pra aprovar pedidos.' });
    if (!pixAdminOk(req)) return sendJson(res, 401, { ok: false, error: 'chave-errada' });
    return readBody(req, res, (body) => {
      let data;
      try { data = JSON.parse(body); } catch (_) { return sendJson(res, 400, { ok: false, error: 'json-invalido' }); }
      const order = pixOrders.find((o) => o.id === String(data.id || ''));
      if (!order) return sendJson(res, 404, { ok: false, error: 'pedido-nao-encontrado' });
      approvePixOrder(order);
      return sendJson(res, 200, { ok: true, order: pixPublic(order) });
    });
  }
  return false;
}
const PIX_ADMIN_HTML = `<!doctype html><html lang="pt-BR"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>BLADE DASH — aprovar Pix</title>
<style>body{font-family:system-ui,sans-serif;background:#0a0e20;color:#fff;margin:0;padding:18px}
h1{font-size:20px}input{width:100%;box-sizing:border-box;padding:13px;border-radius:12px;border:1px solid #445;background:#12172e;color:#fff;font-size:16px}
button{padding:11px 16px;border:0;border-radius:11px;font-weight:900;cursor:pointer}
.go{background:linear-gradient(135deg,#ffe95a,#ffb347);color:#241a00;width:100%;margin-top:10px}
.card{background:#12172e;border:1px solid #334;border-radius:14px;padding:13px;margin:11px 0}
.pend{border-color:#ffb347}.waiting{border-color:#7df9ff}.claiming{border-color:#c792ff}.delivered{border-color:#2ee66b}
.meta{font-size:13px;opacity:.85;line-height:1.5}
.badge{display:inline-block;padding:4px 9px;border-radius:999px;font-size:12px;font-weight:900;margin:7px 0 3px}
.b-pend{background:rgba(255,179,71,.2);color:#ffb347}.b-wait{background:rgba(125,249,255,.16);color:#7df9ff}
.b-claim{background:rgba(199,146,255,.18);color:#d8b4fe}.b-deliv{background:rgba(46,230,107,.18);color:#2ee66b}
.timeline{font-size:13px;line-height:1.65;margin-top:5px}.timeline .off{opacity:.42}
.approve{background:#2ee66b;color:#062b12;margin-top:8px}</style></head><body>
<h1>🪙 BLADE DASH — pedidos Pix</h1>
<p class="meta">Confira o Pix no seu banco (o código do pedido vai na descrição/txid) e só então aprove. Depois de aprovado, o pedido fica <b>aguardando o jogador abrir o jogo</b>; quando o aparelho dele creditar no perfil e confirmar, aqui aparece <b>✅ ENTREGUE</b> com data e hora.</p>
<input id="key" type="password" placeholder="Chave de admin (PIX_ADMIN_KEY)" autocomplete="off">
<button class="go" id="load">CARREGAR PEDIDOS</button>
<div id="msg" class="meta"></div><div id="list"></div>
<script>
var keyEl=document.getElementById('key');
keyEl.value=sessionStorage.getItem('bd-pix-admin')||'';
function fmt(c){return 'R$ '+(c/100).toFixed(2).replace('.',',');}
function esc(s){return String(s==null?'':s).replace(/[&<>"']/g,function(c){return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c];});}
function when(ts){return ts?new Date(ts).toLocaleString('pt-BR'):'—';}
function stateOf(o){
  if(o.deliveredAt||o.deliveryState==='delivered')return{cls:'delivered',badge:'b-deliv',text:'✅ ENTREGUE no perfil do jogador'};
  if(o.status==='pending')return{cls:'pend',badge:'b-pend',text:'⏳ PENDENTE — aguardando você conferir o Pix'};
  if(o.claimedAt||o.deliveryState==='claiming')return{cls:'claiming',badge:'b-claim',text:'🔄 APROVADO — resgate iniciado, aguardando confirmação do aparelho'};
  return{cls:'waiting',badge:'b-wait',text:'✓ APROVADO — aguardando o jogador abrir o jogo'};
}
function load(){
  sessionStorage.setItem('bd-pix-admin',keyEl.value);
  fetch('/api/pix/admin/orders',{headers:{'x-admin-key':keyEl.value}})
    .then(function(r){return r.json();}).then(function(d){
      var msg=document.getElementById('msg'), list=document.getElementById('list');
      if(!d.ok){msg.textContent='Erro: '+(d.hint||d.error);list.innerHTML='';return;}
      var nPend=0,nWait=0,nClaim=0,nDeliv=0;
      d.orders.forEach(function(o){var s=stateOf(o).cls;
        if(s==='pend')nPend++;else if(s==='waiting')nWait++;else if(s==='claiming')nClaim++;else nDeliv++;});
      msg.textContent=d.orders.length+' pedido(s): '+nPend+' pendente(s) • '+nWait+
        ' aprovado(s) aguardando o jogador • '+nClaim+' resgatando • '+nDeliv+' entregue(s). Mais recentes primeiro.';
      list.innerHTML=d.orders.map(function(o){
        var s=stateOf(o);
        return '<div class="card '+s.cls+'"><b>'+esc(o.id)+'</b> — '+fmt(o.priceCents)+
        ' → '+esc(o.itemName?o.itemName:o.coins.toLocaleString('pt-BR')+' moedas')+
        '<div class="meta">jogador: '+esc(o.nick)+'</div>'+
        '<span class="badge '+s.badge+'">'+s.text+'</span>'+
        '<div class="timeline">'+
        '<div>🧾 Pedido criado: '+when(o.createdAt)+'</div>'+
        '<div class="'+(o.approvedAt?'':'off')+'">✓ Aprovado por você: '+when(o.approvedAt)+'</div>'+
        '<div class="'+(o.claimedAt?'':'off')+'">📱 Jogador abriu/resgatou: '+when(o.claimedAt)+'</div>'+
        '<div class="'+(o.deliveredAt?'':'off')+'"><b>✅ Entregue no perfil: '+when(o.deliveredAt)+'</b>'+
        (o.deliveredAt?' <span class="meta">(confirmado pelo aparelho do comprador)</span>':'')+'</div>'+
        '</div>'+
        (o.status==='pending'?'<button class="approve" data-id="'+esc(o.id)+'">✓ RECEBI — APROVAR</button>':'')+'</div>';
      }).join('')||'<p>Nenhum pedido ainda.</p>';
      Array.prototype.forEach.call(list.querySelectorAll('.approve'),function(b){
        b.onclick=function(){
          if(!confirm('Confirma que o Pix do pedido '+b.dataset.id+' caiu na sua conta?'))return;
          fetch('/api/pix/admin/approve',{method:'POST',headers:{'Content-Type':'application/json','x-admin-key':keyEl.value},
            body:JSON.stringify({id:b.dataset.id})}).then(function(r){return r.json();}).then(load);
        };
      });
    }).catch(function(){document.getElementById('msg').textContent='Falha de rede.';});
}
document.getElementById('load').onclick=load;
if(keyEl.value)load();
</script></body></html>`;

/* ================= HTTP ================= */
const server = http.createServer((req, res) => {
  const url = new URL(req.url || '/', 'http://localhost');
  const pathname = url.pathname;

  if (pathname === '/health') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    return res.end('ok');
  }
  if (pathname === '/' || pathname === '/index.html') return sendPage(req, res, GAME_GZ);
  if (pathname === '/vs' || pathname === '/vs/' || pathname === '/coop' || pathname === '/coop/') return sendPage(req, res, VS_GZ);

  if (pathname === '/api/ranking' && req.method === 'GET') {
    const limit = Math.min(50, Math.max(1, Math.floor(Number(url.searchParams.get('limit'))) || 50));
    const week = weekKey(Date.now());
    return sendJson(res, 200, {
      ok: true, week, prizeCoins: 50000, online: onlineCount(), lastWeek: lastWeekInfo(),
      entries: sortedRanking(url.searchParams.get('metric'), weekPlayers(week)).slice(0, limit)
        .map(({ nick, score, kills, level, phase, duration, ts, matches, charId, swordId }) =>
          ({ nick, score, kills, level, phase, duration, ts, matches,
             charId: charId || null, swordId: swordId || null })),
    });
  }
  if (pathname === '/api/ranking/prize' && req.method === 'POST') {
    /* Prêmio do nº 1 da semana passada: 50.000 moedas, uma vez só.
       O aparelho do vencedor prova com o runId da partida vencedora
       (guardado nele ao enviar o recorde); o servidor confere se é
       mesmo o topo daquela semana e marca prizeClaimedAt — repetir
       não paga de novo. Se o Render reiniciar e apagar o arquivo
       antes do resgate, o prêmio daquela semana se perde (disco
       temporário do plano grátis). */
    return readBody(req, res, (body) => {
      let data;
      try { data = JSON.parse(body); } catch (_) { return sendJson(res, 400, { ok: false, error: 'json-invalido' }); }
      const week = String(data.week || '');
      const runId = String(data.runId || '');
      if (week === weekKey(Date.now()))
        return sendJson(res, 400, { ok: false, error: 'semana-ainda-aberta' });
      const top = sortedRanking('score', weekPlayers(week))[0];
      /* o vencedor prova com o runId de QUALQUER partida dele naquela
         semana (o total é a soma de todas) */
      if (!top || !top.runIds.includes(runId))
        return sendJson(res, 404, { ok: false, error: 'nao-e-o-vencedor' });
      if (top.prizeClaimedAt)
        return sendJson(res, 200, { ok: true, coins: 0, alreadyClaimed: true, week });
      const now = Date.now();
      for (const e of weekEntries(week))
        if (e.nick.trim().toLowerCase() === top.nick.trim().toLowerCase()) e.prizeClaimedAt = now;
      persistRanking();
      return sendJson(res, 200, { ok: true, coins: 50000, week });
    });
  }
  if (pathname === '/api/online' && req.method === 'POST') {
    return readBody(req, res, (body) => {
      let data; try { data = JSON.parse(body); } catch (_) { data = {}; }
      const id = String(data.id || '');
      if (/^[A-Za-z0-9-]{8,64}$/.test(id)) onlineSessions.set(id, Date.now());
      return sendJson(res, 200, { ok: true, online: onlineCount() });
    });
  }
  if (pathname === '/api/run/start' && req.method === 'POST') {
    const token = crypto.randomBytes(18).toString('base64url');
    runTokens.set(token, Date.now());
    return sendJson(res, 200, { ok: true, token });
  }
  if (pathname === '/pix-admin') {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
    return res.end(PIX_ADMIN_HTML);
  }
  if (pathname.startsWith('/api/pix/')) {
    if (handlePix(req, res, pathname, url) !== false) return;
  }
  if (pathname === '/api/ranking' && req.method === 'POST') {
    let body = '';
    req.on('data', (chunk) => {
      body += chunk;
      if (body.length > 16384) req.destroy();
    });
    req.on('end', () => handleRankingSubmit(req, res, body));
    return;
  }
  res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Não encontrado. O jogo fica na página inicial: /');
});

/* ================= PvP ONLINE (WebSocket) =================
   Motor reaproveitado do protótipo BLADE DASH VS: salas por código
   (BD-4821), 2 jogadores, 20 ticks/s, servidor como juiz de posição,
   corte, dano, vida, vitória e revanche. Implementação mínima do
   RFC 6455 com módulos nativos. */
const ARENA = { w: 400, h: 700 };
const PLAYER_R = 26;
const MAX_HP = 100;
const DRAG_SPEED = 620;
const LEAP_SPEED = 980;
const HIT_RANGE = 62;
const HIT_DAMAGE = 14;
const HIT_COOLDOWN = 0.45;
const SPECIAL_RANGE = 190;
const SPECIAL_DAMAGE = 30;
const TICK_MS = 50;
const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

function wsAcceptKey(key) {
  return crypto.createHash('sha1').update(key + WS_GUID).digest('base64');
}
function encodeFrame(text) {
  const payload = Buffer.from(text, 'utf8');
  const len = payload.length;
  let header;
  if (len < 126) { header = Buffer.from([0x81, len]); }
  else if (len < 65536) { header = Buffer.alloc(4); header[0] = 0x81; header[1] = 126; header.writeUInt16BE(len, 2); }
  else { header = Buffer.alloc(10); header[0] = 0x81; header[1] = 127; header.writeBigUInt64BE(BigInt(len), 2); }
  return Buffer.concat([header, payload]);
}
class WSConn {
  constructor(socket) {
    this.socket = socket;
    this.buffer = Buffer.alloc(0);
    this.fragments = [];
    this.alive = true;
    this.onmessage = null;
    this.onclose = null;
    socket.on('data', (chunk) => this._data(chunk));
    socket.on('close', () => this._close());
    socket.on('error', () => this._close());
  }
  send(obj) {
    if (!this.alive || this.socket.destroyed) return;
    try { this.socket.write(encodeFrame(typeof obj === 'string' ? obj : JSON.stringify(obj))); } catch (_) { this._close(); }
  }
  ping() { if (this.alive && !this.socket.destroyed) { try { this.socket.write(Buffer.from([0x89, 0])); } catch (_) {} } }
  close() { try { this.socket.end(); } catch (_) {} this._close(); }
  _close() {
    if (!this.alive) return;
    this.alive = false;
    if (this.onclose) this.onclose();
  }
  _data(chunk) {
    this.buffer = Buffer.concat([this.buffer, chunk]);
    while (true) {
      if (this.buffer.length < 2) return;
      const b0 = this.buffer[0], b1 = this.buffer[1];
      const fin = (b0 & 0x80) !== 0;
      const opcode = b0 & 0x0f;
      const masked = (b1 & 0x80) !== 0;
      let len = b1 & 0x7f;
      let offset = 2;
      if (len === 126) { if (this.buffer.length < 4) return; len = this.buffer.readUInt16BE(2); offset = 4; }
      else if (len === 127) { if (this.buffer.length < 10) return; len = Number(this.buffer.readBigUInt64BE(2)); offset = 10; }
      if (len > 65536) { this.close(); return; }
      let mask = null;
      if (masked) { if (this.buffer.length < offset + 4) return; mask = this.buffer.slice(offset, offset + 4); offset += 4; }
      if (this.buffer.length < offset + len) return;
      let payload = this.buffer.slice(offset, offset + len);
      this.buffer = this.buffer.slice(offset + len);
      if (mask) { payload = Buffer.from(payload); for (let i = 0; i < payload.length; i++) payload[i] ^= mask[i % 4]; }
      if (opcode === 0x8) { this.close(); return; }
      if (opcode === 0x9) {
        if (!this.socket.destroyed) { try { this.socket.write(Buffer.from([0x8a, 0])); } catch (_) {} }
        continue;
      }
      if (opcode === 0xa) continue;
      if (opcode === 0x1 || opcode === 0x0) {
        this.fragments.push(payload);
        if (fin) {
          const text = Buffer.concat(this.fragments).toString('utf8');
          this.fragments = [];
          if (this.onmessage) { try { this.onmessage(text); } catch (e) { console.error('onmessage', e); } }
        }
      }
    }
  }
}
server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  if (!key) { socket.destroy(); return; }
  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\n' +
    'Connection: Upgrade\r\n' +
    'Sec-WebSocket-Accept: ' + wsAcceptKey(key) + '\r\n\r\n'
  );
  socket.setNoDelay(true);
  handleConnection(new WSConn(socket));
});

const rooms = new Map();
function makeCode(kind) {
  let code;
  const prefix = kind === 'coop' ? 'CP-' : 'BD-';
  do { code = prefix + Math.floor(1000 + Math.random() * 9000); } while (rooms.has(code));
  return code;
}
/* bonecos/armas atuais do jogo principal: o cliente manda os ids do
   perfil equipado e o servidor só aceita ids que existem de verdade */
const CHAR_IDS = new Set(['ninja','samurai','cyborg','ronin','shogun','demonio','imperador','fenix','tita','tempestade','cosmico','prisma','eclipse','primordial','homem-aranha','thor','homem-de-ferro','wolverine','batman','superman','o-mal']);
const SWORD_IDS = new Set(['katana','arco','bastao','solar','sakura','void','arcodragao','odachi','bastaotrovao','soqueira','facas','lanca','machado','foice','martelo','chakrams','arcocelestial','tridente','prismainfinita','raio-zeus','tridente-poseidon','espada-ares','arco-apolo','excalibur','ragnarok','bigbang-blade','arco-omal']);

/* ===== FICHA COMPLETA DO PERFIL (VS + CO-OP) =====
   O jogador entra com TUDO do modo história: personagem, arma,
   atributos (34, teto 5 cada, igual às cartas), passiva do boneco e
   atributo exclusivo da arma. Vida/dano/defesa/crítico/regen/
   velocidade/alcance/carga de especial são calculados AQUI no
   servidor com as mesmas fórmulas-base do jogo principal:
     vida  = 100×hp do boneco + 25×Vitalidade + 150×Coração Imortal
             + 500×Coração da Eternidade
     corte = 34 × dano da arma × dano do boneco × (1+6%×Corte Duplo)
             × (1+18%×Dano Brutal) × (1+60%×Apocalíptico)
             × (1+150%×Juízo Final)
     defesa= 0,88^Armadura × 0,82^Titânio × 0,75^Eternidade
             (× passivas Titã/Guardião Celeste/O Mal)
   Na arena VS o dano é dividido por 3 (escala de arena, pra luta não
   acabar no primeiro toque entre fichas parecidas); no co-op vale o
   dano cheio contra os monstros da fase. */
const CHAR_STATS = {
  'ninja':[1,1,1,1],'samurai':[1,1.05,1,1.2],'cyborg':[1.3,1.1,1.03,1],
  'ronin':[1.15,1.25,1.08,1.3],'shogun':[1.45,1.4,1.05,1.25],
  'demonio':[1.6,1.6,1.12,1.35],'imperador':[1.9,1.9,1.18,1.5],
  'fenix':[2.2,2.2,1.24,1.55],'tita':[2.7,2.6,1.14,1.45],
  'tempestade':[3.1,3.1,1.32,1.75],'cosmico':[3.8,3.8,1.4,1.9],
  'prisma':[4.3,4.35,1.46,2.05],'eclipse':[5.1,5.2,1.52,2.2],
  'primordial':[6.3,6.5,1.6,2.4],'homem-aranha':[6.1,7.3,1.92,2.55],
  'thor':[7.8,8.6,1.58,2.65],'homem-de-ferro':[8.8,9.8,1.7,2.85],
  'wolverine':[11,13.5,1.78,2.9],'batman':[12.5,16.5,1.86,3.05],
  'superman':[15,21,1.95,3.3],'o-mal':[18,26,2.02,3.5],
}; /* [vida, dano, velocidade, alcance] */
const SWORD_DMG = {
  'katana':1,'arco':1.05,'bastao':1.15,'solar':1.3,'sakura':1.45,'void':1.6,
  'arcodragao':1.85,'odachi':2.05,'bastaotrovao':2.25,'soqueira':2.5,
  'facas':2.75,'lanca':3.05,'machado':3.4,'foice':3.85,'martelo':4.4,
  'chakrams':5,'arcocelestial':5.35,'tridente':5.7,'prismainfinita':6.6,
  'raio-zeus':7.5,'tridente-poseidon':8.2,'espada-ares':9,'arco-apolo':9.9,
  'excalibur':14.5,'ragnarok':18.5,'bigbang-blade':24,'arco-omal':20,
};
const ATTRIBUTE_IDS = ['raio','duplo','furia','vamp','escudo','vida','ima','critico','dano','supremo','regen','armadura','aura','gelo','fortuna','sismico','apocalipse','imortal','titanio','ceifador','tempestade','supernova','luz','destino','sol','midas','juizo','eternidade','bigbang','deusdash','sombras','tempoparado','espadas','divina'];
function cleanAttributes(src) {
  const o = {};
  for (const id of ATTRIBUTE_IDS) {
    const v = src && Number(src[id]);
    o[id] = Number.isFinite(v) ? Math.max(0, Math.min(5, Math.floor(v))) : 0;
  }
  return o;
}
function computeBuild(p) {
  const a = p.attributes || cleanAttributes(null);
  const cs = CHAR_STATS[p.charId] || CHAR_STATS.ninja;
  const swordDmg = SWORD_DMG[p.swordId] || 1;
  p.maxHp = Math.round(100 * cs[0] + 25 * a.vida + 150 * a.imortal + 500 * a.eternidade);
  p.cutDamage = Math.round(34 * swordDmg * cs[1] *
    (1 + 0.06 * a.duplo) * (1 + 0.18 * a.dano) *
    (1 + 0.6 * a.apocalipse) * (1 + 1.5 * a.juizo));
  p.defenseMul = Math.pow(0.88, a.armadura) * Math.pow(0.82, a.titanio) *
    Math.pow(0.75, a.eternidade) *
    (p.charId === 'tita' ? 0.8 : 1) * (p.charId === 'superman' ? 0.65 : 1) *
    (p.charId === 'o-mal' ? 0.75 : 1);
  p.critChance = Math.min(0.85, 0.09 * a.critico + 0.15 * a.destino);
  p.critMul = 2 + 0.5 * a.destino;
  p.regenPerSec = 2.2 * a.regen + p.maxHp * 0.012 * a.eternidade +
    (p.charId === 'wolverine' ? p.maxHp * 0.022 : 0) +
    (p.charId === 'primordial' ? p.maxHp * 0.01 : 0);
  p.moveSpeed = Math.min(1450, DRAG_SPEED * cs[2] * (1 + 0.06 * a.furia) *
    (1 + 0.25 * a.luz) * (1 + 0.12 * a.deusdash));
  p.hitRange = Math.min(170, HIT_RANGE * cs[3] * (1 + 0.08 * a.duplo));
  p.chargeMul = (1 + 0.35 * a.supremo) * (1 + 0.8 * a.supernova) *
    (p.charId === 'shogun' ? 1.25 : 1) * (p.charId === 'o-mal' ? 1.4 : 1) *
    (p.charId === 'cosmico' ? 1.6 : 1);
  p.specialMul = (1 + 0.45 * a.supremo) * (1 + 0.9 * a.supernova) * (1 + a.juizo);
  p.attrTotal = ATTRIBUTE_IDS.reduce((sum, id) => sum + a[id], 0);
  p.power = Math.round(p.cutDamage * (p.maxHp / 100) * (1 + p.attrTotal * 0.02));
  return p;
}

function cleanLoadout(msg) {
  return {
    charId: CHAR_IDS.has(msg && msg.charId) ? msg.charId : 'ninja',
    swordId: SWORD_IDS.has(msg && msg.swordId) ? msg.swordId : 'katana',
    level: Math.max(1, Math.min(100000, Math.floor(Number(msg && msg.level)) || 1)),
    phase: Math.max(1, Math.min(999, Math.floor(Number(msg && msg.phase)) || 1)),
    attributes: cleanAttributes(msg && msg.attributes),
  };
}
function cleanVsNick(n) {
  const s = String(n || 'Guerreiro').replace(/[<>]/g, '').trim().slice(0, 14);
  return s || 'Guerreiro';
}
function newPlayer(id, nick, slot, loadout) {
  const lo = loadout || cleanLoadout({});
  return {
    id, nick, slot, charId: lo.charId, swordId: lo.swordId,
    level: lo.level, homePhase: lo.phase, attributes: lo.attributes || cleanAttributes(p && p.attributes),
    x: slot === 0 ? 110 : ARENA.w - 110,
    y: slot === 0 ? ARENA.h - 150 : 150,
    vx: 0, vy: 0, facing: slot === 0 ? 1 : -1,
    hp: MAX_HP, charge: 0, wins: 0,
    target: null, dragging: false, dashTime: 0, hitCd: 0, hurtTime: 0,
    rematch: false, connected: true,
    hits: 0, killsCount: 0, warStacks: 0, burnT: 0, burnDps: 0, frozenT: 0,
    dodgeCd: 0, shieldCd: 0, smokeCd: 0, rebirthUsed: false, passiveT: 4,
    divineT: 0, divineCd: 9, timeStopCd: 7,
  };
}
function resetRound(room) {
  room.players.forEach((p, i) => {
    const wins = p.wins;
    Object.assign(p, newPlayer(p.id, p.nick, i, p));
    p.wins = wins;
    computeBuild(p); p.hp = p.maxHp;
  });
  room.phase = 'playing';
  room.winner = null;
  room.startedAt = Date.now();
}
function publicPlayer(p) {
  return {
    id: p.id, nick: p.nick, slot: p.slot,
    x: Math.round(p.x), y: Math.round(p.y), facing: p.facing,
    hp: Math.max(0, Math.round(p.hp)), charge: Math.round(p.charge),
    wins: p.wins, charId: p.charId, swordId: p.swordId, level: p.level,
    maxHp: p.maxHp || MAX_HP, dead: !!p.dead, homePhase: p.homePhase,
    cutDamage: p.cutDamage || HIT_DAMAGE, power: p.power || 0,
    attrTotal: p.attrTotal || 0, attributes: p.attributes || {},
    cardQueue: p.cardQueue || 0, choosing: !!p.choosing, liveLevel: p.liveLevel || p.level,
    dashing: p.dragging || p.dashTime > 0, hurt: p.hurtTime > 0,
    rematch: p.rematch, connected: p.connected,
  };
}
function stateMsg(room) {
  const msg = { t: 'state', code: room.code, kind: room.kind || 'vs', scenario: room.scenario || 0, phase: room.phase, winner: room.winner, arena: ARENA, players: room.players.map(publicPlayer) };
  if (room.kind === 'coop') {
    msg.coopPhase = room.coopPhase;
    msg.kills = room.kills;
    msg.monsters = room.monsters.map(publicMonster);
    msg.rewards = room.players.map((p) => ({ id: p.id, nick: p.nick, slot: p.slot, xp: Math.floor(p.rewardXp || 0), coins: Math.floor(coopRewardCoins(room, p)), kills: p.rewardKills || 0, xpShare: coopXpShare(p), coinShare: coopCoinShare(p), cardQueue: p.cardQueue || 0, cardsChosen: p.cardsChosen || 0 }));
  }
  return msg;
}
function broadcast(room, msg) { room.conns.forEach((c) => c && c.send(msg)); }
function endRound(room, winnerPlayer) {
  room.phase = 'ended';
  room.winner = winnerPlayer ? winnerPlayer.id : null;
  if (winnerPlayer) winnerPlayer.wins++;
  room.players.forEach((p) => { p.rematch = false; p.dragging = false; p.target = null; });
  broadcast(room, { t: 'gameover', winner: room.winner, players: room.players.map(publicPlayer) });
  broadcast(room, stateMsg(room));
}

/* ===== dano com ficha completa: crítico, defesa, passiva e exclusivo ===== */
function healPlayer(p, amount) {
  if (!p || p.dead || p.hp <= 0) return;
  p.hp = Math.min(p.maxHp || MAX_HP, p.hp + amount);
}
function procDamage(room, attacker, target, amount, label) {
  if (!target || target.hp <= 0 || amount <= 0) return;
  broadcast(room, { t: 'proc', id: attacker.id, label, x: Math.round(target.x), y: Math.round(target.y) });
  if (room.kind === 'coop' && room.monsters.includes(target)) damageMonster(room, target, amount, attacker, 'proc', true);
  else if (room.players.includes(target)) applyHit(room, attacker, target, amount, 'proc', true);
}
function areaProc(room, attacker, center, radius, amount, label) {
  broadcast(room, { t: 'proc', id: attacker.id, label, x: Math.round(center.x), y: Math.round(center.y) });
  if (room.kind === 'coop') {
    for (const m of room.monsters.slice())
      if (m !== center && Math.hypot(m.x - center.x, m.y - center.y) < radius)
        damageMonster(room, m, amount, attacker, 'proc', true);
  }
}
/* atributo exclusivo da arma + passiva ofensiva, no acerto */
function onHitProcs(room, attacker, target, baseDamage) {
  if (!attacker || !target || target.hp <= 0) return;
  attacker.hits = (attacker.hits || 0) + 1;
  const h = attacker.hits, cut = attacker.cutDamage || HIT_DAMAGE;
  const a = attacker.attributes || {};
  const extra = (mul, label) => procDamage(room, attacker, target, Math.round(baseDamage * mul), label);
  const area = (radius, mul, label) => areaProc(room, attacker, target, radius, Math.round(cut * mul), label);
  const burn = (dpsMul, label) => { target.burnT = 3; target.burnDps = Math.max(target.burnDps || 0, cut * dpsMul); target.burnBy = attacker;
    broadcast(room, { t: 'proc', id: attacker.id, label, x: Math.round(target.x), y: Math.round(target.y) }); };
  const freeze = (sec, label) => { target.frozenT = Math.max(target.frozenT || 0, sec);
    broadcast(room, { t: 'proc', id: attacker.id, label, x: Math.round(target.x), y: Math.round(target.y) }); };
  switch (attacker.swordId) {
    case 'katana': if (h % 10 === 0) extra(1.5, '⚔ FIO PERFEITO!'); break;
    case 'arco': freeze(0.38, '🏹 VENTO CORTANTE'); break;
    case 'bastao': if (h % 12 === 0) { extra(0.55, '🖐 PALMA DO MONGE!'); area(120, 0.55, '🖐 PALMA DO MONGE!'); } break;
    case 'solar': if (Math.random() < 0.35) burn(0.2, '🔥 CHAMA SOLAR'); break;
    case 'void': if (Math.random() < 0.2) { extra(0.6, '🕳 FENDA VOID!'); area(96, 0.6, '🕳 FENDA VOID!'); } break;
    case 'arcodragao': burn(0.3, '🐉 FÚRIA DO DRAGÃO'); break;
    case 'odachi': if (target.boss) extra(0.4, '🗡 PESO TITÃ'); break;
    case 'bastaotrovao': if (h % 8 === 0) extra(0.9, '⚡ IRA DO TROVÃO'); break;
    case 'facas': if (Math.random() < 0.25) { extra(0.7, '🗡 LÂMINA FANTASMA'); area(300, 0.7, '🗡 LÂMINA FANTASMA'); } break;
    case 'lanca': area(150, 0.8, '🔱 PERFURAÇÃO DO ABISMO'); break;
    case 'foice': if (Math.random() < 0.2) freeze(0.8, '🌙 CEIFA DO ECLIPSE'); break;
    case 'martelo': if (h % 6 === 0) { freeze(0.7, '🔨 SENTENÇA'); area(110, 0.6, '🔨 SENTENÇA'); } break;
    case 'arcocelestial': if (Math.random() < 0.3) { extra(0.8, '✨ LUZ CELESTIAL'); area(260, 0.8, '✨ LUZ CELESTIAL'); } break;
    case 'tridente': if (Math.random() < 0.18) freeze(0.6, '🌊 MARÉ LEVIATÃ'); break;
    case 'prismainfinita': extra(0.45, '🌈 PRISMA INFINITO'); break;
    case 'raio-zeus': if (h % 5 === 0) { extra(0.9, '⚡ FÚRIA DE ZEUS'); area(280, 0.7, '⚡ FÚRIA DE ZEUS'); } break;
    case 'tridente-poseidon': if (Math.random() < 0.25) freeze(0.7, '🌊 IRA DOS MARES'); break;
    case 'excalibur': burn(0.25, '☀ LUZ DO AMANHECER'); healPlayer(attacker, Math.max(1, cut * 0.01)); break;
    case 'ragnarok': if (h % 4 === 0) { extra(1.1, '❄ FIM DO MUNDO'); area(160, 0.8, '❄ FIM DO MUNDO'); } break;
    case 'bigbang-blade': if (Math.random() < 0.18) { extra(1.4, '🌌 GRAVIDADE DO UNIVERSO'); area(190, 1.0, '🌌 GRAVIDADE DO UNIVERSO'); } break;
    case 'arco-omal': area(320, 0.85, '⭐ FLECHAS DE ESTRELA'); break;
    default: break;
  }
  /* passivas ofensivas do boneco */
  if (attacker.charId === 'demonio' && Math.random() < 0.3) burn(0.22, '🔥 CHAMAS INFERNAIS');
  if (attacker.charId === 'wolverine') burn(0.12, '🩸 SANGRAMENTO');
  if (attacker.charId === 'ronin' && Math.random() < 0.25) area(240, 0.6, '🌸 PÉTALAS CORTANTES');
  if (attacker.charId === 'prisma' && Math.random() < 0.35) { extra(0.7, '🔷 REFRAÇÃO PRISMA'); area(260, 0.7, '🔷 REFRAÇÃO PRISMA'); }
  if (attacker.charId === 'primordial' && Math.random() < 0.15) { extra(1.0, '💥 NOVA PRIMORDIAL'); area(150, 0.8, '💥 NOVA PRIMORDIAL'); }
  /* atributos de carta com efeito no acerto */
  if (a.raio > 0 && Math.random() < 0.12 + 0.06 * a.raio) { extra(0.5 + 0.2 * a.raio, '⚡ LÂMINA DE RAIO'); area(220, 0.4 + 0.15 * a.raio, '⚡ LÂMINA DE RAIO'); }
  if (a.tempestade > 0 && Math.random() < 0.1 + 0.07 * a.tempestade) { extra(0.8 + 0.4 * a.tempestade, '🌩 TEMPESTADE INFINITA'); area(300, 0.6 + 0.3 * a.tempestade, '🌩 TEMPESTADE INFINITA'); }
  if (a.bigbang > 0 && Math.random() < 0.03 + 0.025 * a.bigbang) { extra(2.5, '🌌 BIG BANG DA LÂMINA'); area(340, 2.0, '🌌 BIG BANG DA LÂMINA'); }
  if (a.sismico > 0 && attacker.dashTime > 0 && h % 9 === 0) area(130, 0.5 + 0.25 * a.sismico, '🌋 IMPACTO SÍSMICO');
}
function onKillRewards(room, killer, target) {
  if (!killer) return;
  killer.killsCount = (killer.killsCount || 0) + 1;
  const a = killer.attributes || {};
  if (a.vamp > 0 && killer.killsCount % 10 === 0) healPlayer(killer, 12 * a.vamp + (killer.maxHp || 100) * 0.02 * a.vamp);
  if (a.ceifador > 0) healPlayer(killer, 3 * a.ceifador + (killer.maxHp || 100) * 0.004 * a.ceifador);
  if (killer.swordId === 'foice') healPlayer(killer, Math.max(2, (killer.maxHp || 100) * 0.015));
  if (killer.swordId === 'arco-apolo' || killer.swordId === 'arco-omal') {
    healPlayer(killer, Math.max(2, (killer.maxHp || 100) * 0.012));
    killer.charge = Math.min(100, killer.charge + 8 * (killer.chargeMul || 1));
  }
  if (killer.swordId === 'sakura') killer.charge = Math.min(100, killer.charge + 10 * (killer.chargeMul || 1));
  if (killer.swordId === 'espada-ares') killer.warStacks = Math.min(10, (killer.warStacks || 0) + 1);
  if (killer.charId === 'cosmico' && killer.killsCount % 8 === 0 && target)
    areaProc(room, killer, target, 260, Math.round((killer.cutDamage || 20) * 1.2), '⭐ ESTRELA CADENTE');
  if (room.kind === 'coop' && target) {
    if (killer.swordId === 'soqueira') areaProc(room, killer, target, 130, Math.round((killer.cutDamage || 20) * 0.6), '🌋 PUNHO SÍSMICO');
    if (killer.swordId === 'machado' || killer.swordId === 'solar')
      for (const m of room.monsters) if (Math.hypot(m.x - target.x, m.y - target.y) < 150) { m.burnT = 3; m.burnDps = Math.max(m.burnDps || 0, (killer.cutDamage || 20) * 0.25); m.burnBy = killer; }
    if (killer.swordId === 'chakrams' && Math.random() < 0.3)
      addHostCoins(room, 25 + room.coopPhase);
  }
}

function applyHit(room, attacker, defender, damage, kind, isProc) {
  if (room.kind === 'coop' && defender && defender.choosing) return; /* escolhendo atributo: boneco congelado e intocável, o parceiro segue jogando */
  if (defender.hp <= 0 || defender.dead) return;
  /* passivas defensivas: sexto sentido, escudo sentinela, fumaça do Guardião Noturno, forma divina */
  if (!isProc && kind !== 'burn') {
    if (defender.divineT > 0) {
      broadcast(room, { t: 'proc', id: defender.id, label: '👼 INVENCÍVEL', x: Math.round(defender.x), y: Math.round(defender.y) });
      return;
    }
    if (defender.charId === 'homem-aranha' && defender.dodgeCd <= 0) {
      defender.dodgeCd = 6;
      broadcast(room, { t: 'proc', id: defender.id, label: '✦ SEXTO SENTIDO', x: Math.round(defender.x), y: Math.round(defender.y) });
      return;
    }
    if (defender.charId === 'homem-de-ferro' && defender.shieldCd <= 0) {
      defender.shieldCd = 10;
      broadcast(room, { t: 'proc', id: defender.id, label: '🛡 ESCUDO SENTINELA', x: Math.round(defender.x), y: Math.round(defender.y) });
      return;
    }
    if (defender.charId === 'batman' && defender.smokeCd <= 0) {
      defender.smokeCd = 9;
      defender.x = Math.max(PLAYER_R, Math.min(ARENA.w - PLAYER_R, defender.x + (Math.random() < 0.5 ? -130 : 130)));
      defender.y = Math.max(PLAYER_R + 30, Math.min(ARENA.h - PLAYER_R, defender.y + (Math.random() < 0.5 ? -110 : 110)));
      broadcast(room, { t: 'proc', id: defender.id, label: '🌑 BOMBA DE FUMAÇA', x: Math.round(defender.x), y: Math.round(defender.y) });
      return;
    }
  }
  let dmg = damage;
  let crit = false;
  if (!isProc && attacker && attacker.critChance > 0 && Math.random() < attacker.critChance) {
    crit = true;
    dmg *= attacker.critMul || 2;
    if (attacker.charId === 'samurai') areaProc(room, attacker, defender, 150, Math.round(dmg * 0.5), '⚔ CRÍTICO EM ÁREA');
  }
  if (attacker && attacker.charId === 'wolverine')
    dmg *= 1 + 0.8 * (1 - Math.max(0, attacker.hp) / Math.max(1, attacker.maxHp || MAX_HP));
  if (attacker && attacker.divineT > 0) dmg *= 2 + 0.6 * ((attacker.attributes || {}).divina || 0);
  dmg = Math.max(kind === 'burn' ? 0 : 1, Math.round(dmg * (defender.defenseMul || 1)));
  defender.hp -= dmg;
  defender.hurtTime = 0.25;
  if (attacker) attacker.charge = Math.min(100, attacker.charge + 16 * (attacker.chargeMul || 1));
  defender.charge = Math.min(100, defender.charge + 10 * (defender.chargeMul || 1));
  const dx = defender.x - attacker.x, dy = defender.y - attacker.y;
  const d = Math.hypot(dx, dy) || 1;
  defender.vx += (dx / d) * 340; defender.vy += (dy / d) * 340;
  broadcast(room, { t: 'hit', attacker: attacker.id, defender: defender.id, damage: dmg, kind, crit, x: Math.round(defender.x), y: Math.round(defender.y) });
  /* ciborgue: pulso elétrico ao levar dano */
  if (!isProc && defender.charId === 'cyborg' && defender.hp > 0 && room.kind === 'vs')
    procDamage(room, defender, attacker, Math.round((defender.cutDamage || HIT_DAMAGE) * 0.35), '⚡ PULSO ELÉTRICO');
  if (!isProc && attacker && room.players.includes(attacker)) onHitProcs(room, attacker, defender, dmg);
  if (defender.hp <= 0) {
    if (defender.charId === 'fenix' && !defender.rebirthUsed) {
      defender.rebirthUsed = true;
      defender.hp = Math.round((defender.maxHp || MAX_HP) * 0.5);
      broadcast(room, { t: 'proc', id: defender.id, label: '🔥 RENASCIMENTO!', x: Math.round(defender.x), y: Math.round(defender.y) });
      if (room.kind === 'vs') procDamage(room, defender, attacker, Math.round((defender.cutDamage || HIT_DAMAGE) * 0.8), '🔥 EXPLOSÃO DA FÊNIX');
      return;
    }
    defender.hp = 0;
    if (room.kind === 'coop') {
      defender.dead = true; defender.respawnT = 6;
      defender.dragging = false; defender.target = null;
      broadcast(room, { t: 'coop_down', id: defender.id });
      if (room.players.every((x) => x.dead)) endCoop(room, 'wipe');
    } else {
      onKillRewards(room, attacker, defender);
      endRound(room, attacker);
    }
  }
}
/* atributo exclusivo da arma + passiva ofensiva, no acerto */
function onHitProcs(room, attacker, target, baseDamage) {
  if (!attacker || !target || target.hp <= 0) return;
  attacker.hits = (attacker.hits || 0) + 1;
  const h = attacker.hits, cut = attacker.cutDamage || HIT_DAMAGE;
  const a = attacker.attributes || {};
  const extra = (mul, label) => procDamage(room, attacker, target, Math.round(baseDamage * mul), label);
  const area = (radius, mul, label) => areaProc(room, attacker, target, radius, Math.round(cut * mul), label);
  const burn = (dpsMul, label) => { target.burnT = 3; target.burnDps = Math.max(target.burnDps || 0, cut * dpsMul); target.burnBy = attacker;
    broadcast(room, { t: 'proc', id: attacker.id, label, x: Math.round(target.x), y: Math.round(target.y) }); };
  const freeze = (sec, label) => { target.frozenT = Math.max(target.frozenT || 0, sec);
    broadcast(room, { t: 'proc', id: attacker.id, label, x: Math.round(target.x), y: Math.round(target.y) }); };
  switch (attacker.swordId) {
    case 'katana': if (h % 10 === 0) extra(1.5, '⚔ FIO PERFEITO!'); break;
    case 'arco': freeze(0.38, '🏹 VENTO CORTANTE'); break;
    case 'bastao': if (h % 12 === 0) { extra(0.55, '🖐 PALMA DO MONGE!'); area(120, 0.55, '🖐 PALMA DO MONGE!'); } break;
    case 'solar': if (Math.random() < 0.35) burn(0.2, '🔥 CHAMA SOLAR'); break;
    case 'void': if (Math.random() < 0.2) { extra(0.6, '🕳 FENDA VOID!'); area(96, 0.6, '🕳 FENDA VOID!'); } break;
    case 'arcodragao': burn(0.3, '🐉 FÚRIA DO DRAGÃO'); break;
    case 'odachi': if (target.boss) extra(0.4, '🗡 PESO TITÃ'); break;
    case 'bastaotrovao': if (h % 8 === 0) extra(0.9, '⚡ IRA DO TROVÃO'); break;
    case 'facas': if (Math.random() < 0.25) { extra(0.7, '🗡 LÂMINA FANTASMA'); area(300, 0.7, '🗡 LÂMINA FANTASMA'); } break;
    case 'lanca': area(150, 0.8, '🔱 PERFURAÇÃO DO ABISMO'); break;
    case 'foice': if (Math.random() < 0.2) freeze(0.8, '🌙 CEIFA DO ECLIPSE'); break;
    case 'martelo': if (h % 6 === 0) { freeze(0.7, '🔨 SENTENÇA'); area(110, 0.6, '🔨 SENTENÇA'); } break;
    case 'arcocelestial': if (Math.random() < 0.3) { extra(0.8, '✨ LUZ CELESTIAL'); area(260, 0.8, '✨ LUZ CELESTIAL'); } break;
    case 'tridente': if (Math.random() < 0.18) freeze(0.6, '🌊 MARÉ LEVIATÃ'); break;
    case 'prismainfinita': extra(0.45, '🌈 PRISMA INFINITO'); break;
    case 'raio-zeus': if (h % 5 === 0) { extra(0.9, '⚡ FÚRIA DE ZEUS'); area(280, 0.7, '⚡ FÚRIA DE ZEUS'); } break;
    case 'tridente-poseidon': if (Math.random() < 0.25) freeze(0.7, '🌊 IRA DOS MARES'); break;
    case 'excalibur': burn(0.25, '☀ LUZ DO AMANHECER'); healPlayer(attacker, Math.max(1, cut * 0.01)); break;
    case 'ragnarok': if (h % 4 === 0) { extra(1.1, '❄ FIM DO MUNDO'); area(160, 0.8, '❄ FIM DO MUNDO'); } break;
    case 'bigbang-blade': if (Math.random() < 0.18) { extra(1.4, '🌌 GRAVIDADE DO UNIVERSO'); area(190, 1.0, '🌌 GRAVIDADE DO UNIVERSO'); } break;
    case 'arco-omal': area(320, 0.85, '⭐ FLECHAS DE ESTRELA'); break;
    default: break;
  }
  /* passivas ofensivas do boneco */
  if (attacker.charId === 'demonio' && Math.random() < 0.3) burn(0.22, '🔥 CHAMAS INFERNAIS');
  if (attacker.charId === 'wolverine') burn(0.12, '🩸 SANGRAMENTO');
  if (attacker.charId === 'ronin' && Math.random() < 0.25) area(240, 0.6, '🌸 PÉTALAS CORTANTES');
  if (attacker.charId === 'prisma' && Math.random() < 0.35) { extra(0.7, '🔷 REFRAÇÃO PRISMA'); area(260, 0.7, '🔷 REFRAÇÃO PRISMA'); }
  if (attacker.charId === 'primordial' && Math.random() < 0.15) { extra(1.0, '💥 NOVA PRIMORDIAL'); area(150, 0.8, '💥 NOVA PRIMORDIAL'); }
  /* atributos de carta com efeito no acerto */
  if (a.raio > 0 && Math.random() < 0.12 + 0.06 * a.raio) { extra(0.5 + 0.2 * a.raio, '⚡ LÂMINA DE RAIO'); area(220, 0.4 + 0.15 * a.raio, '⚡ LÂMINA DE RAIO'); }
  if (a.tempestade > 0 && Math.random() < 0.1 + 0.07 * a.tempestade) { extra(0.8 + 0.4 * a.tempestade, '🌩 TEMPESTADE INFINITA'); area(300, 0.6 + 0.3 * a.tempestade, '🌩 TEMPESTADE INFINITA'); }
  if (a.bigbang > 0 && Math.random() < 0.03 + 0.025 * a.bigbang) { extra(2.5, '🌌 BIG BANG DA LÂMINA'); area(340, 2.0, '🌌 BIG BANG DA LÂMINA'); }
  if (a.sismico > 0 && attacker.dashTime > 0 && h % 9 === 0) area(130, 0.5 + 0.25 * a.sismico, '🌋 IMPACTO SÍSMICO');
}
function onKillRewards(room, killer, target) {
  if (!killer) return;
  killer.killsCount = (killer.killsCount || 0) + 1;
  const a = killer.attributes || {};
  if (a.vamp > 0 && killer.killsCount % 10 === 0) healPlayer(killer, 12 * a.vamp + (killer.maxHp || 100) * 0.02 * a.vamp);
  if (a.ceifador > 0) healPlayer(killer, 3 * a.ceifador + (killer.maxHp || 100) * 0.004 * a.ceifador);
  if (killer.swordId === 'foice') healPlayer(killer, Math.max(2, (killer.maxHp || 100) * 0.015));
  if (killer.swordId === 'arco-apolo' || killer.swordId === 'arco-omal') {
    healPlayer(killer, Math.max(2, (killer.maxHp || 100) * 0.012));
    killer.charge = Math.min(100, killer.charge + 8 * (killer.chargeMul || 1));
  }
  if (killer.swordId === 'sakura') killer.charge = Math.min(100, killer.charge + 10 * (killer.chargeMul || 1));
  if (killer.swordId === 'espada-ares') killer.warStacks = Math.min(10, (killer.warStacks || 0) + 1);
  if (killer.charId === 'cosmico' && killer.killsCount % 8 === 0 && target)
    areaProc(room, killer, target, 260, Math.round((killer.cutDamage || 20) * 1.2), '⭐ ESTRELA CADENTE');
  if (room.kind === 'coop' && target) {
    if (killer.swordId === 'soqueira') areaProc(room, killer, target, 130, Math.round((killer.cutDamage || 20) * 0.6), '🌋 PUNHO SÍSMICO');
    if (killer.swordId === 'machado' || killer.swordId === 'solar')
      for (const m of room.monsters) if (Math.hypot(m.x - target.x, m.y - target.y) < 150) { m.burnT = 3; m.burnDps = Math.max(m.burnDps || 0, (killer.cutDamage || 20) * 0.25); m.burnBy = killer; }
    if (killer.swordId === 'chakrams' && Math.random() < 0.3)
      addHostCoins(room, 25 + room.coopPhase);
  }
}
/* efeitos periódicos: regen, aura, escudo orbital, passivas de tempo,
   cosmológicos/transcendentes, queimadura e congelamento */
function tickBuildEffects(room, dt) {
  const targetsOf = (p) => room.kind === 'coop' ? room.monsters.slice()
    : room.players.filter((x) => x !== p && x.hp > 0);
  for (const p of room.players) {
    if (p.hp <= 0 || p.dead || p.choosing) continue; /* escolhendo atributo: só ele congela */
    const a = p.attributes || {};
    if (p.regenPerSec > 0) healPlayer(p, p.regenPerSec * dt);
    p.dodgeCd = Math.max(0, (p.dodgeCd || 0) - dt);
    p.shieldCd = Math.max(0, (p.shieldCd || 0) - dt);
    p.smokeCd = Math.max(0, (p.smokeCd || 0) - dt);
    p.frozenT = Math.max(0, (p.frozenT || 0) - dt);
    if (p.burnT > 0) {
      p.burnT -= dt;
      const by = p.burnBy && room.players.includes(p.burnBy) ? p.burnBy : null;
      if (by) applyHit(room, by, p, (p.burnDps || 0) * dt, 'burn', true);
      if (room.phase !== 'playing') return;
    }
    p.passiveT = (p.passiveT == null ? 4 : p.passiveT) - dt;
    if (p.passiveT <= 0) {
      const foes = targetsOf(p);
      const near = foes.sort((x, y) => Math.hypot(x.x - p.x, x.y - p.y) - Math.hypot(y.x - p.x, y.y - p.y))[0];
      let reset = 4;
      if (p.charId === 'tempestade' && near) { procDamage(room, p, near, Math.round(p.cutDamage * 0.8), '⚡ FÚRIA DOS CÉUS'); reset = 2; }
      else if (p.charId === 'o-mal' && near) { areaProc(room, p, near, 300, Math.round(p.cutDamage * 0.9), '⭐ SABEDORIA DO O MAL'); procDamage(room, p, near, Math.round(p.cutDamage * 0.9), '⭐ SABEDORIA DO O MAL'); reset = 8; }
      else if (p.charId === 'superman' && near) { procDamage(room, p, near, Math.round(p.cutDamage * 0.7), '☀ RAIOS SOLARES'); reset = 9; }
      else if (p.charId === 'eclipse') { for (const f of foes) f.frozenT = Math.max(f.frozenT || 0, 1.6);
        broadcast(room, { t: 'proc', id: p.id, label: '🌑 ECLIPSE TOTAL', x: Math.round(p.x), y: Math.round(p.y) }); reset = 14; }
      else if (a.sombras > 0 && near) { procDamage(room, p, near, Math.round(p.cutDamage * (0.35 + 0.18 * a.sombras)), '👥 EXÉRCITO DE SOMBRAS'); reset = 1.6; }
      else if (a.espadas > 0 && near) { procDamage(room, p, near, Math.round(p.cutDamage * (0.7 + 0.35 * a.espadas)), '🗡 ESPADA CELESTIAL'); reset = 1.4; }
      p.passiveT = reset;
      if (room.phase !== 'playing') return;
    }
    if (a.tempoparado > 0) {
      p.timeStopCd -= dt;
      if (p.timeStopCd <= 0) {
        p.timeStopCd = Math.max(5, 12 - a.tempoparado);
        for (const f of targetsOf(p)) f.frozenT = Math.max(f.frozenT || 0, 1 + 0.5 * a.tempoparado);
        broadcast(room, { t: 'proc', id: p.id, label: '⏳ TEMPO PARADO', x: Math.round(p.x), y: Math.round(p.y) });
      }
    }
    if (a.divina > 0) {
      p.divineT = Math.max(0, (p.divineT || 0) - dt);
      p.divineCd -= dt;
      if (p.divineCd <= 0) {
        p.divineCd = 16; p.divineT = 3 + a.divina;
        broadcast(room, { t: 'proc', id: p.id, label: '👼 FORMA DIVINA', x: Math.round(p.x), y: Math.round(p.y) });
      }
    }
    /* aura de fogo / sol interior / escudo giratório: dano contínuo perto */
    const auraDps = (a.aura > 0 ? p.cutDamage * 0.10 * a.aura : 0) +
      (a.sol > 0 ? p.cutDamage * 0.22 * a.sol : 0) +
      (a.escudo > 0 ? p.cutDamage * 0.14 * a.escudo : 0) +
      (a.deusdash > 0 && (p.dragging || p.dashTime > 0) ? p.cutDamage * 0.18 * a.deusdash : 0);
    if (auraDps > 0) {
      const radius = 86 + 16 * Math.max(a.aura, a.sol, a.escudo);
      for (const f of targetsOf(p).slice())
        if (Math.hypot(f.x - p.x, f.y - p.y) < radius) procDamage(room, p, f, auraDps * dt, '🔥 AURA');
      if (room.phase !== 'playing') return;
    }
  }
  if (room.kind === 'coop') {
    for (const m of room.monsters.slice()) {
      m.frozenT = Math.max(0, (m.frozenT || 0) - dt);
      if (m.burnT > 0) {
        m.burnT -= dt;
        if (m.burnBy) damageMonster(room, m, (m.burnDps || 0) * dt, m.burnBy, 'burn', true);
      }
    }
  }
}

function tickRoom(room, dt) {
  if (room.phase !== 'playing' || room.players.length < 2) return;
  const [a, b] = room.players;
  for (const p of room.players) {
    const foe = p === a ? b : a;
    p.hitCd = Math.max(0, p.hitCd - dt);
    p.hurtTime = Math.max(0, p.hurtTime - dt);
    p.dashTime = Math.max(0, p.dashTime - dt);
    p.charge = Math.min(100, p.charge + dt * 2.2 * (p.chargeMul || 1));
    if (p.frozenT > 0) { /* congelado: não se move */ }
    else if (p.dragging && p.target) {
      const dx = p.target.x - p.x, dy = p.target.y - p.y;
      const d = Math.hypot(dx, dy);
      if (d > 4) {
        const step = Math.min(d, (p.moveSpeed || DRAG_SPEED) * dt * (foe && foe.charId === 'shogun' && Math.hypot(foe.x-p.x,foe.y-p.y) < 190 ? 0.82 : 1) * (foe && (foe.attributes||{}).gelo ? Math.pow(0.93, foe.attributes.gelo) : 1));
        p.x += (dx / d) * step; p.y += (dy / d) * step;
        if (Math.abs(dx) > 2) p.facing = dx > 0 ? 1 : -1;
      }
    }
    p.x += p.vx * dt; p.y += p.vy * dt;
    p.vx *= Math.pow(0.0015, dt); p.vy *= Math.pow(0.0015, dt);
    if (Math.abs(p.vx) < 1) p.vx = 0;
    if (Math.abs(p.vy) < 1) p.vy = 0;
    p.x = Math.max(PLAYER_R, Math.min(ARENA.w - PLAYER_R, p.x));
    p.y = Math.max(PLAYER_R + 30, Math.min(ARENA.h - PLAYER_R, p.y));
    const dashing = p.dragging || p.dashTime > 0;
    const dist = Math.hypot(foe.x - p.x, foe.y - p.y);
    if (dashing && p.frozenT <= 0 && dist < (p.hitRange || HIT_RANGE) && p.hitCd <= 0 && foe.hp > 0) {
      p.hitCd = HIT_COOLDOWN;
      applyHit(room, p, foe, Math.max(1, Math.round((p.cutDamage || HIT_DAMAGE) / 3 * (1 + Math.min(0.8, (p.warStacks || 0) * 0.08)))), 'cut');
      if (room.phase !== 'playing') return;
    }
  }
}

/* ================= CO-OP: CARREGAR PRA MINHA FASE =================
   O anfitrião cria a sala na fase dele (ex.: 900); o convidado entra
   por código nessa mesma fase, os dois lutam juntos contra monstros
   simulados pelo servidor. É o "carregar": quem está na fase 1
   upa junto com quem mata, mas com recompensa reduzida pro
   convidado — anfitrião ganha 100% do XP e das moedas; convidado
   ganha 10% do XP e 15% das moedas que o ANFITRIÃO realmente
   ganhou na sessão, já incluindo os bônus de moeda dele
   (Fortuna/Toque de Midas). Ex. real: anfitrião ganhou 1.906.278
   moedas -> convidado leva 285.942. As moedas do convidado são
   derivadas do total real do anfitrião, sem arredondar por morte,
   então o total da sessão é 15% de verdade.
   O cliente aplica as recompensas no perfil ao sair/encerrar. */
/* tipos reais do modo história (mesmos do spawnEnemy do jogo) */
const MONSTER_TYPES = [
  { kind: 'shadow', hp: 1.0, speed: 72, xp: 1, r: 19 },
  { kind: 'fast', hp: 0.65, speed: 132, xp: 1, r: 15 },
  { kind: 'ghost', hp: 1.1, speed: 88, xp: 2, r: 18 },
  { kind: 'gnome', hp: 0.8, speed: 145, xp: 2, r: 14 },
  { kind: 'spider', hp: 1.1, speed: 112, xp: 2, r: 18 },
  { kind: 'wolf', hp: 1.3, speed: 128, xp: 2, r: 20 },
  { kind: 'bat', hp: 0.85, speed: 148, xp: 2, r: 16 },
  { kind: 'slime', hp: 1.5, speed: 76, xp: 2, r: 20 },
  { kind: 'escudeiro', hp: 2.6, speed: 72, xp: 4, r: 21 },
  { kind: 'skeleton', hp: 2.5, speed: 86, xp: 4, r: 19 },
  { kind: 'serpent', hp: 1.6, speed: 104, xp: 3, r: 19 },
  { kind: 'brute', hp: 4.2, speed: 40, xp: 6, r: 30 },
  { kind: 'mage', hp: 2.0, speed: 70, xp: 4, r: 20 },
  { kind: 'golem', hp: 8.0, speed: 35, xp: 8, r: 34 },
  { kind: 'giant', hp: 14.0, speed: 37, xp: 10, r: 40 },
  { kind: 'demon', hp: 11.0, speed: 58, xp: 12, r: 36 },
];
let nextMonsterId = 1;
const COOP_GUEST_XP_SHARE = 0.1;
const COOP_GUEST_COIN_SHARE = 0.15;
/* moedas do convidado = 5% do total REAL do anfitrião (com bônus) */
function coopRewardCoins(room, p) {
  if (!p) return 0;
  if (p.slot === 0) return p.rewardCoins || 0;
  /* total do anfitrião guardado na sala: vale mesmo se ele sair antes */
  const host = room && room.players.find((x) => x.slot === 0);
  const hostTotal = room && room.hostRewardCoins != null
    ? room.hostRewardCoins : (host ? (host.rewardCoins || 0) : 0);
  return hostTotal * COOP_GUEST_COIN_SHARE;
}
function addHostCoins(room, amount) {
  room.hostRewardCoins = (room.hostRewardCoins || 0) + amount;
  const host = room.players.find((x) => x.slot === 0);
  if (host) host.rewardCoins = room.hostRewardCoins;
}
function coopXpShare(p) { return p && p.slot === 0 ? 1 : COOP_GUEST_XP_SHARE; }
function coopCoinShare(p) { return p && p.slot === 0 ? 1 : COOP_GUEST_COIN_SHARE; }
function levelForPhase(p) { return (Math.max(1, p) - 1) * 5 + 1; }
function xpForLevel(l) { return Math.max(50, Math.round(50 * Math.pow(Math.max(1, l), 1.45) / 5) * 5); }
function xpRewardMul(level) {
  const l = Math.max(1, level);
  if (l <= 50) return Math.pow(l, 0.9);
  return Math.pow(50, 0.9) * Math.pow(l / 50, 1.35);
}
function coopPlayerStats(p) { computeBuild(p); }

/* ===== ATRIBUTOS NO CO-OP: upou, escolhe na hora =====
   Quem sobe de nível na partida recebe a escolha de atributo (3 cartas
   no cliente), com o boneco DELE congelado/intocável enquanto escolhe;
   o parceiro continua jogando normalmente. A fila acumula se upar
   vários níveis de uma vez. Também entra na fila a dívida antiga:
   nível recorde alto sem os atributos correspondentes (convidado que
   upou carregado antes desta correção) — cartas devidas =
   (nível-1) - pontos já escolhidos, limitado à capacidade dos tiers
   já liberados naquele nível (mítico 300, lendário 1000, cósmico
   2000, transcendente 3000) e ao teto de 5 por atributo. */
const ATTR_TIER_UNLOCK = { apocalipse:300, imortal:300, titanio:300, ceifador:300,
  tempestade:300, supernova:300, luz:300, destino:300, sol:300, midas:300,
  juizo:1000, eternidade:1000, bigbang:2000, deusdash:2000, sombras:2000,
  tempoparado:3000, espadas:3000, divina:3000 };
function attrCapacity(level, attributes) {
  let cap = 0;
  for (const id of ATTRIBUTE_IDS) {
    if (level < (ATTR_TIER_UNLOCK[id] || 0)) continue;
    cap += Math.max(0, 5 - ((attributes || {})[id] || 0));
  }
  return cap;
}
function attrCardsOwed(level, attributes) {
  const total = ATTRIBUTE_IDS.reduce((sum, id) => sum + ((attributes || {})[id] || 0), 0);
  return Math.max(0, Math.min((Math.max(1, level) - 1) - total, attrCapacity(level, attributes)));
}
function initCoopCards(p) {
  p.liveLevel = p.level;
  p.cardsChosen = 0;
  p.cardQueue = attrCardsOwed(p.level, p.attributes);
  p.choosing = p.cardQueue > 0;
  if (p.choosing) { p.dragging = false; p.target = null; p.vx = 0; p.vy = 0; }
}
function updateCoopLevel(room, p) {
  /* nível vivo = nível de entrada + XP da sessão pela curva do história.
     Carta nova só ao SUPERAR o nível de entrada/recorde (anti-farm):
     cada nível acima dele rende uma escolha, enfileirada. */
  let level = p.level, xpLeft = Math.floor(p.rewardXp || 0), guard = 0;
  while (xpLeft >= xpForLevel(level) && guard++ < 20000) { xpLeft -= xpForLevel(level); level++; }
  if (level > (p.liveLevel || p.level)) {
    const gained = level - (p.liveLevel || p.level);
    p.liveLevel = level;
    p.cardQueue = Math.min((p.cardQueue || 0) + gained, attrCapacity(level, p.attributes));
    if (p.cardQueue > 0 && !p.dead) {
      p.choosing = true; p.dragging = false; p.target = null; p.vx = 0; p.vy = 0;
    }
  }
}
function chooseCoopAttribute(room, p, id) {
  if (room.kind !== 'coop' || !p.cardQueue || p.cardQueue <= 0) return null;
  if (!ATTRIBUTE_IDS.includes(id)) return null;
  if ((p.liveLevel || p.level) < (ATTR_TIER_UNLOCK[id] || 0)) return null; /* tier travado */
  if (((p.attributes || {})[id] || 0) >= 5) return null;
  const hpRatio = Math.max(0, Math.min(1, p.hp / Math.max(1, p.maxHp || MAX_HP)));
  p.attributes[id] = (p.attributes[id] || 0) + 1;
  p.cardQueue--;
  p.cardsChosen = (p.cardsChosen || 0) + 1;
  computeBuild(p); /* atributo vale NA HORA na ficha da partida */
  p.hp = Math.max(1, Math.round(p.maxHp * hpRatio));
  if (id === 'vida') p.hp = Math.min(p.maxHp, p.hp + 40);
  if (id === 'imortal') p.hp = Math.min(p.maxHp, p.hp + 200);
  if (id === 'eternidade') p.hp = Math.min(p.maxHp, p.hp + 600);
  p.choosing = p.cardQueue > 0 && !p.dead;
  return { id, level: p.attributes[id], cardQueue: p.cardQueue, attributes: p.attributes };
}

function spawnMonster(room, boss) {
  const phase = room.coopPhase;
  const type = boss ? { kind: 'boss', hp: 20, speed: 40, xp: 0, r: 46 }
    : MONSTER_TYPES[Math.floor(Math.random() * MONSTER_TYPES.length)];
  const edge = Math.floor(Math.random() * 4);
  const pos = edge === 0 ? { x: Math.random() * ARENA.w, y: 36 }
    : edge === 1 ? { x: Math.random() * ARENA.w, y: ARENA.h - 24 }
    : edge === 2 ? { x: 24, y: 80 + Math.random() * (ARENA.h - 140) }
    : { x: ARENA.w - 24, y: 80 + Math.random() * (ARENA.h - 140) };
  const baseHp = 80 + phase * 2.2;
  const m = {
    id: 'm' + (nextMonsterId++), kind: type.kind, boss: !!boss,
    x: pos.x, y: pos.y, vx: 0, vy: 0, r: type.r,
    hp: Math.round(baseHp * type.hp), speed: type.speed + Math.min(35, phase * 0.02),
    xpBase: type.xp, hitCd: 0, hurtTime: 0, wob: Math.random() * 10,
  };
  m.maxHp = m.hp;
  room.monsters.push(m);
  return m;
}
function publicMonster(m) {
  return { id: m.id, kind: m.kind, boss: m.boss, x: Math.round(m.x), y: Math.round(m.y),
    hp: Math.max(0, Math.round(m.hp)), maxHp: m.maxHp, r: m.r, hurt: m.hurtTime > 0 };
}
function startCoop(room) {
  room.phase = 'playing';
  room.monsters = [];
  room.kills = 0;
  room.spawnT = 0;
  room.hostRewardCoins = 0;
  room.startedAt = Date.now();
  room.players.forEach((p, i) => {
    coopPlayerStats(p);
    p.hp = p.maxHp; p.dead = false; p.respawnT = 0;
    p.x = ARENA.w / 2 + (i === 0 ? -70 : 70); p.y = ARENA.h - 170;
    p.vx = 0; p.vy = 0; p.charge = 0; p.rewardXp = 0; p.rewardCoins = 0; p.rewardKills = 0;
    p.dragging = false; p.target = null;
    initCoopCards(p);
  });
  const target = coopMonsterTarget(room);
  for (let i = 0; i < target; i++) spawnMonster(room, false);
}
function coopMonsterTarget(room) { return 16 + Math.min(18, Math.floor(room.coopPhase / 50)); } /* horda viva igual ao história */
function killMonster(room, m, killer) {
  room.monsters = room.monsters.filter((x) => x !== m);
  room.kills++;
  const hostLevel = levelForPhase(room.coopPhase);
  const xp = m.boss
    ? Math.round(xpForLevel(hostLevel) * 0.25)
    : Math.max(1, Math.round(m.xpBase * xpRewardMul(hostLevel) * 0.35));
  /* moeda ~20% mais difícil, igual ao história: começo intacto
     (fase <=5), redução entrando aos poucos até -20% na fase 50+ */
  const coinMul = room.coopPhase <= 5 ? 1
    : room.coopPhase >= 50 ? 0.8
    : 1 - 0.2 * ((room.coopPhase - 5) / 45);
  const coins = Math.max(1, Math.round((m.boss
    ? 50 + room.coopPhase * 2
    : 2 + room.coopPhase * 0.05 + Math.random() * 4) * coinMul));
  /* Anfitrião: 100% do XP e das moedas, com os bônus dele.
     Convidado: 10% do XP e 15% das moedas REAIS do anfitrião
     (derivadas do total dele em coopRewardCoins, com bônus). */
  const host = room.players.find((x) => x.slot === 0);
  const ha = (host && host.attributes) || {};
  const hostCoins = Math.round(coins * (1 + 0.25 * (ha.fortuna || 0) + 1.5 * (ha.midas || 0)));
  if (host) addHostCoins(room, hostCoins);
  for (const p of room.players) {
    const pa = p.attributes || {};
    p.rewardXp = (p.rewardXp || 0) + (p.slot === 0
      ? Math.round(xp * (1 + 0.6 * (pa.midas || 0)))
      : xp * COOP_GUEST_XP_SHARE);
    if (p === killer) p.rewardKills = (p.rewardKills || 0) + 1;
    updateCoopLevel(room, p); /* upou: carta de atributo pra ele, sem travar o parceiro */
    p.charge = Math.min(100, p.charge + 7);
  }
  onKillRewards(room, killer, m);
  broadcast(room, { t: 'coop_kill', monster: m.kind, boss: m.boss, killer: killer ? killer.id : null,
    x: Math.round(m.x), y: Math.round(m.y), xp, guestXp: xp * COOP_GUEST_XP_SHARE, coins: hostCoins, baseCoins: coins, guestCoins: hostCoins * COOP_GUEST_COIN_SHARE, kills: room.kills });
  if (room.kills % 25 === 0) {
    spawnMonster(room, true);
    broadcast(room, { t: 'coop_boss', phase: room.coopPhase });
  }
}
function damageMonster(room, m, damage, attacker, kind, isProc) {
  if (m.hp <= 0) return;
  let dmg = damage, crit = false;
  if (!isProc && attacker && attacker.critChance > 0 && Math.random() < attacker.critChance) {
    crit = true; dmg *= attacker.critMul || 2;
    if (attacker.charId === 'samurai') areaProc(room, attacker, m, 150, Math.round(dmg * 0.5), '⚔ CRÍTICO EM ÁREA');
  }
  if (attacker && attacker.charId === 'wolverine')
    dmg *= 1 + 0.8 * (1 - Math.max(0, attacker.hp) / Math.max(1, attacker.maxHp || MAX_HP));
  if (attacker && attacker.divineT > 0) dmg *= 2 + 0.6 * ((attacker.attributes || {}).divina || 0);
  dmg = Math.max(kind === 'burn' ? 0 : 1, Math.round(dmg));
  m.hp -= dmg;
  m.hurtTime = 0.22;
  broadcast(room, { t: 'hit', attacker: attacker.id, defender: m.id, damage: dmg, kind, crit,
    x: Math.round(m.x), y: Math.round(m.y) });
  if (!isProc && attacker) onHitProcs(room, attacker, m, dmg);
  if (m.hp <= 0) killMonster(room, m, attacker);
}
function tickCoop(room, dt) {
  if (room.phase !== 'playing') return;
  room.spawnT -= dt;
  const regular = room.monsters.filter((m) => !m.boss).length;
  if (regular < coopMonsterTarget(room) && room.spawnT <= 0) {
    const missing = coopMonsterTarget(room) - regular;
    for (let i = 0; i < Math.min(3, missing); i++) spawnMonster(room, false);
    room.spawnT = 0.3;
  }
  for (const p of room.players) {
    p.hitCd = Math.max(0, p.hitCd - dt);
    p.hurtTime = Math.max(0, p.hurtTime - dt);
    p.dashTime = Math.max(0, p.dashTime - dt);
    if (p.dead) {
      p.respawnT -= dt;
      if (p.respawnT <= 0 && room.players.some((x) => !x.dead)) {
        p.dead = false; p.hp = Math.round(p.maxHp * 0.6);
        p.x = ARENA.w / 2; p.y = ARENA.h - 150;
        broadcast(room, { t: 'coop_respawn', id: p.id });
      }
      continue;
    }
    if (p.choosing) { p.vx = 0; p.vy = 0; p.dragging = false; continue; } /* escolhendo atributo: só ele congela */
    p.charge = Math.min(100, p.charge + dt * 2.2 * (p.chargeMul || 1));
    if (p.frozenT > 0) { /* congelado */ }
    else if (p.dragging && p.target) {
      const dx = p.target.x - p.x, dy = p.target.y - p.y;
      const d = Math.hypot(dx, dy);
      if (d > 4) {
        const step = Math.min(d, (p.moveSpeed || DRAG_SPEED) * dt);
        p.x += (dx / d) * step; p.y += (dy / d) * step;
        if (Math.abs(dx) > 2) p.facing = dx > 0 ? 1 : -1;
      }
    }
    p.x += p.vx * dt; p.y += p.vy * dt;
    p.vx *= Math.pow(0.0015, dt); p.vy *= Math.pow(0.0015, dt);
    p.x = Math.max(PLAYER_R, Math.min(ARENA.w - PLAYER_R, p.x));
    p.y = Math.max(PLAYER_R + 30, Math.min(ARENA.h - PLAYER_R, p.y));
    /* corte do dash acerta todos os monstros no alcance (com cooldown) */
    const dashing = (p.dragging || p.dashTime > 0) && p.frozenT <= 0;
    if (dashing && p.hitCd <= 0) {
      const inRange = room.monsters.filter((m) => Math.hypot(m.x - p.x, m.y - p.y) < (p.hitRange || HIT_RANGE) + m.r * 0.5);
      if (inRange.length) {
        p.hitCd = 0.38;
        for (const m of inRange.slice()) damageMonster(room, m, Math.round((p.cutDamage || HIT_DAMAGE) * (1 + Math.min(0.8, (p.warStacks || 0) * 0.08))), p, 'cut');
      }
    }
  }
  const alive = room.players.filter((p) => !p.dead && !p.choosing); /* monstro não mira em quem está escolhendo */
  for (const m of room.monsters) {
    m.hitCd = Math.max(0, m.hitCd - dt);
    m.hurtTime = Math.max(0, m.hurtTime - dt);
    m.wob += dt * 3;
    if (!alive.length) break;
    let target = alive[0], best = Infinity;
    for (const p of alive) {
      const d = Math.hypot(p.x - m.x, p.y - m.y);
      if (d < best) { best = d; target = p; }
    }
    const dx = target.x - m.x, dy = target.y - m.y, d = Math.hypot(dx, dy) || 1;
    const zig = m.kind === 'spider' ? Math.sin(m.wob * 2.4) * 0.55 : 0;
    const slowMul = (m.frozenT > 0 ? 0 : 1) *
      room.players.reduce((mul, pl) => mul * Math.pow(0.93, (pl.attributes || {}).gelo || 0) *
        (pl.charId === 'shogun' && Math.hypot(pl.x - m.x, pl.y - m.y) < 190 ? 0.82 : 1), 1);
    m.x += ((dx / d) - (dy / d) * zig) * m.speed * slowMul * dt;
    m.y += ((dy / d) + (dx / d) * zig) * m.speed * slowMul * dt;
    m.x = Math.max(m.r, Math.min(ARENA.w - m.r, m.x));
    m.y = Math.max(m.r + 30, Math.min(ARENA.h - m.r, m.y));
    if (best < m.r + PLAYER_R * 0.8 && m.hitCd <= 0 && m.frozenT <= 0 && !target.dead) {
      m.hitCd = 0.85;
      const dmg = Math.round(Math.min(24, 6 + room.coopPhase * 0.02) * (m.boss ? 2.2 : 1) *
        Math.max(1, (target.maxHp || 100) / 220));
      /* passa pela defesa/passivas da ficha completa */
      applyHit(room, { id: m.id, x: m.x, y: m.y, charge: 0 }, target, dmg, 'monster');
      if (target.charId === 'cyborg' && target.hp > 0)
        areaProc(room, target, m, 150, Math.round((target.cutDamage || HIT_DAMAGE) * 0.35), '⚡ PULSO ELÉTRICO');
    }
  }
}
function coopRewards(room, p) {
  return { xp: Math.floor(p.rewardXp || 0), coins: Math.floor(coopRewardCoins(room, p)), kills: p.rewardKills || 0,
    xpShare: coopXpShare(p), guestXpShare: COOP_GUEST_XP_SHARE,
    coinShare: coopCoinShare(p), guestCoinShare: COOP_GUEST_COIN_SHARE,
    cardQueue: p.cardQueue || 0, cardsChosen: p.cardsChosen || 0 };
}
/* resumo final pros DOIS lados: quanto o anfitrião ganhou e quanto o
   convidado ganhou (XP e moedas). Se um sair primeiro, o ganho dele
   fica guardado na sala pra quem encerrar depois ainda ver os dois. */
function coopSummary(room) {
  const prev = room.lastCoopSummary || {};
  const make = (p) => p ? { nick: p.nick, xp: Math.floor(p.rewardXp || 0),
    coins: Math.floor(coopRewardCoins(room, p)), kills: p.rewardKills || 0 } : null;
  const summary = {
    host: make(room.players.find((x) => x.slot === 0)) || prev.host || null,
    guest: make(room.players.find((x) => x.slot === 1)) || prev.guest || null,
  };
  room.lastCoopSummary = summary;
  return summary;
}
function endCoop(room, reason) {
  if (room.phase === 'ended') return;
  room.phase = 'ended';
  room.players.forEach((p, i) => {
    const c = room.conns[i];
    if (c) c.send({ t: 'coop_end', reason, code: room.code, coopPhase: room.coopPhase,
      sessionId: room.sessionId, rewards: coopRewards(room, p), summary: coopSummary(room), totalKills: room.kills });
  });
  broadcast(room, stateMsg(room));
}

setInterval(() => {
  const dt = TICK_MS / 1000;
  for (const room of rooms.values()) {
    if (room.phase === 'playing') tickBuildEffects(room, dt);
    if (room.kind === 'coop') tickCoop(room, dt); else tickRoom(room, dt);
    if (room.players.length) broadcast(room, stateMsg(room));
  }
}, TICK_MS);
setInterval(() => {
  for (const [code, room] of rooms) {
    room.conns.forEach((c) => c && c.ping());
    if (!room.conns.some((c) => c && c.alive)) rooms.delete(code);
  }
}, 25000);

let nextId = 1;
function handleConnection(conn) {
  const me = { id: 'p' + (nextId++), room: null, player: null };
  conn.onmessage = (text) => {
    let msg;
    try { msg = JSON.parse(text); } catch (_) { return; }
    if (!msg || typeof msg.t !== 'string') return;

    if (msg.t === 'create' && !me.room) {
      const kind = msg.mode === 'coop' ? 'coop' : 'vs';
      const code = makeCode(kind);
      const loadout = cleanLoadout(msg);
      const player = computeBuild(newPlayer(me.id, cleanVsNick(msg.nick), 0, loadout)); player.hp = player.maxHp;
      const chosenScenario = Math.floor(Number(msg.scenario));
      const room = { code, kind, players: [player], conns: [conn, null], phase: 'waiting', winner: null,
        coopPhase: loadout.phase, monsters: [], kills: 0, spawnT: 0,
        /* VS: cenário dos 32 do modo história, escolhido pelo anfitrião
           ou sorteado; co-op: o cenário da fase do anfitrião */
        scenario: kind === 'coop' ? (loadout.phase - 1) % 32
          : (Number.isFinite(chosenScenario) && chosenScenario >= 0 && chosenScenario < 32
            ? chosenScenario : Math.floor(Math.random() * 32)),
        sessionId: code + '-' + crypto.randomBytes(6).toString('hex') };
      rooms.set(code, room);
      me.room = room; me.player = player;
      conn.send({ t: 'joined', code, kind, coopPhase: room.coopPhase, scenario: room.scenario, you: me.id, slot: 0 });
      if (kind === 'coop') { startCoop(room); conn.send({ t: 'start', code, kind, coopPhase: room.coopPhase }); }
      conn.send(stateMsg(room));
      return;
    }
    if (msg.t === 'join' && !me.room) {
      const code = String(msg.code || '').trim().toUpperCase();
      const room = rooms.get(code);
      if (!room) return conn.send({ t: 'error', message: 'Sala não encontrada. Confira o código.' });
      if (room.players.length >= 2) return conn.send({ t: 'error', message: 'Sala cheia (2 jogadores).' });
      const player = computeBuild(newPlayer(me.id, cleanVsNick(msg.nick), 1, cleanLoadout(msg))); player.hp = player.maxHp;
      room.players.push(player);
      room.conns[1] = conn;
      me.room = room; me.player = player;
      conn.send({ t: 'joined', code, kind: room.kind, coopPhase: room.coopPhase, scenario: room.scenario, you: me.id, slot: 1 });
      if (room.kind === 'coop') {
        /* convidado entra na fase do anfitrião, sem zerar o que já rolou */
        coopPlayerStats(player);
        player.hp = player.maxHp; player.dead = false;
        player.x = ARENA.w / 2 + 70; player.y = ARENA.h - 170;
        player.rewardXp = 0; player.rewardCoins = 0; player.rewardKills = 0;
        initCoopCards(player);
        if (room.phase !== 'playing') startCoop(room);
        broadcast(room, { t: 'start', code, kind: 'coop', coopPhase: room.coopPhase, scenario: room.scenario });
        broadcast(room, { t: 'coop_joined', nick: player.nick, charId: player.charId });
      } else {
        resetRound(room);
        broadcast(room, { t: 'start', code, kind: 'vs', scenario: room.scenario });
      }
      broadcast(room, stateMsg(room));
      return;
    }

    const room = me.room, p = me.player;
    if (!room || !p) return;
    const foe = room.players.find((x) => x !== p);

    if (msg.t === 'chooseAttr' && room.kind === 'coop' && room.phase === 'playing') {
      const chosen = chooseCoopAttribute(room, p, String(msg.id || ''));
      if (chosen) {
        conn.send({ t: 'attrChosen', id: chosen.id, level: chosen.level, cardQueue: chosen.cardQueue, attributes: chosen.attributes });
        broadcast(room, { t: 'proc', id: p.id, label: '✦ ATRIBUTO NOVO!', x: Math.round(p.x), y: Math.round(p.y) });
        broadcast(room, stateMsg(room));
      }
    } else if (msg.t === 'move' && room.phase === 'playing' && !p.dead && !p.choosing) {
      const x = Number(msg.x), y = Number(msg.y);
      if (Number.isFinite(x) && Number.isFinite(y)) {
        p.target = { x: Math.max(0, Math.min(ARENA.w, x)), y: Math.max(0, Math.min(ARENA.h, y)) };
        p.dragging = !!msg.down;
      }
    } else if (msg.t === 'up') {
      p.dragging = false; p.target = null;
    } else if (msg.t === 'leave') {
      if (room.kind === 'coop') {
        conn.send({ t: 'coop_end', reason: 'leave', code: room.code, coopPhase: room.coopPhase,
          sessionId: room.sessionId, rewards: coopRewards(room, p), summary: coopSummary(room), totalKills: room.kills });
      }
      const idx = room.conns.indexOf(conn);
      if (idx >= 0) room.conns[idx] = null;
      room.players = room.players.filter((x) => x !== p);
      broadcast(room, { t: 'opponent_left' });
      me.room = null; me.player = null;
      if (!room.players.length) rooms.delete(room.code);
      else broadcast(room, stateMsg(room));
    } else if (msg.t === 'tap' && room.phase === 'playing' && room.kind === 'coop' && !p.choosing) {
      let target = null, best = Infinity;
      for (const m of room.monsters) {
        const d = Math.hypot(m.x - p.x, m.y - p.y);
        if (d < best) { best = d; target = m; }
      }
      if (target && !p.dead) {
        const dx = target.x - p.x, dy = target.y - p.y;
        const d = Math.hypot(dx, dy) || 1;
        p.vx = (dx / d) * LEAP_SPEED; p.vy = (dy / d) * LEAP_SPEED;
        p.facing = dx >= 0 ? 1 : -1;
        p.dashTime = 0.32;
        broadcast(room, { t: 'leap', id: p.id });
        if (p.charId === 'ninja') areaProc(room, p, target, 130, Math.round(p.cutDamage * 0.8), '🥷 CLONE EXPLOSIVO');
        if (p.charId === 'thor') procDamage(room, p, target, Math.round(p.cutDamage * 0.9), '⚡ FILHO DE ODIN');
        if (p.charId === 'tita' || (p.attributes || {}).sismico > 0)
          areaProc(room, p, target, 150, Math.round(p.cutDamage * (0.6 + 0.25 * ((p.attributes || {}).sismico || 0))), '🌋 TERREMOTO');
      }
    } else if (msg.t === 'tap' && room.phase === 'playing' && foe) {
      const dx = foe.x - p.x, dy = foe.y - p.y;
      const d = Math.hypot(dx, dy) || 1;
      p.vx = (dx / d) * LEAP_SPEED; p.vy = (dy / d) * LEAP_SPEED;
      p.facing = dx >= 0 ? 1 : -1;
      p.dashTime = 0.32;
      broadcast(room, { t: 'leap', id: p.id });
      if (p.charId === 'ninja') procDamage(room, p, foe, Math.round(p.cutDamage * 0.8 / 3), '🥷 CLONE EXPLOSIVO');
      if (p.charId === 'thor') procDamage(room, p, foe, Math.round(p.cutDamage * 0.9 / 3), '⚡ FILHO DE ODIN');
      if (p.charId === 'tita' || (p.attributes || {}).sismico > 0)
        procDamage(room, p, foe, Math.round(p.cutDamage * (0.6 + 0.25 * ((p.attributes || {}).sismico || 0)) / 3), '🌋 TERREMOTO');
    } else if (msg.t === 'special' && room.phase === 'playing' && room.kind === 'coop' && !p.choosing) {
      if (p.charge >= 100 && !p.dead) {
        p.charge = 0;
        broadcast(room, { t: 'special', id: p.id, x: Math.round(p.x), y: Math.round(p.y) });
        for (const m of room.monsters.slice()) {
          const dist = Math.hypot(m.x - p.x, m.y - p.y);
          if (dist < SPECIAL_RANGE + m.r)
            damageMonster(room, m, Math.round((p.cutDamage || HIT_DAMAGE) * (p.specialMul || 1) * (m.boss ? 2.5 : 6)), p, 'special');
        }
      }
    } else if (msg.t === 'special' && room.phase === 'playing' && foe) {
      if (p.charge >= 100) {
        p.charge = 0;
        const dist = Math.hypot(foe.x - p.x, foe.y - p.y);
        broadcast(room, { t: 'special', id: p.id, x: Math.round(p.x), y: Math.round(p.y) });
        if (dist < SPECIAL_RANGE + (p.hitRange || HIT_RANGE) * 0.4) applyHit(room, p, foe, Math.round((p.cutDamage || HIT_DAMAGE) * (p.specialMul || 1) * 0.9 / 3), 'special');
      }
    } else if (msg.t === 'chat') {
      /* chat da sala (VS e co-op): texto curto, anti-spam, só pra sala */
      const now = Date.now();
      if (now - (p.lastChatAt || 0) < 700) return;
      const text = String(msg.text || '').replace(/[\u0000-\u001f\u007f]/g, ' ')
        .replace(/\s+/g, ' ').trim().slice(0, 140);
      if (!text) return;
      p.lastChatAt = now;
      broadcast(room, { t: 'chat', id: p.id, nick: p.nick, text, quick: !!msg.quick });
    } else if (msg.t === 'rematch' && room.phase === 'ended') {
      p.rematch = true;
      broadcast(room, stateMsg(room));
      if (room.players.length === 2 && room.players.every((x) => x.rematch)) {
        resetRound(room);
        broadcast(room, { t: 'start', code: room.code, kind: room.kind, scenario: room.scenario });
        broadcast(room, stateMsg(room));
      }
    }
  };
  conn.onclose = () => {
    const room = me.room;
    if (!room) return;
    if (me.player) me.player.connected = false;
    const idx = room.conns.indexOf(conn);
    if (idx >= 0) room.conns[idx] = null;
    broadcast(room, { t: 'opponent_left' });
    if (room.kind === 'coop') {
      room.players = room.players.filter((x) => x !== me.player);
      if (!room.players.length) rooms.delete(room.code);
      else broadcast(room, stateMsg(room));
    } else if (room.phase === 'playing' && room.players.length === 2) {
      const other = room.players.find((x) => x !== me.player);
      endRound(room, other);
    }
  };
}

server.listen(PORT, () => {
  console.log('BLADE DASH LEGENDS (jogo + ranking global + PvP + co-op) rodando em http://localhost:' + PORT);
});
