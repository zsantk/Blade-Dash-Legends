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
 *                semana; top 5 + lista completa; nº 1 ganha 100.000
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
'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' +
'N0zkiFLqPHoys2NTWepSdEejusEvDUORaXsDCsYRDYbVEQwT184bDLA1T9oK3PxG1e0UlVDfgbQs9JH+1FObWWqoXGd1K4mFF5lq' +
'4TMr14PMBhoCH6lmZk3jAT2m4/d3hJ2Ttz1GFCBDF7SonbYY6Op+O91kJbfFmO3YAZVyhxV5+9qEmS7fFj+cK5gG2w6P5A6PnI+c' +
'CH/YEc5D6RUxmoa4yyOCKRq7zmYHvEnc1D77vioX0MIHJhR9rVuC5oV2aLIivw+giBsMJfDJdEuPEeE7qF+G+svLuiSLyaS6nQLQ' +
'9L7qBs3rmNp47gZeaKQf0iH7JQw0oUCH+MM2t0dMYHcSeaZfOIQCHUx9/VvE/hW3aWyC9gdNaiEezSjcMxRJj+DpY+ZHOv42KAAY' +
'/vj2nINJEkyX18oOKG/f2oCp+aG3raCmAk0zMaKTOlg5fxngcA4lyf14tZvqAX/KAXm1+0S5IDuXDLIDNd3kUKLpN0lIqv9OTHM6' +
'CkKCEaAbv8+k92TVzWWPKwx+MnE6az1FJ0xavxHZZkZ+vIqhae99jMW3X42t2WsDZbANlMW2dSpbRtugy2obtMy2QafddghB6nC+' +
'r42jcOi4dtL22U3J9azufwanz6J489VmlMoUCiK7557dIpGjaJXd5yXn1qPWcKHl802wYVdt66rfy0hhGAySNj3mdzKNzaBf/NuC' +
'9gmUvuah1Aqm0uKeSot7mjUz7fbrNIheUCQ+0QyQnzOL0VUcj7qCTnVTIrHAObda0W9CVU6+9y+oNd+a8U5Kpl+X7PY7ClX6mmX5' +
'SXi73rtOVYcsbVjKXeeW7d/A31m+dR22P+4YeGCzHLxHXu/Yurh1nUOx5q7DssMnNcgz7JMP0t3YSWGBf3Gy9dK5yrP8R+CoEO0e' +
'MHP8VcDiQD4J4JG39pMwhNAmQAHHQp6fhusr1wFMhaXgzOYAC0Yxp1jL4zEGRAHa2IaerMLN5sp5W+/bD6rbsVPd4niAbC+dq+q2' +
'KKHpPc+XToR6iT0NzQixWhKG1EJrEHbQJ2AtgDlxXr1ycvDcoshzfFYXg4Q7eXE70kJXkDl45Wzu/sto7HwEO5dqBnUR2NjgvCvW' +
'qaj4SF8auPF8Wh/hb4qLJH7rS+I6J61n81AjArvWC9vz04nXx707VAf2S12IZEdg6dTYIJRaFdjuixXbf0Jz5XxS3/7FYSVSGu0e' +
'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' +
'AA=='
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
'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' +
'1ds/Xue7++JWe3nz+rZpg8P/n7y325HcuNYF7/UUPBDsqswMshnB4F+VUg3Jlo99sLdlSJqtGTQaA2Yms4pW/pnMqsy0JWCAuZ6r' +
'mRfwzMWBB9hX+1yd236TeZLBWhEkI8jgT2a352aMvVuVZDAYDAZXrJ9vfWtZD6TY7U/li/nm3/7w1Q8f/le4/Kuv//C9NiGB53qr' +
'6lmyel6FgaYskd9+a/3mq+9/+OZfvrW+//Zfv/7uD+o4lm5Sd7NIjqZ19od//dM3333122+/s/7t2z/8tr6YcdevL4blb3wn33/z' +
'3Ve/+8O/Wr/56sP/BmP55l+++f6HP3z1L+oi8QLXr1fqU7qpelqnyfEZXk3LgwcyDTIfNeddnj7N1U/tXeqA+PljsgVYTf3Y6sI2' +
'fF+lLV/MU1Ftbvo9aXr61muWBt7d42ddENrUOZO05N7GknXFNHUgWkyKyltQnJLLvLVXMafarWIZ7sbaNIfEyj/8A0oM73erF8GI' +
'LMtkVcKz8uwt+6iFOGzdnohgLltuuzx9cmCuYOwdfjcG1cdcBWiiBaMMjrfPrEYhLiaPtQGrUGscUFdeMIP5kRxIxpaRaAGtmWzt' +
'dTenHFtSGHp3IyCvC4g2xk4cwAjrwfcHS5kbVGogRIT96I2671TvurDAnVvmSmbre3hjsJyRXxe/oJ9/Vo/Bt60fAaGhwjA3yaG9' +
'ED2HlQsxrFgtoHDvILtfvRjaQ1OdR1BC0Zfr6MGQWtcc8tsKARy7CF5SHR0MsNgECHBirTaW6R0ZLfM21GgQZLKaQsZPb71DYAF0' +
'AVdowyyTYjUNoLiPiz+HLoxgZWNLKP8DJO5MpK71XuZBdUoXmsOC5wOtIWmJMmgdE5sN4l/Mvrb2e9bcbYbMntglFOBnLnECv6c+' +
'opI0CkbPGuy6tc7i0pk3qr+qe8pn62waTuCV2ets6jWammbn3sOLogkIBPkmQpise9+FE7zqjTd6a85STYPyi8L/aFCwWzvd7/L9' +
'7njNVvep9raysu636/X8byJGGQYEY5B+JMG21OUSZxszibANAlJF8iJeYmc5R9RsyCu8LGcEo6nYBYZLIyZxsZRGRAabIyZwwQDU' +
'w0BxzBS0bOR+5Cb8fJnb8hkBuGDTYGaQhHwylSXSIFIH9scba5lngCw4ptsPf8fIg8CiJlVN4ftEWC9Y0SjbvdTAg2YgQhs2I8/C' +
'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' +
'XQ+mCAA='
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
  /* Prêmio de verdade (Leo, 19/12): o vencedor tem até ~5 semanas pra
     resgatar — se ele não abrir o jogo na semana seguinte, o prêmio
     NÃO some. Procura a semana passada mais recente com vencedor
     ainda sem resgate; se todas já resgataram, mostra a anterior. */
  const cur = weekKey(Date.now());
  const prev = weekKey(Date.now() - 7 * 24 * 60 * 60 * 1000);
  if (prev === cur) return null;
  let fallback = null;
  for (let w = 1; w <= 5; w++) {
    const week = weekKey(Date.now() - w * 7 * 24 * 60 * 60 * 1000);
    const top = sortedRanking('score', weekPlayers(week))[0];
    if (!top) continue;
    const info = { week, winner: { nick: top.nick, score: top.score,
      prizeCoins: 100000, prizeClaimed: !!top.prizeClaimedAt } };
    if (!fallback) fallback = info;
    if (!top.prizeClaimedAt) return info;
  }
  return fallback || { week: prev, winner: null };
}

/* tokens de partida: emitidos no início, valem uma vez, expiram em 4h */
const runTokens = new Map(); // token -> instante de emissão (ms)
setInterval(() => {
  const limit = Date.now() - 4 * 60 * 60 * 1000;
  for (const [t, at] of runTokens) if (at < limit) runTokens.delete(t);
}, 10 * 60 * 1000).unref();

/* jogadores online: heartbeat leve do cliente a cada ~20s; sessão
   conta como online por 50s sem sinal. Só memória, nada guardado.
   O cliente manda o apelido junto (pedido do Leo, 19/12): quem está
   online agora ganha a bolinha verde 🟢 antes do nome no ranking. */
const onlineSessions = new Map(); // id da sessão -> { at, nick }
function pruneOnline() {
  const limit = Date.now() - 50000;
  for (const [id, s] of onlineSessions) if (!s || s.at < limit) onlineSessions.delete(id);
}
function onlineCount() {
  pruneOnline();
  return onlineSessions.size;
}
function onlineNickSet() {
  pruneOnline();
  const set = new Set();
  for (const s of onlineSessions.values())
    if (s.nick) set.add(s.nick.trim().toLowerCase());
  return set;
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
  /* guarda a semana atual + 5 anteriores (janela de resgate do
     prêmio semanal); o resto sai */
  const keepWeeks = [0, 1, 2, 3, 4, 5].map((w) =>
    weekKey(Date.now() - w * 7 * 24 * 60 * 60 * 1000));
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
    const onlineNicks = onlineNickSet();
    return sendJson(res, 200, {
      ok: true, week, prizeCoins: 100000, online: onlineCount(),
      onlineNicks: [...onlineNicks], lastWeek: lastWeekInfo(),
      entries: sortedRanking(url.searchParams.get('metric'), weekPlayers(week)).slice(0, limit)
        .map(({ nick, score, kills, level, phase, duration, ts, matches, charId, swordId }) =>
          ({ nick, score, kills, level, phase, duration, ts, matches,
             online: onlineNicks.has(nick.trim().toLowerCase()),
             charId: charId || null, swordId: swordId || null })),
    });
  }
  if (pathname === '/api/ranking/prize' && req.method === 'POST') {
    /* Prêmio do nº 1 da semana passada: 100.000 moedas, uma vez só.
       O aparelho do vencedor prova com o runId da partida vencedora
       (guardado nele ao enviar o recorde); o servidor confere se é
       mesmo o topo daquela semana e marca prizeClaimedAt — repetir
       não paga de novo. Ranking + prizeClaimedAt vivem no Upstash
       (persistRanking), então republicar/reiniciar não apaga o
       prêmio nem permite resgatar duas vezes. Janela: ~5 semanas. */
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
      return sendJson(res, 200, { ok: true, coins: 100000, week });
    });
  }
  if (pathname === '/api/online' && req.method === 'POST') {
    return readBody(req, res, (body) => {
      let data; try { data = JSON.parse(body); } catch (_) { data = {}; }
      const id = String(data.id || '');
      const nick = cleanNick(data.nick);
      if (/^[A-Za-z0-9-]{8,64}$/.test(id))
        onlineSessions.set(id, { at: Date.now(), nick: nick.length >= 3 ? nick : '' });
      return sendJson(res, 200, { ok: true, online: onlineCount(), onlineNicks: [...onlineNickSet()] });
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
