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
'3kA7+jrNTvGoxFFXalQp435Vi62WAFbJPv4hfRj7QogYU+AwYKzL2Nq/85ZyOPVn0w7wC4yGI2lPYOcun3Utf+ZYbDTGRg8JZMGW' +
'PPFtQmPofVuTJ6GBdSktdd/+8Pbzf/nmh29fvUVj3R/evH37+m3NNIejuUqNLAWNGyR2YcMr7XNGtPv8N/SDc7udUIANwNF8xQm3' +
'02gGlApAcpwDfeE2Aoc5IBlOn/8FQltzYPNJOPvxQRjlAB0BpjeoYx2BR6sytCGld462nwid8DHWXLJMEtC6k+j0+Z8LC+EiyhZI' +
'mYJm/c9/3dxHxEj2xziLVmlmfEyTFVaObEOHeJOlllUa0qBn/tOPr7959d23r9CMdvPj62+NP7364adXb79/Zfzw+s0PN7Nfl9Ex' +
'nvEAWo/dEPjI2U2WHDY3BL+uNAIVFXzzw5vv3xh/fGX86bs3P75++9OrqhJ75ayYW1QSHU67OCur2cXRWlTz3Zs/vDFeffenV8bb' +
'V//un36UanAjajt2UQOSVBTPH8EyISr45ttvXv3wE1hrjT++fvv6x5/eyFUw1w6LKvL7Q1lDHh1WRQVvvnv9vfHH18bXP3779qdX' +
'3xlv/+nPP77+XqoG8rC7ZYfk2yhbVRXhX7ymP77+/vN//eHbN9CWf/9P3339+T9LlTgrO6rast5F++p74v0iFkazm+9fffPG+Po/' +
'/uH1j82GQB0sLurYpru0rEIY/XBkXn37wz++qkb3j2+Mb15/96ZtgJNl1ZD8kD4UA/P633/76qfP/xkef/WHb98qHeI7trMqvyWp' +
'+pUraNIU+eMb4+tXb396/d0b4+2b7//w47dyO5Z2VFWziE66efbt939+/eOrP7750fj3b779Y/Uwc22vehimv3ZM3r7+8dWfvv3e' +
'+PrV5/8CbXn93eu3P3376jt5kji+7VUzdRPvyprWcXTawtAoFrzC81+mFQELXbo2NtE+/j5dIVrv/rCK18khXt0AbrK4w6XBfHsD' +
'krNiEYQ9EsJAFWNgFm/m8tJ9F1uwnf0Q7QEaVHWjvFA067WwDeTzmKfeG78ldcvhes1i37m5+6oNTxxbZxIXROSYvy8fxxZ4n0le' +
'Wh/yh+gyb5x9zCpPv6lwn2OinmNkZJ//BvmW08PqntNDi5xh5WZcWgqXm3kWbyz45sLEpMPBLLvomFyQGJzScdqwFxYvgI9sMfgx' +
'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' +
'2Kf6HUSJo8BLiYI3m3iq4CeOaA62AHlfmK6nzKeEcl+Z213wmiNOozpkdKL4YZISvEKMlIf/O0j9aQQlRiiYoJeJ4hJx5Dtkym4q' +
'EZYImMxgEglP7geDo+Ovvzk9O/rZ4bkNkBLvAjL0gr5qGsb/+LWq0dNm3zQMTbntW+iihOrqGaTt9kA5T0pkdeREVgcTmd0sUW/U' +
'JYaRTwT7HPaFqjG30GhKDSmNLOUOMUjLzac0c8WZtDjLkOvYcdrdfKJOrmEd2rCepohEHc8ipYblElk0kdmTG2YRo/cHa5hR7H0s' +
'sJ2lGvZ6XWOofvjsag/H8XbiecFZlNoQEZ7PZ34YCrdWLPAgJrfCs7mgIWnkkrvzNM4YGoqCfCC8bTKWxAWO6tk8CL4Gq6d6Q22q' +
'DeaYCT+9jEJQTW2YdX1G3HNQIapZmmqo5ag071I8WL/ZtPxycHTxzctzu7vVNeB/NDyiIC8zL6bOjz2c+0mfr0aNKmpY7dyZwoWL' +
'+C+Jn75MMrVJDDwmSTpIhQ2pkfnpGKW2FKORq1IT6s9cgWX9A2meGJnmG7xruXT1Pm1A7AUPvxv7cJe7ANkT1hm8WBOFBA+/mSpA' +
'JroTaMOHQisGN8QP0Egsgy3JNe8xXIt9qGh7nmmd+iH3NeT5QS2XxXbXAOU8tldMURrVNUQnYapREEUxftvuGvWG+gK8BsPrj7vG' +
'Y9N4qhrsooiF1Rvqy6NXMocLH0C4j6FShTMZXjZWObkez4Drr7FXpjYz8gMwhRC7z23WT7dlISHwMZfG1fv3NLOSq/lMhePdJv6i' +
'sRuHaZjdaaeLdH102LwyLf9hGqIddrpIi+q8aWLL3cP9UZfvi2OPABpPccqsSIH5qtqjYhLgLB89ShNevVKWlE9a5BVlVbHhHhyd' +
'n568evirN4fHj1RZ/yJNliQVhBP47TSp1q1Y5jwacl9TI+rN+fjiUEFnzoUFUjEJcnpB2TywV+pV0WOmMCh0VsdmEgjWx8O0rgzT' +
'jzmi0mROXRk6JSlGrXyiKp1rUSwGe0RNQjJaWmPcTZbI3TDpwm7BnuXc0b9nttXraUpoy/wGu6TS0LmSANbarrRt6Rr4r142xwgL' +
'1hjEsJsss22r4W+hTyBi2sRoCDdAeUsKFgSM9kVEvYSIQDCxoH5DzjRiaMQUX9AZbD6HzHxEbualf6Xjti1HyxKtsXrpFM1e2kWz' +
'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' +
'd0/+H3/i6EfQpxMA'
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
'GPPy6bRCsdVKY9q+jaaVbTQttpHKFX4/NICe8q0zpwAKXuDQLfgkTyc9rUUTK4sZTkxZ0pyOp3IT9h6YU3fqFZv+k7x+s3AN1k8h' +
'aCKWLGTR3Z94sFwX4tmH4C6KoYO4Jb92zJhPQGICXiqPpHHMek/oDOzaWMnNiIbVG2dW0IU2/k/M4Wm5Ih+QihawRShlzIuEI7bB' +
'm1Y+qrw7bp53zAgLiX4cps7b3oOZt7oEp6Xeg6U1n/On6eVKZ36vRGMqodfeXf2S9TUpESAqEoXvh4ZZUuf5BLi49G3wEP4I1493' +
'Rwir9O3ppqzSuKywSsKgUqkaO7to8qSY6+Wt6RgwARvTkafBTO8iwyYzpvq8ToaXt+ZFaS1o0uWtCeVpTeKSboC6pBvzkQ3/toRW' +
'T6Viarkxh8Z0mG5MMMozL+waxVGbZTPTNfTWZg0nYMKABYBAcnlror++Vg/cvswdmeNS/Xa7CUK/v8wfgV2jeWGOjGlLvPHlbeA5' +
'3JxrXo0Orjb0bQHoCGTBnugzhk/+1LdxCc7Z1DPw68Q3/RnrvXurQL9A6RPtXVv52ONlrnZ11Dc5ETJMjUL7aPm7WsQyHzqQYGie' +
'E4+8fce1G6UqZo+7+O5PLCWJvwr9DKMqo3M9OmyH7L3PnY5LrCI5sj9w0vT1G0p+OIjHTnMJINsFlwKci+5PYJuPjWm3XlNqaH/I' +
'6Q8HOUi2Ti/FaB3T1Lawv51tsM9Wy1RbZPAWmSbltGNWbVAbGkwjBIbAlWPphRsk7j7I4pql1b4c5n1zmI/x+JZ5737tc7o/UKlA' +
'nlOD2zxeHuvYyeIMsHQ5MTKnjVwaFNVlLgyWz9EElFGr0NKS/M90ZGgFJzHrEAE+MPwZs1nrSV2VA04G6bnHbNW6S7KO8zmwsK3j' +
'qVRjnF0N8slHz3NUcKlMdeXN3O5sz/F6remJeodKLZCYVt5Mp531npDOWg3prEDSOakRlPes6l3WLsfCbG1T2/kvfVc5MQ2Su3/d' +
'QihJJh08K7t5tza7xEFguwHBTOHvTBHz79Zm824z9S3b0LmPlVmXBpm094DNJ8zUe92ljCcWP82Y7raWg85ansH0aa9Vvr9bm+cJ' +
'+KFDpmQap+qIwxdpFmda8zbDL5T4qVlPGn7Vrr3C27hgDcqrObbLlltUpxDWD9zX2IQZdtnnaobZXM2gTzhvwIzKNeI8q9tJ3XQd' +
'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' +
'/wFwtr3uR8IIAA=='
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
  if (room.players.length < 2) return; /* nunca ataca anfitrião sozinho */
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
      /* co-op NÃO começa sozinho: monstros só nascem quando o parceiro entrar (bug do teste: atacava o anfitrião esperando) */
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
        /* parceiro entrou: agora sim a partida co-op começa pros dois */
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
