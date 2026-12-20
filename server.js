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
'1DZ3m7ycs1WZXS9z9ruzM3Z0vc7yebHOsyP26afiyTi/3ZTVtpZDaN+FpW524cS8cKz3nlhXMJfwWR+GsiM3gO1z0+rI5/LBifi2' +
'N1dFPTz95JPPntZpVWy2zz75TP6QISDs1Yvfv3z13Tn76tX9f/79N8/P2d//h/+NPX/x/f1/fvXNy9fsD998/+b8y5ev2TF78f2b' +
'V+dfnrOBN33q+UOmAkL+kGcFeviyb/PyhD1K+aYqUhFlka/vf66K0mFbsK7ndZ0zXm/ydIvqkLclrlaWlfd/y8qnK75kczAcPBqz' +
'c1CmncAS1ojmxyAAg30nL9fsPf+x4CoWYQzNnC9KyNMC58s1+CDXLPBVF2p2/wu7XnH8pj++OofAOkhTl/H6BCqPWAqnEcLVC71v' +
'zqoCEl5zOBBZlm85Bog7bH39Pl/XT9f3v7wv+SnVrovl1XWOeSLBzkrgeyvmAx8GrgWEhL+8RiRZCp0ebHjFl0t+OxRtyL7CYG7z' +
'FWcDWAlf8PRdVpUbVlbFoljzpQOJxosfrvO0yMohjMEqL0rRRr7MBdrENl/d/7wt0lLlpIGiV2VV/FjCxw3uf67elxWkqklLwJSU' +
'2W3QUFzUYNur8PGmuv8lK8p6PB6rrl5RvM2KvXnxJxxP+TqOxUdVvs7yqvgRZmNQ5zSq+fCEbfKskol0eJUX3GHr/H3uMCCuDrv/' +
'eXENoIYQ4eaw7f3Ps2uIIsI4lPF4DMIJ5GDh6M0jooPydQ2La4PzA5GiSxDGN3Jq3hfrq5xgTmH8c8a3q7Ke55BEc12ssIfpslhx' +
'NcJsU1aY8GeIC+vLvM5Xm3x9VaoVKQaghn8a30tBm+V8XqdVnq9h0X2CoU8/UrNykgcpT68waMofspzV9//OUkwfT0sFpv6bFV+A' +
'61IFDaBgU+IOvcL1k17lBZdptzlbFjUfs1f5AhZbsd7ydMvrE2w3y2voPX7M6xxaWoLrDThT1Rwk9yteOSKR8gbXOpZX44GBUkqH' +
'PRj+5ZOj6zpn9bYq0u3R6SfF3CZOZ2dnJmn66Sdxf/yv/zrLXqf5Ov8DL9ZbfY4g5lhVLL6EY/Pd3ZlsLhPXZ2dH8u1Hw8/F3RM4' +
'Q+y6X6HwaFUXt9ot0IOORr7L19e/X5ZlZbWj77abUs8arX2z3lbl72GPbVVbhXHPbsl4Itop5oPfGcMCA/k7+1P1EAJRH6n/YEub' +
'l0+efqLYgav89tViNrgawkF1dfZ6WxXrxeDqp5+OHrv439FwXOUAb5IPjh4fOUck5RTzwdV4ma8X26uzs7NgyK7Ori7cy2Pxj6f+' +
'8emfU8Hprc82vKrzb9bbwZUj2EAJ6bN+9syLPwUZcP3sWUI/4N/L008+6A6joHjl8OFfyGZ8pr7gVLZEwuTRcQqdOXLghyd/+PSD' +
'Hx+BdGm0uypuB1eec+U7cxwL5OJV497QmakL3+w2vGxwdIzsOM7CgMNrB7ML93IEP4dP5kN8p1XEwyIeFPF6ivhYxIcivigCihOj' +
'z8ticbXN14Mr6LPsEH6Io+Na50PrOzNeveurIma8WQUiGeo8z9S41Gdw+ezZM/ennzxjLAyiwOqzQf3Ei+Mw8qNjz/WCqRv6fjCE' +
'Wmqm6qehPw2n8cSfxqfA3RhvfVess5fzQZ2q127P6nQMO0esQNwz6d0sr45++gkvQAC4S4vtnbzBq3zNj4ZqsvCZWb1Mc76WpbM8' +
'39Q5l5eznKdXRmV4ZL2aHFlk8VWxzuVvFA7Eb8CCUveLWcUr1b335TIFGcHoIH+fWy+p390VNeiSa1kpzZd5vS30ixd8yW+NNotM' +
'dam8Xm95sTY/4p09ACmvt0vV7yt+vd7mmX7VKt/mur8bvigz9WE1f3ddqavquljXxou25U1e1da74Ciptrr6e75eq/prWMyihG4l' +
'g+hAq5EiVb3l11WpO7BY8rTIK6MyFDW36hzpqb2HYCXby6w+m5yCsE/BjmfuafGZWHeC4p1iyGN9Vj8JvGP5KL3i1fMyy8+3g8Kk' +
'DzUu+E8+NGnyplhjEAn4wyAbMVBcgsO8W4s9GDaoN3Tszb+cTQAq8c3XZ9PYPQXFSpVvK74tT1hazqqccbYlNQtL8+X1Er4sX4H2' +
'pUh5JZvZFsv8OfAeZ3/5cGpQQ/4uf87X73k9uHGu1NCkZ1mZXgNPKZwjXhCHOThKsfARqgRuQIV0dgM/r3KY1bMrteNTa/A3cPI/' +
'l+t5sHDq1Hml3ra6PXvzL0/GibO6O3vz9ZOx5zmr6iwMnwzqdJzmy1c//URyIaaIXpY3Z4ten43VnbOqnox9R/0OhF8NVGy6bdTp' +
'uL5ef24or6cE5wBoSieGWU0iTAXC46Ld2Dh0sHidjnkKgbjO2EuGPYU9pxFeQ+W0VusM6pyyha0IX0gHDvVljuvEYwg+E5VJIIY1' +
'wkH8qa/5e+mfsFDKtsWYhMXz5eaKn4kxGHvBydidnFq9oPGHJu19EuPW0GoDfjaOouPiifSzbfVbqKaw69KwKdVSq9tjIyL4yZt/' +
'eQKBGqu7YyMmWNzdWfV47Mbd1c0nqglL7WWO3gccLEvDUADhwP1v0GHx/QtT03omw9qnjgdJ1dGpBziQhVa6nk17BknC16kJBp8V' +
'WM2RMxoHoTnX7SivzaJ/V4ygkdBZ3ckf1RNI3WG8x5MWhE3Lteno8f/P3tv1Om5ki2Lv/hXlY3i2PkrcZJGUtKWWGx5/tXM9tq+7' +
'z+lxGo0DiqIkdlOiTFJb0th9gbwEuU95CJD7coFkToAcOMh5ydwgwHnM/ifzS4K1qopVxQ9Juz0XFwiuB9ObIutz1apVq9ZnNFyM' +
'MDhJ7Ssk57v5aBT5o5A1fXfozUeu48zvWJm+Q8Ou3eoChjdjdzPImcvznSvveQPmo/eEOcDJtewGoCtx2DtJNS8tgevLNYAnWAR9' +
'DYQWJ2xYAcHjAdWtroDnU75LGys7JYlD3aNt30wEY8groZauRnzC91sYuLnw7ro/i9BlkLgCA8cl+1Jlo/cktgvEyBLU1/I1D1ke' +
'CXJmT988GU7flCRHgDuY/dDp9oYWhOcKF/gDgDosBeSrJjNtORNFOcKg2wsXBsmQr7Jex7LHfWjactxuOe+yrarn6DsQuf8s8vOl' +
'eCrnaaKm3oC46B3sQrAzYSSh460rf34W7GaGmlSC5+3Mnr594rDp2wp88mD29tZhCCD3AkhK+qygkgcITvSU1kGjvdcaaCDIomDH' +
'sVyPQ5CxblNTZgmt0bpi9l2Nq/gyyL4JTlHGmQq4TNAf6DzIox9psNnRME1oFm9oAGcdgqftHMQSksuI6bG2KdJEIDl0glwzXDIE' +
'yGE1+NnoMO1wFEFkDrMXL2/B+GC+ngWbXQ8MQPmEFS4dZ3FvfjAxCxVtxz7jExrM13R+GPh0vu4Dn6T8JeIleId/Ar7hRsX5oWd5' +
'w7I2RP11qevphmpvgm2U8LSdQYi5gkpLNX32Vd5m5Ou+48KnZmZPD+zJaIreNJrHNh+cVx3dCEHQmR8GzrhbDrLv2OL9esC8LvWo' +
'rwU5b1gRbeMZqwM3rPrq2Hx1hIIySIKwiGvJncPjrBP3Lb9769i9Fy8pCfkK2r2OxUdtjboQ5kisJn+nHaOXNlp4HISHW0YHXneq' +
'dk94pOHafNEvi5VNtDIuUqXXxn3ZHMYG7ijIzMb8vlN2Ht+OYe58XcrYDuXmjeGoxHmzbrcHcFBIUbYh68s+z/Jd1RWEe3htAT21' +
'fjGa4yrRO9oZBckGvfqM9Yz5ejLG187v3nq4rDEsa69jOWJRHcguEpd7VJa+bk3j4yCGxcIJa59rxinxUQA1XveY5dD42G+seGah' +
'q0cJbAXj3PBbz412/NDH5ejh+xvn0B+bpYG4xMc+syuvISlOjZYrqrGc2dPlE3+61Gim0EUGswGzRv2lfqQTY5ae/rptUs1D0io2' +
'TY7Z6iBbBt2eW29DnWNQgLHBWLdAa2ijpMRtbbh2vwzT1XQCqggW15NBkAPVNtFQbSKu1yKR2E3LZF/sg22NIuZH5K9g0+R4S+9Y' +
'Dt8ekA8oF/tIbjBnrOFO7ZDtWeMqFsxn9nT+xJ/ODSxo3G9E49rzY78zH7BuLz/0LGdE85MiVPh+MKb46Q7/2CMfL9wGD0dqW+td' +
'+9C1Azf+mM1mM/ua4Uq/wOMARuHS/NR3DMKfH/vGlwqyYwn4BlTUHp0no5oxdxM+CHFdDSVGNa6lKA/BEa57gWfgCDkKUkgiKRi3' +
'u+oRjWd8cRwUJWUbFGtaHGhRZV7OU1VsomeNvLIRHXDFsXw9QOB4fp0pLY79piYukNcK76MCLEJghCrj5Zq8TXEcQFQz2V2/WPcs' +
'l9ER1bb39VuYy0a1FUPjzpk9XTxxpwtt1Zr2GtzR+wvkrC/R/yb+oIFDqCOnwSlwtHDG0Kkz7A4MhsGDsTBOOgTTwBquEY9hGxTX' +
'07hb1YWMS4XJLYnDaEI2YJCMbC9EAii02+n1wEG5S5HPXr2uMVOSzzRMvWax5Cd3pxmHVgd3z9DvAwoBQEx4jbo9RGunNMzdFbm1' +
'2+frzqvdke5Or3VUjJEgKTBiCS2Ibh41nXa74+DFy1tm092J7yHmUb3muw9+w9poaAxSenHmRPcRZrbkZgctVw7Npc6XESKVRTHA' +
'oepo1dm1UmPt0EDXQ/A87HvgFDHWjoQ6Ib28XY3bhXawhulORGnHSZrH6UodpyuJCnzjMHEx9P32/QoCjNWRrk4U5OY24zTY8drm' +
'8U4IqW57pjGKYRqC44uXnSzeaJLdTMm0vom3UZCVMi1b2+8WdK2wwpaeJVldltUg966Xs8Z1Yfqw21LYaWnUJAjOtELTdXkkEu3K' +
'hF68pPxJn1JNNsz1PY8wwFlmaGUk1UFdQ0uPEo3vs3SX18UZpbokpkeaS0EFSPNmSqS3y9IdtRhcYzbxYibeTHXDwF28BSs9aJOu' +
'pXzkszQpxdnaDvzIDiDA7M3UuLgP+EE6WPdANjSm+LfbJLTzakK74jBb9yyf9TrO4E3PgmyQBd8A2NzgTW/ds1T+Bn00bz5mT8VM' +
'YdTAZE7KnXiJjRCMSHHSuYcjLU7QrcGLAbMgSr7PTQxRkUOUYvp0/b7CLh3Bl0bUIhTTlhevei+yqFzjnFHQPe9OzfqKj+yFHTis' +
'InZ03F7OWq+Q7aOHHsvtVztpjv1xL+fc4MBn8Hjss/LNHTw2TNEQ48Owzo+h75UtDofYYutwBq5t9k6PA09Vd5xh24ja+vbLyqML' +
'ffddrSPb5sDwhuod85o7x+tSks7zGTgP2HTgsDH1vNf0FTz7jPrD1/SVx+gAxOoe/IAAqjAb6tmvKQQuGzgOo+5Y+jNhc/XTdE7n' +
'sSlxb1VwHPtgB9PL2cApQdoHuxd8haD11O24LG2Uo2AEo4DWpAmRhjAcoakhLq5pRoYS79tKOFSSE9Gc53ebz/vV2aP4/HRaD2Ut' +
'VzCa82GKHW6uCFxDumvUmFTPxXEj4b0zCK95Epay5+EVepJjHzhU8HbqOWppBx1HaEWGcPlmlN/7meVd1pDUD+YqCZOBYzQCVh5P' +
'PKBlkC0Q/Xm42oHFOPqPPQoI7owgQILFGKC+a1PXowMIcPHKdag7phBOuQyFni0aED9fa6BT2gLNyL2fr7Ulx6/CRyUHM7iu7uKx' +
'nuVrgRIHQVib91SFwRocqE0P1D6zH/Tj0AfkbdQPlrsGirnndgyH9PTMToEmvMftkupRPMA5qeNtcABul8KxN2L6B5sO1vW7YVtp' +
'2eojzurWHKnGUdi2T/S74WBtDtxulHmu2hI4csOWVuLK9xzD7ceo8XPkacdMUsUPnB9fdli0Wol21lm3RGlRBtfH0UzqzL2dZi07' +
'u1WgXdd8ysbmWbAN1535kc5PNNiuaBJt6YEuol2hdnC87OCLJzP7l1+SaPtkpMdd0Gdq7BNTCtcwfd6ra3lnaLxpJ6DLFnlus9lc' +
'N2DZrro9mAGJTrO5br8iPphb4aW0vmrDShzgORl+U+c9y+97tKl3MImIjjQ6tSpoiVwQLAYLMrA8RrHuiNED/otrMXBaq/Qtdyyq' +
'DFuqyBX9hHUbqtuixyH2OBS1Tac3UUug4UC47t0yyrk/ftB5dexF4amsdpDXpzRdaqdT0UrQjwNg42167ONfMaLiLFXHbVvUzG5M' +
'mq7YoOIs4S7ZGx3ri1XldicFtoM1TLGhht4k82uKRE/qEc02+3HvcOv1ZduQD/Nw6w18WoZVMticNF02MdsfVG51sMTDsknbvN2J' +
'1yB89aqayWO/qeqZw6NBNKVZbtyx7k1NonAc+OVNeThGh3m/21AKRf+yoAfReh3WUA5G7A7GrSVr11CNTfRbrqLtVxmFBuZdVL6v' +
'nXDvTOsIYYT7yy+m/E9FgUOme6Z/fXrzkR15gR/dTHR7O2F//BQC77jB0L2ZyMBCWpl1lqYbKMMCP4Iy+sdDsNnBN2fhR+74ZgK3' +
'3mHkBTc15DXVIIYGRHHCvm3qgbq1W/eP/TFYoQlRXvUigpJYTQ4DpZ07bvYAkRWqMAncwGc46qE7ZsENLRfWoGqmlaKASDkXNUff' +
'mCPMkssipySfWWNpyjBtPCMxvV8YulWR0KiXC/EZ3GupA//AU9eM/79pv0EOxmUTIBugLpW6Hc/u5UiZtcY2jVZy42AMYZkagqeV' +
'YQ66zfParC4c90d9eh4MUJwa17CdrdRDsp13SrCtXeXAoOYNe+JP3zBjwVpVjQ23Nl+BteNxQTHzugBfi6Ond455eXdZodhopTFs' +
'3kZDYxsNbZV3RnGFP/YdoKd864xp/DFD48XhMohgC8AiD/2bboMmVjbT95lsCQIvyU148xEbhsNFuelVogdMrRokoImYQzyfh3/G' +
'+JWdMN2uogSTfmwDacnfPWfM58JGHvMQTCPtKtFovSd0Bl4FVnIzomH1ejYq6UIT/yfW8LJckQPE0AI2CKWccVlwEKzxpnUcGO/O' +
'm+edM8LioT+TfPYKQt4s78Bp6eajuTse86fh3dIOIniKIG1eeINbej7yFjc1/dpV+OWraDaGROHHvsMUdR77wMXlr+KP4Y9w/Xh9' +
'hrBK3552yiqNy0qrpCS+z1JNzaUN2S/Xen5gMwcWYM1m8jQY2W1kmAXO0B5XyfD8wG6VtSCj8wOD9rp14pKvgbrka/bEg38r9AVL' +
'SMXUfM36zrCfrxkY5bFbr0Jx9GFhxHO7cVh9H0wYsAEQSM4PICykQ6MxhMNxJmvc6d8O6ziJOvPjE7BrZLcMwkv8bMR84lCMFzNu' +
'zjWeGl/1gQIKBpBRD5CMeb49CvApGkYeouA4GC4c/OpHLBoFN69fIb1fgscnKm397uum9nHG86M+1UGHcSLksC6F8VH122xifuzP' +
'oECf6e/fPYYctxilamaPkBUB8vtFyyQqYszuF2GQymhDkuBNxJ2Og4WidByyP3HS9NULSn46icdWcwkg2yWXApyLHfmwzS1n2K7X' +
'lBran470p5MEkmfTOwGtc5raBva3dQze1WoZc0QOHxFjlNOOkTmgpjhSagnGagXQsf02jLNwHxdpxdJqr8C8r4P5HI/vskfPa3+k' +
'+xOVCuQxdbjN4925iV1szgFLlwuQuWzkUqOoYRACsCIeTUCDmkFLFfkf2cjQCk5i1CIC/MiJINhT40ltygH9Xn7tMWtad0nWcTwG' +
'FrYRnlo3ztXdIJ989jxHBZfOVBtvxl7reM736w4v9NvXeoHC1HgzHLb2e0E669aks8y6zPuARlDes8y7rKdgwRrH1HT+S99VTkzj' +
'7OGfNjHEeZUOnsZu3q1YmzgIbDdcaqMNx0gT8+9WrH63GUau59jcx4pVpUGMQpJZP2BaTNqGYi4/zQI7bGwHnbUWTmAPbxrl+7sV' +
'u07ADxNikmkc6hCHL9IsjrnjJsMvlPjpVS8aflWuvcLbuGQN1NUcx+XJLWpTx2Lovhb4geOpOZsVRmO9gu1z3iBwjGvEdVa3ftV0' +
'HVhDEZAFoosE4TpF23WhBbxE4JQYAs1CJLvm2QOk5hByMj7MHJ+zknd206IKWd4mXtCrTTKFnXts2lL0W16CNTCNT/3xsL7cR/jg' +
'OOauHEAdhlXY4ww1pVBUNxu6fGjBICgO3hmd4zB0GU98GnjUGgpzZ5dqCKjc9p+WbOQERE/DyI9uDM3g4YxxVXyi8E+faSajh1Wj' +
'gkcX84G4+HClgZQJvENVDjzCJaCOR9UYpA9WxWRJhit6ARy65mIfzjQH8xcv6YtnXUpWs9BaRcVnYA91LDo3bHFTenf/MJNBKLiv' +
'fpdifIiZChJBSSwLC6sq9Bn3hd8zBnSCEE4TsgniHPfRT/uIqLg2nNHdQVTrDFLkQBAgwenireftqX1R4H+i154jZd/521ObnQKg' +
'BRhkCaVrrSSqR1RZ3IVs2FZ4NKYQwUMU1Bk/r6WKIyvM04I2GNMZvt5vT1PTHA6OJlgyAVrhKXBLttF8n6R5QG55lE40W1DxlXh+' +
'9ZLq3VV8xbfK9HHL+VsJUaD8ZJvNxN2XSYkH1moVHG6PdHuiHuV/t5nA1G3zXok/drU7gXSCtYX/j10aGW5Xj9eUbkubwiabARwf' +
'ZzFEcnTUShhlBtsjHWxPbWZGINqT02ygU1X9sjD5LDPYSgtP8NEtguwTu35N9O2e+GoIWCoGJNJGdeQ3ERI0iB/7TzlwJyDOWQ4h' +
'R4TuTpIpSfPdWeMagSsGntwxmmfthFoa5d+5hjmwNoXeDLKkVG8CcpwV9T8zRdj5kWmuMKyCwdNHeIOwAXisMNMRhPXFy8Ya8Gkw' +
'qtSAl/1RI0f97rLZTXNsDrHneeQVHXPkMVfGZNHe8ZAteqQEGaqlJgEUm4mxOxSW3lCZgtrnMexHnnrH7ihzGFqBl+/GNqRThktB' +
'XTjoVXC3YlcASej7N5Zr1+4SbBD3vKsd5youTMFxZk+D45OZw6bBsdFPIjiCPzYSVfArx4gZtjvuasr2I3qR9uMeE5b/7II/tMjV' +
'gEENNV9IXLF2B2mBsNy0mVGMujKqH0Vel2KIdypyBVzZoOfzFl29RW6a7Ay7tMj2EbXGY4lktRCIjUEPqQx6COEEhCzeEsEA9YiJ' +
'PI4dT+eYkrA4itCYE1JkaQjBcja7NIMOA4uDqchOP8ubhBb8TbZoRmzT7SGzKEg+K46zsDiWkubiONPsoPQoqcQg9SUjgT4XrrAy' +
'd/0WxznrrhRm62Pr5KF2SDfaGPExiaFqmBMGBRhOdH/G+RuFyo+s+/O7Escw+CEAHrKsBfMAcoEsah4EaMrEw++1slGiCjAYfOC8' +
'QvXAFrwLilyRrFS4GFeYPTTVhtgdGvKZbVhnKpYWE/VaZX+6dRQ2UWGcjM3g8gUaiJcS6edZDBkSDADqIlkR5FQBdd3KAYH3jtmn' +
'D7YGTa/5/RrHsL54mUBOtFbucuyi9aoZHhwQYLcggXDWb0KRsLpHRIXclCwqRmclc4wdH22LLCpjdyb7osaaehXWdHmaaQ13LJsh' +
'hQZX/+VReLgK01nNcG/ZujDLI10Ca8r/ovCjNJdphT4ypA6gWq3QNUzo8iwTiiMxmVBnWGVCl0c6WJ5lQvUJXc+IypisnIYECrXv' +
'z6M24swQ/zCPlq98/mfEz5H7y65GtTImPDHoVw2Z71dnbkV6sLNK3De424q4b3wj63HfsmgXFRFRIXIbAr999WLmO2xauWnzCKBn' +
'79lfvaBfvXjkPbvn9h3n7GUbZEuzMxTVk3vw+Rd/wMIk3QVhMMHwdBwUGIyZ3MMNHbFtF3BfqFyEsROHujjThTjVIr8vG8OAd3FA' +
'VJBpiKwaxRlscAnn+zgL7kUjO0jRA9K0YMHJLQIeQld35vsV/EozPM4wfPA3UdoVLAFkGAUTwUCRo0VEinRDOj/to3kWbEggGsOg' +
'xN0qaWHVEGmlVkfqdGg284Rq37X1nITtZsAntP490UyjPmGazOKPXTCA0C62Hf7KeSpXDC0WYZVk/Cf+orQG36zabIdns5k6FLpa' +
'H9iC7Nqy/YnldJXXZ/yx+yEaZbS0zPt3uq3pDi+Tus2q1TL5RFvvhxhAEbcfeKCiI2ROdhCpfBNtFzxiIk+VeRzAcr2mr459+UBP' +
'g69e8If+Vy8a0mRqLqiNQyudT9sH+E6nmasMcHoZy2zkmqWarbsYV7hFW9zQpd9w7X7uPy2jik3KgLA1k0OBqeKPI2xpmMX0Z80x' +
'snbBBA1JsMA5lCe8DEfYcMm6ZFbkatFf0u0iFv7bYbCHaJcVRepBKVIPJ/WYzESUCt+7Tq0qtL7oQW/eFzkErhOaH46DQ3LL6OGs' +
'STYvNaSH02BED8eLpfuidB9K9+sdnFdJm+7K23AtASpFRoNFOtioLSGDI7ESmuGJnbEEkJhmJmkfC9uoiRZ207fpnTSZOut5Ex4Z' +
'DYXMRHjcQP+uHo2svJGDhUsA9nMBq8QVEVVBhjs6Z+gvdQQ2HQwppDYanvUWb/XzaNIRnTOQ1Q4S3XSj2C+5kxiGyie3JFjtUZPU' +
'5FwO67NSiL/KZypOVTPmm3anRg6/0jlmUgKLC9nG7GktNlh3UqaPYswW+f8MtYOuwGW9VX7dHkKfd4R7bSusjgO3t8rp6jS4w79g' +
'ksp/O35vlT+yMazn8Ib6jmxo/PiG+pVR9ceyMc9s7PxOZUyz34kWmdyoywSQqKJyVsu/qxqQlIHi/G6zD0zNvdBvsB3bwcbawcba' +
'NRmO7YLZjt36ZuDBK6xWd5o/yg7iJVke3WmeKPId5Gi8wma1apq2XEZ3fnBzwc4XI1/gVm/f5hhS5IxpL0g0nRHPcWb53ZsrCAzv' +
'VpoVKdtcJG6XKM4j4t+5uiFYEoRceYMWNdWAT26JRvlJez6wmYjWOBpSNCMU56nnNZ0BIMRBXq+d7VD6F11b20T98yOESHJ16l9q' +
'w6+O0zbI0UjS9EHMDwyNFgb5mt2aInn44uKHUnRhhmbC5vCzU6vI8IvZ4kA0yVt8vzADxsW1wSzmOvfDKpXRkCMLwnWw2MskNkpc' +
'hRJaA1UyjSHIGhiCJuaqNKblAfS1NyKMvvZGRs9H3BlhEFtd5c1Rx2u2piq1TBedOLMjo5mmeOGsjjuD9yQ8ubPsxKocRr4CG9oV' +
'mNCuEHDh0e3POEq6uCOgpnzjQ4Q3I7qjS0PE5nePsqn+rxae/9XC8/8/Fp4eM+50+wTSPP3fEUaNxlxRJvAWGrFZnLTnRIpTdEMn' +
'HZj124jjUofZqIeXtxH4PbSpfNvMsXqPufgtjmywgIvZ4nTW+WJxxCIDh3HzLZsujqzfUPMCpzisaD/rAbW4ipUx6e5+ac1NKQDH' +
'H1+EfHDPcyiPCkGo3+6FjS+I5kBqULGqnGtIMNeQYH7wZi7HAn8M0Za9GeM/3d/AnAyvY07mR0bn5tVUMSeud3lvwYaaHzxw4Fh7' +
't4+ghQYzwNjfhhlwNeHAZp+vQMa6e/gVQia3BGxDIA6f1m3SxN6CqyRk/XVB1v5ovPME3ZL4dx3e4fDzt6eJCnTKWZlyDnX2R0O0' +
'rYZoWw3RthmbuRwvxrYZzoO1Gyoxuj1BBAf5tM30YDesWYFhGEAz3XovbLDgrVVpM/cLdWveZnslHKSpLPJY3WKJgckSOx+tTpvx' +
'FfqiR1G1KroNfYOFywt12uZFw3HbdM0ojjQ3AoCds/twQcrkPhlPA7cWwzgIZoF7O+ZXYcgHPAvcj9lTZnmToeU1xHnVMgF3e1lG' +
'tfS/8LtB1NR8aWiRQVV0ViqwQZxE+ZdppiuV3kanSiKuD8ssQq/eRqfXmnbjbXTKZ9/N30RhYcFzpyypxYGMTtK97pMZ65JFlIAU' +
'3mgzf2W/fj0V3h7riETb474oib/Z/ezneRC+nTQaoFKul5806MzeTU1AmI02aPJkYkTI1CTyMXZk4saMxJCucUP60pC0rsi7j1fb' +
'qChk+qXDxKbriU1DzPenJ2OSBTsI2HjZMWpaIeSdNV9B0sWX9deQq+9ZV8tSUvkeTpv0hs4d4+i2CY4d8chz1Dl3rPfstvzm0Jfd' +
'brdNw6jIxR0z69Dam1If2a4BBm0v1//ymvG285I+wxOVim++Nm7+7XqdcEMpMEM1TlSnrWRVfzy8Tn8MY5QTL9LdeXNjUHpj6SLd' +
'nZuNxcao464Vu2yvUaS7pjHKjmv4+5KuJ89oOAnfVXXgtz2C+Yt/2OdrkkT30QR13DvDrWEbbaQpANUTu5IF5nblWlw03s6CJLDI' +
'Z1LXK22PZPbTKVkGeZTf/sNzEq/2QZxbRjDNbJ+v/5AuYDtxEye54bmJF3z+8mgYd8FO+vBD/gFoqGYjJTMfgjXclLwzMi3yRJ2Y' +
'3TRadFR+uXCWQ9pTyqnrTKexcvl/KlOELo//dh8kcXH60Myj+rvfkWoJzKK330A+xO7T8u3EkdnzePEcONB6Y/gacwZG273kwcEU' +
'Z1uAROAWXk/KrHU83eyWp5iD1cqT+E/oHL+I7oOVUg2h6npxmOkbEU2NKNks1rNnkN9oqGm5d0E263SKeBN9mx56XvfjzeLQ3ywO' +
'+CCyfBdHq0yIiwdKbgHFpwOoTQfcuGqzONDNYq2OGfwKTT152b3QBpRqakcT8N72yPef/vDi688/lWmAP/32s+9++PTz78i335E/' +
'/P23n3/HbQnKXNiQ8DoXHt/yfF9CiuQNGHys9iiPCdNNSvKILFNIj70BcT7J0808C/6uKxJhg8vCcplHhWwkwkTXmz+CUBGVnpsf' +
'4TzKI7CmuA8wYEESbHYEZgTGHNG2gK0UlMMofdJhPPfBhuce5tENNlEBebYXEeZAhss3ZhXcRZkctGwlJfN0G4WpJZJvl4YbJEsT' +
'bncZkPDhnzYw4G2ak8+/+/o5ieJjmpNANnJnfwx93EdJGsYL7Lk0lJEpsgUF+VMKmZFVkzPZxsvbf/j6i5f/+HIK1nL/8Pw2TAfp' +
'jqDUYIvWJks0AyPSMQ9XARpXc4HBRkkAMM8VeHZBngcbUK/EYbBB44Aie/gzJs3eKOMT2cgiIvdRBpOwCHAZOeZfTnN0PMEcjRsi' +
'dxCQw/DhL7s4AAZSWqAK0UZt+4y7lCzWs8Wh9+LZ7YuXav8ATErSwaFQ3+r8/Sd296mE1KTMpMH1NNkMGkJ+K9gCIV6kxJk4aGkL' +
'IKNIWBPwbdSsEXnt9DgbdDodxMhdkHU/Xhy6fdjAcv9ioZMs9KMotO72F2v4a4atLE6z9DQtTk+eTYtTf7ZYdytsdnGcpcdpcXzy' +
'cloc+7PFQdlXt27yAsLp0sWByn0tjNprqcBl6m/NtLi0eTezUgOjaRoE618kaTervYyCYh1lDdXEF1kNRbf6UVnmhM/TDUptAY1V' +
'ns83D38GpH34M8lTiCu9kHZI8bLz0ycza+zjiaYOQkHuAWBGkkd+d2oKJOrUQzjvjrNODkZRnTc9x7VG/d0awkH1XipNnaTrlt9/' +
'A+H+QfLYf9n9+KV+M9udZs8GnbKpkXXX7T3ry6qdu7784mIDbrf7cecZOH90dctm0+7F6VvOqFdPViRbBbMVGJFntmHcWOGF0gQ6' +
'll8OxAehPiQILK+wEpLmvbU6LKfBCPLhVzJPou0C7cqA0uJRO4GtlwQrkkf3EZi1JQHJg9hY1VF1USsbQF0jqOI2kTczmS1p0W1m' +
'sg8mQLk8UsS7NDeT14Nl3QYmmO+yuIgge21H5Y1/+JXjIpj43C4gnfAm3j78CxjmpJDrHppaZsEmgpL5w1+Q18MrFGS3F7FSYDPC' +
'0QnRcG+5VhL2aRYJq36wPIeB3KeWvF7BpBoy28Lr5zjOjjAbbrrY9m9+uenDR7Fry8b4BVeyfeZrUVa/7pYFuvKGy7xuZWiao0Hj' +
'3cvxvDNWmy0eB5q/gS7BuBvSsZQ4qrz3n0dhKqEBFlxd1YbhH2BOdxbqCS8J/rree0DUwtz2Zvo+Na5Hs85gCiOMSqVZmTAOBQL5' +
'/OF/IgFPbBfojEOntLclEd/88ALaxrNY8jwTkpIkBU5iW8SrlMQB6Tu8WJA8/Iq8yD042vA2gMNZpHHOORxK/h2zSbkZNawHLgKH' +
'mJF/N9QcTo/2TIssA8fp7VcvuLzqVP30o/iEqT6rtG+o5+ldnWYne7o6PYFafTz9n01Xp/7sqxddg8yvjrOjPV0doeAf+4KhWh1V' +
'webzlctXKM9CwS2OmwYljQB1yqNWbBFt84Db3m6CXUAlExKUDAgfAYpbkHUrIgD9w7/cRwmVZKhCwLQzUDuD1QZocufB/ZjPXEi0' +
'HTYsSJhDtr+G5Qhz3RT36OgFOhpEu7KJWgm5OF3VllyaMEqSH2fhyZ7i05NZeHL4I8TX1Ev9cRYeeak/PpmFR17qj9V8oFG0mOGH' +
'nutYoz621PNHlstPcDjMHc1QiJ96UKv7pKOOm6fWaDzBUOnyIh5NDf3crMN7B8NJ1UbfAbeJcbcX5qC444V+7EOiIK0Qg0IeFNKD' +
'vR6fuPYvvyxO/M/xk5cvB/zFJy+fDVy7eSBA5JgOba0b0M0Da53POtbY1wfgYUSwbu+5liKTX8zIJghjsBIWnk+BgdSlQsTkrUwz' +
'DaXzaGQ6pN5jcaSLU9+xe4ucuvjvHfxjt7MdYoF32ax+7DHdLzbfZRUJ9dvZIr/VzCOq2z3fZXRxHNwNe2/p4gQxY96CHA/+9bze' +
'2zajKGhEitbhWR1NODvNXKv5eGJ0oYd7hCZqfm3vrmS5gu3DrzHqEoHLzZD3AXpDOtsgD2P0QAI5BYicFjH4aJQqe5EM9CVIGkl4' +
'mr18hg8/BIuZIY6UAnK1TYBJS7fP0eEDE3ueKFTr6hRnBed4s9iT13Bsqqpq3kPhZd+tbmMY90oxu6tYgEr+Z/kGJYKQrlSMgIYn' +
'7RkeIN26fKhQsIzNnGnGnsz8acb6M1biHqKHpsGs3EHq61lejC17CDrOQcZAbCOwyzD4adtj2mu50zhwM9bjM2KO/iycmyoJDdTI' +
'r+f5ebYlgXWQeixZ7Pklj7O4GCJQu+4h6lVBZJASHqa+MnVXnsA1yoLbC1dyTMf05UtInPDyGfyLFiXVObWvTp3rGPvVcXjcYx4I' +
'Z7SBHAuL9PD7ZJ9pvFAnCVZdNc0z43UYGJu8fDlgHoyYedS120Zc9jSzGwbqVsfJ+DgvDICNKBvBAHwcgO9RcHVqHIDpr+tPz92z' +
'8QKc5sXzItrNXNumZHd0wWDXlVzc7uiCK/nu6D6ZwYrhY38mK3VLl+WSykALDsQw73Z/PnetxVJDy288T1RQJaNdwJarmuYFz7b+' +
'Ts7wxGd4ghk+G/DHszN0GN2d3EvDEKUeMUOE7zVNq4IXZ9hAECqXnz9E2/2XwJqcuf/A4SPOnmcQzZ78YNdPHm4vg+msTaICVyB4' +
'g+ZoZBVnddE9D1J24SAa/GCDny0di+MIfvqcsdhdPIrAx6xWDGhrzdGm29hiswLL3Fu7VUkFGpkOHLbctoYxg1luEB7pIDx1WwkD' +
'IIEOg2YcqLErTVwhBBTzIDkNqEluWns0zyro1fXEH553r4UrfAwRH/l14jj8rUT8cQM/S82bCKzfcvRj5agAZernAeTJdDzq2K81' +
'TgFef4eqldmgFAwOH7EAniv+YAz+SxPRxyKH0XRH5ps0zeZxIeS85aYugdx0mvAP6baY3dzZNrnpa5p7vm/9bv9mdyR5sM0HeZTF' +
'yxLbQIryaRKvthC3bFtEmeAq4D343QK4ZjebeLFIoht5bmVgyDm7+et//N//+h/++7/+z//XX//D//jX//jPf/0//5cbXQJRD9SM' +
'BjGzUjbMvH58O9S9RGpr7Pl9y+vVpLjglg+5UU3e9QXIy3Bsr+LXNNSTm3R7YtlCPbGJfFua9beSbbhEzKMMBE4TsonyTSA8b0CF' +
'HaAWTHNqL4l8DLeNL7GcJPEhLehCZNgUlF6KKZ5/9sW3Xzw31Ti/+x1/CxMsokxLUdX9WUjW8tJOXjiUTd91X9mvu2BCH22j0tCg' +
'VQfdrLU1lLZSW9TpFL0RaHg0RU/YomDVdLRKA3OmcF/pYlX5eAnawCeLwwCUuWcr91i9ehm2BKSACVgTZwHpS2cGvA3K3YWyMBC+' +
'tthiPOM0S8QraTEsYRQsrJkIN7Cq5eKqFEM2vrFBeeY5dEx9nl1EwE8LPQK3NN1qA4eIKzgsFzdUU2o2rIGc1LR8fgk5UXhPrbYz' +
'MmaT5YxwmmHreS1L2g2jDxtG7/LRj+TacS/HRUBE0lQ4ieJkvY9kKI+wKWAsJPV1MP0G3pGa/IxNGuV5NV99LhGKUb/V7b2kBNiv' +
'jiV1UnFvBKqg8r6LyJPPOo7llCW41gqMf5+D11Rwmik6hnqouIzbH2qnGCSUkv6QYf3+GqpYvMjPNAX9hQb60CM9DZwh+BseIS2j' +
'esk0R8YrGiyr2dhWn2lNud7jmvL1sfm8PUdvkPl6g9X8MirGS59kQSwzJtYiu7j1yC6wft4IAro4Pg/oAtSsc9ePe363H/de9kCo' +
'+XHnJS5adwDBYn0jykt4TZSXl5qt97JlDzkinzVzfGo5Du6itlgvelllyxs2RHwJFe/bEPElVHwvOrKHrRFfwgoLpEV8wclp7I5i' +
'eOsBX0It+FVYi05g2c5YO9jlpg8Nj83wbrmMWLljm4P2gPcZRObxx7i2rhZNrehZLrIKY/CnuLynwNULAwp1Jd3gL/sveVAz8U3b' +
's/w74IqDlKtaE7+M5CdR0bDYDSuZ8iqQBPF3vIFQjSZsxOkwpB696S/iTf+GE7u6oSGP12qatApjrwkpHv6l2Cdoj0R2GehYH/4Z' +
'9lYYZAV3wgGFC5i8mnatQpOp6VjScA+C1LoVivwCWs0veLyn35++XnRuirhIohtDIJrns7I432uiRucmh3mX6J/nyKKilnRbSIug' +
'm4/Aeg3NgoX9b4LH+GAl96ozthfRioqDYkidIUTx7RL7Y+Od3SVu/ZXvma+scZc4tv1x991NvxwBzurnBBTw2SDfBWG8XU0Ae6LN' +
'tCxGyM3lQQpfFDL+mH40Xyzd5ZK48OyOw/FySYbwbNvDYTTkozCaHxyi+du4GKhuBmES7yYAtWnjyxBIz0QLzGO0x/nPCdhYD/jV' +
'rGMTd3ckNhGHvcdDONx1wbRFL2UTxnZHWQwDCoArw8ivlXTs3ZGwoSqMss6h361DmOS7YPvzdUCcRzYZfkyFAzjxGD7PXdsmIw+f' +
'hwvb/s8DxPrArSRaRdtFfs3go2C5XDLEgNFiuQw94jNc9WA8ZP+lVt0mjqeWqOQGx+Yq5fs53wq8h48W4yhcLqfQqWhqYhPAC1x0' +
'8Lai2LS2+hApRMadmMIFd3CIIJzRZGzbWlcQWXIZJ1EYZIuzQB1qe9+jLphIYBhK/moIjDC4JoGB0YfxBkNDVeABgvwomziWD9fp' +
'NIkXRHgNgk/dXTlarTqvMoBB7POJM94dW9s+KsAghF2vuhO6NN7mUQFwUlvPdBBiXVrbchKOzrh1YsJ/YiBWfJ7ss467O+pLam3S' +
'xfsC2a8B+bfB2GN/AxgDiFy7AmPfvwxkA4460odpvN3FSXLtEeSPqcfEBa+EmTOkkJ7KezSE9HyUI797DQzGQHBZAwhwL47lB4zR' +
'cydjDehzFwZD8tBeR8HCCna7aLv4bB0ni06Y54K1USZDNXYk3oKUi4usl0GSAPQaHGmWQZxEixm3wVdSltU+yBad5ZZC2FjkJqSx' +
'vhSWKE0Cb6K064IaMNzk1CnWcU6DbIXzkBcQ3W1guW0pKRWApUWUGCeEuZ1e0RPXGICYSViSzviMTL8CnN3n/FV3+oHSmmulDWuq' +
'sgJ/251+ABoP8a5UPXRNTYTWWFU7Qet1yya/VoKuri71Es3V5WC0Wmv6wQFstw7WP/7jfPEcBFdYcvbzfZTlcbqdOFTKribygcr4' +
'oLr3V90fjFacwKpOYQD6LnDbHzy5zcMs3hWffPBEPtz2yOw3/gfY8dmzT38YfP/p19++IPcOGjz+8MWX3/3wh0/JVz88/Hdffv3Z' +
'p+Tz756T33/37RefffecsM9J5/fffPr5F+TzT58/I9988dUX337+HO2xBr/xP2jjDw9/WQDXH2/fROhR8/kX34ON/iIlfN7w9CZd' +
'paQDHgG7FK0noOYm3saDOTgt5ANAEutN3rXI8/08L+JiH3Oj5iDL4jSj+OOLbbQ5/T5dnLjJHbz6NuJvUZUAy4sXDWXiGeRgiwGM' +
'PVh75nm8DQqMQxJxk1FOfNBqY/IBgoR8tY+yDONAcoeI9X4TbNMJifKf9uBlmJIgK+Jwn3D3oQ35+t8QdDmIhW9EmudpDrEdMVDk' +
'7Zs0StbpbZFm2/RPUZLe7h5+xXrg4YA9ozVJAHFJ1kHG2whQGrFI8ykBg6H0NkyL9B5r78GcdQOCSGgEC2GE32AOhidFlm5DYeoG' +
'30NugU7JLooLcLsu0oxbGW1TskqTXQSf8jB9+OeUkizNC2xXmDSmmNw6StbBbQqT2AZZ/KfbeRoG8M86CtcBhZ5hYGGwC24TuPSl' +
't0EuHUWWiXRS2S7TbAMOFJv0ntvJUNMaqgxTjONOt0VQpOU4uDnv7uFXi3yf5mio95cdxO+EhQf7YswbkYF9e5CFKcQj2hbgsLHb' +
'H4VxJZwJYDsRFA+/koDICZCNUGWCZ0W8+XS7mpJNlETgbpEVgYJGFoAEaUp4Uk8wUE5D8BtL4zBCfeiU5OlPe5QL5/wTxkSKRP1d' +
'tII5ZGCNnZfdTlH2RKJstY8XqWVZXYt8lxPmoLtMug1W4GlePPwfck2E0PI2CKM8f/gLOrNxYAgb63hBOpuHP+dhAOv+NpjvAdTh' +
'Ol5mUU4lamQpqBty2CBFFAeUrIIsg1/hOthBWNWIzINsjqYm35E/BAkOjW+RP6RbAEWO5t3OUNh382XLdmo8AFIZTr5znyb7TST6' +
'RwuViBuzUBXf1rD0RmvOAHSGILClJEVP+5/2URmPNQw2lCA2grwB93oEuyUXzhgAEDAIPQTJWwomEkCBBDIUAXjU4OegePuia3Fv' +
'wxVsQkhVALiziIogWUdk8/DnY7wBnyiwLOUNrIMEoApw5KDKAhHetfQp3AhT4JSDhXv8iO7BRL07JVECVqei0zCYlwRhj/4zEdk+' +
'/GuYRKkEfLyNCSeZWi+lPbuYLp648TbGCd17kHt2Q6QDWXofZUlwQmnMMgny9e0qSoBylN45O2A+YNTzfZwsRM+86DJL/xRtta6x' +
'vwgo8JdHLdT+QtjGBVzBxXvGiyEQAW7mOBVA41Ih/IvQuJ1n+yLYpGjEH0mzA94EDBUiriZxiNPtgNbsHkEgjfE4BsqhSIz9PMqj' +
'zY67Xt9ClHTeoW8PxjYSHu4FMyGStY7Uvg1T4JG3iMVJGoJl32effvbsi0/hlEWnhjQD54VyfiTAAZJtGTmYJ/ul5L/94ofvdAV4' +
'tCEbvpcAN/YbtRVK5BNNpBn55rvPFRktXTWBpAebAGa2CPjMuGdYAGNFSEvyk0v3JNS5W9pJ13GkX2YX6u6yiB8puywO1xL5nker' +
'fYa0D9IfnG6RSTX57F2mfDjkEkxJsHv4i8A+l0QZ7E/0A4QVTMlGMBC4OfMkXgH1/BM4bSAQ7tPkPlLYyxsF91yNx/tsHXDOksyI' +
'xuQRy7Le4eB/K9sFt4ZSX0o6XADdJXAVuNnnEcmLLA4LEXZWfq8M7Xe/I03vLTFeeY+YfiC0bS8+/XsyI6jRdsa+a4+kGg5gIPgi' +
'MpMOvaJpjWeCSRPNH/lpU5kJd6bQWkb+qqlZxX2da1iVqjf9bXRobLlk4s41XBaS7XINTpUlJfsiTtAJNK9/44oduYzo4Nq5pySg' +
'ZN4l5eXsnjwhAXlKAjIhnXvyCZmTp2ROJuRe3K/KFpIo23WgNiVLrQEQenfmZEAgJhpZVirlmzQt1p09VNiTmRjGnhKbEoj5JxrZ' +
'kx7+v+OSAWHwo9o7Vw5uoR1UNJIZKbUVW9IjDhtZDukT1wH7BtIjnjvyx5bv+W7ZyxEOFWXWfqz2sU0PHW1m5toJEwq+bMKJXC2a' +
'/DohdqXR1fP2Np+bralN85x8QmzV+nMyIQ60K20f1sGCRxUAGvCOihfpHokC6msU4OBTZx0d+bKJ+zzpfLiOjuSXX8g6Or6yX5MP' +
'YSAf3ZQXfPH15qMx/nej9HlvyQy/9snNLzekT5aUrGPoV43q1dvX07KjdVyoVuNCy0xGZmAbkUdfbwsYoJUncRh1wAHb0dNEwMbv' +
'bMknn8Br8jsCMhWyKl+Oy3dzMiNb/kN1vySfzIiNS0D6MwISGTIgmUDWlfZuJd7NtXdzDakJwXhc0FBvRgDZsAH1PNee3ylP3j0A' +
'B/ROHQBXJyO/wHj65Ibi71Xl97z8Lb0eYBr9vrbGn5A7G6dUQYRpFRHEMIyVITMYkuGZJn4beIviK0Sb4D3Qpib6g6kF+qSuxQDR' +
'MG8RAVTBBQ10JkJoH7bVN9pQ3gni+pVihjCEDvBcE4IKOTy8gb3XmKNvvvvsU37z5079wuFq9/ArFj3NXI/fFvH6tCGnv/77/2Hg' +
'2XDhISH6LkrOSWOmeCP38QqtNsCXKxU8culeXUYnSJHdTEk6fwP39DzK7tFXjrfx0z5IftpHaCvNMy3cRqDHDm6jfAd3dJSl/Alc' +
'ZcMsFr44GrukpSQKFhLDttGB/CHYcQWronBZAOZZ4B0K8oe3kcQXrE5mqgnQZEI0o67C6w9XsrTgJsqyefyniHxCHAaorl6HSRRk' +
'WjQ2MsM+tTeqBd4bJSvD4UBg1Er3LcbrGshU4CqWTPDKBgseb4Ly4i4dmMyD9f4rMX3IV0kg+xeBvB7kZFNycuTkTrY8sLh54Qls' +
'8U9O5SWciGh5FdxH3Cf4PkomZJ7Ob+eg1F2TLSY12EMajVREehIOVHJWYjQ394DmRbojfRgU2G6lBenDQOQeODlUTaOjlkEuW6tF' +
'F86NT08F+qrYa0DXPIhZNeMyDKf+xUGwqZSx2hpVEjuItYry5cOvPF+puF/DYg1QcJXJHDmKmslVwrQeYp0goQclR0pOFA4EPv+j' +
'uSZHcks85Cem5FRZLu1TZn7KTOJVLkoGcMchlMsCgyB9clTLUj5l161PNdsJHG+kR8DClpzkDwA8PjjljIFrwsCorWuII21aRb99' +
'FWE+F5exnNY8XZzk0mA8ycq+kVyqLMO5GV4SzIVkLf39APUwuOVmyD6Tp2TgemQi2tZe87dOw7iCJDHHVUETMbCscWAeaxsYfJAt' +
'6YdPjXuH++8tUnEe5KVJGg1x3aKMMMAFcXslnZW851KUnVAuZ6AogKZCGLCLftpH26CrNQKkCHYT2UBulyALipR0eOnNw6+L2CgM' +
'xEwEmBNlhnafpHvtoo6kssujWIlrvpCRxltxZxfhJCkGfSnNE/tyg/e5DMyq7OTl8d+2M9Sq/2Y2XX0XDLXWMEwk6uhnVwT8iagJ' +
'Yp84yo1tHW21IFPRVgQwqHatPkw4ay7o2GafFPHi4X9LJ1roLxAwMFtKvfpkHmNuEYBSutfDl0hZMY9eQjpqZmEQ77sW+RbCKZEs' +
'WsWbiHz79bdf/f3Dv/9DmeNRxIKQjvgKf4ArgDhjMIJbwJkJRq9ocxkXeSS/wGhGkE0GJYAQhwMC0GYgCuDxnUhHTUtgrRiDljmq' +
'FgKNd4pGV9zLNIwWJc4BbwDxMRDBJecEgQ04ikJoJgliGAS0a5EvReAzEfNIC3+mnxbKGfVnqc5sQzke9Kx6m8d4aEaJjqnvJJ1I' +
'w2IZHa1KhsIsPSx0dJdI+gnRHMvJU+IwwOhxF5hvvkOeEPQwNJpD8VuUvYijrGNwaT+RGa9GyRqud7wXxaVFVpzj4vzyC4nAgwrF' +
'rSXXL4f5lDhkQpiq9xMfBl4YYL3GZZXI4tLgp8ZEfvc7rS0bptSVu0ZcJgny97VGcPrG5mRnyesuizdxEd/zLA5SindBhhIlCZB6' +
'Qb+PELMftEiFhGTN/lM6wNRqAEA4D/Xi07+vnz4Q/lzrCda/0bZUfFcNmc3s0uQEzeyKvHWIwoBzV0AAUUixRcSj81q5JBNu801m' +
'QDRj8gTKCKI2JWBUqkw3oXasGoq1hkz7TUUIUUpO8j0wvXAD2aWY2LIT7jNYH1Qt8rgXXOSfYzLbvFtZHS5qwtbNOZc3TTXoiwat' +
'CiCkjxPZkgFx4HeX3BJGSacEk1nA4QWaYGdz2G0FyIzIUHx44H6DexGeOzHpA/5/TLavSx/qumX4jsMaEqMR/EH65Cd9nHyIP1VG' +
'9q59SdRRGyfJF4tVBPCEZ0qixSqi5KCwqTSsBQISQ6Sa0IivgMRjsYo4Cms+B8BBLFbRVDfhJzNygJ0BmcPF+/8mjbcoPeEeCLph' +
'e51a8k8SA8I0MYZqdh6mSa1vzefB7PPCSBQq59GK39fhHOd8zIQEy/02hhB2b/bbArNLLNItKuuXcSoDlsm4OvyqiWcoOpxyRgqP' +
'5YdfSYqR8RYPfyZ/t3n41zzcJ+nfwTnKNYHVDRGtkIg4FK96kI3jxCg5OJQcmIAPnJX6PlnA9efIyACroXD8BL+ggUUpc/0pKzqL' +
'I+lB8T6U6pHFCc8eRwuSB00NFnBLWoB/NplB8VuyUJixO4GcE3CDF94dp7zgYHeCWKHgnguxxEgANAH11hgMKFaJVEwUhFW97AAC' +
'IrodDP+AoIFfJ/yl26AfWVkKAVeWYlU7dgSXXnKgSmqlnLIU73Wger1k3k7UiSAWU4y1sYhcZ9Zt2o3IHXGol0TF3Bot0dOr20UF' +
'lhhDZ3C3dJUVv7mHyp6awko0rYu8suqrw99p9RpWqqynrZesV9my7VOXcYGHV03a6149vYExvbGJBvxd4/QGxvTGJpLJerXpaWnu' +
'BX3QbHnyeLODgJsdoZLNuxMejEuSsLxCTZJ4M2dN9ASiL5xcSg4NJKWNBFFygGGPxnqdqVGl2rosf5BLbFYUE1XmSdwyaVIqVQNO' +
'fklHmChJG6MuxjkNEnkZQg2VCJeHZkphZJFdHL4lYDgEBhKSNgOZnpeRSJXv6ttOfoTUX5Ssj5SsT5QkDiUJo9hMjdquQWADNZDa' +
'rkFiA3WvobaWbWsEdxMcoVICWyYBBLHkV9j3C/IJlgBqu4Z+c2wNKTLp4acp9D4j+Yl3o39YoJgVnpRiIwAVTAJ4mwAaJ4CJCew7' +
'qLYAZqPD8EkNcW1MqtxMIGoq2wlIjwRdrdKmPtqAkk19qGD4df7QwVu9A2U2R0k01pREDhTcnCTNgFdMlBqoUkyUEltvrfm4ZSlq' +
'XGCBO5FzxCbhlsZfsCPWNoWCP5PoOBE1n+KoJoSXPOmvT/gakWkiEGoC6/ROZzsaLcs6TNoj0TJhNio4lJxf5KRMSYYyRGAxpO6j' +
'qu/gxiBVppubaj/nHg4h7uwTJQF4qzVpAVAIyk1CQMB5OCPgPCPh5Dcnh4or1EFJMOsiTIOiD5me06Mq1RyySnHIY9Ra3DEL69lC' +
'pNTTEHuafn0Vzz5QHCLQNNkkXKXxnSyv3A5BjGl4JhKZRrzKEK3OeCYK6Gm3xwpDUXdNVDdU4MfCQi08v4oeNG2hORAdVqiS06dq' +
'eXB/Dwylp3HZlgcGGzY4/kH6K1BogTBpQtCIM6Xk4V+yOKdkt98h782FjRSSIiU7yENOOvMk3r4ltmU5VayOTpF2/aYkxqawPIRa' +
'XGUnHbnTHQoKtUBbY1G4cUnKVEkN88ykWN4BygkNN/Jw2OMnxGK+zsXpncCIp4olBGUCwo+Von/LH4su5EenzjDWx24HduB4N01t' +
'D1Xb7uWW6kymcDuvtmv7mhoDlKq8t1oP7z44w8zaEDXAsdGh5jxTl11mZM9eLsRIHWPcHUQawHTfJxMCUy3X94OWi/1RVXcs1xfl' +
'FWBaeoDX2EWth4b7Ku6bRSTt8iZ8mwTV0DUdsP8EevzwLxncObnCOnn41zAuo4aqIyFJD19UNhDyamL/VK+cte3jmLuncmmp4BEu' +
'LzYvvLNN0RnpEWYZd6USTxrvjeZuBFQYs3JPjtv25GXUZpKsKfQWGK0r6TxWrnLWSu6UjgqA9N0Sw29SUlCSBYUh1d0BcncKwA74' +
'hBwjN4KAKqRHRpaLAiZTcroDIat1N/QBX51SsiplqX8Lrw5Cvvr7L3744Yuvf/iO//w+S3doqw8eDZ39Vhi1caYDqLayqlC2u6Xd' +
'q2BjSq8D4trk//1/COf0yb9zRvBLuCgQD34ITwEywF/cXWDgDAU7hJelgXPHv3F/ATJgvGZp7SuNOwYugw9FukvJwGNCJfKZ+LqJ' +
'tmkGdqvoq6C7KQCvHsX49He698XfURVjebNfIKctzOkVb8dZPkw6cpukbwLNTDmMsiLNu2IcfwtrUFz3GMyOuTLyPs5hCVBYK+32' +
'NxNQHeYBt0nOwDCa+0qI2WgW/KCr59ChpdU5Rl+LC7iX5UWQW+Tf7qMNN3fggfqlfXEBjQYENE1pDpbaKwxQCn5Cz0lnE+Rvb9dR' +
'somK2/s4T7PbdZpt81vualAatUDpf/zmu+/+DZhNYbs323j7JriZCGe/n8l8n7wFMsooWQdxNgFXz+3ihnJz+Dj7LE0m5OYjx3NC' +
'F16H6ygvJuQmL7JgB8XAJWH5IoiTfEIYecfBcJMHm30WxKIj2Y1j2aof7sRwQ/VuWGAvHKZ1swNGML+hJH8bZ/AC3GuSJMhuyq7C' +
'0zzNVnJKWldlTwih+pRGzoINtb7CNIuwVB4FmxzsofdR2UuWbuNtA9y8spdduj0VQZyYM3IXju3aTYDbxdsJckl3UThX08nX6Wq/' +
'rU/HaYCc3pEfea7tXgU6SsJMDGa/VT0vok26jdP6mg3LnhHLEEY6IEPbMxatBCSAowLHeLOLwA0iw24aVyuNF6Ad25qAtBe2z7yG' +
'XuDQ/gGCKJgdLaNtfGxYMDUZBEINLZbLMWSQVv0seQ4OBaciLtQO0qbgli3nu/htlNeatud2YAAqS8O3WrvgzZBDlh1ovXHPSLgY' +
'zY4WyztIalw2O0+TQtsfab6Jw4ZlbWjVBAREQzAwN+C7CB4+C3ZRBeK7LM43QRVzrbvRhY1oe05grOwq2vBC+TrIFtWdGIWobazM' +
'x7rzG7DUQFPb9pxQ62aTpnzWSbpdPeNVgQIF7uJGn9QmzeBeXlmUsVrt/bYBX5fLhe8Z4NP32jrdRJtBkIGT0M1ETUJHoUV0qk0i' +
'HDs2i/RWoZyOnGuxtarkQ40Xi1BSaTkah3dDfbwQ6RqhOI+CbAFFFndzzw+qk1hEgyU4gNxMdPCo1YgzDmatLwit4cy1voIsFCve' +
'QHoPINjM4m1UIRmOor1QpD4lJ2Qj1zVpb7zDjVnOiQVO6OB2T4JDted5UGyCJlqsHZaCgtSOy6GBa2U5EGUk6a5h++T7XZSV3Wmd' +
'DTVM20XZFWfzOo4SDYfTwYajb2XHKJQ4xH8KsoZTf86CYdREAkr4hXdhtLi7AXX/XMyI1ggE91/XpexpCix9uNb5+G/ITHEsr8K1' +
'FS80+/pvSnOIb6Yy85riylSCDuSbIIY2SMG5Hr3CPZmWpFKwIMAt2DgBmHBtrcF2GM1eUoAieVpCi/DvQGzgLac6/CXSA3jJCUMZ' +
'XEF8jPKCf4QDSDSDzBy8Fac7f40UE95y0mk2BFwgfEOOjRgsyAcVlOT2eeHaQnaNuzy4+N8NGOyBhaFxrnJRg34fQg9dcK5OwHwN' +
'eOJNukhvwT3XIp8L7YNQ/Ubk4Z+2K7hBY472TSCY9PyA5zQY4YFDaBijxZLwWLZRt74hnfrFp6p7OHBPJxhSJ1xD9DwKfrmgs0ev' +
'UOyHwgAjKvx/KSl0XAPjJhCsHzA4JsIjP6S4BeYJ/5BEW3jv2Ur+je3G2xUWgL+fEO3rLkvLL/DxqXAD6oC4H9+CsgCyh3K3INPk' +
'50MYbRfHjJfr/fZGT+uTg9ydfwRc5JgD5leyO1U4iDOjbBBnWlPCwlrzKyqE9ADFAFqf++33aC8QJG+16im4nwgMFm2BlA0Em3Em' +
'zJnq+bWwsS50MWDowGR+gRFg/1pAvf3uRzKD/srtHm/DJN6q/FT8rjmBq1gG3qagNOeRIClHKvTgJrKgnpwuiYLtCzURy3bLCVjO' +
'kEz0VRyAdKDPl7cnhLiWliavOMS4OlqVzsDyRRVY5rKXoQSOggmKJLXMl+t490c1MLscllMZlKOG5Fpg31vm6BCtAPRc0gc4ahi8' +
'htcDZ8w/gOEu9IadaouC4IGhOdqCfPkcrpHkOMFKfQIRzslpgm32BRQAkxh5N+ULxiUMKj6ntgC/NxobEN9oDHZMpUHVXMSTLeqt' +
'gSrHHBzApE86GsQEsGD17C72NXAdDgb0V6qitOtjSU4F5f4PTm07x3ZVue9xLAHQugFakS/XEz444Fmg5zF5R8l8zf0e4elTKMx/' +
'rLJ4x8SPkuDz/3b7JJkA9QiyLD3I4xbjIkSLCbevBNHj7o+ysSLDO5gtp1HS0CALn4GvYQC0MdNsL3GcXz63jhIhMELyFt3GMhz9' +
'l8+tk44t8iMsEx4XnKJJ2DfYgGXpihIkwNxxcqfloCEdTpyBdM3Tw42qTsj3VoDUd2DZ3pR8by3XctWZywHr3IklRaL0DgrNy0Kw' +
'3IDqvCiTRd9NtQ4AxDBEMOn0QTYohwi0G8SKE6IrdAFTOzvQQsO3WwIBJvXmcKHK9srcI++4k50523wXgWDjl1+IeldkKJBqhIJl' +
's6mRqyc6FrIrNgYiAaJcffxsDONXcxsAHWC+KsWnAsWg9Kir4d+EOCMw/mPV0mLinm9MXC2NA1QoOhYS86vrg/iOVMmHn4ixOI1P' +
'iOXCGYfjHaFaQZ2ZbTAMT8U6akYaZo2AKkfgy2LxznCUcitgQUocv3tmWNbd2f6DY1RZwXWw2UAm5uYReWJAruVfPaA7YzwXcKoI' +
'lsuWPTSCI4T0QCtqbia4cuBmcmuLVXY7OtttuA7irdEtmOegmBODogQYhyYiSrwsk0+gZJUfFx3JRWbpggf/KroqkZaaCZBhx7H8' +
'yiQcnYDJMkCoBKlwRyX1Nyi6LMZMwnAlAkAAvLw68yDLok2U56nIfrwRMcclt5KApwoPIZ+CRX/1jDPWzbHu/BJrWCvSDI3tiCcM' +
'r81kbcltyRIScr8H4j8gYwTT74HYD4jXAozz2Fcc4u08AYlWBSCLfZAjFMo4RzLaOiXJwz9tYgDCfpcovMge/ryLF2kjRNQ2ggAL' +
'oMTyWxDaMxFaa6rcXSPL2O/O2Qm+3cb3Ud68v37TOkHdAdZleu612jJpKC4qc7ZNrZ2G3UaJ91rQt9t9+DapzBiP9f02NG4VQFjw' +
'x/dfmweiPMCH1SUCaoSt9Igz0k5z+dJtXTsFEwisIMuLNhDd+TGv7wMxgPK0EZUUsBvnj6LVFlLulovtnVvsc6TkZ9gbUb7D2MsY' +
'8yrY7JK0zLoONxy0lKb6DmreEkzhnn9hPCXuD9tw/4MKRHgkv58fy7QBxQUm+gzvphhwr22RHY1/E8VxbQXr5vxNmayBY3kjbJ1z' +
'2XDeYOBGA3k5rrkexFJIEEO9CnfjYCMFv90hJ8UL2r7/vgyNY9meACjC69IoOVEY1NiuoTYyz/vbsTeO2GPnxnQnll6yF3wUrv2+' +
'TI1jQSSUx67WsLJWvrFWj+d0ShYGAp3uMWPtIjD4H4zQl4IDLkZfQpt/PP3LvNsNuxr8mGvcCjeBsRyv+chD8qcLat49kn1R23fs' +
'N27fklh7bT2Z23fgyP3OahUqnMp7MBdquD5rHq7YBo7d1LvBBrznyc90imuAaPRICPnnAMQs33+/w3qe7rdhJE9rQ1AHKOVbHorq' +
'mMWaTm6HVSYn9jCDu7BounLxFiBnXq3Ep6rRsis4rAczUXDKxQ3a799XfmNMYe2NJsd89Ckudlg71rhu2xklj/Cmi5Z3ts2784jY' +
'eggHcXbhDFaiAm9cOXNZuWkra8VMIcmwcraKYZD3OFvVaIZVFPIkJCpHk3e+v/Js1FfQ8Zsbd9wGecOZ1s+ddcbdo3bxFKCzK/3d' +
'nZ+MPNQMittCu1wua2ttrDyV9IH6fvXwwBBillvthZVHx4Ve5GGhVtavtjWWlK+CZgOnhoGSFtydXxeD7htbt23hvQbafq4HRdvV' +
'xEYtExu2T8w2J3ZpXjq51vptJrbjardeSWKrlPVsp5IUGhxUMxhdVkMHo9q4BY2cKkUbKvDr9x7ONC24cTuYIibxfRaVLBKa/mEA' +
'hl2UbQPFH/Hr52an3z65bmV6HW1k4+al5ZfPzQ5lQX1UfSn6LAii/bchiE5lBK7GLxjdXku8mknjnd/cj8POdOT9Taik3da10971' +
'YwmmNWLNnQwrfVxDORv5eYynzF10A5TQUZJuF/sk2C6kbE9qIxv4d2b5TapPx/I4Ha7uH4V/zfjwfow8q9EUT3U01BjPWkdVLhXd' +
'M3k9r3U1NX7e+Q38PKsvLmsc69+MiR9fhJL3WCg11zN4+rvHs/SagKV271Bjlre00RWDHqshSyma276w0O017LY2UK/lglTDn5bj' +
'5npsQPd6KVIG+ZnYtnKbokG03KzvpKlBARsexfAx+ItwURx652Nsawi9BqbcGXepBVZ8wwWrt5oZxuabNAzgkJBBc4lg26Es+VD4' +
'hf3ud9xWA2NMgtmHWlqtCTBvwRCfEMSWNzCR8lXwJuVB7uv1uAkKv+cVwZapm54s1KWamle+61LYr2B5Cv8arkf1wxSmUHYppqUm' +
'IZdMlphqx3YYyEPb6J2SPNBP8/LD9IO6elGoqkNwqHWkTYJQUefypUJ0Hc3x5giqDhAbYwO8trhR9pFgD3grvjBC4PkGtlqugZLQ' +
'oxmP0nrXBZKiv/5MjNYalrfX/kwMVt65FbDr9Mo8byWlb1iFErmU0ZCpjS/WWXr4dFuxWyqbGRA0XuJ2LGjrgPYo5Veh4jDuFK40' +
'iLibVjBAdnZmFZW+TpTlugpzVVV3lUJqldvuKUALdF2bPMR34IjMw27kQch9UbKHvxy1EBymfsYAgntekTbSFWnuWYlBrfk+0aQ8' +
'1+t/3Iv6H30cGsKhvz4akGEfWuNg5YGtas2h5cc7Rdrk0auh34fQadcYOKw7Dn0RZxZ4nYtq2Dp+PImPJ/VRt8OZr7/MIozFw1M9' +
'lZuP91WadMpiKALWMINrL8xTmjMwHWnx+RSYxglxu4ZsZqiAZkphzLbutFt6tbhOH/Q68pzVTM2cancNuFW3JpPiB0/HjfKr23D6' +
'v9PWTyCgJOIKI3Gxpx9oprfbIFe2d9zhK+SpQneYUqcj8r1QODnjlJJ4s9sneVoaNYmbHWechRcbxppYQO4KSKkD6XSAs9aT6ZCH' +
'/5Xwk1hsTC2e3fbLNC06u7VJ5HIjjPpu3YWQn8tC98a0tUNwt+5WfdzVFoVTgxvL5Ud54JQfQang4pGB7ffkH8dRZYo0mohTmbdg' +
'eXDWgkEoxRhujpoqJX3HnCs/3bMJtiy377Syf5dRVOjsRtbFV4g5y4khSQIxII4IfIKxYQct0yYmKrOxLOapYrLjBtRu6E6htdC+' +
'uEDUeaNMNGpLk/Wz/6nB1VoawJNsqjY+U2mJmLHLuOVghaF5CpzzhDTw3fAJbEWdkijX5sobrU3S0Sap5iBG0BdKTWMurD4XcWTo' +
'fUqs51scmzZeSTLw/ddIqpts32GefLZg/jwh84SW7ICyOsVTcjUR1nvcgwz+FaMM4kwu3n7344Sbl3LSORF/Kbe7nfA/lJt4Tvif' +
'0mQ93gnYlEJoNGZ9R8mXz4EFoOT3z4H8UWSdOLMmK38/Id9TODkm8A8VJ8BE/KUItwn+S8sjVjE0FaP3mrl5gFl7K14L3D9AegpM' +
'm8AbZJuUOxPgk7S+B5cnfMHUN8Y/MoZuK0kKsAOXAXjSPomG87fgQwhW/W/jLf8cjefeGDxPghAManjL+Mi/23bko7MYOgLwytIl' +
'oFZ07kJR0VkSrSZEeUMIByUeJL98KX1YzNfKgwfcFT5ymBuMl7ozgyqK3kJYarx0hmx4Y3wVDjm8Fe5jQ/ihXYFQV456nqbFI4b9' +
'VPlYXRie8GEyvqJnFX51A+Y5dnMbzdAwipSuJh+NAp/ZNnp3QFCKhTMuFyTINk0z06ZwfuiNg+NTaF+9joFtSzu074KbbmNTJlSb' +
'pqkvJ3PZiC3lclY2SrmcyzSLrh9u6yI/YhYKbMKjTx8ha8C4VZLeR++3MKKHxnHosLLn6CYtv1fnI2iAPp+O7kv0kXvnMQ9hXfoF' +
'1akPhF3p1v2AigiiYYiLU5mcawKhlQMjFhPPBFZKRyV8ID0dd4PfYmY6dJ5HpjGLFymcECVLiJwPltnXIt0Lmgx5PDEK5pqSbyjZ' +
'gf0g5ITDQBGf1qNwLBNujZ3mkSW9Mhi4BOAb5WmBP7UbsTXGYCPqCnKAMK4VV4CO3ixDp4yRxVCVbnxyLLxaWHr2F+7tgqXw4CyO' +
'8uc63llHxc4BrQt2kcnHwJvPUrRjCxJO0Kdqx/DYrElwijKuseCPTwgTj3qcVuEfs4TbFQCrRzq8OAeMNQbu+YB+QfdR7atuzGiG' +
'Cylj28vycswlEvLf6I4G8eNrbyHcvcYd1r6PYGgDYFVdzxiGHoFqRj7VB23djXgUGb18Q3hDLfTNAK5QxRGvg1SZFxpFa1FuwONm' +
'ABe6HkmWVDNE7QMwe8hXcwMKxkQZrODiDyyldYD+kJbmSipEG3zLZREmucTAfTz5ccxzgwJTYtgVadiRhxw18pA8gUwPeWgihbpL' +
'2ajP0YYKd6EQgIrm4o6NL8ElwJsa1RvAAq31Qbnh2jDbsZotDwdECS9Rb5pC7wO4VzQBiJRy4wYpS/MCMczJ5QngM7jEOSPVOEU9' +
'5oA4d6KEyxpHbAyiEREAcrIRNIi5M9qwRpQMRgIiHF+0Nt+dRzKbQjDkAeCldPEy8PJM6FWJV3xnQMD/WgTV3xBF1QHrxDMhU89s' +
'PH3rDc2tx2pTbIHLSKEKFdrO6uZz7mD9HVHGsdt3H2mIsHoxyqprdx872Ttjsg3r2TJZwCmxVQBI5Sx9iiKpAWiyBPox6dBz7Szf' +
'fWD+FZRI+HtX0IYbMxdZlMTbdYCW/pC32SBBrTGlPBszylt3OtwUuRKRxnMINT6Cv1VypWIzAyHlefXyGOXTIx5xHCgWEBekynDW' +
'GbPH+iduHwsUTjXgowMr+qu6Y0yjisckrI84E3XHChULa3eEUJ2UWHfomRiTj0G8iPY3jbuxCuvaQVaV3oVrCziW3OQNlkmwO8up' +
'uBZDTmVY51Rc/KAcuzT4o5syrsAi4qwEPNU5iXwFYc+wFOcRQNaVRQF6C4jX1kjlNTC6OcAysyn8/QR7O8SDQZUgNXIZnDsAbohf' +
'aSmqKckAmkKP225zGTQKFmVY15RGNZUfsrK8jfyHN6TEq+yjBgak0xhawBpxPpN11SiqR8olugEAR4MBbk+PrXjX0Q5etYMsDa+H' +
'fp2wWDCzcqpwGCNa9QCPcQkHfA2rEOMNep5s0NUbRCYCX4+bGrxDp2a4hejDRtnzFuPLCzYn59o4UMvF22WEOVANJqd9pu6wcWBI' +
'JfG13zSwIWcZG6fK7ppbHMkWvaYWebjEcffaBbJlJ8zoxD67QB5n0BuH7XjNLZaAYE0toou05V857LHW8LiEUumIjmXgJL6AtRd4' +
'mLbw71ezL24j++JcZF/O7M3a7vSpMMRoned77E88jB63P9UOZX+7HdrGH717/5PtGwvCmgiWgosDMG3E5uE/bWNNWIBpJri1oGEe' +
'WBxY9Qj0LcR0vy1GvkbsUTQCxF5lOpCI4V3ga8/HygdGvcrWNd5N4FAaCy6Fcle5QoTlh4W3JRvHvzOtNC9ZywTQFq9WHW7yu8yu' +
'8+pVrR/krMyOXlPyasAvT6qc11CsquZ5NXCHF2u9rozajImLqGFIk6SUqvMTRFnc54FhoCPDfpEZ+cYqf/zyC6DbGt/D0VzG1IEv' +
'+gcRveepeMlFGag1VcKaslVQhNckN2dZF1kVEgCCyKX8Wf0sxCUDz6NkfGWShhFeLaCScwX6jcvSQ0mtuaEWv53AhdVlV7TDL9CO' +
'wh9+6gieechfDBQ/TtEu507hABS9MNIBGan2XXkXHl4xOpfvJDFBV87Z9Wp1z55AbafPNRdn1nTysAsnT8ksr8WdaA13Ihf+Vu9E' +
'V1w6Pb6sA2iFc5GeXd6W15xBuHgDNQiQaAoIKOdb5B2JY5G4jpZF4a25841Vv+5iWhIETZqMDrNcpEyWyT7GfIIQfBYl1xHGoV1H' +
'2cNf4pJKiEtVTZT/qKQyd/VFZY84M2prQ9HI/4pDw6nsNiZvqIDVpXxLbsVxfatxE7WzZ8fF2ft+E067j5jrVZRFH30V0cYUfYU1' +
'RJO88qhhvm7rfDXb1g8lVjTSdeQ4ICIuniwqQC6cIKx2lS64r7U95U9PeFX+q36dLg73muwda4BCwefMHSmgKfkWXjLnokBeFFcM' +
'D44YDhYHw8XUPgCh0g/w9gZcD+PNqFcNZYZSau89Rgiv8GNYkiccBwZMuCSMH1bQBan94V6SJTiFiqSCMa7OnvDyRjcij9GAlZU1' +
'TgmNglAop2rzaOv+pbGavB+/kg2rDeHpWZ5ZzLkEk7NH2Dstr9IHytpL5VUKwO7ryI2+ZII2yi24ohhyt4fBNsJ0FGkh4llD0TxN' +
'gNDO45/2UGxK0tLIC5x7IEEipB3iZmSN6r5veNYkXdu3jneULFPIRc4TXVdVfsH2LeI72pRAQeuIViX4iBaZyosTyr+B6IRvO6h2' +
'w+YtSPUCjcBv/nCiwiiV/6uyu0RHLZJWdJyWWVFQS4caOsyEre+WJFqZeyWJtGh+EJcS6Qg+qNxzIoGUOcw3VnTEf0+U+BZgCdSi' +
'xLXuymctoZTu4HIsr0yiZb2tN9YanyHLk2uNy7YY4F29QV1Yw1FBP1ErEuJlEB8DGSgSnOVBnGPWqp80NSDqlzQBRv7KTDRWnsBg' +
'ev3e97YkynYdCR+AjIV2og5AQ347SXhZbree7azewtjnTbCmJsZ+t/1YkrxOuf9ws2XRHHLGiryLjWkEzwHRb4KilGTDwHGwvkQQ' +
'sHrkSHF1Nr6Wa2c9Y5Byian0z+Boh/4hCtmIclFEU0YWvcFb1WAJOSBTYMGwhcw5mCRhgaSJlrQK+MNUISSexClaIAMVgUee6lbY' +
'leJbcZvUIoQuQR/B13t5ksVOenDNtPismUjMkcINANH4usCLprQcoo3LKVyW6PgAKLsEACoxf8MphGU9wE0sy90iYNY9jrGiLU98' +
'Lw+bEt+XsF6jsjNrKE2XhfFtkUZdzm4q41nHYmdH1Cd3ZYOO5TW3yAfXJ+Ny8K7ex6UePCTvJwxQORRNsUaYnTlRr9kBhrIQmear' +
'KJEA/FjCdazn4hQTL1dl/Cigk1pDfNp9UGC1NORVGjKaUNjW1y0uLjAjVcp/nlSAl3b9svE+t60KSg8bQMtqX+sXpCrpGfnTGncl' +
'49hy0pME2SqlZfaUZbwNMMRniKZQ8RYM6vMgTmU81SqP9CLN8rTVJqrKHbWxFyKIrGaERI3gscpSiUeQxd9fcp+EoR7GF8NKv4SF' +
'cMozAuI0x/ztSONS1vEOXt1ZnnhVj7GL3eCPMiqwgAWYlCGQyC3GItc5jm8seHOl4A0QDK1JuQkcAlC+qJXgVkkoZXKvzZCKLBvK' +
'OnYvgXQJ7g0o7LlLbqUaGopjVH/zPaPEdS62QwkbQQO8cp9XRn+3q6qrGi7FSEOVty1z+g0b3dzSftPeH78X+AFetuVdA7GhNW6B' +
'GDZw1f4f12QJ31iYoIULmFR6m19+IVLKoBC3FBrshMhgl3BZ365BVIDWC3wZ+hj6dpdg5NMhJbsD//SSc63ym+ahXePQEvIxYS3c' +
'otPCc1++x8vF2B3ANuL8VVgsw+7EwzurpWioLMi0KsF5BFHbs8bXd4VcixonQqytoSvsq64zq0JuQLc0sPya7sl5nF2AOYVyAt4l' +
'ca4JC6aDnVMv1dBjJLNoNkx2WbwN412QaKnkmy8r83RxkoS6xDSU/1DiqKyg7fwujzMujiOR8Q5ONGRn29lAvRoV4ck1hOAHmRC+' +
'yEOxvTWd+FC1OStUnCtV5Ff/QnOq5KhCnkQuafnZ0/jyVrouTmYclDEpKiKrKwjeMQkQ7zz89EojCXXcwvxruRJnR1hdQE/W8i1G' +
'yXXLey73/DnzPa9VM2MivMpSvJD5s2Uo3z5exBeRMFXZVqPiP/qWwMbX3hLOwObcuVetBrmz+HqPGjYAq2+Ay3wMF89LBHXr+8D1' +
'tY1gXcUgCQwGDOHC3CoO63NyS3R8Xz6lgVQ30GqIufLe8qbqHhqXC+FcWj9jv/qymsbHlPudm9Q2L2KVqqNIOC7SLIjBmWMZb+OF' +
'Hoj2vCls42Yavh8qDxUNMlRVTcAoZ28N9YQVdcI20ho9bztxedWccs9YQ/0GKeFvVXG08RiFGOLzxcN/2kTbK6HMhmcVbyUnGcw5' +
'JxnMuRVnMK9zkpj1AsJ2acMkfajSQwuYR7N7aotCdozgOsYvOPGjooK5XPlRaaMKvxrzkcPlOpfi0U4YQxLJfURuCWY1gw+Y1axr' +
'3iMxP1mzdfxlujDu/jbhxKW9MJKoxuqIZsC8hnGXCM7IP9N0v7KcbW23iK2F/D8OVuk2SExw4whktC/Im3lOgGy4PT0ScmN5DDh1' +
'6VcVGDjHFkLZUsWlIvbX+SrGYatIkH/90XQhQTPz35dl+M8NIW+MuuBHgWhckmmD9J8BkSIAIEfDO8cyvtc0TdU88M7IcezgioTo' +
'FamCvJ4K/eKVHPyANEgY2pqq7EFZmmnXiov8vnY3qAmS2lo6y0KfsyUUScflgB3L1+YNAjQIkcAs//F5x0d+Ne94eboOVR/YIQie' +
'K82j4xx4qKDiUYhdOzwKf27Qf+4boUUgxJRxIKqpfBARz9rOieDeYCJ4mvmgiGq8sa9xvzy9e5YWUNAaspZd36LNMwv/EIVFB3IE' +
'YCo6D1DMGV02Ca3Xdnyoiw3oAwLTyDSr0/pqGuxKbm1dvRYecTJ/lJgSnvD3jzzxmJZ1bw+CtBlxqnGogB8UgdGbTxRMdMitOrW3' +
'kIq09hIy0lZCLWtKbBNe9XMfz0yBmOERpkKF3BsHryOkZhJtEqIl/ndTb6hTH/1T1HFNZCSuWieXl7nSBzvTSg2sOIQW/8EWgzHX' +
'O2su5+gZUKpj81sET+/axmeu5WUDaN0EmneKIgcPTJ3DI8oiwQjixH/j9772fVB+f90oE7xI3Ma+7gF3YSwOHCD41in719+9bjf3' +
'0SXSGrhEGvHH8LmjpvvveXsLJdgWRqw7YcS6qxixXrph1O6H5VWZJwnaxYI0nL1xaJfFoVGt4a7olR20Nd+GmtduQK6lYEKhavAz' +
'LYvGczcruL16NUBDJRuQQj0NPEpG8IBhE0evX1vLNPsiCNcdZdG0aN8r8yBJpEgWMgEvhhFmN8fQbq+gB9wLi1fOa6FoMaTNapLt' +
'5d333DNdg1KK9rm4Wu/DhTOsgSUgpd1WG4RF3u1LlsCOTR2bMrvFELaG/ocY49aiyyMjT4TzIzu3BxTul9jinsduBAi03+Mndyhk' +
'b9p7n9MssLE4S11r/DIPyqOi1iXGOcLZvGHTYVTFeGBJrNEV8jfVabOa8DLNSVYiLMaKxz5IVg1urBAlLFkJJZj0Y02AKeEgl+zH' +
'MknTrJOsyC13pTsjH9FXDlyMF1walZyuWD4sPITVS7hFjifWDz+grUZyKu/rLeKQFtyGZOWtEuiPlsvozg9uptXFvYMh+ELIcfZe' +
'KuPXXHcTxTNsJPBxQM5L+UJuqOTJjSDAYhyChhRZ3KKwDNy55f7RP5UVh+Z7tGOpbTmzQFu/zataH3n/MVPv8yMqPEljxLC0V8J3' +
'V4wAzbkUQVCNXYR6pSYi5dUdDxpG3rrq5y74beR6HUfJ4ixWY+ilutdbyC1avJLZGpbMVvNbNRFXMmbi9+j/Y+7deh1HrjXB9/oV' +
'NArtvZWbUpLBi6idLheq3Occd8Nu17g88BkUCoOQREmslESZlPbF7gTmcfq9/4DbD0Y14CfPk1/3P+lfMlhrRQQjgsGLdqYHY5xT' +
'qU1GBIPBuKzLt76lRDKzTFdYW7uXgj6qo5eJ3Do1gdB1LVJPZ7PMEltTW2wVpcb30RrJ1WxTHgG6c7MIAm8xS05P3m/5D+sdPxZ+' +
'zY/1tM6rAjWb2Tl/On+1L5Ax4AYkobxS17/mNfBI4DMOxXq9z2/MHvwufzrf3nx7o50hatp1TotzVZws6dY60Ii2rE2AcBb0B2eS' +
'U+vzx8mpynYLeiz6JZLRImqMdjOq5BBQs8ZK5m67wyTXVIyu79Pc6pHzXSlJt6PlMeEJnZ9UoGfMq5dj++KhLB1X0XbTuroB/src' +
'0XJVrt5/hG0gzBzGgewK00BbYXUPyYjJ2Uzuk5jckHk5xB8uepWao7AqWejfogZUa4k/vbf4+SHCtj4J0Ykh20iipxaTzFLw1JVB' +
'aV1zlKFqCHt9PpGspZl51G07/B9e4Isv4As0C+7phI1M3tHEaaa9uuFkWeqfil2T8GKmELE/cOS2/nTaSfqwcNnY+NBKqNYVqNYZ' +
'/Ov6qBUE4FeF9xZnIeTTvcMEy03C53FwI/NDVnxCe4H5AcVlqwVdfrJamCt9xWpj3gIy9SCROr4a7gd9ny12qi7OFQm2V0sFZUJA' +
'EqJSfMV8aiWsM05+KTIRElkzPEmBSp38SkRrW4dAnEm/d9AvS5khbjrftKdf/L41IsMvJrdV/d3UhN0UCDd+Bz9+hrnnNo6QZmFN' +
'N+zo2LkNsT1hF3XbOV6HoHl9vghlJsD/Y+CJkIbFNsFIy77tmFwY2gRnw713fPnHap+XXsVXO7622K8+3TofkjhI8JTTxNJkpGVk' +
'KtwM+p3GRhB3tttV+06rzTpq34mJipO3VT90qE/u5T3aZB5iNFzX7mtBBQDNBRFAtYeh4khuKj/hd+j2ASpqAX93GdDqne8V6ycz' +
'PBjje76A63RQ6UlRlrzujs4yYoBol3EQfVKMOfz4uST8NHmzug15UEk+FXqC+F4kjOPP8Fy6Vu/AeVjvyLHmI6RGxn99Zq2pmpI9' +
'3IoXmoYYq0wtKnFQeOhAQqXLbDbXN6PbjIJLqAqmvKWggdtUv5E2N8TjZsBhNp1FfZvTldQNLSlOPgoZluaT68kPO9duvt8Xpzq/' +
'NccbdvtMRUn4aKPueG1fyWIA7w4S8+85G1hTggGhPhXv87qPeM3FjRYau6YmXUryPmnkr09FB9voibyA6BTF7MNoYAeh8kT+QByQ' +
'uZQHIJUtFJnSBDMcR+axCS1P6UiuCVEOhxpc1WYqSKpIRXvS/CxUBg1usub3Lf6j9qHRxX5EhmYZCiQyH6pIa0iG+PK3VX7CjFXn' +
'8iGHSGtIbS1KYgg2P5YnCLc+qLzRdlDQV9XBDgmCfWnHj2s9btr3INcKpogZFyIkgqWb6UltIrIA/oXdliJVIjtQ2vfyZz1Y+lkG' +
'lcFHzOHrQKvowmXMDKS+nDqiJHl1MEOpeXXQwi/LjmrAKm5srHDBCLPWX1APjI61wOpIC2XCHsqo6HFR1XMtqhri+Uq7BUfstPjy' +
'3luJoir1uXFF9HTDf6hGztApXdE2V5GawPgfYDG3I59TWGKHZ+1eE/hswBzctvODMjUeWhLIQdk/D8qMeVWYjpQCYGXhuBw4eI9y' +
'QLvmR2AugF9HSE+zLL3b8uKdLsdd6W1ylPUMvqltx+xDwniEaWRy8PGSM7pXO6m3OEH0SdREczSR0sYU6w1NBae9WP7tLG796Hgn' +
'cVGYDM6I7ZOe/03uPb63fdbp2uT1lqQzrCAMCcUwPt4d9OMN6QvA3rEl+SOlgYPbz81tUdgm1BATztHenWyPOdubyvbYK3zGLvpC' +
'HeKnzQKpdmIXhAwRzsIOiJzYlH/QzyYgV3v5KwTKVy//Q9LuHfhx/fK35QWOn7LK9zvue1VZQwg9Yn1A4cm9UnD/r/K6fvl7VWBY' +
'xAooyjXwD2CBVirhmn2C/TKnWT8qqnXXsOdjyj3f2z0bV7Sg+31Zvpf3WvnzvhSpmoy7iFT0Udh0ZAoIkcI10CBKy31xhEfgv7/Z' +
'3M6iOfZaATsRTl+vSnmgyxASrg2vxc6xU7vejnT3RFyjyDjc7fDIRTN+PAsN7p33xRE3HNh5g6YT4sPee+e8PiN9C6U49I3PDIwI' +
'T2VHlJa2PzVP2uEH8DEEeESkFr5HJt4NI117YIxQdiHeGSh2sNoT4QfoUqiC9Nz1hSOHCuMyxYsLcSnthW+iihrM1MPEd4Agg0x8' +
'B9wqJNGEmTOyq8W5+ohz8T532oddiAaFBGBNkK5Boq7hxAjFECWqyUw2iY3aX7hr1JmoHavZ5/5qV0ddpYEfBX4I2xnrZGNtRV7R' +
'/uOemO3JL7UTCUslP5/8aPAejACpi9GEDk4ECAt8ep1ZHwKkJd3wanXr6BNwnIj9RwKCHLEiENOgpyi986rLsqy8+nIu9rpcOIQX' +
'11jrm3ESPk4xuQnX49OvqdNo1vUcGJswDHyg43Y+J1HPIYgpjUDacWihjMnr978q3ueosDRknVraJ/0ypd6xLgL8wb4GSYVu1ESj' +
'A45YRY+gc11q7h1e/gwRCEBCfc63Fd8b0OGfyI6ZdqAcDqqdspPlGLItDKpgCoGzydBjoVJRFXWTcsxKhGTyFRopmBif8/VCTy8E' +
'iX8A7fylJvJjqinGw1UYNN/kOYdvQkobLozEx274dKj55jHYQYapWpF0KjnOaqAQQKRzX4O4vjFBpIynVLMYYy6XFT+u9OXfxejb' +
'sLVSriN6UbEhtDaaxUeE5+R0RC980m0j4v235QWwhgWTPnhELi3t2EyCA3hHaPmcXPuhq2Ei/A4m/WF8R14VfxwKKQvjwM8CP5ZQ' +
'+3YUUzKSe4FOxlBtaGKO94Z1EtNPojacTFQSe8Rc7RE0wlZ7jndelit+7+X1pqxA4jqW3rbcQ+7DTQEMdMcS0xqWg6MS4pBEg6Bl' +
'55jA0jA/2U9/SpMe02T+HMhHzEs/gwgyTbdxb5SpOrkkfG7QUo5vswh8Bru+DTjueUpIpFtRtyPrT44QQJq8TDW0GAj+owdnSh5S' +
'AlYj+l4T+rfk1ZJ7t+eqfHj5SwkpIYGw8Dfer60N+1ezZc6rtbldL/fMOlgeiz9yiAH5EnLH3HtZk/oD7ZeP/PnrgTRhYGQEGbOV' +
'fANzjjHN7SETmH1tZzBDpk8tgxkSsyuqoQG+G/GihEXwPfWndXc6i+A2iPE47DAUd6MJp3cKzkUSqBHT5hYvM6SlkgScX2uPpYjP' +
'nUzcLok8vwb7MAy40cN4cG8J0bbc3YYICLaE8GyWDbY816ZtrPSCZrsa7pt8Gq28J/UXGxy+RkRLxLO7P8AnJLSW0cfsNUkUlGFn' +
'KTwES+EgWL6CyppGAb4h+YGbrWuY8kS6G0TVWJ8h1kRkpstc6uCqssbe6p6g7BrkgrmXTeF/LasKWmnsyCoqqlkjdyu1k9nCkB4v' +
'pYvFRwRQotRQHH/g943Ieyfsz03Wxi4lo4PGRSjfcnaya7YVqagPEAAInTVtzAKxbSlgI1Zk2rTAlG6+UAaAdMS2sBDbgqBUNLYF' +
'jEnob0GUS9Qm6B6AKyKF7Y8iyM3UXn/d99AtH/GIVxEhrvo43hn20K5xbLbSTLWgmb+Cwa85VfurNhsy1Yf560bT5T1RYZOWvQot' +
'T5BkPZqF48O4BYHGYKOh1igKD48DsghEDWaOhKUQTHjF2w4vWbVekhGLNpQTHPy8G5nLjpausmnhrTYIn0oxNStoazZKdjxUrkfW' +
'eqjsDjPW+lhUerOjvufLy7mUe2rND5eKF2/rXbm9HO+9fH8ga/CqKuozMNDy5Sv3Vfny6TXLWJhSnw0GpZ7xCq1tUT18WAALGvtr' +
'JNax9vRo1C4ipn1/13tXMXKs8NoDBBkS22iAn9t6V7wvNToQg0GFSQoVRuIKX7YitvRvBeV6yPRezaUnXj1DahYmuZVkdBJdioZC' +
'H6mVRlwK9apyfMNZI5jGWoF4RNtzYyXaTWvHa2efR6DDR9GxuMJUk1eRxcqhj9WUTUdN2Xkz22N1iMddVl3aCO69/YV7kH0IIyS8' +
'W7FxTLzyAiTVMFdhB5l0bRWdiPFqEL+8E4g8+kBolEkcYanXQRuZE6vMJFiZSbQyc8OVGeKVWRuwnLy7Vl+4a1gECHKM8HJtSi6Q' +
'xEWDHssCbgRzZ5OL/gYXoxWCUewPk7awoHYGInCIKDAz7rPfuP0T2nRAcQxVzAZihppz8ycDjMMwgtqFeUwm70Z0JlLriOGSwjMh' +
'8GFajEVut6kuaMTUJIhpsNDvwfqiUpqT/qGoy0oe9JJr6u2pKuoDv/ceiho55o95ebzqfGf6qflsGTtGCGFquxo+3QPNmypPgebA' +
'z0bL6qRlKXFfXkzGbZeNyuPs+9XkSClEZ4eZP1vEY4mRLDdnPEJlbHTDRl/MRiutmn9ZAP0tFzEbddjcNUazRsNhn0rDcTkHFZ4X' +
'bfUx+XnSRIYHAXc8+pHQ4TPBBL3pa0itFm7fobYVoIOEuoE2a2QN7Hic4Hnb8WpdywWL525Re7RgKT8JWVk6M1m7xQ1V+LvvKDEd' +
'870FMjGEmNoHFTcMr4gpKTmulex7N66cmcdhA27F9693jDgPGuUHLoXfS7CrVsq8P8UfTBRsR4R4Rl0JhrWf8L11iLXSW4/bOofy' +
'L1pXlR/U8P6CG1QTaIxMkYJ12PcO4Cqvvdw7lA/FITcSlUtj/i9HGfMdKjSmXzWNGj02+d0K8sbEYG83roF73d7z08mrFG82Ys9v' +
'1LKwgdUIT9zIfT9tJI2ogdaohucjbOhyN8nU3pdo5jYmsTWbih9/MNy/HbuxenimjjL1jHSEzShq9WjqqXNsRP1MVxPUeeb6LoN2' +
'eeckp+m92pXeav/y57ouViVsWYjp6gs+2q1akvkAPeUonfROwYymhtOkzz4qyy/UJ8+0T8RGtNG2sKaNzWkU0rJzIxJDXAHiFw3u' +
'D3xfenx/LlVeyc5jwbXOWepa581CVzbKaxLkGfgu0tjH6P2Q1wf3OfnBpKw3lzcIjtKykPa0yYw2ieXZstJEI9ppz4reFxyg4h/m' +
'Xtop4gcNWcg6GIlospyKo0xqti8rmBw1f48ZzUp54FiJ6fVOYH1nxMxJkA2cgGwggX/d4TIniN09nSHsWqnCOv2MDXcjE4xSTk8Y' +
'Satt8GRLUueddp+h4z8BXeSq2BdnlF60yW6scY/0cc98kSjRJUUMrFqSEgxBDrl9y20J+NrNy/88Fk/6V9HA5cIEsUETRII/XCaI' +
'zRMjEJcwUBfCZmUHuG92mNwm0eNcoPCUiILC2dymMGyaAwwrlXnXOZZQksyKMKrLKAhunLEc48wh8Fb6ab9oGTkcGbOYSMV1p/YK' +
'vb43hTEQpN1QWCYf0XccWW7Mw+4IXtVqP5HNs9lc3bbzFg9sEB/6gwNxkRelYpB2rvAR+XGjwJlZIPn4c1ffvBbjdv82CDrR1+GY' +
'CIUOKX5XVse6LZdjWKFTMM/rU36G4AFgJCk2VV57q0v1UHY6QJwStOtgZa2Dlb3OaqKTIunBjUxFN8K+kdKvNqPY8knuGsRHj+Vh' +
'40gccSVLxc2kfCzeFHguaM1PuiNSljreyhRwP4z2U0ctD+3UyhTX56eOW0abcLyn2j2T9MFE5Tl0qsjr9m69lLu1oEpDO8rymUng' +
'bWZu3G4QqeWxaTsS4gG+y3F78PKJYd+G9sIlbnbidRJ6nSnFhGi3UnkDktYOWpg/gujz2ndU3Hcz1cVoGKRjvLSqmJmvLD8umW1H' +
'vfSQXNg1or7ndoSMtHOsqvKxjUV/KIu1+059OdIN1+4J4J8lhxiOO0i0VHLQTM4XDroJmDx+KAs+ciPV0+FFw+nw2vaJV++u2RgL' +
'Bftou3TsgvPEo+0BEqMn9fonh5raCTFTNZlji8zGbpGUOnb5C9s2xaTQGOklV81eFxK5LdS1t9t9+duiCQN/tUOV6TxPSvXwsRPi' +
'WKEwtXjGGgy+C7Hcwa7KfBY78dexvhF1PDlQtPNdT/7Qv0QUGyb8zLNlHNLPjCebIL6RT8vox9X+mVTWi1yclWahqSKs0W/Hs0ze' +
'No5cVUZ10cpOQ4b8gcrShdP1/Lvud7gqxZKMpGJ+xgBdmrkCqZxx3f1eC91iLt+CEQXiTmPOhN4TUaIs1ljQp1ah71/jwciSia0A' +
'60OvUscMGQDFiTCWfX1Mhho2nl0skh77yPuZN8cfbo99JDeqb/4TRKYVkffWSzXWOEsLRulWBdRe5c7X/O4RboWsma6h6XjH+1mv' +
'J7/VmiAA7WotDEeIHB/GCAcifK2LptIi4iaSUC3slr3ORRCNMGY3OoJ+AuuH6niYvHUGj7epa3CxOyMEV0HgR/gpGtyogXPBtodF' +
'kSY0RkXXZjpIavRA0nP7PsQ1aH1ML50XFEsu0dqDFooo8DM/TAdIyw3a8kjRlkeKtjzqB+1ba9UACIxA6N/hs95o7mZptKDrifJy' +
'LzpoP3TDZPMqFW1jjxVh+R6rK0IPJF1T+4V8DEV4rCTnOuHm8G+JUdFQM5DXWfszY1duI54Ml6w9DIwsa29b8eM6r73iuNoXR77u' +
'tqQ0zGnjY/pCDRCRXuHTS5r1Lq5c4VO8Uw60O+LMGY0cVxuOqt/1AtfJKd1U9PNh+aQ17qapXgNV+CLtNEwcREZ9TM/ids86TiGM' +
'lh53BoH1OVwaZ5ABxB0n/I4GJ+mGMWargdEVoQR0YilU5jh0kjgjDPeWHpc6PKOjdhiCEcgwJrBFo3JQB0h6LUgKqY7EMbEuLxVQ' +
'tAzZCQwlaMNWLFzhT57N4yC7aQX3hNfMAw1MFIzYGmIXk0ej489HiRKyBVW94blIrxAkFtrmclVQSgO+XiiRqjnNxkhlja9bTqfO' +
'cfwoRcwdDR524JfpQMox/lr6TTrPoJx37IXwGZoIjAZgFlHMc2gCzJiOLwtdFjp9l2UNDAPPZ2qZUZaYaxt2qn16qqvMyMaow00b' +
'W7/ALSQUb528MipzAUGZINCl7jzWn42Q0DrnUN80jA3RrDWNr3UjdVJzmGHaq/Jxb8VpY80vm3MQWS5WC87Y/Obd4IEGDX7MWfYa' +
'oG37HLvuFGtjTZMRB6ECfd15GvamkbfY6JDl0DqJx0hmWnTI64G+igmo9t5SuP+ZH7sjp+DbdplUzEw4FsSyAdLiUasMQs2xy4JZ' +
'oi5HxtHUkQ3OwnDG+gdlyi41b7apUD3BxE25LVEtWL/1Qo3KOddeKNS6MdfeKNaDadNxb5TqiJ1MdT3U5NvMeKWsCawdl0HPTtkx' +
'0lnummhD8Wb9cO62qTRz2Pb7nxG3PQOvCYZqaYNjVT/z2J2rw5Fph+OCsEA9uO4wGzx3Yy3aUjZM5/m17QqCl7eCxCx/OgFbU+cr' +
't4nBgqs290Tjc0hHhgKItFAtPogxmjOzxHxNeQhG7K9RmwMuvT7c+XV0OK+nUrJU/LkRLN1FGaPeazZXKllDGjPv4QiyjwEUMSyr' +
'ukwjn+9zg+6gjepDAhUHwYK9CJqIjljQu3VlnOiVkQQjjegiEtsA0Rc/vfx4QXKGC7AE//GyR09wXp+rfK+/gIS6/34M1L2TtSZt' +
'sdb83matYSZpDQSZS97d14J7Eul9jlCMemW4czpC3860Q15DUwIE8I14XcK1/V4WW4wJotbobFoNJMrUpRPj/F47Nq8REGNlJtdw' +
'/vORodYazWbnuI2Itfb2vNryaxBdIWCl9S8extaFpMF3BS1IveYHlkKFL9w4GJ80nQVjUk72pemYd8YKN8bhnqebZmBmmoGzrshg' +
'yf5NBps7x6q+Ihx3gListWyYA2TYO3maAEDdchcMbMhubbfDsxpFfphCXJ/BZYZpcDGuCvE6QnbGs3hK0czhbEH5cFkTjzVDX+8U' +
'ez1leIW5I7LOzJEk6ylSeLOziMiKmrVbP0eExqDb4fejvJwa3FChDZnK1cU6kimg47WVrou183UxTNilSArOGAwGOXOAZ4z+fNcG' +
'nyOwDl7XSOAVUYYu5nsnBJ7ACxspvGQBs0XK4sVaabxOT9RSK41Xc6MTeD6E+NV+I4eqHmV/5ERs1H3QN5lRXWHzQ8dDFCCCzJmL' +
'2C2yiv1v0vE41vewkNhUk4H0NyqqAWQfIWP8xBULkx83eXHOvW1+fPmxgoCjjj2dYhzMnloRXsxBIftBoyHn1QGsh3V+3MFmh2yN' +
'm7zKj6uC78nP+RfC9lfEj3AHQNt1UeUvf335i2TwsOnFf5/zU3mUBOP1Yw+5+DdSkPkGdBH5x3LfEH6vkOi/fpytSogDQdEvSlbx' +
'ZgOQoLLK5d0qp5uG1oWxRbADQjoHZKa891aX4457lODq5R+rYs3hQVUOgD5OfKhr7u1f/sehOHKdxrBFMfkNpMkq9pLwv72rkvyX' +
'5yCkzzJQ60QVbXumlFvq7ybxlsiDBIzr8uezIQmeIdfyVnoOsN0bBCnu9ewgNlYaKq2AoIKf89/ydcHRMlfkx/MtZeyCk5J+pfoO' +
'sJ3x9foX8BG+PZcnKItHBD5NY0ZtFUTagqboLOopG3Y2Kkj0t3ZOcXtRnLfjDtygIWv3BOkBvfNyD2Jh4HvfzPhxi+FWeX6Sf955' +
'GOk8Vrezcpt9+Kz9zfUv/s1sg7lR8N9nVUDkWsMeaJlbtvsSOKjkrKMb6rsv97Cx7fOj7z36iPe36JKNyYOlxeQhnGveO4f0SfSr' +
'4pjzSp9EEI8N00f/0O3pAw+ZvGvdmcWQ2rDcO24p4n2cH9NZnLimyOAcGTlFQGwhrqo+UWyfH7FMIkuncFrc4oDDhhRMfA+/wlS/' +
'hhLAyGapD1aj8iaT9z/O4OCC0F2XgqR/LGM5OtFVYxk7x1IauXpHdEDsRZawy35VeiCTVHzfh+TRdq/UBdOPxttHE33fGRwE+wVT' +
'+f7z3rcfou5VCxvySu3z26fQ90Dke+wh4P+cxWEcpa2J8fgqkid4YqAjXOHxgVMluyqTHH0kZyyFixppJ7hRd4IbdedM47pDaRwT' +
'KsmRmjEQ+HeY/ZJlk3ejgFlMIk7k5DYhvkxCZ/S74/hL1Qc9lYdDvr99GoMswbF6wp3aYF4R8iTdiZxBuleicIXjaopurK40Oeod' +
'6h3fnJs5iR39tntmwl0hFnIWg0Xw/68z1JUUwgG/biz0mZgL0WTYqwz9VVus2Wv98gCjNzLb7vI9sN16QNYHGgIk5XrgtWfT3j4W' +
'axK+CzLJ3lgiyDY/fHW+ffK9Z9+DdHhwqI+Yl1s5MaEaBepO2ihzuO9NvQrsCWAQqCRD1jNegbt38u5Uv/v96w5FFzyDUhoMINHc' +
'JDvG2sDegTXkWf4Rxb64OrhazrzSR7nuGWW49859RDVWEBVzWSgriCvksuaxwwJSOCwgYCmpVTx1pYwfWqZxMu5Ag1bK8pgMGhEY' +
'd+C2lbJc3jbJA/AVWinLY2zDkbJc3miFqfSxkKo0T7w6Y67AdV6fi2N57234KodMV0CFfyj3a+AsqMon7ntHXpxyYVlUWr36kOuK' +
'P/6CV+tbmVqXH7e4/e18j0MyPWMLdCZqtrMzcyt9CDbT5KNrJSLE+0Z8k6EkrJCd/1PoCFNwmU3BYgv5bvvVBNTo15v4xqUrJEmn' +
'HqEpC5SRMsxepS2s+tUFDMNAAYH27eJ4y9Qhjib2pwAWyiMsEd97xj928EdLSH4KYMt6wlLGHg7XH2Fr0O615EYqBffxkeI3tdgO' +
'ODJK7KjtoXahpGy76Q1c7WjfKOFuW2/X7k27Tf2NutsTfVSj9TrFyNA0WSe/6ScQV5N247NFW5ZHQBu+Gbozn9WvR5lYfGeR6Hni' +
'CA4aTDzMT9hTUGOIhKLdaYW1QF2acBhIxPiz+hXKUWpZXPVKjxKUqb51X+UP/aaUt2+8La8goTikMiq2VX7vRdJ0RywHQEJcHre8' +
'VsT6D3l1wOxGxxITl3dsxXv+WN9aWLi9Lp7Bgb3co66Wtc/RFYVxAH6Twjjol4O7APJUrZrwi2V+XKsrkU45A6Xfmzvynj+O25HH' +
'2W0ynCimPtO1JYOR1bklj7besInxoNaObLoRzLn5fjte544gtJy4C/tV79VeMqosG0Qsfo83yKu/2uMdujaqKVGe+GhkS8D1E4k7' +
'dp8GqZZcgmoc+AlmxnMGGbml1B6LiFggpcdLXDvoAcB1ZlMuObc0mIRuQugwuZLIofmGOJJDkUzmoBsfjuDbxvXFOA1bZDqqc++Q' +
'n1/+vC9WHHOk5R4y1kDwjyNlx0PJDfKyvgCPaB7PY3BnkOF9YbvYmQhqQhjOfLT6ItLHjIeV02Ehn4Z8PyRb9YC9NOHKAb+eIoUG' +
'OYoTESaeXaN1XZXmUUyVKaIAplYINV1NOpDSXac2AW4uZxu/kxFLDHvXR1kqlsLCieAUQ0P+cIDiTVPkr4an0TV0rutXsEY4iA2l' +
'ckw0IpzzwOekWkaWgFS/hFUSN85VGyJwOcBW0f2yIWKsxIFP6xHs+eBWMs53w/CAzqznUy79f/C7SZyDZgbwlPJqVU75pSorboHU' +
'T5f9/ivvC++bGfxCkyhk3H385VeYKph2dR3jUZxJZqDWFNcgWDzEAr6typq/BTXu+AN/+5BX61xjge+bL1Wx/EW5h6yS38FBmQV8' +
'SeE8G76MA/yZLjYBz2++d8V+y3xNlUzYVLkyNjl2XvHc76pl8b1PHoMK8yYZR4zX5nZQBYezSukdrddCwIFfJODAr7svPGZDJrqW' +
'KoJCKuR/wa9l8d9pz8q3nnhCvoWHxfSzjc7Q9AVCCWANCEdP2vS72qPtSPkEcbmiMmJy79QozfHOGvF6FNyiyiWT1kPuxGNUmVQ1' +
'Bci/N9iU+eIfrNFzset86DyvejWZyMGvlH2EZwc/4dT8eo6jWWx3NNRo3obND4+a4WpGLaxkP88eIMwlsmW6rCw2jk/m44zomIzi' +
'YfMFbgEuWTnKbA2sVSTNtL3DLVWr/WSsecOcHnzLXo1bG/v1CQRmfn02/PWx2vVfX9hEtc6JtAzCVKTfb9/ucBjaunHM2SqMzeRR' +
'UxTRpjHliU99okpUCxOm1bFcvf93OJamkM6ODq43XrgYIRTFmc8gqejio/LGGp+s2SypX5bPY9Row0B9M+NVVT5iklV8pZ97syBW' +
'BK6YONuOUhwhUuzR06ZJFHSWz0lQDkOHROF2EVW5a4pfwwvZDKBzpKhjWZeLqNf+k01eFUf4un6IuS/KScWCWZO/bQoSW4xL4BRT' +
'Gtk2gP++uZDhph9TcJK6isE7wcgIJLF7vuK5Vzy2FQRA0iiGrZWPDmHTJWu6RU0QWu+99QXsUJZdCtTFKsc/vGMjeQ4k3e62SMYf' +
'FRfS7Asjz/FXHeOtfbxnY3F4eturOPmkb9ecU686pq55u3E4bNy6WpbU5m18igTtsbqqvvQUtdacBvUYOtoAsHo4AaISHV1q7mq2' +
'k1VZrbl3ujwBxJSfX370JK5Upp+/PXKIM9vBMTExo2dw9eqn5ZjDMg7osERnK/s0h2XrrOw6Kq87KdVBqcOlxYGZH1dgVlrze2/H' +
'63PuC9g0HaS+d8qPZrQUISdE78RRmYnov5vPEx7xkN90fndzqjXbbNPQlBGkX16RUTCBfhGR16M2d1jPXdu6vatrh0mqX1zQ84ds' +
'Ir1tXtPkOJElaYssGUUXBj7xYDrklp5DaLXjhc1OWlaEyQbU8rKoDyWkuSxrSJ6QV0RKJBbbstzjpMnrU3HclbWmB2/KArzVOjS/' +
'vJwrCdC/fX+peVVs+YE3z7FW6Gr3q/yIZ5/vQTQpGD4WvvfIH/KvDidp0lGw6S8RvH+P7rNR+mpyJY9ep1nQ2MaVaWFfF2RZgB8/' +
'+4JeAf+6u5u0o4+h1Fvxnm/o3f3GcAB336AvSyTOu7VfPoww/yuYDuQIvfG0Rnt2j6bLEqKxR4iG7LELpbHfQNFbKHgHIFH5GNOp' +
'tAdUPxRVb7R/1i2eWv3XvN2GdYvBewUMAa38Xv/2Mr+dnUXFDvjcP0F/RdwXkjndNq3O5hAaOZ3Nwdk0xg0y0r8xd/lsDVpF1Tug' +
'xprjkNIPQa6SXtlPl1fCWtiOyJqGppvW6Z2nKLqbWStm83Vf9t1n1+yIullYUnF32IT7nCXG1hBmE6OxsIVhbG5mM3atzz9xQ30H' +
'EV/6Oapz2Ssqe0rCWZ8KB6oK045AGTsFZ+uLMNxGDW+/dmYjmrQBUp04TD6GeCnF0q5DqawCrlRljkZxP4jc7cl7I5uC/aW/f3oB' +
'IyNal8eC/FnNHMCOGmousXyXoJCdkd9bHYTqtNNCglBoVStLYKenc3Tmxg7weZ/5IbruDIP4lGmIdJyBSAw6yxLMxYk8f4nvnatL' +
'Pnn3OjUq7FKjWo9OgKJi9KPpC8AQoUMx1a2dbkEHUgXaNOyAsIMArUNe16BDAGDf8r6C4gxAVYjyKior2Rx4uc55ZfvwwnRCGC2X' +
'Robyub7i9JWqoHok24XobYREKeJBU4LvY9r4iLLPveupbNS966774aodtyWCsm43XKtXVFb0yfcYnFjkSuzQX4VZaYquReHKNEY7' +
'nchsV8wytTonwvmxOFJQkjEZZFTe+nLa83uxeCmAw3cbWfKD963ptxNDN8IyZ2+5swi33DBr8dKMW9Ydq0sFnpHlbkrRq3EviTqF' +
'd6k6IvBdD01rIKL1isNGFRL23lVzKrkxLJRVs8uhoiS1pcm7MdTJhB0DQ0FihYMJ0UjewAmRdtPaTAcL6jC3qHt6KU8ygcamiBjT' +
'JpiG++quu8yPW77n0weAyJizU9yCXQjvege+Le+9A19TTuJyXdacgvEQfXYuT6UPneegy68tikj0ipenf1d2xSQ1IZHOOdaQ75LP' +
'FOh30WcK2XMeWy5TLPkUyviWKT0JbFjwaJ/qvvUAx/rYhMG0it1iuTsvnGBhU714fA71vfeR/KCAfCJvqu89mgKp1pperluLwPIy' +
'X1eSR+uQEytduo45Yy0DEDh3p57oyIxlw8b2R4iveHwOdZPPI8anPLPJaHzV8eXvKEiICdGTwE6PZhG7uHwckV75FBfhzBHX40Ni' +
'gR/OA38W95JRd2xUdg8QIqSRaiz0v2T3hjUZTZKaI8qph3pXIlK78t53av9kPTJiY+hapBdzlNIKOdhCaC3frvgPfF1OvPxYlXtE' +
'fonl3W3N75yc8VjnK24OSEPVa57GYsRShaez/BtZEsJwTFWQGzKtLmrZwF83WHlKzwyRn0VcodqhUXtIaNXdZS69bH7tkIX9xETi' +
'RdEW2Lw3cvqNGjLkeQzn1oilPW8MWOb80DDPNCfCGgQcBGHibPPhoOXHl7+aCEPJNfVvtpwL7KC4j8YDZvMowP2BAvjcqMGBVSZe' +
'Vn7yRF9HzT3BoPFvKAF0wvGGsWaRJuK6WsekXTDNnRIvyQzuekz4OHoAAULglSuEvu+iLffGM5GRMhaWH1sBrXiBKQ9PLz/CJ5Yy' +
'RCerYMzZBnAHrYg47VCeiswr6pJMYRYYV1Gichq6heKmqotvGggwqlOLUxLSas8f+LRc1sW64EduqXNwE4xW6v69d8rXIB7lW4Di' +
'8RUkKyQw7UMu00JCJTUk5OcQvYuk6BxJkOnN52wZrkJ205Ji6YQx+dR2SCokPLfpdTNQV7J2T2TeZ27rPjyqNMD7cgA+HSQJlEbY' +
'qhf9kCTdxgoMCldSMNx8HgbI+/uaaKpy2564zeebzhtPEhzEsIeYvqWppDSlSwu4lLVNTHQ7nEFsc1Ma4A5AV6U9RGxUzZUIMNaa' +
'eekqrHXqROYo1Pt/LoujJrGPYymgBVGPyIUaBIgPAvcnmA2uYaduB02YH6ENMUlxm2lfVx+pu9GuqvQxr6+XqNPm2ppyQvQyJ4yI' +
'6GWTm27P6aiJTD3sBWC/fWPthxC81JYB4BbQKoFHwbbBkCSgKTw9Lg5sx+GACT8CY6KdULHjO2YNkZY5p8DA5vh6mW6PsmduV2Np' +
'bIlwRrWOR81T4rC7RmTV5kkY+fOFDxs9hKyCTwwH17vzbkYHOPx/O5YjNqZlxWtee/VlKbDz4hzvZHXrCopQJov8IJwk8ONngPHO' +
'D05GjvzwDYwUTmoY0DusATN7PvH+g6XJNuczEiaqwllLVFO3RBJgojf0pvS8N2iQBfS3umC8hjci87Xg55CiC+uRog58tePrcrpC' +
'W9XKMjWJu2BqkgXulXV0W2w5ODF4XReHlx/PVbHivlfz4/aS+96KnwA9suIPphHClKqYDrZEgCDigoIw7RKrEi20Bz+SIe3kT/nq' +
'E4KvBVVZNl7SieLJR4UrJq8jm8q31yxnNJ63I5+l/Q/OiHmf9ikOUiaGqJGCpppQ2F0P2pfffTH3B/IkNIdZSPg+6iXzP5b+OgJh' +
'KvVn84+UpiivvHeCqD1Mf05LwMtrQs+se8wzbsww++jDb7Ggsz++9nOkvpnNbewBFKaQgQ4zuzqgcKOR/qIXQK27cAffq06Hqs8M' +
'VXx7n42EQtz1kAwP27TvKRkqC8ppgmRZYe/QtCU4bWD05DGGzwzeIKQ4YOcruBNVm21g70IKck/HpRms8mVxzmvM6FmvSsB1WHyU' +
'TtgmZzyKHNH6SxkXixqi0eN2GdaVfLtHvong/7POWNNB63ojmU1Z5BBOkEG4P6sweopPlz96pyo/l8p61hhi8aRclt2GlRBOt9VV' +
'izlNyVo8tJJx6NUOObc1pO5pji+e6s7BEfvGHBaptiO3ejmwJbeXilBv9SRLwjcnnogBrGBhFgkZ2Yh57kDN2KBJbBReBJZo96yd' +
'x0lnSW1+nMoDgo5bkk8rX9YqT9aZ5nqRQlEi2NLS4XH7POQhC9PWvqKaUmRwPfQX7Up3IyppoG3jYQvhsYmU96hT+DxXBVid8+k+' +
'fyj42bLhybuwpqjAy1/u0Uydo3Z6KI/IuXvgFeDSfDhw+YHXvnfID5A2pVPqjLWNCC2wnYwRjl1TPEWjLbCXfD+mbyxrYL2SWK5V' +
'QX7VeuVUU+rVk+UxZakuJkH9t14yGXS81SvJxheapPaJSWqfdHjcrms2tNoNuxvucuVlPiRq13P1gveTr8nxiUBFpFRYozkD503H' +
'arRoHTuMhwmTsfRCLRbqumVgASuMy8Tias5srd1YV1ugnMlZriGVRr5jNLnq/IGXyvo9WdrR0RwJIGIFo2pplVLEUY542FwDtDi6' +
'OJTN4ly9/E81ZODyIpvXgVeb4gCL+sCrZii/A2AL6ILONAJrW7M8FyfCq9e01QUAbp0FKQB7wAB5Lk7/B919A+4+E8lw3kYG5XZZ' +
'nnefkn8nDFVg48cw8IwiRSMI7UdQ8Jy30dXm5MynkaXQ/IHsYI0MhB9lSvgfvEpfkW5c1YigzHJ0587qzpVMPEMcweFokMiGVyf0' +
'kNEZ2wMSMSN22ttYpl76tl57P6fJTrhhCGubaBZp5iqaUtEUi7ZRvJ7yq6Su2iFmJQLS14kB1+21k9k5TnURQ50aLjhfn5cuduk5' +
'gcQgDALQbz7Ps80ScgqYUm8qpUGf8o0NiIQtGgazsVDQpKCENkK+DFLGo6DVJ0JuEjqHuffXFb8gqsA75cVTjr5nkIw7czruO33N' +
'yIGgu5RT0jz0S1G7yJyOTqeHzSWN5vWJr/m0zquq2EOmCjcoFDzGjRAKpRFlty6ruoWTgAxat/XjDNGQv4co3oxU+gDmcp7jql3o' +
'5sx6adgz67HMa2P2fTow5/9svvzXWTDr5XjCfBjYIcZ8tXhE4Rj3YwqnFBa7faF/MSV4n5GvG7/OO/zj5xi5dd4V06nYPB/K/Zl7' +
'cqYYFj5xhCPYEbwA0JEpmfqhrbfUsO+dkbDTKnELRaaEb6QOmK0+fw0b0xfeVI4A1IEUZFrT5Kxw5bS8hV7dwZMnRBMq2psaiQy1' +
'Cmdgumw9q9VJ8cTruG17rLJENOfOfByOt8uOIP5ypj2MXhX4F6uZFl0zLQW9I4LFpmJ7/0iyT2LGcwgH8bCJLG0TPUy9BZk9+81i' +
'2wuvaL/Pj9sqP/JtfoA9q8cYZiK5M56uQ+CnCy16SLUwt5XQiOEHRjdtK0d0E+B7vsAyKrrJEKgcpMaKhV1QGm8rPjHi0mMyriFI' +
'EzFWbhz7B8uiEkpGvU7wUyjgTokF2ZIqbhi0qPOld0/DNrqOM77mWz6t+aoqNsWqsDx7eBcjkriXS8QfIgMlcek775RvASJV5Q95' +
'VXOIcajyU3mpTX+GkVlIJTCCoZk0A8og5PCdFVUgMHBzh7/bsqED76QfsY4FO3/VgqUPOsLQmSSSkQBXQ0JcFJORwJptSbH0wik0' +
'IisZvfIc3AZRaifE0wRMAXGduhwHBAckC1zWj/YQCzc/eOhoR8Natcq3ZX/+3UbCbIltIYJMQBijOJ0wkGn7Egm+iulGiL87MSlG' +
'k1qLRoNNe6o5d2sjxfhME+NlPFoY9IA7ZaG4xW8jF/GiKWFjH4Uu3sZstrmIXQFM74/FQ26Fsm34iuvZ1HhDgQHgT5WHbVMCefyx' +
'9JY7LdheD9xJpVNehzHLl0opgCjxDelBbk5zda2j35fV+73d87qEFNAVYDX3fAWoD5sBVcUg4zmTV9uCjzldcLJGbt7TSDCRCubO' +
'9OoAXqc993Xxu+8LQXb4vhBch++tA65ZEhie+b7A1Z6i5R1XAuVll9fhilkQaYJHBbZez5uV9Om7znlQnzmYl9QLGnb62DChxAJ0' +
'm4c8WneiQwygO5F21/n2UqGQXnpltczHUh9NriXzQhvhCAPhSCtWKsxGzMq51CVTSjMTTuQGUCZMT6w/b5OBqSmrJWD7wjZbJSH7' +
'wui6sPy4k1uNoVoBz7syRB9bNtoyrL+uh81nseNZ3Yuz1YrypSGkfe48sHTgVRz3bYH1KefVDdgEtHhUcnl1LQjNccXEedO9IIRz' +
'xJRNrKdb2oRDMtbsPVZUZyy2zMAtCnvKyFh70FLFi56c6x0kPZpnmc00iDVilDLa3qRzlsSyQY6epslWi60Gu9oT3/NPPVSAreB3' +
'4Njvj9q9wsXQk2jY9t3IDWCI1byBWWH5TBnBZ4tYXJsbVgKv0wd4jfF4EUuLu3wE/s3UhwhngfZ8DZPfrohW92Ej8NU8S63dKxOG' +
'3aiHYamFwuyVh/hTbm0FO3445FXnTqCjLhK/CeTsRE2mHRsBPNnWoLlhg8S+fTrvEyONlgVD3qcuS+TrDJFXup349mqvEzPwL31u' +
'IomR0gISWvEBfVgdplc18OJeP5jNRlBGlmjxqrwQZkq+XjDlKL6CrgFeIFAntkyVXW8L9rTQQJkyq+YoNxnEQshQiLdS43AD5a43' +
'yM3fvW5Hd0bEpBTW4go+mUZ9DXbW9FugkR5oRvtIHC+6hfPJu1dIx9PW1DcDfRo4n3k9drLZLiyPuAMWTc9r3bGTrV65iobpoOJ3' +
'IwKG3DJrYz0c713uTq2SfpKFnOCGF7jDQ6aZtSe1qnbVzAZy0776uJ/HKuBx/HHPemX/1fN5l48Q8xu1l8hSO493piu+ylWJtAEy' +
'TsP0TZq09aJDn8zVSCmeouB1vsZ/tqtxy66KlsikxXcQSp8hsFnKrYzCdD8bIQ6ETPvkifGsf06e7fijQwxSm6Sn6/WIhkHNaQhN' +
'YGyWjsbRuza2REww58Z2jeC9LPdn0whZ8aIUNqM1YuKBkM2H3Ev1qh0H+QPKyt99N01JXfS974isGlnBCT6LZrkUgYFYIMSTCX5F' +
'odRjHex1bI7WeyyXCXgDQ60brzHE+1ODkS+VozCicHvqBxT93oAXrCgK/a0Xp90kTjVwIK4m715tCBQoExaOsOroGqLUDn/g2xGT' +
'3Ukxl706DHoM6GoxuV66VdbdDSbrC97hD0y6s7FT9QkqOXBggsFtAbRzmKLPyAI1RljMdObDDfIkLjQOWboyd6TscdclXjarehiO' +
'lw8H3BoCWg0IHO+t956fDfg28os+tsA0wh4JcJq2b3H5KDeLIDbNwuTwGuWUzrNlHHLllJ7bzgPhvfHJNjJyew4Z8zOGoQ6uuFzH' +
'OPY5khp3sDGx68fZpqhyYBi0VJrVDvHre35YYnDamKgfdayEUQYdnxtOSW2Gx3KGxxRauyli5wxv6DBuZxHO8hgty0C2utmBbNIK' +
'6ApDVY61yGZM29IGo3DROjRdUl5y2BHh8h0FVMnLkJ5sx5qbkX5zPKDQHPhTfub72hr64aFNMp8FETm522N7knzMJ+RjjvCHa2xP' +
'nIntgwCnJ0yXzWahgzdYerj1BX/izN4txKU54VQigR+Eq9eMD/23tQOA4y/fXo5rTq7Lt8oPCDzS+R8uOYXTVMBP8VZ6dY42vb+Y' +
'vPAJ2g5S07amvI/mZUkL+tOfet/MwCn6pw6Ug24gh5KzJx9rzJ519y0hH+D6V1aG7G4mUhLf5Tsn8q35MgfqWO6deHUuqjZNrL4G' +
'MW5kyt7hr58hkflmZfCMa0ScuKNAwTcEWaafRMZj8zvB8lsVE7GlggmPVGI9pt9kSRTZHfe25XwMTaKDKHGsE3ykd0GjMNIVUy0A' +
'w8w6kGRKIGtIjT7rnv2vNJcNo7RiCV1psU50g8iGHPcu1/31Zh3bx36Nl73fdaD5yJlykjPlJW/thC1HOevylLOWq5x1+srHHALD' +
'WaS5t8krrrawffFQKfUcXvFXEM9Vlu9/s7ldyaznMOV/NYNUzLViDV7u/rXKc+d+ZZEA5tmGbfjNtTwrmHkBjxMF6vK+BL3bu6cr' +
'vKiAsRb+NnYLgh9FyPbtSFqtclarlNXm5xuyI9GmCw4fufGCzaJwOLrF8mgq6Cfdio410FZarej7nyon74cDpuTmvPvw2WdWyu/f' +
'86oqyuobXhzPmK/c9559r/a91Q5QoT5SMUFmi/17+Ls4bn2P70877nv7nB8BsfMtkHI8+t6hXOe+x4vDVw1zNMyTn6x2E28FH/hP' +
'XrG+926OxfEHkGJ5dSgrYCwNl4wnTF5hcClYh2kU3UA+1fK8uycCrlW0vvG9+n1xvBfScLaCWiugQ8ZaQZ5sALVZr3i1oSvLaLO5' +
'8T408/Yn9ePEqx+xP7Bt33s39WNZQdP7/HjvxWgL2lPXomQVY4uw/vGpfLPQGoQZBJntcEy8L77wjpDg5ksv9O7pWlMMEuoey0f5' +
'XSgwCym6N0//2+3E+xnMXKrJmiIwsYHtVXynss5v9U8DMkNI30ek5cKPJH7rn8T3ztqTzUUN0tNeewrf5+dz3ix3U+TQBQ6YL00h' +
'0tdBjFZ9m/herQps9+WS77+isfK+aiSuEoIHAf212r38BemDVwVHy9/xzM8lQK+8FTJEvvzo3R5hn9qCSAbhDzAPJ7rA9RM5J80c' +
'Zryofin3DrlTwFahjrgtbjdUFU8JUKaQqByqGjLTT2Qrxj4BnV2dmwaw0CbPz7ON3B8iSSltmoe7ay77an6wga7fzE57MK+u1a78' +
'zexcnP7d+wnNzEnHo6iUfN0MHpIY54WSIGG0cXY18jKHLFi8JfeudjO841Q8HI7di8hUStV67b2aufe3fF3wvW3upeMdfiVGrtKW' +
'0ZesKfKRRJjTVRyOY6t8yHrKh3bxwGUgdtmHrXWCeimqRZg710RBTToMlY3PWNrBtBFx2Aaca5M+vtgWvuar9yhb7XzvV7hl0Ozx' +
'vbPvfeXjV25mxQkyMnk5UGa9/FVPfHYA7E1ery5VCXmTTlW5uRzXBcRJq2UsnvirfGs/8E/ekzjtd8Vp9oThIrHvPWsX4eAMvQ/G' +
'KqKEDUYfm3UsJJf/+l+bVNwtfa11R0JGxQCKHn9VHVxDNPv6W7XSlju9M9rlRjETjf0Oorg6R1x7lfHDdUdc8QPDtYHDZV+3x8sS' +
'9JpB+Yk+XK47n2y4cBszXvuXuZD5B0YJM1Me1Fa1LtXcVPDkP1zQqJ7vuccJGX+quKnSo/Uv3xXHtSQdRjMFdZaD6PMzTOEFo/AT' +
'I5tCM4xUfyJf4Pc5PEy+AhztPR+5a8j+tRmyzc74fuo6VxMM5/6regGh/mjpUGN2KkGIpmxpGGBzS/hohXQ1DudWshHXJNF0hy4F' +
'78T3sGU95Npbg+Wj+ePZtEzKXbC7dCQTr13Bfhr3hoV1qjHbJ9Yxe3xvayYGaH07w8KZCOUFfpH2simS69QXbUC8O+zZG2wOFIuF' +
'N8X+CGZAbbig6LNZVFa2IcJC6+l/jmyODT1lKp8yUudpqcCoBL19A/v4R/2PnvTr3/yXb3/329986/2v/+u/e2EKMeFljerCqfRO' +
'1cvfT1VRQjwL8LSseT2jar8ojw/58eWvsJSK7YXvgcGlrIptceT7e/yVH1AgRiJ0HwRfTOzy/L/+2/8dxcJDhyRPRLgxjQMv96Zz' +
'BhLepqwOuVdiZ7zbJSr6b3d8X75dlVUJIRifyYnEUSIsjhd+8Pi+gGCMsp7MvG/zA3q3y8ev9xdgn1QMN6vycDncUwNLCDktvS88' +
'aNwjteDlH6tiXb5Dya4QhBZ8tcuh4XfeOX86g1RYv/ydmjiWNe4vtRdOGUR/lQcSUmEANsUTUGz+4ZIfuRi5j/1stBkp4bIqDo3e' +
'Wz35XvUsrEe0dSolotsPR1rcF1+IpHagUygkkLk1PKJKNFv07A8tK1u+3xenmjStpoeBSVYD3n3977RtdvugvzV9hRze/H1xXNvv' +
'X+f52vfAyyr2fk2dV28bTIQM22iV4OI0RiPz7kEWL3zvBLvts0udFDY5vQfY+dW+ON1q59V7PHIJsMKlvVy7eCrP9rXlZbk0DxTc' +
'OkXgJoRtHt95dkwL8Bc9Ia0DnF63MBbggAB/T4HY3miC2a7ACFM90XBrWRBPkEbyuVU/mYv60Wyh1X/G+knSbadtvw1kfGkbb5MJ' +
'pn/RD6coNYL1rgjABaYk+mK+sLXTyxTwK8/XEzJLmcRM5p+Lvhwx9mfrcObTDJzpERvUK/CntbLBdGeVbR63uVSteZPn65tuc6Vd' +
'Uo0+cCli2mUcfcfwxxpF9nVRoqNn6ZRm4CxL1CcS820u52tCuYTETE3aM3VKs5C4s402oki0kc3m2myNkmGnAH2mfmzs6YkCWE/P' +
'lCcY/751jDcm4gTyQFF2PsBe3vP9VxVfve/52vq0c4IOs6s+XDR2e4nlUIehY3+JOj9akol64s8r2O7lJ9IkNOiX/CCZdQdXHN4J' +
'k1alWNxi7LUfprocc2tlPhb1aeSnSic96R1f/VFSuWcvYP5b3yTsXknor9Q+Sjtgutlbu/xj/QsLFs7M+gziEyQd+WV6xv4Eplz7' +
'6Cxb3wNN8T0fxHEoRS71KP3YJWSNdmqMdgMlG14CzQY6j4f3KzXCPs6VzopdvBSDKRViDcdiD0PcGgY5l3DeFiIVXIj0U2qaIl2A' +
'NVR4Rm/2ZVndAikFm2hDh0HmyWA4bodepQmY4C75tz1ZmIVkpwRKX4gQf2qcHJc9ejlaMZ6pkDcQ80V5HKQI2SUsGGmXxaNRKQXg' +
'Gj6opePbNFOCZ87VzJgGoCOuurBZu1swhm7Dj9u6qfnoe0f0TPne5dQoI1aP400KPf7MMA/0SBAEexIyxCNMA5pFMuP5LVw7OrgP' +
'NrLCUYLDnwmv5JPQezmBT3afH7176PSEbnp3dp1OLqzWTELMhRoODp4sHA3UvY5d6pkDjtlHZG6M2fT2SL4rHLsvPO1PfQz7ccli' +
'QEjk702f9qR7gdGCCKibo4BQNI0YxBp2ObVi7dZE9Rml/sWRk03GpmPZVbgTFy2/E0D4yiPok8hbJ40EppJ9+MX5CT5hbqqTDq+o' +
'8IqoIb73oNo91ryXpsh70s2l225fPt57+eyBVwU/ntH/At8rB/sgatw3ny/jeA1uXFHlXIC/OJ/Bv1RARDTIArDnQAHce8iXCi5W' +
'uNS4WkVZfsbr/Pz+d2jYBBbAGB2LvoKBFsf39/TPbza3RrNnlF5UyXKpYRdutadNVIoO1cfHUCurFwXrLets505qaWSL/6BsYvA5' +
'0Jz1L7/9P7/56j/9l9+Bi/wzERCyhkFuXHK/NrcSAHL/egafCn/A18IfZxdIDWwXs2W5JB4va8cX/DEzqXZPLICDzuW3uRz4y1+R' +
'LSby9i9/O24hG3J5XF/2JjZere692BL3QrLYOxib9rAtTkGu3qPu43unnZ1fMDH6KIuKtK1xF4YInv4FnHJKgWd+mPoJI14dpT+G' +
'kb/wo9ifZdnkinim/ROJhRDA0S/JYElCXiU+vPCdd9r5XpQOVrsjclzgdMa/XI/rjRH5oOdzOZ5106hX8XqLPzAPXrm/HPJOYHS5' +
'fm6A0WzJwjS4gVAHCJRnIwmFp4Qjj3pZgafhgoiNFN36lPVu5zJXS8hGFKYUo0ymGu/vCpUVYDks3c86OGVNBfD8Dpan92OCKKnd' +
'o94vKyypAY1VSNMrg7VOktmvZ5obyS0NZ36KySn0eT/wCRc0Hd2JM+QHS2W2+inrHeBQhHEiDdhwaRrY2Bd5ZVlv/BGRQmUypWQ6' +
'8ClU4eYNx30GzbRLSjV9EuTzhhAwX2xcnR+G0ly9/LWsiVKe6I3qU75SB7tCcACv5NTcxH+NZ81E5g5AvN50tnCUAXuBKCefvS8O' +
'S0b5z3EGYmimIdAQ9g3jbWNDeJE31EbkrMnmHTXhBtKqAfYsWLL0pjUwqnMLkdpiYbRPKbvnANAAYYDyaOnPEQWaHjrqs8VAfbYQ' +
'FAshC/IoaPdSycuvbZ2HqAUgDEhmWUz8MJMslcnkxjyNMQNJeTxf0AGMidFaXvP+/TvkYRwDAHCKvAVaiquhDXzMHou0ZlMg5YV/' +
'k4HdntZ0IFLpTqPeRU2bxTRizXY/sMfi9ki7i6vzY3fYKJJPxLwFxkr2bYHp8PJnAERykRUKuGIP3rKEBGkV5lS7EP73nNfnkaFI' +
'6/U63sAXi/B9DBlAgqzFHUoLHTiZ/8AORZ0eCnujmbgI/Hngh3Fn3tFwvLiEw2jl+aT8dxEz4eyYSYAtBiK6P2j6yL884waMdHVQ' +
'k4nog5vPwyTgUYbLFvUBPVxfqxkGRK0gqobJUF2HQUTOCi1jn+JG0zpmZY+xSUP1jji/oftLpcicG7KgK+Y3eS2xLSwxg3IiDGbG' +
'ZVdkZT7L98U5J72wqL8u63piGKlCOnMQTCYH7izPSqnz0ta94fX5n6ELxUk7YGcWJt2LBcNzwGWPR/RDvi9XCKMbzpsbYs7chfIc' +
'Xpv17QqVSihVzxgGFEhVKYxaAXWxUqPwJOrN5KL2f9BDnt1xo9MI+aGxcRQ/6MGULRN8SfvnkRleJJqRBCIabcymtwboU3nwfihz' +
'gEGoYW/EmIjErl/P6kdGUYPoR2H6NTxoIjxJBItawMOYZT0SSNw0G8pgRK3ZsNUsCTZ5uIoczbbSOLEI8PjWfq43jHogqFoxMa8h' +
'gZlrc9DqsmvronCx2uVAArEq+LH0HkrU628bBN8ZIJITi01i9Wjr6wtdX0fW+7jxf/dJJhA/sF7cCJVuOlowwe01HlLPkJsW+lav' +
'HoXyOg0z+puS7SXtxJjTSKopXQUdTwqEQqeeFYt8g69KkPb5fI1RECMHAyWBcEj3xEM20rrIMpVHevybhnNjcOSbJtfk4sHkCQe+' +
'rUqP51W5Lo4QkrwqRwqzq4inqZwyhgo5rMmGQ3qhkDgzyuwEo8T6a4iDPpFa6mAF0vsbtXaoS/iSjaZqFR8j0IakoodqB3Pqpbpi' +
'S9AAEoWhZkjxnwOarX0WUrEWN+KrBJNppowmQ1+DhokUjbDLXatp4Y0yheEuFB5fI3AOYj1kMWMP3KBq3qmZQ5gtauamB8DSyx1q' +
'+VwkZ5zOTVYG0r6R5sxwUzR3Gr3cVRW3QmdVuBP3nV6qc5nom0UYQWp3rGu+1nNEiaaLrhZYNNQCzN0YyBBvPg8jlsa83VcEj4N9' +
'eegJS5SXOh7TtSuvN5oX0GC3fMIWp5KMZQmmW1rnS0R00EXxV0SxxIOCvqlkZH2ZBDuToGJHROdCDcah7kWiU6J9xzJZ8WUOXgAE' +
'jlZFjTkEHoq6L9+lqcyGPIrT+AbnmTDd2gIM3RG7KMPly7o3NFdpl5aedBywYmMad27Qdh0tBnZ1LJXgP2TQ7jeExGgymcmgs2k0' +
'kLwVTSx0DDg7dJV4EUBa2o0tgGaotEb4CikxPmWY0M2lv2q6NBogoF4m0z6qDyHUaGuVjlIYmbCpD6qLy+pyzv8p+qK+CoSCsq3K' +
'GhInOFQRsMLEjSi+EJpIoknn5FWIfSLcBVEmDNii3xIq2wyFmK21GRptLgRDNHhaozFKSMC11MS2EkISXoKKBFozMvq8Y5SQa+pq' +
'5zAEBde1wRyN+7mwgsddVnDfWworeNZnBH9nQDOgzdA4KZdtG+7mOWwfE6qc2SAzS1KLyvS9eWaulsT9thxAFvjU72iSpHBXY3Bn' +
'88TwiTAncJ6xVcjR/ts1z0IpdziHJMw6j2ZVAp4a4ojJTfnm8yhlQeIwocNyumBiBzhTji9/r0XS1rUuZgEWRr0HwVzkAxbAdObg' +
'zd5MRpFX3HweJ1GAJ9LmO6D82HwX4n/Z9zhdWnwWdilRVtCOziInv0W37XUo5slpz8sGDEZXJZboZRXTDj94ce+O8knEMyLhjmkk' +
'vKkXWxThmhJtVxQ5prHincVE3M0u/qE/mSMpkpDD5uUf9eqyH5l7Sn184beLRquQ5KoO50N2B5HwhgkFBJTCZNhtQbakMB1VQT4D' +
'qUrH9CpoHM+u8mMdI2BNAm1w3pa3mAbD0pVJwoSr+GjYK0a4SfuXCHPZVNPXaZZixA1+4Y5PNJcjp8o7CS3dDwrIpqDL4CIxb4fg' +
'XQB+A7bITfEAIbNj8sxDgogA88xrKdvJ000qcTQn/3vcKRnkWc7WgQbPhC0dz/HYmQejJVnEAWdxO0s9OGjCGP/r3DJlQTZYUHu1' +
'GRGdxygpMpMZF1gvKDc4edgpmZCZ5XlUBpfuvSRZxXwOiijmJSAbW0zJAuxDRJSg1S1SWM1iIRzhTXd8bCcQnAV+uAg6fQzCBTTE' +
'JH3z+WqxYuvM5XuoTzIr/Ul4H+qTOys9IvzxJW7R9QAVIDkNA7AcAspRsVB3YLE6+ZvqE3EOhFQPbNlI2FdjHIRIkcPo5lTyoNJN' +
'3N2aSq/KDyyVXZVlHeZQWd97q12xqfIaOF+KFT9CxGiVG5pAm4cp4ownSevDJAPOn24T2Ag9UcKpYrGp0V6VzK/aqfDkGnqSOE3o' +
'QSzsf06P9i23B9VVWMeLvv0hHCrYv2DZHEA7rDlxE1uT0e4x9K678+qJY9FV+vXWCLX4DmLtHUR4wqEzORhQDXt3UPCN8DyDZcFJ' +
'MzwlmLNWNAHerlZQwKEgYOjc3YrdCD5vTJqx9iKRp0Urg87rTnP0pkeZaerChZOIuTJ6EUTOthaz3tYMdEIqnE4IJIG4B8bi+Kbb' +
'MKIDFEJVNxxVt3UKp8YpLGb2nLAWSMw379LJVYSEKI3uTYHB872U+EKaB1teftg8pEnH+xKl//tRfv/6VKwBfP7pLTkGWifzThxp' +
'NqtzsbrsERCbHzwGhBqH/HgGegG+P4O9h9LInXhdD4Kd4z6wMx6JhHbWw4IxNGcX6s5UYbSApacQ0hD/PMHTNLHrsjF1NUS63Yoy' +
'AOyfUIBC4LK08UPXBMoQr4P9PQrphkBygCudBaHD3ORs+w6tWXNsgmlt36FOIdrGTDVzAgqyZeiw8mu4Ab5cv/w/h/yIYvKBVyvu' +
'HfPy6OWKCGGchTpPVhE8CRwwocHkLxaOEP1xDQSaFjBjSffJ0FFplAMOwraNFkC4JDDagN7UfbZoR0YoHIqYZxWPcHRS4HVQFPAP' +
'UhQ7Y4lGhNzpQGN10AuUN73ZvAOZkG/4vjy//L3iT5RZWjkhhOCVe6d8XZz4/lTWI79yHAcMvvKC0gW1D355g2n+XLf9u+85Qc42' +
'IcgYaFaLDX+H0qnmygfcI1ropeR/+wSLxqAXIYwVkg+AiYDFws+AAkr3ymrqB3g+4GyItPlLiHcBd+lY+m9BhCj3hq6lnWzCmT1X' +
'xLRXHoxkUCGNFuxvI6p3m+L0ftF5T4ddV7+MHCdap4h9PKG60VBdbQP7wyXfv/xtlVciLENM7lNx3OLx85Af82PZre/nfLPZMIdP' +
'kolPhSsZEaRiVcOcSIcyMCcEa6IKSJQbRuIvSOLdmXJZjDLyk9hn4boqQJBDGXPWIIYQL9alnVpAS29KrbzxDIoCKbaj1yoEl7so' +
'tZC77yzsiZUZ5Y+aiqUY6a7GLpcU/5QARoL1tY95Rnm/dUMhuiL2KC+3y4s84WGqLVSVBTwHhtAjbbBlXZe6ST73lmWFueFXZXXm' +
'ejqFsTYU6NjjBrhYoXdv4Lb3Mwzmm2UMYvk67RM6+EdVuvmcsTCINhjThTavJJXhSWF8RX4xNCjEBvLMqexSWk38GBkE6G6EySaG' +
'WbHAK2MaQAgFlhZJVekyEyExI5ogyxFaOtCetKBzakRNBPGoinQgfEwmM3Npps6Md50ENZ/QMZIOOkaG86fgkOCpNJQ5lT4CqUXG' +
'RBDylD0VXA+Jxz0EPeBqsiRqsiCv+sAjwlGPCClmQ1om0Ykcj8/yYshrRMiW7y/rkTi+aB1uUpCSMDtm2ErVHqik0RL01uOXMEqO' +
'krCBqYhCxRQQb1TsVlnle0CEU0SOOLWL4zkHjkevKmv+sRbmm88ZD+MkuHGlMcBvtRAOCLR9rhUKABGd6lokbGodSZLbpAzphufd' +
'z8TpAb6SuHlqIOwD6gpZg8LMnUhZH8ZNuQJzvO8deVX8EY+gslrlW6dh1cjnhinhtOkzYy00UaiUJhRdUieWaGAA9FQG05BQ1OiR' +
'WPSjYUSE02vF2/Tauu25E3DWeg1028aUbw4VbNZn98HSKOjg+Ml/kfPU8OLzM4VH9BjBw1WwjLJPZt/DwE2Lm4eUAUo8P9q852in' +
'r5mxQS6jIEt1Xp2QUv/1MqLacoXVCtLXqch83+Oby7GgKH1+fvnR4yKqv23FqsGKlb2Df3+OWIG6mE5t0a1GM1YtCLTgKHo28DOW' +
'+SmBYxBLQ/ATkvpZpqsaePkRKCQKGiRc3cp1LYl4QMtOVsmKJMCAxykiTeon6JsP7d8ZadCl3t0U+LSgjSh2J17si7IBFkCtwyLh' +
's8bxZzH+JR3xNP1KU2Ll9VUDQQC1Gvxo9PQkEdaEEXlPALfFqyWlbluXVc33zeTqCzvs6ejEmWRM5hiTKcbcGcbQzMogwVchUVDP' +
'Og7YNUNvN0DIgwAm1zxt0fIAqvtZEe4gGAnMpQEdungxxYt3htFsXCIZxBjWqxIIs/NqeynWJdq9IPrXwMPtniV/hvvFiDtyXPQN' +
'LSH0CFjpS/tDKYZynU4xFh4sIj70d+plfaUjUQjF0UD8MRAXjDut3Y+RIBYmYiHYOFMssaFSQiPqYJhdaYY1J3rUMi6j0LoTtJtZ' +
'Y2lzIwIsUPaBH9cvf1tegFQdUocBPluwtXjLYnOpVobKTolMIYTLINVJMK9PaLIgnZv0OEZ012wxxg4ahvMgBStjJmeBgYyQsGN5' +
's3ntjHJbhdkIsS1aBzzkI0OlYvGsgQS/ofoaIAiRwZLqeXc4dgY62BnjgxXuoAGqguZYvERDLFqZvw7CbdubxTJeyKca2c2lbXuW' +
'qE6xpgeZVH9QOpyFcXMr6BUSyUYohjOlxSiIPUxBsfs0QIKq8ri9wDvdmk5owvvKWceCifdzPMsECV9gntnUysB5DcJ0nkaOc3rx' +
'CWwI4UKNh/6FjUh3YiagMsw1l4wWu0s3LRJcX0zW9NM2ac2U+Or8r2bAvXywYMEhJ8Jmky8S3qvfOMFPPmM+y9zB769FAqJXnLqY' +
'mENCWABxSM0+XkMYYUM+8O0njWowScDi1pbOMFserHjQzveX80U7MxSbFFFIGaxSI409LJpnikEqHY24TSi8YQDyROBShC0Nk0cB' +
'CcuV5FGDfVgQZxeFXQ+gg6koBrcMlUUxZa5gxFH8UWRRi6vIosLUz4BjgpbYFTG2gKfu4YlRXFGaya+TKwq9kEMlQ0kgthjm+Iop' +
'BjYYwdaVUNHp4jqerg6CKEVhw5LxFFFeXqOD8MczhEdjBB7/AdefV1bL3BTqVrw+21KdcVSi9vAkFXcs/obEEiZQKlN5NXUH2zA3' +
'V1NKSwT0gt0Ttif2OAUmHt7W0YsTrVubeXwVWtKekTuht8Er3pnrR2ztO1Db5lRian5me4eH8Sur5TcuJt2Ego8MXsUZxsqIEdVY' +
'uPp0A4NeF/uWqb4hsNh7g324SkSUrbfbMzCenU+dY160UY91sPvuiMgwVS0KTorYrdqUF+BBE/N/VR5/oCxHFjPacMBX3Mzm2byD' +
'AA0nrYP/LGrzd7XjrB0VGeuoyJiIjbz5fL1Yx6vk5gqQQt98mScOI5ezayJgxNW5WAhkzWwNnUl7P+gKKAUi0J6kU5SNY5TkYZbE' +
'yEiG9EfxtYxk88Fzc4q+WaQkS4cjd4GbG5wZcTik102jtJEf0jFhPRoX2fw1XGRZPxdZMkpJVBsxBfm6NPEm/DdsAlO6Qy8IL0Ow' +
'mTAkR0t3VEnAgzTMbL9EIgYIT4u4O7ZUuJqiSCgOkXP3sNJAAxEcJvAOA+WmSojLKnZ6qHTwriSBm2mRTmEvMKnpYqijXcOrVrqT' +
'TSoQvJ1zpwOcJQ676VnYTc8icOPcspsOa7QE8z4TO7agjzHUolaBcD7LrtYSR/OHwWccAyTelvv88M/AEUeJYYNDMoSi9o7oBa7P' +
'3cpQi8pBxbgSoQ6SIswJgCmXPEP3LjId4cmfOENe6x1zBwXUOwYxmFOy68BfGHoZUjQN3lSXp/iD2fcxkMaq3AfyH4EHTZOJ28U8' +
'tkMU/CM7lGn3pp7R1+yqrnZ9oA8ODoA1Ik8rjgmiz6YObMgXoRb7D0COyKIDYBS4D1/85nMWscwVt29AMkMt8j+jrD4GGYBqUcR9' +
'8yjAnN5DsQLzcMXSTi4ARkk5KJZ/gZ7kESwA42o54/8RCEkR4uvcq8rVzrJfbyUnAOsgBQCEzlYKiX0cPCxz8AIY4tNWxPtnbV4A' +
'Q5ZS5Vy8AJnZIoldacMLYLUk7jt4ATIptjqbJMYAV2Nwp4mnD8NxU04Kyc4R6eHiVSUMWoCwf1bqAf/AOWnG/APHy8cF/UeLmMUb' +
'd9C/7irWvH60r8iQ/1D+gc5S7F5TQAD6tFLO0CkRGC9rzFvtZqrdO/3BTZVoTLuRUc3R1Xmr3eENs8f9fU386TU+9ray80/B/4nB' +
'ab6fgQsRYxvS3dYdnRQBFd3XIegUmwHtd/JwGRfaoOa2iNHXOPq1oA/gcAtTEisEz50K+pgynNHEro9CsyQiQAA5FZ8TgJyAdqI4' +
'6w8QuXbSpK5JYxMQyBwJLQqCfjJXGtN6mL/VkFnC1D25R4OM5fgaojPs1EZgIZnRmKsB9SnsoEbTSZFYgedNB1oPyywY6og4cRyY' +
'OPXDJPMXofh64Bi41NtSH1Lp1BZEh3CIJCJAf+pU2xotj5gsfSIwRUXPSQDwYSTLRDTsprdVjNAIXkwov2qXvmG44gFytYYFC9JL' +
'XQKcfgVQ0UZeHMlOEm+SJkDZwLNrS3mB6q3QGASDGP4VqfBf7zv8yqhGSCL1tAniENWZUoc/2RKOh2PAARfIQra8cRkWYhF2K+Pl' +
'dJ4ZTeGOKb42mskI2yHeMVNZZ1rlEaRlbZaLcMFaJL4pmRfmhLREM2fa50QX5VMigojxq+Pk10JsMRXUO8ggZGQPmm13JRr8HXru' +
'CC3XDjJJ25mCDIt2GAhg0aTJR1w/8mebCjgyfYuY2DRSue2lrC/yXYCwz41EBnraiy52zVimvQj7zL/vPuuxqMxjn0Vabll7Es97' +
'+dMdG7622VMQtLru8oM5TM7EGOQwOSdS3HPWY131GJJtPPLniTkQssMKQKpnFce9C/OZCzBpI3+g2rWF9Htyq8L5d4Mfm5ZOMxFN' +
'ewvUWs1WVc7P+a+KY86rfxO5y3HmxTH545p9bjvj6zUmGvv2XJ6gkKQ8AVr1VCTKiLVEGVYNhDK2YJBdpUO7bJA1ZUXGtK1Yi+6M' +
'hNsx84IIwwP7s3RSeKQOu3GHjTnW8iH1FEV9DuwDKXZkqndEWQ4fheXwUSAuH1uJDR/RhwhwgdvHJqVhptORth79+ASAO1f+yUeC' +
'/7YpxHFvfnxCE1aojRymT7QScmpb5YBp/RUaRvbOtXqWVQGk9Bj6cQSspow4X+fe8eXHh1ItnV5/n5mlXcIYYBMJ26HRusCD6Xsb' +
'imYr+ZDyw1kHWeNaXnNvU+XHc9500ykKB1oa7qy9U2bDU592xKhnXoaOTD+pbl2IHJl+VC4iV3U2VJ2l5vy3v7DK8/NxrWv5flCW' +
'cW1kTcaft28gguhceg/8j0VJUwycn/cinrpcATsFpJaRUE/nFMMMB6soujHmViRlDcxvBgIKvAT0+8CfbgmShLLPpDXvpHwekluF' +
'mkBJZXQTmvCldwRb7Je9DFYUrQMh0kf010UinfKCM3U2b2VDjE1hJRRUoZBo1YBRUMLJoCOfrWuw5xQ3JOKoMREDjBX25do9aTJK' +
'xHZqvMsSEjxAiI4mcXUFkyvVF1Q8FkQ+ODxsCXcqIqIIFUPiM+tx3CV6cdTQHRlpr3ACMTF53ToZZts0xeTHcr95tZRMxub9vjx1' +
'MK2kE6c4Leq80SjpVM4ZdW8WqGQLsPD50g6gREdeK9mGBY1dULqNxDU3Lad7xDbx/EZy1DXTuUdqYfGQNBurEPXzowhUnWI0bIyX' +
'emqCl4sKiVRWfY/BjsSi73qPes/6AXeUmt5ycsckRCWiV7HwalN0itU6BcDx+h6+dnnKtVQ1ao2pWbfPt7eAjYI8oGtevTclKoyv' +
'Uh/5tIPsOcXmLC/C5ioxnHAInXYTM+QfqiPMpn4S8BWMfokowAqbeiP/MXiL35s1QR4DRBTtejGGBADf+MT33ouIL9Vc3HIXwPvF' +
'vvf+CUqD5R+6Qa+riKAS9Teq0OsooAiuMGdcxDn2qN2qapCHKUtF1ZQFEbf3qQ1RAsYiIAfc0z0Kub15qtMfm6HoR2wGTFJMpfyh' +
'GRUxn8XMZ0ngzxYT4H0xtjb49GgF07eNhpTJ0PWhLDn5XEXRTJ8YFZQaxzF3klDhTnlxLt2ygZ3ZNeJNBFCYjtoS5hpfgnOpLoQZ' +
'jzJMsoZY1VE6lc9e6EBPF99gJuxzMPxhT7mAxOeYVKI+PSv1VeQ02ir7CtPjxUalvX7P9iNZoEJiD0ESlmyWdJut2/Hp6P5PSbQf' +
'JH9CF/W+9HhV5acC5kIbmdAyY3EWR5mdpd2IukvtqDvNsYkqHYbciTVCV8MmMwpf1hBnB06ShDgFE1fWe0ZROdTEnReR849hvIy4' +
'inSfImzvP4gsZk2xWKs867ZnfvisiV6sii2HlV51idGNAhQmPosSEeb5mYmZIoquhYA/Wc+jxZ+aK9qMkME1n/Ws+XAGKqFepTE7' +
'3zeR9IKZwPd+uCwNs80OvxWbN0hfwP8qMSSUXKytuUF7sjU3DF7KxOalxBIcJwHOASSJnKWs/c13+M0NL/aBT4iahOC66kCk6w4u' +
'StFI43xuWkk6WgmZixpTNJSM701mMF66Jlmvvy6KE2Qv2IHLGwHTio1MzCztTqRlNJqFrGujcdfoTl6qsVmI2TKOsAK+cY5zikYN' +
'pYZ6LaSGhaYpOegJSAZtT4ccm4pnsYQJZ8TtS9dFSBL+FKx1uVj2Cle8oLw646jqPt9sFvlq2dkRxBmJBwosguxJcyNt+sGajgMQ' +
'sHtqNGMvFi4lQQAWDKHZ5xYDRkfAZjxLMWCTvRuebeuEZQHNNthRQzmnCVUatiaeVSiVc2mOWUqDbEjS/jxYh5HyjhjtsqD5YkQz' +
'gWlBw1cI70p6b5Dm2POF9i2Is2OwdaTNCNMR9n16htoVGsirQ2gQ/YmawlkzDPJiMmPjWwBklwwopXtqn1u44kp75RPlhRJPiWdJ' +
'01NhhIyE2KyfPu5EqSLiuJOpDvhVFqEtpssXnGnvkWnvkQjnMa5HFxXjB9tGtLP3hViRt/TbihzcJUGYscwRX5iNdg7ZE2eWafub' +
'7pGn2+pu6kzINcpKkongsm6krMNKsj2Wh/xTORMVYHbe7HY1X1GujjIHxOSQZGpuYBlPOTJ3EpQi1bziCm2QNMmxwkAPoR9c+2me' +
'xGFgWQKEO4W8NrHAnPueQ8TrwjO1F8A6ibmDDzVrsju6tdOmaNRQp7rNbk3RhWIRGsF+NJK5dUHGPEwI7eAt/fCZhpQlZiDM43uU' +
'nsVS+95mEt+5CZUNJb5H5vVtJdtlecyRZNVYw0YG37kJltXaDK02kWopypIFa5GitvgGOGtNFr1Jyj7QpN+FldhlT9dfb1Q9TW/J' +
'vfPLP47Fio9S8/M5J35jFmicGf3+SpIhF70KtExlSuFUaZ+6jUATZmXm7PQIzUXIZDzUCXwflZDFKDusmsvAzISy2ji1agNktC/P' +
'uxuLcW6IDGRcihaVD5YtfEOqcG8iRmUpoUXC7xDPsmuePYvlu0QiLs9yFcLa5Wu+NbRKjlreLOpEaSTvPjOjTgPDkcZtDLFUTg22' +
'U1nMWt4YJYGIeFejdNPRTKAFqMZEYK6WRu832wSrYMGNoEYV55q6/Dn8IadZ1xyMogpeFa4Azsl97n6okW9UY/bFEwBVEnHoiSin' +
'zPeC5mpI+hPDT+oIdxo1swhiJXKIo/zfeDPy+lxWukfciNxc8j0/vvxVD93EWbPEWbPoQ+4k1seeqq89tT73ckIkv/bXFtcVcMZR' +
'i6DyjmphqvLEs3m6jJjLhQ7UVx5C/CBXTFkdcuBMKKyXBQfw1233TeYiX3B9lIdmB1fefIzkW20Y/uT5Mltl15lvF2bwfU8SbElA' +
'iq9BRoU+bw7mDSVu2v7NPaYMo5ApVbaORqIhgy3BQ+Xiz/ohMeIdWm/bcyh0C3JODBnkX4oSP0wDN4YsHIhcVxa1pbCoLUWs3tKK' +
'1RvEF8MWvCwk9WvUTwY8pXzvsnxAQrO8Es9S/ZsI3vBepPAHU/ZDAMM9WTRe/lL6jQ/aFygGcEVX53KU5C82XoLDouXfQswwkSxP' +
'YjoXDgm9088NnzAEZmHLqksEVIQzx9BUNusU4ogxXhTGXZIN2hvs0FyeITkKTVbC2qfmUxYyABN3pwX8J/wIf6c8xijnL0MV25Vs' +
'LZepbBjRyxIbKMZvr8JAp+3pMxCIVug0YRk9LEmGG3JROEl2gSsofzpT/FDELuuz4RB+IcKBz2R5NnFCwlrcwB1OFylNWAf7VEYt' +
'i6AMgmzLZBxiTjJn9nBwCOz46eXHi4rDP5eVSB9Y5QdUwXKvLo6tA+qX9gGVkPvBQPCyDjOjoWWssjBgyOic4DiNAhgIPTsK+111' +
'IvU1qgUCB/hLTALWq3LMEr1sIE6dadyHRRP9yZRvMOo9lAIBq29MBsarjNNB4ibpiDORuVsbkFTIzbjPImt3lC8QS742hFJOZ0Hy' +
'ycwYTllXJCmPDWlXIz40eQRiCStCtTed6WyRlpjZJ7dKM4UxQTLaw8NX2UDoVJftRrNQbxmTK4cfi2dKewiDXXa6gh/PHwVnqvf8' +
'AHR7+Qx+fQtfBvN1hNTPZVnXzcUbKPN7Xh1vLOK9zhB53RddkZXvACDz8rgqHbYf1OHSdpy0bvxhMsW5CFtdsTAOOi0/CJ1N23HS' +
'uulHa5ES4kQpy9qpqtsxK2Ecddl+aLNJMeI5bkgV2aDxZ3RFp939gmY2SNNxevmxG9tnZ/kcTRThfk2Zdl7SPwiCdNZFIGzJiEJH' +
'3BcPVS7jvvdGpIGI3Z4nfbHbaUtRXEjQiR2xzGSa8mkYu8Kjs0ZZdNXE1B/OmkjdIPIFjZlFHbmoX/XYyLaBv6INnG0LN7ytsTUi' +
'oKhqvlHvO/EonQdafu1R5kawv4W9qKJUGQEMyqCuM5mJ9Fl9BSUR39DDA0Id2Z0cd7gLHjl3ymwX9McOZVyMCGUcPMtCS8WJiM04' +
'kv4S/Q30b98bHCATs0w+kY+M2FD6QgUCkaMvE+XauH3HQOj5Ywz1J5Jp0ey3vxyWRRPVCtHZ/LilDNzlpbKzcpdagkh73405Wyl/' +
'Qf8KIK9VNCBtClbKdmEZBgxQs177i5jwyC3Zs+CatL6IukvtB4mMvdr6Gg/FVUnGjfACZKrMhMfXdQK2zNlxGEep9VGnyGmcdh1G' +
'TZrxRV8xI1BmtecP/N7b5w/8eOaQHrT0jqXHHwoI2S+BceiU6+cX4OxRRAdh60uw14aApb3tsZdH8F8z7CAkiMfENqQb2zw+CnU0' +
'DeBlPEQrYctKboIPVcHBJ2LcU1bwEK0C0Yatk7x9/o20htOgAZaIRg3hx7PFRNNx4TvAiiN5EpehSuxux1n3qaoJjzgmQIQNNhtz' +
'PglDeI/iGMu0hFEsslz2mECF6A/g+aC/GKTpjQwzXBchvowa1Lt5RSTciFxbyYiwkzFh4/H1ibz6eQEZaZBu4lk8LBDFH9E3ip0N' +
'9NZX1c3aQ1Hu2TrjPLppKG7A/zpdkGuGJDPMu0oBGeTUiVAgS910X6cOtq8TMZFEvlefiIjkln5QwrwIgPzRBOmyTorOxFl0SsAy' +
'CLp3Ms3I+vHAo3rTgVtASUvJHyVdanuPjV8TNxbCZue0lgnWhlP+h0t+5L53OaB12qtf/u43KWYPZbHix3KM2Gtmlk/bgE6mLEVC' +
'6uoEcrZL9sE4uzP+jswlr1sgm7zumAw1dYJlp7FZLJnbOeQTkZGeEN+Zqw09h7x61hCitp1dijTyq0iDO6VPJqyDZlooAViIww6j' +
'L8wahGKU3rbYciOi1k2Nq88KYeWdk08M02PrIZUE+u+Iqez+8lLIScliPRcxn0bT0eiWLfZO2TjFOEYiRfXienfEoiWQC2s7mdbG' +
'mkAe8gIQZSV9iu5cZKoDWeAvAn/m4vUZd9xgL8WEkFkTZpK2pF08RA5HK8sCfZl0xjqPkw8dRqiAs9icRDrtyJxcRKwb7ilKJw2u' +
'l4mZogUWWaWjoMnxEbsAoeMYPCPhWx9t76z3xUfgEsEKedmTnFj/4cLrnfdTrz5X+Xm1MyIkmvhOiFdxBXoqMRRtqNQWGE2nWBms' +
'UUBMKZomgnBxI3ITrtBdTdfFREO3oglfPMMO89rme0i6V9YWcYfu1DFYOnAAr2Xp+C1fF3yvWDqmmcBuxY1RJ+1h67DzevXSdCiO' +
'2yzwwZWeZd28HqEsHvkYdOfPFqlWegxXRz2GqwPtNWmfMSppKDoQlcAGrFFRc5r3FhYNS5tRn74B6GxcvWCdyvrdZ0yWtV/t9UwZ' +
'k440OuYeptu1lpflUqXSQh6ShUla0RXVdnz5x2qfKz6Ecw6rukZo0To/AuhIHrht54rG5iXE2m4+r4bV41Dud3xd9saF9QYSC4cl' +
'oXBJecAN34kWG+OG+swJBGZdZ68AYoBmLMkjchdxRItPS2Qa8Zvc8mN4GZhWV2T2GajdkjBiFqk8XgqGEWM61FQhsLMWNQPDcKMR' +
'6LZsw5eu5hMMQEGm79f6RNvECXGbN4E1eKSIUCJ9fOdzvXQnycLbN962FDlYH0pcEMeSjjwjGSOcNSJ91ri0ApkzGeNaqBFr4Sta' +
'O5MxrgEYihHi3h0UfSPSSDWMBTo/pvQvSdvTmlNKgpbTYi3C93C+Y0DHVRkWP7jli7xeXdZ5UZWfPPYh1pXNE5c8Z7elt4ed5eGy' +
'P+bVy58f8v3EhmS0ERmxgx1pBCJjzsOABTeCYXycI2Y+QCIlIruJ+7+hZJrp2Cw3gYMoLFMapervKOplS6NDghZD36GsnH/WK7z6' +
'jEtcbFCJUwtsuMF5deBr4IE68Gq10/GvjZ8ytsjBkaYh1LIDNQThFJ9AW2q4YknU7flOLIJw8tTqrYZGq6kkBWmzMbeUDqaxHXbx' +
'g8dK/YjGuL1H1dKJcU97vuqMF7LSjcWS1gB22uCKeIf5IGUASsOUUqIfrioyspP9ZqhwOlORTUO9CBrHTLvPo32SFFrBohFhDyfY' +
'3G6amhRVFFwZ9yA2o3fkTlvySpevej5MIhgaBkY6VRxbelmhbZMxrf9joZk4tgqOdmnp1pfGoIZb5QLMrkK6EsysoeJeZs317/ud' +
'UISnF8mBjVCM86669Ob+alxHyGxDxd9QvlByGC3cXikgv2vDa9BNG0rPoLK3CkBnlMbpzWBspYyjsi13r6TdxERfWpxsZM8AJLlh' +
'of768yakvIsEblxEBraNQ9humzH64lgGOQwdZeZtMytVACywu8uJZi29fl5Sj9OOplV/O8fL3duwo69BZ1/fvvHy/aH0NgAQF1GC' +
'lFfFW5eXSuMf7fcJJHweuDiTR0RC9Or5Encakj4Zx717OBPWY8FkHbE+h52g9MZ8xyhL9VsQUOpq9Xh4t6eDItIIIcJwgBRCfADn' +
'wDvdCyuhF6wEJciqRQmyIrqYOc7mFQUaRL632sHlDGMOlPVthWwxtPvMW4yhKAqvCjMLdTOxV4K9IRFkXjCVV4K4IRbXIDHcjsk7' +
'dwTap9KDtDHg8a80Q8SdV4EDuirrbirGYNOYzg3cK34Zil1ITaJrPROVBKCzUTTXJsl1qlUdJLm+RtsNAx84cWIzPaiaEQ9iRjwI' +
'TfEBZ4T29kQT/UCpo1IVXBBSaEPayT4+hhpxIM2v4E7vz9wWinRXKO3EQp/osNC/feP9y7e/+N//42+83/3mt7/9F+UFOtoMqxjs' +
'sy9X7/Goxl//ugdDsvPArnf/LnN1UiVM3Duk9FHRLzFofsGXjDjS4jTJkG+G8u+yEdsjPB4dytOoh20LSt1hCB40TH+JyAWW2Wew' +
'uE3CWDrUKEbl4o5Hf6cyXru/olSkVE2xHYSvMno2wymcd959l6nEnIiyIrjD2Sx0K42k0ORelS+Lcw4wXg8NEkow/nToivk4z5Y2' +
'1CLwwf58gEcJ3RVFJpSp8Gx3fNe5xMmo6cB0RkdHm+DLH2iRdBLVYow1xsI0+rhlPCHFs5QSJ4gTWAjxjDVX6bfwuKLI4wBwVA+G' +
'CU7Yc6nf1QMmJqoeMDORyx5ppYzZX/4IevGyrMw8MYMpTVyAzY9A34hhF0kCe/dVtUMwVCdVzVQDEnrd+2x1OTaS4bH0Vp3mfzmR' +
'BW1fjCZIuY+GfV6A/iMncxKEf9b+murRkujlFVQu0mcaXeczfZ/v83N5/OQmzURzgS7Lo4Hk9PHKf1SxBjy/cRjHECnb8KQ6uEBw' +
'q47dtrHYZRvDuYPP7uQC0du0LWOxyzKGpFTQZj+UHx7abRLDjkWCQpaEt1FGsTH1pFG54vUWlkI7iYbTjty2Ine7oKLUZ4GfgI+V' +
'TW5GIiRZ0JvXQBjPWGDZjXtVsKSxG8fC5BD2GIPobBG0+HqHek59dK/vYW/JkZUo3+t2RksiKI95G28UvwJvFIjI9OaEFUEdrc1C' +
'ydWVkKsrAeSqWppW9UwAYJzilYJXVcAfhzwzU7oazsJOGVsmV6AVfe985ahL0G6lbK4efejVHZEb9SZLrp4lDWhHpY5jYclXRSfu' +
'95jbKRZIQF1Qkp5x4eIqB2/W5oxuoisZkdnFXes8Rmh6f1HDY14ec81dHipSI4fVFeP1ZEoMc9eyTpS54RWHk/G+OwbRMELa4mmz' +
'bzd5KefCAUOu71j4L10bdC9Ae5Uu58T49f8S9247ciRZgtg7v8LI2qpwz/TwjHtmRjJJ8VbVnGGRHCarq0ccbsPC3SLCi36JcveI' +
'jCwyFw0IWEnADuZBC0FYSOjtGWkGNUA/CI0VFrVvk3/SP7DzCdI5x8zczMMjMsmuWRVQzHBzc7seO3buB0iD3o1ciI78oe0+oj0V' +
'ulvKe5X7yzXpWKTEHYP4dvzhpxtYd487Xq/XMfLhNtDqP5OZdW9n5rrrUq1TzIFur5b0mcq7NgNdBYemj+wvuqpwt6WbAaeqFx2B' +
'4QbQycEXoJayqJBRirY5XQA+rOV6ODICmGrBueUfUWyNXWRprIvm2EVKTdnU5KavXrEZuUhTPJ/qaFHwDTOKNkZnB4j5l5PY27RC' +
'x7KGVM+75e/BMe/1Du0YRcgetgc6RtGxtqhEMnXWM63hQDQ9iXkIWPVT01UhPt6ZrOozcTTtTXnLPWm2ePvseDoZBIOG910D932U' +
'Wdtk1qvL+ClSICqf+oj/pHsBMvcdVYxMK91HDQqojxIJjtCsdtCx03wrrghuBzrShzviFvb6yoGrIRrJ5dbQUwFfiSin3IuoUPh+' +
'KSb5VgsuU31AB0mKyRu8atUbeVMckdP4FqJBJjAkiSGFZYMI4Texqtb24D3pvdr3+81hXqpsPKoqRjftN/AJFTQQXu6NyPVE5j/s' +
'9Sh02FDFFjlqgAFLFq167JrxVLs7M/ZUnwy2f/KRsZcUNXbYeH/2P9rL/foUrr72dZd7W7sU7fdd0657e9CkbfM7rqxhm+Z3Qyt1' +
'GYSjf2SL8doSoge14oEdu+Rm9ug21VaJmQfDayPA8DxwulrQKL1cjKD3ndrz4YZWv1+PzvInEmM3dHm7iYK1LSPNqOg9qHs6psA+' +
'lXLq7Y4DWzmj0AlFs+AOPR2qJjbPa4M8KBTJv4QwaGhJsoI5z2fCCCfiWl/aSryujClk2P2hfKIvM0QYF3g4jXlz8iU4gmDEgJxu' +
'wwiQFzLzdh3sMV6QHCrJ8kDMtMMORilB4dQnhMI/h/RSNMw9jIN/t6Iju1tEzuax0V+AP3Nn2JUZcfpHneMu2jANe5WP6rWi2JA0' +
'71V8vGYxLFTro9sV+G6dT3EYe2yICsMeFl37/YD4Paws87JSOXljDq8fQE9HTcJnmVju2u+62tUVH1FlaPa2Aw1cJ94dDW9m174r' +
'jf3HZ0w+vCaH/XXXEy4Dslij3cH/aNlJEW7tu0L+9s43dtG7QRfKwnMDNLokMNnZw9ENOkBjrUMFN5TZ6ePymX8mjsLj4NhYZcOd' +
'FtcEr5c+zgEdZ7HwSN+ptRdS6XmsXuz0f63nggj4UmYOh/Bt6OIuzb12p4LbzF44qjLBbTBwYQec3uvgN/Q/1eiqbRtXNsQE7VI8' +
'Y5mg1k4I9wmXKjaDrVCu84EKNlqVDUZmyVarI6mSSJZFsIyzguJUsYAXjVGqRsqmRwnqIXBpr6aR6FfxxI9k/FjROewOttrrHpqt' +
'drHVfbPV7karFKuKtvE6i91Rp98JNkzVzHZpDirAoPVmXwYGAuuUjZcgoqV3R1sW2O6vt7W/3q7+ejfvT1sJR+kUNja+iZHwIe8O' +
'+6OWYqFuJGKUEYWuDQjYk+akvaYALVLHdZ2Jb8cIKmjVvpmJ70hZFfVGN8s4ZoYdknbIvd61Nr4fGUOi90maEuXvdE0QDH1SB0bt' +
'BkyzrRPi8Xd2oF1mm7zBN1S3eCcYsvYhStkG2zNzGPJMwkgzSMZeyBjTloIvzAVHV1NTkIea5A1CGGP3UQ7brkFZF+ebdLW7EVJN' +
'rvyRjL/bhjsHPpWMMFyEe3IwiNL0azTH3oGxKpPige6id2g0hsGndVfA6Bkvh4gYdE9HFM19wDuit4FxdTbH3W1gPmECAgwreRiK' +
'Vr2FayaMgpgjI9EzWFyAoVyvR6qjzQgUeO/Mo2kOXMgyX6GnHqZwCwWbZrNsawgucAUfdHsNF/onxd7STOXONIjoA9BVEDH6mAPW' +
'7d6gB9TxDruEe7a1f13YAzU4FAlvjwDV21FpG3nfnCNxWM+RaGVJpIjbUzJ7HZzYVeaoXWjXsyW6diJARfEdoZxpGkmfdPqzjcad' +
'KkUu+j/yDnKW5nrdhLeYSovaQ7R/3k2aT6sUae3BgLVhdhTZXeVyPKreXN8U2EJ07aaA55xKq91jko/YLM9O3u/yhun5RqLbQ0cr' +
'GdG3dgPrCGL6ZVPeHhXMxaql/t0VzqV+zHu88Zj3Py3mNVLjdu6pIxXI4/hjTvOgoSUpV97SlCVJHsnwFxJpAoiK4yFv3SwN/MD4' +
'un+Dr3eSxzpnO4Xf9lU4jMH2GBqyLikpO1LTjabam4ExGkRj728kjDjekEX0a37CMkQk+fYPho30zo0sApsV0aPm7np4VQyaySvp' +
'aHuL0NvZLx48fvHtr79lp3LOELQ6Ox9jBMIpL8oxOpJN8mUpxhiRtFhEocjHKKWY8HKMJg+FyBciLccgs8JmEj4TY8TgsywWyRhl' +
'SbN5phqErO9jBlG8MbPZGGMNYPBkbJmGAqExxiir0G7AYySXlQUd9YDyUxicNbNikUeleMSDOSzp+0tPlWRLjNCMltxaaphkaVGK' +
'/AyrOMJjCx6lpQKEMr/QIAEwU14sRDZlYRYsEwGtQSjmZRqKaZSKsAVk3m31Umoqn8QQ5b10lbYwXcaxmel7kWFAQrxMpnGW5Y7j' +
'OIJkqR8+wA33OZibHfVdSv8HP2QJOwCZ7GEXCgZW9nBxgZbsMFy2z1ofIM4IdqQenE2PNFe93Igt5hiUcush3FXKQPI+az1BqWhr' +
'59crnsMOozqVSGE4SPDL+BAqllFaymJzPvMINs7Y2DfvxMVbU+A3j6oVnkel+crc/Xuse9yD6ER1IDnZABKtCUJR/ApEyY0b67QC' +
'nq54UY04WPnn6qQewlWw8ucims1LWVBXaa/8mSgfZSnwfE6rF7YsUebt2VbQCbLFBY2+TgO9Y1HKhIs13rx7C8Dw5p1eMCglADsl' +
'qNgjODqhNyi2Ir8heJzGFFJHP+fZDyJVB0m3ZwQt11WNmOWs1ZKFFtatqlZOF0bLM0NTcYQYvWPaWRdZMsk540UhzY5pE8dskeVs' +
'mvNEsPTq78BHuRDpHDy/I8hwaBplI6kXX5xV5wXP9ISXLYLUqgyxmBZLzvBSP0Os6cw8jVDf0Cdv4WugmcmPCLuAyJlDS/mAGwzv' +
'YKvSkgdl1SAEBhh6zGluGK1kQAHh9yvaD3GXkzwq19AArCvww/p1/QAh8FmQv79fs20IVvLyYAGHAEqOyHM4PyZE0s0C6PdgjyVR' +
'GjHYdyYSlizjMgphB1ZgBKB2R21IxlYDxuHlKmPBsig5df5vuv6w02HZQgDDffWfRIEbik1XO+skIozCzGV//M2/R2at14HrIovn' +
'UZgV1FKaMcRbr5bFnEVg41xkP2By31DkOfByYKoeL2Oe+2yAh6HqS7pSSuCBtCHd9QmcMQ4mTdXcYOeidMn1VMD+nS/yKJhnPkEa' +
'xfpLI/NWwufmOylKI3khRaHHyCjq/98L6We4jqLQuoo28bteoI/B7tUq3mNHGHjOXueT2jr/LGi9N+jYaL3X6/w8aH0WZxMe+2HO' +
'z7+O0giAF44ygAEkRWJdzNRIAhHPQt72k+7LXlR54vWS/InnXUMsjPdJKpKLh1l48RKxEOitTW02YNjZmSEY1phibKIDfZgSnoYY' +
'pMOJZksew+GaLKM4dE0XLOEncpXYF18weRga1pDOhRpuy9YTJ8Uih4XJs/PQAZGccf6qDkBeSCdxbO0YAmGxyGuKRjL4M0qqi0z4' +
'a2jswrUFDgl5H2K0ObbHzvA49YeW7gwj0SXvKCD1lAfootJ1PZa8szqDuT8FUhyHhtJqtGDs2bq4jRwul0zEhTBm0gSPsLPWstB0' +
'PHPw8ADj81ianTsuUXdIWBASIctJYYo2K9sb2tmp8sC8bmVpjA/ixZwrvJVEqYMiCdXMnhHS/9oIoAZjpSYH0pMB7sqemiam2aiV' +
'DGolDaKO5nW3Z04U1kdPnUT4tUDH3XAw5bsn1tuY2NHGxI7+tIkR/jDNlcj6C8zjFQ/2OhK5I8xojjIdDgIVAjoMonoPmBfBqypC' +
'CgigwDS0MSmnmkcWUlsaJZ29fPX09RO2yK9+bEN2ZJFHP4CtoiNJA8+mOF1WiGSRCzBqZFwtAzipMJEGczEGsmSZgL/xHFwBPUZc' +
'k2APX5ydQXFFRDi9jmoAcKIoTGoC16nHRA70SsxnYPCv6RrXZ8+WpY6YrFpx6CO3wqiakNlBqGgWGkKFQQN3IWTm/a1ssokLbQDd' +
'gfF0SM1NPFYYAprbFlatyH0Y9RzXTFoLHUwh+n+RcIi1loxVvQSUM+A4FPOcuxsk/59G8Qc3oPh3EPx1ej/4BHpfe9lwiGqF/qZF' +
'cUAgJv3OMHIHhCd1kGw1IQ7EMfhloSCmyCa5WFDud2SbCsFWQiSwhECcQ2aNOAab7RSCPkG4BXSMNO7jSlKAK4ljcfFqlvJ6+H1b' +
'3rQ1626QCMCW7BAWfDad9sSoCtuOiWutqKoJzAhIzO0xVa+NqqqS2kpvNfxpmr5siasqZYP9kbu9rj/q2bW7vR21u1bdjlnTNj03' +
'3Y/rl4IpvEHTN38I17HfPVJBp+1odvV7+niLpRyf1U3EzcVqsO6yh9U9sa485WSLcaN5KmKAZ3AqLtgsymUAxXoqrS1i2u0WY71r' +
'Mr9uc+g7qjv0VelEZEjFrnLrO2Cwrq8ffHNSr7pWxAll8oC1HZBr3Skl7DJSeUj7STuOYqM6yFAI5WuKC5FfmJL/fE151vKLbV9J' +
'976erTGQ5baj3zYTrstGPY70ahF+LHhKAFVhd0TuJqVKhOoRBXHraJP6QphiDaBcPMQmRvYRHvAJB6YNo9Eh0hkDrhKlkD7pm9Bj' +
'unkDTtKnpI6snHxZzL/OQuEgIlO46zpLeFIw973DLcbwn+TWL+I4WhRo7ksmVrsui+OeDHDbMc21/c6R9Xjcu96Lk0joULAQUi7s' +
'Q6zrbAy49eof4JrI8mgWpTz28H4RcA/j1T/N8oRTFWPRbSZNANP45Xorf2ZXI6ZScagWq7KTZ9jGIdQYhNEnMAjSKAfv/aMtVPEW' +
'zHczor9O4vduTuNrrRAwJh83tiZ1p+hOh1PRaDl0fc+7klM3OQ6pOwBgzaD4eJlHk2WZUXmYse+yGQ+z3ArVuoQTJSFnuahQznIB' +
'J3i58PHjG6USP/Z63Z7XG25JJd6r6eE0V7XP+j3ig3sdyTnZnIzHIOnD2a7YRRMyMQoFW0FcQWAykiznK56o6NqavFNH0MZu8wW7' +
'C6w6X/9isYHkblc8vFs7RQZRDOq/Vp12AjptOKh4sWvSu43cVr0eumMJHy6sc3YA1ofEio7kop1XAWWbD6NFBm5rlZLpmC1TiXOu' +
'DDmCmCcLWqkDtVLkie6aroQS1xh3Rn1JJrgmR41bbYt5JsR4XJB/a7XUqMxsgTKuC1Sa9Q5VqZvcCZDJmP/1CL44xBltdg9Y/qh3' +
's53q7dyqidyryYXHJju3aAfNvrVd2pvJhdyjyUdvUqXllrqIdu0/FqVFyWN5J2GqQB7HEx6826yqxfZFyUsQRLxn55B5McvH0DVe' +
'SPQrz7O8wJ+qNXoKo4JPYhGOyfKAHICgRZFiOVCO+VJYkv/Zkueh8y5KQ49NUw/Ptcd4PtNnFBlI1cKHDzQ8X/Vln2T4WkuZ4cHn' +
'i0V84QDLLlutiX+15qCGipBZZcDeH0hUzSCUMoRQ08qcMfCLYr2IszDKAWUnIsp0OEqolCwgOh/DLOjwoV79XARiAiUkc2cRssZW' +
'8gxwhoIRYySmUCwQ/QL5LHh8xlcAdDQtKHglx3hqSCfqmpPAkBiT5GIrEcLMXqjuSa0ffYWd1OR1lnsX8Dc49v39E7Xkqmk/4HCH' +
'uCfsskGi1txMu201I4fT0NJlTajfIZm+tXRKNaL7WaYLqO7YQKW+ghZwTauJqlcn1riNkZ0YQwBjm0uLDDB3CLY8W2JC7XQ71OoR' +
'ag0nnIY3cH7ebqg2smXZqNvY1tb5PIoFcwjWJDdgzKWaf/PS6056OFG9X5fmUH3CHtVYqVQjkuoFskzGJ+zeKeu7teOvUAoc2VAU' +
'MeUIDsUqi1dwvOpkgkWRB1laZLFgt2sqRGB66JV/zvPUrYDTKHVab0Cv30ZW7S0iRUABEjV4bElZQdQAxi1EnNC2yHM/EUXBZ8KS' +
'khHyqo6gWutdyKy26ptYrcao7sJ7l3X91reE/p8LlNatPXbhsQJCpXqsAFETajtAnwHPUQp4G6hqjwH3C3oQEvV5LMlC4TEeJQ9S' +
'PUMlz0H835I3TcszO0a1Gl0JskQh1zc/33jIjeNyq25Pzl40jxtvRTlqWx1I44ZHD4crtnT0XNCHf1o/zwXSHlu7NLRacilBD2zt' +
'8YldTfciK5oLUquqpiBrGjNCEzVZ89e/noSP5px2VRvhrUReRGDT1pWWcHC8x/RHlojySaroCn0jQPBCg664fXt1gocIyzdwBNIj' +
'JxYGkrpxdkm9REVDJ8aJUl0BH2E3f6KakBfAuFEGqw64XG+3eUeMGnXMAEvvbtsgVaH+0XNx7m7ZKflaHn9Px8BegzwcREcHrBRF' +
'KQ7mPE9FocVIv0aE962iDDeOq1HpCZGMDTBLleIsA8rx0S8evPr1sxcv/lwWK+XYxUIUY/Zi8p0ISv+duCgcS5Xlkg3kpavQ+XmU' +
'htn5Bja/r16M5Uq8nkdwod66e1AEebQo7926q34c7AFJZP/HvvxVGzscsydfPnn6+sUZe/Tg5aunj0AQdQbkAYp92Cy/+t00Cri7' +
'2QTM6+urP4SQDSdKvxMlyOceP3n54ukZcLTUu+TtM589Sen6mizzojzIo3T25fpgGme8FDluwrsojnFFD8o8ms1ASyWCiMcHy0XI' +
'S/Hl+oB0eSyY8wSvobMnX7989cS8EAXkF4XGeJCLAqJXYsVVVIDtAeg6gijhY5aKdL5MOMvFLOceCsQ8Ys+zJZCxWbIQaQFqlpD7' +
'cNzZowzCqC/TIMpSPoaSNk1lzHjBFjwvr34fLCGuHTD4NGn23dXvINp3tmQzns55wr588errB8yZ8qvfF5ArKs5SiC8ob4BJzgsO' +
'KqcsyDwQcwKX44Gd1AzFoi7538Ew0Zs1R5spENVlkMMrESBLELekDZkekacNM2hochknvBA4woJPBJvyH0TusydA+Bdoq0UKIqlW' +
'kuOHheHpHGLBFDDcNODFQQCajggMq/YrGWOULJD230cRkE8LRrs+1lKhYJ7BkMS6lLFlIKeLoStwiqs/yM0D2iDnF6DU/cMijzJX' +
'NikhaGwsAMk3obk7i2xxB4XJaQkhTU9YkF/9voRUogkH5LTPBCQEjLmyEdPjhjxPGYqiZfpx2Z+G0jFwhkUWL4kNhZ2Y8tkyhlxR' +
'oJuNE86K5QROqUcTFrQ6JyTalqQb2tiFIlrzBHLkahVoKIoVT0UgcB00toHhqCVAGFPrYJ+ZMQt4AipiWloAfFHQK+aEWZId5Py7' +
'DAf6PFtxjy2imOdqs4XahxB14lECJzvMCvaKR1nhsZxDNoGllGqhFG6fpWIlgGxZYgZxA6ALj62u/pCXUSAwmXjOY5jFoyzmiyJz' +
'NQfK8RetJnCWUxGVmQIcBNkxy1Yij/kFbi5nXz85+/qBIaQOUX0aXP1tAip2iXmYE/Dkv8+yRNk0Bzz51UHAk790lSodljjnRUnQ' +
'AwmGwOpxGpVAZV39Pp0taaaIeJiurGEGvMg82lwwLuDp1Y8RLhPUIsmfiLMgCjlQaGqLwQ8N/KJxo+TKwyLLjYoKn4GzI7v6UVpc' +
'shwVnA12DVr74nrs+YPHD/TIyDDiYbzMffYa+HWIpi+ikrPp+i+WPI7KCyZYKeBuDJcwWIdPeLTWYKVw75jxFTnMZwWdxELDoYzu' +
'IRFRWFYrP4/KoswWTOOkZcEZnwpQQqM5mEvI9TUOwFnAkQx4AYuphnfadceIzIrKAgJMKUSp5Ma4D05v0NnvDjvfKzPSCk0BDsHz' +
'n4BkY54tVyJnKz7jrt4zcMbFWwN3zsBMYG6ltnE0MPcO4kWqQxYKfbp8eVdMwCyazEZEugZJN1h2gKErjPqZyJjTPT7o9lwQtyQS' +
'baYZ4yX/fonLhR8fKHx1kGS5atHDTwiHLhdxFHBAMYtsGZCbvZ46DuZFwYYVTDFnur4HLv4S7FwGt3vCxJqXqHvDPiAOZQkSamyh' +
'AhX/8ADcXIMMMhyaPXlMJIANwckSTjKcneqgYCvQxvdLkWumUl7KVz8ykc6yGJbGKfOLA2T93LG6Q9NlGnAZbwytW3SoGMd9f6u1' +
'LASkhY0CMPAAcQO4wuwmnlyTeiLJUjR1bn/ravOmaOp8i6T9l2si7L/4glkFvqTwlb+R/BBoTSCFJBJbLmKgNdBUhy5YGP8tTUl/' +
'5aQ8ES4KIDRN/u0bKHx7wi5xIRx438AAs8uqnaj4MnWmVT05+2lNEgZsMxCDAD1ycQOe52KGOESs/TFbXP0OCCnYIzCM8oByvvpP' +
'sKMwYZiUYAWPWMBjGfwNVg77/8ppIT3Ucl00V1aFdOfXS+W1TcUAHlV9RGz1+goPtVzXBe7D3h4Q6yqeq+tJ+TCwPYbIVu3t5S0E' +
'k0cPXp7hdxIFjLuYXyEDsS+ceiAL+LtiDKce7YeK8cCTMB9lafFS5A+R/OuNarl6CFkXY9AlljmP4pdZlMLnPY9No1y8ztLZEt53' +
'YGC2bBpXsBgD1onSGf7AlcJfQHrgD4lr8Hc1onGnngW+mPOFCKkRmmRHz9GYYkfPsJKD49hukYkVochT9ubtCbFT79fehYdUn5d7' +
'cTQVXsLXXlHy3Muz8hLAghJsQE9s65cJX7/Snz+Dv2iY7ZVR8K6AlrxpzI3maLgbza3W3uqiGga1ji1dsphyd1o3sGqP5mwPT4yD' +
'bBHxqrU8KsSlTekp24QDJN1kYzG/EDljWgaLDuh0OWQV6cVLMNd7H4Veia3D8DH6Aw8CD+NDFDhd2WRRoifNAwBwyKoCJWewqFbJ' +
'ozwqdQHAyMNlOBPSHaFCEt877nuUx4KxPJxAhdUhTObKQJorQhvpMpmIHOWGK1Ky3mcrFeFAIpoVuwsuw2CShNEPHKjZlZ5oKxDk' +
'Ab6pXDdisRLMeSayMZo/ws2cili4aGG5eWWmGX6GYL3jBtt2d8FK6umD+YdagSmtABQBRjmx8O/t284UJj11IOvtJhKWUhcLARdB' +
'bXHPoFX5wY3X1WwR7WGtJssoEc+z82sbVu11rPbyNHS4N6mmwZWlEnJaiQMaOmfC2oy71oektVt51sew75zdZ1zt+QSimes91x9n' +
'6VmQOwDlib30+EKIFGajb5Cpq7VcSqNmb8yUmmKndMoAzkYdNmZJ40aRCN3aJ6QjH+S5WtoFjQaLzYVFNfvCj0U6K+fsNnUHC7tQ' +
'FMNGq4/4wqn6ppUFWyAgTDEjB9gPfE8whW4TSCwrMhbxPnHkcPwtpSeQW2M2F2vWvgeWccDQBHPhwlVMfAEwYcApbDAGtiIUzddm' +
'kwaX2o2S54Q9KvCZTV5MHUSteP1G00rdAPadSGEBGZbOWnoT3xge0G+V1pR8hNQw3uDnbxEIGryD0J+CnbKDf/2Z86bTPubt6dv3' +
'o0v3Xx1EvliLQI4IKAWrSn+jimoN1u90c2TR1FEQCgrJ5E1XjknBAJywvosv5286b/flP139T4/+qUzYwbVywfNCPE1LZ+5B5DjV' +
'u5Peu9cduV/ACOD3Ef1Mv8DhoGibjKJoASDGxQHo9+//leP8Vbjven9V7Nk/DupzpSn1XNXlftKDrDfwp0d/+m9lV9HUMcWRamtc' +
'NfW7bDRw6ztGe2hcBfh0aUEMp/F4XK5sQB9pQDK+JvOF1n4Ay9ry4EdX/ejJH4iIuNfxuu5+y23JywUBHyjaitUdox1xhBeCZJmV' +
'zXzGumuWLhOloSZje1Jvh2KRRQWy21d/YJqlBmdEonadCc85XUvS2dC1rhgYirSsr05Ks9/zbrCPpo46hvdOkVL1JVG54WwGCLKK' +
'OJTBEn/rK1c4wq1QKv0Hr3UdNL3ptjrSmS50o4HtQTcanFi6/ib3ORxVsKX3HQbd/Z7X73ldj/7qJGsbdtwN4ReOq9BAdVPu3pFn' +
'wCoEEdpScdSzKvZ7Wyp2zWodtzFAxswKsQ5GO6OBN1JGMJuQYrn4PlfqZMvZb/MCVBcVcX0kzw+5IRlmC/BxmfLk6vdxpGXKzqaE' +
'WDlelxkSXCbQI4/xZZbXQL5+1j2Gvnlo9oFbjDm4Jvirp1AwWOv2+kO4fGfVzwn91PDSKhY8f9c6YQ3/UXSvNJA2J6rNTofavMu6' +
'3Q61eZcdd1xm39eKErrL/BHERBBEqY1Zq5jzPKTUyiDsO1iJPKkSLKluerKbe6eqH+zyWHfZ7XaqaVDrJ8bQwcEl/Y5vb9RoaVC1' +
'tDH4Qxg8rRIMfiFKHtPglRm16gHWtnuoelA/cxr19g6G2EGanVuLg3MAafBBEIEE3upkWLU8NBah+nbXf2BI+sMythZGtmjN4Jp1' +
'GQ23LkyerbODFf8hatxS7GRg7mg1A9VI87DzrOAHBX8Hrj2q4fpKH1a7enjjhlciD8XBNANLLGy4djrMu3iW8xUcUTyrin7DB+Ic' +
'hGQc1FWehk77uOOxEeSMUIeq4GwaL8slPyiyidCTMZpBgKjOFDQDAWeOqRWyQM8CEDpFYMzCZzxvaobmbY0GBgNrI0cjNWOQ3zHl' +
'jSNBqNJN9I86J7Xl0zo1thCFvYL9Tuc6eJRtSC3e3oFEsYZEdEwiZ9AjIHvw5i3gVZS58RL47h/IpAfxKjjMXf2hkk7fwrtwVgm6' +
'SW9n6X3AFAdl3SQfFclimYNHI7kosgUo1KKEW7iah+FLnpdOTWpCN1UR/SA8XEMP4EVjcpK9nxq8E13gVP7hA71QxOK9U4Mdcm2e' +
'+RaTdRfAi79n6zFYu4wvPLZaj1drj60uxqsLj8GgxjgylvC1/IWDHNNQ67FpYOhjHD+C+tiBfw0u0YZ/hvThyt1sBl6PaQlYnpVj' +
'AL2OB0ERXIyblI7paHjHrvTUIqOJSgZHN7PFxJq8tKqHkkOnkoWlXrEAMRBOFSdyPo9K8XW0xm1ITW+H1COKcFMUiSOaZjk6Pkm/' +
'J3B7Sk8YeD1VdKL2njB4fwz94KGwASaJ48EMPihu1OEzKV5NDOIiNURAXnVUq4dfS+2K0zVT8OKRtYiIin25XcErGEVppyvu7q28' +
'ys0KHlmbRrnnd4829hUnBEu7h+lh4JeLAOXRVKMf5Bv4BTuNYOKyCcgbydbIlPUs+HmKcjlnQwwKIlCFX6Xc1DgYuG2y2FVyVb+Y' +
'R9OSzBVV0cb5MIGf5eO8+YxszBvAMx/fvo2SWQOi+353YEOw7BnAtz5VFDgaU62ktqa0FiS11c0Cct/6xKnUlVJhc9qy5LpZj3Cq' +
'r8Y4gNoCPNNPG4uAoxzTWBkOdoz/oiPb5jnf+B5mNobdLA2M4h9CUjectLWONJXGZUTpdTPqxcHp1SMx98byUbGrxODWAsqiT8Cr' +
'mzBjrbqxeOiS5g/s6VLHNN9mOyNpI0PcR1ozldnX5habH0qBFRqBoXQMRXVSxXRy61t/Iku1OnAXPp2uvYr6qaySdevSCrWcg+Ke' +
'5zPkn8lCWbPYNGdS0SgWbAruoA78WwkJQfg9XVdY7vvv2SmI/rymu1SZqH2/RNWyacxElkMOueIFMm59DBgKbveVKMooVwtrZtRE' +
'5wRcGro0+BpckAl9iih2nLTyKIFYu9M1iCa/BwGwQ2JylH+vMWgATMjv99D73a1wM80E7Qb1suocIGBBdfVj0g7yCOMtFeSFjjEW' +
'eMGuforLCHTojiRvSJ/MC1DSzHlR9/HPs8ScS8ezSY42TNY1Yqfp+w++pCvQ/MC8DXW8CbUpb6K3ldk+zBPnuPDppmq46dSKwSqB' +
'V/boyHVN92L1qXHJLfxAOcWbAjtVn4gXTbTIBmqVAKjZHt3V/jGEEfKtxBE0eHDdrSBTPjID3W18AFSO+QU9M033mB8olAdKxsrC' +
'vdmL2Irz4WEUIVCaaHiaroEpctFvXKvLDsgPBcGHrNHGtmmHsjcjIzMjRXed0GLqOvFM0TwcEiBxjhD+XcwOcKuR2lfkUNfvSApC' +
'P9BOyAe/bxi/Oylgb+IgS9a2FHr3mN85NgDFVvaV1WJa5IYxDWegYxcDVXjY8VjquuR2B0QbEJ8NcWloTP2BOSalUryHcQzsMVXq' +
'xvqYFF1gjum4Y44JEtaxlOIs66ENMSw4hACse3wp5zyEBcA8lZWxc5tOGcEH6ATHBmiQzhBkwBZwpNquxow08FGQ0ZGQsQUqJFwQ' +
'QBAkQCyIoWuhEFzxwTYo6A0tdLEVDrZDAoUv8hiE1TWD4zYcRaVWACyNhka0doYNEnGiYBqruNss4GBXYXub0KS6PcSO1Z2xIXHp' +
'D90bLX139wqjh7s+d/BTrnXPDIpbCUBrTjn42nQfAtuGRmpli4GqYZq6k1B5FaUzqVuWVi9AqNDvZkoFidnpuoEsgbZuTpWgucjH' +
'ECW1oEsGCr61+5DDiAnfjeA4H2HOhu8dF4AZpKbdnpESjNRQ8MU91u2DChSw/pajsIF8PgohVmhnqPrRg/WHLmDFjQNyWQuQsL57' +
'2gXDM9r+usRlwguwCN00vtOG5XREfg5A1GbNi2wBYiBp3exVBsyYipOMl3cD5ZfUlLT6UHZXAJhT/caCTFDVGEKhBtiUTd4cPMmI' +
'ScEnmRVlZPSkBqVDNAK6l29BbUU/Je3mbngBKqMCqvbGqg1B0QyNbLmG8Z+hltqBSRoMXQukE1Bmyjly1Nsd/Ou/Cvdv/6sDHzxH' +
'nNKqki4TkUeBrnW/uRoqUk4ZihqQ9j5EcwvsAFKHYBo9RzUGJZ0BUdzyQPu//vV0/ZBagcZOZNHLDChXTYJ2qgwkUyIRjZc4iLE0' +
'MoAkAkcn1W2qrOdTXgQC5Y7gYzHP2JRCggDQAyjqwAQ4eH1epz7iZoNKpxKgS1FsC9JRBbkFCj5LHqACyoDton5jVzSBtXRIVd2o' +
'767sm6dXP4Hrhop6BUavYG5fRt8vMY4shhRWvf5MZ3ibq0CYURy2fAvbG00dZfaom1B2j+pQ/zmE8MLDY1Q5QcNIXWCeayBPsmUe' +
'CEMMeM6Lx4KTo5mDzI3wQ8FNUV915KHDHefdOPF0gnGzVA9wjmXbGwdYoQi0bqzYCBVrlPB4xUKT8LEKTLAZaKz12WQwCI0gL3gC' +
'oxl+pmNo9Sk4g4p/3rPCux3ssSy/+gcZjEjHKh5DTp2F+AEtvjE+YMKRKf9BpGRlCITTSvxgM7DnUbEotMgV6cuKa3RwZGBdAgEg' +
'4HzK554cZBcE1lYtvGHNaiM2Zj2ksL//3rx4DWPAe6w3cu2RwF2JBWZqP+OT/VOq38RZS8kyvSd+WulEml1gmNBOPQY1roTRxJHK' +
'OMQey3NZBtF4OjochrkGPd/eMVuefEONqP5WCZohjsW+JWjOcxUIxpQ35/mef7hJsratOjD+jgcqX5IztyEZbvuw4zYLqIFp80eu' +
'10BEbwrRm5vAzCeQ/VHKsFW/o47XHhlx5wx2sFrTDx9ohcGAs6LqbZYLD0uS5bkg201e6A0/IU+m5P87iVc/gn25kuwZ222QlFW0' +
'WZTD23uLRn2oK694RoiZ7DZSgWYI1M7eWVOL3R60OBoY/HETIUjRKYXphSUj84w1xgY/DAg/nghEBhkxTBrs1RUir48833KB1MMZ' +
'XG6XoN7cs2srGfjswV8+efXrx9+8QiPzNFvxMRAd4NsSZcW4ixIkDAeGiU7AxGHco8C7AYYqG3f9QxijcTXZw6rfT2dqSKyhKt1T' +
'dql5WRl3VLHQEUEo4cBDcEwV1K6c9yN80dq8h9CKOlKi47OXTx49ffDsrOVCIO611cTTNBRrM7K3g99VoUXwA8vKFkcGtd7Au8/x' +
'p6Q7Jc1Z0RCXDReqnPdN71RKiZWj43exMIOeWMtSszC2XgLHjpYwDby2bGxzUTeabKhyF9o11g7HafByUlAovRZMUSHKXsl2nixx' +
'8XdrQ0Ko68K2yQ/uyx/+mmGgHkyiUX93gZbQBldJXb1nUTguFj4EZCeFRyGlsh4rNx0pKCPOeqzP0Rv8FsP0YTau9XiBOpfFRdOn' +
'YOJvK5N5EKDzBpr8j5EHuWyUr0GzkP6hGp6+u79yWr98+uTbX3/bcj98GHU6HlMlv4CSo06HJPxHjbIVTKQHKSybkSr1Cyh1BCi1' +
'6p64a0Cig5qQUdot+lEo41qJOGvR9dHgMKpiwQHeyWVWBvOukHvl0xKRk0YtFGf6KCeqUIkejtmYWcE2m5Thj/K6AkBTIii8cSD4' +
'Z/oo10pxCAgK16jf8/weKF+QbX3zHvcctvzyrccCBMy1xwKEwosTq3U1ju9oHN+xu2xwwr7bGIUKVSUWkgACsS7aS1lB2qQ8bQ0k' +
'WkWspDM90sEQs4PCZ9DYxpcX+kskVrZ/CQB02Kt/v9A2HOtxgHAfXFy6dq1L68ncS/p0URbWF5fbZJa7GbGPuEcrD8WwcrtlDjr1' +
'gt9tmmlvV7f5KtUaXZzOkyQqnVBrvW9joWuESKdJIyEdKrteVXbvVL5O+Np9r/ESmWwqb8LLW9v5oCasKfugR9WqX6FMf33CFFrU' +
'ZRfUDz3wIKiGiwg3z+BQqGEfVKO2JqTOPJAWLVeFOHOqRkG8N9JDghIjPZCB7+Q4PTVOmSp0OIDUcw6Yyu3TmPZYv68JxFGdQGw4' +
'+Ab3NdoDPqlBDcgt7Vi/jhqlDr8+RkwqAFjSYhzS0Bn2Ot7RqOPunTWLt+vsQlV/D/Le+f2BlXmvv0Gu1kTqWwdmrGF9GbYI3vsQ' +
'0xjuiAHmbTXF7FomY289kpJb9767be+ROc9iJQrEnxYhRi/BQBJ+KDkgXisokreCFGQg3MmQrIXkdmJZ5zYnmKY6Los3ZnOGoFD1' +
'ij36C9k1/NBd164hkQJNhlXemBVrjdrsTxoi15KGyFuqXToMp8fTactjI7x1ZdpDW01rcj5GK/D55Hg6ws+HR/g5JJmpXdH1wFko' +
'5+TJr2j14RfQDkCa8OQvdeFfYqG5ZatzemlRIPXTZ1x3Btj16fTB7WdYUQJGRkEBsFxXPy43+UY6fDjYfXlKV+euHKm8v/odr9vT' +
'DPeo4406WyCcbteO1+0M8YAySnOpd6Bn65a2AL2kcZphvr8L5gNMXVtb84tebck9tjrv3WCl39FKv7NX+pBW+t3+vrsh6ggwyata' +
'RqBroHe5jOAA7WxQk3sgWWgUPLSHHW+olv2w43WP1IN/5HUbP2u2uP8snCIIg5BGxUP2pGxj4A1QPiLtjA0UsdmW20RLN90tug9U' +
'G9HdstcbSZCA5MUDS1u9CxiAbd4KDLtgIRGloOBdXzkt+WBNUJa5er8T2u9E7TfwA7KSxD4Y1pUlG1dcgim6qOqbxEZ6CXK8SemX' +
'YPqTlBjAEA/pYhkX6PkccJCyQqCKeJXZ9LqBmJISljkp1f192Bn0W2AJvrdT+kLnot9wLvoN56J/g3Mx7ckk0j37ZAzpZEx7EglR' +
'oBpQ965ETUZZHZi+cWD6Lg2rwjsa5NuHHa+vHkD2BoTKFpnfyAMdhbfFw+Kz6XR42OvRaVA3+FbJnzwdZMxPvQ8IHd4AdqWcp2WI' +
'XsRUykjkuy+1gATfwkuoch/+RR5cny9KW6rfXeh3QJEcj/bOThrPSOdw2yFR27mi3Vw1buYKpdBIFpRXP+YRV9GGUOq8wNwqGG67' +
'RhIs6lQf2NfJoi7sJWKDmqAZZ28Jixfc3YPUBwVO3pIY06s9//ComaAs1vCZJ+XHqjHcwKOOd9iD/lUGc9Vev9PZRla2rYrohnHU' +
'8YY4jfqIe/2tzfgQsGILmpYaFgmYPXHMWzLN+24KVSB0eFUL3gZlAKHWO0T79JEK7lnU51b2riFSkY77ptT4O/Xk38gGCOirgCOg' +
'KV9W77SUUrJ+tlRPNXIT1XgIH5Fbq8r/WNritvtQMmZ+pzvCSNlo4ycDGkbkXVKKZJFh7FrpUg52ARBcQUJ5PSCEguBIqomz3EFT' +
'SdtavQ3hCCLgUoF7arcrZSvVexO9Ja1rG5lFsxhsDJGFpGRtpliw9u3dU4h+oO3gwZhCOJHXtQLoqwHaRuVbx6fyjVF1sOZkhTXS' +
'whqgkYK78HModgofjUbaUOCq3DpoV+LRN8fmzVyYU1Gm7dfMxDbw3j2VsvqAJlOas9EKVB9lQUXpr8CWF+dZ+heq7ILKqtpQSwqA' +
'Ftm54/eGMDf3RNVuemfMubQmrezRd8+aoq3caNKzua6Pc57NrR2czX2IyqL3cDCS5j46wdfcR3XQtvfggjc3pyDHtmUG11qrUIGr' +
'pyoFDpYpii1tqBmtRG/NU4LG19q6AyKEVBScafVhGkRX5W2a9NBKk6hMnHU1I1OSshMxbEz2mAMBVvwemD+CDHBBWAcMQDBHXlEI' +
'DCS/hIDh+jo1raksCZk2cp8scx6AqE3MMDBexh5GM/aQpzOV6AcFxBC8U8faAXW6SNA+PrRCyU/mSmYQ8+DdL7JYmJsCb4Fzn2uY' +
'a7BPJBwwoMgcMO3KmFva35g7NgG4nMyLN0ZO3bobVdWfa27qZF4jwyebRMdEER3HHQ89TPdqChCTZJjMbVX1hLt7k9xjk7mtrKby' +
'PXBev4ZWgJr9o84eGui17Za7IyrfIcZSVYGgMJtQTXe7u5pAXeMNaA2DPR81ZYz4OUxAa6EmdTKkelzJ3SJiiB/xgppwKq/4UlIX' +
'QbnWgRDKtSk0RkM1iBqmVKc8ikEfhpHDqnL92NKhTea8UBWoAdARwg/tSsTQXlcqTIaGlt8wBEPLKB0OE4zFPIz4JmP66Xwac158' +
'GVFCAz0yQFzqoeq009wR6Nk3g2sqZ97bNYKEPE1MEoBiVltXKRTZ94zSdZJwHivoZZIPMIv6BvyQoctJ19uQjUmvsbp0TBZXgnrL' +
'vNbQmstYpKAuV72YpQ62hCZ8Qbk2EnHiE2bbhK88/Fa/qDJ0tmGUHmtjeFP1mgJEP8qSRVZEpXgB+dgRRk9ZK4a4HRCGQNbdTGWm' +
'i/8sQ1cQI8UZ0pEe4ycyUYuKocqtGKpgwxpf/X6WgdRgukwjDKayD2Z/QSwyzOsJ4TAxLaWrIUDtk2kMcJ7lodTbi/gMnmjp31/W' +
'vVOxauVnY2COgMwHVIVcqPQ2RmIwvC/xvqcDVCBh0EZHPCOkn8EOx2JaopISIvdRKBSlsKyRBYsdNMGiA3qZUt4wdLdH7a771mOL' +
'rvUKmDvdULvrRfvd6sLBWDCo9uliYp5FB7hyjKm+6CITvuiAaCZUVETxfV464XovXO+HF3sQkl1BobZhQ2YF+tTk+4F+TPgaPvC7' +
'h6g47HZNdSWsTOWZKL+AUYUXB+HeeVii3pyK4eoK11Rs5MLEFW1oY7+5jfZmGzJBmT4MOg9br0cAbgZnCTKVCbdcbybwg0KZcxGm' +
'9qbzFkWK8qfKzqg2vUubjotg7ro+VaqZqGom2myGVmAb8Ww2hjVla/r3hTH2IM4KISekp25OrrZCwyFVsxOrBZgGRvWr8qh1/aNq' +
'669bPdgvWjz5a8va1Q+MOVsFCtRGbaZmPjaVS2rzxsF0ucwMAD3FyKhXfygSsFZ2eJIVED08w2Cb6LFoYSm8QAwkRdr7DddLohc3' +
'7scD6RZeBQZ13Ua8Uf8SSpG/E4tNvkLVtVmL2xSPbwrrNQUEcNxxdWJpnfKIa6nEVB/0qTrjIKzElF0nVhZm2C2T7ES6+gjS0E7r' +
'aWjR4878mrJUG8GzUGLMOx1LBA55Rt83wCfH9oY2r4MGpEOVD30aG5mYynU9V+kUsVGOvy7wFxh3wp8e/gv6iyrjzJYRjIabeETL' +
'bE+Mb5sSgpZrnRJU7Q3mc98725vGHjsEqXn3UD5Va7zX7e/L9f3woeO6ex2/T8mOR37v2GrePONmarXNGKVjlSyAEhmsohVGCyYx' +
'kw7LruFfmhpU9+BCQ0+DzYAFOxTjlBmGKKaoJV5o4cvLp1LoRRFVkBy1WM+dZgjNSI1BtKUmxFZt2gZ26/tWssTa+TxSdtBICEXE' +
'3kKofW34bMW8qSUfpvHjUdnHTMT+MXjHo/3NUR26gUoYoS4lB6rA6aLfZQycer9TNxbaAnT2RSYNRfatzMZ7eaduSlBLb7yXd0Cq' +
'XWtUXWtbGu1e22i3odEtiUd36WWBwjcNj3YBxOEuiOBCgFJyEyJ6/mgHRFhGT9t9z4OF3n+qa/mg17fP3LZgIS9Q+mFmhjZV8F1S' +
'wQcLPYjvatdosHjznWroO7uh7WvfuI793SeLaOwGusE6WTfAk5u6XAeivMEp2OsNSH1bL9nzR0eIgZowZC15683UZNcpyn42VdkG' +
'bPUNbDOBrBmUOCLKwY8JMt6ojBum7/PGdjn+cMjaLNoDYwXauIaNVxsYUbR7qZlEpQ8KZWruNmxje51D7KTrH9VwE9pcdWTudQdS' +
'r0OtEXjiWwgxQl1C1/4Qrd8cMO2XuA8cTNtUd/QxSFDBlFJOCfD5ACKgh6DC8X9IBWxnlv5opGTaB2jSp7dJ+6DOt0b79BqJH7/X' +
'q+0aimZy08XnhmbCo94OIqnnaVvCNpvnJgKHpzmSSvCvJpRuZCV2U+uvDdG6npxpxEVWGg0ItrL5qgX3uD1BzzQy8/rwwTLzYnch' +
'a22dNv4oiy+5w/36DktRRN1wOu837/FQ586dID1+4Ex8GfLowwe/P3IxJG7dOHqCkHU4qFsOb+xtnwzIMIEvbDTZpMmHSd7bU3/c' +
'k4bIHoqQrGdOQWehBWhp6jmd9tkKzLuitBS5ChJZ215L0FcPXmZr927ZrE0BOLWA6wDVeexok8Gp2JtCsTeFWk+LPt1C6R818sOF' +
'b4Q2q+O/QobLlX5sHR8wHSe/9GZe2cJL1qRoZnsMY3aV9nXWgJNQRUnxrirR78h08Hq/m7E52jXbTRL5Bte4Ik1KabRWgtWaHCQ8' +
'bZzfkmOXqLdlTvkOdwyraxv9Rqq2sInPkrt7hZ/v+cc9XE6LX5XvaFWhSjNNu6XJrt/12DVtojNyAwG1mTX+0hKn1rNXHDTbtzgk' +
'VU8gDZ9wm4+VJS2X8gOt8SJ/SlOOYaue6ycNTbyKcosYwThlpT5m5QYP+FFAV+48Y6V1yCC9gdLtXyeIQvV5W2vP/Q4oo1B/3tbq' +
'cyh07Z7ll1T1GrFTlTcKuG3TGdypcolgziOVqq8efULqzUjUf/VTEKFPrfKuxUCgGUuufreOkgyMhsEx8N90vOGwqOLO1lQjTCkl' +
'dHY55cV3vd6AnMnboCRrNYqrrM42Jd01Hf+GjAp1+GtP6vI9CMTbIKqydSRbBZj6AlVq/wNotw6LMtuEvR5OUMpR2DkmVEuUb9Xo' +
'XOZLdbYInq/XwmiQkXl3qpyE43q+B529EEoGmK9QuaBu2CKY2rT6lTqNe5UJUMNZn8Y9FEvFPdgK+AN362jXqYdKcqnhZ5PsZ5Zn' +
'59htDy80p+v3gBlBBKAPm6ShBjYNBd/Uch1Ape0CwuHQBBCL/hnQjAADwIjkNPUT/AskEP3VNBCGKaO1pzSYLBdJhhlENxK9xXzG' +
'V1ziZNzeDUDZHHb3Jto7+xReVnGIKH47RSKS+bQwEpEqt11ta4GHsNI1Bmy2fvtkh+ZdO7LquPCW/juATWuaOwXNv/HsIdGLHEOP' +
'HG6bNP43TBsGThOezNpMSZtZwBfFGET1nox+KcZV7jCd+lEm16I/VYYt+Vfn2aI/Xt3ZcWxsixo6vsDZybzAH5Pk9+zJq18+ffzi' +
'FXv56up/efnq6Ysxe/Xg+Z8/ff4V++rZi4cPnkEK3QfPHzxj++zl6iXbZ49etF/A35dPf3XDjL9plRtunhULEYJAOYUoL/kqCrNc' +
'H4NlAum43oG/vCsT6PIJZ69fvGRDNZwYra8P+CI6yHn6DsJpQfLWVURp5yF95TKmbiE0TSITXVJSAzh8aAjpoJ4meydSxJ7p1e8h' +
'9ItIohKOJcacUaMjBNKGRHglZr2FZRByGaS9cCjYn7346gEEnRUrbUx8sIJUhwdBJq2pIJzVBZwiDAvAHLBvgF85Bt8t0FSTMHWc' +
'fQchv8tlmeWYzxPSYobqhg+jAPIpLnIgBAjZTzJetFdRGsIL8GLEkYbR1e/yCNOILniQge3Uy2gtM22KvMhSPhPJPqfAq2DYMUdJ' +
'/yRLBei1uocH3Z5nIyv3JhkWHz7Gk4MLPCbf/GI5SaKyFOEYcgglAqqPWwVoCVseCu4jUYxBO56lQDs9xzi87xGmK5sZETtRWIG+' +
'SmMCGURkFpKHF09DqGPlXxJF4BQyx0x4qr+qpS8JoxWgnNCHKE+YkCQtT2UwqOL0FOZxv9UaF2ZamtCP0lTkv3j99TOQDzTV9nOx' +
'iHkgnIMvDmZe6wueLE5aRuldLI1Lq/AeFs6gUCVlNFI1QWDXmPQHiTxtm4mcgqKgNC2Nky2AZgacHxSFOWF2egsEdiGh1fcJz2dR' +
'Ou6wDuv2FuuTBQ/DKJ2Nu53F+mSS5WAI1V2sWQHpOVmVVqXf94476Cgsa7UhR8sSkijChzx4N0MrkfHGJ52Re9naNwfB/FkZlbF4' +
'P83Ssn2OiWTGx53OSSzKUuTtYsEDGJPfGYjkhJz1pU/kCX6C0d+7w8V6s2HA08vivVGtu1ifZNBieTH2D4cncgV6izXrsKOmNvLs' +
'/H0YFeAtO57GYn3C42iWtqNSJMUYMoyL/GTGF+MjY/2GizUb6SVUi3O8WJsj7m/pzU/E+11L2B00LOEiK94nUdqmgM192D/Y9jYO' +
'Vg2ztsKbrSRR+B7mOO6eVI011Euj4J21X0edzgnGfMftEuM0O8/54gSu5mmcnY/nURiKlIakC0m+ERUN+7acmJvW8YfWtm1+sOLx' +
'BvxYoFL/JBQlj+JCnoB2mS3Go8X6sqpQLJOE5xfvg2VeZPl4kUXVEtKoemo7jTXQYzwaamAYLNasJ/da3dLsyfO/+ObB41cPvn7y' +
'/PUL9vwFe/Tk2TfPHrxiTrePaDngi5ICJhBiZvoGZq8gaf2YcbpQYFwROrcUmFUCGD95cYGcgGUy3jIg/vLq7zKZsyjnoSgOFjwi' +
'wZ0UxxUQ920CAXxkc8kJ5a9d8R8ofDeYmYGS4RYlCs9YefX7ElAU5aEIAFMImRCaOoQbLLn6qYgCyt/LWvMyib1JFl54nxUln4n3' +
'BGjdTufzE8okBb/D1fwk4eu2frk6rwOU3NVEpMv36lX7YsyXZXZb3r1pqT9qr+VnxrsyWwbzNseLZLzgafvipH0uJu+iCk7bRZBn' +
'cQxbibWxPSprT8ScryKMl56WPEpPvlsWZTS9aAeEbxFjtCH+fqngoQ02PmO0DOks1p5IV07Bp6LNc8HbUVqIEmt4ncXadfVHaMqz' +
'+yusUvtskpVllowDHgdOD5AciGPXTtPnVBW/91Y8d9qypC3bopbdEznzWg+9nsZmsBv39giPpFkq7E383KjFJsuyzFKPHvwkC0XA' +
'81A9L/IMjMLNomKeLeD5/ea+qfNVZiGQhjHJUPCzUERrMGqdAcsF1GoZBTxmqygHbXoWA50EwcgBJMHSgVgWswecBxJxETSRsTM+' +
'5XnEFhlEgss5clDyzEjpm5zi3rahyvdRuliWb8D/5zTn6Uy8vXl9wKZv5crAb9hM+2s4CMbHiJtz2pkO6+Kdb5wFQPny+A3MF0YL' +
'fpzxEIjcxvZGg63tNTVI1z5BBkIogAdG8Ros1q4BNsMe3GcSVePxgYmpAjoaWFJhZ5JC9A4Xa+/IH6zOvQG2uUFT9IYiabi5zBEy' +
'PxYzkYYmHeEPeiLZaK1/JBK646IUUDCVNC7fNXOvT6QLExn63dW51xs2T2RXR9UU6t91RWItrA8LYoIM0CCTMpVDHcClp/YUfn8c' +
'XpINF8vJtvkfNc3+CO5/r+cPh6tzj6iBzRXo9jd2Mk94fALshgJDEDHJMQRZlC6iGGhgCzvhC3Or5QYMFmtv4B/CAHCMW2EG5JET' +
'nnuf5SLI8nDCczlN0FciJHvQkds01hoxDSRkffibZJ3sN+RRfAE7ZU+oqZtNyrDWi2xSIuAFRDv2PgP0jD+3zAf6lU0Aumy4gMer' +
'qIgmsfmquiXqF4q+T4q5EOWWPu1Lxuh9o0/dWLaY5VHofQbyBTkzFPHI36APoVkaLUK3g0G4moMzMOx+jdjYJDGaCItddMN1RAcN' +
'v7oizcvxfdMFi1UNxsqE5WNEJiNAJiNrNgDGY55enM9FLox2iuXEwx+hKALPTyJi2fAX0Oq7GiC4odG+v8H53ArgCAdzwcP3wG7B' +
'2dggKoBtgu4mZep9FsyzQqTwaHBGHQKZLusya+N2cyib+BhAsA/IoAcLqEj9ioEs+aTAcQ7scfoln7y/EX5TbR4v1qyr2gX3qHe4' +
'BkhY4nIj7sEXEqlurDG9lcywsbyA8VW7y2IeTGfNTdO7LcDUw8H3/SMY+/A6cMLzJXkrD1tOs1LsBiAkn/EOug56uhXXBQi7Yuh9' +
'6c31/pMO7n87jmDwSRzB4FM5gsHPwRHYK3wt5a8qsj3vs0m4iNbWM/HlO6hm/fkGIazfKFq41v51JLKfrQjEaxfoTuw4iWaAbHyU' +
'6N8IRnv2tqOozd5TKFIIbRnFIUQWrYhsSfrqu6l/FK7mCtVGM1KPBID1jMurh5dX9wh2jOr+d4kII86carJ9fPteU0asSHgca9kX' +
'bOglXgJRkBGOmPAiKsaDChXjT0UejixxF8Dapb6/EDWaUydxmLrV+IqXPDc7GVZ4FH/KTuD35eaE5NvDEc2oGXMBIe0dIt7qA0l3' +
'uZvDUbM92sbj9EcWj1PNVU8RGHCYp6K45Vk8UivzJy5sfZq9rnpTk6cNAGVf6gvdfIXY/PJPIZN6SCYNENK27szoaOfO9HFnerAz' +
'A9wZzTEY8jqgEE0y3hbkaerbMyljXQdneZP9tnfV3O/ekb3f6orZjvAvzT62cdsnRuc2RF22Tm7d0hJ/uKpBSSvS8NE8ikMnKEB3' +
'UdMloF7r7zJUa9XUWQ1KBYCIl5jb5BSUMS1N8oMqIZoyp6oAFmSqSntVtFyXKVXyqnhYpjuUEyT1kY7LUNcPYl4Uz3mCZuLq3LSq' +
'92A9ynRXVXkhygdlmUeTJRhWQh6AdswnIm55rT/LwNUCpk0aJ7RUyDmognO0qOFhlptjqDQ9JGVt3QVYZzi00zvyeN5h2AmRCqd3' +
'QE98594f/8O//6//+W/uHkD9ey22v+VzuH/u6PeNNQDE79x7uXpZa6ypcrGc3Ln3eAnKTJC2FmKpNHuPXnz98tmT1y8o0USYsXlU' +
'lFd/yCN+g2YBIdy594AWNQNFJC+KaMU96dOLIq+c9Kx//M3fsn6PBSIFTaTUWO3qsHXtIvE8z86bV/k3P6mvq03jYfhkJdLyWVSU' +
'IhW50wriKHjX8kwLBxZnAd6K/jwX4B7XOgAoks6haDFN1gAKnuFRRVNlDjy51dHwgTjKS4qp7eAwPGzAPSGb56qmeTqxoovRaXed' +
'JFAnm2cJnm9+mmTtHedJ1TBOFHZpvrv2VAVZO1tAIPo8F/C8TBhPohnpxYsl5A4rBMuWoGVXtcLMHuKnH7d//u3/+X/8fIcNNf03' +
'PW6P1IxhokmUzuVUBVsuwNlmmZbZjc8YT6dRmUeAnVH49auXB0kmICYxnKsgS8GaKISXn8PB+hXYJXSHn2P0YlkxhFRVqpV/ubOm' +
'9uxTTxtBWO289XYeuN7WEycHQ2eut/vQybquCgpt3HiW2UnK0RQlFExZndh3ozY1mCbl42WO1gbFqeGkb3j4FuiLqYI4m76/xcGo' +
'4+63xq19p9Vp7TvF52BCp4IL9GyjBjLV+gqVkU6FDybZWq6b0lQCd0C2VMy5Pck2gomQMQY7ZQ8f+/RbvZGpER4+9qWBhhyK6xdZ' +
'XlZGINybSGNBOSdn8oZaetvm6pdLCUR8tPloc/qrCjG3T5vTXzKMxX8fPsauRPiMhgIjwkTYehWyc0d4kUedgL1ZHoXK2xpC/Vnl' +
'mIpjxWMBKaamWY4sXzbGKww1PecsjHLIOLuATB58oQywYP5wriPQEvE85xdwp2as/08/ads3MLfNCjSyzArSHUU8YR0zJFECQK2C' +
'udXGhu4vBVqQoGdibUrsfv2DMau2SxJWmCYj6Z2enrZisRIxRIhzWs9XrLUvfCyBZEHPMXqcI94kvbcAjH6ZPcsgdoi0X2ktyvbD' +
'Vy0jLFMWIy5biTwUMp4yJpe7+p2invgsyzlzbGMhc+pR8YJqQpYl+dGHD7DDhsXPGzkC4YMFwYcPrZYLaUASh8Z4LvJHvBCOimQh' +
'wa11N4xWCnGh1egkBEYxz85b+845GECf+xTNHHqhRFbQwenp6ebb+6zFEtEat1rufusOC3nJ29Da6Z3WfqRL8PM7rX2wLaLGsHae' +
'xeL0Dl25d1jJwfparE/vdCQaxXvy9M4vRQ4mWNMoZv3HsKB2Q45arPst5pgL7KphWdeHOftFVty519p3otPT08791j//9v/6H1tj' +
'eOjiw/9EDz18+J9bYwfiguy3/uknaPXuQRittracROGde1YJDJY608O17pBJSGMPs/IOw+v09I45G7iqf/u38iJhNDVrPXcPCG/c' +
'1r6CZkIeu+B5vwVYHOzgUg66Wp5yvEqfr9Awvjok+y0s/xKubv1mMeeFkG9a+47wE7AmFcWHD7CCysCwte/Yr+5177cKuW3yW3lJ' +
'CB8yXgAag1fEcRQ05d0TX/EYJr7isVoi63UwF6vtt7bR/Ik0glWc3UPj7oBneXPIW/e2kcCG7hsGt41JqDVsEENLs9M7SsYxImOX' +
'O/eei3QO2dCUYWaa6btVWthAuG/usz/LZkugoArxHWDfRR4lIsqz28YkaIByCq6ay0eObKBHFqWzJZi4ACpfZkuWQjJCBTA4KvSn' +
'+M4eWPpPP7GuParqor28dYMx3uyirS7Z2l364cPmTcouFf3Q8Yaun/CFY6T8i6rW1EUqbTLpy++yKHVaRgSxMonlLfxRrW62Bmth' +
'wBO7x4YKprCTfdwxssG6d1fqA+4B2oSvOIaNjUXJmVNmC9ba1w6fw45nwul+y717oD6vzpMxgyEEJr9+CvtDexJsHwhoNUJ9lOoH' +
'AiYDxGWVGSTj4QbRRpqXGt1GhbRcUwGG6y3T7vl+HCVReTrstDz2PuDBXIxbadZGn4HWJcU398u5SKt55cas/O8KoMZhTk1V4Y7T' +
'/jgVXAL1Aq/gCoW/qhzpuDeGm05V7QFQS35U4F8sNS98V+267Md4BTbERs6j+pf+NMuf8GBejTl1328hJ9ItVATG71qKEyOU1GXD' +
'FCS9Ngnpljubg18KOmzLrluu9dKcpW744WP/XAhwabQWEMpO4CXkM/62oYIqN9dWD+h1fvGKp+9e5hiic2NI5mszvClzCLhcCXm2' +
'BTBrSRq2yBKeMI35yiyk+xIxHZtxIAm7nY7f6XSYwZmCgWF11BhzNGMBdCnhl/uyj9bYeolYq3W/Rdd0a9xKr34PZKxrNEe3aIl5' +
't9NlokR1yHKvBJhZacpKhxywmSVVOglhdR7EIi8fzUXwzqkA3VP7pdy05CkhD5J6IrqbrGlKmejTQsyWEcS3RzkJWEFqRwiioeFq' +
'KTF8agiJdlcZ++7qd/B/Sw0FEIrNrHKYA4cExZKX4UnDhVqnzqsGoOGvljyne5gveC7APo5L01AwGi0i9Ec8kLABq6/FpGwVLX1o' +
'40HG+CSPciZDYArGM7bK4pIyBaG1Hfg6MKNFtoiyPAMjvCIUt4jZwrxfFFYLGC6cHYXjKqNVhllUr35KIRIlRH91zNZWcD9AM1c/' +
'Ml4uORipgtNVJtvLPdkBy2RAbNk8blAuFqIUrs/OcCjgPgkjq9oHeWfOJ1c/puBgUQTILUI65IwXpW/JAgi8zoRIn2U8JFgp8wum' +
'kfCfnb147i94DuFKgF49K7OczwS4MzwtRQJXQRu2sF0IkbZXXYpl2ALfgpZ0NEN4ZI5wq1YpRdSleelUIzkDZ8iVMRSr42Jbxx6N' +
'lbjTaHrhrECCcWl239AhnixEiACUEDUjER4uJVQCOBDpS/kks2SBuyt0D73jvoCs05ZXzHg9fJpsnsggGUmszZxEWCX70rkQTTFX' +
'OwSm5Ahyi7FsJcWg5nhOoNiSnyKxLNPFwifbqE5Zb5KtFZ+ILYYRj7OZzR8+IJAM60f4jiGtm/fu/fE//Mf/+p//BpAt+rjIZUDm' +
'CegThQ6AhNUt3b57MO8ZzVgDhGBxd+7VmDiQs97759/+zb+VnBq+vvckFgz4f8BhdycGbSX5sc092caW4VAJrdw9mNzz2CoLrv5x' +
'a8P2tu5qFFpDdDrlcclrrc344tpv4UqBA57w3Ge/pFFxQgiw5ib8VqzaP/2E30GFhX4JxR6aw3f/6SfwR5N3KjiMwbjsaxQ699lD' +
'uA0Aw+LBWbJplN1XW2Dxh627JHCoA1oJIgiwf1ACiXt//F//H6nbe/DVi1cP7h7Qi+taKt5Fi3pT2AB7fvU/vNCtGLyPPltgMm2J' +
'XLOVOlvfL0V+cSZiEZRZ7rT8atgt92aiZBxztvLRtVZTOFKkQ+ZdX4MBNkZ8A1OLlgxTDtK6MFP3IkoFRYKCcxDXF6bcChWzkjRX' +
'hkZVGHG89fPSpWo+jtExBJjbpwlretN5WnOUBEATriUqRpMwSL8oHgOwAjtVLmqbYi+4WbS0TbFo8FEV7wZzQN+2CXqTAbituFcl' +
'JLARN0lyYSmvYXJZA5dboXVuFphKA8rZ20bnYBDu1hP8Uf+Wi7veReW5h1UgTmi6sSY274DUNi6PVexi5lgYR3TCJuDUe6J5fyi/' +
'C5NQ6RvBiR/OeMiJq6WY1wZhlBOjy3MVFJDk9RDNQg40XL+tblToNQSDra5eciGgtE6JqNcpOti/R0AZ4780ZQ9nNm6YX9XZ2LzI' +
'YUNAHG1sDeWrRcERjuLDBxwNMUG3TzH6ta+6xDe45OoNXWJSymSTL2l2LtMNkCiIiEDMyzTGs5yLWQSkHnnVSvJOHulNkYxevXs0' +
'DPWseqcUQHCZWeuOsZxw7FTUkdzvtsEqWtSgRMc7SNAqdCVzbsvTGoF5xoOgjFYC2ENdjt7mMBTrGdlBILhbza/QLd51N3mhayi2' +
'aoFowjKOF3M2R1kx9xgimkflU7QwOWVAaYLp7orHDdzU1mnD8QpiwXP9sW7UCnBlfn7d6rifNvcq1pXHBp3G9G8GbN1thq0mYLlV' +
'4/LlsJHBqPP4cghmFacFpJqkVoh/aSZHGhhETZcA/wPCzWmUwyJI6uM23XvG/HBSdObVwZV6vZ3zA15BjhnCLdj3l8ZXVRG5lcNg' +
'TeMjbXmmjI+qCspkQsnSTIuJ2U1I/5mm/GUDsnCrRFlaC/zzb//dX9uq48cPZAwF1qgbuXNvC0lniatRonCHRSF8aIoH79yT5hMy' +
'/IHcT3A6AzubZJmG2R9/8/dNjZuNwfVzx6Tf9FLauvWZZ7yZRnlRIlGnLxTkJl+jR9GpUbNOAikjdVZZpRtiYd2Ga7RXF6cgkNNC' +
'P3vx6MEzHLUpXAUaiUiVRZ6VGRwmJTL0Ax7HjoYBa3QP4thpSYkUUnoGITYpiU2d3NTU4ZYU/GkVO3w5s6xnUJlI7yV7TwIyQgP2' +
'hKTsx6XjUPIJnBJ5GEo+QZZdnQX51lXVdgy46mTTPFAKeESh9Ly2DAnCTh90e3VR0i8E0MmCl8DfgLAnABFMr1MgUxeFAJ+FKDAm' +
'SIimFSemHAwt46EdVDOHYsmKKOUxA/dj6atcsGEHAluEYpXFK3QzzkrM5AbtxJmWzUAzaeWEbHDUThVcREitQpgRd0RRLtCcQop1' +
'H90smoJRfSOqgq+OvLaYjvCxPYmz4N2J8jqVrhdJFIaxsFzvRoY1NFgKH28GEDiGMjzmrXqEgMHIgyAB3QFFCNgSvcGsNRy6ykf+' +
'MJxOj7lsuRYt4dqwDL0tHpRs31yVsUgW5YVtTV6rEmal5fW/WDevGtjBbjeDNfbIPTHZKEOAX4mjbpPUwY+KL6MUQkuleErhRu9u' +
'pOVZS9T027/F+xYuWietguJqcSlNB4PjbpwwQoSfjLnUWlmIC82Rahi0XJeKlSRAPxMFBDp6Gqo087dQQgj4znpX0O8mYaV8ZeiM' +
'jU8rmsBsrVW0Yake81L4mA/HLzPJjPUxzm8L31upn6wqkovsGendayMsGkbomcNQNIklTW0c5o2GMbANtSahRod0JZjKPLlZHnsP' +
'xjzzLBy3Xr44ew1paGoqPYr+A9As8mL8viV3sv36YgHGKhCNKyK7ugNQ7bUuPWW9wxciBpSN1odjkIuLGE14pAqH1+x7DLpQMiEg' +
'xBnXRcDA6I7NZVJc4xbZArt02Z+ul7Q0Lrcxb8Tt0M/emWeRoMzUx9WVcfBxTTG5VSuJjLLAo23pI69XRsJXn6CClIa9c/D2B9ir' +
'rTu06iK5XXth6z6N5jb0qtDEicVrqd6++MK0QqjkOE3qs8vdmjHCLRb0n9wy+T7jFeZ0RSYK9a4Kv9VpFpdtfeW00I83iqPygiaz' +
'QYoRxOh7AU1jXFYb4OUmDQThxYhy0MHFOAYX24grZlNBD7/5CtLg5NEMTh+F04IQngXGPflPFLqR9JiOkiwe8BmPUiA0UTSEkSbi' +
'CC2DkHbaTsVhC6+WqcsePH/95AzUaaVQ8aG8Sq9GajRQ606XKcmZXrx6+tVTCPIGdBTczQuRA1EWrVXUljwL+Qp0g7cwxesSXqBA' +
'FZYlEPEStJkgac9UWDXDsAdbgMR4knQUDJvR5F4uvhNRCe1ncq0hNlobG3IhSVgRxVf/mAZR5rMHqCJVvVz9eAtjmWGzKcaPo2XB' +
'1GJgvYUZyTFQDqA1tfkZc2BGjKeYUBKHE8QR7EQwR/vtVAWncZnQIW/SanWcUgSQpuygzLMANbXQnYtK0Jdy4iINRJ5j+hTB/uKb' +
'B8/+4psnr9h3mB4FQ9aNWQKyI8yfl1PYOZBIQBsYoe7Vk7Nvvn5hrmU0g3TFCvoEKllhhFMRzCFUPltc/W4WpUg8O4VIw4eCB1kK' +
'I1/wmZiDIanPXuDnWr06FSIEahGzt8D6I/X78LGfL1MpbTqlhOwnUIpL/zLPEsixqkgFwyz5+6UoytdQSVq4qG905aqoasaycFmm' +
'BwjOcC9ecy3+HDcKGXugxYUvoc4YsyzTBtvq1cl21FdTxZoR42oztyT5cOueIVvvlIDjFdKyBUGFKMEE+JWuvGH4sa0itqoIPojz' +
'+Osnr17BtXaLsZY+cu1QtJUx4xio2X/31zU5EcmpNw56ZROnDBcC8DcChInUS0sSIu1gmZfZ1rZRWYcuI5JuCQXr77NYlDkvqCGN' +
'iNtRsoj5sojASGT7YDWiCSBeiRUm0pEtoJ2JK8eJ1iftUCQ8Km7eLMxf2pfSp8iNysRIepmoC1J3flIX0gCj6qJQvQqU9AEiok7A' +
'vDTgtN7b91JtH9aqmuWUTilnTnL1+xTCg4WCHTEwX0nDrJBLhbNrRymqKcqP2wYydLFXh0TgMB1pHJOL+OoPM7h/RSynlUI3bZhm' +
'O0pXHGDkI5eQrIoO8IYgDUzG0JxO9pAsI9gdRIbbm6ZahDILXBgYiSeNd5TRDg15mYg8K24w3goyo3R19TuoLGF+mUahbuDa3VRf' +
'8xbEtUVlSbbiMmr4PyZRJiW9MSgh8iVwOaFgpkFupaRewU0WZrkyq8mk9Y9e24UICfbiaCIAZnhRMwzzpXlRkmFguK+/efr6wZnq' +
'qsBMPMDsYf84UDAio+4PyJwLBPAIHCAUgjaAcYb8s+D6KphIFss8x+DKcvx61HQqTEWbIkGQ/4EJYFJbQGro1YEjyJkzXeaZQcHx' +
'plCophpWJAJkBa+WqYMrSgyR1MMybXNTeYOQO8RNzICSi3a+TAspInzz1tRA34Z2/CJLRHUHJdUllPi0vZi7GH7BjVQxOPixTJ2J' +
'r8dMDr4sxgZfbuoENUOnc3husyJS494wIKIxS8+mTsd1rXjoqE7Sq6a1cHmWTYsbrtgCjB7b9MnGsrGqLfoBCfBKkVcLuKgW8Laz' +
'kKabp6ekJP3iC7YgdSUGUZYcnqkxtnTCJnMnu5MLXile1fJe15hnb1KV+zvOyjGzKQWOxNtLCpkgE9+hNAvcghrrjCEGu73vN9ll' +
'a603tlpOWW+2tdfbbcgoZLBkOuEuuvCYtDXQ3BwWSzciHWL4DZYS1L815QJUGxTetNZUj86oVGFTET54DK1RVRk+0Hqjj4gqxweP' +
'oXeIKsMHjyn3DlWsnvUeGgOlloGKhxeagosfAV3/xRe1Ej8KPcpQbNfGlMd2dSwCbRbKLmwsZfZvrQYQrq7SA0nike4bHWu7uqiA' +
'yrGvoT/+5u8rpwHQ0L6WtLQmq+8zSQBDmHuQ4DvqFdHUY+bUeYQPHza+wWFiR7qTGnVPTb6vcKWk79+bM1Ok8JtmIvitdtZUSt8G' +
'c3xgVRRGvYkg7xNEedvkcBoHUMBt+uP9iTD+LwvnJqzTS3oygFqOkh6VxMmVIqePYPd2iBCZyfhl70yhH9uOUZTEzqh7w1MVmhbl' +
'0jC9fr6qY4UnrXa8SKd8m71GZRcPlskSpBBj1to3GtWmksC6ljw+g62+xjFOchXOZ639UJsp7LfIN1G2s99yW9bo6+pJuUtkH/C+' +
'eZr6sMl1xzwQaEjTTNDadvO4KNJS3hyLNsZwt5ro02475MdC1mSYwq0Q5esoEdmytFj4puvH+hjticH6ozfU5h/aHmZzXxs4aGCP' +
'18rQS87MQKzV/C4r5S+Q8kXKF8U8K02+CQyd0pBL6ZYUbIGUn8egJYJWRelaFGu+TM9kS1JSI88QrRh4qOm7ZcYTAaaUnkxtYRnT' +
'0JmW2EW90IZgGsfIN/hEb+jOy5JJpt9ORFE+ghL5LUbb1G/zZfoICozP14ux6UNfVfzVgjbKYyLmi0JUF6V8NhqRmE6+xydMZq3x' +
'ndJpwBO9kYqRohDV8OjxsZiCdpjah32zhDzFPDt/tUzPyCfNgb2sbFOUoWmGek0yiyARkMvKugmEFA8+fsBePnj1+unjB63K7K80' +
'c7gAsbCS+Q9S6gFTJKCFp8vSWsOrE6IVCoGq7bbK0gBDpX3dhkdc8zPy5ZGf4cONPkNwaHmstUYTa/gYi2qVImQqWvtGpSjd3QNm' +
'MkpKwwNfbts0QQywIUe7X68wtlWqDREcUGOJsWP0cGEvAaphuH/83/8e4nRUo17vMEK/VXk7/fFv/m/UKE+TEiFGgTDZzqMP89Vf' +
'//LJM6YbJhhWb798cPakekdQTO1TcwS4qKPG7v63/1jVlu+gqYcvzs6g3ProHim3n5yhPlua8z9+8urVi9cPHr/YVl3Xxn+rzVX6' +
'DwU4SaZCI0BEMWBcWn/8t/8FR8JefXP2C/b4CXv+4pcvsDl488sXz14/eMWuftM06cqTdRnKozZfhuqQzZehC2/IvQNULKBmclqk' +
'KqooWsjHIuTn+Fs1gA8uvb+uEQAL2QYgV7LGpGbgt4sVjEak/bfVjm3RKE065SUhtQ+GQAQtUE1yYqwtZaXVFdtXloCrCIU9EKv4' +
'pUjB5OQJXIEuE+i+RYIQw0ULLq0k89nTEAR6gEiELR6ZRmlUzF8t0y8zlEijtfU8O5d40ODpTMWD4t6U+gHJsga1hER7KboGWfea' +
'/Aa8KM/oNdQ6aZSs02ogEVeNcpt0vbFyZTlvza0J55/IHI6NfYLwEILSo7BaegfjDh2glPYAzgKEmycxFpNqM7l3SDGBHQ0HtzpH' +
'idFRrp6GmetVba4iEnxTKzJXG0jCyJwwydDdDkWmoMcCGZOlkCMDAblHRBWblg+QU/HVMn0NWctxdXCXQRipQBJ0wRG4PqJXPZ+g' +
'GbRjKdVAMcYpBxITZeBTbihGOi+G7wwKWVM+QZaIq39ApVgKAkWZ5BD5ygqCDFYZD9Htymi68RUdU2ICGyAawdFtgFPFMdjqMXlU' +
'pYZyjGpWpb7NCq3NLDDtWpRS6u5Kfbx38CeoyzfMFYV2FUHTV+GXPJ+JkqKl0G8/Ck+0M4MKWCNdYoDaUYUaibsNMICSGGVArL5A' +
'lAnrTl/p+D22ZnQs8QzbV/t9grrgryHDgVyjmFYxFItMJiHBPCSiCDIwYogqbKUdQcEc5upHTNCXqtxhkFsTU2VCHlnTGH/7ttvC' +
'SomMDNyjqPktDAdiDaQGG9EFcBqWlfmtSw/BShl82kpCaQ2wgb10Or88mp1J16baN/bNIpvZMGttwNXNe10l2VNd7kgdiLRyk/E7' +
'bvGuybyWVexPjLmoNjZmYu9WdWrv1ziksVZfS1oSIQFNdPDz+ztQAhtXVxV9nctsijTuHUtigh1Z6GBv8u8mctp62+CBAmfsbKmd' +
'sceA9KciF8w0jCVvlEKY/uQ6mJMBvhX/Dzl+O/Z25zv2s05X7AZTjih0y6cmtG602rjXauWh3WvXXTF+1Cx8YspXF2ZvzcXkyaSO' +
'vilUaKi8bQXBU6xm4oHpfEVkKk/HJESw9NvSv6gookTdF0ryv3FbbHkBRC7ZjjSbVFmHBuzxtCjXkL0bHStZgkHWb7gKbqHkFI7U' +
'LPxddoQ+WJrHbLLLla6PW+wSt/g61huplAdSzKpmaSrGtIy14pW1+KMaoyVzqLg1LWyo+BVTtmqymSYLSK1JSWsl/vgUlQKd709Q' +
'K1TKGKlsvKlK5iZS1h3SVVNbwZqU3IbpljxAiMUqPWzKV9GMl1nuV+ZSdcm+PLypOGcP42zivKlJ4HFI7lsw4gU0N2abInxQuZ40' +
'qLvA2rBmbvjLp69fPX3+BALDPX7BXj559eXTZ5AATiVmdaJQRHy3A8brLCCnf2VxDuFbILQA1wJIPkGkL0MCg3UFm0Vo2gwUfv8x' +
'mpB9KyZfPUNdfHD1hzCaAcsnioSz8urHAONvgKId4oumAkb0gn0NDAjHFKYeiWlR0Q54RIbigCsnF8VBni0XtFc6FynbpyDCYF4A' +
'A1oWkAc1yFDfL/kYT1pveMgceEpwrWXhlO6U7Ap8tKMHIgbnhhsJP1iR/RBBEnUJHuDuljCcrKcTrPcew+AwjAlaXjIasGA4Ixwn' +
'rJrP/gKDIYIP4tJYZ8WIgLmB8v0kc0vkz2QWMVr+A2xthhYSYVaMK756FRXItPMwh68wYR+GBFA2VtpTBUIU3tBLRVZt8lCRYRNr' +
'WQ0vqzdjUhjvTkB55CrXDQxGt5F5UWdBHA7NhIkQl52++4z6e6+djafRWoQnmHZi3Dn5AfNnrcHf5fjkv33GDnPuHMJ3tCFbYgSL' +
'TAlhBOMlG3Y+Z/3R5x4tT8frHXmHHc8/HrlU1PcGXnfg+cdHQ5cdHn1eZXShfFeUe6Mp70aZLSi1BsNKZqqOa9J0gNvPGlYbupG+' +
'Q5OsturSNLrJFUfW2J3lSaaMxc2wEqNi4HoIsEo7EWTxMkmb0qVu5p/SuTqn9kjeRcE7iMdfA7Cai9JGHraNNGw6c6zMYxLyIPBk' +
'alDX7nIjz8CwwQmqMWPBCFMq9SnRnJXzo3NE4ynAHOl83GGYCaKzWLPPOnBetmQYMYcFKRyMQQ3sXLKY0cEa5WGVATWciMPptDak' +
'fq15zMOpzyMktgc8cFIBwWBQAYGR7wHTj3j9IabFMrMjDEdVogsYsZFTWPmzQdLITUe1pi36iDN5eKTOJKAs+T+4xFFpt+N1R94A' +
'DmbPZaPe57XTOvp/2XvX5TiS7Ezwfz2Fk6WqzCADgbzikiBZBoJgFVokgQbA6urlcNo8IzwzoxAZkRURmQCKxTXJdrfHdnZGrZnu' +
'3bXRaq1Vkpnaqs3a5kfbjGn0Y38Ib1IvMP0Iu+ccdw/3iMgEeClJszaaaRYywt3Dr8ePH//Od9QiUkMF4d4YNI886Fou/D9vo+9U' +
'g5GaHTqOXPlXJyj6lQ+zJJrnQou62sinH+l1Rb6D1VCUUn6PUz60Pwuk2DWfQwfDfuujHRlyBPwI85TH2ShJpwP8CwK7ftFc61dD' +
'02Eo35JjXjnwbSUaXylYM9+qhIXuue2W2+m53mbHWRVsut11N3t1wabJHdKMuUxBrGlTWxNwyMlqxBvGMTEXEwqR+pleK09rg14v' +
'b4Cag50tp9IJ0AUtNR1Vh4mtUWs0stZ3qcs3oMut9dy3A4Z1y3stNpoNX91UDPpRklliEPu2vpPMGD4Md/lVDppSPZFuzsMAwGmH' +
'NyDsUim16z4U1NjRJdisXfIexchmhzUAhq6G2yB2LriZWZIOabuIAMxtwJHFrooVxcB0vNf76O1av/xic7v9AG4Nq+cAyS/w/V+u' +
'8O7X+5Vy7i+9Qwrl1dlR8N9+cM/n8YJnxotxBFnpsZG7kq4T3FZEBtTntdnsj4KUuv3g+5//iu0eH++enO6zo+Nd9unB8e4xXlDC' +
'X+zk8H84ePbZYR1jck0j8uz2NbRZKkTXbSMjzvIKi9bP/1xdM+7q8ShxaTU0mcJyKiw1S6yZjiaGZCbiARoMgXBhNGi57JKfD9a8' +
'ft9lszD3JwOv7TIwILRcFqR8PIb1RTmACIFn+RfwCv74qfrjUcrH+3Ggfp7CH+NoAMdnF84PY/lnlPjqIU9BQuLfeMrFv+HMbwKf' +
'odpPkuRMHoR1aJIJXLWb8C6DTFWTdPH04aVEJxcGQMPWoFJYBTkA6KX7a5ls77Pd4xNioXVetBBPpKy1aFA6L+oiDRzVyuCL1bXR' +
'SeyyqvU5+cnh8aMlFVIwG+ZPBsyfAOhtwLJzF495PBmwW5Ves79WgpTQCPxE8FkSA0UHFDW5cNnEGIsEWFOa2Tnajc89lPKEiv6w' +
'2/d7oxEgFQGyY6eSIRoaoHmPRiONMIGOs5LCA8lfAZVsmDes1J3D5LxhcSrlcFhVpME1hF33WbtHNF3slUbHrLXZXRaydbapEdW5' +
'hFO/mAApk9feYHdYDv+DHmB38W9vq+/Cq5eauGfs5fOhaM7yzGVeq9eH5kcu25ImWPn6xSzPXrR7L10mS+90oFQqy4Vvv2i9fAkl' +
'tDvUgS7b0EX4l5GqVdfMBs/uMlzMxUOvBWXTv1TQpi4o8XPepEwbGzoT/NNW/7R62IIyQ0/R/1nORyM9AlblOlgR+GsTu6lT1LEr' +
'O1F2YOel/BT+0/hwQ/R4G+bOtq5rNoPDiaxtt6fyb1N++Kdv/oO9Ds+361pbyt/BL2/qf3rUVSsaPRM8xbvJ4lkO0TMgnkxdV3RV' +
'T2xVeqKvu6LoCXhI/zY+7PEu72wZfVFXFcf4XH2hanJ05Js2Do/6IDa7tSX7bdvk4Hqx5rV7LoDmvHbvZdUlPdFQyFIV2F2WqGps' +
'luvR6xiv2zj/VV06W1iZDVmZTcPRwR5EXXhHzdtW8U/3ujHkF2LJtNWz9s0mbWWgxh4g9iYiVX0CLaMS+uVpsNkpzWgovAtl94sF' +
'uKwDsHM37Tl8bfsz/zKfiOtW7tbSlWvU05qvHd7hXW50A26Uszqh/CUJ5S9RKMMfhVDm7D77kq3DY3XJNSvkMdRD8WZkYdzk7A7r' +
'eB0HRPJmv6ihSuMnmZWms8XWGDzAlQKtKAvwbFb0vRLftd044dMp3o+umkkby+WfMZP66t/auTRMLtS462m03VHSDycUiDX8Byvt' +
'9WsnjZ25i5vDtv7nWtF3Fs/9s0hkRosRYEilt3Tnt7DJxcxUXVlgWRiKlo4ULZ160WJXvmUJFRQU+An8WKkBCt5c34hwYTThxQvS' +
'a1y25vWLTXlLNwZFZf9lTRXPDOkHI3QGStldqtbZi/ZLOdgoQqmGGx29PCNIA3PPFqBQhsy9pjY31BVU4dBcVXhrS71esgy3nILg' +
'fUl3DJPI3LdIRSnN1LbX1vWg7ml1bGnWK6Z3p3gl31h+BEql2lLroyOTYSv6VaWpRui1VcfAP/J/NMns2fsKLvBENgOgmWB8hLjv' +
'6Oqvp3DZjVSo4ZS78paEAa/DMFGYBHPRFU3CAWx3pYbUJp0Dex1rveb1OjWLtpx/Qy32tpy9Wj+rK8DqbhryrlrwJO+3YdD9bd7p' +
'bDZKZRgSqb2hu5xaUTecuIHiK3N7q0yoYljssdxQtTN2Y1OLrJ4x4No+atKRxXmlEIxgI+RsnF59C360A/QciBK4wEQWgKa8IOwG' +
'3peZY17JWjRDBkIASCE/l5keGacv6zlCgyO1GCxi/eXJVd0r5PVFJKRPRVKABT4ViTry8HSaAHTEn3j0J56L2sMO73caLr3uGO87' +
'lKAVtDe6XX2J7EdJPqFU9CeV0mr73QAwz2dhTG/xL3wptoa9LV+XwH1ffsWHyxH5lZbo4xku83k6kiXgn998Azk0dBnhSnCT/alI' +
'CFMxEwFNvJa7BnOr9dJ9gRxx8FcbnnjbXZea5HY2ynlkQvgL80JiEMjYOjM9bj6UyvW2tl2v1e24YF+UIDYrVRtE1Vrbg7+6kBRT' +
'FluS1kwyeV7MgOF5C/5bqCYZ6CYZHBa32B3SL44OQLlAvZbWBnwTV4dWPzIOmgd8lkEtTO3FeIV1K59FuO9L9QTtOeWeJqIlz+cz' +
'YhhDmQEtbPXdNRAR3pbb9jZckBs4eC4QXBfJ2u6a19l2vY2e2/Z6fRfy4bhgutfFF87DeJw57MVa223XbIVZESKxjie7b3BjMzYs' +
'dGPIh0pZD7pmq8PWWAi/QaSteZ2OsXmotM02nC9kunbHcVnH079BKK553S1dDkqytn6PZ2qcJoULF/uIddgncpoPqMc12zogQEQa' +
'c8AADJOcSyL3G/TDkKazaiFqQqA3w/5etNuF4xBuAS/1jtZ2aU27rK0AcKXCMFtfZSset7VShEpBW+tGcq2ZBcIUsDN2tQlgWx2n' +
'uxtF3pbdLXmSZhaOASEHAC4CkIMEgWBnDdUBvgWD3JNaHza7t0VHHZpzDL7eppgaQyUNGAoM6jb8BYlaeESCLu2arduQWeWSJ8UF' +
'Ptbd6kvNCxY90/JhSCsVk/ah6d22Hoae1CrUhNDNWPNwtm6qk/GWNj5sGXXpqN1S53uzbHLhZbPwTNxs5ZUmCXQwrKnSlOtvwYpp' +
'qU4sjv/YM1taeYYgnSm/+g2AR+CGHTimwGOSAD0c4SouExn4AiKDxTAFdKAccawJHDjacLwFaQ66TxvOHF5r66XrtTtwRarFjZyY' +
'KqOV9gVYqGjbAHXSa8Pjjto/dE7VyxsbgIBwoW9h7qv/we4H13+b5ofWrCquefCdLojLjeuqaKd9gcIW9VKvc30d16BtMDlBY/Ja' +
'W33jH7ue63dYJOKr3yTr6PQNRlfZw8Uc39qgGaVNWSTpzVkOi31N7T8gImn2begzSV/nAqyN/LLPh+DwUF3FHX1262zjokFL2hYp' +
'G3IZd+wmYy6cbJiFph2tyk2dr6UslEZPoRDrkEzqbNAy7mr1tEvqadtvQ9S6LWUqLWbDW2WXa2/KszNH75asDdNKCt+e6u+uFtYt' +
'M+sizMAarvN2MBvm6CtZC2o4Ljor50REU/CrfVXquw5uba2uOrh3NqW4MmWnLd4xH1j9UAuTnY7KfzHcpX3eT0WWW/XG6UK9tSHt' +
'UlBkkd2oepLGbyWqoG0d3LwtUdXDxxtb1ACSVjiCbdlx21pa6eon5zH1ndw+Op5SJrErQJ3sbOL/iiMT8KvauosvlRcftJcN+G+h' +
'A/qgA/qgA27YOqAmCqVva/XP507RyL5bKH/6RfmMXMm6AVnBTljJS3b+vhLicK0S9HtwVkPjqTm2EwGBEhDWD4FrHDof+xM+u/pu' +
'TqFJkUtxyNMhbuJTPtbnYd2hbW+756LdCn+0twBl8FJKsh70atf3gy2jV42x6G7oweh1cTD68P+lZt+pZui1pWRudd0OrD+aCV63' +
'64L4ooztDTujSr0hU7+ApF3YENdQM4KfXqvIXlQUtQFoUxdUE5z3oI/h/1p9V/euo6NzmhdlQ7oowwsVb3tLO2YCXDQrq+56riVy' +
'riVyriXGXEtgriVL5xoWXDpsJOpEgfaFnnXaSNAQSqZS13yssyiCC7nQNrV9I1F6MhwWB8X1nRQf8pj84hUbCwh/LgJAqcfBgDWA' +
'yivLedQAfyP5fqjfwhW2+QabpN/irwZ7/bLmdvIgDvNPn5imAzNGB5y5wXNA/pz2ns6jqu8nrWeEF6hQqQREALLrcWTwS5I1AB9R' +
'BqCGQqjrRd5snIvhOELOZR7NJnwAW68LgN2QRyHP8DewFcsrXf1/NUWJi5mAKDRxzqO1G5ZbjdxX1F1LgFvjJR2wyE5SMAA0uMKg' +
'sIXwu4wfJdkOKz98lqTVh3tJtKNBEPM4BPsNm/K8x+ZPPz/aYeVHReIFTy/BYIPlLKAcZj/C79mPoF5FAUkYsCkP0eMNCrjPqZRn' +
'SXp/yvNuc/70c+cO1ltngoJ6bLq4P3/6+R34uwmNBSXT2cHy708X3sXl10aOcfQzFZkNch1Vsr3WV9kj1aGzVPghUFmzqQjC+XTG' +
'RlHC8x+s9fA+vk88uhCgFbI7dqu7LDITCL/bBJUQ7CuAMDRTY11ZEI5G9yEsYpDkzdiNHLcFzS0VujAKXYMqQj/Ci4nxIrq7qJaf' +
'zYR/f5acN4tvTOgbbnfDazl3vF6/kikNp5in7bXWinwLma/jbTh3vG6/XEk/ie5DJ99per3OXW+zcwca59yFKtzBrgATDJzSvS3n' +
'bhpOjYfQP4AHtCbE45SP9wD3cB8nA9iAzblgMHQAMRNa3V2Wpb5kzsjAbDeOJPjspEikrKyRRzlPknnqi2Y2odw7mCmZzsJI5com' +
'tqPXOAKhQi+PwNlO5JgKpJq3d/j06ODJ/s9OTndPn58AK0U2Ub6I2ta0AJEoKz6OvM/3j0/3v/jZyWe7j/aPXZIZEBDATvX4ePfT' +
'p/vPTnU6XAoFef8CeVZujbJ6SQSIIbNLjtJknHIZPW4ceTzPuT+RTYbEUBHqjppXI/kqCiFgMZUEb4rqUC/Jd0U3UfZx5D05ePbH' +
'qpeqNaZtyENRO44UnM+TjYD/GKmixEcc1gzO0/RdgvwBVQfxA8JXGyBQYPOJk3R1umdJ2nAU3020Ou1eghvadDFT6Z6TQC4lBLmm' +
'Cp0urk3bcBQFHDUcoF0Ya6li2LejoUNCZS3Ue/p8JEOEk6VzZM6Dh/PRSKQFI9Q48oZhHMjH48gDTN9Pf/bw+ePHMOmGIyslpnrE' +
'c15NCRrZY5Ao3U4RTRy3fg+G/WDvZ4+Od3+i2drYcKTuijXiijQVaJIHf8JlxzzO5ZOxSID6SjkBrrOu0rBwHkCjzXRq3K3ncZKi' +
'y1JUeg6XKtT/Fh10lTMBh+NRys8/fYLxsnTYqkgPljeO3GWKkFqcwSzVUXLDGOJSSN0qEIvQF0fhhYiOYYYgm1FB1meG1lUnGIQj' +
'N6X240cAqv8J4HzZHfhMQa4zuWHmzxCTbObGMw8lQQQx+jOfQ9XkU4Ix4+MJBoEzE99n5zulhPfZhMZ+HHmLUJzPIMRkC60gAI5T' +
'IgpjyeGeIHH7LetNE8Xvk8NjOQV/9vDglH0Drx/tH51+ZjxV2UTMh5Fo6hSn+yf63TzTItIQPrr3UhHMfbyeuXVLXYRNQUl8KoKQ' +
'G7dgxcNmozlLxUik2ZrMvQaUHeAtSr+dhkPJRaa/A52jvvUJIHpgM0nOEcLRaqlUw2RopWuxQXEEyfEAsolHk1bP2A++LG7Opr0j' +
'kWazJh6EofQJ3f32WromMDBmhqdz7RQ97Z2CzwGOylrf60kxV5/0OMm/0F0K4FjHZebLn6qXl/zcKabrkGei/HmokpFZVWIN71ta' +
'lNcUoFW7iSEudUQ08ysHgD0L88umARLT8kjd8geXDaeaVdUGBqcggyiCDdql0GnMMblbr+1sVXK5/4p54G2wASEqUf8suIwX5cKH' +
'6J6J3y00JHm0eMrzNLzojRbNYsP1pgsJOoG976ZZZjqP9XGYi1iMArC8MHLNgKUbe2uWZC9d81UMxjl8FSep/QoxA/jKT6KXL9XZ' +
'u2YChKlBOnjN7gepX7RfGvyBWop8LtJcXJCOQPsdJm6VEi+MZEfk2qISuqyLu+PjJ4e7p7qjWsXcYQVgL/KClJ/jdzKo5unxwe6z' +
'T5/sn2AG2e55nBtUhDWbVueRecRfcmDvBP+t7lM32XZUu+ttDx3NNnbLNx3hfdpxjoWfo9A7dye6vnTj3/QnGPXVhwhUqcBdC3dI' +
'hQRwNFQb3HUaVGqWp8mZOAHXX3YfkQDM98gHfBeMFOw+87bgGXgL/US2q0ttphKQ1eWI5xMgVfU96U3XPF8HGModNC+f38G7x8kd' +
'dV/YctmG19nGDFQDEnflT7fp4SiMIlXFBro9baDv15brbTuNG1Vja4uqgT8QmVSqBnzDvIavwv9h/v+Ep8hHVRdntZqs6eNH+1SD' +
'nlvMYxi+9TZiwidKicxQoZEcAQ1wO4PgiyIeIM0leF2hmRwJJLTFDoxtcMu5ia2hC1K5jiEMRt6oW4l74LVCDB1SgIFDiUmXZvtE' +
'1bPUQT/J7CkfOTCbfRHtxuEUTxaP4QBmJjD2xpSP0ExardrhTMSGn0hBHFHm24iS5ExrvIZ3iUt+JfDaI1GjfmXn+qjoW8HHZaUU' +
'gwf+d6fUMwXZhNIUwNkAHNSZqVnAcmnrRwuMRdvSvw0nG2q+uX6XrtvKqi08zWBNgL/ZUZrMRJpfNhvSKa9R3HQXclUyhpboPAsG' +
'Yjt1Nh9W0voTLwb/uLvo2aHoIJFD8ZzeSIpH8nXBbienFUzcLNEVyIgwXAeEARifIkNIHUkBWaoWuGo1nJLnHHprgWuVojY2SKyJ' +
'5nU5jyZT7Mb31ocPTKKIWEW4uDdMC6+wZ0gvgY02mK8LKk3QGouXkkuz6KkPDP5lg1X7BpWUUVzMcmQJUoWnLRAGp/a5ZNbU7BcU' +
'X1KxmDuF11v64AgIgRZ8wGSnisyHfWWGjwW6SFLwAagYdJuukDEtdtOpXUJ2DoadVGWXU8YoQw93jfip47csFgIyMZwmM7WsqpRS' +
'fB6EyTKyRnxZxL1HyaJlIV0WGNLGvqsoQQXNzHjCtM/fRovyZDyOiha57FZyVprsoA2sylHJAI6RlVWbnBEt6k28JYkntXAo7Txi' +
'z/Yhy+7R7vH+k88OG+9J9Jsy8dQctlvItF6rM9o8+wV3KH5OGUN0ZFEtvoviiq/bhP2oaeaFAYUq9UmxX+OlLHyCrVlpHHksBgI3' +
'uISUV4920+LkfKdSMeWUWbACwlv8IB9mzWIHgYULkXJ6RjNg+7l739hmrC3nzn3mbfeKCPT6BFipv9qMHrAORtixiw/wHNfvm5FX' +
'aDFUrFDqY3aE1MKiStbo8u6vqrdkgdgax/JlUScaimFYNYVKs1Kyb5bmMU6v0h3xjTK8Ntx2UeV6mMfWQQe9h1VEbjudU8p344Di' +
'by/5LN2QIl1qAXszflD8uCYGhS9qF+ZS6XhCfHty0jNxGSTncZWe1BBMqLjBgUh4Z0IyCO5nAK5Ffz/7acNx6tr/opiYbjH3atAw' +
'YVAcaBclCvVb/sI6ydX1puScqG+UnnRKZuigsCU9syx8vkCeVjqsfmFJ3J8ab35aCCcf2QuklWAPaWeFI9d83bum8GTNIUqysRGm' +
'qUTNMya8WYpUGo/EiM+jvGkgT1f1Bazpur6oF6JmdF+U5hdm222p94XLgkuzA+zXP323fizJ0AtCKpcPBcVzM5M6Q2jrwxqCSott' +
'CHDCVtq70JQ76GapbFmrOvyF6t35rOGqv2n3Ln5Hgi9E3SwXCzkGdeMmFi6rRtUwFqSx49VMaKkx1Z6UIMIb3DvHvgw6taODC2tr' +
'k4NR7ChcLhDMYcDqwGQtHXJ2enjE+kzIKG9Bwn50+OnusUNkdwVT3Q9FnJwm58uYk3EryHL2SeVR0+Bda5gss7gQ0uR8CZ1lClSa' +
'FhUJXIetwdvCvKbOvM0iqrPkJKhEPLsoIhpcFMHN8NzIXksKAzoDAGkjBK4NoFMUxYE88iypFVKxOM5L1S555K/YBGigDf8dmxLD' +
'yIBITmDLNMS6i4aAgWE0cMkZaWBecyJ9RYl0MRA5jyYCIwQmX/IBxB+9+o7Np0CWnszzNKHAh/SnTba4B1SPKcYflkB6m1tRat4u' +
'GwMaWwBmT0wlzSAP0L8Iog/LMgirrWYs/k0F7LoYNMZgS8SA7hhy+FkyBSpEOtWtc+r7hIkLP4LgqAnQe4ir3wBeEJAIKU/XxVfz' +
'cAafRDpDoLueATl2LiLuyjjDV39V5XZsYpBkRRTffcQExXKecYp0nLDd1E/YfgYFpY6mJ4QODqMbEhTqxBWKwg+HAb28ATXg1n+n' +
'Bnyf1IDU76vJASnNPyU9ILFgjfg0jC4HYTwRaZiX6/fDkgZuBqPt0cgpf/SfIW0gVewHJA6UH3hr6sBNpA7sVagDe1vvgzpQDtR/' +
'W9SB1KV0sfSOtIHlQgOR+f9/Y73rbq2gvSuaXc97t2Qlz9LQt1by9sqV3N6cXZhMh31eLpC2n+xVfV+/lYxc8gnmDcPxMI/d6gvF' +
'fvbKmDo32hGohAoToOb86xHnn9kjW9VRmIUX5S5dVQL8NCYNDDpPi3Xb7vYDMVbMhfDfYbe3qWdSp9fmrZaanK3yxO3WjGeJELm8' +
'HstkiFtm/duK9bCu4wZBmMFtf/BKsyJv9ndIOQf+zssM7guaXtdRdQjo2LeaRFGrUMAwTmaqR/gIlWmYKpLWLefDQQOIxhqaaq5g' +
'nwNVmTLfjIDRIF+kCjTk02XUi9fSLtalWUK5uJJu0dBM6gkXTdVgFSeisZtfn+wafkVjfywzLJpy3iBMvK4sEGbXfxEl2PXJpGwo' +
'+qvKmUji5HZNtjJpYokfkd2EgVGLhlJhDE8K92+bSmjtF272gWtIHivlNsyOuxnRI5I8mnfhtBghRKi8qEcn/FxM8ZKC3nrw22Vh' +
'hhEbjOc5H5JlE9ftTjlyZ3IeQ7RLme8Tdkv51eALeJi9gKK9MHjJBqXXGNiheC9jQohI+LlVaCmeBFQHq1+NG6FeufKCIYTwA7dk' +
'QR9/zOSnKLy6jNUDiU507N8y3SF1Axj+jTAkuneKKyH5oPZSqAabZK65/46kLSNprwM1vfMcLqASOCMssAQ+KeAS+NNXLxtSU2tc' +
'B6QCO6QvN69jVPU/VRoD4IgAxAO4I/n3Rsc9h38JvwuWQKzOSZ7Mmi23UaPJQnjkcsq2TKnwxQ2ninkaK4BSpdY3A3Bt9isIrjs3' +
'wW8RfIvQWwTegm/fHLmF1ki0eVYsuOsKTFxCd5lEogX5yP3WTniv09kBZ0ojKBfY+JsadRze6W56m3fj5PyO1+k7d7z+Xa/v3Dk3' +
'yOsuSxm2215XJ5xQwkrvdfoIqQjvdLadj9otZ729pVKW+o6nfjO7cLNLF3hN7jbDj7qOAz1t9loBNHu9rN+Qp4T8LMlj950hcISA' +
'QwCcxL+16uu0ZEKZc6fj9W46e2q+Kd1eKxMIo/2hFDDC+5UtpGDgRJNnzNkUEETSn/k66F2nFnpXbDqMvXoj1N1rle066F0p2vn6' +
'nRtYbFWjcMb65t5CVe+3kDjHdAWGOQ+UiHe8lnK79jHcWVP/0hz9MDZsjW327mS+yybFjyIjnijgrX5odDBuu0epACg89DL0os4K' +
'7U5S0TSuy61Ntv7C3Nyxy3hFNNzTa4VYNPZxG7N4E7xiUZ2lsBUjyU61CWXUIlw2yPrRXpbzoV1RueXBf3ZKGxwk3qk0SYENUfap' +
'ndHeECHQurFdSkXx/W2TdKy6Ob7QPB5VAEiqImF+ifPkE4IYAS7MeOWlYhZxXzTppUvwsqbWKBvAZU+gNfiDQLcDMwHke3j4bH/v' +
'UCf9/i8A9fR0l33/F79qVOpbj4jEOgE0rZy8DhKJiYdJPM/KqeGsZQMV5WCqPrg3JOr+3ZOTg893EQ2poHJYqgG30yA5CUWsJHok' +
'Ml/1CBYM7T49Pnj4/PSQ7X+x9+T5ycHnh9VvKEDe8g9ACiy98OMJfbEfldRifAp+iUMD5GIe+CRkL489ZdEwFy9G7ss9dZBQe4D8' +
'Vjm0/fd/+Uu2/+PnB0cQQVzeoOfxqlTYcjqvNUr0mVlOJ5trvvmjqz9lV/8rO9l/jpNr6Vfpi8fF7IaZ5OXJ89kMcBOZEo5WBfBA' +
'c00F/vDrP/tTdopgvE+Pr/709OCEPdtlR8dXv/zi4OkuO9o9Pj14tLu8Ymb+3ePdZ6cHK7tF8esnYZyxB3KiY9VW11PmG03zPcja' +
'NPMBjPXp4f6j3RMEHn5+uHf1r9np/lPsrHJGswLO0lY92j95+OTwx8/3d4/Z0eFxbUmlKvzDXzcqO/M7t+Xx7pPT3afXfJ6tsZu1' +
'6q1KM6pkzAJjtal9RR3XZuHFwzx+VF7J4YUZy94/gwTNW2qZGI4Rs/DiiPtnj5P0ALe4EsTsk1ICY38swRhkRdTEIm81/+xRAY6U' +
'KeSWJA070FONnVKKyqz/7X9gRwdfYF/OwovH05zKpj7cw3iuEqD9K2YYn1jT3nFBYh/tH58cPtv9dP8p5rhL3YMbfOdZZZmzwTIB' +
'4JQrncQIG7Ej0pa1nx1IjhGSD1N0jMcu2pE6yFF4cTJJZk0iCiNfYj3Jl3YfKryFsnYDyPUyuPV7UK1uqB2SxbmCqDSMdQWm0sRT' +
'/qNiKe2Rk2jKd0JSEoqyNCN+UBylqZW+GZKypvU0arv4lYcrdAT6tE7nmJluPHJvb2larli//WwoKTfo/FDs+dVBNe2QaLssqyiV' +
'/flezfZsRDbnACN7zKOcT99mT5kmIuCZcteZYwBVzsY8nvD0VoG3NjGYr81jI9VxzdQhMBzvVxAZ9curb1mOaL0pj/Or76Y7LLv6' +
'PfOBghIcgzCRiomqzsamtWCF8VrhZFEGrrBiG3uj1bnZ6MIM7jO68IbzS6f0u2mfkam3teDHDgxENowAmsiD5FbBN2bZPCoWc3lg' +
'XFEsDIh1kDJPDMr7BKnTKzb3Gxb+F78qCtdHhWJiVqO2f4p3ePUrQr1fIiLrikxFDIw5E9hq6gstUjRtdCBILXisrzXNo7qFITQu' +
'PhWKsEhp4AiN+oKU4Dk+NeQEbLo2bvDJ4Y92QfsABhE/oYi/ajkJMDMFV9+mYZKVIINHHIKggy0I4rUfhRdEcD+BSPcU2Jk1uQy1' +
'DBGW+VdzwruKSDiI+HsczS8SNkliMMgMGLC9posQQj37AOObg9kpCIOEHe0/e7T/7HQfgIwqGvSMjykYMn3KT+KRSMFFjw157ANK' +
'kFMk7TgBB/VYRGx9Fl6s8WAKzJ8CF7CI86u/STAWciabvI4i2ecC2d3BJhxGHrv9o6tv4ZNzEd6WSz/G8PRQ65znc5I8sSwtCoci' +
'BQtgoOM0axTh0cEXP/vjfQBlNzpBf9Tim+21zVGbr/WGQXdtuDXqro2Gm51t0W33NzbAm1LlOtrd++MTCG3yAYP772DQmLW3txuS' +
'u66BEqzhskJnHLS3t8EsCGEI+q1Wi6FNUGbtrc7aK7K2K3m3V+fdLvJ2K3nb29fWWefeamHuD17inD2S07MwRt5FS2WT4ocPEIFK' +
'McPJKOvitIzEgjMcFj+JyXqJJNKQdZhwiFD+7Orffr7/RMbCPiKY6Qz4/4+SQKQuy0WOBRz/EWtvu9vbTIDhH5hqMZp1wqYiTHSo' +
'7SbmYu2eMyDEqYuAUihAYkoZQGvzZJZoGOoUZ1Wsp6HeVUZQT5w82p4HJ5bkXKSHIxSHWpkATWIdv/0vsjvNfxHcddY9cSHIRqJv' +
'KdEOJF0jjWvXKRyFeJqJgzhvTl+0XyK5Kxuw7W3LmAgfh8F6nKRYieZMK2MzCK3T07RVbchpvNnUb3qlN/Ah+Wq7/KpTlFfJZn1r' +
'22hMa4cIw2fA7yimOA2GPOVkuC61pvbwp/p0Bm2Ey6FSn8spK9/YHQL/FpRflO6bb2RR91jRIvN4aWt4ZpC5TO6G9WH5qNQ11n65' +
'o033wKQqsqmcvqY+cgsLq1TAYJeCNQpVgIPbmt5Xw0CvWPmuQVb1g2CgEihvilxMYQse2Fv1XemCnaQBPqTsnYNgQM/sAvCkOjBT' +
'GxIC/1QioiUZqT4otQHzLmsExferb0G1/td83J5OcHb38cCuXREax3+EjafncKsITtSPAfPd7DiFSdlruGBSRt3FKjIUUdCE2i94' +
'NC9cNQDOJJ2w6YWxAsIAPthowXcXkg3M8bIo9EVzrQMq86Jc873Ub280szwt3MSQVLJ18fjx48f2ZWcRaSHLU1m8inNI1yypz/7l' +
'fXwLM2YvCcRu3gwddg9CXCyLzAXRLzAuF325Cf/5mLUuttB99RPWxCf37oGr+L9krYt2q9MGGVU83tFf/9isuTE9mg3YVKBf/NT3' +
'8kT2YHvDKdk/VG/1nEpPJYFo8ilQyeCkcFl+YXjXTUXqTziadvToNVrA990Ypt44WXhDf+ihCUvae2SSdsNV6oFh3LqMEh5IBoFy' +
'ea22doovXnU2Gq6uRPU1hnqhTqh52YWX21sbde96DZeZ7S5P5ZosEFasQfQA5VegBTSe7B8+2z1+dFiTYKNFeXdPDp7UvYZmGP3R' +
'b9Aw4NZ2586dhq5OY6Pb6pkQI9Wnd4tpLx9VhvpJwoPmmbjEa9MI4Jo4zORuqBbhj04On3m4eTaRK+okT1I+FoAvwW3lTFwSrw3I' +
'20ZB7rdg98ntmH2ii2cDtqiy6xZMkJhoxw5sBCY3uEjFehYygipp1SgrauRStTOc/uHoUsqQalih16B7+akIwhy16SxKctBN2Eh8' +
'zRKpo7ssFfMMIzUkzOdpOB0moMP46dV3QUjak7jIRRqjnuQna8lsgK5I4CcE/xMpFA9n6CwZpiLzwUHQRU1pKtIx+egkU9C4AxFR' +
'VUg9Z4DFB78mxoOEVHKoIkXZCpKK8rSHbSGrAqR0Gc1pvYCHETLHqeFvDCMeiLWAZxN0Agsjka0tYPrB2BU7PWYDtlFkoPLCjBiv' +
'4LGn8uE8uGU9egF1eLnsOZ5ITZtKKfgwmi1QcYjRe604ddKru/dl63aWlPBmJ2LTgqJM9JACzq5LKg9J4b+qrqxp/EJKEXbXqKN8' +
'mcyOxTlPg9Mk59FeKWfNy2sL2gV5/Ijnyj3zA6bXzfIBhjYtOfbDqfwpTMy9ZPnJ30q0zIDwZiNAoZDDONPXm3SIKqBz8mU1UHXN' +
'XJGJ6++U8OX7MXrUlTGfBTwXnyVTcSx8sHUtK6qSsOlUzyRJMPfzJ3woIrx0wMWs5b1/Bt0B//WUfofnHfP3gDxDm1ZqY5auJL6h' +
'UxsxWdnmlc8OTk6vfnl8sHfIHu0zYEI+3j1RTpp4MrHtKsdiHALoCI+5aELOBQMTCVg0eCqiSbIu5V4g2Onho8MTlmRSDGdQwghC' +
'5yA1EH6iCSBeKAXMOeCiKsZzkeEJhrOZyLKEo/kkTKc8BcFOR+XpLAWJ+tU8pMMEXRStk40ItxngGQTPWJf5V78PwjFKdmmyIXGN' +
'lhGP7aI7aQiBVqFGbmE0ufpOWm7CgE7lhREICmgeHZ6csnU+C8F2sz4JAblzCfKapxj8h8Mx+kzELBN+KnLacsDqQtUgkZUJ07aE' +
'W0wqslkC8xN2DbLuLkRKwYX8EDcxKgFrAYghnua440Q8TjBOYB5CH0JRcryInlL7lS44mM6wVUnRowuOw5nosazsTp9RI3Hn0TvS' +
'xNqOgjWwZMneaLhwDjS0G3v3mYDePKl4SqfF8QQBzKkXBnBTwwYYOfd1XZVQVk6cV4bcLNdkopRm0AwrBxlZzvNZJtK8mQof/H2B' +
'61QDoFPh40aYCt8Lq+dUoyusbnLZCIDFksTFZaHLzvSBxTisTOyjCnxy8iJ8qZDb6quvdHHwdocNU8HPjKsOfGsmwyOnzO7KuY2B' +
'KGLwnmmw1ztsQgGFKWuBRh6B9opB5Bs4kRtuA3ZOIDrg/tlB0HAbcGRtuA06q8o/QGDJPzv6YUc+lUa1RnFqhYeIGA52oWj0r39Z' +
'10FUnboDHd774lvoEq1LpMJ/cfaS3ZJ6LMwk9eQ+km9hg+HBffnGvFig0adanLEwltOheGeUbRWlXu5YQ+JRz8uU8heGRZADITd9' +
'ez4bSwfzSREuBSpIFI7CM0gYTPSr36ehjxFHlFRVimbGxPQDJMrAVYEOWRlKXD5F4ZYnkAjKhNRwDMjGPMecEGFjnGRgBYQi8qvf' +
'gixUcjVOWBQu0mTN5+EFh7tH/AIp5XDlJozPFNKmkOsB0sSR0F4Hma3EFnx8mQh6Go5Ty7dDfa9GGKlXhTQqp6DuoPdV2o5U+BI1' +
'XS8nVPkeusYfjppqrT64z1rScPQJe1WsPT4DaYsVCkQE0h0mPy1S4wFIG3iklwc8KLREzU81MMqG9HJuwaGuWOUma4yq7zIaHurR' +
'szg5j2sEmpclQNJUJ62VsCJ5bZB2YVlOtf9IOIUBxbyp66BIjLl/OWAquEuVHddYNJhfj5eUAXVdSqU6tnkR9Exkb/tf2C5uhxgA' +
'SmklxZmuAXdaUM3krEEWPvUltapBvug2SMEDwJBwCpWo/+wffv2r/7n4LtzYqAVCIQapHvwNP76sib+0PyULhy+taGalmF/8nu2S' +
'hCFtgup79Zurv0l0bpiCjaotUg4ZTOcmGCSVsMyLaBhIbaJ0IikRiMETrQdmyyB0gSpqiS6skeos4JcD1uisBeE4zMEclcT5xHpy' +
'KXg6wJOISEMA606SeWrnCeM53F/qRzqseI1pZFXtnKq9RHbNZ/lUQrZrxN4qjUPqOQ6yyBQLlbts6Fi91hzasqXlsDXW5OWHheTA' +
'L+ZTONyRO6NyUwxm4QX4yN5+8Idf/+b/YU/3n9efLbQznxxtpfRY0xS/cLfuC2GWT0XObz94JuIJcLnIrYSHccA99uM5zsNF4l/9' +
'VhGxGJC0hry+SuZ4f4uHBTpExAkcdlytWZMG7NPZhku6I6Mg2DBrDxlCnSuMhlJz7q9szx5WNsPjEc/UZ+UhzC0dsTxdlcbhDQ4r' +
'cBAxjzhW3VbtdhStzZpghoQt3IIiONiSDiUFK4g81JNJUQToH7UQz5TFxg8Q8/IBuSh7dcfZbrN1KfJkdvvBvWzG48orUEnNAhiJ' +
'0ILdnyCLcrewH+MNEzTpD7/+zX9g0AQ7DV3gUIJf/BdMQChKPI4DLhw7TCLGoXpWRRr1NZY+xXhXgz2rFWjCicLdjv3cQfz+n/yq' +
'YX7J9klmKyelRHyaktpSRxyz1gjilavH4KxVqlCJ55bwoWRxwb0LjKKm9Uez4B6ROUG3G1PeZXi1ogl0b9ImuVDwpg/IwTLISo0E' +
'MJm4yG9eVtE/VCeRLkS6NxH+GfSLbuEntNPSojHWZ2wsTmlsaehMA9bQZpaMR4uktPrr2twwlrQV/waWUHnnPUbjlxzVQoEeJhcF' +
'uSY1E87NhetPcuFAIssho7xbyfOJQrxoW0ogigOGPryYZ5YaA0sgGIj4hfhaa2Ec8nOpuGRo6EfRT0qCz69+l/Jp5chwchn7VnNX' +
'7KdTYOOq2VJX2Sg8PB0rjbfaw3q3g8LVhqdyH6XJNMwEeH4l0UI0bXvJSOT+pNkoW5kgCCLFpRL5JIHYkGCMAj1FQMivDE4EDWky' +
'XTu9nIkGKdXAggbVX/8yS+IGk2544E8/KN+4vGJ0KBpglyjTSb9Vil5VhOIwb7jxJOCS+WugOkhDqh322sGJ6uUTES/pU6ghAXRL' +
'qQKTxzLwkrOaa43Ao8o7DssnwBoIGth+miYpoLGhC0M/aRhb2PDyAG0lsooqf3V3TABWfnkQvEgk7jEpTjrYUSv2U0mODdcRUAKJ' +
'xpc7BtNj4iw5YhbxTtQZKZH6vstoj4Un9JeKF5rIEFwSSMASj/4qwutqOIF89wwBBQQfYAnZly2AAXxD/yrK0TsC5lI/XKZOIfSi' +
'+AVHA3kWwhzqR1GidSxOzBNckaYkdQfG0bgUfEX9t35poluplC/r9iFGG1Iw2DtdIJ7sH39+8OjweIAQW8FyPh1efTdV1VIaKdhM' +
'OJpv5fUkSClLkCvTjWDiAlSSlPGiELMSQSH+muZZloy6YDsp7LxX3xInoJptXybDrEae6eg6VbGm+9eerOZUZSXRR+qeofsl+M/y' +
'4/Ata0iLWDmqWmURoy9Lwos9mCzkv5E6xdorSVMeRU1oell4kIG4PAlUbrXsd7ShwcPTXLPMy7p+x9Cu0Tq2PkpSBDfBwXGRwB3w' +
'1V/JffDqt7Efcn20UJ0ofwe4JUp7nYtGMiZoBpUNe2pg39Z8xSr7CY3QJ2Fwn0Iu+Ekgnh8fgLKexMDbYOhvH+NYr0qICRxHz5Kb' +
'yfdlyQNjLpJ4BGnvsFdW1OAl8lLLSTmmWlqaMkm9MySTHZHYlFMqcSGtbCml3tfKqmsllp7IRrtqZVWpP4y21a2zmko55VWkz1ty' +
'Feq/zaGprIObylYVC/tlveXu8DzOCPVh7FVaJ6VjQcVtxIcbsSO6DC+fGmrTDFgRFe/NARQlHAF07EoUxccf1+ENljzWMAQUt+gg' +
'eJ++Bh5D5QPpJ4QcKHw12MB4Ql4ZWt+0KykdYEAww1/aWC27HI3Vjh03U4/erVs1NWlWHEcMX4+SN8lB8NIpLQb7/wZ2cdSScnmG' +
'1wkUqE4b2jsk5GyfEfHuUjCQxw41BsgEYODlNP9aIXo0YHqWhrEfznhEAJ60jOCBG1wRCTqBwGURQfYR9dPUGCJ1K56niQ+Zylgi' +
'pkxZTuX08jwGMklcIwQIql0pbzerZ2oNvcvE1rhnWRjAE+hPCx9krCLzdaGDoxccq86zRjGX0JZiTIWGccVg1xyKfnEmLl86DtN/' +
'w1WmcT+on1fWwj1YCsVrvB2V74rspZpShpL70UEgnafUO9N96CCgwq4HA70RHOh9AoLUZai2z7wXUWxCxiq9aDLfV4SJs1y+WD5o' +
'8k4QrOMlnNGEpw/xsGf1QVFblUDPhYGBRFfB7Zyqs5k/sRyGl7VCiugVYq2mHRiDrYTLgjwrG6JTrGhJdu7UuLZl54UP4vvwVPsh' +
'EVpPRTx/HAFH1ip4lkr1Q6G91u+wPXlkA2u7PhuggUodCYEAw+fh3ACHluz60OsnV79HY/6ET2GjCMQsCTNCq+IxMl0vnCHBV2ec' +
'cjqoGZfwH6iAtDtQlMgyUZwQcT/Efa5wOWPTBC7XUrb/7PR4/9Pn+1BlNMHxnK9P4GQzS9GXzWMn0KJUBFBKNOGpyziy21+EU4mU' +
'nadcWTURLiDivIhQ17TOM6PQp8t/81iLbksa9FXdEGVPP6Isl/p8s8Rkpov+RzGamVgbZf5SJyMwe4QYV8Q4NlhHgPdjFUOKCbSM' +
'0X9BzbeYIN7kwKS1tmsOTquPSvWGnboj0w0PScuOG1Y8+mDZId7CbtWcSkrHoxWzC5v4Tz6z3q9B1bH6zzpqOm85fd7H5Hk/U0e2' +
'UsOF6JQ8RyUbCQJWGojMgHdvhDiSmsMypBAqnKbOUFSJFrH65anNvLCC2MnrLittm4l9plB3aq7mb6h+bKdih7FSdKA+S0tV/mw1' +
'mYpyC5qV2kJKzVtVRzNo3wdGk03HCrNgjVNTBegxQq1fDpAhdix0qTHQOp+FMjWG1FY5kDKgNg5yhQuhaKwxDgYHXKkzntWxJsAV' +
'Gh6M1fXjXOogtxofmKdwuqm+S8XqJl2PLofzMt7t0x1c+RuWdEZ9hQCI96+xZZbM00kh0OD+BYGcNEI7piHKGiJdoLwSuvYqgFqd' +
'zOH4brBrKDN+IqMIKVUH7LTAmOkMGB8nacWGX0C3TNXQYzWWfPL6R2ikvk/ghAeX8ba0ZgmgLVCcwiyDSwlS49CqMOWpz7Um55ke' +
'tlJoGmqBbRi0xb5hc6/RuKqGdUNGLoHpoWQ+Ikhi07LqW1e0IGQlvdYNAxpRyrpoRrPwAmJ9RPzyBhGNtiuBMnruhttGjlg7ToQZ' +
'EQJjRiAIf+fLeZaHo8s1nyqhwue8S3Sh9g2jC5VjMb3nyEtFcIWiR1fHKpqFF8PkYknQjSm/UEFEqJWtVrCYsDXWgZAtayt7Z8nr' +
'994bxlz4sN1pb3bEqnAr7a672XO9vlOOdmGFqtgyY5WMaqLVbFSi1VwbOIo6mk06r3Twp1YpngcEiKpkmJnpMaaIEQAEYnTogBlb' +
'W6WwL72+LM3D0kDJMOOaLF0qcj2MuQxiYkSaisQo3zEr1CqFKCn3a391+Bs1Hn3nBoFMMNt2y93oQZf3+yrg0Jbb6bq9Ddfb7juO' +
'OXB2uJKa6VXpH+bxab4qJtb2kjA2ZhEQS8rI0sHgUcUw9WuyWNF0oJNpQVwTT+d8EuYCY3OJQZxAfKtK0XWBVTqVGCpGpkiMRRy8' +
'ksNITa2M1/bNx6vd6rn9Lbfda7neZqc6ZJuOY30fDmOVAbB6XM0/CH/DWmy7FKqrJmhZqyem9kfCLH9VPy3bnb7b6W0Tl323XxuV' +
'qd1zux1sTl20J70cOjLWkrlgtvUS90wE5Kuli3HIMwH9S8uxVZMd0q2asjD7IG4YLf1WJf8N5549BtdMPQW/s9aBtQo6JWHVV73U' +
'wVHdqGkoHVZXNbW7NJeXnMngVsD/PNrmrysp4Hr/lW4lhEqyhPFXqRKe2yC2VcXxh5qRsC1g55m7Em0hy6cJhW27bvP4KmXZYuzq' +
'HxSAovgdTseGcL8VTmdJmvM4NyOfFU+togElYG4MRpC5jd6yypWb1LlhnDN7RX3Y4i3R0ZOLqLntrikFJIRz6hq60w3w3zUeRVZr' +
'ptn4lRkmr7xlVkL5bbVa1gCWo6f1rCmlwpTdICAZrFgM4aVU2iwP/bPLHdKBIOJWVXcxm85aMnTljXTLuloyitlj9kcfRtTaCac8' +
'DmfzCG1cdUHAdICwa2TMsuBgOMNml6/eNVKZXSIcUl5VZLMpvNsbuoDhaOTrVbhS4vf7jv0djGlW/o4d+bBjKh2rA5LREUjyhAKw' +
'4gYBxTCZjihWKPYN9ao+rJjMtjQWGOmXtxnEGoMgUhBq7DbDqGKIfL9/GywFJpGfJPczI4dNOg8U9fC99UnHeDN7cARkd4razwO4' +
'OZ1QgV4jTqZ4eT8UsRiFfoj8gOTUPKMT9JxY+ACOXkDw9H2D4VzxSN69JEjoh3yCcNtBBHoEzbv6jlw2GJ9d/T5j3EZ8SapBOKvP' +
'kkAg21sKvie5mM6AeA8oRPT9kM9DScjHbfMJA1bKKV0mIfY59e6tz2oDi0ndLFsVfKwAd1+TasYvl4QCK+PjdZavUnugf3zMgJAI' +
'xul2je8B6P8gdIoCYMe4zVIwWcXRZWXS+Mks5BhlOeJQoCqgPnZYpXrTTE/EcCHu354lUZgvidRmYv5XRWozqj67vFEgtT/8+pf/' +
'G9s7PDoAyvWDL+jPtf21vcMnu6uCrBVfAhF1o0+B+wHcOx7tfvp8/4DY6vePDx4f7O0esycHD/ePd6/+1dX/dHizz9bFcXu8v/fZ' +
'+4jhhkKlEF978zQlvg/ymkeOuygiwmzTpvQ0GzdhFshoMxbhoHZmmGZjMkFOJYM3Be24z4zgHbRDNCiVTTkCv+q9KICgL1vqQ4FL' +
'UfJ+lxwniHddM2dWUZszl4XBheGJpbBhM2nxJrcfjZ+bScv4zCuu+3V0CFm7FTsCDZ+y0w49GGTcFui5emxtCLqN6Ahj1KvBjANf' +
'gxx1VAkGnT62SD23Ouee8opisl0lRBB4XqHv2FK3K+11ZXs/Ff+q9c2nlidZha7Fyj5M7cwYf7LITBg75fYDpuOr71CO0z2/lOaK' +
'jBVixvthxrWnorwjb3xQQsaZPWti3YSBdbPYpuo2o8YHy6F3DZtSdlUpti9ZyXnNdl0zPdasjjnZfy4d/zCYgOmyZjnFGRd2Erw4' +
'vBmBeZnn38CJwzq0QkcuMVWfTJJzfQFMPhbKdagQTanwi6A1xXpfESUAaekrLlZOjdvVikKM79UmtBPBtnSDVLClLE1GvE6B9IxC' +
'ikFkIDKcQZhxU2Z8O4DwQMjehtI20FDXr1JTUn6VkoT4Kq2RkoW3t3GN9uNjVCyQymMeB2IUxtrdnaG/D6VofpW62mMdKgDxJeFA' +
'ytqbG3BDj4cO+oG7wSOeng1Y48N2q91tjxqGlwu8fULJdSQzjGwGp7MnYiGigfyot2c89J7q2YeXnBWPJNV4y3cc05e7AxUTudHL' +
'gwFVs3LsLJlyTQM0WEBuP3iOzEPDJJceJqhZAY5Iq1lrAox0nDykxXTIwwvSZWGdhEnMWTie8wgZpG+ZDoi0TGBjbhyRjwPIAJof' +
'sL4HxFZdjihSCSiCLMc/PgZ/bbNChoZeqP0VdR91fI9JHR7k8NXvGSfUblpW1M3QJbWEXbgTKUYuucfVimLJqI2d5lGwLRSuUrHP' +
'5Au6GcZImgdwpl3wqClVHOVEKNUdYEVUKUoi7nORAjREBSxx2QZQkVYkmR3wpGBENpoDkF1Tl4BXUp0oUmnYphpckOUqiIt98/y2' +
'Wx+yzEozWqN8Uyt1rTqmv1J7TMixZEB5p5tm6cUOagZ9Be84X7QMLLH8zAqYlUxh8ZyU6FnU9bXee3QeHDkjCfb/58hzgDfUYlpw' +
'F+CQUEa54GCq5oICenCbr8NaAuRFm4YiRPbLBFnYiE2BRo2PYazmPAOvXJF5y2NXmEJgLw3xe3SihTp+/yd/S1nLcCock38UOJXy' +
'mpQD6jIgntLBlWH3E+kzCCkEh4MfEbF/433jrF7pPnqGXZ/E4GcYYoyBtBjRJupQgSdgv8AKwV+kizkeOzURlrSERqNNvskbpVgo' +
'tCKAx+x+ATYKCjCVAS0LCH91SrhFAMsM3g/2W+2nlf4np1UterCZioJfubCaMuubb+hoWKb2LokjlUxTehfvO/WldErFdOxypHts' +
'iYFRN8twlq2oSIafbB0WwyBWsIieVNk3maE1DG+0JnfeDHpDyaUXtEJC3Qxho5m8Nf7pOsygrurNIHxL1POlYE+1xh4DYBnWCcKX' +
'eVJaZh5iuIG2gDM0NMciZ8LGL5dXV/XgIDflLIyEZO0lpn19bnAMWVksx+J9nVj84dw038BFc6l7piXQiMmfWl9WA3ETgUrFSO5m' +
'8mCsFls/nJvnP4WD57WumyZec7mOWEAbbbRyBZllYz+16lYEydHMJLeUTl5h5DF4WzRbTp0uvApqqPXhGoig1yh/osEOh2kIUo3N' +
'wM16ltBiBa+8Wxi2SWn/siDDrwDPM8SoZJ5e6tTLEpzcUjIVkvS6432jDJB92yN+Y8l3V9sDKhmWHflX5Fh2/K9kWeWXXExxIw6q' +
'FgavPqjMQuCPQ/4WQyutvUNBv5OF1ndnfJzM3cqprhyBkrFG7e1K5T7FlTFJMvAVBSujnGeGgvv6A8MlumaTqZV7lR1nAbtD6MM1' +
'0+n1+4o1lWhQncoov0lIP2nDqbXP4L6jNrIgiYW5daK8KBsG8AcIjT34VXPFxoTBBGSf0PXFG54pSgtTn+livgjHPE9AKIezYcJT' +
'PKvWPPbO0zAXp+JCsiuuTNKEdks5CS2tUxrKfUTBB5valCgDwy1PRhEOtL0dgh3tJVNgcwRWdBi6HdnN5agGQAgoAzmWF6hTXbI3' +
'tohKzQQvBYzIl0WBFPnT/AQ9ufEUMy6N60PIL9vMoC6lkPAqHOuZEDPc2wpdqnhUGCRqpPeN5fZ7kNhvIKvfREq/kXyu3JrtWNaa' +
'ImxieZjq4tTqLw+TC/huOWJt/TZQQXJ/8NoMFAgSBAipYa0MlCWZtPdsUFyG0RMZ92pQioPlMhWYcGDPFOWBMSh5e7iMvCMGtneJ' +
'C9dP2cC0e0k3pIGtU7kKG6Dg74MaSLzLfAPbPiiD3UFPlJNoUOLicdUL0msHFU1XJ5BcZYMqfZlRPNCwDUq0bGCbN4ZqUBk8l2XF' +
'qA1KowhHxwp2f+cDCrxCAVR01BS2gMEGsa6ZDwawtfoRuXkajAfgu5qKEfzk4KNgOEpXQ/AueQEeABg7pj4ALwXWxRuCJV7z5lns' +
'h4yi8c/HV/l9BQnF8b9f/j92tLt3eLrPMOghaz4RiTNgEb9M5jmLACKIQTsXopoTAxDisZCz9OrbWRjwgbIarz1gPzr8dPeYNR/z' +
'TGTrD5MsW9+D+bZ+tDhyQDecMglATF2KqgAYmwjVK4rqMEvmPhzrR4mi1fLY6RyI4HjEZnyeyYgN6H+TshjdeDIecZcF4KRMl6FT' +
'uNZJWecCAlhQ+NARzyASUDYTPhQ15WFGwUbDKcUAnaUiQwqxQEBIx2wN1gjPgEI4y67+E2hBqBMRECq9+u2UwjXG//D3rA0t4TGP' +
'ZExSPs5AXQSi2NDnUwbRQDGoaSYgpDDEloDwo9RtwMQuLvKUry3azoB4SbKYz7JJkqOaBhkLepNY4plyZCgB2rdknEIEDslwBTYR' +
'7udFsNBh0Lmhew6lLLvnAOua6jbg403mflLqPxYlMXCxcPY13DchvVbKMwqVyBofyuzDPH4loY8Ia5zyi+Y1oEZ3wdPmmnyyJq/H' +
'pPPNXba5NbtwyphWyRIHvQxzmVP4Rh1eRLApSGOcWy6+GmJlSf2HBSjktAJi1EQeDGisXDljL9RtHP9yHnBwls/VHEWyOUe2G78E' +
'S3SYx+6Hk+Q8T9wPp0kgJmGcW/44VWDuVMRzzeDCPoRZMOSpW35OVa57E/AwuoQuv/47gzjJmx4EL0vmuUO/CjoZ+9vXpNX1ueaz' +
'Mgt2xDKI+KbhKGH7KPU7po8SIXc7EnrNWhYAvwxo3VgKU7ZgoL163P+G2+sR7r/sHlSBR5ecZqym5GEeiWVODhIDfQOXBtl2uTwG' +
'Wyb4HcRWmMSvbuLks21cPW/OLti1iOnNVqvyJQZ/gjR6n54EsmwPTmCvzIlReld83Mb464JQZYTVUK1cJC5wkpqw917LxD2XplDb' +
'6C64qKdp9o7g5p3VXg0rXZlKAG7DWQ28EtE1UaOW21vor9Yz4OLZFGIC5rHlAkDdlCc0O8yu2Zi9KfZfOg1t1DjTaG+uXt8pzYsV' +
'HdJ7gw4p0NwgecdRMuTRMu+mbtfdBs8y57WVnJmrts75q5R6nCbnN1p4ptNhnyAfpa7drvj7Lf+kN10CVJfNavecJZlnSfaq8BDq' +
'tmyfP1nh0ngsKWoaBq9wSbUtn6NyMrgke1VGw1QlgfYQHdCpl6qlH4ooCmdZmC2pS8kPr2X74W1WKrXg0WrPM0MwJQGPrvNVbkOE' +
'1KXOyltbzrUumNd4KsvdrG77ud61ttSYFW7CKslyR+EbO+HavhZl97mO6U2KP97QC7e/2g3XaEjJEbfkadRp1y0BQ2TmouSyh955' +
'kGuJz7m5YVQ8Z0r+RtZS2zD3WvguSKPQT4yZ3YENAhcdNKXbW1136oGSuDf8gwp/NhT/hlNvdSvs/cA738abC3rVwuwsnC1pYq/U' +
'xK0VLSzt7dd5/6xC+L3drhUInk9y3Zaqi77teVhSf1mdT3bvZjpwv2a/3nJ7LXej5XpbxX4djEZbJYW1TmOsOKcvW6qr/KfojCoN' +
'W0aITIjEAneacJA2T9dGEpOfbBjsQ8rdSIbuebNgzA3jyN6wwjJbYXsWRvzUBdlskuGXws8bEFBxAQHBXu/UhyLCFyZkYRhIdM4f' +
'CyMYxKwItKoPfgUZq+b/rEP5vDR4Y98LYkiBPQeIgmrOEK1YAsuUYI9yFIr2cMRSmoPjSr5Ru/06VAOPIqIM/eYb1dP60S2rw/Vj' +
'FT5Atl09r6sYwmeK8JL/2DXU0e3NuIYqVTWI4YpY3daErUTt5lFUE7P7uh46TQJuTEWMnKkCaJmxMQJYNo/nUfRTwdMmYl/WcIo0' +
'WhIvNxb5U4jthS/bjqORSZXEmJa+YKSCipXFgW0BIrskxC6pM02WhETTaOReJHgMpl4jjqrggbycRVOO4AHcEWIgUMEDBxOUPJMa' +
'WAGN0QdjZGaUsYYPihgu+NORAgny4wPvq7lIL0/w5hLw6B5kxTOJ+n7usLz85ce7J/snjSJaaDrPJuan4XfxZfilP9wB34l5NrnB' +
'hzsOyzvlTz88PDG/DLYe+WXD+lN8G345mKpc0ClAVgzHFzA8fpnAhTTbg1GeTyXPMyFVtEW0xNvZAJt4s7p3VC28d1nK4zPAI1PU' +
'Sx7jxTlNI3u2QMsePvrZ04OTk4PDZyfAXfwBo/AqjbMwigBwB5eXfjJofP8Xv/qvf/cLiJYIgJ1B4ynPBWu3WhDaDlg/ZVr4v3HC' +
'I9Bb4FII2IbxLEFYWSp7NsE546qy//Dr//PvrcKPOBCKIgFoJlgboMCqeCrcxa2KCu/bhUuDLWI6seJ/+beQV5ZMPgnaKNwllDEW' +
'jiV3jZK3oOAPXlr3xk/JcGM45ImLQqiCREWvwAtPWniyIjIPSNGpBxcmKDy1FFJXzFO8uAzw/k2/BNBqFGWDlsuo1+Av1UT4W0LJ' +
'BnCnL/2PjA3gFVP1GLCpIs3SNVI4NIfpP8tbzLQkOelSr9oLplui/CSEtFOL7BaGdrJRiVPst6KoOh9GY3baETummeG3iFa0++xW' +
'0aIX06yIJiJpyAGg/5TnEw/U0GnmwXi7bCqTFnEIFWaSB7A13sLCiXB8DAz2MqelLpXceWUH0BYB2RG/BtfoRUSx2xWnNnRjg8r4' +
'ScWfUL6iMHh1Qd2aWF8zLJjyrbVdeHUdlVHxNjLwrskq37+tKhFQJf/w6z/7U3a8f/Lp7unuMZH2TTOPFsgqzr5/+OvCX9eMO1aK' +
'PId2T+nAp3oKgqPaH6IC4YpDDMMgQc8+GI27rLEuE8KQoB8CBHSry225FRpIQDuumfdlEsYKyEB077M0yRPoROVA6/kQ+gVmqrW3' +
'gEJlWmsbjnFjPMxjOV+HeXxDPI1eGwgUgCJAg9jN8zQcznPRbJgD13CcJaR4pWLCwPJfNhegy6ZZEUO8Lj62uRwrocSNl0ZQcYAM' +
'Y7H260IsZiQX1cKVS7E5faEXJbunRhi296oM0typ5IyMAs4usOA7v044Vq+uCYBvniQc+9Xd+8Vc23kPXOaEogvjbD+SIpV8FKQo' +
'la8claakcJhVq6/NclpQixK0gUsfepmi41Ksbj54AyEg2TckN2fNwBX7DI1P3bTdDYImOs/8s5+3q2dnoUye8+xY7i7WNLc3l6mc' +
'uVaSu6wZw59t56aT+Zb+2scfyzKL7xiH/DefHP9RTw5/Pp2lCKco71OIl6W5I3DiSKn7JtMHtFe4vSUVdsVkIjQrKPhHPBbYuFuW' +
'RpI1pLKFs+ghqizX8NcwTKcJbHRBO/S8RFYASLYiT8WtVm976kIG99f/yGB+Xf3v+ycQxfizwx/t05Zk8IoYGlWVSUTu87pwdSV2' +
'W2ZGUYC/bVoN5L55erj/aPeEfX6wizwhu+xo9/j04BhqcvxHrO1ub9fwblz3xYmIZjUf/P7//iUEaT6kgSzKxR5To2ZZzKAftUxM' +
'bzhgqTVg+o6ksUNvlgxZ+gZD9m/+LTs9PGJ99umTw4e7T9ijXXay/3T32S4rqTcwZDGSv9RExrVcrU2isBLlYummHF2rj5I4hzil' +
'/nw6j/iU6ZNengQcdaCv5mKqkOZiytr/8PdszAGZfm/4oN1qeS08usH6Apai5ZQ20IFy3hn9AddTmg9G2Wx7dP1++4HPUxnq/fs/' +
'+Vs5mQstq36oUzXUtGLVpL0x+tiG9JoIZFWknJVvWKJCcDUpqpEssX4vA2TJpzjZmnWGnSUwLdZsX5hmXwDrO8uNvz8RkZ9MBYIl' +
'l51CNQ/EhXdOyR8BBr10AANkJNhTmjoujfDP0Lp/BEdN2mfYvfusjYHCZKqhyIh0wH6PE6dpKUZKecPjPwhj9ToKRyIPp8Kw96pH' +
'XjqPM/ZAHsXsDc5oygAVBnObw8boFgKSSjGNILSMkFR6BFKRpwlxkCB59dupfV24IlXSKYnD+B1iATWwgIYZQgeNWlhsXdAzZTao' +
'vPB0VXSMn0ooIUyy888o+A56jS5uIt6TRVmE45VZQ75bIcLV9elK2rj6NVqhjfuzP2VHx/sn+89O92GvfHi4e7L2+cGzR7snt0pc' +
'clYV4A60EjA+9BPajW0KoeGDu92SmCbY4v+3+q9+AzYXMV2xsdzom//m78rfPMbJc8LP5inHTy7zu0PNDmG05ISDEDlxa0mNyiqD' +
'usit6Ah/+bfsaB9MlfslNcHYQZZTfCULNUfKdt/ik2/gbYIlSd+FpYHPalXmurPUw2I+3WK7QOSv3MsAEIvbNDZZuoS9rttD8lWA' +
'YkQT19h4h4HaxY7ptKWcN0oOMXqvIykKQeUNqDtuour7oEkXu0nNB4wi3nh9K+VNf2znB171exARF63ypYVOVm9La327xf3vfl5e' +
'aLsIMwZrdCACooqkiAtzNkxigfHq05xjWOiQ4kJDQu9dl3y1JnRFIddyUREe5ehdKw38YHmYMp76yfqI+4AupxRgpZ+P+Q5DeDjw' +
'TUYC6L1SzVTjvGOdv//Lv7WqfAg6rKQVSkWQoD9IYdTHFmDYr6u/YsBrG+bcLeDfHGDf6E7CY4Ca/3iOPqEi9ifoMTILM1iM94YP' +
'Tg6fnO7eguKAswKvcUQkBnQxx5JMX32wmfhqLuIkgysXcAp41wb/7s+tBp+IOdQnvvrdQhjNiznhv6ExeYKeD6jew6UJpooguign' +
'VqWAs0UY8HeePv/Xt//1735RHQ41SSCQeObP5TzS5EX5HHyswV1iBN5jYoCTW0BOeJoxH8KP0B6XzBn3+RD9qynuaQLp9k+O9vcO' +
'dp9AGu9dd5n/4z9D+JL9Z48OXGlWuMExV0NzysUdPX/ylhuVFsDoB7l007H1YCUWTwTQqBiKMAnqijAutEegApBKHewfyANgv6qI' +
'clWBJTsIaZBvv99iu6/Zs6HLb1QIGYBKqiwg2I7ncWWD1jdXwWEajpHCqjCfqlxQsUpBFSUB9X/sO10UDHZ02cwnITBFpGOcBlkR' +
'AUjv47D9y50bI7MzFRSY9neg75VJ2v/wW7itNKPtyKoBycJTTVWHt+JLBj3il0gGBacxfVr0zAlVONGXJoaaMcpbvaQy6LLrouSl' +
'OFFkGEtyzTP8TlAuYHvJSWWWRPMwlUGN4I5cqzFHUIVdSQ8ur+PhkSTPbUh/41LCwg6IicEOYBoC4ffDPL4hc6lMbWsj40mS5TDV' +
'd/R7TXmtP1m8q2E+1a9s9IBtMrNSvg8jhtlNlniSH6nTQK/3VatHGZweHCmEQUNuI+yQVfaNYs8o7xVH+092T9je4cnp7glsEgib' +
'AP1J7Qx4OhKR8JBREWOXPaMg2FFu3fpf/RXLEz5QJUC2r+aSGQJ9+qQykMxZAl63IwH/EokAVf/f/ZxZWhPqQtzUlkCFmmdUeMbD' +
'FDUOkRJjAfymE1OQqNr+7s/ZyXwYzpGvAXf6T9i+9OJKGKdbvwRFhM+jKR+wgMdQGmzr5M01ZdM5+MoCdoSGQlf4F/+F7Un1DZol' +
'NbhRCG0gxY10NlSFpAscSR5oQCoALY6MjKnXAEhEVdCCEDqElb1a0FKSciZDzhbl1MrZ2cTADWozlauwQWWJeF9LxJ0aUQ3fWSmp' +
'0bQkgUVGtOQy5gNxrhkBP+Tf33wjgRQUVxKevZhN8ELH+KVuddqFVDV3eko5UOUX5Cd4nIoCDblQQFt1SZhEgQMJSnqEJAYqvv8R' +
'62AXtUzuFARQhbObHNbo//JwpuWdrknptXVAGz74w6///bfs0cHeLjs6hkuHk5PdY7CjA+SLGIImyOOJxulh+sDmXJHi5IXZlHXW' +
'YWtgkPxIvZZXfS93rJYlNLeg32CWwE+zLQiUHHM0oEEa/Bu1mB0rHCYW8/HHlNbBUj3woUjzh2KUpKKZhzNXvi1yasoaSC9zmXI3' +
'D2dlOpj6fbRiWla4MTAoa1BYkw95LrJ1JfnWQSY4tRaCJzzL/xigRkS/sIQTVC7ls2KlITwJ57EyBZ6xB1Z5hu24ThX55psaRYVG' +
'xZG6p3ETrHFpZ2zN/Irc0MxWnO188NplW8hXWmO1ScPxWKQncku4RjtUqepzG9KrXGytDAOj7xixVrpjKP0eviiug9tkOF/ee3VC' +
'TX77Wrkma+GUOtjAz7VtUHgx+6rdCYwZeGvwfHZNX+pUNVmNjrQKrPSiXWWNJyxV2Prgiv6oX1ElN/kCTdm0789W3NWcppfHPD47' +
'SsOvRbF6onOEFXgRz/KfCHGm7zCicxj6W9G5d47y0jSxrd9hfCYi1DUgmnkInEdAX5WCQ/vV32f+POIDdhtaHMY8us0Eu53oH3hP' +
'n5BkISKqL4nOEVS3HKxgxM+a6IYTHSvsoTnFf48hEKjHPueRUCVZZO6Hz0GLiuAQp14EFoiVDvSA7JQtkdx2M6RXxttJqBDCvEQq' +
'q8mHKVq/4kQRxhKZGx2DEE6BfYU0lfeZhBHoLvTAWc+BZTmFg07yJDkX6R7PDKwNpDg08tazXzbqC8HJXtRADyUVqnbVgl6cFZ9r' +
'lr0fvvkGeYKzZCqMIA0GuZ4KZgoyQVZ2hg18wxqaRGoV5PzrchPsS8MlIakBc7w2g3leE5m6Ni41DJEQZyjnWmWWlGL8sMw9hVN9' +
'pc7POkptEH6NNGvA2TZKQg1USiC2LswXNfvWaeI4A9WdFMUWyftgBuJ8RyZOzRVNt+k6DK88eNvRm1Uzqryl9V1SjuFcUJjafNNw' +
'gQnEccAflIZTEUJTWMC/motISaJ1Re0QEAV5sfx4moeBjBNM8PKAlyDlQP2ge1FxqGUCriQCYJGLfREkqVOss1maJKMKqSu2j14t' +
'4blWM1jNXuwvnJWy79TtMWNyNsO7N1zIr/VynoaxKFVyerkG18rFhEQNNw3RkYHqbqOLZwVH6SuWzmPk9PXwD8VUPMPw3ux1wV3q' +
'J7HP8yZ8v4RVriltapcG53Iqq7jRxgpKHba8CkNFkqU3GyjncZI2sTknUZI7lXgG+lXpWlsNjHqtjVRSivvzLxO9+Vx9xxJzguyw' +
'TODSKYX2kIvFlHxyEuEcqpV9SjYZzkMI4Ttj9yijBu+dAXjPjk+PCcCzyBCO8tGNZKTFDPoGs0/331lJcS8L1gLr+O4ea0pKFPZj' +
'EYkhEHURPtQM6mMcE3G1XnNGLND8Nzj9DQ2oFRW+g8+W3tXVhClacl1XiQBWup74w69/8XN2dHz1r58eHBYIrGoAsEn3AbHYw+6g' +
'lblEe8kQOgxu7btWvtkDBLo+w7GQvXoTtGIt96xrkIaKzC9PLMjvsWcgpAPBxkk0Q6sXyeTo6lsW84zlQIpPHwEy0TkbhcktRriB' +
'WV1UrZprEBloC0YqOZMQwPrr9kYtQn7VlcZQArhoiEu2/A/1V2+Ov0ouiqlp+K7oOc9zCHKXNw1JF4I2sUxwMu2ThilehHfvSpFj' +
'kmHLebFO09nVUua9RApYGisA9sGB2hBdtUvktEuoLeYdowJI64/kgz+j/9LELll//DfR7oqi/apyd882LeG2Ajy5hUMcKG+4mczh' +
'kpbjFQfYHZt47CCf0BJvMzOVwt3cJPl2sTwkAVyECwGm3lTM5kMYDuTNctTOVHBbF0SOTbWL5ri7g2VPdpDJT+zXaX5FaI1r9L+q' +
'4idL1RK8+s3XVc7j0jDyCB2ASoqyHs/OWw5o5wYj6nfeqT869R1SarJe6ztqJVT4dAsJYSSmc72JthSFeYwDcTMcOwFAm6eJb/Cl' +
'KcLIN2JZtC0dlKQ+q2HpKJd5zfUiJFpp26nHploXhgCnPwE6DmzAFHmFK9DSJbafTOSn4VQk87xpXzRVHR8oXpCzYxK0dtDLER26' +
'B8ra7Rq+C4Vjh366GwQDy+IDsnRqODUNSk5O8F6CRQelZrn62nFQuhtzSaoMSmYbaHQ9EeXe4fHx/tW/IuD+ITvdPzndZ7uH7POD' +
'zw9Zs70N/JRxEubCqeeifDgfwxQEo0eG1hhp5ojC+IwlwGPNI48di3HKs3XhJ3EyDbky5YaZIkvMDLbExxih92Z8iZS2hjGx2W47' +
'xaE3phu0YSpmV/9JLg5wMQGHjDBehBleVTERww1anlBgi5TsQykcn8GJF8jy52lOt2KxVHPyq9/l8yhhwRw3y0AyLuIGOeFZ80Ms' +
'iFj6kELbYcji92oRZuEwjAAdT7w/inAEM7zKUx5LaiMJomdeeytjgmdC0yw22+D2jci9jIfI5o+wIA2pUXJgwBYcDAQJtmZ29Z3k' +
'R8S8r4CBhWKmv09uSCAIcnawHUAmOsC/Itga1vqtj1x8O+UXawWrynZnce72gFPIsZs4EenV70PQd3HEwAI34uEFBzPf72dpCKgg' +
'PYR5KhSQyOdpjjJSskFW2BNpLJDvKn2l+Xva/WAxMeK3G8Q1m53ZxbVUkaUy14Y8C4G1bmmpwPhTKVUVCM4Xr2xirnTKoxrWzWbb' +
'YaNwCsMO6Iv1VGTzKR52wVoCVNIaNgZVREU1SBjwMwvZReoy6ZVi0AKSmBIDTdftue2e6233zGHqOiwQOY8mYn0Rgk4oiKtTro8R' +
'j3MOd+sL/jWX3Md5evWtGhu4c8t5GFn8aRxgjgWZEZGNwTbK+q2PWHfjIzcdD5udltvZcjdbDv6i2jlsc+sjM454mozepuie2wF+' +
'PLvordZHdaSnzQ2HZRCKr/uIBTAPie8Z5qBiOhVZnswB5oqN9oY8GItu8EqSEa2JBQZEQi5EWJQbSDs5ygdEl6TWCq5PIB+Cq8IO' +
'rKM3IWmDmvYcsDCFUz6jED4hgheoyoQeIBhPKrJZSA+BH4hrWlXM+yrF2QuSAqrh1okLTEIyYYdq3wfyIznxtzuKTg9q1XUMKthh' +
'kmUYk4L7ObjPcTadR3kYYGicizwVU1UbSAlUdR5Pp5cmSRNIEndza3FeTAQzKcOfQ55mr8ZpGKyBugXyCUgJ59M4G6RiJnje7Lvt' +
'Ueogv5jJ/mcV5cmiXik5YbQLBiPBNn32/BFx4SIDM56HsVvVIsArIAzS/KE/4TAwF/krzSMHXxvw+PJ8IlJNDDeZk+Pa6mQfwgF1' +
'fImvBkO82n2lGO1uf/8X37L9Z/vHnx7sggqwd3h8un9bE+MNgQjeoJbaLvFKAV9YmRq1DdSoNpkqzsiCPG52gcyYH4Lvie0Zhl28' +
'moCKNn1JIwJC7/R49/Nd8GA4Pfzx8/2TgQS6As0z2ZDXpwi+QTWAw5FMZBlHgznMdWLCBoByLnQkTOApRmSQizzDwzQEuJcUqQkC' +
'XBZJBMPIpTj9AKMQARhF0U7j4Q8UI3CMmk9ZGGfoX7AjMXKGsCZdhS6T4OCYZBhzFElRAD4KKzGJAzH1GGGu0QzJAQ6OYTqBvXsd' +
'd0doJJSyAPAy1QcUMimHGBQiUdjQO8kc5JaHQUvguxQ4PlYRT6EgisBOAkFCiwIKf4p1BuUIJT2edMFuyg1lbg9sIk8S/+x5nIfl' +
'sOTDAN5gkgzJMOoyENsFv2iW37lm1Ki7rEnOzBv9FrIIyO8/SrmGRZJvNT17CgGkkNgnAl5yergfw0Ec64inUzUHq0T7S181G1KY' +
'B8l5XKXbtyv0il0MmIDIKyLOv3DZZfHrp0SEUlNZBARQLNN3ryUYpuqDApg1/fhjGoXJ5SzJm7rCCF7QqbwL16i9/erSYQ9Yu6eg' +
'EGabpM/8+2vSfFbxgCnag191SsNdTKOdyhARQPh9VK9iHRT6Lh1ZmbwckAy5dR+Cwhej7HizFLWDR2LE5xEGzhFeliezozSB0EDU' +
'WPXwYDoVQchzUXqrrkWNhXOvsuaQAYA+bLv9A+w1iQDZjlJgALhCki+BlGUF7zyJ2mEqtOCJRTyZTwtPRXMafPyxuZbXrPG5x3oI' +
'IJGmFJyNuYdo6cz+0SRN3P0wmyQz2NIRIFu0pW4xWQ2sXW3Y7hq1mgT2QJ8ERwmeuAxZXdw6LoVrmSCsWwikKsLNwAbNwZ6nA84U' +
'vXCrubof1FdcBT93P8QoNfAs4peu1rcbjrNqvI/Ci4EKeY04StBvaWtQQG9ZpOwPwxOV6iSZKMxQPmbU4fDCjLMly2qYwEVI8s03' +
'kHJl3yxtxevS6pW2sKfzHJfF4ZCCEa4ygy1EqmlMivGDXQMMXvoVTL6GvpodBj/hmcSA6jIIsk4/VjbHKgW+QnQh9DkqhX5cWwpw' +
'ApYb26yzzoXvVltVyDtVVl6AUE0op+xFx9YWNvstKwN+VWdQvyzM2S0Tc1YqrqeLM4eN6rFjDQJ9ShItJdSfTes+CcJtckVwlJFv' +
'i1s8eYzIggF70cDOaLx0WTYf5qkw/cFfvx02+XF48a7wZKtbtlsWmxgOq/GN6/xDmh24ucqufhfM8QxpaOHK9wvVyVhM0S6AGi3Y' +
'dC7CKTddRIjEKszwv8r+O4oSnmeOdv6h3/LKTEELVuSHs4GRHX/ePDfcehm58efNcyfp0MgMv26eV8RiGgoju3xQKQHnBIcLWiVj' +
'8Ye6OqdfjkxSE+csmyTnjWUWdDm88oCF0XbgQOsLM+gLFb2OZsZ1PAfDNIAjUBomFIJI+zNkYjpLBfHkAGZuBuwgFPmQPtHstT6C' +
'w1gm4gmaVmA3pqDPdKG8Hksb4EUIDGsZA9wwBXCfFsiO2iuRGzhYyXn/zj5W72tEUHGEjtX7D/7SjKD0ylFpZEg8ZUy+zxqtxpKl' +
'fb3vV00HWtjfWsaJUhLWay0rTEbkmgfXhOyaB82bg3vzhCT4dQMs5byVy8RGy2JWXHAZBa3sxeUcaQW8Wb6uUFzVMXvcjEvtn1qi' +
'VobKuFd7LAMfRnoLGlgbEt5jSQrZe+uZn4az/MEH99QftTdcP9nfPTp8drL2bP8nA7Z7wtpttnv8dPeEnTw/Ot6HP2ovtp5e/T4A' +
'w3UYfykQiflo/+jw4ATPOEGQxKwpVHBWuH5Ai3c3cDz26OpbBo5k/tVfx6HPKbSZvKaAGxo4LvB0ytX3WfMogQD3na217pYDIZjT' +
'eTRBG/loHl/9BmxAUAhCfMAwJX0r0TcL14HLzgWfJTGwKh7Gn4W5/QBcCcg4Nc8f8SkfCyZYkPLzIwQHS4d9FL7+hE85uekr1LUG' +
'bnofQBl0kwcNAYtZyuOr33AEo66xEwwxTB7PqHHdv39f61uuhmovAFgHTt7YCZKJg3tURpbMU1+whtoVGuzZ82d7uwyskTw1uhU3' +
'nAGYyfpM3ybS4UiGfLvgOYbtxgolyE+/4FMAjJLLGRLVzzPOGnyecgisu0jCoMGSORXTEBezKMl40iA4Rs6nw6vvpqS+wNU/1mha' +
'OLWBYZcHIuSObMxpiowYYD6EpkqPe8WU3xxd/X0acpcBY1CauXhQ5hkbp3MAumYSa5PxeJxS/HE4cSURGJZgzvkJxjAV6mtAqc2O' +
'wYEMSaQfXzhwwZnDtSVYmGExXv0O8PXZjj6zkkH2YTRPZSE/VuBbkaZ4cyTiMQQnSAbKpTeexz54GgLMA+2aPvi8IqY3pCmCPBQ4' +
'zYvRkr0lZ8qerDrM5d1hmE2TAcsB3QhTsYM7P3REiN1L9AipnPcwhT6QZLE8TNh2//uf//t2v4VAswQusgB8EyV+GGDLRQQMWsgj' +
'JmL0zwetE79AxSRzjMgMVHt5MuWs5fb7FxSoM4Wlha6KAXRWy+32yZQL1x/hOJF9tkfjBiJCZHkYJ3DPhmfhxigC7rIG7MZpKmgm' +
'pGIKPk4ODTRVAoce6iFLhmvPj1gAd0UBd9kCvBW6DpmNuy7DmQnOplN29W0qZCGBYO1uC9O03Y2iDaxZTGWHCfa1gIijbBZGE7Xs' +
'Hop4zMmu+znAquVwcBrGjruRsWYm2CSZw6FBVTIG/GEovSg6vZZDdDr86ndfCwhOCFCKKWuO0uRrEbO228526Fqn5Xb6GVQFvG3H' +
'HC5EplRKy920Ko5LU83wvQgszIFgh8MsDEIe84GqYl92eUYh7VN0lfUnuFQBncBiWU0eLUh0Ysex9nbLZS13e3lvielsnqZ4ZIHX' +
'sipPCfIAufbQ5OXDqIO+yZoawA7XJALuBpLMkGiOXNcw2UgEMJ5ffcfaLXBqBFiZmLJehvozlgjjjsh30m6Dq2/Z3Y2PWCDksIM0' +
'W4TcEu+bH2FHTHjsC43GlDIPp3K/f6GlVBioxfhELEKeX/2NnsG6N0dznDRwIQ33CpzubgOzV5vYjB7jUYhOMJlLdfM5bPAOynxs' +
'SDdDjFwCAe0XsCDkSsTZxDobNIdb1hymYcC9CQ6JYGyT9f9UXhkm7DQcp4I9TCGkerUFaIw0pCm86cotowlr2/gaLHLY32LgLqBJ' +
'qCrfcmnqpiKYf61ciPx5vhdAdrU0oI4tFwAbMNf8ZDqEwO5TCtsp3a1l/fcz2P/YiUhTWJFAQIqLD4ep3c8A5wkgFmg6ybEMcNRw' +
'6QMdThX4H7f6hoAcsP+XuXfbkRvLEsXe9RVbI3THJRlMknHNSGUVsiWVSj4qSZOpquqanEQPg2REUMkgo0hGKiJVGhgY2AYMG36w' +
'nwwD5/QM4HYPME89T+fFD/kn8wXnE4y11r6SjMxUTx8cF7qVjM29N/dl7XXfa7mW1zwdeaYs7kZx+y9F4Bd8LKehv0AAOfeDPJ7f' +
'/ksQZ1MNsNAEKxxd1gITu+DtYQ27bZf12HJ9uPK3364JGSBIHLhgUyfz0TUJi+D2y7/5+vYfV3Hqs+ebdeKzl3Hul7d/ymNzGSaF' +
'vGqOdPb2X/IAuLN0wxEHgk4Ysb93PUfSjGkFm+NCYK8VzHIKN8pDn51u8gxcuqr4G4gnots+zsqxqFMEb4HDqS5Uwkl77DrGwEGF' +
'0Ghk4LaXx0EWLCOKzUZQJ+dQRnmApniEEkrp2iauhHaL51iAYIC9PIJMRuALahs5M0AcacGdfXDMDcrWMRrCfoSrWoYEQeqwTRpG' +
'8zjFGCrCUV8G74vn7cc/Kt/jeN7+Ebn0H5G5LN5EH0EuqZbZ11GO6SiB+XaNYIbAS6P/KrpLoYZHGQNftlN/FXU+wW0L6RD84wUU' +
'Xh6zz+QpGSlfYTl0SJyixVyOi2/S9lzV47OeVyQ/UA4/wjtYMloJj/gJh2R9+3vgfoEN8kO/gyQXPMeAucBVB6OnH0MQA+7zBYuF' +
'n37ZbhFbDjppuAkpSitM+l2vgWWn9wAZsoo8iNW2ipuvvcH6L9JotQNVP4iqtU0EiYtvGiSlQCt1kkThFC0gTMukgK6oAE+vnkMY' +
'DOitJfjQno+cXAu6aBEv2wuJIaKyGTEZvWvgMKAIWwNN72WCoFPNFVHXXsBJK5WWnFD1EqRSvuhigbV6JWB/qhkhSu0VEqVSsQ/Y' +
'rVcgaoM4EKKDxAcE1EOY5DXzIOv5iAxaU/cRSJ0w66Lkk6a9ehVO0aT8iDF01zhNF5jMAp7PpkdDy3QY5+s0Zbf/mC4AeUWEtfxy' +
'4yesDTFjtuh2sEFyiepPuF37W/oKPv/En4t1FIVTxzrs6twuGP1CXyMErL3eHkKQs41/Hd8AJFO3fCveT13bsVj9P7D0ERsnL+6B' +
'TyGq4dxC3NQLRSBF8mdiuJffxiWm9GjuFatM68xaGBXAHLPb/5yUoPtFpi2U9xXnm3wHncLf9w29H3YZh5mp5KkoqjD6boJnD9Hk' +
'qJjnsRgvByhYhdGeVRAwN1VqaWRbsH3hf8TBlB/jVD5wIFA3PDkIskOWcEqHgEbkDUjCAlA+doj4HVqD9JXDMsLc4xwyoyj4cYSo' +
'qJ5ecI4VSvje8rQq1z71wuR9UVwm9FjGIfMJfrMxf79NQ/xNh8vsQ00KatBsHIvReZlCuhk4MFpUMH+1bl9bvjVTWPmaPWU++5r5' +
'bAp52r5iM/Y1m7Epu0YztboRGID5W+SFe9lunbdUqoS2mdtN3Dj79a/ZNUbf5UneXKNHuhItel1Tr2uOPFXXa03ntra3FVXb12wt' +
'yKTeN9fEi84j6pyX6r1j1OBI6MYek58BdAsX4y4uzSX4mOWh6LKgLosoOYdivU8MUgFJT6Cfoml42NMroy/eueylgLZgtG1oznU5' +
'ZvY7sZxaGgQYX4kEsCFg12Oel265hi0ysiWA2kKMbU7zJE0GzFLnCh4/bs+hl3kbXX1qrIFIoaEPHmjnCsZu8he2pKltSpDX1J9T' +
'6SuMi7Ltby1/Z8221mzHxxxuT/xtb7a1WLg78Xe92U4uK7rPFD/nZTvcdsPtQbjrhjsT0v0kvo70rz5+HFHUL4jGExLA8FUzYO5M' +
'bySORGTntUMBZfxYwOOUuZMunC/BCkXzKAasDKxmGaFvQ6bUStYebZIZLWKTF2V7a+0sdP+zUgsplQWRsS3wH5SwwzcYG5DNgvNP' +
'8455j75NYNFhqe4M5lr0HERx0k4PPbp1g1s7v+v71st2683bs+9OX//um9+2TPAx8j3i1UjVUV4dOLwnyNwz8tpY8gd/G/XuUY5t' +
'0R2UOmhaP171YeOo9rV3AMXSv4raqXkW/TA8h3L+LfGpT+ILqdmfeWSWcdmOrHC1sEjFa4VbK9xx7yxI0kjAj7xrO1wtEFBr06gy' +
'tNUuf/nFscLdL7842lByuF9YlDbR1IODSl5PvPXFh2PNszyIjIyKzQcXw3Uda3GEsCEDb1TWY+3Ivkqz4OosKuKipEA4FMLfvgL7' +
'Rhv/iqhZ4fYw7F7x1zv+eqde7+g1Wly5eqFAJXoBkiOxkO3g9k9rEJlXPjoWgw2Vwr4k/u0fuDcW19mmgg1UElN6hnlpEUZyK9oG' +
'ySZUy5BtgO29uLQYpFAAS5WgcjxLDd5yj0+c4/gp1BD32yE3jTKNAS2Etzz9DG47GQr593DrBRyAMSst41TEfo/nbUS6kb21Intn' +
'ba0duK7l7IDwX9cedGCgdIkvkpfoOFbMNqWZlydLytdxGrW3rrVzra1n7Tw6GFouuKTkxBYfhb8WZIGDN7/8QlWkfYtoeK38KzYw' +
'AoPQSxzmJ7Yui+nFp+0UhjHduZ+tT9tpe+sebL3OoWftpu2de7CD5543QFSNNWC40533+dJ6VOFYAc1NbXdksZW/fS1/kCs2HXw2' +
'305NPKTF6C6bLBYQ9law1cJaARcQIfII5LUpFFjqUAUx6EsMnU0MA/j8cCmJAiKIgjN2wo6GRImoHko9wvlSFPykFyBWFzbForSF' +
'QMNOmGvzvoU0olUD+UF+HIUJ7aUQB7CPEX3G//he1kc23/glpiJCIv2lj4edfnzm5yHoG8WjboXFCr9Joih8TzXouVblGazys5D3' +
'Qj9EJRPt79KA9AKKx8PACJJx5GcgDlF9VJS2kIQJx4pf4CcVHhsgcKyfxzgUEFe310qjEYqHpK0jhUrDFUQD4qCuMC21w7KRTbUY' +
'KC4ErGHkpCyHXFwkpQjQOmyPhk73vAPGAQjIhZGr0hD1j1x9a4GFQeghUbks3T3Jkxfgun00ZAdsOOzCVzrd82PtIJxB9o22qNtT' +
'5R3WVTkeXYuFZXfYOa4coYMTFpZAcfr2iB0wzx7QN2SII6A0a3DKDnb4tIPbQiMaAg+OWPBQpgw90YMtO+BMVVa0tW91unJoJNju' +
'psFO1C3idE9dES6A9937gr579/f9iLHLfQePX8buWMB2yCOz9ygCbwwVn3qDh55KfoiQm9YLerArsqrB1tTamRQOGY5ncOtVp3PB' +
'1gp2mrtIlp7FqcwB6s+KdvjMBJ2nzBt1zzW6qDd+TwEx9S8AGFw4l/ZWPiFl7Q/0ToZDroo0/qv348p+3D39qLXhU0HHZxhYdUFM' +
'ZGX3eVPYKGDiAIGDZsQWepGDA+l3qGx2pZ8uMMBcgqZCYXdGqxNTcW7hZmzC7XlKHcPPCRykXjuyd71g1zlsh89++cXtWKzkvNq2' +
'F2xlMQ+gRTxlubXKndV3lKcqhWElSRNB8+kJG3S41CRWsvVk1p9M5vOWNbQ8x7Hs/tDqd+Ts25ElZFlYUIu7L+DHOgKlm0iRm3cF' +
'TtTppQTYeN7Wy78yw5ntR6MWOj15A0fDLIjS4NxJzhIQ0doG7pKCN3NWitcUYU4+VUg5bLry5WZcW7/Em4hrvC6Fvh9CS2g29uyR' +
'oPoIJ/wVgYmQsPi4ekde99xq/Zf/+L/8v+zs9PZ//Ru6Df/Di9ffvn3cslpP/CjyHadlebSXPGodzan1ZBzM+gOvZeV0gQR3U/Q8' +
'go5Vew/gwYJ969uTvdXn88iZeC3LdQgCoLZHJAAlM9ceSEQPwtIJUyAxRmmJLyzP9qqsQ5EVc/wW2dwwr0nVsgykD7jOExco/3/N' +
'bG8ICgPbVbAMOSnhdnYVeofDycybt6yR5Q752AdEQXM/vgFnZxELURw/ftqUjMhhGk/X2t52Dr2BY+ERXNs7/KUnlzFg/b2mwNQA' +
'XjJ3FYCX5V8K8KO/GMBrfKc9MO8umG/7Bjzrmtp7gPp/Zm/fPMfLna9f/PDq9P3tPyBQD8LQidyW5R41AbXj+EHgNgP1BKF05kWz' +
'udeyvIHVH5hA3QSYo7sBk4Mlx5185y2+59ZIOujfBSUjA0pG+6HkXPkB6JziPkbi38vJP9ZYda7ZqBM7/lpjIVQpxQVtVwq4yPk1' +
's+FwGi/hFpXGiZgNn54wDMkrpW0RCaf6QXuoQm4L2lU58D3SISLSGnpDr4WX5IlqeRwa1LapgTxf89x6XVvSMMfqcTTHxNWd6r5J' +
'04N2tlFKq5xrLKucaSXQ2e7w+EHCwR0nezLsnt95uM0v06FVphM6sg3nxLW9LowPEOZ+Nw4yYN2P5Tme5kpU9jVz2ZT1O3WsPZ+H' +
'wwHxHCPYPdo8vPtGPiIUOzhXIUTvOIiToXYOJ8O9xxB9PnQs/VETbrru4FgV1zE3Fta3WIjptjv5d++x6zl/xiajRWzv/nIm+F5E' +
'KDSQBpfNB6YUkBJh9tSCh9pOhBYSS9hHDHdZxgkahsFAvJftvWNnXU9Hsa63H8WKbQ1LKV2HJWcsHIvZzlCsaVgiRqqFB0XNg6aS' +
'EFsg7VCoMnz1/BzzVn96gOaomsS6asAyzemaHR3vPYZRAYHcyHssj8Bov94k2WEZJdEaT2gSr2Jw7u2Ia5BtOSZh49Pu26VIbKSk' +
'jxstIE+0Ew8/dQ7D0mLuyHEQ33IsKVVhoErADnuyrEGNMJKKUW2t1vbWWKq1vVOnDDVmcMg+KZUZHUStwnu+f4aG7bNUFaEdquom' +
'0qmpayjJLUaGk61Mn5FOVZppalJzE+k08oVNTQ1Pkk4To9DUqu5t0mmgVU0tDceTjokRH6og465qd2vGlnFJXsrygn9bU7Wbx66K' +
'HhdZEiopAf0QV3hv3HY9UacofcWgkJ5Spnrn7b9mfRAgOgamJO8FQpUmVwGaKks2leSJTVnrSRAd9cNJS712PTZlIxKVBlJUiuf8' +
'2x3JGYveRyPijP/hf2PPTs/eA2v8/dnp81NkiwUldMcdeQ5gek9ZH2/iK00slptYpaaorcxVeGqYHLsY19iR43rLnr84f//qzVv2' +
'4rfvXr99/up7HFzkT5x50LLcieLZFRH3Z4PxDN72QXlZW1WtfQPPXucIuBDqAQ2pC6FeZy8HAzYHvNgt9Y8RIRWT3l5ElyLgtCS9' +
'qPGiCVgRt+ruI5UZx6ZArzKiV+rSRjvjqhm378APUt+4/WaKBScEDAb8gOj2A9oqwnbKqPCUDSvEv9HgQFsPbxRDoCTJ5kUSUIFL' +
'0RtzKe6f/x/27Nvbf3jLzk6ffXv6/C2HVX92VBHhaAXh3dgZ9OGdCQzi/SQcRaN+y/JGVn9EoDBoqCa7GVjehIPBSAOD/l6B7wjX' +
'rbKxR5Kj2r+fyNJkFm2gRVtnjT1dArxju4/07T7au93chZ8YnUZDtCBnT2ux/dsmLvzqRNTt2s7YcHnl3miuw07Y2PlV1Rdf6K0I' +
'TnTnrAakqMlYoBiacGxHm1ZDcR6Xy/7Lf/zn/529fPv63QtMTXT7f569Enhu4k+cluUSIyaZPtIqktsxSGT9+toJYqot3v18dsiB' +
'HeV6FnKAR+mehQ+0tc+iZZyGaI5GgioF9b2wFM/bGZmZNQNz1qmHVMZo4QBEeB6zHf7a9fiZ5DmVwCkb6FyGA8xwgIdhqGoUMeTr' +
'Uup5rLnrQU3gxkOlPqO+vgLQQFEcfj2FbOzdc3Tkgo6esuGke97h0xZW42iaWdRgSs0+a9kD0EJN1esiCn9RZLkW99Twy/Nt6rLH' +
'ZvQkglbX9E7gMahw2mqD6You7NEQMYk9GIIK4JLcVmGr9e+jVsWxBg37NpOiqzTSQw/21sI/u5476J5bMxt2Cf7lBVKbJcI44MHR' +
'qmn6qrHleQanwMQgZ3akUMzMpuMAU7uIL8WRAH+N0AK3jHAfaqErKffwWnJBieukpTSsuH2j5Dma6zRVbUWRYmmYty9lq2aNETdH' +
'qRdfMXvY2aP+iefKqYwuupi+kLJUSRu8yLJdrkOgGzC5v47D238pinjFZc17VEkjy3OVAaSyynRZw8TfRWmjE62hF4ABNF6dUBbb' +
'mlE48nNdISAw8HBEfAkly7jjHJGLoL21fHtn8daok4sRLAEoVfmxdnbhy3cpF8jLlqBFzJZ+gYeUulcOoYBA7oXuqslMsso4Mxup' +
'rBon2O1Avw0xTsRh9fS4A8s4D7X0uVXtqDYJ1I7CzHBEMhI31LiILykS9yfVIRUfs1ke+VfHPIA2Nd2L4jVUIcUHwAl8WgJBzOdB' +
'MAtUCjyCPTF3eD+fgDp8UkcPGs+B6krCBG1OLTqHIHm0ObXAXzLCt0T3OMOOnkVknmfkeACT45bor+nnhV7Ycy9Bu3tcnSu0t7cW' +
'/uGTxI+ACRb/ajOf+KNhdeaVypzjn3l7VkAwGNVvjISV4X9gZ6+evX327Yv3yGmcfn/29uzU5FKHxnpiD7SmfbWovH9aWDCWtcWX' +
'cHGVORU1xHO4o57sPsmz0OsdV/TGGdy2MTwFJV5GnoDfOReyPL+lqSMPGaMkTstMBnn+c5RUJhcpdSPmbRkk/9qg+C20jiHGN+kT' +
'qpdpqh0Fm5L3wkWdpk5ql2/29mJy0A/Sxeztq8JR3qud2duRpL1NXej3eu5aZYO0HFegCS5ntaMKKP1XASLuZtWwJQBTEsKqdIJU' +
'cEr151ii+EDpX7jz26Ci6oMJDHXhB2/xOXru2orOtG53nEx00YMkDrZtHYhBtFj7oHUgPtkddQ5av2LPT9+87bR0EWdisHKic8+p' +
'MgnuiEwWSjD9vFd3JqIHtdWNufu8yqCmVFMGD5R17vS+CuzCF6mKAptS95wm66UPLJc34VXKPLuKziFoDwTreTIOBuF83jpmgQ0R' +
'wX+EMMdghxZdzqJFnL7zyyW42gW2nwdc4lb+VY41sr0jfE29Nw/B1a2d5YlzXD71jkvDxumj8ktzRmNlF+Ht3atj03HGdCrzDXcv' +
'9KAxPcn0CsqdJ8kKPeKFrpjHu7Y8oIPMbQcMT6KWbtY/CsOZFu0IkhMAMy2NYiNQTTpVTsZFO296VWgWXuV8Hx/Su0cin4q+A7KQ' +
'9uGgXaJyojsHgDhol6idgF+eDapI4N5pb2RDmELbSEMPucxwmhCUO11u6KYfqdPV1B8IN33g7qjomQ+w3MLA6C1zDQrvxDkuvKej' +
'48KrLEEBMOCzA1Z4Xdd2BuN7FgICWL3P2uX2QLkB+p3uGGZf7g6Uvx8Vai1hjA0t3WFTUyjV2upwLtaxCh6DoTf2RTCsxoNEjlxH' +
'3XP9COkbVO0yGoUBLPpdXfY8G2ZQ7vhD3x7s+8BnPKU5RI/Po3aFICF+Iq5AYSelYqy6NFjYIBU6Sh0X3ekgia0e5iFZuc2hVOJN' +
'ng/Yr/DdQ9FLp12epTTqJEn2ZfST1AdXMB9vKa1ufw837Jknw+eIEyEmdXXiHF89TY+vNDjWJ0+/VZKKyAbM1b7qtdOe2zn0Ol23' +
'DwAXISpvo0PjAarZteZ5hs7OeishizeBybwfDefDVhVcVQWuz68eXtfmlGTveQN5y8YTfRYFZYdpP9roY9YDaHaBdXfBmcfTTg0y' +
'TQBuzXXrOKp2zuozFRNpHDM/Eo7lWIQO95yyyiFQXiL3nA6yqf27STc5frnOpImKNyLSBxFR6fNQpaE11mB4vAfHO85s7g/rYOIK' +
'KLmDPcgtv2dPhpZ/YIN4VtvL2igme4cROXNv7tZJDaC3B44Dh9EwisOuvD0twjdRtOnA8NWdNbAcB6CE6uYWmzWwG/xl81TdZuTu' +
'OJOj8Uwidw4FBvKgW6HHCiPghw5cezjuNK3EI4NGOhZwueedY0X8APwmZlFPlvHWqDNQS2vSJ+Pc3HtivtnkO35gNNmgyUlj/1na' +
'T1l4fxolMZcY8x8ecbOvOx4MyOzLDVF3rB9A05rwdtwTw+Z4GHAYP8xHeJj7db7ri2juW4pVXb0po0txTF2pSilFg4wiVwkGJ0VB' +
'ClV8ot2hVjboagxjlGC1Yn9TYCAXQ8cgVA9SZISdquXDpi8G5VZdcwtUHBHays4+7UXNs6MiMjWqKkyVR8dkYx7gLKEj9gepMTo6' +
'ZO/3ruDxF7OiWSxES1EeL77HG0m0bCLcy/GjH3lkUj08qOZeSjcpVfM7ooPidVfhRmXcSa9cZa3ccTyWI8QgMzTAWuQZGGmlUB9y' +
'TVdmDh7r3zf2Bq3b3Xdy75gIaFzqM6EgOdWp8LraXO6YB1S+fyKmwufPnMUzGUSLjpoK5QMzCLS3ZmBZChmMunyjm3uGrbzMqljJ' +
'atDg3Kv+0xzBxARxUHjj+YDZzqjL69R7rIXdwQAQFAUCQ4Vht5zDa+jctXloMXIihNARh7yl5VhuhxjwB5wQ6NTYk+cqCCpuih5G' +
'CXYl1N/Xt0VBkuroPmgyKId+roU7nxy5yDz+qY6hkb3vfGpgWODSPe/S63z63HQL+vjRo4dHgKLY9UhkpkVZu28s9qyIyqmeR9O8' +
'Cqpuj1ZvhGIA4C8L5/vDq/dnr968gCRrz0/Z67f/3SmGZHv/9vnbc/b2nL17cXb+9s3pyxdvztkLHum3McDvGaTBWvlskd/+HqPR' +
'U7bLDmSPAoodrdhff3/6+q+/f3HGZlkaBZj2Ce9FC2KOtz4zCkAe8sxvELUU4+z5Ik0TlFj4LysyDAnXsVi8gKBPt/9JhA4GbvYt' +
'+85PeAzV0+9evfn2LXtx/uzt629fPX8LcWsxLByG3c06U/YGfIEw400QrUuZ6imMVMo5qPIINygAJxTK64btYIoYSC9brXM/P+Rx' +
'nA7fxVubvSggbCWPf1zc/mnKw/zZMjixDFy/jtLzZbZ+jrlEWNvnIYv/KZNxku0PBYbPxbXyJQBRGqlI5AxkMiFJRwUh9tnbs1cv' +
'X705fS2DEONeU0I1BYzrPLr9Q2bxvCTVObFIvICUVVz54K8YJtATo+QCpmfzeM+QrSvw02u/YD9Gs5evKdItT54ox1qUgLHbURFA' +
'uheMmywHxVt7zyFYJKmdfbxxKAAFokWWGOMTHDj5APo2K3iGBB5slT7fzjZw3ThLKYh+4Mc5BKWjD8Mb+trL1yySIwij6yy5pmRf' +
'pPX2nquwzjKONazo3E8SyI7IIA3o6vb3ZRxQeEYESQZ9YIhEgIwEo5aLVUxl8GstyjWPpwf4FjppP+FVRA6xIoJgwAQndLQOUZLD' +
'VGmAvSKM5znbxElofyg6U2CTsSsBlZAx4vaPBCo8JGiURIUF+wTQpjITQTEt6NrHpG9Rgptkgi6duldv3r94eXZ6+z/BEWlrnyeg' +
'yKsxwO0PhaUSFki8hTGoYY0htvBmJV+wBBO9rW//VMBop2KnArgGp2KIA60pbMiE/U2cROe7NGivQWD9kMVp+/zsmdWSVe0PRatj' +
'tTblfKKsuxifXVWJUwyvUbRbiGJbB614jcEHy2WefcT0MC+A5rRVt7hNWu2v9M7TD1EAdM+2bXbAWmJyf5u22AEHqQPW+ttUb/+3' +
'qVlNfamp6iFkUfmKBL32eYQ5XUFfQtHWBdzCiQRP8BRugSaRuAmaVXYWOvEh/2kQ5dgGLQZ/7zoF5q1jSbyQeBnPwsovmM+yHGIX' +
'B5jf7vaPPOKd3UEwkSTmO3b+4uX3Z6dvnr9FSjPFD6z9EO8eC9jmkdJFxPMXf/39q3enz09xdiI1Ag/nRUFTwaIBPjKIN2FqfPyo' +
'+uDJMCKKvpxexekCT+r7HHMePnv75ptXL8GCkhN9x7PRKuJF6pcbMJy2cRShgFoKPk+BfGm8FsPXaz/IygiQJkRWYS3IStpibTEn' +
'WjGL5RAQHv1qFojd/2qDJ3OzgvgI2aakMOL88a86cCAgsAhgw+L2TxaEOI63hGzeAEX1RfQR4J9oxcT0z9/+zas3355abAEkNrLY' +
'PNmUG5Fxeh2BMCkI6Nnpm//w6s3LKfN1CstTgLRn4bs8m+PZRWCSSmlfBou//T3sBXSFyAOiLmO+SBLnJSIPOR3D7F+Y4jWMS6zA' +
'swQITIQB+AFdMY1IIvlO/Y7NvoNcoIBwID3Gd9B3O1harPjY4Ssk0DnmE4BwtBB6hX334vy7twwZmTJjnxZRNv20zgorzXKIZ/PZ' +
'YldxGn5GbIpzxq6nlJQAArQnoELHzJYES0JBYQH2ppjkNBE58SDL1xmPPq31iaD/d5zT1FI6/MCP+nN7pc/q+O8Q/rMCBwhzgYBG' +
'GCzZX0eHH+N08Rr/PTv089UhXEM6XCTZx0MKWc9rRise2Dv3IWMMP3hyssCWA0kU9HcFK0eRqWGrKCBSjhGRENnAiZ3x+3ZrSlJw' +
'+6d8FoOy0S8AKvIIIp4p8geR2SFaJwHddwQTyFkgw3D7pxCjuQP7EkNmTM5O0Pf9oojKomPhSfRZefvHQGSMENSPrx52fKjvIHsZ' +
'UV6bMo8Pf9744eEs2x4Wa0j6ehjsEtSJZkHpH5abWXQIjuGH88gvl5DQNNncsDCeQ9z+A/JL2ABVP2B5DAuKaQGi/L64wihGEb7h' +
'YVEV1pmyFrJf6whiFx92tZ/sFwMd/SIwC/kDQkZkmTPLCMWJqZX/6t/+r/+b9Z//FfCuZQb8AsSrE2m+Q86XY1fAypyh9pW6Q8nn' +
'sMt6lf9gs6OiXmzcn4m2Z4tZexltpfAH9uPzEh3ulxFG80IPsvl8rjL7FYiHT8u20yEV3ROpnWMXruVa7qWqKuNIYUiIAlXNQCsh' +
'lsYB/IPPHjx79NyH576MggKGs7WfF9GrtGwX3G8PIlW4IzmiuHjjv2mnnaZhiJJ2O/3qK3fU+bU3HHYOveHQYlg0MUpS+ePSDOK4' +
'mH0bbdu5tQB3SD2Z5bJ9DQHldCdWx9JMfdAt+dWDAaV93YUPdMwEP+2Wg/yDXWZ88d1RR/go9jwzyhCt37Kdd/DPgv7MOjyY2vwr' +
'F1QKeQRhreZPXWCnN0hoALlAxvBNGtJNQDitcQrXJ5H5zSndlQ4heGQAEiw2lzACQrsGOmIT5qDflpGxxYoFF87lQdvtwd9Otz3v' +
'wdYFsPlY6OqFHi/0RKEeflPrD/0NLlz+17vszjvGZq3iLYzs1IJh/sZiSlXpG0M/hWSHRslvGr7o4wxmF85lz8dJlBbzcQKzCxfK' +
'XFHmYZkHZTAFddutdgoXUbaKSpAqkug6MrBqtS5iYAOTAhoFPKkLJCSDzLItSOS3v8d8YSv2NyxiP6FEGcZFkLF2ka0gWB4ETo5A' +
'gguyNKIsC7sE6D2G3ft7xzaA4GWUtcmZtbDXWUHXFOhnmuX6zyBL+M/Pj15Gmb3OszIDL2twr9eVTb41s4JKaLrN9kQussU2uxO5' +
'vBbb3JzIhRWI4Xp7Eqj617uTQNW/vjkJqvXT7clm172+6W1uutc7i6W7E3ja9jbb7vWNxdKbE3ja9aDW9rgxWmK67abbg3TXTXcH' +
'6U03vZHQH0LYkKh3ZDjHlXksomKH0QIS5lIY9gwLIGxzlPudKbFZ0lhCq8iBktYIKGsC7jmwzPDJC1zBy7r38Fro3KJkDrtFtyvW' +
'sEZrWJo1gOaxqpJmOVVJt4chLAr+e3MY6pWCLKFKQZbgasNfl//l/eGFgePKtgMJr+97KHaeoKbMYwMgjvViVfuY1bqf4e0W2TuZ' +
'XIMbq9haxc4qbkSI0hsr30k4W25Piu2hZ7Hl7qTY4cPNSXFzKK99Bjf5iTS05jcQd9NihSgEA6soDHZ6zR2vudNrUthOnWC8w4CU' +
'N5rJfOuyE7btBjc567Fdt7jJLbajsuIGGJgdvDMoxgWag7duN9hBhZtuscstMgPvXIsFN6wHbwv+Ntjll8L8h3jw5F27t9xaveXO' +
'6i1vAA+evGsbBQEVyN8hb8ILxGJFWk9Yj81VT1SwkD3R76XqiXeE+w2w0o6subWwliYk4JuZ5QMoiDdGqzlCz6KhlW9F1lKBkNFq' +
'CS008NJbzay5FclWNcAjjrQR9vKtle8A5HhE2mhhUVJNvIAZwT0r+Beuf3nHeLURffbw7y+/sCNuWGaaZRlfVjyU1o5ATO9edWPk' +
'hEFP5Gql7fjA7dAb6f9G3X44cY4/PC2ixfGHiv9b6aD3pejiwyGMn5WuUdr+AB1Dc63lO3011lapLmNcBNuDfNuVZ2Ld6cpDU3aU' +
'wjPYHeQ79WoNQHhzkN/UW8Jz2bk8piQOqHiVe/euvXasEg4iPbn05OpPeHYlRMioLNVdBqKoT8q11p6Vu1buaZsb+OumvXXU/cCT' +
'tQd0au0i6gx38NvF34BCwxv47eFvRawSdTe9enXwILzphjfqAmG4PTxJovQYYuryhxt6EId9a0TWw6z1NjgiXLiWYzlwDePCsVzL' +
'kV/fbE/CXdffwrDCG3hwiSTTD+eyF27pNZJm+uFe9qiR1k9iTGKz7W62B5tdd7M72Nx0N2ISbLM9PNkkx2yz439v8K8i9OGuu7mB' +
'oWx2SOrhaQuD2NwgsYenHXx+szXOTxOg/7lgDu3+2gTy3Crl6RHADqT2IO+2NRCHWWtw273edqo2J6DNtVY7s9WuoZVXb3Vjtrrp' +
'cBdGflbUSflrgOicHwf5w6UfHkC5+aN6ajCTp78uUAikpCq//jXLXQAvB0KoSTK+dusfUJ9+QJ9eQ59eZWjGoFWfDecaFAgP4Bsk' +
'x1CeXGCVgwJqXQKxpIIeFQhAzaH4oOC9wSVRKOhpBXPe0ApuDgoouFIFvYJ6kjMsrbmV13mi0sqtq6biKytpKk6seZX8wYuZlasX' +
'evFV00dnVtL0USCTyX4yCUoa48RkcVoWon9Enx+wiERqk+pRZXlbjG7ckZixS3hXcIGViccDQFI5/o8HhebIeAJpOqEOqiEIqr7m' +
'f6cq45Lk5auVdQ8hDbW4xx9qgwQ0o44ZsQlirB8ukQCoX67xy5OjVxMYW2zYtLA5hUutQ/CZXNx54muxgstC3i6vLPOJ51VYi9LA' +
'gvGh5/GQTCLCN3QN5CPQfNfLTvcMGFCk2ToCOrtsMK9PmxubDaGrS+m1xsNkkswEObnZhw0k1JxSlst5nPKA8Os8CuICbAnBBrOj' +
'sr+fsFWcsOvbP+ZlHETciZqAeDOL2uuy0Bd9ZPFtb1h4rmzU1x7F7zJeWx/BMxQuEAZXFQSy2p5gNSANZQwUAgKhs9WOF7tU7PLi' +
'G17sUbEHxRo7QT30eIfIUVDrHu9M1k3uDj9gsfX2pAd3vhOLrXcncAdcUl3/5GK1PVhvuzSt1e5gvRPPHAeutj3tfU9/L3qZQy1r' +
'tbNWNwe4MoTzRFmPykzEBOvpN+ImeIO8fgM6g3ezRhwFb64sv6kVbNtcvaq8mTVjTnh1pUZReeOrMQD4HHa57gUckChDrq6EYYfk' +
'FBRGoL7GAFsmwEHjvXKGJmTUWVBv0HDagZuJ72KF4mZWKDZYITlhSbxk0H7zXDudbr5tQAtQvq+Nu6eNS22qpL1Rv4aWNp4Xcd2s' +
'U3vOnRe4NY5M+BBiOeUpuiDJqya2RgVkxWOUU/LvFn/HTjQtHsQo9xOL/R0Yc8xXYL6cYcQs1k5v/3OQRNnhPM4oR+MPkAIXTVbC' +
'wkN2SCrEgZFJ0tdtgZAUaeXHWd6xK2lq4oT7P7UXFqTW/ghWKYstt6DtAEWHxcBKlCWZ0uZmCYPYHwWmPSwgpTqsL6n++8NgwG/8' +
'UF0UevW6edRhhplAxkParc26UMDroutUS4uIZ44Acj0xqikrhX5+hcYDr+/1vahlYQQvLAmOfM8btyz2McuoZBj1Q9dvNatdJKe+' +
'RBVKt4C1QSULPN2AmzWqd7rFJendZRdn7Vw1z7sFZhgiloFmiy7AcMuv1WGfHlUy5KlrbVO6+3cAl959UgSuKafmAQvyqAigui3I' +
'5nkDAFxjtlqge9A64dmNKMO0La4OoAEGtprpEj6wDhCQ/R2YKWzXsxgwz1AKkf0pnK2hLEjiPoW+g4enzB3gEzBjnyRlx3o+Xprq' +
's0PmDkSQvnevWJd5x2bFbZ9rPJ5dOJf6rYYEUrjAMsNo4JbXTtV0L/UrDmZN1f8CdILtZNvHxgTxZ23bHXfwrzMZ8oehIUzBsH/F' +
'PAhUkCVsyu0eQZZYzIWrThDvRXz+3St2yDxLa2OPIVCtow0Dll68B6hwOvKeYyEz/SJAwB7y/eIzSMADLSj99r0rBC6qbp/v3p0r' +
'JGsub0wZEpZiMKwuDs4Yz7aY0udH2ujQQiVGp76Op6dHXWJH9Okes90B79gdkWymOCxpCK2dhXWUhpgpHPzz0FdAOx1wGspsnam1' +
'Q4/imQDsnj1CyBYfWAhefDbDMc9mOODZDNluDUKMvxoY2BMwOfYtuDVeOyKzIqYjAg9P2QQf6idkhrdLoc4hm+w7IQsUby5wnPrO' +
'zwq+obSROAF9vyvvlze1PDp39emN7+4T3zf0qTbbdvABoMZi42bAQbA2dwARLgxa9DKu/B1UQXEhmPD2u3bP9ixmjyeExN61bW9g' +
'MfuI/4Zu3b0grUZE5JGPw+uoQTniQBxV/g6ot0ToD+mexqdH+hbC6CBNUc/uy+E5MFzHk8NzBp7+AETOYkd7pupCX66ca88eDKBk' +
'qCYr5urJuSIBkodGHhYNuQ8Ech+wp+wIHxpw+7yPyH0AkGti859Bu2iPPdbFWvQv+s7Ts8V+hhtq9tGEv+sxu69XriJvJMs/b1mX' +
'Ccr8847/4Mh8JPDVHlw+uAeX25C9hr5vH1lagyoi/6zhliXhFnuCEDdoRC5LAu0lB22FXPhIjb8PRS5LgVyWArksm5DLEpHLsgm5' +
'wHYMahhmWcUGS4VB4NAtq9ig+r4Bw9zRZ//uLvt34BfvyxBMZRcEghFneVx7GNyHGjSMIGBvOKw+9Cs44ZHECxUGEW596wxiEnEP' +
'9z7Pe4tJ2OkKGWuv1TW7Q5QSouLnTZTLpMcapAQhQErPPcanp3hzIggNWMFq+Q1cGQ1jgP+BbsMJ8JbwcqtvUZDfaFsU4O3h5U7f' +
'Y72GOhJwlINgi03k+vGPOuIg9DmWH/b5InqwvsDZWzDMh3eHGMflgNLnvQ0EuvYmEnC+vFePb7nHN1oQqr5gZYwuJeTc1+2wCoaK' +
'VO0Hx8DMOKVW3nU7zZsGfExNAReY94Ubu6n039TNnolp09D/eua06NwqUukMkbyNFK3sYzh1jVZqf4lSUiydxlMG989niR9Gxkkz' +
'U1UH/ixjAfphQyJyelmwbJ0VcArbyyyPb4BnT3Thq2OkUcLwnyBl8SQE9sCzWIlhQHmpA6VH/Nb1BRBxt+63wdpF2NEYCEX34Qtd' +
'YKGBBobUt/6bVotquUR1VTWtwNE2EFmZoc4t6MToqGNCXm0snjkU8ZO2WhtLdSh6vUeNGN6d1Lk9QVsBK4nFGGJXGosgVsV4cWN+' +
'pY74FbKBaFKTSng7CZviq2OL9cSHxubKY0HlHc5srD8Q1EoiX/2Ao33AqX7AUR9wtA+MtL/6Jo5gjupL+wna+CF8t3bE9kSVl2es' +
'rw5SsMnBNxjirXJtHBKwAzb3460PV/PAU9tn7WtQ7KMbszxcFz2XshTef1ZoEXHXbReRxsTieEgWjy1mD0ZQfFTlvD0pk040qDM6' +
'NVuLYg++NQGBQ6JuQSuIVTE4T6gyMQ9WbeAu/F//AvCaMBnJvLj9Oi80MqVpBb6Sm8aWHSXk4NpICOBd9kcNEnDrSX88GEPceNAV' +
'7YGmhk7lOBv4JPOIi2FiRz1JCDmv3+e7JBbAPdLWFSZvj6EGpt2grC4AWRyGmsQnFJk4bPTsPv4ElN2T0tO4mV7pnSGECelOdkaF' +
'g4ne2UjrzBj2pLPvYFWTQ8iTtfLDCPR+KXiI+xYdL7oZ+cGn2yKgErHYIsKrMKQ8gfiDZuo/UJO+I4MgrgGMdzJUYiVNa6CVeDRP' +
'k4ho/+HsAVb7niTfoFm0h5pkDodojOT9UqwoWt/4cDTBuvVkFA58z2upE8MrNeCCtcVihQ1wIeHmNaiSYwpnL0nImuyvZHcVspkz' +
'EohgaDy0ngx8b+4OYBAWG1UOF/HRWXYlzao6H37FJTZ4ADacHmt8+JWPcWSO4BL4FchtLpDIoe3KwEDwBbK5vmvbg4HBm12h6GR7' +
'gDSOPIOf0145nQq/hWuOHWt4sPVk7A+HqESfmNgEz7pqY6/8tb74HfbJ8HzRl1eglyF6atU0gKOGD+m0HljtgYa0jjyFFlyJD8wH' +
'OlyGJK0jq/29cqx1J9Iyb0I09TxWHbtCSK6T6Yo6iqJo4h0chbgkVwxUxx2YCqR+M/knTuaoylzUD3gfUJRrO6obSV6qkK9lOMSx' +
'NeCranhWDWOtoxDwFd6lm/tBVPohWdquozjDPC/Qtj5rDxHOeKiQCRDB/kQbsNcxEIY3cwMXEEZ1+khTFVaC5Rto+jed66mun7G1' +
'fR1oxtrW9l1T2PSODDVApRtPAxF70gB7QoQVdG9U5SPg9khj1wZYDycdTR0/MtVP3miPGmrkdWrH/gLWEKAQCJvtDWgdgVsZYcGY' +
'CgaI7kdaFfyBzMukc2mwWg1Mi/m9Wu99VOvCP57s62Fd1ceF8+jjuRqJznAlVI6capcXFwBGru0AzbjA0bi2N8AfQOJc28HnEYxw' +
'NMJnZEJHl43s67rOvtp9wO7tApAoqkgHiMLh9pA9Fq9cfDVWrwiqC8K8BaHeqqAnzTtODZZQpTGu8o01tNYE+xycJ3ukh6q6XcFq' +
'T+pSBL838RoQpaFph5O5j11qiIhUk/cX8cJHCyxGkcBqFiv8dAHX8QJ/vbkBiztckcUa18hm1bESMouKo+mbpga10ANCSQPXcUcG' +
'StIZcjqhO41w0AqMuJrjSKg7RkNBMYE1a+7L27dBclD8z0SjZ6ZivGP2D0Cgf+JI+8JopG3YuDLcsaLD1B+y5XGm1lPvdqyvwsiw' +
'vYxM2jTUOGlgV5wBUqiezN1rdkxjFIh21NQxH3F/0NwzVOTHn7jbnu01nWbwpvqEyRiykpKXEWQpa0sFUU/04+TB2Q53DfKYM6iq' +
'K/pE63zHmbgyMkJVW0EmsJEieRJ3NtE80+K0qDJgfZ2hcUY6TfEqNMXVCFbriQvAH7QsBmLAEbdD4UGrHCs4RS7S9x71CUVYRrKZ' +
'WAUpYrtD8wNHe9GWN2gavWltFHRWPVTFvjo2HP0lutVWuqczBj152Din61Q5XdLctZ5EQTSEfHHMdSWjVsNdla/0XR3vTnSom1TV' +
'tqLA4wvuux6iM+6T2jyL/l+w/wZk35AFUSJ7fIHnTyTgXvk5RXMA3y0MvbCCUD9+6lssS5ZZHcX38ZgfDQ0cPx7UddD9in7HRklB' +
'wKKUBIsg9kgUxKenbERPVVGwwNgjWOeQDZUWii5iY+jHnu2N4H50UCLx72jKz3bPnshXrt2fdJoVoENDi1RRR1h4nbwiLGoqD2+C' +
'yhZ5JjlmcYUWRGBTXZOrL9C4QyAqtqBJScNxl5JUSNwhRNA3jdyeNLdBrxDsALUjRWO/yO5pOHGEcsDd3X6ZGhKNAfH6J7CTFwSt' +
'DpgEbG9CGeaPjmscH+wZKf+Qy9MwtnzjEd/ZoFDuSzJbV1vu7QGXQr0aWDRm1b2hXpQC70O+IVkhY2ZCRepoaLCqvhSau3ztazTT' +
'xLuVcRvQT8tOpifDUUCe1pFpB0zu1JT2dV5KY00Hk4rbQQ3C0bfAvUOf0a8zUVUt/LAyZLVOGpo3kde+wRtfcA0A1zlsYnuckef3' +
'nZZyazCVp1XE2LOHHioRXLW5bt+0jAqSBCH99ykPmrLMNmB0ytDtZ2hLyDAiBmftEz9fgGseZcLqRekij1J/Ea0a8QCpUxQegEm4' +
'mj7F3Yvfj0zRWOsTlfYjZf4ChxyXMJk8TsM99i1JKMqlIBT4hG4e8FQlFOUSg1S5cPawJmAPZ3hsVEGPHGeEbh9g/oNGPTIxlEt0' +
'xnE9jEDpTvhbPDzHDewqdKZZ2ZamJ46iKBON31HR8GCA5FlTkTXYtOIpYRI7AZbStDDRGCLdDEwqG11Ulyu6yMWK4hOuKDxVV3SR' +
'+1APK+11y6vYUjzDSg49aGZyfdS6VrZWrWqerLDnSqWHLZut5kR8PakgdKo284H+oFvNKyi2J60rgn3r61L5sFN5uM88WAuPqp1r' +
'fAfmi5Ju6eTXPjdaCJPgMbi8rDDa4zpagNYwjyCSp7/ft9k85wNuBtTZOE3tdzTcJwc7w06j+53tVViI4aBCmSWRGTSoWfZZ1ElN' +
'hLYSgT5QP3VkoA8pRbgVtUrN8VDH2SSzOho75SG0DDWdxdGXroNQzmqUYDDS9CIGVviipZAuIGothGluPDJWY99i1PC9o3lbck24' +
'3aD8RZJo6EE5r+oXPoZf4mkW91IUtcYkbXujB35kj4hpIr9Bk/LiXi82acImLxQwfYIjCiyHLPI8LJLnRPdYAczCf9sONu0PdOVi' +
'3Xu19cTzHd+dtPagGJiAGs0YP6KpldSoJuhHc5f1ZHIf9tEyoumIB8Jxgv1hHnNVDdVheVb4h4mf++kH//A6ysMIvBQwdRq/mqUb' +
'UH39OqVGcnxBceAB7H4jfKxSHL/00E0PAksS0REnwpdXLOmgsS5Wpn/BhV9Qp3X2sS1v9PslrD6cCqrscphvMvz5a2FpHQ4bfFAr' +
'xj+6LzJ7liUFyDUXmHPR8Wctkg382cDBx9HR3PGjFl8P0aJBYsoDuC7gaVhbKutx7hTxKke+ZohV4YEdsHGnwfL4SIVqvtMCORAW' +
'ZybNkGiJgNGMqlcRUOLbL+6RNrP0IUojhAMkjXFYydWlLZ4GKAaw5B8IVvIPACpDeBB3h/mk4pmEhfyD8ENBCQj0TobFF9+7KHfR' +
'mrk2KgFs5wiKsDWoguV72yFPKdOcD+Iw68kq/Y5+s0buVB7PBJOsVUZE17iin/doKh3hkKFYF02aUHZ5fBBuWjXEAnBz4dDVavHs' +
'as/CBdsU84f7tHzYzB1p/cEPV//xsB65CUq0kgSIcwx8eJeaQobEvGGDNUuqpwayPVdiOHXRXVMMNHRl2qtJ+17zrHdHxqSSRpEQ' +
'FEKOxgVMKvs3NIQeiSQe2lfvzs44Htrv/znLPtYwP2ZIvs6AyyzjAHw+gyzHqLMc1a9z/RBXL87Xr867o1oOvVKg9vhQovUKVu+W' +
'XZS43G4dl5cdC/av7N6FxPfhcNJANODwOE3xzjoMREejEC3soe4bVeMq9qmxeY0+HfKk426Kcy6ev+CUa4dcO+OVI+5WTAUV6DU6' +
'E0dcP+HVA35Pf/yEVw64g1N76OnWj7ZjqYPtyAWSLoWa8XwPe2WPR3SbtXbvUd5/HNxzosUYkKsHjYFzjwbj7h56d3SR7D+8RemD' +
'mw0/vpoFdmKhJ4uU6uyJ1aiZB3cx3aylVAt2fyBv/NpHw65SZniuriWsaxZqCr39XbnC6lp5ICFosN87qbFL0zfpnvtxUj3reBaK' +
'gMKDxgLBzWl0cKo4vphqAbvPR9Rj9pE2x7ql/t5dXUd+jkl+NTd9MuhgadXIIwEA8WqO15DbD216XLfsoP5SiWlwbdDRLauCeOKn' +
'dJWVDZzTtAZUwt46ssAXQ+t4UgP5+irD0jyGL+3RYGgDJF8asOtY1Yt+5mmuaxf6IwsurEnL6nAI/YgC/dh4dyoWLkBgswBzjy/v' +
'ylhvmAcOMgskd0c4CB1k8HGrZmpo8L9u0P9D+448HK44KTcV34vxvks0nzsNyjzjvI0nWo+D0V4PMeUI/bn5DKsuRxP9CDvDzh55' +
'do84q4Dd30ZN+HAA+FBHh0OrdrMUheUq7JqKLVCz8E4mAGmOxBTSOaKBlmp9DIeWPRpZUoc1mUAvlrKujUzzWrNXtTexkPYpf2ro' +
'xKl0MagyPZ3aiYSs2dLcZdlHCvGZisw7EJ+5jxPP2MfRn+H1ZHtjhUgn4/swaZPLk4ZKg125bIKIvonlPAvMcvLE6fBmen6gEXrd' +
'xOpSCL0T16vFigTv5Q+HrlSSF2vpqtw3pFO/68HF2y6ABV4E1hNZincgePpd7pzZxPUW6+b9B/Ae13neYv0yySAHVLF+CM/LvVpg' +
'JzXm12vmfanv6vWR0Z3ilt33NOzlGPA02HfNvJm2o6YU/1FX5cCFxml0ZNeBvBGYlv5qBbnB6ugFaOZYZ7c0kml4u1XRi0Kw+1gk' +
'wfcLmOyP6rtqD7+kw5FpwlPmIdVNZUf28lpep1kAGNzpGySw/Y7b1vQjXsUU+0QT6sj1NKrkPbSfxs29SjfBVRIV2vZqzLCjLQF/' +
'rsCklByGXn2DDB9Z4vVBaLiTRagRdmegE3aOdasnY1i9JFuNwLBnJfdP0PX+bGJ8lcbXUYEJ/6QT/NK/yv2Vca9blEGEuts/xkVP' +
'2KxBAw3mLs1Xhe+JIbz1K1NtQC+VZpULXZ2qp3SjoTQAZUYQPx0cB1VlRgAoPogPBzIQmBlLoLLa6m6K3+nqzgjqZor2Yp9z0nBf' +
'FJrPVZ8zY7Uaj0b1cudd26kOiEI27kgDTJ3h5GA4GpkhNxK6OdXoRNvYmaAzQ5MdH06q4rbZsei1B9euNQg35NkqYCux1uhKmpKB' +
'mdS4L9cCM6pTddfDhzsNyWqiwPXoQzLkoZoAs0ePl5SGIAgF8vYaiEmuIH046oEF9k0VDUZygjA31M/I62eSnPMuNT0U7uS4qqvR' +
'K3+xHm2g34LSdDnj+zUBLigNNdhr1ks1kyXYArUb/ZG+G1WHpgYJHu0dGK4N8gbN47SYStcbfx4nfghZRuKMh7hLy8gS1lLuUa/n' +
'MY8XRpw3vJ//Ywfd5PoQecU9bjSwgn1cOeygAOvIkFXdWbxovsluT4b7fHacIwsMnPzgoc+Oi4KQOon9idZzXeuljrWjEWtHJ/r9' +
'yuUIVz9/Xv38gbrM07SkToMwp4UJmtR7AH2bOgpDS0lPFZ5QW6RR546DfKSBjiGx7PEHSURcxuawjOsoLzLyzmpKTIQh0vKS8qHE' +
'4ZTNNglcsAQfrw3FSyvzLA2yQ4igCfmuluyE+Um5IZdnDEP/9uz9C564qZXG6Qe/Nb0ACRCOY6vwV5vcj1vTCxRysSzYzbJ8QUVD' +
'i1/yaeVZGqfY1LKPjjAuTatYZotNijVdWTGMVlkaZ9Qehec+FMerNWb7yFX1EfUyj9J4iz2rr5Vx6WNFD2XeCZZFqzXmUY+0sfE+' +
'gqxYxUFmvmCtdR4XK5ow9gM3lFpRkMTrIsLSAR8f9AHZu7I8jP2EhggnyxlDi2W2ilY9sIYvsTOQ5nFESzEd7GdI/VDtMOrNIclv' +
'dR0+QnY3SPZFLyaWfTSE8plfrnxtLQd8iTfrKJcvBnJmWW+F48SJXYpsx9+evjoTe803DJwQ3IGHdmm+0q0nk7nnO+CXoBaj9cQN' +
'nFm/35Lzaj2JJsFk6LdwINq4oSpcN4Cqanx0BcGBSJRqO1pP+qEXjKJWbYXRl3YUHLV0KNT7EMAlyzC4qRnb8x0PQdL2g4DQwDMM' +
'QJNk5fJZlqhwzxHEwYQcmJi7h0KB6iVwStdRSIGgwDoDlP7SunAI115afFcsQhTiS8D0e5Nqa94Ennhbx7KPLDEqvQXyq1QP1TIg' +
'udInYEZov5Je6IrBhQaADEGzCjeILags6+n9guLKIjBzvJHe9UjrWdnggfXN46eud5ybUXFzHwNPHroqBq6Igh2FiPxV3he/0yVl' +
'18RSBnlZCJQG/4g8AfGvlEMkDm3SUVHKxJq5eN8p9/Xw1xArsgcI0k+YX+a3v4c0rT4m7hJZd5HYagsC10UtvOoLmtfqancsxd/o' +
'qy1bcebKdtwBrrmqrm44wBIW8dPJcWGuIIYjK+LDSaPsoCiNXMcCl6xPd1x1oUG+oDvLEP6E/j+wmB8Ecok4A/YJFmAK/xDcTwn6' +
'P4tkXIE/i27/AD7DeVaUEI7ED6KiuP1THmci269y66CAvBiMFVw5MIWiPE/I9GQFa4NDdnF4HReUq+kqTtmH299DXvAsuY5DvyFO' +
'77cRJrXhUXohf+QzeX4xu32wtOMQUpjlGf3CJyMoLn7ohD2z4QEXA38hdigCP5/TS3iCtO0rzNb1zMYnAY/4w1PlHscnWIJP4mtL' +
'P4b2gHQv4vAShqJBLezbQKYFQjdjz4YUN7DkFIMCLn/zxe8ePnrEr4gXQXb7B84nzgROcVHVhEjFRRXmJVojAdXQN3HGeHsfbWk8' +
'DC8tFhmb4jDaGeEzbn8PK+FjetJFDlF0ubepBelWwNMcLqYEfsEzsRYWKyNI/BwXQR4pv4CZkEAdCA4NyOnIQlWrN7FwWO7IkiYC' +
'cCdq8CYCZ6JPTUabiyLsAklf7g4Am9ne+NLCMg+LgGn1vEtANkM8z9WgBDA8QE/QxKU20MsQcC5wtxoSoCUE7QJUHjZ1MLKWO1TE' +
'oyhFHLPX2EUP6g8q2hjqyaFRDKgT0FU2d+HUWvXE2N3B/sE7Ri5FgQxMaIjzzIzJ7K8hHEEkQIB7BfpBJOOmRHjLohCCTZjt3f4+' +
'7P4QwYBOlr7/Rm00yKIpFhZjDAsBXMfM7fstC7gd9wuhRm6USwAzJmB0EdcLAAnm8wAu8eAWuRNtn/GwIXAd4Vw4qPX7/JdAtZxo' +
'4OSAbBzt3We0E9IYRrTXiuZQ88aNPkDqNBSk0q60GT9wmzlTaW40XO6GFJi0x1kOJ75Ad71NCHcCxTb7aQAixc+bCGIN3/4ntsqK' +
'Mvfv3Pa+2nXvrm13Rxx98YVxxxxTeHItH7Dl2oa5YzpUIzTyGyhihIb/Ae4egIAzEQOshJ+qAs+QYNL1kLQayAUxhDe8a9sHOujV' +
'DuqoeQMf8U0iooCZEGCTiDBzivBgZCur9gQ8A0wNLWIHh1R9YvH7ZgIQzK/c1/JR/UTDsiEyHokGo6FJpAZApKyxuKmYi2AqmBrE' +
'L66QW3/8OIDsscWVxZCPEEX4Q2SmeUwsBofvB4EMHyxutKArcERxtEPY6xEhC7XZR9ZYQxL7OjgaEpMNLjfIeUt1LhzIk5MTTYYi' +
'Hw0oE+Iy+5ru2vuO32JTCpcwgQguYpmllTFd5MBMtB/UqyxBibqJpBGwI5YCYB9yYB9YwN4AnLfxi1/37P5wCtYkA+gFznnM9+3X' +
'vyYGDfMgoxxpFmUgtor9qqFJOJ8uoDywfFdPjIdHhkKjB3U01CMc0EN86fX5Pg6GtJmQAhf7Afpy5E/8loVXlNXqKpD/9/SjH+Ek' +
'Y+2feeJ6iPO3vP29JLSHkvsKslmOjtPlJsw6etbT6yiPQsHqJquohN1UyJ1W1yjC1ZVng/egVls7pwcwvR7Nq89p7xFtOSAQdw/D' +
'Arh6MCCs5nEQcTQPHmH+IeWD7okkFA16Gekj9BKhCVBOQJIDJqIIpOPSuoBNgT3qg923r3A7H9KRCNM0ExFM/EQLjV9ZCXSFQo7q' +
'SP6fZAR18D/LKWostdB91EYLp58TcWBOIVoOHjKkCZeCF/EmNFoZqyBYZiDAlqDTEKNt+rA68erLmFijKKMkgpscc4qbfMBmfj4T' +
'V8vk/B+AJyuIDvaaM74u/Y8IIwGMo1HSz3VMyTnXAZFSbOkiC0utXdn6s3aA5PkII7b2IfAzKi8PEbI6Uzw2ESceEWIEiwc7NFcQ' +
'Vo5wU+M56BGBPhLsJ9j4SXwD9lMxZlwTgLt4RGR3SGiBIEWLFaBEeVlfcHMOsaBCSBfnC8wwnONAJwMcz4DYDuoeeQ0tZUbom5Ed' +
'RT+ekJN6pL2fWOg4B/0QKqXeJh1LWLy4LoVIrDRasHYQgxZ4Ex1eZ3F4qHSvh6RT7ajVNUiwZKQcRRjR6ER7T6qqJn7XJYkMCTA+' +
'ch7N+bPYQThatKCShx9oJZw3GQ3FV44aYktjq6Fsxdm4Ad92tYefG/Af16F3JELwJP4CNfEF3/Ah+O+CdhssKgZrOrqrUzVGu+9q' +
'PO5E0m4dyj4/MkW8MGKLDd4fb3N0e0i61g7k4VmZaUUOQcOTaWdJEqM9ZAVsLo6UAMcWjFBJgYquaFgd3CRQsyFO16UFvp3wf74a' +
'Hif8/szX4+HeCw+CyenTSReL5NKp6A9MqWpCgr8rjlqelVEJysSIpRvFcTRy+2hKBTDv07GrdtxEJOvE7oGI2dSNjHDdAF24Aw7s' +
'AwK3Mcz1ktM0kl7C4UBjAz83gD1tAxB5wQtzfliDeAVV34DCD9St7/Ps+vafMg5CfgIBWAX5STIZg8ckZMjC7AMkBUkWIrO+a7We' +
'HM1ng2DQqgCTjp1HKIu6Q8HEB0fhKPJaOoZ+wDJXbrb08V7Lvi3g2MbrxV3AeCRtwhtw66LCDp13/IXshlAmeDDGKJp780mrWcjw' +
'iNVBBKG0JcC3V4jv5/rhIr4GWSb6CfgVAvXh5o55FzUhvYcMSw+/NeYyLIp/vIXiizSu+UEtBNhERNlPb/+QTZnGC4ukXSzxyyj3' +
'46IJbOr8z4OwgbFn7ohjZEEgiD6MJkJZQFMgDKRtjLnx1AfiW0FnCBZQMyj2uM/x2B3awD5u7IBwE0eYjoG+8xh4GuBmlxC7ibXn' +
't/+cxtuOgZoBcUvMLGF4Hp/0vOM55DY9nus+Tdp05gS7fD6cTEEhX6jxpCcvZc3jTpeM6wMtQYlQwXrgAIE2HUA4s77jkEA7nw/H' +
'ntfa4yrO0Q7XiQ7VylWo2DKe51HB2mG0uv3XNM4OuWBxWMbl7T+Zq7HM8rT4IhBRDIQnZB4TPtDPtK/kjaFuQAJB8KhJnWi2pSK+' +
'rLjWo0vBWQAHEASVIy3mjpS4TcS6xpcFt39Co+uhsrJWYSP7mOqeQyp1iaLqcLt9wG+3V9FJsON0OpBEm7jmsaWSDsqIiTV/utF+' +
'f7pR1agov2q40MF24Lctw4EOEZpxb7fabIzN+oNqu/ElhzVnoqhjRebTQTQQLO2kmTTyjXrLvsOklBHbrFgY+2ztFwWYobOc+T9v' +
'YhBflv769o8brnZVpDKI05tGUllRnOgYHh2CJIY/Qv3bJdFMZwBb0w8CCIznDhrwvELbE25WGBFwS6rUjO2/sJ3G7nkjjd3rExgN' +
'ifUnycvzmpr1XWyGPAH8PuKaXkS/7khIbSOzraw+mQjNMNcVu8CqCVw/Iju6kPwavz/Qhj0YE5c6RJ13A/RrLLp7RJ8bkB6aS78u' +
'Qp7Jkgk/oVUWgvIoyFbrJCqRvdI8hdqUmpWSoX5UgWGyDSaELiIs3SQJpVR95+dgyoNGV3EaUiLVNF75t38ApVQcJtFU5nIhTyg0' +
'wPrryGIf43Txmv6c4RGbZeEOTaesPcv92z9kBzAOuL8NPkft2z/ls7j0hYdFWxiEw4wsxU0JWp8t/fw7mHEbjL7FR8QQwRIVX6Ab' +
'+vRZGFHJGeqEfJou0B6MVtcLF/1xuHcU1qKMV+cB5JMVRSoR9DPuJMOtvVP4Hll7ee5Wd+b5Q69lqTreVNbxqI4TuiPwl8E6CDnU' +
'D1mLeT+OG/RDXgf0hlOGddBQzetEk9lgEohvBcGUUR0/ABGMf8uJhqCJpn5AiKdvkVEb6jQ3AKCSCax1a/hdVvS1n8tb3oYDTYPP' +
'jTKSc+M4uaBAD3T55ROk/kUAs9EDAWBwyloC4FoW85P10p8ylxO75rbkFaAaw30T1RYDsZFvA3XD86PriaWLbMYgi+btHwulZCVo' +
'r3oCUSmmmkZfGxfF/xFeo2o9cTyn7/gtyxvtGa84Qny09FMb7MDTxghiOSQ1i9ElHo/pDEIyw+V8cG0J4TDN/MRPwSKU0oFVE1j6' +
'xTMfEws/foxEHn7cpybmZkGzUGkzhQKZ922wDPQtY7XUm2cZJFivfwc4QWfmhK7XeiTy3d85QDkWbAospDtTTYnjkn4cYA2tsBzr' +
'+KTnHq8hIsHxWmc6YJSK513HyFK4cMmvZwNnBiUDMqZB1AVJRYcWn5/k7vb1BJq3Me8JlBiI9QfepWnk571ZmIDRYDfq4ESYmAMT' +
'/NDOjMXW8XVWThn6hYhpcMQ3FQjws2GawCBOXHrYx0AWK18y1oqfPETGxuQqgTR8CY+NCVfidFGHIg5HrnD1MWwEJExMfBImwAqD' +
'6EeLyKlc+HlH3h0dCamEA9Fxs9RvRrNgOG61546Foj3yFf1ubLCgKPy7dh9qoFu6fTSEZwob6U6wZX9otLHdEdZxePSzvsVIjAog' +
'KlXg1jI8Vq4kDowLidXRcjcakNl6H7qkEvLqY7Yn/DWMGR8hTw2JKHAPa4gRxCYW+0BDgxRvgVcbGn5bqnMcvAY15OZ+1zJ8/Uzz' +
'QR38oSsB/kX4FILItpAtQakSOROdEIzUlMTR4EoUFwKv9ihNQeMBYfpBQf/8+5xGhctWDtm9fAiisoEbAAWYJ7aQkQhcFH2LzbJS' +
'U27Q+bn3rCB6j9e/xQC64OHQBQbHYldpFIlCz+WF8ywrZaGHhQYPCx1Z3HHsAnuw4BI9ivkQjIG6gaDa9MSpua5k49upN0ZTjmgK' +
'/5PsAG0qrM6HLEqWRhBuyRprXbkjTXftDQ0TCU5A/yxgapyw8KCCOThiDngHguYgBmOaM3lTNEQBO34kZjBEnbNs5jS26qM1R+wG' +
'+bMKJzzhSgg3LayK8Yi35+4gYtXAfcw8DlJPScB42GU/b/wwjxPQy8dpgx8I3U8HQYh3it5UI7WH0pKluRM6yp3QI1lmxFvDRQ9z' +
'+YSfh3SHhXg1lt0fyyX3JsYsam7LXH7GlqQiR+Xg0LSH7TGvNjIvHUOFxjsmpXVVtrIceVTpugSwlHGZYZZLfxbe/usqSi3Iqp5A' +
'zM368g4gios96PPZDsCqIZanyd9GeBePtD3p45ZUwQTQn7Y7YjIjrvIeeqL1AGHVbO5isgGnYekM9z7Tkxm67mtuFsodbl9sF70V' +
'ab24qV0RX+m2pV1Z26Pl/1IfHbiFMZrQuRHmeV2tb1CPWkswY/Rdc9xD3YxQ1Z43TqBm6J/pXICLEUXACQF/APvYB4WeO260upjn' +
'YTQgWxdqO5WZxvMGg9b+AVX8+gzAwx77HL1VDoLmXldvM+JAIdRGnGNXa9S8NqZfccPsuC7XbXTPVTBPeJWswK7EXY5x+a7pE54a' +
'OqrsBxrtqFcVyuVRw2i49g6ERoqc3z5gUbGGlAlF54FE24DAAT++LoZ90SnNCHkhhWH1fcGjajYfTSjWjES3g31EQ/LlxTq+ioqa' +
'Zwr2OxD9TkZSvT3iH/MQuQvLRUUdbXYjexlopseh7AdIuacpWCv3WgynD0Hqkii9/UN2CK4wEWSrl5LGYyHo7pFZ5UmQiG6Ca4Y+' +
'0iMg6jU/DeV74QJbgb7VsDFInWQD4SAspCfSeomk46Cbm8G1NoutN+kyo4h5mZLPk3NQZF301GqNkdyy5EVCL0Zyl9GOBHx28q2f' +
'hvSW7vMOUKWrKHhyvrSSFwlwHpJzwzFzwuBq1B7qYYd0BCdejS+SMIvVQHNGD6548C4N36hHuk8jP//sa37rgoQqdEQVeKORNukU' +
'Zv93Sd2uuc4ociW0y/ebBuG0O7i0d8Vh4JAtxnKQydGgQ402olHV2qDadF17pLVztWZDXEVQAiB2jSbzAUxj3GTpKaLFJg25jpcr' +
'eGWe+yn45fvFoQincFhk4KOd+4cBen0dUiZinkBYHSG6ZtwuPtr1yA1wdcUs51Eyam8CPw+LVkdXCi28qpzk1aV71B3+GPnrLG0v' +
'PKwEyl4O7KiulbvPJNhBpCHeAWaFXGN+5GjFfkt6bJSncnyeZ0rEuFh41iJpyE7VXizqJv5rkPav46eLhb3OCjuJ0kW5PL6OD076' +
'HUaFF9fxJVzg6YrRsp72pqY+SKHHFHtMs1z0mMoe0yy/SLHHnvplGofrgjCsGtcCgRbe0ALtkWcbOklUL4u9OtS7NEh7L2s1K0Nn' +
'XzjopiFrytQvHLOBs8M4B7YfLrjBuWrDpyJxw82f1rSsmjMuGDwMGPfz1cuGO6SkkiXkDQHAXDL4jC6PjUNonCiKzCpbTTyiR7ZL' +
'GF/yXE3nlwJD1g6piixoFIsIgR0SntRAgciQHa/pk5XRYvwJ2XZMrBuf4l0tg6Ufp0ZTj7PL0Jh8PgHN5YtNDDHm4xxdp/FCZ47O' +
'aLgdd36CkJM5OnCo9O4dXfkxTjH+gt58NOHUF/aCu3VndHvPTyRillCSE7Gv0HoBFzlR/HZ+vgRasSRE0jmkSOYDi+Ebl79x8U1P' +
'5EKgjfHzFVKp/Hxp5ffSf1n7RWIt72IAoKIIIsORMR8D/a3Q/wfRd35A7un3gfS9+NgxCIifr+QRJCoi+mfiA2wpScgRkZAG4eXP' +
'5xbE2l4sJbuw1LiF5V5mgTHVBLmFpWIWll/MK9SxJS4NR5Z+vmqyFQD0PBT5ykVWXb68AwXf8wVugNjk/lSkeC4OZzlaJDK0HMOJ' +
'b+d+nhUsgqtnKwbXuKGFaXZAczOZPXM/j8udEAx0xgQrNVqr4A1Zq7S+/CCo2JEyoONZ/HR8nFVdVzLoOYsPx3XXFeivcpc7oyvb' +
'mBrXuMud+V2v08VcLFoZr6y5Vin9RX9osYwMA2IW01oq7n22JGihDJOlnxd3GFGNW+TYl7gyjvTz/O3fvHrz7SlQS+U+QDeFMYL4' +
'ptyIa6KmwZ8OMZn8ubm/wMCEH01zPxmsi4+ww2Aty3JO0QLx3HoyDudH83mj6foey7Uy4Cs7/f8/jNdfbpoGPepg8BexTYtzioz9' +
'/UEzaNHxHvxfSLIQOB96lWK9LjwIrhPQPiXEcTH7DmXpMdI2/vulk7v7/68lZ9iTwX9bAQNyz9Sh+z6BAlrdC9uGLg8BnQ65yRBj' +
'DCwHYmA18JD40vWUQ0AzI0d9eJRucnJs+j02f3Hk3fHF4ehBXxzSFwfe8d2w61gs2OGfQgOqZqq+uGdn7pGaHrAxj/aTzLvJ4Z3E' +
'cD8prIc1EaSwTgkFIVSRTnQiGAQ1AriHNfoy4tdE+GpRulZ+mcc3UcEG2wF45iWb1O+t/A9ZbrG1H+YgH/wYzV6+7jRG+JKEcTV4' +
'BaJZXO7aWug81yLjOXMsVzzQI6MXLsTQ03v5bpO0fWsmI6cEfDNP89zftbklT7nmZgn45mYJBLvMEkjMpGIBZR8hGFD28ekA/jVj' +
'2WxWmKzH5JauTpzjq6eD4yvoB6ocnDD/4qo7OMizj5fd2UWQJd3BwRVHRAH/DS/hQG5WFZYjgFXX5vYuyot1e55d7yy/WEdBaaWR' +
'n1tzP5fThQAv7iHCT+mnWPcQ4rul9KINDXrQQNvgi/kh704u9lwtdnvu5wfQrNNN5xZlv3Usrzv38y4UQynIeMZI3+d+WrS31s66' +
'6Xyia+0n+g4fs9WF612ebPGhf3myw4fB5cnNsRjWqrKzZ1n527bPuwtOVMDojlWcqNDSneMm6Amsgh56hRXcAT5nWfnTl30EeusV' +
'BozCr3s+8jdf+pGCuubDf8BBQKFDboHoaKuWZKf6uan2A8nrwWMBxI8sT/ES8WYF0s3tv7I2BtuzWJmteQiftW/bdqdynt+BKNRG' +
'gchieVYijKIpA8s6Ykx5VmrASCdYQBDWBLGWHlzx4F1qWUV5mxy+Ixr2ZMuebNqTbcHjjPDZSfU/FoKDOipUZz7G/fgjK27/xFL/' +
'GvJOQhiGWhMeadBfx9yt9tnbN9+8ejnlf2GkLwH/vowySygQpdPvtPJb1tCkhGmtpFLLqADvVk1d0x2K1dovb//lOkrI1zJ8l2dz' +
'w/0YnJVzP70CJ7XuIUSdExFYszl0vEkiimWwScNoHqdRiDEO6I0dbcHZuOhUfkNcxnVsdPURbv1/JBZC64qnA8nmLMyCzQo8eitV' +
'OjJkCHVh/+53s/CHuARFRv+5+BLuyQ98R7J1lE4peitEUZtPge3Y+R+nkLlyCHJ7GSwh/6DFrmHhHIuFub9YxOlCNHvEWOIX5W/x' +
'JTz9JJ+e5/7iBVBV/vs9PKHrxxQd0S0wiy3Ec5IFshhoq/iBRr8p+/QZmgZ+eu3LV8s4LcUzxHUTz6U/myKLlrcwNm0y84MrPmAz' +
'XGAehZsgCr/LkDvHs8hP3OPHbb6MK78Mlt9FcGHj179+xN3YzBftVnudR/MoL3q8x94Ku5zyL3RaHaoeFR2DKERJOw4VJhJ7ay+i' +
'8kUSweNvdq9CqAMICDcvKABsZM0gj/wy4pXbraLcJZjXJSgKu4y25bMsLRFaINTik1l43V8kn9ZZEeP4/FmRJZsyOo7TIiqnzvHH' +
'OCyXU9dxfnW8jOLFsqTnMC7Wib+bzpIsuDpusQPorcw2wbLn40ymaZZGj+MVBt5Ly+NgkxdZPl3k/uz4phenYbSdep95Qz6MKTS9' +
'jj5pdWdxujBqwR43DDeJ5uV06PzqeJaVZbaaHq23xyXguHmWr6b4BFcFf9vuDZ1fdcSAPy7jMuoVcON5mmYfc399PM/SslfEN9HU' +
'ddZb+vmRJj5xnOMkKssoxyYA9LY7iFaiN9Q3TJ/M59GRPzkGGFvk2SYNp/li5rfBf8cCl6ux1zmeZXkY5VN3vYVkoXHIsIo3HFqe' +
'27fGA7p3z/ulyr3cD+NNMT06grmt/TCEAQzXW+Z6UJBBfLa8F11HaVng6st17n9uHT9qSwhZRn4I+EMWiAcONB3bX6+jNHy2jJOw' +
'HRQAoo/obqHP2hvMN3zTYRk/fezla3bAwjjwMfN4ThdR/CTAhzAq/WQZGVQvSotNHp2X/iJqS56sgJ/sBE5AaxZCszjBMiXrP8bf' +
'kiTi+ZXvfrBpOEIZIH7fcTaoglCGiQboCsxaBJKtyrsiKk/LMo9nmzJqt/w89nsJxHAB9dB3dB+n/1wYJWzkpwu0HpGlIrfV1wCS' +
'7xhcGF+bdbVxwc+W8c442az1b//j/8FOz85Oz9+/YO/OTtnLV2enZ+zf/vt/xCeuk3vLu5jFaQi4uS2XsDJpPwxfAFi9josySqO8' +
'3foYzRZJAN/blklWlIBXhU4jkiqNyF7nCI/Po7m/SUrlwv2DvQCtKqDnY/aDDXhf/8nVc/ibt4A9/sEGAtVhxTL7+A1H4+3GOENy' +
'6GsfbEJvspCIMQcg/GNAuTF16gHX9eHtobouL4CojvyT0mqKdQ6u6fLSdcPK8nMcZh/TpkX9wRYEl53QJ9gPNnApUs76wUb6CyfJ' +
'DpI4SsvfHvPCn7TCnzQ3oGsA63f04Wf+utzkUYeV+Y59Yk3v2pHNR/kKyRALgJKxdpSDJo50ys1bT5t017xX2XXUNG9+xMXkO1o4' +
'NEIf4VafMeuJdbBYuNOnLd/89Ocs1w/2zv8IAmu4xeytrqvWXxXxqsgtsRPSU6x8cCJyh1xtsYrTtj0YWrLaAYwTE8LKBNd3reGF' +
'WLDNumWJ58BPA0BF4ncS+ddRq0HtGF3zZW3aiuhaW395lulMqPX/ZIIi4WK+cJzRgxt1UQ4EGMZlp9nHNnIt2nGVEsbPG4jOC/aC' +
'jMeORe+WHP1arolpNWjIR2Tiv8ly4NvbwVLKTSRN2MDtEaNPfDEQRMkSS8xyR4MiXqQ+gDuy7ZzFe/bt6dm59vv8x7dnz891YxII' +
'N3plG0nw2zkMUYvtwb46YU6to4v4Ug6x+qKi9eCviyg5xzQDv/zCJ6VjHJRvvsnyNnDDyAcrcgs6+tKfSfVlDmpJc1WhFQRZFquF' +
'2ptoxxsesNa0BRlby2gFtEn8BrP516D6jEPQuPU0+g1YNlhGF1fR7hIm/3b2IQpK+yraFW3+rsO11Owr5g06jJeCfPK5sZuOJFWy' +
'44Z5VW6Q0nKAEFeXGWnWGiLX+zaXN07j8uVrdBAplCpNcB2CpIDCEH8uJMg9XiQCZhDNyugqYGkkwrWIiJ5vS05tWxb7xNWQgPct' +
'5qdl7CexX+Bv9rnDfvlFtyE3dBRt11EeA3/hJ70H9ioSGwokD0dfI94q8BhOqsqa0ZpcF+c5qBhbvuCd2HUU9Jn/LiuOWbXwTZbX' +
'C59lCeeH4b/WJo0BsYBidcA23/3w7phVi/Tq136+A0SFfV1DX8wswm+aRTA2vYssDtnKjwEnYhcnPvXzJstPVn7Zb2+++6HTxdFr' +
'zaCzAVtdn2y++6ELz22YNHj8dI7xGyera3u7uzHaLJLfveMiDrR7V2v4uaUWdy4Wd51HQVzguY/CeLNas3mS+eVfeB3EMmPfbHMK' +
'sKMWn5eCFWH/4kG36UkKhCGJb6I2fLVTXbQ+S/QqUdCnfIkQPWQEtyH1+vTZMJ7PT4DQhlnZTq2kYzmwWrWOr7WOezA/2Ap4sdRe' +
'JAfXTd8AFfAJ5J5W31nSd6z+yHY6XXswbGiWxyts5dpOT7W85i09ewSp/Ib1oYLqHfapi5k8IasZTLJzAMPo4qJQ2gBYmM5BHq+0' +
'QlgpJUZSp9AfXIvETD3YMdwtPaDlxdxeuHedKjh+k/sLtK2fIChCc9p6DRglXkQX7hwVWBYr8sDwiCiAJVokXNw5V1W1IFM29XCe' +
'bfIgahdL6uUYm2WrdZyIdsVStuKYZ5EAxqPX7/zcX0Ul1gMsbD97+927V69f/O78/en77887mE9Ao2/CIYJQFhgb6CuLxP7hxdn7' +
'F7/93fm3p89fnFmE0CCTm1nrm7PTl9+9ePNe1sOzqaeuvS6AUj+eF/tQJReF5AK9y7NF7q/a8qqC7ZelHyz5AkB1GA4tTsOrOX+V' +
'xOmV6Ave6IOiNeNv1aJRB4vEfv3qzX8Qa9Y0bi7NLXRZDv5IDjsLZCQFxtZZMeXbRKL06yzwKR0UfLAFaK4FxhiIuHBXvTdwX0go' +
'uIMsubv2syyBXlfXa1Hve8JZlYqAb1W3q+t7a0Ov3Dx4Z008LqpnkWPhjhZoiyUG57Pm9l3mENgWgm9v5qBjZGtQO/BoIGl2nbF2' +
'Es8i8ovMCiTpC3k3hRh54lmErF2XENb8zF6swbnAWoNzgLUGl5oGcWK2mXc+cYFxkdghRBeNfoODw3fHJvvwWeP+mSbu01DMBGF+' +
'XvKRaM5B83bol76BVWZz/dDwb+sYBYRvXrxIbNCN/PS733z/zTdwSmdzoybWeu6Xfr0m2Ei/AYTe98hUigPBQwLn49Wz3z0/O/2x' +
'ipNmcx27yHwbZGKGKdrwKKEIS/CZnRCbBQ4DTH9hAhGWo9vNL7+Acp2712ExPgvpQHnb4TvucvfLL8xVx2iTiqaLKNM8UNghkxZ2' +
'PMKwD3o9cWSN8hQze+DhNMoh5xUH6ruVJmHuf3z5up1mH/+/2q53qW0jiH/nKa75gkSE8D/SCY7JOLXTMEOAMW7aGYZhztZhK5Et' +
'R5IFtOVN+rlvkCfoi3V29/7KBpwm/QQ+7d3t/d293d/taQ1bq9PBqrKtjinRItMn73juNQJ1YIpEGY/FWXwrkgEsNmy9xijd2Md1' +
'BbZDI64n1WkyB/wKVnG2A9X4BtG9YeZ3aE62c6MVhkjQ3o62JhxNmUqmd0yeggLuEHfYTbtC2GFTUs0nSVjG4gas8B56LxmgYOWN' +
'23CcCJ6hWJfX72vOFw9F5vHpQM7/qzdHQ/YnfO71z4bvrFSVTcz5KBGephj2z9d8e3PcP+mp5FEi5tHb5XwMX84HP111j8/edXFJ' +
'nZ70r94fnfxyfqXTVa5lriUjiRw9CtLhAu8Quc4cRVCYTwjEARzOPL1he6xeq9UU1SgdOXQ1dmAAJzB49fBHHw02rbY5c0E0abgL' +
'mMmwSRrzPYJ9aerWDPgfG9nilErvQ6N+n/CFk5EAT062RtjEbPUGvdja1hE8TAybG373ZIvwOV7ZrP02s65FYAAnK+w4X4jzDUps' +
'UWH7GgSYpR9ZR6M0ENEKXT8N0KvYqulhgmmLlLanG+bo7j48UrxlXNoS9CAtaSDjCaCAxjrfrE98J0GVCMUbR3gN3m1qwcOBtkxa' +
'IxaNPMJre+mYJ1ikBdowURmUULM3WkvTi0v1nTbp1+zC/EKUegjD6VmJ9cvdsOHvTPPAynjRuLx0tFhEr+e4W9RVNFLDqtuf8ulS' +
'lUx4iHowzYO67/QPEvqW2qgFlwLHRXfolq6kT4wSs8qFy8soHUlmiA1aNEE9oH98P6AClH1UIfUrNQKefQ0jCpP+VI9ILipwfEWl' +
'8RqBgqjAwjKsPcEbBub5vhz85qnFuDEXFBjla9l4uAtgi/IdhlcAKhKeIsEpCE1RvG7A7OA7Mrv7v3JLgMENuVU7lbW3v2AHDLZO' +
'snE8XhVgPNdMdA3jfIqLB7funXr40sdAr2zdPKQ+vZAv3sFGJbv2kfKaUF7r6e4jpLm5kI6iCzbSOttFoQxS5UV7pWWaJwK7X5pd' +
'JM+DepDnbvwsBNuVuk9ANLibC+gYdCp7D9jN29Z16eFJNpyVgYLIzMoNqBeGHOsCEYhZV/LWr2Um0vEtff9hUgLw6hOAQpxf0Fc8' +
'u6GgSPPLQCbiUQ4S52mmE8Gig4lwxLtUSNo1AjDOrOBRTxysgBquqLXtDKQHfhBZIW7pqE5HKSSuVYhLi0x6IRVhwJqoJb49Pu0O' +
'dR+DkrsSuBwOpRm/wXpyYHM4OOqe/HzcP8cMst1L6cCVXiljzirSxUDMwaaCTSc3tHZ66TN1xq99Rj64LkTOhMxvwZgiv5FmkfFr' +
'ctYifhBCcSLw94BFooR7ZgwwE7mAKAGNHkuzeBLPeQJQCh5F6TyAd/j4uHAvzLgecWJSAZ2UoxiuhVgtaVdc5b4FcgDMUCghPkw5' +
'z5QahRHTbJSGDaPAk0zDZ+OGLKWM83gUJ3D1qiODRxr3usFqoLN9pd7HMQ5//c0+HA0HRyd96KmTPoAdumfdQf9YQhvubWQVhLxO' +
'M9HoedpV+FVNt7l+iN/v2U/2DIT51uxVvHhousPnS8Gi6GBqbPf4hxBpOuinAwMdOseglLY7SfRsJid3BzF/bcuPHdZtsMGKrxeT' +
'VlzCsjNSpwYyFWGa9KGt8VRWzUZ2GeZBqfQTfKogQlTzkezhsd2m1j4y974ZXfOtE2EaR5GYb+N5rtFjALmJ50sutwi08IkZQnAD' +
'AuDCqZMDamUsL0Lr3UptAv9ls5KDPVQwEz0zrzGLss7IsS4r7d22jc2SH5izaQl/0jIcJzzPAYAQQgN5PM891XLfqALO7mWv57aD' +
'BjECPirQMkScv7aAF3A/C5jWYJChL4//4BGGGM82OARaPU9v2uuBKDZAQoe+x2Xis0PAc9RahJaQyBH8pBbSToeFL1ttHRBRq0US' +
'lMCXRTpIC14IcJf/ULFoQJrdCrUWD1mjUauZdygMagU1S1jVCrqep79D4KIApA+f8Ax+uG9K0Vq1zHCKW3tpfgWe69G1auZcJj4v' +
'RV5U5iZON4302oz2fosvYrUIaCdtY9I4SdEgYIFdHptj94SCTOIJhn5QwMYIHi75yA/owQWWGpENEbgXGd87i2+V0M59JqCZsFQj' +
'sUhjiDT8BWR+s4dx38fxjBv8pC3ip2n6qYfLyWAmoSqDN4G2nU/TBVGppS5R4kiKeHRVIh4dIBmB4WVTe3bsHB0nhzaTZoB9i+y+' +
'c2WTNMVBh0MFfLFI7rxiGudwH3+CeEeFMpSyoCrhqps/kVXnjqFpkGPBtrDj849oY5b8yoZae+HanoMepQxrLNMUZcoaC9oB0LCY' +
'xSJXOyQmxDMBfZCL4gg015InXhVZhbYaqzgYlOfPqahD1qj5DE2xOj+WSSsgYPu1mkZQ5eD9eQZKUbP3jK6kRGkO/h+I9/PPF5Gr' +
'qco8js82wyTEUL17PBunrIjnUz5DL5G1A414NBE57DRyWrxfFrjITke5yEqRVS85mP6ArBVVQM9mHkVvsGS7H2SGVXDfJEPsK8iU' +
'fJou4KcjUyDBzWXqVkPtQm3IhplFMF6QO4SgSXfnIhHjIs26SeJth1AV0JgHdyqBf7EAdavWjQFMFv0syi/iS7dsb5v6FO6R+0qg' +
'C3PoUT0nNsMGq8YKEqInfCYQJSyrqBKt0aGbPYtK82yDWzFrJXiv69Gr9Lke7/stu9vVUGKEk4cGkwh8dLVV55qnp40fppQm6ZWR' +
'4g94+iWJQJc4YIRoypejIhNC3vfQZ0JrBtJ9Y6c991v3PobufbWXj7N4URxuvdoDEyf8nRaz5HDrX4P/nQHUsRQA'
, 'base64');
const VS_GZ = Buffer.from(
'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' +
'u663m+tH/wPlOs6fEVQJAA=='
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
const SWORD_IDS = new Set(['katana','arco','bastao','solar','sakura','void','arcodragao','odachi','bastaotrovao','soqueira','facas','lanca','machado','foice','martelo','chakrams','arcocelestial','tridente','prismainfinita','raio-zeus','tridente-poseidon','espada-ares','arco-apolo','excalibur','ragnarok','bigbang-blade','arco-omal',
  'corrente-abismo','cartas-destino','bengala-velho','clava-obsidiana','machado-carrasco','tridente-leviata','garras-tigre','espada-serrilhada','adaga-sacrificio','lamina-dupla','arco-aurora']);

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
  /* 11 armas novas (20/12, Poder 28-38, só moedas, sem Pix) */
  'corrente-abismo':15.5,'cartas-destino':16,'bengala-velho':16.4,
  'clava-obsidiana':16.8,'machado-carrasco':17.2,'tridente-leviata':17.6,
  'garras-tigre':18,'espada-serrilhada':18.4,'adaga-sacrificio':18.8,
  'lamina-dupla':19.2,'arco-aurora':19.6,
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
    hits: 0, killsCount: 0, warStacks: 0, furyStacks: 0, burnT: 0, burnDps: 0, frozenT: 0,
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
    /* 11 armas novas (20/12) — ATENÇÃO: onHitProcs está duplicado no
       arquivo e a 2ª definição vence; manter as duas cópias iguais */
    case 'corrente-abismo': if (h % 4 === 0) { extra(0.5, '⛓ CORRENTE DO ABISMO'); area(150, 0.8, '⛓ CORRENTE DO ABISMO'); } break;
    case 'cartas-destino': if (h % 3 === 0) { extra(0.7, '🃏 CARTA DO DESTINO'); area(140, 0.7, '🃏 CARTA DO DESTINO'); } break;
    case 'bengala-velho': if (h % 6 === 0) { freeze(0.9, '🧙 BENGALA DO VELHO'); area(150, 0.5, '🧙 BENGALA DO VELHO'); } break;
    case 'clava-obsidiana': if (h % 5 === 0) { freeze(0.45, '🪨 CLAVA DE OBSIDIANA'); area(130, 0.7, '🪨 CLAVA DE OBSIDIANA'); } break;
    case 'machado-carrasco': if ((attacker.furyStacks || 0) > 0) extra(0.05 * Math.min(10, attacker.furyStacks), '🪓 FÚRIA DO CARRASCO'); break;
    case 'tridente-leviata': area(170, 0.85, '🔱 PERFURAÇÃO DO LEVIATÃ'); if (h % 7 === 0) { extra(0.8, '🌊 ONDA DO LEVIATÃ'); area(220, 0.8, '🌊 ONDA DO LEVIATÃ'); } break;
    case 'garras-tigre': burn(0.28, '🐯 GARRAS DO TIGRE'); break;
    case 'espada-serrilhada': extra(0.18, '🪚 FIO SERRILHADO'); if (h % 8 === 0) area(150, 0.7, '🪚 FIO SERRILHADO'); break;
    case 'adaga-sacrificio': { const missing = 1 - Math.max(0, attacker.hp) / Math.max(1, attacker.maxHp || MAX_HP);
      if (missing > 0.05) extra(0.75 * missing, '🗡 SACRIFÍCIO'); } break;
    case 'lamina-dupla': if (h % 3 === 0) { extra(0.6, '⚔ LÂMINA DUPLA'); area(160, 0.65, '⚔ LÂMINA DUPLA'); } break;
    case 'arco-aurora': extra(0.3, '🌅 RICOCHETE DA AURORA'); area(300, 0.9, '🌅 RICOCHETE DA AURORA'); break;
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
  if (killer.swordId === 'machado-carrasco') killer.furyStacks = Math.min(10, (killer.furyStacks || 0) + 1);
  if (killer.swordId === 'cartas-destino') killer.charge = Math.min(100, killer.charge + 6 * (killer.chargeMul || 1));
  if (killer.swordId === 'bengala-velho') healPlayer(killer, Math.max(2, (killer.maxHp || 100) * 0.01));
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
  if (!isProc && kind !== 'burn' && attacker && attacker.swordId === 'adaga-sacrificio' && room.players.includes(attacker))
    dmg *= 1 + 1.5 * (1 - Math.max(0, attacker.hp) / Math.max(1, attacker.maxHp || MAX_HP)); /* quanto menos vida, mais dano */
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
    /* 11 armas novas (20/12) — ATENÇÃO: onHitProcs está duplicado no
       arquivo e a 2ª definição vence; manter as duas cópias iguais */
    case 'corrente-abismo': if (h % 4 === 0) { extra(0.5, '⛓ CORRENTE DO ABISMO'); area(150, 0.8, '⛓ CORRENTE DO ABISMO'); } break;
    case 'cartas-destino': if (h % 3 === 0) { extra(0.7, '🃏 CARTA DO DESTINO'); area(140, 0.7, '🃏 CARTA DO DESTINO'); } break;
    case 'bengala-velho': if (h % 6 === 0) { freeze(0.9, '🧙 BENGALA DO VELHO'); area(150, 0.5, '🧙 BENGALA DO VELHO'); } break;
    case 'clava-obsidiana': if (h % 5 === 0) { freeze(0.45, '🪨 CLAVA DE OBSIDIANA'); area(130, 0.7, '🪨 CLAVA DE OBSIDIANA'); } break;
    case 'machado-carrasco': if ((attacker.furyStacks || 0) > 0) extra(0.05 * Math.min(10, attacker.furyStacks), '🪓 FÚRIA DO CARRASCO'); break;
    case 'tridente-leviata': area(170, 0.85, '🔱 PERFURAÇÃO DO LEVIATÃ'); if (h % 7 === 0) { extra(0.8, '🌊 ONDA DO LEVIATÃ'); area(220, 0.8, '🌊 ONDA DO LEVIATÃ'); } break;
    case 'garras-tigre': burn(0.28, '🐯 GARRAS DO TIGRE'); break;
    case 'espada-serrilhada': extra(0.18, '🪚 FIO SERRILHADO'); if (h % 8 === 0) area(150, 0.7, '🪚 FIO SERRILHADO'); break;
    case 'adaga-sacrificio': { const missing = 1 - Math.max(0, attacker.hp) / Math.max(1, attacker.maxHp || MAX_HP);
      if (missing > 0.05) extra(0.75 * missing, '🗡 SACRIFÍCIO'); } break;
    case 'lamina-dupla': if (h % 3 === 0) { extra(0.6, '⚔ LÂMINA DUPLA'); area(160, 0.65, '⚔ LÂMINA DUPLA'); } break;
    case 'arco-aurora': extra(0.3, '🌅 RICOCHETE DA AURORA'); area(300, 0.9, '🌅 RICOCHETE DA AURORA'); break;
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
  if (killer.swordId === 'machado-carrasco') killer.furyStacks = Math.min(10, (killer.furyStacks || 0) + 1);
  if (killer.swordId === 'cartas-destino') killer.charge = Math.min(100, killer.charge + 6 * (killer.chargeMul || 1));
  if (killer.swordId === 'bengala-velho') healPlayer(killer, Math.max(2, (killer.maxHp || 100) * 0.01));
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
  if (!isProc && kind !== 'burn' && attacker && attacker.swordId === 'adaga-sacrificio' && room.players.includes(attacker))
    dmg *= 1 + 1.5 * (1 - Math.max(0, attacker.hp) / Math.max(1, attacker.maxHp || MAX_HP)); /* quanto menos vida, mais dano */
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
