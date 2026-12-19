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
'1p3yhuZxdojhRS7lzRA130UbaExITB/an+7iO9EY+x3BNFGzWwfIkNi7x9vYgtX67tMn3gz3naSSPsyhv8C+jZQY+Ad9B8m7j3PH' +
'l+Jit9HDfLmL7g7ldHiOGQ5BA3k+Bs1/naB+D8OLIZZZhKGYxnIXZXFSAmEwLFvmQ6vMobLN0PI8zekvRPcpYZQR5okUk33zfJEe' +
'TUa2kBnBDklHjr7nY+OY7I84gY08XWRATc2jxpL9EcatpbGOqxNV3PXSWQf97QMY6WSRHkfPoZUEEHjmMT3An11NVVaUsY6W8TFS' +
'wZxJBwzsmB4Idk1h3Nu0bG2oKMFW4/IsZy3lAZmp4UgMwtYnis0smBI6hZcEBJier7Q2ZMtlE8txxzARm32dbJryYEzX3jq+aqXI' +
'7JcHQ7py1w15kLr9wqC5feA5F8rurawB2we4rFimqlsYKHxMDzo2bbzNQrhdvwV3HJc/OGW6u6Go1g2bd3l7HE/3XOArHzFYvNPC' +
'w4uoNTFlCwoG/ZoKvInFvJYBv3q2Wq/99brGfJ+jgpWjgpXXMzblJ2eeJ2P4KhcCWLZzCml082TCRr9zSjLuPm0sPzmmB505UWxB' +
'+QlB5Ga+rV2dlIWHk/yD3ITrGcB1uJFCAGBuXN9BOuCPSf75Xz7GSW78+R7RCnF+/PwXyHy3hIMRQ1pHbdvqxPLG19SEbv0S3nTv' +
'SVzIyhSuzWwq74ONuy4uJtOt11if+erspWFbpVtMJoV1etpWyutQtu/ixUZVmuUlV0a7muEy+e6kjWoZdnyEWeIC2scfYwOyoaY5' +
'cg/BetKP+FQfwcntQcrq2QOcaQ9pDPf1tbM/VdT1sQVJp8euPdkDrMkd4ZLymYxr25/n8EmUTa6voZQzkfKsiQocezT6XZmJjYZE' +
'nHsms3uyju9PZH/uz1GB2geckegD5OEoYoXI4T/rdH+cX01t26DTw8n4KXq/2kb7hOTRPjfzOEvW5cw+xqfjq12y2c+vkEQqw3UB' +
'V/8Q5TGM6fzqLlmtdvGV1hpaHUlDThpl5H6OT8frq//13//fK4KT0KTBIJwp5ZL8Y02Den2O8+slOZEz2UQHwlmQeK5yxUusw8jp' +
'AHK+5fHEiC1SDrwoIwCocdqEmvZnJ9DEM8lwnXFQTmsd6sHDddA5/Gd88/rnV9///WvjmzdvjR/e/Pj255/evDWuD9EyPcawp95H' +
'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' +
'YP12ocqd3on8W5HdgCCV0KKAbGdBCB5EUlB5mCLbRg9IiDwYBkW4hMxmt63uko2Krnu/6yRSi3OYWhCOzYjFAldeUXHh7NMLD8wH' +
'9OAcWDDz0G37zhbMzOnPOq1ujQtncoAnlIGH2niC2eYFyemng2OzLPxnMITNAGZN6+LrSg9/yBSZo/unaNg2RfbgId6tbVFWDrHI' +
'oUksyyTGYA8bsjdrhY36WmFIAadznG/b/T60dMyDSGjn89+xG373fnj7qOVqSCM+3FWQQVIbDIeT0ILdGsVr2U1PMG7+vqb0kH7h' +
'2o2Ly+iFROlGeCFRumk722k3mnMHI0o3tRtB+eHF2qvvu7B1kP1XdWgbx8c2xMu8uTClA6t84/SAAsi++UG+6rEHIt84LVWMkXdX' +
'JUmsyDeO/oB2a5rCwqm/ZiroHjZwL+zbRH4vKP8BfvHMEy1KtxkG7JbtXw1VlXtFbIt3B4jHBO9Tp048UFzadxDCtV8fBDBlt/3q' +
'YasBbIR0BZAx2JZkK2rGyHDvuEX8QJOZ/cAbZSHE9oWpcNz9O2L4VQ+vu9BpXorPG766M1aGciAu1izI+A3xMF7TVaComCx8xXwn' +
'y4svunIFd4gKybV4FmQsjEof7u24lW9L6RgDUXrFPDZjb5idRixmFtdmFmRaM0RfbxZk4hNv++ruEINcAXGJ9DRgCv3VQQuDfBP3' +
'6s77umhV1g17WI25vBUmj/PqcMRhOOLmddGEBGa9bZKnCuawxuiQARzdZlGQjzF1ySKt3MillZTdF2zRtXmQQ/lRGDeyA9iAteK4' +
'pD+UGEt2ACdV2Y5eDgoORnVwLJDv9Wq123MyprLDmLoVTsosowxq05J3a3FquK0muHKqrB5QonZPIKVGDCNMXrVOr+/MtYUqtA/F' +
'ejxrmnZimaZZevVJSiFYi6qSkFSNlf36FVzaK+srpltbs2uaKFk0PBJlmUJKCTYp/YlvG0dVr56/uaukyPyW0d+2NC/a0nfhz7qb' +
'JEYoqWcje8wTZYE/5GPhLSk7MjWTkMm5vcqA9n9hbi4p4UTN4v48+evTM0uYk6zkIkeXlNdsv6WDSc2kfE2TR22HgTyzR/Poyyxd' +
'uK5iSBOI1sLtn+IoHYt06qmC8ZlS7opJ8bKtiOslVg3v8Qoo6TWN4gAmYO+l2lE3GZ3TLO9BMyGNeqsUkDVW2LPW0VhxmvOZbpBs' +
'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' +
'be43VTN3Vk15u6ycf7i8dE5u12U1r9dVeeL85//Mn/jVbtO0204MoXkXlrrehGf6hWt895lxBXMJ3fo4EQ25A2yfu0FDfisePON9' +
'e7uou8nFZ599/rQr2nqz/eKzz8UPEQLivH75u1evv3/ufP364b/+7tsXz51//1/+D+fFyx8e/uvrb1+9cX7/7Q9vn3/16o1z7rz8' +
'4e3r5189d07D6dOQTBwZEPL7qqzRw9f5rmqeOf+poJu2LniURbV++FtbN66zBet61XWVQ7tNVWxRHfKuwdXqlM3D38vm6YounTkY' +
'Dv6T7zwHZdozWMIK0fwcBGCw71TN2vlAf6ypjEXwoZrnNw3kaYHz5RZ8kDsnIrIJnfPws3O7otinP7x+DoF1kKaupN0zeNlzCjiN' +
'EK6e630rp60h4TWFA9Epqy3FAHHXWd9+qNbd0/XDzx8aesHe7url4rbCPJFgZ2XgeyuHAB8GrgUMCX95i0iyLHT6dENbulzS3YTX' +
'IdoKg7mtVtQ5hZXwJS3el22zcZq2vqnXdOlCovH6L7dVUZfNBMZgVdUNr6NaVhxtYlutHv62rYtG5qSBooumrX9soHOnD39rPzQt' +
'pKopGsCUFNlt0FBcd2Dba/Hxpn34uaybzvd92dQFi7dZOW9f/gnHU3yOYnGvrdZl1dY/wmycdhUb1WryzNlUZSsS6dC2qqnrrKsP' +
'lesAcXWdh7/d3AKoIUS4uc724W+zW4giwjgU3/dBOIEcLBS9eXh0ULXuYHFtcH4gUnQJwvhGTM2Her2oGMwpjH/l0O2q6eYVJNFc' +
'1ytsYbGsV1SOsLNpWkz4M8GF9VXVVatNtV40ckXyAejgn15/WdBmM593RVtVa1h0n2Ho04+sWjHJpwUtFhg0RSZO5XQP/+YUmD6e' +
'LRWY+m9X9AZcl1qoAAWbBnfoAtdPsahqKtJuU2dZd9R3Xlc3sNjq9ZYWW9o9w3rLqoPWY2feVFDTElxvwJmqoyC5L2jr8kTKG1zr' +
'WF6OBwZKSR326eSvn53cdpXTbdu62J5cfFbPTeJ0eXmpk6affuL3/X/+51n5pqjW1e9pvd6qcwQxx9r65is4Nt/fX4rqSn59eXki' +
'vn4y+S2/+wzOEPPdr1F4NF7nt4Y1sAeWSr6v1re/WzZNa9Sj7g6rks96tX273rbN72CPbWVdtXbPrEl7wuup56f/oA0LDOQ/mF1V' +
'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' +
'WHJiHP1Ra8c4TLDPZ3yW78tOsD3oU+qui/n7DnLUGORfNsYh/RXGGIYo8GpjHEXnB9kYR53okyLbbLM8v3STikZOSPkRUI6ZP3Ag' +
'blT46BHSozwMo+4lYzAChkstQ4BrcSQ+oFuHsTBP1fvOdmy5ra/SeO7G2226mX+2yvJ5J6kqLvwoF3ENgSXbgB6MabcXcZ7D6Fnw' +
'oos4y9P5FH0IaujQ5T4u553FxgFHfyhvcN2JVKeoSwdWRFekgBzQ3PzY2a2yyonLJfZDHFHQl50obdOSUlwaSg94vJ3gmPD2gprY' +
'5QIoojiabMp6ZIINsXefs1fd2w/UhbqW2gAjyQzsbff2A7gc4e/kLUXXvLTQCqtfZDjNvLLIr5QqrKvrxXhxTU2ZU891+8E9QJ/u' +
'3X/5l9n8Jai2MOX0p7u0rLJiM/Edod2aiAdHeHTTQc5N2LNTwzrXsc8w9F2Qxz94clMlZbbdffLBE/Fwc02mv/A/oI7PXjz7rv/t' +
's69+94rc+eQf/93/Qr57/sU33/32Gfnyu4f//ouvPntGPv/mJfn0m989/+ybl4R+Tjqffv3s8+fk82cvX5Cvn3/5/Hefv0SMVf8X' +
'/gdl/Pbh73M4F2SbH1KEo37+/NtvvnoJd9as3/D0Q7EsSCcl83RbIMQCcq6zTdafFVWVVn0gEveHquuSl/tZtct2+4wBG+OyzIrS' +
'wR/PN+n6+GkxP5L0A44D+V3K3iLyEqYXjyJlyl1tzuMKABsg+gMUrqqyTbxD03UsISkY80Fox+QDHBLy5T4tWainH/dxlZLVfh1v' +
'iglJqx/3AKYvSFzusmSfC+ztV/8Ozj7zIqsYYyyqqqjAVVg8L7P85ocizVfFza4oN8Wf0ry42T78FfOVRc5qRshJDKbsq7hkZcSo' +
'r5gX1S0B5E5xkxS74g5z7zer4mYNqkooBBOhT8Z4BuiUXVlskuIDHqJyTRKGQnXINs12YF20K0oG99kUZFnk2xQ+VUnx8K+FQ8qi' +
'2mG5rACAz8WbJM1X8U0BndjEZfanm1mRxPDPKk1WsQM1Q8OSeBvf5HAsLG7iKuaDscj3CENMis2iKNcAxlsXdwxM45iwJOlYEttd' +
'bHbxrpDtIAniax/+6pJvCwhFWz78fVtmDHK7y7YFevou1zHpxGVSgAuLzS4Ga6r9IeZjCsE2weZx9/BXEhPRAbLmt57pmsTZ+tlm' +
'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' +
'HJHuksp6DF7VKD8SxVN3KD/X4xafYRDvThsH4iLPCulB2rrCL4iPG3jWyALRL993deY1voz7N0HQkb4OL7FQaJHiV0W5qZpyOZoV' +
'WgXztNqmOzAeAI8k2aJMK5Lsy7ui9QLEKkHbNlba2Fjp+2lNdKdIunEjldaNwDcG7KnpUWx2EFyD+aPH9MA4IotdyUz6ZpJ3LKQP' +
'fi7Ymu+2W6TMdLyVKeC+u/ieOmjc0PZrkeJO3VOHDaWNf/lNtZ2S9MHEw7NvPSLPm9x6Jrg1d5WGepTZkQrg7chk3HYQae3GpnmR' +
'EJ7xd3kZD54dKLbtHC+cIbPj3YlYd/rMJkT7NBAfIGjtWQ3zL3D0+dg+St93rmxicB6kY3RaZhyZXRaTy9S2F3X6nFzYNqIOsV+E' +
'XKjnSMrivolFvyuyuf1Ltd+wDzbuCeCfWQw2HD0ItFTEcDLZ7WM4m4DK44ciiy9kpHo4vOB8OLymfuK9uevoEg0F/cV66dAG5wkv' +
'1gcIjJ441x8sx9RWiJnMSS0scnQpi2ShY2ef1XVTVAiNgZ4yUbzOZ85tIW+d3ebFd5kyA3/vC1Wq+3mSRw8HG8G3FWamFrpUYfBt' +
'iOUW76rUoaEVfx3qjKilZk+6nW+r+d3pJSK9YcJjOpqFPnscxdHCC69EbSP28Oj7mYHIF9h8VpqJ+tJhjf45dEfis7HlyjSyibXo' +
'NEyRfyazuMJpq7/X3odHhVgSllTUGVFAl45shlRWu+7Ttxa6xlz0gjIXiCvNcya0njlKFMmUBr1fS/TmfW4wRlG3fgDWh16Gjjmn' +
'AOQ7wqXe1y+JUEMv9y4WiBv7gDwhQ3yw39gHglF9+xVYpmUBuSEDzWtc7RSM0q00qH3Udb527x4gK6SKXH3z4h2/j07e5DdK4w5A' +
'20rz/QtEjneXCAfcfK3NTWXNETdzEqqZ3dL3uyIILlBmqzOCvgPrm+rlMPnaHny5Tl2Di/UME1wJgb/gnkLhRg2cC5Z9XhRRpjHS' +
'unakg6QuHkhW76mJeAxaH8NLpxmzJRdo7bMaisBzRo4/OOO03HBbHki35YF0Wx6cBu3X1qoBELgAod/Duq6162ahtGDvI3nLPW5x' +
'+6ErJlVXSsbG7kuG5bsvH2F6INw1NTvkoCnCfSl8rjPcHP4WGBUNNQNxnbWfI/pINkKEuWRF0DCyqMiyjDfztCLZJsmzTTxv16Qo' +
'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'
, 'base64');
const VS_GZ = Buffer.from(
'H4sIAAAAAAACA9S9a4/j2JUg+L1+xe0oFCKzilLyLUr5mFFFRGbFOiKUHRGZdk8i0bgir0KspEiZpJSvKcDdA8yiFzC8WBtYdGMX' +
'3upetGFj/Kl6B4MB5pP+Sf2B8U9YnHMvee8lKUVkZrgxU4YzJIqv837ecx/8xeHk4PKvnh6ReblIHn32AP6QhKZXD/eWZe/r8z04' +
'xmj06LMHC1ZSEs5pXrDy4d6zy8e9YK86nNIFe7i3jtnrZZaXeyTM0pKl5cO913FUzh9GbB2HrIdfDBKncRnTpFeENGEPLYMs6Jt4' +
'sVrIA6uC5fiNThP2MM0MUt26N4vLh2G2Zjk8u4zLhD36+mR8eEQOxxffkB9/8RvydP2UfEUOJr3J0wf3+BmfPSjKt/CXkC/Je7Kg' +
'+VWcjsz7ZEmjKE6v4OM0e9Mr4nfwbZrlEct70+zNfdJ7zaav4rJX0mVvHl/Nk/hqXvbCLMnyUZnTtFjSnKXlffLdZwSRaEyz6C15' +
'T+YMzhxZpvnFfTKl4aurPFul0ehzc2C65uw+4ff4fDab3SezLC17M7qIk7ej/Qt2lTHy7HjfKN4WJVv0VrFR0LToFSyPZ/cJQD9L' +
'stejeRxFLL1PymwVzns0LOMsHaVZyvjbfP46p0vyniyzIsafcpbQMl6z+wQpId5Nvmi0nt8HYnBCjdzAXL65X2OL0FWZ8TuHNF3T' +
'grwnUVwsE/p2NE2y8NW2237BL+rDeyf0rfpGdFpkyapk90mcFqwEOlS3nCXszX0C//aiOGccuDBLVov0PqFJfJX24pItilHI0pLl' +
'98m3q6KMZ297gvfwBr2ipHl5n1zR5ciyAJqK4r67fENsW/wjkdp7O+JwKiTLaQT8egV/WVreYUkSLwtGaEk88wtiu18YJL+a0ju+' +
'aVimYVmm0fe8u+KgZ9iG5Rn9oXuXDIIv7t4nJXtT9hCE+uXf9eI0Ym9GnsAVJ62CYSAr+Yt4AUJAa36zyHvOO0X8jo1cpFfCyhLE' +
'Z0lDABSh4+eADIzikiZxqMGXxCmjuYRvaEbsyvjctiOHMeNzGnjebGB8PnMH9tS/K2VC3qIXJvFyBHCpN1aPdkjMLE5Klo+iPFv2' +
'ijmNstd3TGISCyiDmLP8wAg8w3YHRt/37t6tgS6WFHBTSdB0OrNdRVQBvbM4SXqNExCzxWoqLw3dqTeL7is4hKdXPN8rs+Wo5yNS' +
'45T1Kpbuu54qJw7HO9w9Tper0ihYwsKSvNfkQTnfNlVOtJzlG2J5kkz4GvjUDkYRuglItSrE2/JjQGlSZEkckc8HoUNZpDMxYNQ2' +
'jcBwPaMfBHd1DZStSoBRUR8Iy2i0TGjI5lkSsVziLZgOptNAqJkwi9gxnEze8zdGKs+yfDFaLZcsD2nBWmzp1PC+5lgdmCa/33RV' +
'lll6Y+w1ETdo3jiAGzeebilo4xA38IroD1d5keWjZRZz3Kv4Qhi5EqvBJX0zKFQgRqCT1wzwUqMEjdyd/tAX7NyflmkvzBkt4bzr' +
'pdIMhtbUNj63Pd9h07vCcKH4jEB8UKchsR3XsC3LsJ3A6Hvq077N4vRGzxo6jsOo8Xk0tQeDwa5n2dbQcIaGZQ0bzwqzbHkzuLyh' +
'7w+Nz32POma061kD17Bt27DswOi72sNytqBlOL/R86LhYGD6xudRaPu2vxM21zMsLzAsC9W68ryreVaU+tM+t5g1dajKsbarc6zd' +
'4Fiv0h79rEPElBPtbeodxTDPssVBFjHdJNhNcRh2iAO+gXgu1/pC9yj4sIIuvgru1gYrLeXL00EwnVHt5Z2+11ak2/To5yxXUDEL' +
'BtbA6lAXizit7sW1QlOPc8SwYpWUl+AJdpjLDtOIAJV0qno43B0BPyKAq7boJgkBv77WZXD5yNKZgPhdjNBU2Y5p2KYxMDmuW6pe' +
'GMqBYTlDw/ZMo+/ULKq8Qj+7mcRzw6FJPOrFihLoArRkRfJGlx74fJlnszhhBzSPtqt1jrom9JYHHpVrCoslwLeAlzQE2OAmAAI8' +
'oRO69HmNfAssrtuwsAmblTfgWK8DKMWjGESzIdiH1jn9ZfZaYekZG3q0QzKRcLOYJdEJnbJEY1jLvrFta/g3wp+ZZmWZLUa9WuN8' +
'XixZGNPk6zLtdstzDrbP7SVebftSAAb4WSCHf5EkHWhINzsCF51IHnCEAq3Vxr7ttcDtIx0r/9nd6biHcR4m6Lc73hfEMb8wyOfu' +
'wPP8oUE+t5g9dKaSyRzpTjmOawHhBVaHLnVq70disJ8ziqHfB77BLGJ+QOGDN2TmlPh4dOp6jjlsS6DwZcVX17Oo6bQE0jFrgfQs' +
'wxpahuMb/QAEg6bxgiKVl6ukYKQ/KEicziAoZ4SCR57SUriA//YVezvL6YIVhJ/8nszybPG+6c1Yd78jZdY+3DeHd7/jaEoYXbOv' +
'y9Tu5jMQPsHfHWzGIzLJWZYbaPIM0FpOQ5vaXHxfz+OSIbeAcwsh8VZuER6y5RretQpH1bhc0X1GyL0vSa/+D3IlJYkoKWhC1eNf' +
'3kOveU7LrWLXRkdIk/BOAHr/K8LS9Z2CzliP5oz2MHIWom2YyzcQJ1UBvCKd/Isa3Tekc6cw2pqU+fqFW1E43G6xVIVdO1UcKTS6' +
'Yt1owXgM34TrJf4ZvADhaZkKwPyLDtVwOGxYmc9nrjPzWEc6ZovK5f6TopX0eMQkUrkCNI8Zi3bR2GzS2AJD+AFEXsTpnYH7hYFx' +
'0V0tkyAClx5bs7QsRKBzo/wK+DnSLQU4Tosr8l7kXQqWzLT0iiKZzXQXUjsAIw7u+kCVqR0S5bYtuK1lb0Dgmx5fp712vPvkdZZH' +
'vWnO6KsR/tuDA1oIl4ExKd+Svl80YN5i2qvf+wumnlKZde2Un6/i8BWYBVWRC+XsGbbjGENTCEFnQIx89JSm6A1sYySzkgmzZidT' +
'MkPQ4VlBKsABIVXcPBAw+8NcK2A7gv+YxGw4uPgP5+qbai5gJUE838aEZCszp6U7lzTtvZW5n/rkIsyzJIE3wdMVTP6lIEeHIIB1' +
'GHETARIwUFJBAqeWqUk3v1cjY9G0VlzuKsQMu2yVYN3rlFWVZHREknF4Ywuladhz9ES3RDb1WVVKpwpdmgC1XGeNLjJZjDe7YGl0' +
'QwSZpBXLNQOjm6ZG6scfJBl6L92xB3++kvMbNr0LnVhNE1KF/N9xFyCkU5aTlJKSJXRENt/njJKCXa1ySr4ieZbQK7YgqJpTyr0B' +
'NTfOH9tTbYJ9U+n5ONGAX/jB3pTN6TrO8hFk0WmcdoUJ2pv5N3yzlhP48XcpM4pZly0OAtc33nYrWmZL3YQO7S+EFkWvR7qx+Cmh' +
'JfvZnZ5nfnG37RG1PIOOdEJXxqbhzbeSLX6X/z68q7muneZdWDJQ/l32zfaKbpe48l8fwn/k6Owvn40Pz8enR2eXE3I2IQdHJ89O' +
'xufiZ+TZutj1XpEqvZik+QXr13VR6iZXgF+DFSgDr717vxE9qiWl900bUX9/U8WaHZJxrWDskosd1SZQpaBBKgWCDOm51/MjqKQ7' +
'QHqj6zQ07+JEHg24N5Ka3XcFthfSIEBtKCB4iorrR1++R4uA7KY7flqVjxtFo/7OSyP1V14jed8mi3YTvOh9y7DwMtB7KYxhQhfL' +
'O/Zg+cYI+v76teGiM9yRGeng/Q4gitXUwJTme50hMUsFDPmF5EfuNdD07es5y1mzCmRwPGy/j6wWvNffLV/Q5H4j/VGn9XbcT037' +
'vZexkXm/iS4eIRtOP1i/NsDG3r2vZcgE4dUs1keho85Mtwjm8MuBXnYHvcDQtomj5nOvZ4FGaLLjLaWNe6/kr9TcViO1JUPgZmKL' +
'e+Iod+710nz/I0y9bk7fo/HC55nXy/nHeBaK49ZMw7SzMDrTWl6H0H2npEA+6O31gOi9Ei4AQ2LIYHAPAA0K6e1WuQrfbjMd0udQ' +
'uH9or1/f75DXdsW2JXXB8o3hIYeCC3FXOI2sCLNkTkkEycE8nq7KjKQZCbNethyRMFssaQiNNhk0X5SZQZIsvWIkysgyS9gVze9/' +
'RuC/YvMD4Z4n3OrnK7Ygq2W2Iku6Kij2x2RkSfOQxXmGTikj32ZXNI0ykZeiZZkfzLM4ZO/bDpb0rxz/Bv4VEhZ4RKoM27OXb4yB' +
'DRa98mWG91sxjhEYto89E/e3BTgYPFuOMXCN/sCrztMy/poLr6VIkVmdutPANOB/fZ+zl0QBmdvvG3FIM/0Mz9Gjfz1itIUWVW7a' +
'h88Xq6l6awTvvp62128UtCTL8Zp3rgyJVHiNKKcZtGlRqYk6ro6CBoi0VhKmle4LoEDlA7W8TmqtaX6n1wsNkUC5e78RSzWA6oaJ' +
'TN9z5DTvtuV0aBF5r7cntbCtOu++ad5vZmbE/zFvruClg6Ki3B/FBXSsRe8rL7zvIYn+7YJFMSV31OQGuLZ339cebBV/V95XLWmg' +
'Y68TtO+6nCGwPAPUMw7qGcEbaoLmO3B03uvk+O67zx7cE+1yD+6J3j9w8x999iCK1ySOHu6BBt+DbroHohMMDl7RBdt79OAeP4S/' +
'Vuej9oTfoniNPwgiwW/S7O6RMKFF8XCP6929Rz/+w/cPpvmjo4unRwfH45MH9/hlzTvUZrB1gz/99ld/Q47SkOU5zbXLqzerUrTq' +
'y1W/Sfq2boy69sHcrs9Db2Tv0Y//6T+Si2dfHz8jh0fkbPPL50cnf/Hg3twWF8CdxZ2ECtir7wBfHh0JK2BJIwAqu2ArMs1SFmaE' +
'FeXme67No8zAX7rVeb8GqAkSzaNChbeLKsI0NwEnNI9pL4HK5MO98TSPc63KARj/P/7TA2zPqu8C6fwWAs0H9+CsR1uJguZ9C97V' +
'8zADp0DT+Pk8ey2uIuQB+uX1T5jf2oPoKGHpVTl/uGe55h5R+p0e7h0VYc7WjCxzDuCPv/jnPeyDBIOcsJI93MtmM/mEBgYh67X3' +
'6Ojs+fH4XIVUQXr7IsxV7T16zKDXFtGrIYlf+JmKrwVLVzWqhEKpedRS+2MlabAx9jSL2N6j5xc1MeZWm1MhnOiEsKTT54V8Lgrs' +
'b/77f/kVdODq0LauO8iyJTDL//t/80ZdcjA+Pz96sgtLyhsVldwssoih3ByuWALO0kIVlYPJ6dOTo8sJOEmLLMrIPC7KzQ95TEe1' +
'eBUGWdKiiNfUIDRfUMLIMoNWt5zRpFOElGho79EBzXPGvSeURJbP4uTHX/yzeqHkuhRYVWe4Br9dsBWhS5bEUbadz+pXWReTJfhn' +
'CnkULMkmgr1HB0dnm785P56QwzEZnx+djckdx27j5a7y3oQ8EH2MqKVDltI8zi7gbg/u8V+6iYR8nGXL6t06ZXj7qz4eXxyRwwkZ' +
'nz0+vjw/3vyHCblDSbGiZEYL1nhDidvlnBZMiHT5dske7qWrxZTle1AefLhnId4f7g2Hwz2ypsmKwbGud4Gof4+gAXy4p1j9YPlm' +
'79GPf/zfyTidxWUeb/4pI1c0BWVtml8ALn/2lDAS0YIsMgZ/fvzFP0Ij/DqOaFSd+2D6yKrOfnBv+ogwPOR9oV4YZYTWD8GzwAiE' +
'nNdyQr9dRZRQslrSHCzAgsxWOc3Bsc/BPPzxKta1/xZdgz2HqpKXnYh7jw7Oj8fn5GJ8Mm6IpIKqLN97BG82eUaOzi7Pj0DiyIQc' +
'bH59ePxkAi/dLQd1w6gmDIOGLHx92DNN0yT3yMFT/LRDIhSwoLmxCRQcAz18eT4+x5cUr9gBGtyC5XnbomjsUSmfb+Dbo3Ge06Jk' +
'JCMRg4Asp0BN1N7YrR1lyAtl9vMVI/nm+2UszipoUtIcgrpsmaUQL+KJLA3nlGTkx3/4njBwovHeTHhKTcOtWoLXNC7j9KppDEjD' +
'b7Eq/pauH6Ri9up7CHcGyE+AEw7Hf9FtHCQ64DKOjlOaRpSwomAk3PwQxVcALFeQNZgsLXOaj7p0R5Ut2nskOGAL/wKCt7Pv5PTp' +
'+Pzy+OQboPhWandCgRblx1/9QI6KJcuRfFnzzRs6XnktuMMJeKTae2GnKNiLNGQJzdGZ6DLrKh4wzXUNKfWTBdn+9Ntf/Ufy/Phy' +
'8+vzYyBcB47xdPQ/VRQ82gKT6KttIlschgf+5m/I+dHz8dnBN0dbhEqcjCxyo4dWbn0XHi9onCNTgevTgccKnQ+KMI+X5aPP9lcF' +
'I0WZx2G5f/+zMEuLUhjCh1AWHBHXNA0yH5GBaZLvqjNOJuPDybNLOGcPVz7tjV6834ujvdFeGqff0j1jD1Y+7Y32zuArucgW0zzO' +
'9oy9aZauir3R3lN0JiwU66Ofr+IknuZgDRgp4oSlYZwVcPoyhyhjZBp70eJqb2QZEBaxCD+xlOVXb/EjzRdZvjfa+9ya2tSz98QR' +
'Gw6ZkeU7zp6xFyZZOceTTCt0oj1jr3gVp3CABVM3COGqEJJTeJXJvNkMzglpPuNHpg4eWdDi1d6ozFfM2OM+EjvjwB4ksBjl6M0y' +
'yYp4je/Pfz9kRbg32qOZ0GwGiVj8hpLVgoR4TQrpqrQERQlhSxlHFHJUhMG9IkbYgpdL974zBJ4LuljlNJaYvuAHyAHNF6yIFy1k' +
'24jsr2zzC0KTEASOH0AbmyrYDkxjL2c0nO9Bar1Cfd/0rsN+MLN829ew70YmtVwV+zY1I8vejf3ZLPJcqmJ/NrOZCzSbs2TByi34' +
'z/KSkYN888cyhpBwQTZ/A0hr0iEUZxQVfhcEsotxCvXnMouygmTgdKRFmWcFoRnJWZTl6H8k60wSIXw7zfIrSYODGL6vGDljWdoi' +
'gMPx7ZhfEPB9+Df0ejT0W4D/+RJQ7tTIVzi/bzoK+pEsNQWcoWu7M40C1sCKkCgq//vWTKHAcDZ1Q7dBAZtRv0kBPLKOC3hYFwGe' +
'rpIiI0fJ5vegUToFIGFrmiPEBlpwFIIlXocMn7Ayz8JVCREHWyxXeU55tpYVsGQkh1iiVEiQZ2mcSgqcw1dyQV+tctoigCskQHC8' +
'JIeQB0kDx6tpYHmKNEiC2J5KkUCliCoSA2rNkG8lQZzInNmBJhKuZVpMIcjMDM0hbRBkyMKpThB/RtlOhfR08/uSJrQgB3x1HCva' +
'JJnSkhWk3PxhATE1aIWI+1Y0J8vqeiAN+mwLQsvN74kjpWOZb354Ey+yQtFN8+xqpRDlAr+Tw2wFOr5FFo8TwvVUuXBbcuGbNU1c' +
'lSZACUEUV6WJp9FElZJpEPjmVCOKx1zH1KyEzWzLdK/TU5DY1okydUyzpafCPHudbqFRzgqWbn5HyfFiyfKYJi0atXFNZnFIF8QK' +
'viALGhckYWkJ6kxxh6u4iAC740nCw5Z0itgiS9EsC0IdssXmX9I469ZfPqeMr+kvv62/TEkoX5UdSSdfoZNlq3SyFTK51GQ205VZ' +
'aLpoPKQy803PMhUyha5PB03ZsW3XbSgzfmSe5WlREYaC0lB/bZiXOV3QghynM2hQituyBBJSyRKolYgpIhWnIUujGONRQVAD5Cpe' +
'iDTJAiw/zSV5YuAHGmW5JNBxdYg8z+KoRaEBp8lQo9CwTSFFlIYKhSSBhiqBNOXmKASyqeV6ZsPbMj1bs/cmNX0rUAg0HdIgGmoE' +
'mrpupHtbAXVms7BpbTQxqqhVX6xT6yJOr1YJzSHLwCp0NXRfCQ5Tlk9ZARRarOIyE/KERUQGboAg6nL1hi40twAC1XUWbv4gKTZj' +
'afxGUuvx5g9p/Iacs5QWYRy1DVIgfABbdwlsUzFQtKD4drPsSiGh7VYktEFmJAkrGuLhmoa2q9LQ1Xw2m5pBw0BZpqkJme2bVNOF' +
'M7NDFwYUNV9bF4aQfqnI9jpOrzokbsAv1mkoMLcA7dblTCyyPGe5QXI8jxGLrNk7sszy2omG1CdMYoggA8VxnK4gnYlOOuSqKtTW' +
'RCzjUglgLuNy809w0mRaxFFM0zYVh4JsA52KvkpF8M2hgLGO11RxMxQqDhQqupKKmqrUqaiaNNuxzYauNKcmbehKyzItqpAxiAJK' +
'nVbgQ81m4DNgTV1ZLONXrEXH+mqdjpcsz9ki6yAixD2rIgPXGkKjjKzjHF3CsrqEXMVXFBMMXNpIzkI2ZQSEZMHSrODKTZKPLZas' +
'AIqrdm0Fp5FL9bdGKGoK59DSqGhbKhXXLMnCzR+LIl4osugGFRUd8P1qKg4qKjqa++5oBs9XiGhSJ/JCnYiuRW2q6VPfCtCfl/o0' +
'GrJAIyIvAXdGr9v1aadg1tfpBH28+a95TAlESgeb36/apjCnMehOyhakyN7F6TwrSKoFVSSkESU2FufSCAoONNn8foH35FdHtfZV' +
'Iq6sWPDIQpB2vKbgqT6hyeb7sOQ/NShrCVIGOmUDlbIJS6OmdPoKXQOFrsOarIFCVk02Ay0oi+zQ9JpBWUPFWqZJtRiABRGn4S53' +
's7Z92ykZ0iVrq1sRX+tUPSpKGIVCDmgEKb22xuU0C4gIGlCRimtCGusE7vRFQSd2+6LLPC4Wit59sqJ5hMWEp9UvDbKKfIajx9OO' +
'o0Z3yeqdjF0U6xnUPqoLHo0grY1BA9LWRXdVEteX1LUbEtsI71Bi3YbE2hppo+HMb5C2nW+qZViT2GtJW98op3lcvt0b7f34f/0z' +
'OR+fT/gxdgDNHNqZTZs7y+nmdxrmd7i5XsPNzeFykMjVAsUYjgEV2AJGaeS171vHMpIFWIjjY5RgnsZQG4oyclT/1GACkVNxda3t' +
'ah5UmsESTobLChTb69c84Clq264zXp7mQXmK1ra1MMWmwAW6eJuma4UaD0QNL5j5UdjggbYXXOdcdpjeazmivq3GEZu/e3p80OKJ' +
'Lb60QD+5zMqO8FSoBcutdTmIvrgkBE86oR1ptYi342kqYJHlEY+AVcsN0Sgwo/y1wQUisePpqsDzVC4AjosX2A9ytQLnIs4bNlxw' +
'g69pBFdwg99X9YGqDvqqrncjJ2jq+tCyG7reNZnuTs9mfji8NgUqfGRN138gM9S31ZjhdPPLyw5u2GImzrI11clxk5QST7XGOWiC' +
'FO4g/bkrwCUl1he1jw4uvGAmyR/zbMEWPZpDwVhx0FnIEtBWjZyFgAlpL9iEJ5roVZzwoJBOi1UeUYPM0N1gpGBQoBOeaE6XcdRy' +
'9nxXYRRVbdSR1wD4p+aUoaI3HAOKN8uD6HSV7I3Mvh8onBMGVtODH1DhE0jOsR0aqKlbeZXCOfCfyjksmLl4ZM7yDPJzyzhib/e0' +
'hAfPrt+MK8TJjXibvSkzcsHSMo7afn7EinVMK18QcL1akKssWbLKE/Q7PUGNMmDJZzmL6aLWIorfP1cTJY/jZI5RxWWerTf/lO1m' +
'DJ7ZWtC8hHYZ4NiizGkCa9UWwFpMeKSpzAcILimUsok0KAPFX7T7fsUZgRbNeUpexQGLUs5XacRqU/+BSf3QHmCZa0cOuR0WQIBu' +
'TSVnCCR2OxYiErgJj9RP0nnkGygbQ6pTI8w1EWEIaTfpTmQk3Px+BRWzypNAh7LtTnB1EbHejOW5GjHkCxrBmkMI7f8xja/hDZ5T' +
'o9VFa5YvWDKn9yLMZoO6CGk63/x/PIe0TGixQMPGrlYxjVQGsSzJIYHGIUHFIUMtpBioDOIbe/zmbT0SqHqkJqma3DZNzJHW3FJX' +
'6j6wCCeOCG6Jc9S4UouIfM8n2JajIlxFQo2k4B002WMFlSA8B2wKYCemoMizfN3WKZYJgpqzJUuY6nuoGqZNPclCr7NkzfI4VXzS' +
'x2CpIkbGm9+pjHNydHbIO8kU1uHpvSsKbTC4gGHzO0hwrKH0RdMrGCACNV9GZjycLliyhjWwSqBi2zKbrlqbKgaFFdIqx2g6JWjy' +
'iWpuhtS2Bxqb+MxzdTZpmZvOwlQzKK2vEmyiYnE3r9RYbHOLOL0Zq3DXgYcrQJq2N1K7F7ZhdzoYhpLlFWQhsEIElpOIDBNcYnA9' +
'g/7kHSyCfRWYX9yVzDKl5YKmXRHsWVau8vRaduF5RBcWoIfilbBmp2oTsDurRQyMlNKCFNBYQQs1o6gwDLqmgmUcGdtaui8bKM6s' +
'C3ZI45kBhEP4QnsjV084DuxZM+EYNRKOruVjHPRBNbT6PoJ/asR2mSVv6k8H9MaMVJe6m86L0DfAIGcQL26vXVdKBurXC8bTydNs' +
'MUW1MFst6OZ3dIQFOljLnoWb79csgRx1uEJrAXkQvY7QLqCulizfwkwHLGFFya5hJpunM9dZZgjfpcgSmnPHJYMOIRGYiTwP5x7P' +
'UbhH5Z2q7m2ricyhpzJOU9moic1aIyjMQm3P/whl06zk1Q5w5dtK1N3ci9mhdzp9XeFd0oKIlFk7AYomp9L5d3oiTwLa426TIqBh' +
'uDPZQZzKlA1r91iySdZbqLHyhJzSxCDjHKqKecUpesDcySs8QQr+UoojGKCyQq8y8qff/u7v//TbX/23H3/xyx///m+hg31K8ykl' +
'YZy+owY4ZktwxaBzaYW9W1WtChI+0ADLOzuX3G2CwM85/Au1UOxZCr8FCr/V9Q/pMNt9UwmlPAjMNX7z1DB85lYZtprhaoMnGW5q' +
'U599qhOUcRp8ZOS9g/OEWmwoKjqFViTMvRMk+PYsbZ2NCbP02xWWVWBQ+WqNmkokbhtpec2XLsidQJ4HpbSMjPMwA67Hbs2IJeyu' +
'UVdkPLUi050AdlsJ4JfGXgFzh5Qewle05HU2wdg/we9k/G6VbGkhPNn84yJOKQmTzfdFAapXeodaGyG0wIOWgCcCL1TodryQh8hh' +
'ljPkBSoimKrxMGHp3sg1DVwrVOuBjDxl+YzFWNqCXxo5MZPQEBqWCoNk3MmoK1zcU12KyxG9X1meWesJwt6UueKM0lyrewAdoow8' +
'F7XRrl6/SyiPwu3KOM9G2F4ALWwlvIAN82vCOfoQGJPfJ1S0a2MHNiMLnCZfI28osTfNXqNo5dnrAvPhNRr94czEniQFjbOZvac1' +
'ESImncDgQ/Ar39TTMItg1W1LDdwW9buLbICMBbGLL454awU3wj9f0YJVwIPft4IhMwW/seK9FSVV8Ps1LUosD2fkFJTxlm4+3nI4' +
'ZQuS0PwqM+qetURcpDb1VcxXUsFq0rsduJGCtdls5jBTYs2qsAZ1CIk1XgN+lWbhK1GXUjD4lCYLqr5+B3fakjtBN2RQA8MOVLi0' +
'goSRBQ3nq7DK4W5vh0SDJlFYCeUFHBbdX9ua8s4pkk8U42Vnnt644pg7RFi2G0gs8qyqwKJTIdEx9mZxLjW0RBq2+PAX1jHWqnNs' +
'a+fBLR7idEWV3h5gOqfDfhdVm6Ku57Z0L/LsZd3SJ8ODuntOR5a3G1mieVAiizkzheXcmuVcY2/JSpoUHfg6FOkcWtQvpuMN+QwT' +
'wqLbU28p5FZhoVoKkKXuEuGa9/CkVaZgCfeGxh5ynr2hW9rVjupGjzx7g3MCYhwZoCBq4O1AlKywVohymK0YBvBza9GcZtmiA0uP' +
'sbgsWpAU5NjNHrGcFlcYYVAyw2vk6xpVAh0YSjPZ65jX13VLEeX0inbYi8OcXun5ULV1rGEx3FrRVoIJK40Wm+/LOKSF0Klqgsvc' +
'ZiRcjfe8gW3rvGdOFSMR1Lxn60ZiuFVw64YEBcBuk1FBwgVYNx9qQ94MNfs20c0iGs6V7vsJfseU4j9tafOq1GHdz1Is6BX08ike' +
'irVTaIdmSGdDXcPNJC/a0rp6DTvhKGYC+DShEfvp3migWwxWZDUECvJ4L67qlKCSA9OQxDwXPs2KAjXRbwh4M5Sv9WJ5vprSvIK4' +
'aWzLPFtvMblY9mun7tV+qycxxklJVhQ0gflxEFMpmTOVFzssrvCut2HSrjHp6pgc1JjE2mAzZy+xeZw30txt+xuo5pent6GNokpx' +
'w/hRPu2k6d2oJheDPcWIXIgj5GLzR+iVodtanS4yyDLh0jsKOXZwUOe82gFqecGKgi6afowdKGh9la7CVwk2lYdqVwE1mx6gLzFb' +
'O4ANxNrSlcFqSDHHzxyvPOyTWkDl2hUUlASw2VbrgzBWII64q1MIDPGVBy13Z9eygxkN0dRVWWH4Sp5s/rBgtCCPaVrSzp4VS9ey' +
'FZ6lcw5DCohD8PYy73dzL93xNfrEa6ROOc+z1wfZCmJaRzVuNpvO7B1iMKipNdCpZaqOp90gUGBrFBKKT8OLagWbrhWaPxrCP/x8' +
'ss5gaSBigPLlbUIghO2TdEloGirCcFKXm8bTuFhk27qIxmJBFK8IZwaGZRAyg2OPT82Z2kA00PT0kqG7WKM1oF64w2dwpJ72/UYU' +
'ZCtoDbY6FE/52/G0twqcgtasKoWUOV2DLBPuroN4g9ahpKSLKVRBJDoTNPFlvvm+wNhe4hVkgtt6gdlTfoA8XyUhVNG6Gu94iFSd' +
'CXkhCvMEeBiM8RKYjnwlmkpEnKlqGPqG7d3cc3B4Ugi0tqmzq+cpatvXvQiFdfnaHYVz6ZqS57wpsFutsGKJfb0A2Yh0uWVkiR4u' +
'+hxM+BcLRZHgHBWpSHBszq6OJx4voTtXeRKNlYJVVSznXnHdMa4itgjflnO229HVdIEjvTIv0JEbqMi1dKbVkGvqMf4Bi2eN7q5u' +
'JEdsDSUkXrnhgyiqDGneuVJP5Vus6at8y4v8UUb+l9Xmj+862JYHWsfc75YuBiRoqjYAXqNWzaKqEOZ0sWC5zrgi+deNXFcyrmYV' +
'bVXPYglYs4oN50PDta3rYChw4CqjTkfEV7NUIuAgtMzyKFPUBndYdbPIFmQNcZ3SoTunr3K6UIzjgTiC6Sr6rmsdsH8ju+iRpDIl' +
'qmlU2H9xrX30vOsMpHfz6M9T0oKqRFiqdfS2SoSJ9dqbN2oq9DxnZZanmYpSNVvRDCwzNQbnASbO1CDTzb+kqwKD7qssjxrpxlCp' +
'IKhxZFdlQWuXaMSRvhp9QXFgZxjpmt7WONK/RqiUhI+HLbwdaTMTK1eqCdguSOhtfhSFTlbvNDx1R6Pda8Ww5aXVQpuuFtsdnzKP' +
'q6btqjFOHCEnbB3TrrhUNCi0nB+5OEY2PrXTJu7A3OUE1TjRAgEpOhBJIXEGZps4tTmxdeFpEOpDOloV0pzSfPN7FS0KbWBJZcsb' +
'XeAFIkLICXah0fyDlorz/naxoQxtJ0l5rzUsLqxOaNCKR72PM0gyV0m0TlLBCws9CVMvlYTg0NyVXah7trptlF9nunxb13a+HhKr' +
'gqUnDndQsspI+B/YPaQ6xRoGOyNBNHLkCqLjDJaaY//NCH0zg1yxRBTLCVPxCrOzfr7a/CENY0U9wnm9d2xVaO3qKKv/jh+t6Dc5' +
'OT59OiHt1jJRo8/qxracxdiSFLFVwYoRyRnQcUmvoDK8AFPN1HLWwDc1PZmUe8aegApCIZinmMLUm5snPgZ1eO41iOwoUvlhCpPD' +
'v7W+2ZHEq1HY9lQ86al0Yqce49BYpt5WlL1lVrA4ytIOjRkx8lT+ej0heVjPyydQO8/VjILB5xblISWifVUJdlyVhOLVNCq+piVr' +
'6NXQ3qFXA97BA3rV3uqUOLos3oBc9VNbGa6CnEIXw1bnHZpm0pLKApOebEGEXOPEM0z198Rj9Pw/tOLx49eTicf6lW6MKF8IQEdV' +
'cCaFXnAbQtBu4GxoUJVYOWo/TeCcqFGVUkPWYaVTd6QZA12nqpRTErk3kjkRPmuBQYT8/gRRsZWKdAUgUhxWxfPAC/JV8IXaCUdY' +
'KprmeF9/VQjLyYLisC/dt+zRZZa0ChSMjMXh68npdLmag6ariUXJa+oWrmu2PM6GIlV80ME1PmjEBjV5+8MtGQnzA1xQCLBvRN62' +
'Ufx684dUpIkkalW1ytdqQGzL8Qab+9KFIGFnhU6RyzchTeLpSqn5HlWHdnYfjVUyurpUcqqB/7Sg6ZyFLB/JWg28EaTluuXTHti7' +
'5TOir9MPsIaWW5tDv5nz2J5Puol81oi4iVk84fgYV/jQKShxI/N4adVrItDFqakhTXFkrlKaZ6/aqb0oI+f44+Y/v7qOiJ5wZWbx' +
'Ak3gCsuUmx/yKA6zkXBNFSvdST/X0ujHk3+Sesqb3tRptYL+tpLYsFFv2CGMOxNaN6Nr/Z5a9xDi6hRXOW1TvHz1QxN/6TUNpNP4' +
'akphr5JEWwdfBRtRRr6Or8jXFJ3DnYTlmZmrnK75mqkoIyvImuSYnFm90W03BJE5g9GiMZmucgoVppRd5WplzneukVJY450VH5Cb' +
'tN1OlweTkTeMJCtBDZrOrH1TCncFmk9UtD0TaNNJ3UJhPVZkBzKR/lx1N4xqtmgla+pmPdkwuLMbVMngjEigmtNqrTd4cHVZQR+K' +
'AkNX44TepPvTM3Vxb5pd2DRIsbrBB5RvzS3FW0svg++0uZ+isR9LnIkG4Q75FvZW1mfQlXIVR1gUYngqwahwi8WpiOHQoM0POD4t' +
'W/18Va2rm2U5lLyEhl1BRlTY+OsN+8t6wuPFwdHZ0QV5SF68r5kJx0KeHU3O9qSKhskr8DVbin7/KS6FXiBHwuwfPupsmvFV7o7p' +
'ms1Bi9WAiZzfw4wsl89rZIm2eLFYpXujGU0KWPUKvMGpNHsDhn1VgIc2S7JqXb5lOtjNxEJo0s1XKTd5Apan5+PjMUxTfrr5zTn8' +
'vZicSKim2IZcQ2VPLdPzJFR+ZE1dJqGyfLFMU5/W5qpQ2dScqVDJvuKVXMorgIJKeCdUMG/JVqAq5ixJ+D3PMWhQIHx8Mjk/urhs' +
'EmyW4SyeGjbTtx1coVFRzLU8c6ZQzDLFeub2hJiaYo5lI1UFbDC3gg23UGwgYANzO0tijNwk2RzLMyMJIAza2usC6hBmKj95dnp0' +
'MrmQwBVzmJGrsKNvUsdXgKuGU1XAeaaNC55U4GazMFCAs6jJh4UqwGHJvAu4inDFMssbkEWmr5NOvOoihtFIlgLk5dHp05MJuRj/' +
'5Nn5WAGu6gpUuBJZXABnUZNqwFHTtZpDHUXTX82Vphnw6TIVV4omwF2yJnJ6CnCWbwY43EAAh2eodDs7mpDLza//8tnxhBx88+z5' +
'5GIiActpnL6FXUEUrqSWbauEG5iRFSmw2aZr0u4BGjVXgrAEErZwxoZb9YhVUQ5eRqObZ1LLV0BbRVGiqZLDo4uj88sJTOo/Pbo4' +
'PpWARaxguSJrTmS5OGpLQAWTUFG2Kj3imj4OClApVs3FElA5DgyK+UA9UtA00ugVinFeAijYF0BRI44C3fjZ+eR8TJ6cjGGnEUXx' +
'r/JM5UbTtQJ7qlDMsUxL1yM+SraEzZ7OZoEqasCveE2l+f2tomZVkKXoNEhyuWLUioAsDlmY0/CVSrCD8fOj8zOuQ86PLy5VsML8' +
'bcG7EcraGukWLbBsm2qc6Juz7lXWCicy15ZwTXdxoiN1CM1Fc5UEzxdPF+DBWlHVqm3+9uxyfDYhh5ML8nz8ZHzy7PRI1Y+v6WKp' +
'wDa1ZqghaimzfJNpsDV1P/VnfJyphM02LdVa09ks2qZB/J2637dsU1EiOaz66dKPz5+dHMDuB8dnj4GOCvXWGVSyMkVHMnNgKpYb' +
'xkfilE+pIy3TakicyJEpOtJHYakljk5dc4vECQAZ7LCgq0jXdFC2BXR4hko7mMh+QR6fPLt8Nj671Kj26m1cJDSNCsWyTR2+dKkC' +
'zLaHripugeXyScwKW0YDjS0t6ogVeBVgMweXRnYA5laUY7ScYwZC0o3ZtqtAFibZKtLk7fgQ9lk5+Kuvj84VSXs7xftUANlmYDPN' +
'c/TQXkrP0TbD7hHF0nM0fUcDKBpsNdXDXWIWiPE927zH8ZMJ3zmGnACxzs/GCr2gIhGphtq1THT9KloNbmCoxYKQmlaRObWZZqiH' +
'4XUuFq4fhLlBKh/aJmdvAZo4R4Xu/OgYVMgReXJ0ophp3qZUG2ibamrRt8KGWuSzByVMgRW5M6qpDsd0h4rqsGbejH2oug9sxZDh' +
'7wooF+PnY9D0k2fn40PNl1rTVA1cnMiiumm2zIZpHrRMc7UkXZpmzxyoNAopOiA7FAXO8tcIZJviyZWKz2lRKMbZV8CbHByBtn96' +
'Pnn87OxQoVUWMlwBWxtn29eo5ViBRi1LDGnf5U5V96iMWNU62mnEBHjT1XTalC1bOAqVushy3Vd8Mj7Z/M3Pjseg34/Pji8Vsl3R' +
'hL5R3UTPtND4SqXhOKbGhWbDTZw6QaBrQdvU4GLWlGH+voMLawPWqTQGpq0qDbxGczsuLo/Ar5+cfs3Xe1aakBawO4VUhbTh2Jtg' +
'ZLWoxWmowrrhVIGK8vkwlSslpo1tl61WCB2ZAy1iKbmX2DbI5882vzwbX5CnR+eHx4eqKsxXcapYLZPZPFCWzlRoOZqSj8yge/2t' +
'VPI2tTQHeBYwq1vKnG2gDQDHqn6PNQ14eHx6dHYBPsbzyfGh6l/gCp5ar5ueKlWW1+A+37QaUiXHq1V0Ck3XVU1W1V7WxX3ODu6D' +
'cZKqZwibwGhW+Ovjr0+OJ5dHB7DR1cH4TBEr3HsjV+TKCs2ZrXkXJh85KiFzzNluiwVWT4OsKnt2hl9bCGWZurWaZpnuym/+7hls' +
'wX50calFJ2rfWq3hxRDOSsO7FtVcwRk4g7t5z3FgELLGe760wjrv+ds9Jiu0XDX8qk5RPQwodYJ/cfbs+dGZIlEL6FHkMWqtLuyZ' +
'N1DVhTVzIo1YPHZWlSDzcLh2zYa+PXQjDbCZZEMdMG+bLQ4tim7ONj+wCpQPx+TkmcJ+KZRXm7GyGelOkzk0pxoLQiZxtptclmsN' +
'VNU+82bmVuFyt8TKJjVD1cWIVlqsbHtqegqsMGQTT8fnahqALQumxsqOTfFFK9hsK3SchjnWnXfbD/1IU4OuY7qzm5njTzDGldEa' +
'X6DZGqtOxpyu0pJFWvbX1HIAsPeLGpS4LcNFGdPzG9bAsrU8qTULtuYSh1uzvztNV3em48nRydHx+ZgcoT+vOB0JDWM1VDGn9kwj' +
'38C2HF/zOiJLt2KBGTGmWzGHeoqvyMzZYEavSby1JM63bSe4JtkxOR9v/lcwZYcTIiJnRfPTtRqo+OBaKJokEDHrrmjZjzT67Y6W' +
't2XdOuLlQI+X8U1VuI5Ojy83fye2bjx5NiYH3xwdj1UTsICJr6pVMy23EWIy295ZnJiaUxZ6ml9lBWqIyUI2m1kf5lcF5lT1E8ts' +
'Me3iTTWZf3qs5quOVXvAx2rJhPdUy5sykXXenvBmNDB1W8DMmaPkTWfBdLoto7PLHW4kvHMaa5qFZ28mXNxUrcJLGpXVdkxPs9qm' +
'6WhWO+pgSWvAN++oWHJq+qavsmRAfW8LS1aBGS3mjYwpf66aMf3uZVUtezq+uDh+jvWy92IHtNGLju3AbmEDMBiXIrb+gkds3fHq' +
'U/e4emlUu1uNXnTs63R7Ozm9NMQeTvCcrv2KbnGHopdGtTcRPKxr451b3mrnpVFvsgPUam8gcztbxrw0lM1iRi+69z65rd1OXhpi' +
'n5PRi+YGHbe8JcdLg2/GMXqh7SBxa3tGwP3ljhCjF13bGtzyRgYgVmILg9GLjoH7f4YR+y+Narg+Eqw93f2W57m/NOpJ7gBiY3T4' +
'Jw4L58BUk6dHLzqGUd/y+OmXhj54GsSrMer4zzbcGBh0zkW6e3Tupw7LrYGrx+QiV7ZmsP5rTF19aSiTQpFVu4Z7/rnHeb40qnmT' +
'SOiOsZD/CoMgwU5VcwxBLXWOG/zzDRh8aYjRgoCCroFz/3ONmJNdTT89Gj+dnP31+PLynPtqYtIc4lgf5XZr89teGnxy2+hFx1Cz' +
'W5xkhoyLM8zAt2kN/7rViV/Anzgjq3Jq6pFZtzknC11dbHoZvdgyaeoWxku9NHheF3hAndN0y8OZBBuIsUyqr6FOLLqlMUUgwHxA' +
'EfCCOtbn1mb51OwmpviMXnRMvPnUMTfIZ2LADYYhjVEvtz7fBXxbnOwyetE5tuQ2ZpW8NMSUEqTNlkEetzK946VRz+0AeJRhFrcw' +
'wQJQhbMrQAe0Jzl80vgGfHE+uEFY4Xp2wa0NLABPvBpVgN5Ga0H9J6yiF9Iu6xCA/+aC8NtbBQ5+YrX+e/Sivb75lhc11xFFvZwZ' +
'w+nm8tvbWnP70lBW2yqaUy4T/cS1oQr65KrQWqHJBY63sqoRwiNlPSPyd2MJ3m2vuxPcKFbcjV5sWRX2EUvBAJh6EZjg8cZSpY9c' +
'n4REF+t90D3T1sp87AIZsFra0pjRi62LND55ZUaF9ky40p2rAv4HXQogfWZwlv/6bHzKs5v14YPx+aFYH1Cvh+9YaMTIOf9Brt3w' +
'QtfkiWFcC3FRBSYiZotiSCfTatYOX2vC5TZO40V8pRK0DwwWgrTunVoOscmJC6mFuU+Snk0CcmKbZEjmPZ+8U7a9Xi3Vhac8h3oo' +
'DirrrMXCBPGeE+Eqh3PwSEaCgXn+TIyy+gokVH0lF9b4HwzB7bY84sNCcYecOvDlICABTMhyYQqHrcyDWuUxVbcQRl33nCXZO33l' +
'omgMFm93Cu9RBeaRQKYhkgJaki9nIc2vqOoEU/WdHRKQuWXhazpkbnn4KSDzITm1BsQniUt80nOJr0xm5X2lVYMmXSzjXDgyoTpK' +
'33fkG5+zEEJcEcDLeKsmMricWQmbXmhUtolDQniFARn2PTKAt6QDMiAmsYhFepZLTBKaPafvEac3IIOe5ajU53kMdR055jWexDkt' +
'Nz/kcdY5zVC89DNltkaWT+OSJty0QWafrYSd5KN5o0x4HmmYQXmhAYVlk0UvICahwAnw8ibMQdK+9/CAOHveNy1yag1hDJLdU1hm' +
'zbeWrrAPL4X6rDE5je+KLgD5yvaATRD3i833b+JFvbbWNQm9ynLaeF/gZA8414ExhsAl1CMeMfFVhz1H+wo0MonTs8mgh+z/Tt3W' +
'XHnbzS8XfHvlo3pYe3vVn3jnMSawWTFjYj+dit8Zd8M609oqFD5xyDog1Cc+vqgJb2aS5w7Bn+YuWXvkG5+8I6eWWx+Y91z19cM8' +
'LrUdaPUaTOfy4grpw4YbhhY9yqYY0MvNxZqYJ4ndd4nft8mJDchNeh5x+y45sQZ9DwhzAhzi931y4osDoFvgDAdO9/t+rx9oKpC3' +
'Saf1FOeMfF3N4WtP26teX7iRlR9Se4qNLdFaGvDE8ghoD4c4JAHu7rkgqV7PA1SjOkx8VZ8UqyUk8ltq8AKP086p35WaLohHji6e' +
'Hh0cj48vpG1zGqUZCHRpyRbErX7gkXSaYQDcIsHa5XIY4CcukHAoqD4B9ycA4anlgyCLzyiuPfwc4GH+WYq0shIbUpvKOBk1/7nX' +
'NWS/W5OCfcxWIY+NoL6RIaUaEHlkbeFbw2tYLqlV0hBU0JAMK5UU6N97cEBddMr3RevYXk3sx9ieXixfG1J6lq2l9GCQQzMCaen/' +
'ZACS7IOOcftezyGDvtcbkCEJe27Pgs89F/8dkucozqiDEqCj23OVt9fffMW39oIZSw1ba7qK5RJlPE3li6i4w+eUZbq2GbPgdYgP' +
'4mAS6vZBrD2hmobcjNk9C0xZz+55JOz1HWL13Z5F7L7ds4nd98kBCjr6El7fJXhjRdKvtOmHCOIT6GjRRb1uzhYgXraCQF4FHWhF' +
'0BZAaysAlvJJYuGbAPv75MQDLhKU69lgl6tv8ott8d968it+Uydl5uVK3RbkcX2gPY5DdYuEcYAcmUh5qHUhNCfw6WdPeULsk+z0' +
'gKwt+OSRYd8Ggg16Vs+Cf/tuz4F/Sdiz+gExew7pg9m04TyTOMQnVh/8Kxe+Wn04GX+tzsGLTcQRIKZvA6crOjNu7IxeDbBU82W1' +
'aQ0ppa6iNbeUVNWq7ILGWU6YoiwbmHLJesD1CNDSJ0H9xUL1zz+DqwZmwSJzS1H5dJlBHMmTR4u35TwOq85D1UqN8bTNH5dtWyvm' +
'7FTOwtOjk81/mIzIV76502oBW6SbP65Z0icTfX4FDycpT8W1jbJDABYwZMQjFvqiaIiDvkdOPDDENjkZgHWzQb6TQc/S/SBwE5Nt' +
'4B5kVV7wuD5xqzMtobU8s+XYSRArH882KyeP/CUWFVKkMNTum3Ba5MAlFoID9LNB15IxfPf6lb+HxKeNYyYBF/zA5peZ/B78ju+Q' +
'GwLkF8CWBdibD5QhXXFJ+c6cnbh5Kmpfyg6ekrWrnq0makQJCRs5pL2RuDHQ9qyirE9OVznmRNfxmrbpHiBgzy2UW5BElwR9txcA' +
'yGHP7fs9q+/3gp7XC3qWSZ4D3O8EoDbXefD/E8snQ8WvhBxqhNuvdvOD+B1TNsmCFjtd5QroLWlYJHtaOcqQJxL10HW81jjABs10' +
'YLkEPDjLBH4fkFP8FzwZr/oM3AFOs0tCh1jEQ33mkxB0Xs/rOT2/h4bY44Kv2GClA2ML5Jf1Gep4xK1etiR4c+iMSCN8pfYGKeSH' +
'zBfyRDXy9wOyCwCZi4ddtHpg2wj6V7aJh7kxtIZw3Gns9Af9CNuAv6hOIEfVBvZbfd8acpHGiQvp/0KqsPZ5vxqamtOr6MAO4+eA' +
'sQOvlRs7X//aq0yfDcESXjTAT9zD9TBrID5VHk6CwXnfk75y/X0oTgHpCKTPzH9X5ryv3m3DGORKQpHQo+Rk9a5zXlBLcUJpZ11f' +
'apCvoABIxWjUSMQ2BsECWhV4duMN7MIcvB+HO9cD/ATHTATYBXEJwGwESkQGdYF0q8abiO2sD+vTtvo8qi3g8WbVHqjZgUweR/Wg' +
'BM4t446kPADHbkhcru2LAbdqAcg48XsDgsouIBfo7eEV78gH8JC2jdRWacgScgwrFuMs3+Wi1zigwqfH4pU6Lx2yS6zkCl9WOHb5' +
'6pwxIbAgvvhrWeC1BwT+L7z2vi/8dnDT+3bPxU9eH/AE7jlaB/Tc4QdUrk7fBwPCPXhfePCEh86aj7SII1T73Voy42CRU3HW9QqS' +
'tysI95hxT+lnTzWP6DGUT3PsLSVFNoWmKchsdfrIaPop/OEf0VMetI/18CBcB9mKNeQaLa9vY/jWD3pWHzzmIRpR7uWCHbHBY+7b' +
'xMJ/AXXgNPcd4iNWh/jX7Qvn2UVnGTBfnw3eMrrPgx7e2AO3XOL221WMs+ATiLojWA6lo5cPiyeP41T3xBisQ5lK5NYjlUaNbhBt' +
'7/ivLNP8Ag9JVa2i/Yyl89UCMxGEXq2gBKRrGEjIQlCF6eMTyMYloFgg4QnqB0LKHvpg76pwSs81QG98WmUJt8EsXdBImJ+OvKKu' +
'fFTwPbPlihqkZ8tGJe6S8WSMbMNT+rruFVtUrC8Y6sDFPw56m8CGhUUqW4Lep2UJv9PBEzFhhhfaJv61EUk2urBFDy/uyYsdcbGF' +
'51YPfdeas7ZXdXU2EFgNWUNDxNPGu7y2g8nF6eRk8+snxweTkYxPsHe7al+EmOzi2VNomn8+5tWRJRS5eX8kYbKxnBemeF2KFKsr' +
'zEhvSamgAEOUaRJqo8TYQlhBpFoHe/youPLAAnNmDUmAiLTq40Mw3h78g7WE+nQfYiL4dwiHbXlBQOAmHk8wg+/piqw314UaB8OQ' +
'5Ii36XfiHreQAotZnbOlcqIjHe6IVuAKmlvyytIbMnxc8bw+KbMQq+a5vnNhuPkBo208h2eFqq6Uhjv558z/EF7G4V6YAx6r0Blq' +
'wqDeO7wTf0dvNr/Pw5gvSbhQzq08KeqEO5gXVjXw5la8lCQrbM3nObME8t11laR2xqsG6z7BvE3ll6NPIm7IFUcz8dD3gUNR4QsO' +
'Ba4xIeYKgHOwHOQi6sDQgFWBvwUalD7EczaBA6e+MMUNfhd3g3vYwroP8G5u38K7wd9Ta8AjwS1X22bfl5f3xOU9cbkeEGX1iNoy' +
'p2mBFXRY3tKKizLytDpzezLvfHwG89wOj84uj0YY5cKVGBqJTxmBqVMT8nR8PlabaXkbmNJwLprDRPvOwsC6c9V3kJedybObZJTJ' +
'qcUVMqaQXPkR04o21xBDsrabU6GL3Tg6qHpR+bjoou7AiYtdZqyBMvEoEtYXV76kWBpQ9bLV/mNHyyt61YXWKgi7S63eqTiD8CfA' +
'NJJtkRMYQMujoIDMA5E0ee4islysOqDAJxByg7qEzz384mFU7vR4TCXC9Z4aQUXxmpujHdh7nOULSg6rM7cGng10iXYOflOy+X/I' +
'48n56ZgcHj+HdWzAUQJ7BonTNUvDOjdVReBiKwpkxfXm+xy7mQVLtoTfI4se15uoQjG7ipw1bB9CZkRmMpHDAD/CDwgtdDYD4qET' +
'GmBJ+XQAKsJGVwM0CMow/IZ/feL2MTAC5TEgcG4AjmwfaOX3A35laOMNh2BLey7+9XtBH1z/IV5p8UstiBKG/QAWlpF7X0LsXtKC' +
'5Awb1UFPRhmZxwWWqSm5g9nqzR8jbLAm01WcRHfJl/dEgwaMnP/67XFEHpI7cXSXPHxETibjw8mzyz78VPRncRrdCeF42I8j8vDh' +
'QwLn/ft/r5/3wqyXueGo1i335Ht485u+hh9eb7kpPxHv+tm9L+GMhw8JrA0/+2ZCjg83/9sZzvkeT8jp5HBCvjm+uNz8GobS4pmf' +
'EUImZJpkITbjxW8yAk1sAhNZjQijaiuNMvLN5ekJ4XsIZXD9Mo/TMF7SBMw96Lg7B9+Mzy/uXfx0cn54cY+PvrxrkCinr39Kc4g1' +
'ITdYMN5WA7eoJPue0IdM+Z2ELBUsOzk/fnJ8Nj6+MFAz5CzMY+5R9yWhLi4n538FGL2DCH3/GSGwuiAs35CHJF0liUF+Sh4S1zQN' +
'8g15SAbwAVpvzL5vG6SMF+wsew3fkWsuHh6MT//6300mp22eGZFw848L8LLpDPybiJI42vwhhbHo8EL8ySC3rH72cg754YfEMkhI' +
'Fz+r3iSki7/iL3NfXPZTeEsY6WqQn8J74g6c5Pnx0U//un5//CaAwLfFAaJAQkq+pbjSAtZx5jThGyks6Qgxt8gSqCkaJL5a0UQR' +
'AvnSJSQxHpL9ZULfxunVvkHOQOuc/PVjeOe+a5DVsgaKpWwRswL6l17el3fI5ZFZlpM7cDjmmI3JA+J590n81Vd3+an95aqY33n/' +
'ZnRKy3k/B1dmceeu8bbxPde/f2n1/a/6rlG+bhz3+3bw3V189CoNyzhLSZjQxfLO2qDG9O572IFwladk/YD+Gzq6s340/TfT0fru' +
'ffKdegnc7o52PiVfEf1Jd6Y92rwuSy/CnLH0jrwQLAGcBUhAAQHcfEbI+zga7eMi132DgKEY7Z/BN+4kxtm+QXC+8Ghf7FzD92H+' +
'+SrGQSMY7RVxwtIwzgo4GwcCj0yDRIurkWWQYslYBB/4QN6RZYDI0XyR5aP9z62pTT173+AH7NE+zIrwHWffAB+xnMMpphU60b5B' +
'ildxOtr/nAVTNwjhElwlDJfgeCM4I6T5DA9At9c+OJvFKzSC3xkVrGK9bQ3tBf9ODmi+YEW8aALMt5nQ8od4QOzQXUMcmNCoSsM5' +
'bqHJoYeR4tcgIJhZvu2rCHBh0IKrIAAmS1r2LgRwh0dBAFSUXMDZnCULVjZQwJcC1xg4iOHrimGNvwm+I3dvx9Afv1lmA3gLoJ8v' +
'cayNAF2Svm86EnhAiQq/M3Rtd6bCbw2sCDGiMIBvzST8w9nUDV0dfhge14AfD6zjIssb4OMC5Rr6c/gmdmlvAu8K2gtaS1QITqjh' +
'd7wKfsuTbFDjwvYUZAQKMnReGFBrhlSrceFEMHJZ5QXXMi0mcTEzQ3NIdVwMWTjVcAFzYrcIA66flrKAX8lhtgLJbmLDk3vTS1Zw' +
'm6wAW9ZyVLgKKgADHBeuggpPRYXOF9Mg8M2piguPuY6pKgab2Zbp7pYLyJVquABXV5cLg4R59jptYEYs9K5Rc8gWm39J46xTSPhY' +
'fcy4Ssz4LSExa9T4CpPUmPElZixbwYytIcaFQRdME5gQBqWqAuObnmVKxISuTwcNJrFt19UFhh+YZ3laCLxAul3+JnFTr06vsXNc' +
'HcH1Vk308Bn0WKaS6Bm20CM5ZyjRU2NnqGBHFSFHww4M1fZM3Z7AmGgFOyY1fSuQ2JkOaRANVezwTJ6CnYA6s1moqROVa2pMiQsl' +
'pnBpfY2lx5s/pPEbIpbZRy11EwjtauvK1jYV9UMLuZysRp3tCtTBxggSdQJ3eLDCne0quHMbpsimZqCrH5hEpoqcD/MtVfXTFrmA' +
'ooS1RC6EWeUCX6/j9KrFZZDJU3AHXQM16nDFG8A9mRZxFNO0hbyhwNZAR56vIm+hdAJI3S2RN5DIc2vkqWKpIU9XWLZjm7pcmlMY' +
'm6nKpWWZFpXYC6KAUqfpyVCz4ckMWEMui2X8ijXQJ65U0FfX2RUdtsK195fqT7p3ZwqLZ2lYtC0Vi1hX3fyxKOKFZEHcjxiw6IDl' +
'r7A4EFh0VHfAUZWbryHRpE7khRoSXYvaVBVf3wrQPajFNxqyQEUirwp3uYPbxLeDHcU1itPEBz3UyByvcZDCE5psvg9L/ouOS0sg' +
'L9BxGai4THDtqcaPvsRkIDE5rBAZSESq3Bg03CockNdwq3RZhkmUqivBgoijbbv5rBXjNuSFdMmaYo2uKeLx3pckLlkKgzTyrBhB' +
'Q2u2xHJUkn1LectGgds5QyJezDvBmBApwFep1QR4sqJ5FMvZFy38C8/d0X1Xx1G9OViDVw+bkfo0qEy1C04cpwFu34xEcNFo11Tw' +
'azLYLWbW3TlkZldnZlulQTSc+ToNWrFNzd0qM++mQXUPeDm+Dcpov9r8dh8W7IkNUOSpku3FMA/pLlNcCitXh7bQLiIGV1chrmbF' +
'Upi+QLBsqShiv8K6J3WIXQVTnmrFPKlC7IZ/ZFPAu8b5JgyAVrEe6R4An6e60wOoA4qteng3CaobNknAt7ltEKHlRsghKbouB19U' +
'GZfSIoWIXzxdAjxPJQXMeokXLM4zvoEifNK0OieJrwqCy0ni9xUxUKSgr+siN3KChi4KLVvXRa7JNL8CZ3FeE+IOqPArpC76AIpU' +
'N2xSRGxN2CBJQ42FWcJ4LZ2fPsa11nOWb36IRYEgpLzGMhML4biSU9SZOodG+jksZAncVw8z2vslin3t6VXMlweJJDs19Dk0otOJ' +
'5HQZR02b7buSuorAVX7jAEhekXcoJc4xSMLo8iA6XSWjvh9oxA4Dq+EGDaiwMzWxbYcGSjwvL5HEhv8UYvNtgzBuy7PRfrGMI/Z2' +
'X41QMN1xU1ri2YqrNFdCGTGepZ58sJMIPPATq9sJpAQKTHem0COh7bjdWlcjE0e12htIg2/3fUGFQHVAPRn5wDZ3ROx5xTn7Q9Mq' +
'oT3ARNvWVELLkQJP3prWZBB46zI43OG6GT3EYyQ99CFG0uOq1qJUjcI7ScODzmpFC2xatmDJnN6LMLmB6+NaU4ug64JdrWKoI8i4' +
'1KoJFKgECgSBhqpLNlDo4xvitg2JCXSJqZGqZDpME+P3ilR1kvBDMoDiACdVnKM6qeWFx2SfqPu+OTrf/Pr4ot5NbXIxIsucwQij' +
'WZbjmKWcieWLRrVsWXh5K5zhkGSKQqznRUlZFIs5xpvfKcTu2ufO4rHzFc3FakIcpLSOYXm1mBuF43oYmfHFZwVL1vSKLaTPZ9t1' +
'fkZRhsLvthzV1g1UMQx04uracEhte6DS1meeq9G2qQ27MnoNN7y+hNNWxds1BK5R1yIxni9FkE/N6vC1zzIoJ1xHDR6Mu7D8OxSq' +
'j9fXFQEDTbhaxEAnmMsiGliUsFzSAzwKQRGn9sItzf0IpP/hgmZUSDIADxJfZOQ2Q/aBPWuE7JEesruWj77jzXOM9T04dWpMttWk' +
'N/WnA3pzKonEt5K+FWPFOujEOyPYbjqJPevXWdYcMtaeLFYTxnMkYRSyiGS3rQT6Q0+hiS4methfM7QkBLU9/0PFpJHTrP0K4TRI' +
'ZN3cYm0XGOlD3PuSfDM5PTobPzk6hUo3TAw/geh2Qa8yyJbwQvKU5lNKwjh9R/matSX0mMCcWGhCSyk8moCdwvVZkBiAujO9V4+d' +
'wV6L2qBNcxg7BLVqbtAgvw8ajr5bJfxWyzyb4con0Lj1VDZWpxChWYU8RX0Nb3t5fgw71cHq+SYX8fvd8Wyzb5om2fyfxLnbJ7xH' +
'GVZY0LzEfdZhjAZkM0rQRsQ5xNX0OEWLe799RdvjTLqacXEWnUHGOc6HyuRonWsYmOdYwGFIKQ6DEVj/029/9/d/+u2v/tuPv/jl' +
'j3//t//9v/xKRb/Rwr6GlK3bnSqZfM+SQhBIIaiShrXLZvdN6Th7EDgpQuDpcdLMrYL/Sgpq81FLwdSmPvsURyDjWP+42Gi7NKAO' +
'/O6zl/dlF8g346+PT/huUZt/ODs+GJM7fLLy+C5Ovx4fjsnXk7Ojg4lsBjkDNtr8HvvQ6JLmfGbQPYhdxeqnJcxz4bSGtS84JAU4' +
'ARwNXKa7zOPM4F0d4IvzLpKKQ6soDDo8SkgFw3KBELo6YWFgTiOGLApF8moK9ENo4RAV8tGL/cYY6H1j/9PHQO+/hBeuK9PwlO5J' +
'0PvG/idOghaPEhXg0Yv9xjBoDs/tDIMWz+LlVnhUax40PO3W5kFXWOQlTXheayT0vrF/uyOhxTOrYiFQrjEVGkh2G1OhxZNk6W30' +
'Yr89GBoQejuDocXzeAFr9GJfnQ3NmeQWZ0OLh2HFZ/Rivx4PvW/s39Z46OoRsvQxerHfnBC9b+zf7oToStxE7WD0Yr8xJBpQeetD' +
'osVTRb4cideYE93kyk+eEy0eWWWLAVB1VLQE8yNHRUuQqlzn6MV+Y1r0Vm3ysdOixUO1RB2InTowet/Y/3MNjK5Yds6lvWNmdJd8' +
'fNjMaA3EOuOCfKqPjd439v8VxkaL15ERLTJva3I0yOmfd3K0eBERvCHRm8OjVVP5ZxseXRm1KnYBpdWaH71v7P/55keLN+DuOiCi' +
'NUJa1WH/M4yQ3n/52Xf3P8MmyP4sy49oOL9TtU7eCe9WLbvLh5UL+AJaqrGPNJ7dWd59T8L+khZFvGZndMEeLqH9WR47ZEX4cPnC' +
'egntltADCjfj3chqzyUfVl0HQD/Br2T8bpV0t1xWQ/jCZPN9UQAnSSlU2y5h55XRPvZlcwc+FE6644U8hx5mOYPYgYrsrmjUTFg6' +
'ck2ZXIBph0ruNeTTVLn972qRvAR/ANejxHk2qgZb0xLstV0PRxVa8j7BTF3JQ6wCZn6tWV7DMawBmWavMSLKs9eFqK9WAPHJSRpA' +
's5m9r/ZeAkxOAOFOVM55fs5Tk1ww8riG8WtalGJyLw7a7m6F5K45DIfFQYFG7QAn4hqlI1LQoqRVaiGU+bYBlobFq8NuvcysX90S' +
'rw6l5frVeU/KqzQLX0FuRckCgWDXUFR8gjO8RSvflsbGc32xW93dqLVlOeYuppLdPTUgvHDHAXEEHA6UpXLWasUVTZeaCHS3YvJy' +
'Vx1CyIxi3ZOovbV3zVuLlsj6rZkzk+h3K/S7MJKzpEnRePE1b3Ljr83XIqH7Tc6zN7S7OfCo9nnz7I06bbx+5YG365Vl64V4Zdxb' +
'cl/pHawYZppli8b7ylnlLYEW48q7W/YaIu225pnTVZktNt/DioNCSLxSNzG7pdht0ALm0mm0MKdSioOKFrYqxcNOfuJT0mVOCb/y' +
'YendrXaVrNQRBI6YjrJcalRrNyfxMWga/89qsti1DvJ0QXakHAPBYHbtT0eDpmLis9i71BMW/1v1SbUP7kmcy8kn5CvuAshah0Ka' +
'Tu0kUtrdQNkVUK4G1KACCvsD1Mqkqqr4/HfZcSwOVHOt6JaOtIssFONjcTT8olqFC8kPiANhzu6ioYLtQEL5Kl2FsKmZDmjdbqda' +
'EL8GtDIgOpx2rYWxBFvM4SNPn/E8H+dQpQkUZtDLmhZ8I082f1gwZRr9luaxWgArIKVh/Ta7osTBcfVKWeXGFtbxVeTEa0ANKed5' +
'9voANiUdObr2wQ0pt3LEoMLUQMOUqdgrW8NOYEv04Ph8ab7qGIdPz9/S1TUWSzHE0kIcnQyz93ERJnYo5Uxp6BqoUrxkYC5V8PiO' +
'y1uUq1NLse9rnoQtoQs61a4Y11/Ddsq/k+erJIQCdkfPIPcxqhMh6qZr7IwDp6OaTDzF4Z7SWVL4nL5h+zdXrw5PSKcjMD0K4TxP' +
'yrKvqFqVhlbfUlgc9g6QLA7fdrWIcfcDTZA6xUXJi1bhZc4NatXmrEBahG/LObvGSKps6tS2xAs0aAMFWkshpA6t6amExYYPhbC8' +
'ASTKCJ8s0oKYuy/VEL9aMUN8U3WI8EBe0V4Kz87pYsHyJmVFYr8LWLemrKq8bEUksT9BVV5aL4kGum3fRvtmtT+DXHckDtS7NLSw' +
'5t9ICXrVEGddDyoctbhOGXrebm3o3dwXq/wVXaIsRRV6W3gM2go+pkVT25tCd/A6ymhae0zDwfNVBw/yfbv8O9f0tjh4/nV8KkME' +
'D1tpW7EOlo4VtbONN/vDj8JYtT+EbLsTB+ptNlr4CrrNjrLLhRTkpmfvDsyd5qfu8VXdkJqfwLECBA3MJoIqpWVrDNXqCfuoflNl' +
'P5BWaKlvDtL2XbgL+hj3BKlKOJ2oWikD2IvNDzJ6G5o7ve66Ma1L9flVMOTbmgj6mn+qMJcS4m1HZOWl+x/XNAVle1R0k5Pj06c4' +
'D6jRQVo3SFGR9ap2V8HULmwYAk6/VKf1Jipqa3ZW7aMiacIfSNodcqL5I6sTxTmLMS0LD2LFqHvbFelS+aYq/km5b1SvPNpPYBf4' +
'FBdu3ziwGFT+tqfTzZGc/kGKgAO+pVLdUgX1VjFtnRAx8lT+eC1auefO92KDbHuu7iYD7wyDGMJ6XxnpxrkKQsVrqTh9TUvWUhyh' +
'vVVxBLwNKh0N7C2myFHZ/UboEw9UlgfIzW+aCRHo2+OHr0UZ9+krTQCleNw8Z1TtUiVVh7qrTKtDU9MXKuJykPYmK8KE4S1+8VAo' +
'kK0BbqApEEVnVLH8TbkRnXPdlPONfRqJGrGxz02Q6XRZ9kHTsmPScHf+xnXNpoHXBVxa/MF1Fj9igwq3/WFnzGHe0OKLhU43wG2H' +
'Aq4aWMY7O1UZ3wOy6iapJ0eDbpYKuN4qSTJ+dWRX+9JYpZWrMz4nDWTNqy2XRnLLwGrac6cI2AN7lwhE9HX6AaoYJhUJEWiEStvi' +
'wpuIQI2B63RytVVUK3COMnKOv23+86trMOsJ46aNAE83P+RRHGYd04S7kOpaKlIxtJYolS95Y88EZol35gOHekppqxhsDU1vjOtW' +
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
'2J1XSycvlZa75m5kTnPft5RUQLf27aqT721ryI5Iqfdsk19xfIf7HX1KoGDwhF4l+BMgW2MVxAXlfwbwnnfXaHbD5gNAQodG4G/6' +
'8exzp076rwI/L580oIny6U6ChqOVDi10mJtPPy378t48K/tSA7sB2CakI/hDpWbh+RXMYf4cQG7VnwPIT5kGsEuglu/FwVL+1vIt' +
'KJUKLie/9XjLels/Bzv8DUkQ4iCXbTHYd90GdWUNbQX9RrU0xNuieioEjtIGUFSPhVWre9N0JlEX0vg00iMzD4e8gcFJ+dVyG2at' +
'FvMDMxOgn2gEsyHePYv5CuJZNxlIt4U8pSaYq4k8nfVfS4LXkecPD1tTriClGk9L5MyyMzSJqWsWhSYbBo6DTcUGAa9H2hSTk9X0' +
'iJ1dQH0VPGL1z+Bqh/4BpGPhkyrCBViuN/hWNShnDsgUeDAcAVgeMYQ3SJp8SauAP6zVhsSbuEYPZKAi8JMywXG/UnzKpUkNQGsL' +
'9gha7+2zKPasY0/V51+5icQKKdwcNhqtCzxwoVbzNsYRzrcYIgBbdgsTqNT8jlsIyyawN7EsBRDAV7+hHcvbSvh7ednI/b6F9VrI' +
'zoJMuC5z59tzXc6I3VTOs1HABkd04y1lg1GQuFukwd14uRx8rPcx1kOC5P0Z8Zsy3hRzztnAjTrlBBjGQmSaJ1EiPvG5mNdcT1XF' +
'P1yuSn7RpHudhuizb8CA1dNQYjVkNKF2243ucTHCjNiUf5hUQIhrV9h4jbRlbenMMbWs87YrINmkZ5HedbgrAfNGpGdfNPe1L8HF' +
'KbXpaV+s0RWqOoJDfVtUtYAbs3mkP9RNW/f6RNncUR97wTHWNCck38BWU55KBLCGf/+aYhIyHeUOURd/gIWI5B0BMIYVPV1oXMqu' +
'OsGjZZDwR10IOuwG/5CgeXwuwKUMJ8l7i1CdOsfxbQBPJireYIOhNym5wOEEigedEjwtMGiZ4qkJxJBlQ13H6QcgXZx7Awo7JORa' +
'1dBRHEFvzefM9+JotB3fYwtogCrfUGWMDJtUXdWIfQRTsp72fNNHHHTzSKeus5+/avphvsIgmTJjWZD3zBg2MOn85x1dwrcB4peT' +
'gkmhv//5z57QMqiNK5UGJ64yOO1J13dyqArQe4GW4QaR4U57BAbLfO/0SK9+IK5VvAMzV4+24LT3/s5jPdxi1MNzj8vxYjFOj+Ab' +
'MSwK82U4PRP6oVoKR2VOplUJ4hF47STIp3eFXIsaJ85YX0MT/KumuVUhN6B7GgRpx/YUXeYXYH6C/IBkTJ1rzgXTp52ol2roEs0s' +
'ug1D/ubjujoVey3TqltY0ZO6y52G+h/fi1TSrH5+l2A4+XXEE8LAjYbsbD8bqFfzOXqntiHoIuPKF3Ep9remEx9fHU6LipNRRbxN' +
'R5pTJRcWeeKpFsXrROPLe+k6v5lxUMZH+Rx4VM3gkokJSYbnT6+0ELOOR5jeypUYHKG9gImolQbM96Yt71Bq1iH3vaTXMmNueJXE' +
'T0v9S0bIGxTEIROwiLU2QWMvlhJYPlVKGJiboXvPrgapJWi9F44DwLoHYJyPIfW82KBx9xzEqXYQgkkMEt/BsENImWvvYf2bYrkd' +
'X8unOEi1g1YDCM6r9U32GcrlQkRj62ec11RU0/gYed7Jpda9iDZVR5Vwda6booJgjm11rDY6HuGwK6zzMGWv28qZokGGqco1GfLr' +
'g0zHc+4StoXW6LDvxPiqRfLMBJkuQYr5D+w96rxG377xitXm5T8P5XHiLLuyHmuGN8lJFiviJIsVeXEWqy4niaDQgHmkDdO7gSpv' +
'0APmYnZPHVEAjy6mMX7FM10V1s4l44fVhj1/HeajBeG6FerR63UFOZYeSu+th0k/4AUm/ZiZciSm73B7x4/ThXz2ccqJsbOwEFuN' +
'dTeaMeedHTdGcBbpQNM31nL2td2jtub6/6q4r4/F3pxuHIGASoK0UkMKZCPs6cKZy8U1EHW1X/Zk4Df2EMqeKrGPOtOxKsZlq0hQ' +
'Ov1qGslfyNLXsgx/6xlKcrQFXzRFuSTTBukfmCJFAECPhjLHtnqvWZrsNKnRIorCYkK+UEurIMRTbl+cyMHPPYeGoa8p6wyK0kwT' +
'K0b5fU026CiS+loaZKGHfAl5Tk4x4ChIte8GBRpAJLAgvTwt5yK103LK2zVTfWCHoHi2msfAOYhQQcMjV7teExhza9B/io3Q4Nsw' +
'owqoaqwXHBus757Q0kebCaFt7jfVuF/KftrUZygIKbDdp77HmmcW/n25Pl8DVDRmaklgi0WLcZfQbu0ohbrYgD4gI+G0duzsLJFW' +
'6kndvLbGbPHEQsHCrTFPPInfun4ZIGVgmJGN4wT8IAZQJHfuGwXzAJFXp/YUMnV1HkLCNgtpdTiTrXHv6/ls10/wKT7Xe+PgHVlt' +
'+3NNdxq67o7+K7Rx3Qokq04n48ts9cEGWulMKw6hJ36wx2EsTgbd5SIdCN8eW9qjePrQNz5zLccdoHUXaOoUVQ4JuDqvn1AXCU4Q' +
'z/Q3vr/R3s/l+5+cOsFR4panegTcyFgiuEDwaST715/91O/uo2ukteniWTYv4XMXLvl32N9CKba5E+uJO7GeLCfWMQmjIx9KUZlS' +
'UZwqThoGJQ5NWMyMag5ZMZEd9DXftzWnHkCyUjBXrvSeRaPUhmrefvxxjo5KIWwK9Wue+N4CfiDA4OKnn4Jt3fxDsd5dK4+mTf9Z' +
'WRX7vVDJQqK8TVZi8k+EdvsResCzsPkx+okbWgxts/rI/vLxK8/MzKCUvH1SV+t9xHCHOVgCT/pt9c0wT0s55gkchZCtnoU9jrCd' +
'7f9YIWoshjwy7xc8+JENnQG19+VuiYd3N04ItP+Gbu41171pz1OiWeBjMUhdO/wygfIo1Lq9cY8Qm5e5LiN7xwNLEiwm6N9Up24z' +
'4TjN2d9zWIx7wj7Y3zvCWAElbH/PjWAijnUPTAlNuWA/tvu6bq73995bCqUb0I/oKwchxhvSRu2fJywfFs5g9fbkkZPw9cMX6Kux' +
'f5byeo86pGdvQy7PXg20SJt7Zy/uEoaQciXHoFwq8GumSaJ4hy34fpx7w1q+NTkqJeIg8GkxLkFDi8ylKCwDMrc4P/orWTEzn6Mf' +
'S+fImQX6+nWvanfkN5d8+g1dUetn4Yy4lv5K+GzCCNCdSxEE1djorFs1cVNO7njuGHnvqg8J+H3kmjLGDu1qhF7qRr2tyaMlkcxW' +
'Jpkt91P1IbFgzPjfC8mSmWX6wtq6o+TwUT2jTAXp1BhC17NY9s6C3GJbM5tt5aWmj9GayXWwrY/gunO1DENvGaSnJ+/3xc+bXXGs' +
'/LY4tvO2bCqUbIJz+XT+el8hYsAVcEJlI59/U7SAI4F9HKrNZl9emSP4Q/l0vr76/kq7Q+S2690WPF9y/77gsGVdAIQzhz84E5/a' +
'nj+OT5W6W5Bj0S6RTmZRE9SbUSUHg5orLZm77R6VnKoYXz6mhTUi57dSDktHy1PCE3qXlHvPmE8fjt2HmB+985SSy9tPt4BfWTpa' +
'xhT3r9cNRLlDOZBfoBroCqzuKZmwOdXmPvHNDYkJI/zhgldpC2RWBV77W5SAWi3/m/cWlx8ibNsTZ50Yoo2kemYhgSwFva4NKOu2' +
'QB6qhbDX5xPxWpqaR762w//hA778ElZAHbinEzYyu6ONo7a9fOFEWRrein2b0AC87yotYrf2p1dPMuQLl0+ND224aN2AaJ3Dv65F' +
'bSAAv6m8t7gL//D1/wamUjy1l7kbmQvZFDOiBeYC8sdWCzr/ZLWwkPKK1cai48g04InUs2pID4aWLXGKLs4TCbpXSwRlnEHirFJy' +
'wX7q5Ksybn7BMpEnsqZ4EgyVvPkli9bVDgE7k/3kgF8WPEOiBq/a0x/+1JmR8Q8TZFX/NrlhtxW6G9/Bj19g6qmtI6SZa9MNPToO' +
'bktoTzhEXXeOzyFoXt8vXJgJ8f8MLBFCsdgFGOnotx2bC0Ob4G649Y4v/7Xel7XXFOsdeAQZ6Fef7pyPcRzEeIptYkkyQjMy52YG' +
'/Y3SESS97fbVvtFqs57aN3yj4ubt1I8c4pP7eE9WmUcYDddHfS1XAfDmggig1sNQcQQ3FUv4I5p9AIqau7+7FGjtzveqzZMZHozx' +
'PV/Cc7qo9PQhq6Ltj84yYoCIyjiAPinGHH78UgB+mrhZ/Yo8qCR6hZGgfy8CxhXP0C89a3dgPGx3ZFjz0aVGxH99Zp2plpI9XPMP' +
'mkcYq0wtSnaQW+iAQ6XHLFjoxOg6p+ASqrKcyaCB60x/kakXvLsAMMzmQTxEnC6EbuhwcaIrRFhazC4HP+w9u+V+X53a8tqcb6D2' +
'uYyS8FFH3fPZvuTFwL07TM2/F2zkTHEEhPZUvSvbIeA1FzZaZFBNjbsU4H1Cyd+eqh600RNZAdEomiJ3WXGZ4kT2QJyQheAHIJMl' +
'FJnTBjMMR+a1CS3P6UpuyaMcLjV4qu1U4FQRivak2VmoDCrcRM2fOvhH3UujD/2IFM0iFIinjZOR1pBJ7uU/1uUJczud6/clRFpD' +
'hlNeEkOwi2N9gnBryArsDgr6ujnYIUFAl3bFcaPHTfse5Fr5WqW0HwsR4sHSantSm+hZAP8CtaVIldgOlPa98lkPln4WQWWwiCWs' +
'DrSKJlzGzEDqh1NPlGTRHMxQ6qI5aOGXdU81QBU3CCs8MMKs9Q/UA6MTLbA61kKZcIQiKnpaVPVCi6qGeL7absERO81X3nsrvKhq' +
'fW9cED2t8A/lzBkypSva5iJQE5j/AxzmbuRzBkfs8Ky9U4HPhpuDW3d+kKrGQ4cDOUj950GqMS8K0xFcAJwsnJdDAdajErxdyyMg' +
'F8CvI6SnWdXedf0A+cR3tbctkdcz8Kbue3YfAsajm0YuJh8fOaN7tZv6HjeIvolUNIeKlDa22GBoKhjt+fHv5jsb9o53AhdF6eiO' +
'uH/SM6UJ2uN79886XJt43uF0xgWEMaYY5se7gXG8IXkB0Dvuif/IaOLg9bN6zQvbgBp8wznauxHtMWd7c9Eee4XN2AVfqLv4abtA' +
'iJ04BM5DREHU4yLHifLP+t0E4Gov/w6B8s3LvwrYvUNx3Lz8x+oBrp+6Kfe7wveauoUQevT1AYGn9GqO/b8u2/blr01Fie0Bolxz' +
'/gFfIEx277zBflPSrp8U1bpT6PmYnM73ds/GEy3ofl/X78S7Tv65r3iqJuMteir6yGw6MgVECOEaai5Kq311hC7w399tr4N4gaOW' +
'jp3oTt+ua3GhixCSQpteC51jJ6nejmT3lD+jyDikdnjloho/CSIDe+dddUSCA5Q3VIPgC3vrncv2jPAtlAzQN5YZEBGe6p4oLY0+' +
'qZ52uAA+hgBPiNTC78j5t2Gk64AbI5Rd8m8GiB2s9kT+A/QokkF67vrckEOF8ZjiwyV/lA26b6KIGgayM74OEGSQ83VAUiGAJszs' +
'in0tLuQiLvj33GgLu+QNcg7A2iB9k0RDw40R8SlKZZO5aBIbtVe4b9YZr53I3edetYujrrLQj0M/AnLGetFYO5FXRH/cG7O7+YV0' +
'ItxSyc4nFg2+g5FD6nIyoIPTA4SFPn1OMOQB0uFuimZ97RgTYJxw+iMcghyxIhDToCfzvPGah1XdeO3DudrrfOGYv7iGWq/mids4' +
'+eYmvx6ffs2dSrO+fmBuoij0AY7b2U8q+yEXU5qBrOfSQh6zaN99W70rUWBRYJ1a2if9MaXesR6C+4P9DJIKXcmNRhccoYoeQeZ6' +
'aAvv8PIvEIEAINTn8r4p9obr8OdiYKYeqISLaif1ZCWGbHOFKqhC4G4y5FioVDVVq1KOWYmQTLxCIwUTKxbFZqmnF4LEP+Dt/JXG' +
'8mOqKVZE6yhUa/JcwpqQ0IYHI/VxGD5dar55DfaAYcpWBJxKibsaIATQ03moQTzfmCBSxFPKXYwxl6umOK7149+H6KvQWinXEX0o' +
'JwgdQrP8iPCckq7opU+ybUy4/za/ANqwcDbkHlEKTTs2k+IE3pC3fEmm/cjVMAF+h7PhML5j0VR/Ggspi5LQz0M/Ea723SimdCL2' +
'At2MkSRofI8PhnUS0k8qCU7OK3EasZA0gmbYas/xzat6Xdx6ZbutG+C4jrV3X+8h9+G2AgS6Y41pDevRWYlwSuJRp2XnnMDRMJfs' +
'7/+eNj2myfwlgI+Yj34BEWSabOMmlJm8uYT73KimHL9mGfoMqL7tcDzQS0SgW3G/IeufHSGAtHmZbGg5EvxHHeeSH5IMlmJ9Lwn9' +
'WxXNqvCuz039/uXfakgJCYCFv/N+axHsb4NVWTQbk1yv9sy6WB6rPxUQA/IV5I659XKV+gP1l4/F8zcjacJAyQg8Zif5BuYcY5rZ' +
'QyQw+8bOYIZIn1oGMwRml1BDI3g3/EPJF8H35J/W23kQw2tg43HaYSpuJgNO76Q7F3GgRkybm73MEZZKAHB+o3VLEZ87keJcAHl+' +
'A/phmHBjhMkobYlQt9zfBg8ItpjwPMhHW15o2zaRcoEiV+NjE73RyXuSf7HR6VMsWsr77l+ATwhoLaKP2WuSKEjFzopbCFbcQLB6' +
'BZQ1zQKsIdmBFekahzwR5gZeNdF3iLURmWkyFzK4rKyht7o3KLvEc8GkZXP4X0ergloaO7KKimrayN1aUjKbGdLjpXS2+IgOlMg1' +
'VMefi1vF8t5w/bPK2tgnZPTAuHDhW+xOdglZEYL6CAAAl1kzpRZIbE0Bm3AiM9UCk7L5UioAsglkYcnJAodUNMgCxiQMt8DLpZII' +
'uifggkhhe1E4uJmk9Zeth675SCZ8Cg9x1efxxtCH9s2jIqW5bEFTf4WjqzmX9FXbDbkcw+J1s+mynsiwSUtfhZonSLIeB9H0MG4O' +
'oDHaaKQ1iszD4wgvAlGDuSNhKQQTXvC140dWnpd0wqGNxAYHO+9W5LKjoyt1Wviq64RPpZjcFUSajZI9nYrzyDqdiuEw46xP9UpX' +
'FPVdsXo414KmtsXhoSmqt+2uvn843nrl/kDa4HVTtWdAoC1Wr6Sr4uOzS44xV6U+GwhKA/MVWWRRdj7OgIVK/xrzc6z1Hk+iInzb' +
'Dw998BQjxkrReuBBhsA2msPPdbur3tUaHIiBoMIEhAojdqVYdSK29LWCcgNgeq/G0uOfniM0CxPYSiI6iR7FY6GP1IpilyK9qpjf' +
'KFCMaaIVSCa0vTBOot20dr32jnmCd/gkOBZXmGr6KrBYMfWJ3LLZpC27ULs9kZd40qfVJUJw6+0fCg+yD2GEhHfNCcfMqx8ApBr2' +
'KlCQWR+p6PUYb0b9l3fcI48WCJUyqSMs9TLXRub0VWbCWZkJb2Xmdldm6K/Mug7L6d2l8sKNQhEgl2N0L9e25BJBXDTXY1HA7cHc' +
'2+RyuMHlZIFgEvrDrMssSMpAAA4xBWYmQ/obt31C2w7IjqGIqVzMUHJWfzLwcRj3oHb5PKazuwmDieU5Ynik8E4IfdgWUz23u1AX' +
'NGNyEyQ0WWj3YENRKeqmf1+1dSMueoE19fbUVO2huPXeVy1izB/L+njR/c70W/PZUnZMYMIkuRq/3UPNmipuAXXh55N5dZKyJLsv' +
'HqbTyKUSeZxjvxgcKYPo7Cj3g2UyFRjJMnMmE0RGJRsqeTGfLLRq9mXu6G+ZiNmky+ZGKc2UhMM+lYTjMg5Kf17U1Sdk58lSER4E' +
'2PFoR0KDzwwT9GavAbVaum2HGilAAwkNA3XWiBrY0x3HedsVzaYVBxbv3ar16MBSfhLSsvRmsnazG7Lwjz9SYjrme0tEYogwtQ8K' +
'bhhekVBScjwr+U9uv3JmXofKuRW/v90xwjxQwg88in4Szq5aKfP9HH8wXrAbEeIZdYUzrN3DT9Yl1klvPY10juVftJ5KO6hh/QUz' +
'qMbQGJkiOeqw7x3AVN56pXeo31eH0khULpT5v5mkzHeI0Jh+1VRqDOjkd2vIG5OAvt14BuZ1m+Zns1cJ3mwCzVdiWaTcarglbiLd' +
'zxSnESvXGtnwYoIOXVCTXNK+VFO3MeFbs22K48+G+beHGsvOc3mVyT6yCTqjuDOiuSfvsQn1c11MkPeZa11G9fLOTU7be72rvfX+' +
'5V/atlrXQLLQp2so+Gi37nDmI/CUk2TSG+lmNDeMJkP6UVF+KZc815aITWijq2HNlM5pkqdlLyHiU9yAxy8q3N8X+9or9uda5pXs' +
'vRZc55xlrnOuDrrUUV6SIM/w7yKJfYrcD3l9kM6JBRO83kK8IHeUjoZ0oE1mtEkoz5aWJp7QTndXDH7gCBT/OPbSTgI/aJ6FrAeR' +
'iDbLqTqKpGb7uoHN0RbvMKNZLS4cKzG9Pgis74yYOXGwgROADaTwrztc5gSxu6czhF1LUViHn7Hd3UgFI4XTE0bSagSedEnyvtPe' +
'MzT8pyCLXBT74ozSi7f5lTXvsT7vuc8TJbq4iJFTS1yCwcghtm99X4N/7fbl/z1WT/qqaM7lXAWxRRVEij9cKojtEyMnLq6grrjO' +
'yg5w3+4wuU2qx7lA4TkBBUXBwoYwVM2BDyuVueudSyhJakWY1VUchlfOWI5p6hD4Kv22X3aUHI6MWYyn4rqRtEKv781hDjhoNxQW' +
'yUd0iiPKTenshtyrOu2nonkWLORrO2/xCIH4MBwciIe8qiWCtPOET8iPG4fOzALpx9+7OvFaTqP+XSfoVD+HUyIUerj4Xd0c2y5f' +
'jmGFTsa8bE/lGYIHAJGk2jZl660fmvd1rwHEyUG7LlbWuVjZ67QmOiiSHtzIZHQj0I2MfnURxVZPgmoQHj2WB8KROuJKVhKbSdpY' +
'vDngXNCZn/VHpKx0fyuTwf0w2U4ddyy0cytT3JCdOukobaLplmr3TtInE4XnyCkib7rUeiWoNYdKQz3K6pkJx9vcJNxuJ1LLYtM1' +
'JCQjeJfTaPDqieHYxmjhCokd/5yUPmdOMSHaq0y8gKS1oxrmjwD6vPQbJfZdIIcYjzvpGB8tK+bmJ4vFJbXtpI8e4wv7ZtT33IaQ' +
'iXqOdVM/dn3R39fVxv2mfTjSCxf1BOefVQExHDeQaKkuQDI5PxQgm4DK4+e6KiYSUj0dXjyeDq+rn3g1dc2naCjYR+ulE5c7TzJZ' +
'HyB89IRc/+QQU3tdzGRN5iCR+VQSSaljV7+ydVNMMI2xXnKtaF1E4LZQ1ya3+/r3lQoDf7VBlek4T1L08HEQ/FqhMLUkYMoH3+Wx' +
'3IOuynyWOP2vE50Q9fQcStj5vp4/DB8RiYYJP8t8lUT0My/SbZhcid5y+nGxfSYT9WIXZqVZaC4Ba/TXSZCL18aVK8vIIVrZaUiR' +
'P1JZmHD6+r/p/4aLUiyJSCrm5wy8S3NXIJUzrnvYaqFrzMVXMIJA3GnImTB6AkoUxZQGfW4V+uk1Fow8ndkCsD71MnXMmAKQ3whT' +
'0denZKhh09HFYmGxj71feAv84bbYx4JQffePEJlWxd5bL9NQ4ywpGLlbGVB7kTlfs7vHSAqZ2q6RaXjH9/mgJb/TGgcA7Wstiiaw' +
'HB+mMAc8fK0PptIC4iaQUC3slr3ORBBPUGYrGUG/gfVLdbqbvHUHT9epa+5iN0YIrnSBn2CnUH6jhp8Ltj3OiqjQGBldm+tOUpMn' +
'kvodWohLvPUxvXRZUSy58NYe1VDEoZ/7UTYCWm7AlscStjyWsOXxsNO+dVYNB4EJHvo32NcbzdwslBb0PJVW7mUP7IeumFSf0hAZ' +
'e2zIl++xuSD0QMA1dT/Ix1CEx0ZgrpPfHP4tfFQ0rxnI66z9mbMLyYgnwiVbDwMj69a7b4rjpmy96rjeV8di069JUchp02P6Is0h' +
'IrvAppeq886fXGBTvJEGtBvCzJnsOS4Jjqzf9wGX8Sn9UPSLcf6kM++mql5zqvB52mnYOOgZ9TEjS7oj67mFMFp62h0E2udoZdxB' +
'hiPuNOZ3snOSrhhjthgYXxBKQDeW9Mqc5p3E7wjDvKXHpY7v6LgbhmAEMkwJbNGgHOQFkl3qJIVQR/ya2NQPDUC0jOkJDCFoy9Ys' +
'WuPPIl8kYX7VCe6JLtkHmjNROIE0JC4kDyXjLyaxEqIFWV3hXGQXMBJLjbhcFJSinK+XkqVSt9kUrkzZusV26p3HjxLE3NHgUY//' +
'Ml1IJcZfC7tJ7x1UFj20EJZBRWAoB7OYYp4j08GM6f5lkUtDp1NZptww8H6mlhllibm0YafYp6e6yo1sjLq7qdL1c7+FlOKt01dG' +
'ZS4hKBMYusydx/qzCRxa7x4a2oaJwZp1tvGlZqReaA4zTHtdP+6tOG2s+ZW6BxHlYr0sGFtc3Y1eaNDgx9xlr3G07d5jl91iXV/T' +
'dMJFKJ2+bjzN90bxW2xyyHJk3cRTODMtOuT1jr4SCaj13lK4/7k49kdOwdr2qVTMTDiWi6VypMWrViqE1LXLwiCVj2PjaurJBmf5' +
'cCb6gjKpl1ooMhXJHky/KbcmquPWb32QEjkX2gdF2jAW2hclejBtNu2LMt1jJ5dDjzT+Njc+KVeBtdMy6NkpOyYay10bbSzebNid' +
'u6sqzR26/eE+kq5l4DXBUB1pcKroZ167C3k5Mu1yXJIv0IBfd5SP3ruJFm0pGqb7/NJ2OcDLWw5iVj6dAK2p95O7wGDhRcQ91fAc' +
'somhADwtVAcPYorkzCw2XxMewgn0Ne5iwGWXhzu/Dg7n9VBKloi/MIKl+yBj5HcFCymSKdCYxQBGkH0NIIthadVFGvlyXxpwB12v' +
'PgRQcQAs2IdARXQkHN6tL+PEII/EEWn4EBHYBoC+itPLXx4QnOEBUIL/9LBHS3DZnptyr3+AcHX/YYqrey9qTdZBrfnBRq1hJmgN' +
'BJkL3N3XOvekwvocIxv1ynDnbIK8nWuXvOZNCS6Ab/jnkl/bD6LYckoQtQZn02kglaouHRjnB+3avIRBTKSaXPPzX0wMtdZgNnvn' +
'bUKstbcvmvviEo+uCHyl9RWPEutBqvy7wo5LvWYHFkyFz804GJ80D8IpKSeH0nQsemOFlXJ4oHdTDcxMNXDeFxks0L9JYXPjONUX' +
'hOOOAJd1jg1zOBkObh4VAKhr7sIRguyWdnssq3HsRxnE9RlYZpgGF+Oq0F+H8854F88pmjkKlpQPl6l4rABtvXMc9ZzhE+aOyDoz' +
'R5Ksp1j6m515RFaszm77HJM3Br2Ofppk5dTcDaW3IZO5ulhPMgU0vHbSdbFuvi6GCbskSMEZg8EgZw7gjNGfd13nc3Ssg881EnjF' +
'lKGL+d4JHU/gg40UXqKA2SJl8WKdNF6nJ2qpk8ZLveh1PB/z+NV+I4aqHmV/LAjYqP+iV5lRXWHzY9dDHKIHmTMXsZtl5fRv1tMd' +
'G+osIjTVdCT9jYxqAN6H8xifu2JhyuO2rM6ld18eX/7SQMBRD02nGAdzpFaEF3NAyH7QYMiL5gDaw7Y87oDYIVrjtmzK47oq9mTn' +
'/Dfy7W8IH+EGHG03VVO+/PvLvwkEDxte/IeyONVHATDePg6Ai38nGJnvQBYRf6z2CvB7jUD/7WOwriEOBFm/OF0n2y24BNVNKd42' +
'Jb00pC6MLQIKCOkcEJny1ls/HHeFRwmuXv5rXW0K6KgpwaGvIDzUTeHtX/71UB0LHcawAzH5HaTJqvYC8L9LVYn/K0tg0oMcxDpe' +
'RSPPlHJL/q0Sb/E8SIC4Ln4+G5zgGXIt3wvLAbZ7hU6Kez07iO0rDZXWAFBRnMvfF5uqQM1cVR7P15SxC25K+pXpFOA+KDabX8Ei' +
'fH+uT1AWrwjsTUNG7RRE2AJVNIgHyka9jXIQ/Xs7p7h9KM730y7cUIG1exz0gL55tQe2MPS974LieI/hVmV5En/eeBjpPFW2s3Kb' +
'ffisu+b6in8XbDE3Cv77LAvwXGs4Ai1zy/2+BgwqsevohVz31R4I2748+t6jj/7+FlyysXmwNN885OdaDu4hfRN9Wx3LotE3EcRj' +
'w/bRF7q7faCT2V3nTZBAasN673glgfdxf8yDJHVtkdE9MnGLANtCWFVDrNi+PGKZVJTO4La4xgkHghTOfA9XYa4/Qw5gYrM0BqtR' +
'8ZKJ9x+ncHC50F2WgmR4LhMxO/FFc5k451IouQZndITtRZSwh/269oAnaYr9kCePRr0yl5t+PF0/mup0Z3QS7A/MxPcvBr9+DLpX' +
'HmzIK7Uvr58i3wOW73EAgP8LlkRJnHU2xuOrQJ6gx1D3cIXuQ6dIdlEmOVokZyyFCxppx7FRdxwbdedM47pDbhwTKomZChgw/DvM' +
'fsny2d0kxywmPE7E5jZdfJlwndHfTsMvlQt6qg+Hcn/9NMWzBOfqCSm1gbzC+Ul6EzuDdC/0wuWGqzmasfrS5MhvaHfF9qz2JA70' +
'+/6dCW85W1iwBDSC/3/doa6kEA73a6Whz/leiGfjVmUYrySx5qj1x0NkAXnK51Mp2HD4rSXpwDeUQffRMhKfIL/Pl953Af4AigQJ' +
'bx5/g4l66FLUtVXNur71Ng+AD0hcNgUkwj/1wWtK/MODx10AXFcIGWcH2OWxY8O3Fuos5vAhQ7fWHOPEsBgdXN+bY81wvJZeCetY' +
'nXW93Dqbv6tzSj/p15H+xvg6Nv51WOvSr5ummlrLhII6uVJfo7K5dER/vexIUUsfod1+0rlkjnaReUJZoTKfAqNRhj9A6rpi86B7' +
'CGsGxHXdQL6uhyeQuovzy188IWqLjBzXWsqZmWlQONbrd/8E2ifAw8YD98aLliP8XRL6LMk5yBP7mLwT+rZRdAYHZVHMqUv+XVA0' +
'Tf2IGRrgc37pBWGirz+CQGDynfK4BvXsprj1dkV7Ln2uSSIPKN87lUfTgESXCR8d0aJFzg2iV1+kRVxExVXvuptbTZnfVUNzRlpO' +
'8UQYBkL9ISqjJlnc4Tw7+qMlR3d2bFj8nSPlSci/QDxcUv9jLgSDbV7SJCwhyKLAVTuAu4glI9oswj7VZMUkKZp6qv5ADnUJvTtW' +
'7+14922xLnRtVaHO08tfND3XtoY8FcfaW+20s0USs7ivfPKv0sNOOLc8z0i9SAnhZioAClmv+UI+6xn3w/rd3h55W4OJvSluvdO+' +
'WBctZuEpPcREAPdyMEOcquOOQBLKY9nc90eddpg8muSlbbqJubN8Rk702QRp0bhv3Vz2qG+2fqgkJ/5OpJ98J9JPvrN4cbVzUcn5' +
'jmciQJ56gbaHWH8OT8yCN1jwp4nJq8d3NNN2dEqas8hUAw/t3/ZcbLfaJiBCNaftlzBxSNLcJ0fcqy9YGRXx5qqzHRc+iIOpbsO6' +
'LxrIst6W9w8NBirXXt2syql81Mxlxxpio6bCBoxJx/ybM18EsY9AbfDDmvt6iDoRF9FGPAa1YahU62YFKunIjpuDqCO0IsZ3F+2R' +
'pEv1GFeyBqAOhv6clG/kRBtt6ZF2zs4WmNPc7qv/cHZakYIrA8LnMusK6sf3bzJEAttTWRCwoHp2bqpNeTz3HYhYLmzGeIBz/4HI' +
'fYgStvx7rd4tOY0UsoYyVnUHTI1+OUgsXKxh6XjlVdScdPzzXlNXz43Pe8+I21bMBJyNeU7kja9OQvLG6IWvmuy02Gmwrz0HlvGo' +
'QBJTWMxA4CuSj3Ai8MgEGIw915URARgFv5BcGpZH9o2eLRNfgmJcjHdh8o7dhVgmIuBZdEHegHIhoiDU+lfr46iI/sAXoIROJV8d' +
'6pWTZj+KB9g1mxjEg/xQ8VRapGBXHA4GxKhJCSQhyPDalWqfvntRW7puz7ZhozCsIji2KTaRaVYRRhYmFhrrdIFlZLJhxLCLOCwj' +
'5l6wMirc3116X6PGY8pNnSNQ71Ker5z7j0yqy+j+UVWjeGJN8DMhdYscb3wpxOG41cQlVH8s9hj/WFD3R8lYugn+teD9FMl5WiCv' +
'kQ3yQE7ryPuSkmDti/fFWyFxHDuG8UFlPJwYBxBCB3pvMkWfGzpzxerN8+7zPLG2ZafB3pq+l06PEu5eidNZt2gxu3sFdzzvbH1j' +
'/EsoEXW/a5lYGhpZPIr6W4MOqb/OG9uYdeEpMmmWS5xMpiTddPOsyrAxYSTGfnUjcX2Kg5wiwXMsQZ4jW5cMV+2rmY/Y/l593S9I' +
'QRAtL7nu2SDvv34+78oJbL4Se0nz2nu9MyNZNydOZEG4r+4LUASZ/tj3TL/j+YA+metDTmaz8HW+D6+74Sd7PrT3bJqSV9uuIzGy' +
'6joWd3MUhCAmTqgF7EDEtCVPPxbXaIIfQ/IRBiFtb2YTPi/1eRQ6n6SlD+nTskH7zhhhS/kGcxK2SxjvVb0/m0rIpqhqrjPaIMz5' +
'gbL6FlW7LgwobjgIPyOvTMkXYhIoyfKFkWgZufaCWg7uq4wKRHgzwa84EnJsNyfCjwxzIWM7cc7V0wylbnzG0LmYGox9IRzBTw44' +
'xajoT0b64DUZI996SdbxvoNf62JfXrfgIr+e3b1aERiRJpBFE7Q6uoQopMOfi/sJm90hZUdBLh79L3V11Hb2p/GpWM4u5241/OdY' +
'4D/H5GmxdQNabQF1GxRuS4RrjinP0WXMYq47TW8LniNKqvPoycKNTeWoS9EdVnWDX5qGItP1BuSMIxoM2xMYJt567zDA1jxpK3Dz' +
'u24fA1RC/QDSMtdHRkEoN7PQUPne6lEQizAx1cIPRbOZZDbQEPhINbOwjQf0mI7f3xB2Ttz2GFGADB3rUDttMdDV/THYVk3pijHb' +
'FQdUyh1W5O3rEmb6fFuiOJcwDa4dnogdnni/8BL84UY4j4VXxHUQ4y5PCKZo5nvbHfAmqa19jiJZjtHCMxOKXumWoHmuHZqvyO8D' +
'KOIWQwkiMt3SY0T4ZuplrL8c1yU5TCbtYwBA0/u2HzSvZ2rT3GdhbKQf0iH7BQw0oUDH+MM1tydMYHfmeaZvPEKBZkGkfwvfv/w2' +
'TU3QfmZTC/5oQeGeMU96BE8vmR/h+GtRADD8lfcPRzBJgunyrbQDittXGTA1P/SuFdRUoGkmRnRSByvnP09wOIeS5H682gV6wJ90' +
'QF7tvpYuyN6YQXaippscSjT9JglJ6u/MNKejIMQZAbrxh0x6r1bdjHtcYfCTidOp9BS9MGnDRmSXGflyFYNt773E4jusxtbstUwa' +
'bJm02HZOZcdoy/qstqxjtmW9dtspBKnH+V4ZR+HQldpJ21fvm1LP6v4tOH3W9bvfba/XIoUCz+65Lx6RyFG0yu7XTVk6j5rlQlvm' +
'W7YtrrrW1WiQkcIwGCRteszvPEjNoF/824H2CZRe8VByBdfC4r4WFvd1ZWfaHdZpEL2gSHyiGSA/Vw6jKz8eqoJOdddEYoFz7rSi' +
'34SynHgfjag1P5jxTlKm3zTF4w8UqvRdUR3P3Nv12fdaFbK0Ldal7z0W+3fwd3W8971if9oV4IFdHMF75Ptdsakffe9Qb0rfK6rD' +
'1wrkGfbJ5+vdzFvDAv+zV21uvatjdfwZOCpEuwfMnGjFipSJJwwehZsoi2MIbQIUcCwURut4c+V7gKlwyzmzHGDBKOYUa4VligFR' +
'gDa2pSereLu98j6offt5+zjz2kccD5DtW++qfawbaHpfHm+9BPUSexqaEWJ1SxhSS61B2EFfg7UA5sT78kvvCJ5bFHmOz1QxSLhz' +
'rB+vtdAVZA6+9LZP/+v1zPsF7FyqyVQR2NjgvMvXqW7La31p4MaLaH24vykuEv+tL4nvnbWezUONCOxaL8W+PJ9Lddz7Q3Vgv6hC' +
'JDsCSyfHBqHUssD9vl4V+69prryv1e1fH1Y8pdHu5d/qW+9QrKsCtVDHc3GuwQ3IW4NkcHr5i3d9BDp1D+wB+MnCPpzpfMHnYk+a' +
'zrlF1fxG0A5BKYBUyCvuHskNVcVbAhh7jOqFqsZ1/7loxaATMNj1WTWAhbZleQ62gj5AfiP0LDNVlf01V0M1da6TwgeD0x5UfRtJ' +
'lb8LztXpn7zPaWfOerqiUuJzc+gktYK1OPMDs02xFnL1CnDvLDrs2XoX4JveiEDLyPjQFKh+pGqvD90D1SNd7/ArTSbE7okuIT/i' +
'QARf1ikfsSlRfKL45Eg+65ygjIQseiAjq6VHzqxHaabsl0Ino82IQ051nk1afE4WvinW70Q067dIMrSI1q95UKvcFaeyORaAzNcU' +
'L/+ue/QewA+kbNcPTd3CeWzq7cNxU22KTSmPMe/x2/Le7vCfvSd+2++qUyBBsJ61h5Ri/oNxinzv3DyUxhjVOeacy5//rPz9O2JF' +
'542QLfgE8hF/3RxcUxR88708aaudPhjtsZIpeGN/qJu27p1x7VOmTxfHtx2Zri1cLvu2O18Wo6cm5XN9ulxvPtl0IRkzPvs3Jef5' +
'R2ZJBHqL4OZa7k3pKvtHymdS7guvII/qU1OYkidqospdddyIGBUUmWmwEJnq/QJzi8MsfG6ESqtppPqzqYHixtf2Tdmv1ZRtd8b6' +
'yecqbhb3/qtGgWiuRjA8JIZZVxBAj/nKau+afHWl16VxOYurYHCTTIjaArCR+339vtS+WoaIU+CwqSUTVLC/dDwR9xiJOqBfhn6Q' +
'9IKVDoox9xhK59o9vnf/zHSYpM7aGdq2lAsv8Iukl22VXia+aBPi3eDI3mBzIFgsvTmO5w1FmmrTBUWfzaKisu2uKtA0BvsRzbGx' +
'Xuail8lhnpYILEAfvvzI/1FPv/3df//+D7//3ffe//w//m8vyrxzdapbFBdOtXdqXv56aqraKw/eujgUm6INqNqv6uP78ojoEV51' +
'/1DsvQJ8k6v76gjYWvCrPCBDDGG5tQ+MbwvNPP/P/+v/jBNuLTrXp9qDAqU3T0Kv9OYLBhzetm4OpVfjYLzrFQr6byEBz1vK3LQp' +
'PxMbqUCOsDo+FAev2FcQGFC3s8D7vjygpbV+/Gb/0EDPh/qICBLr+vBwuKUGVk2139WANgP5ajUsifoOOTvgySDNXrHeldDwnXcu' +
'n87AFbYvf6UmjnWL9KX1ojnzSmTpkUmFCdgCBtGp/ONDeSz4zH3ssllYHU11UHJv8+R7zTPXHhHplEJEv02IpLgvv0Rkm2ABMoX0' +
'SrFCMFEkCpYD9KEX4skcoYHtT5Zm/e+sq3b7oH81rUIJX/6uOm7s72/LcuMjsIIJVSIJOIfQIR5WSZVHgcMgZgOA2xLfq3zvBNT2' +
'2SVOcp2cPgIc/Hpfna61++odXrnkPFHsOVumPTzVZ/vZ6mG1Mi8UJJ082hmCnY93nh1fAdAuQKGuW7i9rmEuQBkOtocK/UzjGWiS' +
'UlDCNE803VoimdOz96X33KmfLnj9OFhq9Z+xfpr262m7XwOYw13lbTpDAGL9coqz2ZVNiHUHgH7VLuCA0Ir53IZAH1PBr7LczEgt' +
'NYQstuwL3LbWEpetx7BMOzDQowdoVAT/HJku+P3hUqq77UPT2TdlubnqV1faJeXsRxnEEoZ89h3TnzAdi9uRu6GXRZi8S+e0AwFT' +
'RywR328LsV/TINJ2atrdqXPahRDeYLURx7yNPFhouzVOx40CtEzDfponnq/uxMGZ8e9rx3xHsXcLuo8ZL7sI0svSxqo2102xfjew' +
'2vq2czrA5RctXDyVvCRiqqPIQV/i3kVLc16P/8mmu+KJJdLxzgDklE9ybr3BE4dvorRTKeGvGHvtwjQPx9I6mY9Ve5q4VJnTK+Nj' +
'FyUTNHsJ+99ak6j/JCXMXJRu5LWirVlvdsKhg4Ugu9Yy8CUQzy+Y+xOocu2rs+6sB6riBxbElYr6ctTeCatlzXZmzHaSTT8CioAu' +
'knF6JWfYx73SW3FawkfHbCWaT4U9DUlnGhSqyA2UJGBFsB7MFcFH+BxrqvCO3u7rurmuALFxpk0dAlimo6GhPXKVxmCCueS/7UnD' +
'zDk7yVD6nIVQ8Henhz1aOTrxhhnnN9D/CK14TLCQfcwCyzRugXeNQik4UWFHHRm/D7Dc0cyUBmAgrrpArN0tGFO3LY73rar56HtH' +
'Dp31cFLCiDXiZJtJsD+pHhjgIMgFh/MQjxy4E9k7InLX8Ow462a13IoKR+Go/Ey+Mz4xvQ8nsMkCOtMtDHpGLyEvmVnnJ0ttbcIy' +
'6jsJjMxqOgqwZOFsoOx17BPPXIggA3THmLP59ZFsVzh3X3ran/ocDvvI8gkhln8QW9zIA4kaxDceR7/K9EYy/XTY5eSJtVvj1QHm' +
'mMqrJhPTsOwq3OujK9YJUTyOIE8itqRQEphC9uFX5ydYwrKLfGlZRblVRE7xrQfVbrHmrVBF3pJsLsx2+/rx1iuD90VTFcfzrwQ+' +
'ZhkgMiBCIq2SZANmXF7lXIG9uAzgX46iTt71ogDQHCiAtIdsqWBihUfK1MrLFmd8Xpzf/QEVm1+BbIWGRV+6JFbHd7f0z++210az' +
'Z+ReZMl6pfkuXGu9zYQfA5NjfIy0snpR0N6y3nZuhJRGuvgPUicGy4HqrH/4/f/+3df/+N//ACbyz3hwwgYmWZnkfmtlxwGNZQBL' +
'hT9gtfDH2eVfBbqLYFWvCM/PzsxK2zwQYvfMcnDAhOQPG4S02D4cipd/L0A5FXv7l/843gOWUn3cPOxNP215uvecJO45Z7G37lQs' +
'A2RxDnz1HmUf3zvtbNz61BijKMpI1Er6fIig9y/hlpMCPIMMSikjUGkpP0axv/TjxAd07gtia/aUeyE1srO6sfUokxJ4XqU+fPCN' +
'd9r5XpyNVoNEAlAt49Vc3U1NH3IojmddNQoQtff4A3SA7+v9w6HsddKtN8/KSZetWJSFV+B2D0HbU3PTzsmnOR6GcCIU7zmid0f0' +
'c5Ccg5k15tAGo4UjNOmDLmPCUKgsd5bD0sOYnHOmKoDld7Q8fR/Dxl2TM7iyXJMa0lxFtL0g6WhAnNlvA82M5OaGcz/D3Ov6vh9Z' +
'wiVtRxxP3wdBaMY8pdUYnOCIhxSCN/eE0jSxlPWdj6K/NM4mLTcERmQjSyELqy+ctgyaapeEaloSGCVEhiQ+J1y9CwPJbtAu2nr7' +
'+njPoXbaU7mWF7v04IiAVJpE/Ld415DHHbjOoH8kZLrrlAF9AS8n+t5XhxWDoc8xQgZdS0ODoSHfN4z9TAzmRbyQhMhZky16asIL' +
'BC8D37NwxbKrzsTIweHYUh8Jv2ofaX8E+Oi/BWYAyxj98AJqhI76bDlSny15uH/EwjIOu6OU/PJrWy8ilALQDYhfU2HqRzkXUuGm' +
'Mm/j08OfZBKYdVHBzduxmg/T76iIkgQcAOcYQx/lkwn4FBo7h8RE8yTGYI15OkLt6UyjczD8igcPNRGLecwUuR+hsUgeibq4Bj+V' +
'wsax6BE2onmSfZthkulXTy//sgec97Y8YEIr32uKNcfnOxbeuWzPE8NiNptNsoUVi/F7DB5AOFnzN5jqj7I7OlOL06AnJ51chH6U' +
'hD4gEDtN75PZJZzGzNSiEZ5yzEx3dkzmwZaTkIVJHvmHZyTACJ0GNQkvCLd6GhZxjscW5QE9dFyrSSlwZNUoHavrUIiIXREsO04Q' +
'+sDgRDu8HkQgnz4Q5xq6VyoL/ST0Ixb2xZ+mr4KjTeiIGfAHlGxIPXZF+ZVBuYdsEigXVu03ddvODCVVRHcOOpOJiTuLu1LIvES6' +
't0V7/lvIQknajTUJorT/sGCkN5js8Yp+X+7rNbrRDWF4iwC01GfJUloOu674bGpM45hIxYUq0NnOWShEpSjuBHclUozCm2gKlvQc' +
'GIH9szuGcR5D6qtrbBzZD+p4MfP+DkwYVHFq4nv0ZiSGiGZ7XTdNuQHXp/rg/VyX4AYhp12xMTGxXb8N2kdGEWxoR2H6M7xo4pjw' +
'JhHRKyyihOUDHEiimo1EYJzWbNRplhibMlrHjmZd2S5TZids1BsWabHjhFDAEExrICOj/q2T6yJzAdCv9d5bV8Wx9t7XKNdfKw++' +
'M7hIWsCw7frRlteXuryeo5Cu7N9DnAnED2yWV1ykm09mTJC8JmPiWYSUFXTc60cuvM6jnP5GvYdBEtS+5mJKX0FHTyEX6GRf2NUF' +
'KTzMHbLYYBTExMlATiAakz3xko21ITKSf/iemfil0cKYHPGl6QVZ5HBPeYfivqm9omzqTXWE8Nj+DEQWM7uOiywTW8YQIccl2WhM' +
'LuQcZ45gAsg+suEa/KJPhZQ6WoHkfiXWjg0JP1JJqlbxKQxtRCJ6JCmYUy7VBVtyDSBWGGpGPuaqGZFs7buQinVw+l7FmMxzqTQZ' +
'Ww2aJhI0oj5zrSaFK2EKw10EVDw4zkGshyhm0MAtiua9knkKDsIgmZsWAEsud4jleLqAIVyYCAEkfSPklmGmUG+UXO6qiqTQWRXe' +
'JEO3lxxczsdmgReQ2J3okq/VDy+hhuhqgcVjLcDexaSLV19EMcuSojtWdB4H/fJYDyvkl3q66aPKm61mBTSQFp+wxbkABllhokQ8' +
'5yv06KCH/K+4J/G20wFDChn5UK6RvlNDA+GDizQ3Dvku5oMKehNVrotVCVYAdBxtKhBhS+991WL8+CRhNiriJEuucJ9x1a3NwNAb' +
'TkUZHl/WT9BcpV1SetpzwXLCNO3eIHIdj+SCJXKT4j+k0B5WhCSoMglE0Nk8HskFiyqWkOOwOwZ0EXsRJlEYdTKG5yi0xvgJGaEP' +
'5Ziv0CW/arI0KiCgHqjAAfBeLQQXo61TOklgZFynPiourpqHc/k3kRf1U8AFlPumblsd+l+RbtDCJIoVX3JJJNW4c7IqJD6BvwIr' +
'E4VsOawJFW1GnM3W2oyMNpccrRgsrfEUISQsonWvEEIcHqZejVGbkdPyThFCLqmr3cMQFNy2Boox0nOuBU/6tOC+t+Ja8HxICW4k' +
't36CNiPjplx1dbjb56h7TchyZoPMLEktStX39pm5WuLvu3wAaeAzv6dJ4sJdjcGbLWTj2T4znxIqXH3B1lGB+t++fRYJvsM5JVHe' +
'ezXLEtBrhDMmiPLVF3HGwtShQofj9IBJBuBOOb78FURNkYJArj34wsjvIDcX0cESULccGM7b2STwiqsvkjQO8Uba/giQH9sfI/wv' +
'+wm3SwfPwi7Fy3IITGfqqiHd61jMk1Ofl48ojC5KcjCIcKVdfvDh3g3lNkiCRGTEg5mAfOYWXLUmRNsVecoxrHhjoeL2I11/6KqM' +
'uoLkpvQOL//Vrh/29TR2RC4+t9vFk0VInnB6MaZ3SLj9QaatnrN03GxBuqQom1RB9IGwmVNGFSrDs6v8VMMIaJNAGlx0+S2muWHp' +
'wiT5hMv4aKAVE8ykw0eEuXSq2eskSz7jBtZtzxItxMzJ8k5wRXdHIekUdB48JEjcHsa7Av8NIJHb6j2EzIJatHg/xHdTsoIwtxJI' +
'kaWbROJ4Qfb3pJczKPOSbULNPRNIOt7jiTMnQ4ezSMKCJVe2pWMOBpoowf+6s/3xgmy0oPZpAYFuJ8gpMhOlFVAvYLaEhZ0S26gL' +
'ZnI2kX5akq6TYgGCKGLkk44tIeB6+xLhJeh0J4EE7UTmCF+642N7HcFZ6EfLsNfGwE1AY6jGV1+sl2u2yV22h/ZUiVT13PrQnpzm' +
'hxY9/PEjrtH0ABUgUQoDZzl0KEfBQr6Bw+rEb2pPhDkQUT3QZSN4XItxEDxdC6OXc4HJSS+RuqlKk5GcXMIuBX3WLe6hur311rtq' +
'25QtYL5U6+IIEaNN2Q7lDMSMAUWadhYmHTH+9KvAJsiJwp0q4USNaFW6uIhS4c011hO/TagjFg33MyB9C/Igh4ppzIboQzRWcPjA' +
'sgU47TB146a2JKO9Y2hdj5yyC78WXaVfr42Qh+/Az96BhyccehNVAeytdwMF33DLM2gWnJC3c3Jz1oqmgNvVCQo4VOQYunC3YjeC' +
'/U1JedU9JOK26GRzed1tjtb0ODdVXXhwUr5XJh+C2NnWMhhszfBOyLjRCR1JIO6BsSS56leM6A4KkawbTarbuYUz4xbmO3tBvhYI' +
'zLfok8llhAQvjeZN7oPnexnhhaiOLSs/EA+h0vG+Qu7/dpLdvz1VG3A+//SaHMNbJ/dOBSR7LZpztX7Yo0NsefAYAGocyuMZ4AWK' +
'/Rn0PZTS7FS07aizczLk7IxXInk762HBGJqzi3RjKldawNGTHtIQ/zzD2zS167IpdTWPdLsVqQDYPyEDhY7LQscPQ+Nehvgc9O9x' +
'RC+4JweY0lkYOdRNzrZvUJu1wCaY1vYNyhS8bcyasiBHQbaKHFp+zW+gWG1e/vNQHpFNPhTNuvCOZX30SgmEME1DXabrGHoCA0xk' +
'oMrzg8NZfzwDoSYFiGzAzpuhp9IkAxyEbRstAHNJzmgjclP/3aJdGRE3KAL7RJZONFLgcxAU8A8SFHtjiaYk6J515QDh5U1ftujx' +
'TCi3xb4+v/y1KWB/6EYIzniV3qncVKdif6rbiaucJCGDVV5S6pruxS9eMM2e69Z/D/UTlmwbAY+BarXEsHdImWohbcADrIVeSvx3' +
'iLFQCr0Y3VgBCB9UBCzhdgZkUPpPlqof4v2AuyHW9i95vHN3l56j/xZYiHpvyFrazcaN2QsJTHvhxUgKFZJoQf82oXq/Kk4fV6zS' +
'LEd94zLybWiDIiTslOrGY3U1AvbHh3L/8h/rsuFhGXxzn6rjPV4/78tjeaz75f2y2G63zGGTZHyp8CSjByk/1bAn3AZIVZkmOeEV' +
'ECg3ivlfzPcWzuraLCM+iX0XbpoKGDnkMQPlMYT+Yn3SqeVo6c2plTeeAVEg2Ha0WkVgcuelloL6BtFArMwke9ScH8VYNzX2maSK' +
'T+nASG593WsetB3IgaeG/Xu7R365Wz4OuA+/dlCLlrQjhxIQQo9EYOu2rXWVfOmtMJF4U67r5lzo0P5TdSgwsMctYLHC6N7Aa+8X' +
'GMwX5Axi+Xr1E7rzj6x09QVjURhvMaYLdV5pJsKTouSCXFeoUEgMzzOnsEspHnExcgjQ3XKVTQK7YolPpjSALhRYmif4pMeMh8RM' +
'aII0R6jpQH3Sku6pCTXRiUdWpAvhY7JqmUczc2Zf6wWo+YSGkWzUMDKeywOnBG+lsSyetAgkFhkbgfNT9lZwdZJM6wQt4HKzpHKz' +
'8Dzmg11Ek7qIKGZDaCbRiJxMzzhi8GsEyFbuHzYT/fjiTbTNgEvCTI1RJ214KBMYC6e3AbuEUXIShw1IRRQqJh3xJsVu1U25B49w' +
'isjht3Z1PJeA8eg1dVt8rIb56gtWREkaXrnSGOBaLbkBAnWfG+kFgB6d8lnMdWo9CXu7oAzZtij7+8TtAbaSRPUacv2AfELaoCh3' +
'J/XVp3Fbr0Ed73vHoqn+hFdQ3azLe6di1cgthunJtO0TsI43USSFJmRdMqcv0cgE6KkM5hF5UaNFYjnsDcMjnF7L3maX1u3unbBg' +
'nc9As21Cuc9QwGZDeh8sjYwOzp/4FzFPDSt+cabwiAEleLQOV3H+yfR7GLhpYfOQMEBJ0Cer9xztDDUzNchlkstSWzYnhNR/PY8o' +
'SS7XWkEqNRmZ73vF9uFYUZR+cX75i1fwqP6uFqsFLVZ+B//+En0F2mo+t1m3FtVYLQfQgqvo2fCfsdRPKVyDWBqCnxDUz1JdtYDL' +
'j45CvKABwtUvXLcCiAek7HSdrokDDIskQ0+T9gnG5kP7N0ZKbiF3qwKf1mkjTtxJAIeibAAFUBswTz6sYfxZiH9pTzzNsNCUWjlm' +
'5USQg1oLdjTqPU25NmFC3hPw2yqaFaUR29RNW+zV5hoKOxwY6MyZ8ErkuxLprtzZrlDNyiDZVCW8oJ51P2DXDr3eAiAPOjC59mkH' +
'lge8up8l4A46I4G6NKRLFx9m+PDGUJpNSySDPobtugbA7LK5f6g2Neq9IPrX8IfbPQv8DPeHEXbktOgbOkJoEbBSaQ6HUozl3Zxj' +
'LDxoRHwY79zLh0rHvBCyoyH/YyQuGCmtPY6JTiyMx0KwaapYQkOlhEY0wCi/UA1rbvS4o1xGpnXHYTdzpWlzewRYTtmH4rh5+Y/V' +
'A4Cqr8oG/bM5Wou3qrYPzdoQ2SmpJoRwGaA6Keb1iUwUpLNKj2NEdwXLKXrQKFqEGWgZc7ELDM8I4XYsXqrPzim3VZRPYNviTVhE' +
'xcRQqYT3NZJsNpKrAYwQKSypnneDc2d4BztjfLDCDTRAVVAdi49oinkri9e5cNv6Zn6Ml6JXI9O20G0HqRwUUyPIhfiD3GEQJepV' +
'OMgkko6QT2dGh5EDe5iMYv9tgABV9fH+Ab7p2jRCk7+v2HUsnHm/xLuMg/CFVlJ5bGXkvgZmusxixz29/AQ6hGgp50NfYSPSnZAJ' +
'qAxz7SWjxf7SqkVy1+ebNfu0TVo7Jbk4F6kZcC865ig4ZETYbstlWgzKN07nJ58xn+Xu4PfXegKiVZyGmJpTQr4A/JIKPl5CmKBD' +
'PhT3nzSqwQQBSzoknWG2PDjxIJ3vH84P2p0h0aQIQspAlZqo7GHxIpcIUtlkj9uUwhtGXJ7IuRTdlsbBowCE5ULwqNExLAmzi8Ku' +
'R7yDqSgGt4yVRTZlId2I4+SjwKKWF4FFRZmfA8YEHbELYmzBn3oAJ0ZiRWkqv16sKLRCjpWMBIDYchzjK6EY2HACWldKRefLy3C6' +
'egCiJIQNS6dDRHlliwbCv5whPBoj8Iqf8fx5dbMqTaZuXbRnm6szrkqUHp6E4I7F3xBbwriXylw8zdzBNsyN1ZTREQG5YPeE7XEa' +
'J52Jx8k6WnHiTYeYJxd5S9o7csflNvjEG/P8cNK+A7FtQSXm5jLbFB7mr25W37mQdFMKPjJwFQOMleEzqqFwDckGBrwuji2XY0PH' +
'Yu8NjuEiFlG03m3P8PHs7XWBedEmdetA990RkGEmW+SYFIlbtKkfAAeN7/91ffyZshxZyGjjAV+J2s3BogcADTetA/8s7uJ3deOs' +
'HRUZ66nIGI+NvPpis9wk6/TqAieFof2ySB1KLufQeMCIa3AJZ8jUbo2cSXs/6AIoBSIQTdIhyqYhShZRniaISIbwR8mliGSL0Xtz' +
'jrZZhCTLxiN3AZsbjBlJNCbXzeNM8Q/ZlLAeDYts8RossnwYiyydJCRKQkxBvi5JXIX/RiowpT/0gvxlyG0misjQ0h9VEhZhFuW2' +
'XSLlE4S3RdIfW8pNTXHMBYfYST2sNNAABIcJvKNQmqlSwrJKnBYq3XlXgMAFWqRTNOiYpIYY6d6u0UUn3YkmFXLczoXTAM5Sh970' +
'zPWmZx64ce7oTcclWnLzPhM6NoePMcSiToFoEeQXS4mT8cNgGac4Et/X+/Lwt/AjjlNDB4dgCFXrHdEK3J77haEOlIOMcSVAHQRF' +
'WJADpjjyDM27iHSEN3/qDHltd8wdFNDuGMRgzkmvA39h6GVE0TT4Uj6e4w9mv8dAGqvykJP/BH/QLJ25TcxTB0TBP2JAufZu7hlj' +
'zS8aat8CfXBgAGzQ87QpMEH02ZSBDf4i0mL/wZEjtuAAGAXuw4pffcFilrvi9g2XzEiL/M8pq48BBiBb5HHfRRxiTu+xWIFFtGZZ' +
'LxYAo6QcFMu/REvyBBSAabWc8f/oCEkR4pvSa+r1ztJf3wtMANYDCgAeOveCSRzC4GG5AxfAYJ/uebx/3sUFMHgpWc6FC5CbLRLb' +
'lSlcAKsl/t6BC5ALttXZJCEGuBqDNyqePoqmbTnBJDtnZACLV5YwYAGi4V2pB/wD5qQZ8w8YLx8X9B8vE5Zs3UH/uqlYs/oRXREh' +
'/5H4A42lODxVgDv0aaWcoVM8MF7UWHTazWW7N3rHqko8pd3YqOYY6qLT7jjBHDB/XxJ/eomNvSvs/E38//jkqPUz/EL43Eb0tvNG' +
'B0VAQfd1HnQSzYDonbhcpoU2yL3NY/Q1jH4t6AMw3KKM2AqOcyeDPuYMdzSh6yPTLIAI0IGcii/IgZwc7XhxNhwgcummyVybxgYg' +
'EDkSOhAEw2CuNKftOH6rwbNEmXtzT3YyFvNrsM5AqY3AQlKjMVcDcinsoEbTSJFagedqAJ3OcssNdUKcOE5MkvlRmvvLiK8eGAYe' +
'2vtan1Jh1OZAh3CJpDxAf+4U25SUR0iWPgGYoqDnBAD4MBFlIh4309siRmQEL6aUX7VP3jBM8eBytYEDC9xLW4M7/RpcRRW/OBGd' +
'JNmmKkDZ8GfXjvISxVsuMXAEMfwrluG/3o+4yihGCCD1TAVx8OpMisOf7Agn4zHg4BfIIra6cikWEh52K+LldJwZTeBOKL42DkSE' +
'7RjumCmsM63yBNCyLspFtGQdEN+M1AsL8rRENWc2ZETn5TMCgkhw1XHzayG2mArqDjIIGdmDgvtdjQp/h5w7Qcq1g0yybqYgQ6Md' +
'hdyxaKbyEbePxbMNBRybtkVMbBrL3PaC1+f5LoDZL4xEBnraiz50zUSkvYiG1L93nw1oVBaJz2Itt6y9iReD+OkOgq8RewqCls9d' +
'djCHypkQgxwq51Swe856rK8eQ7CNx+J5Zk6EGLB0INWziiPtwnzm3JlU8R8odt1D+j1BqnD/XeFi09FRG9HUt0CtdbBuyuJcflsd' +
'y6L5bzx3Oe68JCF7nKJz90Gx2WCise/P9QkKCcgTgFXPeKKMREuUYdVAV8aOG2Rf6cguG+aqLM+Yds/Pojsj4f2UfUGA4aG9LL0Q' +
'HplDb9yjY060fEgDRVGeA/1AhgOZ6wORmsNHrjl85B6Xj53Eho9oQwR3getHldIw1+FIO10/PoHDnSv/5CO5/3YhxJE2Pz6hCivS' +
'Zg7TJ1oJOTVSOaJaf4WEkd+5Ts+qqQCUHkM/juCrKSLON6V3fPnL+1oenUF7n5mlXbgxABGJuqHROsOD6XsVRLOVfEja4ayLTJmW' +
'N4W3bcrjuVTDdLLCoZaGO+9Synx86xNFjAf2ZeTI9JPp2oXYkelH5iJyVWdj1Vlm7n97hWWen49rXcv3g7yMi5CpjD9v30AE0bn2' +
'3hd/qmraYmD8vOXx1PUa0CkgtYxw9XRuMcxwsI7jK2NvxYLXwPxmwKDAR8C4D8XTNbkkIe8z6+w7wZ9HZFahJpBTmdyExnzpA8EW' +
'h3kvAxVFG0CE8BHDdRFIp37AnRosOtkQE5NZiThUKCRaNdwoKOFk2JPP1jXZC4ob4nHUmIgB5grHcilNmk1isZ0S76qGBA8QoqNx' +
'XH3B5FL0BRGPhbEPBg+bw53ziCjyiiH2mQ0Y7lK9OErojoy0FxiBGN+8bpkMs22abPJjvd++mksmZfN+X596kFaymZOd5nXeaJB0' +
'MueMfBeEMtkCHPxiZQdQoiGvk2zDco1dUrqN1LU3LaN7zLbJ4kpg1KntPMC1sGSMm01kiPr5kQeqzjEaNsFHAzXBykWFeCqroW5w' +
'IAkfuz6iwbt+xBwlt7fY3AkxUSkfVcKt2hSdYrVOAXBFewurXZ9KLVWNPGNy1+3L+2vwjYI8oJuieWdyVBhfJRf5tIPsOdX2LB4C' +
'cRU+nHAJnXYzM+QfqqObTfvE3Vcw+iWmACts6o34x8AtfmfWBH4MPKKI6iUYEgB44zPfe8cjvmRzScdcAN+X+N67JygNmn8YBn2u' +
'BIJK5d8oQm/ikCK4opIVPM5xQOyWVcMyyljGq2YsjAubTm0JEjDhATlgnh4QyG3iKW9/bIaiH7EZUEkxmfKHdlTMfJYwn6WhHyxn' +
'gPtikDZYetSC6WRDgTIZsj6UJSOfqyiq6VOjghTjCsydxEW4U1mdazdvYGd2jQsVARRlk0jCQsNLcB7VJVfjUYZJpoBVHaUz0fdS' +
'd/R04Q3mXD8H0x8NlAuJfU5IJBqSszJfRk6jrnKoMHXPCZX2+QPkR6BARYQegiAseZD2q6278elo/s+ItR8Ff0IT9b72iqYpTxXs' +
'ha5nQkeNVbAkzu0s7UbUXWZH3WmGTRTpMOSOnxF6GqnMKMWqhTg7MJKkhCmYurLeM4rKoSZuvJiMfwzjZfhThPvkYXt/x7OYqWKJ' +
'Vjno12d++ExFLzbVfQEnveljo5UAFKU+i1Me5vmZ6TNFEF1L7v5k9UeHPzNPtBkhg2c+HzjzUQAioV5FqZ1vVSQ9RybwvZ8fVoba' +
'ZodrxRbK0xf8fyUbEgks1s7eIJps7Q0DlzK1cSmxRIGbAPcAgkQGGeuu+Q7X3LBiH4oZQZOQu668EOm5A4uSN6KMz6qVtKeViLmg' +
'MXlD6fTR5AbipWuTDdrr4iRF9IIdmLzRYVqikfGdpb2JtYxGQcT6CI27Rn/yUg3Ngu+WaYAVsMYl7imaNeQa2g3nGpaapOSAJyAe' +
'tLsdSmwqCRLhJpwTti895yFJ+JOj1pX82Eu/4iXl1ZkGVffFdrss16vegaCfEe+Q+yKIkagXmRoHUwMHR8D+raHmnh9cSoIAKBhc' +
'si8tBIyegM0kyDBgk92N77ZNyvKQdhtQ1EjsafIqjTobzyqUib20wCylYT7GaX8RbqJYWkeMdlmoVoxgJjAtaPQK5l1y78rTHEe+' +
'1NaCMDtGW0fYjCiboN+nPiRVUC6vDqaBjydWhXM1DeJhGrDpLYBnlwgopXeSzi1dcaWD/Im0QvFekiBVI+VKyJizzfrt406UyiOO' +
'e5HqAF9lGdlsuvjAQPuOXPuOlBuP8Ty6oBg/2DqinU0XEgneMqwrcmCXhFHOckd8YT7ZOGRvnCDX6JtukafX8m3mTMg1SUuS8+Cy' +
'fk9Zh5bk/lgfyk9lTJQOswtF7dpiTbk66hI8Jsc4U5OA5UVWIHInuVJkmlVcehukKjlWFOoh9KNnPyvTJAotTQA3p5DVJuE+577n' +
'YPH6/Jm6B2CTJoUDDzVX2R3d0qkqGivoVLfaTRVdShShCehHE5Fbl6TMw4TQDtzSD59pnrKEDIR5fI/Cslhr620m8V2YrrKR8O8R' +
'eX07yXZZmRQIsmqcYSOD78J0ltXajKw2EWopztMl64CidvAGCtbZLHqTlH1Apd+Fk9inT9c/b1I9TW4pvfPLfx2rdTFJzC8XBeEb' +
's1DDzBi2VxIPuRwUoEUqUwqnyobEbXQ0YVZmzl6L0IKHTCZjg8DvkQlZjLLjorkIzEwpq41TqjacjPb1eXdlIc6NgYFMS9Ei88Gy' +
'pW9wFW4iYlQWHFrM7Q5JkF/Sd5CIb4l5XJ5lKoSzW2yKe0OqLFDKC+JeL4307jMz6jQ0DGmF7UMshFMD7VQUs443RkmgR7yrUXrp' +
'aCbUAlQTAjCXR2NwzbbhOlwWRlCjjHPNXPac4n1Ju05djLwKPuWmgKIg87m7UyPfqIbsizcAiiT80uNRTrnvheppRPITwyV1hDtN' +
'2lnkYsVziCP/r6wZZXuuG90ibkRurop9cXz5dz10E3fNCnfNcshzJ7UWey5Xe24t92pGIL/2avPn0nHGUYtc5R3VokzmiWeLbBUz' +
'lwkdoK88dPGDXDF1cygBM6GyPhYMwN90zTe5C3zBtSjvFQWX1nyM5FtvGf4sylW+zi9T3y7N4PuBJNgCgBQ/g5QKQ9YczBtK2LTD' +
'xD2hDKOQKVW0jkqiMYUtuYeKw58Pu8Twb+h87cCl0M/IOX3IIP9SnPpRFrp9yKKRyHWpUVtxjdqKx+qtrFi9Uf9iIMGrSkC/xsNg' +
'wHPK9y7Kh8Q0iydJkOlrwnHDBz2FP5i8Hzow3JJG4+Xfal/ZoH3uxQCm6OZcT+L8OeEld1jU/FseM4wnyxM+nUsHh95r54YljABZ' +
'2NLqEgAV+ZljaCoLepk4QoznhZFKslF9gx2aW+QIjkKblXztM7OXpQjAROq0hP9EH2HvFNcY5fxlKGK7kq2VIpUNI3hZQgPF+O11' +
'FOqwPUMKAt4K3SYsp87SdLwhF4STQBe4APKnN8UPReyyIR0O+S/EOPG5KM9mTpewDjZwj9FFcBPWxT4XUcs8KINctkUyDr4nmTN7' +
'OBgEdsXp5S8PMg7/XDc8fWBTHlAEK722OnYuqN/YF1RK5gfDg5f1qBkNKWOdRyFDROcU52mSgwGXs+No2FTHU1+jWMD9AH+DScAG' +
'RY4g1cuG/NaZJ0O+aHw8ubQNxoOXUsjd6pXKwPiUaTJIopKOOBOZu6UBAYWs5j2ILeooPiAReG3oSjkPwvSTqTGcvC5PUp4Y3K4G' +
'fGjiCCTCrQjF3izQ0SItNnOIbxVqCmOD5ETDo1fpQOhWF+3GQaS3jMmVo4/1Z8oGAINderqqOJ4/yp2p3RcHgNsrA/j1PawM5uuI' +
'aJyrum3Vwyso80PRHK8s4L3eEHndFt2Qlu8ATub1cV07dD8ow2XdOGld+cNEinMetrpmURL2an7QdTbrxknrqh+tRUqIE2cs76aq' +
'7sasREncp/shYpNhxHOiQBXZqPJnckWn3v0B1WyQpuP08pd+3z47y+dkoAj3Z4q08wL+gQOksz4AYYtH5DLivnrflCLue29EGvDY' +
'7UU6FLuddQTFpXA6sSOWmUhTPo8SV3h0roRFV01M/eGsidANPF/QlF3Uk4v6Vd3Gtg78FW3gblu63duUrhEdihq1RoPfVMTZItTy' +
'a09SN4L+LRr0KsqkEsCADOq7kxlPnzVUUADxjXUekteRPchplzvHkXOnzHa5/tihjMsJoYyjd1lkiTgxoRnHwl6if4G+9oPBASIx' +
'y+wT2cgIDWUoVCDkOfpyXq7rt++YCD1/jCH+xCItmv31D4dVpaJaITq7ON5TBu76obGzctdagkib7iYFW0t7wfAJIKtVPMJtclTK' +
'bmERBgyuZoP6F77hEVty4MCptL7odZfZHfGMvdr5mu6KK5OMG+EFiFSZc4uv6wbsqLOTKIkza1HniGmc9V1GKs34cqiYESiz3hfv' +
'i1tvX74vjucC0oPW3rH2ivcVhOzXgDh0KvX7C/zskUUHZusr0NdG4Et7PaAvj+G/ZthBRC4eM1uRbpB57AplNM3By+hEK2HzSm6A' +
'D1nBgSdivJNa8Ai1AvGWbdKye/9N1IbTpIEvEc0auh8Hy5km48I6wIkjfhKPoUzsbsdZD4mqaREXmAARCGw+5X7iivABwTERaQnj' +
'hGe5HFCBctYfnOfD4WKQpjc21HB9gPgialAf5gWRcBNybaUTwk6mhI0nlyfyGsYFZCRBuoFn8bJAL/6Y1ihxNjBYX1Y3a49Fueeb' +
'vCjiKwVxA/bX+ZJMM8SZYd5VCsggo06MDFnmhvs69aB9nQiJJPa99kRAJNf0gxLmxeDIH88QLusk4UycRefkWAZB906kGVE/Gelq' +
'MB245ShpCfmTuEuN9tj+a/zFkuvsnNoyjtpwKv/4UB4L33s4oHbaa1/+6qsUs4e6WhfHegrba2aWz7oOnUxqijjX1evI2S055MbZ' +
'n/F3Yi55XQOp8rpjMtTM6Sw7T8xi6cLOIZ/yjPTk8Z272tBzyMu+xjxqu9mlSCK/CDS4l/tkXDtopoXiDgtJ1KP0hV2Drhi1d1/d' +
'F0ZErRsaV98VXMu7IJsYpsfWQyrJ6b8nprJ/5QWTk5HGesFjPo2m48ktW+idonGKcYx5iurl5eaIZYch59p2Uq1NVYG8LyvwKKtp' +
'KfpzkckB5KG/DP3/r71365EjydID3/krjNXd9AjS0xnhccnIyCILWcmsLmpIJofJujSIQsHC3SLDmx7uXu4ekZnNSqAFAf0gadTT' +
'Mw2MNJpBbUm9M5KgFrDbK2C1D/uS/6T+wNZPWJxzzMzNbxFBVs0+CNuYKWa4283tcuxcv+M04frsdt3gKOWGUFkTHAVbUi/eRwzH' +
'SpYFWpmx47ZeJ9ctSqged4flTWTCjuyTichtd/eUpUeFX68rd4oRWFQpPegVOT6GTQ6huyF4DqRtfWd9ZxYGP8AvEbSQq5D4xOyr' +
'Fc8W7A7L8lTk3qIUIVHEd0K8SlOgp2ZDUYdKbYHSdA8rgzYKgCll0wQQLl8MmgFX6K0h62KioY5swpZ9VMO8zkUISffirALcYRp1' +
'SigdOIFvi9LxgvsBDzVKx95E+m4NC6XOeANaRzWv10aYDo1xO+nZYEqfTNpxPfqq+MDGoDvbORgbpXfB6sh2wepAfc14kzJqVEB0' +
'oFeCu0UbNShu842FZcNKZ7RJ3gDvbDy9oJ2abDafuaps9dPeHSmj25JGp0zDTL3WbDWb6VRaiENyUAataItqi27+Ly8UGg8hF3Cq' +
'M3Qt8kUETkfqwq0bVww0L8nWtuN5FageyzhccD/eGBe2MZBYGizJC5eEByT4jd5iu5ihbjU6Arttd690xADJWIFHiCbgiBqelsw0' +
'Yhe55XfBZXCNujKzz5baNQ5j6A50Hi/thjHEdKhj7YE9qUEzuBhutIN322TOZ03NjzAABZG+39UmWgdOGNZxE9zCH2lAXiKb8M73' +
'zdKtIAv377LzWOZgXcd4IKKYrrxSMka4a2T6rN3SCkwakzH6Uozwpa3Ib0zG6INjKEaIs3tQ9K5MI1UgFpj4mMq+pHRPPqeUBDWj' +
'hS/D93C/Y0DHW2VYvG7mL0TmrXwRpPGPHvswNIXNhCucs07MQqAs61UYifTm27UIu1WXjLpHxrABHWkHj4x93u+5PUsijO9miNnf' +
'AiIlI7sJ+7+AZHJM36xmAAdZWKU0Guvfg8FGtDS6JOgwbLqUtfGv8gnvfMeNmtCgRo1SYIENztMl9wEHaslTb2H6vxZ2ymEFHBxh' +
'GvpGdqACIJziE4ik9j13NGi3fI8qAOFkqTVb7ZdaHStQkDoac03ocA20wzZ88KEWPwa7mL13qmUC4yYh91rjhSrpxoYK1gAobe8t' +
'4h32t0IGIDdMKSU2u6vKjOykv9lWeOzoyKZto+gVhpn6mHe2SVJohTvYIewhAeJmFTUpqqj3lnEPkhgdkjltxlOTv9qwMCOJ0LBl' +
'pscaY8ssK6VtUqZtXixUEw8rBXc2aZnal0KhhqTyANSukruSyKx9jb3sFs+/2GyEIn96mRy4FIqRL9LVxtxfhekIkW2o+F3KF0oG' +
'o4NmqxSA39Xda9BM21eWQa1vlQ6dg/FwbG2NrVRxVFXN3TvCbmKiLyNOdlDdAQhy4/bNz98vQsrbQOB2i8jAtnEK6227Lq04lkEM' +
'w4Yy+3U1K1UAX+DmIY8Mbenb70sa8bilaT3e1vlqHm2/Zay91rHev8tEuIzZHBzEZZQg5VVhfrxKDfzRzTaBEd/vNWEm7xAJsVHO' +
'V36nfZInh8ONNNyV2mOJZD1wNxnsJKQ35jtGXmqzBgG5rtqIt1N7uigGBiBEv78FFEIuQOPEN5oXPCkXeBISxKtBgngEF7OPu9mj' +
'QIOBzbwFPJ5gzIHWvnmIFkPUZ7+GGIqssBeUs1AXG9uT6A0jCeYFW9mTwA1D+QwSwy1c9eYeOe1T6a2wMWDxTw1FxD2WggE6jbN2' +
'KMbevFCdl/xecWUodmFcBro2M1EpB3R3J5jrMsj12Ki6FeT6baTdfs8GTJxhOT2o3hFruSPWUlJc444wvp5goteUOmqsgwv6FNow' +
'bkUf3wUacUuaX4mdvjlzW1+mu0JuZyjliRYN/f277OTs+JNHp+zl6YsXJ9oKFFURVjHYJ4y913hV418fhaBIbryws8XnKlcnVcLE' +
'vduEPir6AQbNH/CZSxhpw/FogngzlH/X3YE8QvdoUN4bbEDbglL3MAQPGqZfMnLBnVTvYPmamLHxtkYxKhcpHv0eq3jtzRWVIKVr' +
'SnLQfyelZzGd0njHpm2qkvJGVBXBHO46/WahkQQawVIxC3IBbrwMFRKaMf7xvCv2d7NsGVMtAx+qywf+KP3mijITyp60bLes677y' +
'k9HbwTURHRvaBFv+lhZJJtEtDrHGrm4am7BlmOTi3TElTpA3sGTiXbd4Sn9LiyuyPA0OHOm6pIKT+lwad7rGxETpGjMTNekjKylj' +
'wtWvQC6exWk5T8zWlCZNDps/wPtGTrtMEriRrmoK4aI4qWuODUdC1k5n01VUcIZRzLxW9b/ayBK2b4gqSEVH+5usAJuvnEkjQPit' +
'+mrqrhXQyztAuSib6eDtbKavRSjyOPrRVZojwwQ6i6OSJ6eNTx7pWAMurAblGHrKFjipDVggSKqHzbqxYZNuDPcO9t2KBWK2WdWM' +
'DZs0YwhKBW1uduWHTttVYjiwgYSQJeZtJ6XYLvWUUjnl2TkchXoSjUY9cl2L3G6CGoxtt2ePwMbqdq0dPSTd3sa8BlJ55vYqeuON' +
'Itio0BsPpcqhv0EZRHeLhMU3B7Th1kfzegi0RSAqkQhNPWOFI4gjUfc3Gr6Dv1FPRqYXN6wM6qgRC81Xp5KvTqUjV1qTtNIrcgDG' +
'LZ5q96oU8OMQZ2aPnvadfiuPrZIr0ImeNn7yoI3RrqVsTi9sGNU9AjfamCw5vVIwoC2VWq6FGfeCVr/fSFRTLBCDekBJenYLF9c5' +
'eCd1zOgiutIlMLth2zkfomv65qIli3kcCcNc3tegRg1aV4zXUykxylSrcqPsl6zicDNO22MQS0rIKnta0O0iL+W+NMCQ6Xso7ZdN' +
'BHqjg7Y3nu0T4hewBu5OIUQTZ1QOH9GRCv2W524R/rIlHYvUuCOIb88ZvbuDdf+gZ7tuz8iH28Cr/0hu1u7GzHXbUq0T5kDfrSR9' +
'puf9sgBdgENTpXKNvnq42dPN2KeqF43AsMPu5BALUElZlEmUoragC6CHlVwPEwPAVCvOS/ERWSt2UclinTVjFykzZVOT9Vi9rI5c' +
'pDmedw20yHjNjWIP0dlhx/zTaezLvEKv5A2pfm/Wv3sH3HX3yxhFKB7uDTVG0YH2qEQ29dw1veFANT0LuQ9U9V3TVSE93pis6idi' +
'Mnfn3OoeNnu8/eRgPht6w4b3fYP2vZVb2+zcrer4CSkQjU8DpH8yvACF+556jEIr3UcNBqi3UgmO0a122Cun+VZSEdwOdKT3N+AW' +
'ugMVwNWARnLdCj3l8bUIUsq9iAaFr1ZilrZ6cJnmAzpIUk3eEFWr3sibYkJB4y1Mg0xgSBpDgmUDhPBdvKq1P7gro1cHzqAZ5qXI' +
'xqOKIrrpoEFOKHYD0WV3TKEnMv+h6xJ02Ehhi0wa9kBJF6167Jt4qv2NGXuKKsP2Km+JvaS4sf3G+3Pw1lHu21O4OjrWXa5t5VIs' +
'v++bft3toElt33dQeMM2fd+OXuoShGMwKavx9uSOHlYeD8vYJbv5o5e5tkLNPBxtRYDhqdfpa0WjjHIxQO97ld/7Nav+oIrO8gOZ' +
'sR1D3nYxsO5JpBmF3oO2pwMC9imMU19sOLBFMAqdUHQL7tGvfdVE/bw26IN8sfynUAaNSposb8HTc2HAiXRLNctGvL7EFDL8/lA/' +
'MZAZIowL3J+HvDn5EhxBcGJASbdhBCgLmXm77t9lPCM91DJOPXGuA3YQpQSVU+8AhX8B6aVomHcRB//9go/st6iczWOja0A8c2/U' +
'lxlxBpPeQR99mEZuEaO6VRXrk+W9wMdrVsNCsQGGXUHs1sUch3GXjdBg6OKjrfWHJO9hYZmXlZ5TNOZo+wBcjZqEv2Viua31+jrU' +
'FX+iydDsbQMZ2KbeHY9282vflMb+7TMm72/JYb/tesJpQBFrvBn8j6adDOGldVfEv7zyjV24O3ShPDxrW6NPCpONPUx26ACdtfbV' +
'vqHMTm+Xz/wnYuIfeAfGLBvhtDgneL0M8BswcBYfTvSdWnkhjZ4H6sXG+NdqLgiPr2TmcIBvwxB36e61ORVcPXvhuMgEVxPg/B4E' +
'vVe338h5V6ervbJzZQMmaJ/wjGWC2nJCuHe4VLEZbIVynQ8V2GjxbDg2n7R6HUmTxHKVeaswzginink8a0SpGiufHqWoB+BSt2KR' +
'GBR44hOJHyt6+/1hq7/uvtlqH1u9Z7bar7VKWFW0jNs8dse9Qc+ruaqZ7dI3KIDB0pt7EhgIvFNqL0FFS+8mLRNc7s9t7c/d1J+7' +
'e3/aSziI5rCw4S5Owvu8PxqMLSVC7aRilIhCWwEBXelO6jYBtEgb1zYX354BKlgqvZuL71h5Fbnj3TKOmbBD0g/Zdbf6+L4lhoT7' +
'TpYSFe+0BQRDn9ShUbqB0rR1QjL+xg50yGxTNHjNdIt3gqFrH6GWbdiemcPQZxJFOodk7JnEmC4Z+PxUcAw1NRV5aEmuMcKI3Uc5' +
'bPsGZ51d1Pnqbg1STc78ROLv7sGdA1WlIAwX4V05GCRp+jW6Y2+gWIVL8VB34e4bjSH4tO4KBD3j5QgJg+5pQmjuQ94Tbo3i6myO' +
'm9vAfMK0CRBWct8XVrWFLR+MipiJkegZPC7AUc51yXRUR6DAe2cRzFOQQlbpGiP1MIWbL9g8Po9bIbggFHzYdxsu9HfC3tJC5cY0' +
'iBgD0Fc7Yvw2B6zf36EHtPGO+kR72trfBnugBocq4XYEKHdDoTb2vjlH4qiaI7GUJZEQt+fk9jo8LBdZoHVhr5otsVtOBKg4vgnq' +
'meaBjEmnf9p43Lky5GL8I++hZGnO1y6yxVx61O6j//Nm1nxepEjbGw7ZHnwdIburXI6T4s32psAXol9uCmTOufTaPSD9SFnk2Sj7' +
'Xe+Ynm8s+i4GWklE38oNrBHE9MumvD0KzKVUSv13E5xL9Zi7vPGYD94N8xq58XLuqYkC8jh4m9M8bGhJ6pVbmippkscS/kISTdii' +
'4mDErd3SwA+N2oMdam9kj3XOdoLfdhQcxrAdQ0OWJSNlT1q60VW7DozRoBp7s5My4qCmixhU4oQlRCTF9g9HjfzOTh6BzYbocXN3' +
'Ll4Vw2b2Sgba3iLydvbx0aPTz778jD2Q3wyg1fHFFBEI5zzLpxhINktXuZgiImmWBL5Ip6ilmPF8ii4PmUgTEeVT0FlhM0t+LqZI' +
'wc/jUCynqEs6X8SqQcj6PmWA4o2ZzaaINYDgydgyDQWgMaaoq9BhwFNkl5UHHfWA+lMYnFKval2gn/KLk0gsrz6M/avnPIhymCVh' +
'alfPwPx4ZggqyyAKGKAsT5kvMgEZINdD5sVRHkQriBqNfAwa7QTnKx4yHrPZKgj9rukSLBxoBZnKO3dYfpWIeA4HZMZDB8b0VL1F' +
'DGc1XKvYdw1lceS6Xfj7Ev5zBf9BaBJ2l53Bjzn3hM2i+KLTJcUr6h++/hpuSbJUC5OVVCOeK0/3iqqMTNbGExrbUZgsuE6AHkQd' +
'JP2qmbsGdOpWpCVjA6uPgltqCB/E7qrPQzjjypNh5UnDldKIUX5d/vI0/pWI3v7TSVSqAMr1/eGcb/4wt/Zhk9qHTX7Yh5FJ2jQL' +
'kZUN3JDYMo6yXKQvA5F2hImaI2HHcTN9/TVDK8BZ8R7MDritKu4MNTOE+tgqdA4BaML+pOZtlhkJCOPlLCWn4cXNf4xZR9oA7s8B' +
'0zNbckBQWE5VuSWIXOAOCPmhSxH68/AK4zfg2NEBm/HcItGreIa0SK7TOV7MZ0j5YLEUUXxFFb6AusD3UiwQtA/glyPDfgAb6fY8' +
'vOoioeBeXjQGgf0jm3WaG0UvFzAgOAMDkIBDfDp6jmfZffJBlh6kGIMHQEMGteloCRa/Ect3kfDUuGP0nwhjSla75ikQXPRuoKr4' +
'6uuv8YC6YlwAI2JqqBJu0RLGCLhF7ahFW3GLVNoo6Q+Kf5rK5RbkInn7Dsbd9rLO2C2X7rsbSvdLZXtmybJzh+ngXyUHHUORgMYl' +
'SKh+jzn9iYJ1K+NFVCnzQYstip9XnTDMyWqwn5SH1S+TeeXGjshsPBIh7DNw28/YeZBKiJIqWH0LI9Ruk3G35FZqc5mdVF1mC8Be' +
'CVrSV46z9xnM68ujTw6rRS/VtURYuZglnJxXHxAkvgGWKy2UZaSSRoHLELnSS4q8Sq9M3jq9pEwG6VVbLelA65Z5cvm87ErbZiS5' +
'bpSUpN+YcELBI9pQBdlOgO+BKTGNziYVqkQnIOWSemJkmZbH+SXeYTZSFAPvl3t8xpciyhH/AQnPlM2DUORCRoHUd5MZWHHnDrut' +
'T00jwdrAGvcH9n6Li8k7BcuIMAySDI3oZLjYRLIPXAkb1TOdIJzepPTzwN3uG00Mky+YD0Cm9wBBLp4CPb35R7gG4zQ4DyIe2hCu' +
'uBRwD+JFO4/TJacixsSWWU0BrO9Hl9u4TFmMWGM5OibCTOiCGznENn6wwg6O34EdlKpuvHsnLTxQC7XbjcWrMnTu7hydlrWADX27' +
'sTUpEUR/PpqLRn389p43pXxrcsdTdB/2msFx8TwNZqs8pud+zH4Zn3M/Tkvs1QpOlNw5q6Rgf1YJnOBV4mDlnRL0Hdhu37XdUUuC' +
'Prci3Woe+h4buCTtuD3JJ5f5VpsBlOrZpojgGSnufcHWgNbx1QqdTviaLxVmnWa11BEsU7BFwt4HgYxffpzUCNntQlLrVk6RwZaC' +
'UG1V+SXgzUbDgvPekjRh3LWq5dDJUThwSV2w+2DTI8FjLCftooBpaj6MJdavrVWCqDZbpiedC6Ue9UK+TGim7quZoviOrumgK2mN' +
'cS9Up2SGczJpXOqytnZGrP8VeY0XU40qAgvMLH3gzErvUEFRlw+ANcasShOosY9fVO8eqPzE3W2l3I1LNZNrNbuy2WzjEm3g01vb' +
'pbWZXck1mr31IhW6I1Ad3b/L9ir/Y0GU5TyUdxIm4OBhOOPe63pRPEgocuY8B7HzDbuAfCZxOoWu8UKiv9I0TjP8U7VGv/wg47NQ' +
'+FPS55HeB1oUET4HbjFdiZI26HzFU7/zOoh8m80jG8+1zXh6rs8oinGqha+/puE5qq/ySYbaXSUewA+HJ0l41YlWYShbrTiIryJf' +
'zINI+BVShCIjA2H6viTVDADKAJggVjqoKcsEE5dJGPtBCiR7KYJYg7xAoWUCmBcMcwtCRT37qfDEDJ54PFrzjAUooJYgacHFEEaM' +
'8c2+SJD8AssseHjG17Dp6LPgwQs5Rnom7dTpVWlyPEPvRXqCViaEmb1Q2cNKP/oKO6xoZ0pOkyDT4Njv3TtUU66adjwOd0j3kDZK' +
'RX/S3MzeXqkZOZyGluTZYB4HbOGOQNzrytQdylK6n1WUQPFOeVOpWtACzmnxoerVYWncxsgOjSGACvu6xAaYKwRLHq8wTV3Uvmv1' +
'CNUDPA2v4Px8ce9eZW/Hq/ywMg1pWnxbra2LRRAK1qG9BpbxO3fMbym+v3nqdScufqher2tzqA5Rj2Ks9FQTkuIFTL1ZhT18wAbd' +
'yvFXJAWOrC+ykDJv+WIdh2s4XlU2ocSRe3GUxaFgt+EUaEJgwWfLV84FT6NusTmNpx3rFdgo9lAc+wKJIpAASRpstiKsXTWAqYWE' +
'E9oWaeosRZbxc1FS9xLxKo6gmutNxKwy63WqVhFON9G966qW/jMi/88E6swubXZlswwAiGyWgXoJddqgtYbfQQR0G7hqm4HEC9pu' +
'UrjZbBn7wmY8WB5F+guVDgfpvyVvGss2O0bjAF0J8okirq9+vPGQc9R1q4VCfr1oHjfeinLUZaMGjRt+2jhc0dLRM0EVf1g/zwTy' +
'Hq1dGrYLOZXgf11a48NyMd2LLGhOSKWo+gRZ0vgiNGnJkl9+OfOPF5xWVZu21iLNArAU9aV9CY73lP6RT0R+Eim+Qt8IAAli8BW3' +
'b68P8RDh8xqNQH7ksESBSMF1za6plyBr6MQ4UaorkCPKzR+qJuQFMG3Uu6oDLue727wiRokqZYCp77YtkCpQrfRMXHRbVkq+lsff' +
'1shylwnkIs9Ycp/lIsvF/QVPI5FpVdGXSPA+U5xh7bgahU6IZWzYs1QojGPgHI8/Pnrx5ZPT0z+Tj5Up5CoR2ZSdzn4pvNx5La6y' +
'Tkkp1iXL4nVXkfOLIPLjixo1/0C9mMqZeLkI4EK9ZQz9ARUxV+OwNGyzgH54aE6pWUI9w+0vN9AbtZnhlOc2yzybJQvJVx/HqyiH' +
'3ebloCj1INhqKZ6hTSA/lB/glJ5lnkAwkcw7ZMmCY+a0ZIEC0CE2GojMCUV0jnxj0QtqIvWeNT7YIC7059lr+cfPUVVHFWCxzmx2' +
'9tnpi0fw7/HJs5MzW6srnx09hZ8fnp6dffniFB7ZaDD5KE6fwyD1msECwHWaKw74AfNjbwV6S+dc5Cch5N/OP7x67Hesc75EpzJZ' +
'nqYIa0HR4zgCj8yO5fpQKBQ5+4w45Y/pH5IMH4CMFc/nn9PDeD7/BZKAW/q0piILfiXkmaW+0qKnhAMsmRwX9PshTEoQnR+HYDdB' +
'4Q7JLdX0k9RUvKnNIdaBJ54HlyJ8wfMgxuVSnqWyowupaUnlX3ehrUP1diGC80WOr+Wf9P4W09+pO1Ut3GdHL06eHTkAD6FqqWeL' +
'btHAZ/VeP27sSU5j5zO2p5pmd6n/Lgi2h2p6Ox/rEotyiVvXt+SccN8/WYsofxJkuYhE2rFoISxbrkj3UC+N2gM/hbYDv8sePGzd' +
'NgF4h+rFzRbxBdZ4w15ZSxGtLNu64EEeROeWDT2uwtwqIpcuoeWfdi67jhfyLIOxOXl8fh6KjrUIfF9Els0ukdYEPiDpo5QK7b9r' +
'69z3ddPQ4HUx9jzmWd6BTY4kAmcAtsBPOxa+gpjo3IH3eBbwdoVf8DQD/YQTJ9wL8ivUdwINehksRbzKOx2cwXopUDUMez0cBvU3' +
'X0KrnQgrPFstZyLtSKuGk8dPYljZszwNovOOleR7H76As3irpJKA+IF5EIIObxn7MVsEWX7zpzTgrAM6dFDuLW/+GAXx/RCaO4Pk' +
'ueeiy8o6Cj0roViLUNGVTmLc1R2dr6lvs6QL5v2uRPLplyYW6eZHcfoEmuqERhPYwjyM47RTai2Urd1naEcsN3eZtLcF9UfKLoH0' +
'tDPqKRtkEl9UesHI35Hs5y4blTdEKrj/PI3BqCPJVSFJSsLF4Zr4Z2enz4BwZaJjTimclMe5WHYsDOvf83m22EuovWxv7Vpd1GOB' +
'nGEZtnRo884ddpSm/MoJMvwXHjqqatfQLuMoAl+b/eDL1OcDbQJLML9wuJcHa0H7qDDLYGVoFaiP0cGrwL/8wuRxsMydO1gWZXKt' +
'/HnDfJ7zKVS3YRw2lrFRozMtyiuFwbUxd6E4597VW04fNLa37rdMHTVZGxxJcoF/ieozGNSUvWERBw8r6zmdlr5lsyjwXk+ZZbFr' +
'9QFyjDh6LQJ+CXK3wXG8ey/Eq2BPQHCCiBR83kJ4r5M4iHI8dFPMhyhC4eXCL57MRJbjKcBfPCcDBvByb66xPEgBU2ZFQfRLcD7M' +
'RHh2Eaf+lFmvec4jbgFbDjdEsRGCUCpWin1/CNQlC+McCIokLWAxOHn28sXpJ2CZy3jIp4yDsi1eJiLKOFvzgCUpZydPTmxGVOer' +
'FXAlTLfB82CNory55my58gsNIGcJT3MwUXTEpTNlPJoHeRrc/McYWgI4rAgMGJRZhHrhwD+EoBgQS8ZnYOUI5gKRTjM05dC3Lq/k' +
'9z3GoyM/3Qn8y0NdAqYP+JIFT/GiU4VgvRw5vd2iOM4tMIrwb2MFLGHUeC7ZSZMk6YN7cHBgm+Sx1Fhlg3RJH280jfvCbLpMxWXf' +
'3fYe9ObqKlODavooz1GqKxUvdh8Uf3OtisPzl3HOYSxSwljzcCWyjmyo66TCX3mi0+E2m+GthwAw8uqbdYlmUSba4k6KuR+v8qfZ' +
'uaTL+ijS4fppx4I/rC715uTg74xNqVEjZYIy9Yd8iYTS+vlKpCn4XVp0TmEjPPancmc4gW/TWtMzXFx8GNKZlItg0+03VetdPqlq' +
'OvEYVkZtzHFptJZ1CEWx2cdRssqNCrKTeoElv6y+praPeepbXSeIIpF+/PLpE/bgFmPW99/8m//GzsQKEUi8uIGXADshZ+/PHh6f' +
'Pn3+5OTl6fv3Zw+n78/Shxa7R0387g/wHvyk5JTh1N5jFhRl3/36P7Bnawav58u8I6cLbnsL330Eh6N4Kzc61Db7+JtvGXVA8696' +
'YO9nCY8Y8lsP3pMM19TZH733sAPlO53PTo6enz778ujlyxdnr4rlQz+HV5b1RfdV7wvsrvv+fWjrodHtd3/3n9hznmUBJN6m5p4f' +
'nZ09/vQEmpK7o94SfhYUL04FPIWoWkoRrWzQmdEXfQjyrw/eS+KL9x5+GvjcRo8JsFfMRcZt5qU3f8why6cAnCnhBTwE6giOEoJl' +
'K87mgbfgqFB25PdY6oyChHuG1OKnHQt+8DSIzwRerPKduT2Y9X6c4CnETffgvb3+ew+//+bf/O/sLE5zARYVEd18mwbx+/epoPwU' +
'kmGdJU86HZDKAzzt1dZgfgKYl/dw53Tg7z5On4Nzl3nGNlLtd51fxkHUsRqYYdi2WYW3BdkVdJNgnxAX7JMXT84EJMR5zlO+zJAJ' +
'gXadDJ92gRHpWFDB6pIpx4vjBKymtxjThROeL2BkThD54vJ03qFSXdCnI4ICVZoya51ZpsQk8qexLzpLomRyXEvgOEDw4LNPM6tJ' +
'PIpBNFrSeNYZcUFU4Rj73VKFBqcqBXkonuIHVuQbszR8xPHp3ulz/IpPzyxZe52d4jo0j1OLcUtSGRljhVbfpmppzORV+WEeqarP' +
'OGbjrI54lkd7eurxB1a0GprZ/Onff/OHv2fHLx4fvWBnR0+OGE4Fe3bEnj5+9vER++jo7AT7MIoUcwTLeraabewEbxmYY56m4nwl' +
'IO8zXwbnMbJSZ58cQVCCmLJ17N38l4yFq5wv2S9XQD1sgzdC+3O/1/sZUO3Pn4OdBqLJY+Fz0OJrnomKFaX6o58ZJeFx0aZDg5sy' +
'69FKqKSlxfWg7oD6PTEtiJrNEqKZNuahYoIlsS9SIkrmPH0cgPfBDhMFolEGGRcRXSvNeYokNo+BP01vvk0g+yi8zHgIL4FLBJKX' +
'xljOmDKcrs+f35ffDm+Lierjuy0zhHUyHq7RjVvxuDETkSfSlKd6AtWgwYYlhweSDdBN+AQwZm37iDiJI8Tuh4IiAsoes+/+9lsm' +
'WBaH2La6BSzJWCg6EkdeGCDIP+kkFPWRx7JEQFrLqnOoSVfsizrlTYUvGgjvRaYt6surx77x4wyEDLK9x/HymAihZdHPPwsiKAvj' +
'tJm6pYh775E2MqMgJtlcyLP8hbjgqZ+Vnp2tlkuO7rD0LBMZGEaMgYjIN4wZ2LSHusczKvpn4kobtkE04iG/h/4fsCLgCgqckc+n' +
'wDCuwReUhcE6jfc8HlzyQgRJoZ/0eYwuINe2/P0U0ZCAgYZ+UfzxQgFlXn1hsww8CvWveRjzXKTqZ5zOdLkFfy1oKskJEf/kUbB8' +
'WVHGenEUgUo1jk4TEdEVBJL0BbpyXWQOyIJXpfgwZSnFGqYuNknjHHIVFlciPPDikI7uIs+TbIqk9CLLpvfvI7W8wL+gEdoY4oJ9' +
'JmZnsfda5B1q8V7RIgQudKmwE0dxImC2aCT6qbT5olf6GjcuZLoLRcfQM4i1A0J7t2gLYzP1Vi9cYoq9V1wGd+6Uthf6vMGmqepl' +
'wI4c4F5Ci7Is36ntJvC20dvw66/19i/tYq22ITWldRxH4hLJPQ9W7Ltf/96QvzOiRBn77u/+2ioZv+WQuqiohXP+ApWmHev7b37/' +
'r9nx6bOTz2/+xSk7Pnr8iWWrDyiNo3SMyi6zypUAnZvxD0eaTGDukpBfgaK2q7/A7I19/82//e9WAROGi4ImxGJR4IIQaVq7G6xn' +
'dO1FmThfBfCH8CSpzES6Dvw4ddhJSBcOExm84x5kJiBq+3sGDWHUSRSvY1Ad9CEWbpXHjnVIwpnBr0V+J579EjSPW07KReZgadx4' +
'GWptg/kVVkZFI3hAQ3KplEHqW87iFct4kMJBAvdTIPtB5AUJD5XXEwDJSp3IlHmp8IOcM9SGwG3xy5tv2TmPFvGKdRKeAv3vOuxM' +
'sHWMV4fQtxF4jcRBZrMScYJ2VKPZzZ8YV8qTm3/kDlCuVlNCws/FIkDo0uIAvfXxwb304xyVa7rMTO6uep29IY6jcUNZh5VroOE+' +
'OWy4TyQxRJJqUhKpPMH051IPArzQedR5w/Ipk+O0yGUC1I+mhsNQcJJ0UPDC0KQ6Y816JK12MDQ9UrnSqETooppEydsa1RMc4pmS' +
'F9kDZZpQ8iFVJfNM5qHIQ2NTN7W0oF5L62zkd5bZOZ12WC1cLJDh/j9fKrB0EqeBAolfng2pOXLy+JMkEekxKM9w1GiHguLdDWTp' +
'UXAeIDfm3fzJBz7eJ2UpEBUZpYgzUt4xODtNmwTmx7JpuNUt0tWzCKxkbcfz7CryjMmUxi1xiSbO+hlVHDbKPJ+KJVslyKCiNBLF' +
'7MMnR49O2KOjs49vs+M0EAFbLenbpFgEARuQ+xlFFtKR0M3wgbwYoBtSgGrVGEr5pFDRFz75dcGL+1CDCXD4MmYUCisaoDjs7/72' +
'9//P//lb9hK4sYzPg8qI2adnt9kJqq/4V6ugvcN1trE7tQ0ivg7OeR6nDk594b7HwTTJKq9hLUHanjKrGJJl01pcm55mX2o/Rnn8' +
'mlv1wiCZxTz1nYs0yMVLsNGjDfOwuGefPz56dHqbff/NX/8rq9qFLKW+Cl9fy72UiiUUbDmUtFNpb8qSFn5CUbNRlLO+++2f2EmW' +
'CAq5M+QZ7okg5+l3v/4HunZ/2rFCwdctBFyvWSrgLHSI5MP0PIFK24aMLdOAa6baWtMA3NbrVgflNvbRcu91WzrH1a1/i+xKynE0' +
'Aw0XLxgBROrHF0AaOkIOAVTGAko+EnMO/B3042R5nDxP44SfY18ImUEXk/R3qTJvIb8SaebMg8jvJNBy4gT0SSC6SXpPle/coVYc' +
'bxHHWRBp//BD87OVVEo7HWTGitDoLXiuyCTDfQz8/zzlmcikNMyzqq2aPuLPP3l8/GdffgqgBq+sD2OOCpLbjKiBZVtAxiB87KtV' +
'EMbAbv7Bsq0/X/FMwMn4t/+bZVsvxJpH3kJ8wL7/5vf/3LKtn/8c3v32N5ZtfRQHLIlTlsQrL75t2daZWLIkED73sYHf/6+WDd3C' +
'37/7rfXFYWlYx6enz3FgTwXzUL/DGb/5IxT+w99D64GnM+UABmywhFf//ltsM8vAJHgOpwVb/x+WbR2vUDkB3/e/0PcVfdvWy5v/' +
'A0g2Vvjuj39p2RadNyZWIGjyzBMpFP6rX5sf+YWUdhc8/yQCdrbmuQMi6p+vAu91yX0nDLKWe4R9YH7/VK+RUr4teI7NlS0QaOJg' +
'2Kz25eh8VWOnZqYzE3FQ0jGlY81WeQ6u9sS/zGRwC1PPD+FRiSh9pUpupBkwYEmsp+wrm321QnsT+EbTlqZWKp/Gk0RE/vEiCP3O' +
'rGB6yl4zxwuef5hHHclQePSzpBdNBYTTFu4rh+UVKfkuQIz3giN3AJyWsVpzgcyS7OMjIXzLdKgK1hum1Q/WVNgP1iWtK7b1NDvH' +
'mx4YP4NOACPBlgLFfaurCuDU4Sv8S74tBrJxdeHbqysIjaKNjLgINcrK5NeeVfqA+/MZKrWyc+yAeGCYtHK1YE3KA3Lmx/cevElF' +
'pPwBH7Jhl2rSylFNfDAP0izH39hK7QJ6g+Os+gtZkOKiVhZKyq0B0X90T9ls5PZ6mleVq/0coh9LewoDcIIoK3YVknJawduK0qtz' +
'pykDxJnIdeL+uSj204fwU587+FFZpqKNQ/l+wwZHt2pUYBbn4ce/BJWwqLtokj+kjgvDR/XXyvksdi2opIIIxDwsuXGioVa1VM30' +
'cVu2qFdS/db+6yUKUKHdlVVp84OT86xn4RiUYQ3z0LqLKq2VlCVAhkrXRQASVjGHUuA6rIolWKwshmVh4GGQen9YbO3b5LFXwL40' +
'02uJXmG0Ki8avb3OROSXPlqNXs+Lkg3rW/C1uKpuPwrqfA3aYrgPT2CLSiaQpmT7blQTveOWb2iuSS1faAm9eC9O2N5DZa9ocQEs' +
'qWRA/fLYB3016Vq0que2fAL6A/3DuaQAYfUTnZy6WolcFsRxrpg189Fgtye1j8QLCFOd+gq906Q8pJ9u8yN7La7IbezVFzUp6Fp9' +
'RNntTqlLu7XOlecde8CkPyZNjKmUws4KoyVkRS2UbVP21YoTegRkNIfaoMUEHd48DpQeDsC20PcJFboIN0HaXKnfAxOTqUPsOuy4' +
'RYOHis5oFXmc+askBIaTRGb5MBEpZMHE+Aq0ZWSmB5YCAVOqQ4cCFdBKkYr1MawrmRng5+cJsY4S64QmS7B4zrQCulCxCyNgUmq3' +
'YlR/oKpQKFYiMPTrZpda7aUflpRdQu45ExqEFYMs1f48qVS9TEr1zHDtYkyl0TyO5kEU5FeHRRfFIxX+JekcuICUvoK6LZ8VCiQo' +
'VypGXq6hhlsUR6ifyjz1bLPrvWL43VK98vSoSp8nssbnSUGBdS9w1LFqywkHJNlF3cOQQoHlvgWtPbobClBqL9GeFq+Uo6HNnoHJ' +
'IKr4EaLhmdBY9L7MAdowJxshduygg6oKnsUnGHIrP4OegF2o7n9bvCvccNmdOwp4tf72leli+AU0uLWQ9KylPW4O3ix1qH1G9TeU' +
'm9QVv9AfV2y5mZjHqdjiHWjqkZvcDaW3YemotDgN0kKEsj+jd5tdJk/EHO553C82ReApqiG5alnm4YOSzzf1cOcOVbl3j73P3F6v' +
'h6HHssZeQ41DGgdwrjAh9GXybHSqn2LSDPDYkhv8UFXUn2pO45b5kK6BximLxMVzHVNU8pHXBVHDqIo9ZJ0NC6Jin5pKPNB9FRvI' +
'KfkUV4pcy0PJ02A5i5tMUsBIRAvhiRTcz/6zH+QxE5e5SCNwQ4vgMsviWSoyD7jwlM6lnFywOwLJemmSwIZFqJfbsCaV4ki/trX5' +
'eVJq8POkobUj2KWPQCGmEQCLOIAy4TCwmLcfTeAw5QlFzHGTZ8m2hA7YrGJUNMZgpmEHPxBIZs2jHPTXwBNkaJHQ7AVc0BViWg7i' +
'LgjRgxLFoZiCImp76/iV735t7Ej3mtGXfqRGtWWxMMcHKIWHOQBBAvN8+y34ENmsaiZZZYvOGwbOv9KJv7hfgdBN1dUJzr9TYytp' +
'RL3Gz3wtrmpfpbokSQiymNFg2oMTSkQ3LLkkN1EK/QkFGbThZAg6bFN97OTTz5OpZBbQTF4RNjSqksi8OFwE5KrfLnbAZJyRExVn' +
'izjdxg1QSBM4tp6THxU0QO5Z3SmAGqVidT/jweo+MMnxCgzeekzzwCOzdiGuclDSxJmIjpSTdkexnVsYmP+f4agwHNW4gAesJVKg' +
'VvQVOE8b8ZUAR1cl4+XSBQ0npuN/FgL+PxP9baNQDcsJhATvLqAZ3PSMZyKSUjPAsxEhmbIBsCk55UlKuAd/RSgme1AULOXROTri' +
'JTEEdKUOO0PZOBch14RllcQrlnCw93YKv6FbZG04h5JwecY6IkIgMnEhIEPzPPUgYIRElBwQ1Rxo4KMAAqSwgzV6xmcsuvnjWgRo' +
'6wHL+Vr8ypbfS26/GvE2XuVp7CjnSZinP1+JlThbxBeRdOvL8/R54L0mtSP6QIA35ZNgLVSsDglhhT5H1sg68j7gGIpjqjlj8Npj' +
'HcS8hNvx+OjFozN1X3rswUNc145O7m7NeCbA3NO57TnLq3wRIAzSbc8JxbmIfPC7oN9enC31S4Rz9ECFCXH5U3b7tvcK2vxC07oO' +
'ju2VpyIqel1IaWHy0AAGCYOFMXdoHMZrOZYHUggBcJseuONTaXprQdemWqcYs1Gv3zMq6hK1uvL7jIquWZFe12qZE1EZbFHXLFRr' +
'IYEFraincnID7SShoZNMQmmf6FIdYl+S0MkSZCoMUktRtGBGhPCpu6yoChhpENciTV5IqIzR6R5gBKU3WqihiVCmEgguxcHI3+8D' +
'QhtWpnK6mp747TV1UV2ZlntjzTdUl0pKC3dL+7rMdSGxVooOoBPaoeUpoWemBampZmm8lV4316xOU+OUbKhfWp36Smyo+RbbQN4A' +
'1EoWp8qgVd52ewyzm5TisvEaBOp2vIhhz5q0axZfknGB6/dWoaoiFweppEVr9W0zoocpR15optXA0UCHax5d6FahfCq2u1LoSl9B' +
's8CDga9UZwnIX6mPfUnyNyUVCX7NV+q5cQkox1R6+U6fcl36GGhMjurBg2p5oOPl9uuGLtM4U+sOWzZJLylVlsIJg7VUVYFHIgA8' +
'q78pVhAqle+5itfcNcQe1zhOFUCEUXjgitXgoPRff8Oe3fzFpydPdARiaEYn/p6dnB2fPvn4iH3ylB29fPH4w09enlpGu02hPnIO' +
'H7I+WL3voaWcHu3JCDeQauZByGWgoDSX4zVoGcGYIstvviVWBfEOgyiPvZtvYUYwKEezIRlGEQGnFPkxhdgoLBjyjVSHBH7KSxP1' +
'yHVfjPIdU2MgjGUojppJHbZuQ3PDUUXt+QFj+lGdP+Rjsq5nIgeLmUjzq461twdZjaFDxwOEfJ08D2dthRkkik99hQUVY2IWzQSy' +
'JPi+dLWDv8N3/+7/Zi9fHD2DgMhHJ89eYtiY7BN5Byj0/Tf/Gvzxz56ePrn5658/Pj612FQFF0DRgkWh0r/7HXty8uzRzT9/8fhU' +
'tyeZH+z07/6BPb35i5ePj0/Z0fOTJzf/4pR2mJqNcognxe1iIzLcEj9JBe/i5oX5+IBZMogXfuHp+M1fFa8xdnPKrGenn57e1ptZ' +
'hbUWffgi86hxFZva4oxjhjKYJM9M+sEqLLECQ1VzlzlfrUR6dYbazzg9CsNiy5SxY96wyzoEYpEFoWRojuMMd4UFGBBy/gPfKA2x' +
'QqB6U6IFqUghSjdIlxxwoUSGMgNGe2FEQqpDErRKrsFTpDYZb5pkgrZLq3aVElobc0c9bfaSWxvnrtmZiVVOd92To+ruVMSeoD+s' +
'EWySqkCTTAaZKP9vAvhpptnYyGFTOTrmeJwR43nIfTHpWdLqhPESDGKEH50+PgN1E9RexojgARJYkLGQw/u1SMWSFkIe8tUS7nfp' +
'Vf711yUnc63cUC5yiCLWCbw4gliFGVBNEq1S6WwNryh2nQ4fFoKDlJJbE5xiDF5PtZtTt/CpsmTkB8XW//Ev2T1Lnza4v1I0DkK5' +
'z5/j/fL9N//l32Eh+VpaPKAEKdAwCF35VFulqaXrrYwZAHHxsltq0bBJUrfkGybD/CBChj4JY1C1ARz0j8u4iL6kT4RSvZ/Jd0XQ' +
'ZdcqAusr31O2oRZfpWalaSAbwjvfflg0JTrm3xzU6yAM5aD4jANjkomVEfTPcLtATNbvfmfZzDrSLVt4KCgMrlIU3EgZRIXRAGXJ' +
'85UoiirtMTCW1qcQRYyuBn4MW87AYlBKZkN13NWkHyxBzcUVi6RpPBTvzE0cB60x1/7+XWSnwLshpnitldIKY+wazPILw2MF3CNy' +
'CCxYsgy0ydU4t6rT+gaHp21e6mrLlzywN7dn+oVvKIkgaQquDEljQRtlrKL22USxFVwRSc0CMSDgsClvQhlBCwWu4tVhEUSLsTdh' +
'nB+asbTwEKJHDs2IWngIuMbIWMuwBtYU8aobusesPVjQskaVlb1Yi5glChVyguwj8IIgx0oVFtTtVmJ5zZdG2FNxVgktueRpDKHL' +
'mjOAVZUDrS2pGbkhy0K0QIsQICP4MeT/0dFtq1KredM8hRR5TGSZ0DEjSUrbWkc5YIBwOq022CQztIdKUCPf/fof2LGE26BAFkLZ' +
'eGXM6hfIwWmeBfeeAs2r+7VsnmoZyPCmHIpKyAgY9wMoCITIgntNxfgosakpjqakIy7GUex5jALVvbYEW0F5Gfl7KD8SAQKldayp' +
'XYgDzS3TE+kHblXsFnStFAPTQjianFw3UI+aR2iD4kJlTNeRPHU3fLlKW9Zn0w4CWtxRwVUbC26ecyPvhwrZX2bnrTRJPf5xCUoR' +
'NlkOTX5jHpN3XMofZzFNqLylot67qJHkF4ruhoGrcWDMsoVqEsoEKxXdJhxhcwQvjKbkAmqMlnhdowSNN0Vut2G8csRBJLqV4E14' +
'ZshP6PAD8XgF144MegcFq0LvwYPUZmSjQStvt5CfFFSBgDCHRoYdmapSuGiBFU9JXNu+LNOUU2KNiTWyavADsSWKHHzAlu3QUL9o' +
'CKtUW7ouUhE0yHH376LRaarMYyBXChC1MgqFwlwIxbTJOWonxIugIJcKYkJbaSEpHz2UAR5eGoC+AzLIjJQhcLZKsxzfXtrEtdA/' +
'sqxOlcymBQ0guqECx7DQbDZ3h8iB/2Q+3HdnY6vUzGAI6SlVNkUJmqG8NC6paYC1n6oh5Ai7OAvOW7u97paJh88hyy+elq4G4mjs' +
'ovCmG03kN0P+mWFXdUvBROaUWccvpKamkO8QBU133AWZIwRg8JbZw7xi5WEXIaPrYJbKQD9sUswxiKA4lqxWtjPqbaDqSRp7emc0' +
'zIaeg30Tm1RBGu8xeIwzBl6FpTkbj4s5G1TnDF5IUVrOhvWTfX9+MJ+D9LPkYViEZrVuP6NKf7zp5pJbofhMCazijA71aei7hy2d' +
'zH0xngAM52hUROYCZs/J2fOT48dHT25vYlWA7H4JYqPuvu0kzSgJJ6y/PxrKvSBVHqUS+z0GCaVV8nBw0wYLs8xICQkpO0bpPhwp' +
'SN0IGSolzQHAmU2nan05ZZ0GWw6kxIM82OurKdsb99geq9oZ+8NeQSvliqMbhDqfYQiJ6UG4n7KA/Yy5RHZtJk+EHDWkqR04Y73+' +
'73JQx5VNZ2kdA1YttBvGJtTz3bQJ1dLOMEGaZqF/9zuEc2ePTl68OH0J8dpbNwS0oDdE0dD/kA0dlbm9RHF62xuuSJkmm69aUyoo' +
'5ZAFd4sCCSCEsu3dYPRKuZOG0EGIUmWkrQCom9vsBQWwRn4MgeKwwbHImWn6wJJbB5CKLOHGGFQZk0XRZ/Xv/pMcBaCpxDu0juFE' +
'smUFUUEq5Ipxst0qYqJTISerfpvGhreAGSq1YZeYOEOGL1SzVIBngEoF33URJMLSi3J6RkrT46Obv3hx9FQuhZYFT54dn7x4cfTo' +
'1EQSMrqkH5mBJNQ8mZCXIF6LQgSkz75AqCwod4GaSL1kWqDapC+G2vgdv/0N+/Txy5u/fvH46HaxmeQptFraKuuUZVtlvmSy39/v' +
'W4fvwsXbbB5vKXu7zEG3a2ahV/AFjGWsD4qCz0PuATY0nlM60gJmMcMTffM3pK+LjWfqgTr2prJSCkxC5E9AF7kswbQaL+ax6Kq7' +
'o7A8tWvsWgXl7Wq7t1LcNRhVyho6GVTbukHlWc5EQUmaDDDakbLqYkokhxh27emmVaJSHaocYiWXXhhy2QPtnRX56JvFPL2dZMsm' +
'GQdLIBnooPIHhpEP0All91KxLrW8yGih9V0pCs6OnnyqbijWZFm6tUkqSdKbP10GS/DYRYM3SCQMvBlllEALUYVgTj3B5fj29sWJ' +
'E1KZfRmKeV65bZpVJdZzQ5BcgW31X+GZPlW6t+KxjlA2bFtquyemU4pXQhJ3CEu6a2PGUwMx3JGI0qZ7jDLGJsXhI/xkUtcUeLja' +
'1nBRfmSo6pOykp7ef/f3fyjeYxJM06ryN98WL71V/ojkD13gu7/99jnCeBalkvhCpN0Gb3DwDEljgDOsw0LKgNa6s2IeHwFiRUe0' +
'JIz5p0gRo53ngYOFCEJs+HO2x1IHtpFM5sL2MEULpI/AlCvIRhblf4Hl8zgpFf+FLi7B9+kzdo1qr/kxmTh7t8vKrMIo3gDzspMu' +
'aSd8F+2qCyyZJmBT5V4LuHvoqyJpl/xg8LugLzzmSb5KIYW7/GTZebEl3qBJ3XhvM1TeTpE4gitd5ElTBECorSG9WI8g4abmBjIM' +
'shAcVLyphI1DE5B4ZsoSKRwkINDAUhjMPPz/ttWTLVVXT30aJt7VX4XrJ38B2a4tYH3QqjR+NLsn9/niKonhJEIOXFUCJgM+JkGx' +
'pvT0qtQUPAJ32neekyLvC7V4Evnq9P6QjyfAkAf1JTc+B3cFuGi6aLwoz877zB2X95UKTjU+c5UorQm5vQXe6xJwU85lge0nd5VY' +
'tjEHO+wWDz4qrNaqUFGdFVfhrGeoCB24mKfFE5A9IyQdXwC0etma2icTwhc+JBtS2H46j0wWRJ0IJHF33+lD0vF+39kHOjYc7I8m' +
'zmg4GugMsZdKgien4UuFbdk4ZmkA0glDG7IUnb08ffGL1kGT4oOyUiIDbjOJW9ukw4hIY1ESHLj6SEPjgL+fPwbVhM1ANTzssXt1' +
'vcSBZGw0MK/WJOB41krX5cVZB7TObE1qDj2n6mEYzMWU9ZzhqKGbnjPU35ZOWb+hiCs3aYn3gCRyH/JUTg6k6ky5p1ta0CyAzory' +
'12Hqbi+/bE/bjZnpZaGZOA+i5zxfIMxIfknZlfCy1f0tbAZp0FxZAtqVN3GlFxwSFcowWeixFKVqLz4M0etuUsRMcQ+S5sosftuH' +
'pdU6C+C27hoKa5ofUDk2j5s8easj6ZXt9fMg15B7Nlvyy89omjEerACHIES+wnM6NzCC0N86v3SWgmerVCL4dWWCuIeyTfRxKgBQ' +
'9kqMCrG6ZlfsA5azKcuBT0M4veo+AZ/PToLpXbnnCUhwmvPzH8Ky2syDV/3JWK04yDrN60+7bGiPbbdnO/uTYpsBOvtrocrR0GhV' +
'wNHlM5m0r+8Md9uXExiVzfaHNutXl7forhgkTN5RGJyDEGOhxHCon3/IMyH9uCzMeDsTeeBZTd9njnsek2B60Oux/iC5ZBmPsr1M' +
'pMG8VBfXXW2nTlJVg4FzVWEO0MJAzs9x4vdAew258u6xA5u5+83TjlaB8rD2YVj9HYflbZIsTHdtJWg0jG042LAl3NHIVv/vTID8' +
'lAY7hsH2nNGOwyVBqGEMI5ofTTDp6Xioik6AT1ok7H4JVFdJR8WROdh5mmH1D2oDr+85aFek9U+yvvv7P+jJNlE5YJxdksfus6oc' +
'Rx/sXQBxs9m+q4crk+h2ujXC8PHK73QrckaTKPEOoQ1xvkC2a2O92/V6OT/HKCZyl2x2b0gM66t2iSYnPfSN62qVk7KOayoIO2QC' +
'NhrX9QcCmNycn3eUHwNibsHAjRr422aFAat/MLRbRqatAaQWnO33JyPZBTWLvWjNxQZ/mzJJ3YmoNpDUwgG2japupauV757YQPR3' +
'JLKsfcs3nKPJWMy5VzlKEyACbp0EVE8MqqKFdp5StgG4Dktr1+vbYFtsmdSWs9yfbB1AgU1e6WzcMzozTqJG3ZjxFMPZC6x3f8Uz' +
'cPVcQJTrCq35AgSAPOVh8CuOqV2A45dpUEjQfosreDzuGguAq9yz2WRiFzltJeTaJoq1bQOb7iGEB+0YoGGvvuhucRRpWhy0eDfd' +
'tE23ROMW0VayKjL1vYr/Lr2ve+/6hKjFjW2F9LbfG73FrtpxW6OfjGQIClNkEAnTwZuhO3T5teEKzSrRRQ3u0B3t6jyFBsFJG6ZC' +
'+kajq3TZ5Rka7BQPpphTpwvK8/KcuG5NWYsWCklj37zdKdxpjX/7mzYbB3aKT2tLN9xIZbfwKW1MVQufUiSyw9USVUUrJvcxXpOG' +
'VS7lzd/gchsN0FdtaoNKUDMmeUK3lMp69TVlqpGr+3fhNAdLnnAWnK8Ijq6aAGo0vDxwEfaDovH5jAeXiNj18SePGikVkYklKCOK' +
'oaEnyBJzK49c+BOEjdEQ/oK768DdQc5wW65ELNV3R7Y7PKAl1Stavh/dHaSO5fISR4pjxOEhn7hZ9CBNNbpuS7kV/RtU3HaD/HxY' +
'G4feXzz1YBTsHhuCneeyyEwOqoMOTN0em3RpPmWhq3Kq8g7MKhVKbdCljh23+hE68pvoIqbWEoAjYGD+LQHzr/Iex+nHeWeJvivo' +
'uaI8NgYO+m45E+NZ2ZdFclDdCrhgUnQkGcsu9pFInafNBjarCVXK98f0kmnmkWGry9xhvhHDtfeQAUZQjpY6VEvmmOoWvA9TfnES' +
'ieVVoewiZqSALH96+uzLTx+fSRdDUjNM3+RBlE+tn/RHfXcwsOzzML6YWj+Z8JEHXkpoOpj27XTaP7i2Ib9CXlTp9blRRTk2URVn' +
'fwKVRph2+Bw9GVW9fX828Q90PS7EuNLV5Npm51G8FLpOz3dnfa7rjA/mPS50XxMXag2xrywJfJG2Vez1xIj3ap1dxOG8+C7uDgcT' +
'XUVe+qqK04PO3B52NuPFZ7m8Pxz1dLXZcOgb03GAQxxDruQwMD9sPPDdTeOTPYnMW/nAUBr9ufPhyBgm7tpimDD/bt8WYZCLKajM' +
'aXpei1DkcWQ2Y34tDMBYDac3UmufiTQRUfG9vcnAH47bKspaMEfpKi++1x32h8ammc9dMR4U3UFvg1510OcBNzoe+O585LZMdN85' +
'sNPpsNYEXE3FIESfj7zWFvCb3foo4lAsjTYG7sA3PmQ26BUL5wzxS4bVNnyxNOde9Pb7Q3My3OHQmAxsY2y2cUsnO17GkUz/hJ7E' +
'hZo9j9MrpASdpS01xX5eqAnR1UPWfbV0EABHSt+izDqvAwTyJKrxaomOqhh8LB9JTaXpdAI09JGADO+anqJ+HX9oyMcq54uAgmyq' +
'DSSsYZCGYzQEWE+LDmSfFHcNz2Gc6svn3KP85Rc8fD2tKbbHtg50BSte6bXMZke2PcEj/GOexr8S9Gdeb66vHQnXPMU9K7P8yZ/H' +
'5LJXevbYi6MpJh4E5mYqIXVuKc9tAJSKzsljOIy91x/pMc1WafQS/6L9wW7fXgeZgz9U/SCDfA7wiqbLxtl6hlni1VoVM6jcMixV' +
'3Q8yuN62lCcTivP09NnZy5MXXz47enpS2i70Z1c1CrVxYQkxOwMViH4mPygCBCi/MhlQ6DnPAfNxyjbgxgx1V3jMYB878JfN8Jw1' +
'fAg8Z1QQ/tSbAs9hQ3kyqFMFssUrx/gp6xTFh0NZJiU7y9i12SKBLbpIUHv/Mf7AP3SfIV/K2elhCsblS/3XC+4HqwxkHddmFEGh' +
'ihaR0wUgCEakgLlMOJfqjONc8VnW8S+77CFzhl0mHDgkAHBwCaYOcL9lU7bXR0WRA+emYumVTdrsCv+4oo/r7YNxyc/hGDguoI3n' +
'UM/PqR0cCzwFnvoK/lgkSCYWCfzAOcDf+BfVUU7PS2exSsHn3Om7bFpCCVaF9oDGqY8UEoMBw7nUvWnBl6rzRCNjd5kzMQwbAu2s' +
'5O7Hw9cmeUWvEbBVf5RSCoqaXdggwXMo04niC5Uu/iuIpjgC0QXeYxMdLGSy47npN9KDS4hBG2yv6BecOQAYqntYGksUXxzKfJt6' +
'xpHnF/lLgIOAgYJGuYf/J/9o0SX39nvD3rxBO9Oz2Wc2+7jQykDLITjrg1cKMPVV5+seeV+jt7qNzijbSunG8VB1pJsL/iNDWc0w' +
'ENoB9GyPlnPoGjOKqeMawsaAJsnHvS8UHLS0brPHj27+5TOMhmgQLr2b/7wCwI4lqMBYEkQ56cLmK1D5+RIsPRdLSJIeBph22Fuo' +
'LMm+8OKU3/wj5e/9PdS6+ceb/y4yxbIHGAaOwLcoqBJdzUTe8fJLmVEVpqNZ+asSKTUmPTPD1O6xvm0ExOkETEpk0g2oB8p6OJW7' +
'hsYFEsfZ66tC3ydl6sru2Bv2evbePm7aouLPUYLV4qwp5u+gAtmvqUAmTSqQ3e0dRZ73zpapJR1dqxIP9VxVpcYQtDum9KqjOjZL' +
'lOVAtzRBJFCZx/dVoqBgOtVnD8iVzHCcMXBBUvDTuQf2DfTXgZ/dip2aaPjErHIlq1xRlattVRDHzAHIRnBJvXOnwim9z3rOpMCS' +
'rPs3THFgOHzqHdT+jREeknwMZYTHoMmRYtQrXCAGOnCibm12lKEtnTLXGelZo+DIQiYHbTjgHPlxiofXFxFidkDCrl/Ybbqpsi8t' +
'HAJAeilA9Jq1G5Ucv2D2fOyr3MVnIq9UcJY86SxBjQNcc4Htaey0wIetJsGrXourrKOTQXe7EmFfduMseAaQtOD+AK51uSgSRyN0' +
'pnqqeXV8eF3vtEkzY0Q61nY4dLCs7PDimdzhSxUBVNrhxh5fbtnjw3KlK1lp8y43K+lVVDtXbljwC4ymbGnDNxVDuza20zZtUlPL' +
'5YMO3VD5KUugp1oJ3XXRGgHfcZvNUNnH8WNnzpUZmSV3KIxKV+yW0JB8WEXYFQVFJ5ETLypDBMWCNvMdOs/4LwmklA4QsnyIYscU' +
'joe+nAqbdgVUPCwV8hYtHiPZJi9nI6ADDpFm8wxyWn0Gm42kR+A2LgIpjSWaSCV60bNESGdQLPeyLiEaVEWrntFdsMRhp0ScLzIn' +
'ubRpZ9Kvq0rdNbDVfi759lI94BX9XOH3wf/wMZywxLk8pObo15VRAj8Bz0FHt0sjVM11qQcs2HxCepVRpqtIpqnSHTxk7gTR/BLH' +
'h+RcRdR1ItKIZ+zo2aOjZ49OAZJqLVJIezil7K5oW82ymPE1x0QzwFpB5pksv/kPkRfwIkokEakXp2ng83aijGlqwFvYxwSuYN5M' +
'KVrZr0DTy6/ARNtKKqKZQfFn7Jqh43GYCMjsnazCLCYjaoyIwRL0F2ypAsKjM7C2ppgBh8t3hCuuPwFmA1Nqw2fC94iUdaBCBvBe' +
'sM9YGMBlhCbZhKcYFocgwmtjMoBhpcYizhJIP49IxxzUxxrn2AAcxqlYm8HssHi4rQspwziOV15IhtYLQ/qaxReIc1l6+DoK1gJC' +
'CT9AmRj2lDNq5RzkDqnfFslCbiga089oCAVtVq8w3QWyHAOUbfdYJwH/u54zIMl13zVPiTQVGrV71fOK8DZqU3/ArHQVoU4f2Fjr' +
'sL5lmhmg0Wg7B9QkMBHD0x+b3BEGuF5O2d76EohM322v6A6LYFeGPFN/2OTyOTZ4JreINiVmvN+z3V5P2iO7FjmOOuMmJ1ZnYlA8' +
'hOJdOHyV8ra1rbid6GclG5psgzj88zCe8fAIfOTYA+bA1ziuIkzoBoui8V02rrZZdgY12yw5YR7UjXODcks1A50IwyDJRIduCEnB' +
'R4BzZ7NBT4nihpmr7LXS6K5R8A7ktkEndaPACvkKyDb0GU/TAJJvKOuQPtbFFS7L0CVejNyWqitvAfca2LXm3INtTUEskhza+sgU' +
'+4uWFxQ3AwiO7tvGqdEy/J7jukacPv7Cbdxzer3ecNRFEFpbY42jjwuBpdwqZmqb/X4Wh/5bSojN2wQsHcqdqbRLRtXhvJ1rZecH' +
'uZp11YIVHoQgEqmN1+t2619UuBgXzCz4J0ouAiiA0dpYtzYEsz1YxTc6LeLLh+oBUKVBzT9NzIdDMHiw/arkSFShaWVlpOt2Z9ea' +
'Y8Zf/VplI5bB3PU5G0yKOZt0u4cljl37Kyo1K0ASsAeETCDB6mNgqjux0n0Cpe8746r5OAbWGqqVDS455hCKHUIfQDwszc+rp5R9' +
'ongOu8oQH6Hnh6znEHeVJ1UBEnXCOS1wjBz5FSLv0zf3h118Dhx6mSP1sShllipfh8kqBPBZWIK71P8e9q9XNHbWJI354BqALCPW' +
'uQs8BLwlscu/qr81JQ6YyTHsCegCaTLFZuBX4JBjdDpqh6MYNogc9F8c4l1A1zgYyiE9oH/u4jNQmQ16xphiEjCpnvyOK/nkyijX' +
'5ERZJiebB91AZvpus6fQlobaPS3Bf8OcxDYPjF39kw66O/SG2yxFqoAdV37TX5NtI6l5MyL10LxUEfTg9roGjyVTD4AQVy27h2Up' +
'V658hdl1VTF5zJMcz3mSO8AjQQI4OOsPpX7UFO1zOOq6vjqOSU4bKMmLHZTktIXg2VXxTO9M91C9kj/1NJQZIFMeUwO8y1xn2K37' +
'vCY5wQpsWbCEYvly1DjkcocYQUy15VH+W+WRIeWQAEkgo0uoJDmnGU5pZpJOTUeMGc1QWUJVG3yVK9rnDAaegXpD+k3lqJPuOfug' +
'vHVAXDW9Jps8tczNjZHsIEJA1fs0PoLGLdow2cTMmQXA7IwRGmZ02MhPSFCpprM+2bIwxEaqXoaAfgXc5V7POQCurcZcNp8aBVQD' +
'2AEKs0YuyhwXZV6+z/qj6qLMYVFUXXNVmrYm2W1gFuc4i7rBOnmZO0aIlnnb40LMHUS8AakOTJZwe91j1tuxeG/P4JV9Kh0KxdJf' +
'Nhw3Yk7B4zkhThnIP8DVIu2b404cDLu1e8Jk0jacKgxWQ0uoEa3WRKgHtjvo2cDooHcmVqEN3GTx0+7YylnvUCNRmWtZ2GCR0rjI' +
'OF3f2mz4fP9+5qVBkj+89T5ni1TMH7x3/z2GWCcP3kviLIAq03lwKfzDWZzn8XLq8dDrjBMQi0W07mR8LvZ4KvheEGUi36NSdi+5' +
'7HYPIZxqOur97DBXJtCpJgufd/ZGvZ91D3+1F0S+uJweHBwcHM649/oczVJT8tDs2f2hPXDRk/OQ5F/p5HY4A6V/OkVxIg4Dn9V9' +
'Ooejriy2l5Ld/uDgILk8XPLLPQy2mw6G64tDgJqZg1sCYYQcwnba0w9JjAyyw4T7gDkwBQ9kaAXOwnTfiE+6ynKx3FsFdrH3qS2y' +
'OuJcRnEkDi8WQS72sgQcY6L4IuXJew+/+81fsn9Wyrf5/n3+8Nb792exfwX/LvJl+PDW/wugI/2jcqkIAA=='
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
