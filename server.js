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
'ggmcmBY0A1/E7ASy7mWEZWwuPXRF4ubuyaM7N8TTkzzM4k0xfXQqfpx0ld+/f5ZCIss0U/4uuAo+4BdFjYKrOMqX8epzrhHl9cuP' +
'ShKHdJ1TxD9dzbZFHLEM00n6OVDexTtlQbMgU37/HkKhgkpfZo1mbUweS8lqyw09UAPtC2azX6V4ZPX67U/Pfx0+ffnx16d//Pic' +
'4CfIte4H7PcmyHIa/QRvzi8m4px3BumUI98k1C9riLw1dBpNIjj7xZMs6TskNoWenRVqpE3m077nOf0n6uzcvPBt1/yqWkPHM83h' +
'8VybTqfWkMzOrQvfsodfVdsbmq74YJPZuc0/uKZjs9d9Mjt32Nu+czzXxvOpbbpDAd92v6p9y3VNCYjVCsSuA7FsAcMa2V9VazR0' +
'q7KWXBYLzffQ1ng2wnQdBoU6026bXxgCH++h9PhYbRbdrpmjtDWyNHLw43Bw+KPtjDTttspmqAZkxkkD7iS82a5mNBNUQLMszZ6l' +
'WUZDzmBnRFDRNqE55h6W3zyDy8a+WdHTsyBcUqkYvAPNxj+/qDoRs07Ec/UqjSPF9H2BAq1YZum1sqbXynPoiyo+6EcnR/pMKykz' +
'hPB7pxXmAMZ5eDHRQl2fYMvr7QrYvHKWZcFNCacXylAi35xEp9U3JGhR+zy68IPzSA+lnn+W0QesiCEgkBCAL2ZVlUuVl59t53Oa' +
'wYrCR9amb1YlV6r2hWktR9t1ROfxmkZHj32YpnSuPMOE7u9xV4rXC5613f6pqg8cgOVve2yRmb8OruJFUKSZsc1pdrag62LCwJ8E' +
'6yhL4+gkNgq4LjXTjo/VwH9skuB1UPgQaONDAY2oXFFTRQ1FPTd7o4v/aOA/2kmsYZXjY/h7bl0gHKTCn5M0KFT+WtM0ElQdzRgW' +
'q7m0CPUhJxyBXPILPxE8ZjH155O5YDJL8Mi/jqE/M+1LiJGmjVfjpZ+czy8gkdgso8HlhH94LT5YjQ+/Fx/sxocX4oNzcQtC99Sn' +
'Gi+g6/AmnCaH6PToYwqB0NYLBYjgSOOYVsJq1DDAL4yr0nWYRvSX9y/VQJORndFNEoRUPfmPPwKCg978rPfzxRf79mRBjiSoM7Eq' +
'1FnJTYInztjUbgNjk6VFiveNvixo8Qo/j6VNgsNo50q35DrD3NGifFDN08w3Sei315uE09lkputaYGwg+Xu90Pnsggy121syk3sX' +
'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' +
'Tq81x4XdLgXpVqWj8GY4HG5z2XLJZfxG3/TuHDcyds+elb6YTIsrF1JbKhKmheP6PL2snzUAA87HAlpr1NqxRQNLKW1ULLdJkvaj' +
'/EmURIVoJnhK4UbvlJn24lKSpt/8Ld63cNE2E7yzO2hPVipAGg4Gj6ucMCKE70y51Fw5hAsxGSUKWlwWSjyijX4i8jxKkwO491Av' +
'dgu1XkDvnHc5/V2ngJOvLIujVdXwBHZrjXwFpuoxL4SfpBcoOkgBY20DtQv4HlVYGFt9UioiJSNIyaLCO5V6mNf00LO7oXgSR0NY' +
'282lutFz0SqDUJNDuhJsA5VcLI+9BtzGOA37jaPDk9MGOLm7ZioKgQK7WWR5/3VDruTK6dUUUAp8Oo0jAhetgrmq8cbT0fWmIgaS' +
'jRCsPuh6RYzYDWmW4CVgh8UXSsYaFBP9sloThLe+PU1KEpojL7M3Lfb9bW2OFeF2iKJ06KdnbpAmVrIxlQ1MULlkbJtraUPhT+DR' +
'dmxsNxvYoNY7mNUkunEMLs+w90rzDq22kN0uvXDteVZzFVshNOHmFVRf++gjG/NkdBN1JqE3i609RFuc3b9zC84i+K2d87hpvYKM' +
'WO12W/Iumr6VeZYWm/uq2UBnxiiOiisaTIUVox2j7wUEVrRYqYNvqjwQxFgizkFHWOIYYakSXMnlgh69+IQFECx3BKePYgq1+izN' +
'MfgDhikS0jbXVNqyVT7iUQKMJqo70N0+juCGIN5pPheHLRzPkhbbfX66fwImokKoIDmesRWRaQhMlcNZQrqTw+ODTw4g0hXwUXA3' +
'T0UGTBmEvKbQFVka8nOwd0E7w3gGL1BJiGE7RTwDCx1oj1MVW8qChWALIuMqnJJg2Ixm9zLxpYgKaD+Vcw0BolawoRYTE5ZHMSZg' +
'T322i2Y/9ZXrb25hQCdsNsEgWjQtUAvRpxBvg6KFAFlTi5+yJoyIUQx7Sp8exBGsRDBGEGuiInS0mNBxPxIzO81CBDEP09UiSwO0' +
'PsLnWmjYO5IDF0kgMsrlKNiPX+w+/fGL/WP2JeYKwbhdfTYBfYjHch5lFHsLdBPQBobpOt4/efHs0J7LaDQDWI3cfQINh9DDoQjG' +
'mJd6CvkhEmSem7lIwkeCB2kCPZ/ykRhHIdjrDrG6NhkOhQiBW4S1xPlH7vfRYz+bJbtBEZ2DMIfxjnfgKU79UZZOIkypQ6yChc38' +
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
'/wHxDEQyFXYFAA=='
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
