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
'5J//+WOc5MZf7tGTIs5Pn/8KWfmWcNdiuO2ojVJPLG98S02Y1i/BdPeehNOsbOHazqYyaW28dfEwmW69xfrOV3cvDdsa3WKiK2zT' +
'0/ZSPoey7hkfNprSHC+5MdrVDZfJbydtMNBwiaALKB6gQ/wxNiBTa5ojLhKcJ/2KT/XRpVxXpZyeA7haHSDF4qF+dg7nClY/tiAh' +
'9ti1JwdwuXJHeKR8JvvcHS5zGBJlk9tbKOVMpBxwogHHHo1+V2aJoyERV6nJ7J6M6IczOVz682egZATXLtoneaiMOCFyaNI6PZzm' +
'N1PbNuj0eDZ+jH5ebaNDQvLokJt5nCXrcmef4vPp1S7ZHOY3CHCV4bmAp3+I8hjWdH6zT1arXXyj1dRW19SQ20dZuZ/i8+n25n/8' +
'P//3DcFNaNJgkA8s5cLBY026e32J89slOZML2URHwhGaeB51xYKt89/TOe/5lseTNrYwTvChjICzj9PGJ7XXnUAXLyTDc8Ydhlrb' +
'UC8eLh/P4T/jj69/evXd3782/vjmrfH9mx/e/vTjm7fG7TFapqcYaOp9tBvxojCtXwPbe0qOqfHz578Cp4lRycBdirTI6R3Q3chY' +
'RnsoimDrlSC0TPfQysd0d7+PjVsId17F+MqM87/cx2i4y9P9AmLO9wjoPCIG7CTMV58aJ3AGj6GN+zKy6DlCgyIVwO0M0lYlzq1i' +
'dIOIjTzOjP+wTjPeDej1f4B2YmMTwSj2kPI+4RHa0HkCXuQpMY67aAnWxDxPCRCU6JQcIgJhG/HylKUWtPH5/zosUw7kkPHZAR91' +
'GeNtly7hjkKJErLEpsbtIspjw2EjFP2AOuDsv/7xv8CKfPvdHDadkAF/Pc9scpmZIcnOM+qR7DJzbHKKz7Ob7P4Q3zwSA6VDAG6G' +
'ctTGgg4UZD4vmB/jeHXzCOIXlx2VRhmVG11m0fIDtCokO7ChY8MMy0LWgxkNi3bTUy7ajU5Fq1IHaMALru8zbFLIg9AmhaBL/L7j' +
'ykUREFk0inJi0VdfmgCqTgCXIIuClFWjKmagGNVXhsHFZbXVEFtlvOxDkh+hVZSgy+FjQYYFqS+PCppE6bpoklUdZa74/C49bbGn' +
'KHiXPcWpYp5u/mEHoFiuNMvnvxjV4n6x4JNlVKJ5bSMEcuNH0IeLxgvpXp02yj8gFhiyJkHrXCYvS7rSpKnd/urx7ivFleZ7OIpx' +
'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' +
'5vVqC/7p+ub1Lfy6hZFmYNLZSbTiYRBweB5keTSxI9t50Dee6RMmo/MFUu98WOkgrpdWkx2YcRpGq9NZO+s8mVid5jCJbDXJzFUP' +
'fIAku520M+ZR6PTAJUgydTplq61s1c1ut7JbfeZAbcIn7ggW4OZgjKycwOPYKBlrku12Fm4VC6sSh5GVj81+czEFNlYW9sKs3HLA' +
'16k9ipcfi1btfKe0MF7blT2QNcVy8D6f8Nvk9GRjhY0PMH/oA0QdDX64moirrG398HYinlfbWJPhamv74WrLD1ddP7zd8kM2gvxi' +
'MfGpsvX+/Q40+Nbei3ZHdzNHUS7XU9sIy60d5ROvIRLOD1fbfrjlF4senOls4VPKTbd4061y023lJmiP8LH4pLxrDzT9C+pyFZcH' +
'oimqblTud/ZpXvj798JxjMci+MI1+g1uMN7n/JlZnEd0+L+NU+Z4zrObVqfyNlivRoj+DuzWLnrK3HWly8Juommrg99TizJRTkKg' +
'CR7yWBNrMIZQEwx3B3vmZb4MIZZ0lkexL5fcysvCuAiy4pPe544xVwKC+LEQZE3O8jBDHoA4LUp9sScsUh5A7UOIlwiWIUJuhlhJ' +
'hB/yIUi+Qd6W/nx698N8rO5ZpwnsR2hank8fBdh8+gJqKvDBYBMVBRQaRrOo8DtqfXioxDOanDyRAjrilWOXsCU6za49uKR592Cl' +
'mV8eL5P3782R1zFa9HtaBoz/bb9YwI9b+FEdAvz1j5Ra3bMesDbduzjb++rg/Pz09RjV30hHZePaP1uQDOgdtI/pBgCK/Z37gWBM' +
'Xs5JG/NCXGGMh2LjOTSM1pBELgUT8ev9+2/e7CprBDpbKu1ItE+DNGvedhOlFW3ThWg2R38Olmk5VOkxz/Jsnv4KlohrOJCu5Db7' +
'rtc9TL0xQwjbMMy+Zzj3xxEv7E2W6jRalQdsnYbf9XV647W6tl6vW6Fra97vdZF+cKHeZLG2O7UCKws2x77jUfJ330OaEB3jYMtl' +
'QkUbpw+v7toKL/qj853SN2yFpx2nLO/6Eq8t83gvrXE0J2mcXi7R0cQTsq4zxFaFfStlVlFqTd0LbMBbddsBvGbVneAAA33WN2/x' +
'6HZrrS/UtN1OxQcKXX47hl5GH/H17dhizkvbpc5L22Ue4XXLKLopbbOv+4fxX6qfT7iaXrFo+CJOjH7lE2tXWDGglne/DZYYqTef' +
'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' +
'R2fnu7XTRrOMVe+HJNPNjmyeVriS8Xb7aNX72A1/tHX4u9OOVR9vVbAFZqPfUErnKILSETOwHO+wnrMgUlaSBu1AD+DKYC+7sWe1' +
'MP7jzDoH3S4IzAGXl2f+zFhtkyLeJDeqKIV84vVGDTUor9UXlsw+7l4szKa+dXhomdOZ1lgn/Lqdn7UcpGVO5I/V0cu/j2qfq4OY' +
'fx7WPrNjufy0F6cgPzBECksxe/DQ/tp399ey7u6w1d/fY8t8aJe/oILYtaYzbVdYAQXMGC9mHjQg954BOX/BgOyHDIit5lKlu48A' +
'G/W7JBWXMYgXkxm3uZDVGTOhzZD0tGThBwa7EFMjQkH66FkTS6jOEKfmNNKXX79G+nLqzyode8xLMtHfnFI9/vqV6vHUn339qpqP' +
'UZP22I+1w8OFL7WiLwnV4e1c1yfzqXd4qIa67+jznleJrDiGntU2ip4la2WA562N4PDwM1D/qjmr5SWhutVasnwN6vPPX7+6vv9Z' +
'4z1s9K61b33et0aXHu80XXthN184zRfuDhCvWaTP++ma9dszMe111PZ59/d3lCNOemE3XzjNF+4OEK9ZpI8vmh29YCJxe2fbu3qh' +
'6xOm3SiD5Vmm2b04mh3Nep6pHXnl1bruW2Y3gU3lf1kk6aK2n+K5ak2DXZoBBdUDPWBKCw5qYbx+9xvBESA/cL3Z2Z0TcxpMtEAH' +
'+ZjpJoKpb3v9iRb08F0J7Pnv30vAyqdxJT3aXl8jZZuND7eo1hlO2WaVwS3Pfev4eDmpNOLDie3120vWHnvu+d/WX3jNF/3mi+G5' +
'1JA5sT2vbKhCV73Rc385iRsWCG38WGljw7B9j5XCersqzRPECX7H6S9dPkvKAT1oaiPYfUWzHPIKTQMh+Tss2tlZqEfnf+tz7mFh' +
'4LISoNRQ03T+DuuqkVbxFoz1mBETbvHTqLlqm/3p1Vo/NjUJM9L9UbMLpqb1al0wNRjxfvxoRLrkb443hIv9Ena0a0HVVqGJnhIV' +
'kikFQ0ZITA0VQ8jxfTY+nP7y9PW7Z3/D1pV/dmaBvGaNzgn/1S9/OeIX++i6TNjHX/aw/GWLX7zqwCSeJ365UMMmDgSSKH8xwJZp' +
'kqGJLz2TOLb4ZUMVl9geb9eCaHfmED/3B8R1GByHWB6xMRRev3xj8TcM2LBP+kME5jrEHohfOFj2y8NyoyFTJrjEHRHHYtBsYrnE' +
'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' +
'n4MADPadqtmQ9+ynmqlYBB+qeXrdQJ4WOF9uwAe5IxFVTejIx7+RmzXDPv3h5VMIrIM0dSXrnsDLU1LAaYRw9ULvW5G2hoTXDA5E' +
'UlY7hgHiHtncvK823ePNx7+9b9gFf7urV8ubCvNEgp2Vg++tCQU+DFwLOBL+6gaRZHno9OmWtWy1YncTUYdsKwzmrlozcgor4UtW' +
'vCvbZkuatr6uN2zlQaLx+sebqqjLZgJjsK7qRtRRrSqBNrGr1h//uquLRuWkgaLLpq1/aqBzpx//2r5vWkhVUzSAKSmz26ChuO7A' +
'ttfi42378W9l3XS+76umLnm8zZq8fv4nHE/5OYbFp221Kau2/glm47Sr+KhWkydkW5WtTKTD2qpmHtlU7yuPAHH1yMe/Xt8AqCFE' +
'uHlk9/Gv8xuIIsI4FN/3QTiBHCwMvXlEdFC16WBxbXF+IFJ0BcL4Vk7N+3qzrDjMKYx/Rdhu3XSLCpJobuo1trBY1WumRphsmxYT' +
'/kxwYX1VddV6W22WjVqRYgA6+KfXXx602SwWXdFW1QYW3WcY+vQTr1ZO8mnBiiUGTdEJqUj38d9Igenj+VKBqf92za7BdamFClCw' +
'aXCHLnH9FMuqZjLtNiOrumM+eVldw2KrNztW7Fj3BOstqw5aj515VUFNK3C9AWeqjoHkvmStJxIpb3GtY3k1HhgopXTYp5O/fHZy' +
'01Wk27V1sTu5+Kxe2MTp8vLSJE0//yzu+//8z/PyVVFtqt+zerPT5whijrX19VdwbL67v5TVleL68vJEfv1k8ltx9wmcIfa7X6Pw' +
'aL0ubg1r4A8clXxfbW5+t2qa1qpH3x1WpZ71avt2s2ub38Ee26m6auOeXZPxRNRTL07/wRgWGMh/sLuqhxCI+lT9B1vavDx7/Jli' +
'B5bV3cvr+elyAgfV8vLVrq0316fLn38+eRTgfycTv60A3qQ6PXl04p1wKadenC79VbW53i0vLy+jCVleLt8EV+fin1D9Q/k/F4LT' +
'21xuWdtV3252p0tPsIES0mfzxRdh+p9BBtx88UXOf8C/VxeffdANRkFx6bHJX7jN+FL14ELWxIXJk/MCGnPiwY9Q/qD8Bzs/AenS' +
'qHdd350uQ29JvQWOBXLxqvJw4s3VBTWbDR87PTlHdhxn4ZTBZ0/nb4KrKfycnC0m+E2rSIhFQigSjhShWIRCESqKgOLEaPOqvl7u' +
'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' +
'6KNiTiiTB8xtSKF1n1LCLiOVh/SftHEUneYgwyBUPhIuRPlkav7LR8qzVj511ZLhfcy2GMjndqBflwvXe6cdR0a1iPle8Jw2VE3d' +
'kbibnCoxqgmBuC20S30lTLUGcC5TpCZG9hGe8jUHoQ3R6JDo3AKtEichY9Lbu8cM8waapE+JQayGvN3JiBxMlx0O7y8K3Rf7fXas' +
'0KWX3Kj6LoQVkyC2C9Mle75IrD9XbDhSk9jkjfA2kFbhBvCsi1ugn8//DldBUWa7LOf7Kd4hAu5avN63RXngVMSYWFsQEyAY/vqx' +
'Uwazi5HgqKRQSxzplQu6pICGEBC/QAiQjjd4tycdnG8HdRvH2DfZeDaej9eWHxA+Lhuby6Qp/G20FU7voOGe+xJQu4KDFJ2HvWZw' +
'dfxUZuvzqaDnm8L7odjxTVFacKxnOFFy55yPNVk5H+EEn49zrDwqXfhqynw2ZVFHunDWsLVpyenGCxjJumwhpSNbWpl6kNjhbR8+' +
'0ZrciDbCuwfsQBAkDkXJ7/lBIWhrFk4dQZuC3R29n4M4zh9/c2wRso9rOX3SOEUG4wsmvqsmfwS8WBTW8tZACrd4ctUshyFXYg6X' +
'0oP3GjwMSdyM5aQ91KCx7sNosXpdrVLCHLNlenL9oJw10j0/HGmmXquZomjziRkuKGmNcS80p2SNc5I4l9pW5axJuHiiGNZ6qtFg' +
'eQUGNx84MesdmkvbEgiwwpjjNYEaS/yidvdA5RM2bqVY71Kt5Vqtn6beuneJevjyznZpbdZPco3WFy9SbcmW9oZZ4z8vy6sT38s7' +
'CdMB8v1+zdN37aJaNV+d+AmUDX/2HiC7YlHeQtd4IdGvsizKCn+q1uivTVbx9V5sbsm7gIJ8oEWR43PgDsuzsLT7uzMvN9fvsnwz' +
'9bb5FM/11OPlTp9RFBJVC3/5Cw1vrvqyTzLU1ppk+GPOj8f90zWI5bLVhopXWwcapAgFUg9E+NeSVHsAlwwwadpgcwsyoXg87otN' +
'VgLJPois0JCTUOhwBAQ+DzOdQ0U9+6VIxRqekF7dy1D8tRJkQMATjBjRljbiiOQXWGTB92/5PWw6+ix48LUc46eGBqJpHUkNrTBp' +
'JzqZEM/shcq+afSjr7A3DZ2cFcIFMgyO/ebmjZpy1fQ85XCHTN547x1aM3czs5nVjByOo6X3DcX9gvT21tQp84fu55wfofi1valU' +
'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' +
'660RvGGAl/nWwBk6Qr9VAjziSCthL5k5yRxAjmAvFecOWeFgv1MBpZHgX0il1Nlh+AhyuOLfr79m21ZJv2C3vRM8wIc7UEXD8Elo' +
'K8R0fLgSICcMeiLXuFsPVt0GPZGxd6rb17vtndcPUnG+81p3Km010G1nRXXxeg3GzzLXult/DR3D68abx+ZqTJwsj5d75c1Wk9mK' +
'PhOTxoo+NFkjV3h689Vknj+aABBerSZX5Tfhd9Y422E67VO+d8f1SdvJ4CDSL5d+ueYvPLsaIpjywCjuMhBFc1KuM+k4ieskHWNz' +
'PT6p2ludrdyf7U46QKcmLqJOfw7XLl4DCvWv4LqD1zmxCkVkER5/tuLPVv35ij9f9a9W/CsslIm5rPzZ2m4ooh3mz9WPK/qhDvtM' +
'dcUHad1HN7fWNvsUuOS20z5jffaq7bhOW399Otv15yt8BsPyr+CHSySZLtpnTX9Gj5E004V71qSXjH5CaxLT2cp0tjqdr0znq9Or' +
'lamaBJvO1nan4Q6bzuXfK/ybE3p/vjK9gqFM50jq4dcMBjG9QmIPv+bw+enMOj9VgP59wRze+8IG8sTJ9OlRwA6kdjVZqRsgDrM2' +
'4HblcmZAvVT2A0NZfGtuvzWveKtTfuvKfuuqISNv5VnJT8oXANGJPA76wqWLDkC5fVE8NWj645MUhUD0QwMLYOICeLUx6EeR8Ylb' +
'/kD+6Vv02anos1MYmjXovM+Kcw0KhFvwDbnn4+4rbLKaQqszIJZ0o0k3dGECuL2ayt7OHBbCjaZxYyhfdLyr1RRuXOQ3min1pGeY' +
'OUMnKfNEmZM4F1W3L5yw6nboDIvkDx4MnCR/YN6+qProwAmrPgpkMlxMJkFJY50YcH5NVf+IPl/jLRKpbapHjaUCoeki/ZNixjyU' +
'Xb0KzsA4Qj9XAUkl+D/qXyHjLYfRZ1ANQVD1qfzbZ9PIF8MgEr7m5YuNzch2A7W4O69LgwQ0kx8zYhPUWF+fIQHIr1zrqqNHn09g' +
'02G9qoUFol4JwSd6cYchz+XeSSbFtvIy73Y6BdYis7BgsNbpyIw7mZQmoGsgH55EaxLzgPf9HGm2iYBOzgpIi8oTVr5svwhdnTWM' +
'LD0UnAQyE0alvJ5CtFafYQWqYRCpRFqJ8IIUbAneNM3A3f9Pt9g4CNnl9bdJFngy0k4C8XQg6pMsNRd9w5HbXrHwUtlorj2K35CC' +
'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' +
's3hZfPvkmz1QccLfebFIvn3yP2Da6Dr8mxMA'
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
'3CeKZyyvCgxrliOL3IFgeVXidNxKwxVG3esUJrgDnIiMCozncLM3XDAHrH+3T2YwapifSdN4QSFWiFiYkYf4p3IchP3GNXUJvhF/' +
'ihjVa5BZkmU5eUjKDMVjGRcQc7LkHI5hTMZrU1lyL1nROqDiE5erVmeRUDg/OhuTs6PJ2X6dToN1Q/AtW/J11lOc2rOAjATM6ONz' +
'L6cZDkFyTNdsjHwVI72WOV5vRpbLp8ayRJ0XUqzS0YwmQF7IDYwwc/9mtB+tCkhfI4j4PMt0sAGUhdloP1+lTOTI+Ps/PR8fj8nh' +
'hDzd/OYc/l5MTmpIprD4s4bEnlqm59WQ+JE1dVkNieWLYSjavE5XgcSm5kyBRK7nXNVDbhAQaEPrgAQGINoSkmLOkoTf7BxKGCpQ' +
'j08m50cXlw26zDKY01eDY/q2gwvgBWFcyzNnkjCWKUb7tCbYVYRxLBtJx8GBEWNs2EWYAQcHcp+zJMa6UU0dx/LMqIYJVtbtdwIC' +
'WZPJk2enRyeTixqgYp5n2UJymm9Sx5cAVeMhBUCeaeN4BgWg2SwMJEAWNfk4YgkQdsa1ABL0KZZZrkMTmb5GIfF6i7goR5YKF+zi' +
'cDIhF+OfPDsfS3iq/mjJb8i6HB6LmlSFh5qu1ZiVK3qfK34zzYAP2BP8Jlqht0kOr5Yr8Fi+GeA0LQ4P/q6R5+xoQi43v/7LZ8cT' +
'cvDNs+eTi0kNTE7j9G0Yl28lw1HLthX6DMzIiiQ8tumatHNAWsVwIABBDU84Y8NuTWAJAsErqOTxTGr5EpxVFCW6MoDx9ueXE3Iw' +
'Pj89ujg+rYGBqfG5FB0nslycp8khgTHOKCtCE7imjzOwFMqIiVYCEseBEX031wQFTSOVLqGY1ckBmWY4IEQoAkcFaPzsfHI+Jk9O' +
'xgfHY6nX6CrPFEYzXSuwp5IwjmVamibwUUZrcOzpbBYoggOMiBcIFe1vERxLQJNiarcmiysm5XFo4pCFOQ1faYQ5GD8/Oj/jauD8' +
'+OJSgSXM3xa8Z/L/J+9dlhw3tgTBvb4Catmt4MOBgDseBBmi0kKpVN7sysyQZaRuVVlaWhlIgiQUIEEBZAYpZbT1dI3ZWC9qNbWd' +
'xZ1atN1FrWpWtY0/6S8ZO8fdAceTZEhVveiUKUgCDoc/jp/3YyvpRYHeeJQxX4Uy15zXpkLKoSywWTaZSSOUWRka8BPugJxPyRUv' +
'5VOCZDQFmvP4396+v357o313c6v96frl9esf37xQ0Nq9v9rk85nQOZ5zeWqoawbqfEpo2nfnPNV0Nh9mUoV++vP5rBYLuC1o2qXM' +
'zBFBEgSzWrT2px9fP3/8hxvt1dvvYbvyTfoUg3tVnKO2wByYOSmFPMeYADpDbdSkxQMkfF1z1ObiCZAHyJ/YZt0B4nMKVpMgKWA2' +
'27TwiPIJ4f3CFr16/cfrW+371z++//H67Xt1c+4OYRr561ma052JxVM3iMkwNrSV4+NRm6eBzyFuNlAhjvqWyIgiJjO3MAl6eTK2' +
'2KDA3y7RxTHbnoAxO5/NNIp3s+Lx4ckanv/dty/e5QfnMMFexCSY6bFAZdMcJGUZm8bMaW1i9oxNM11LncRsUE88h82nxhPZHJtY' +
'teuXN9+90L67vtVew6a8e3ud7wvI8DOFdtrURF5L7MngKO0UYVtyT2bmhAUq7RxO25gbDLFM1gUYYyaHWT4d0aIwo3cvXr1Fi9DL' +
'F69zyskdriXNZL6KzVw6LWIznoc4mwevKaWefsu0h/npp3NnHpyDmj2WExq8q47/9vpP14CVb358d/2dysd88teKCGDNqF8gl9Qs' +
'kstBmVyK0LOcXDrmQNmMqY98QMNpjwL/UwGwmCleKNBx4qdpTjBddUY3z18AYv7h3c33P779Lt+TeBpgfiFJMJmr7opFPXVXqCjz' +
'0MzJyOcFjZExGFUaw2c02U0mpbPCBMkWRz5OSqzZy+vXj//H3766Blz86u2r9/nuLPzI3ytcmWNSpIjZwbcsU4Uws8iVTSzPK2Av' +
'ZqpzCegkQI+gCoRJAlN38gcmU04+2nqL5P/2/Qvgl2/efMtz1AgU5qfbKD8s1C8yzCbQPlUAsIo4LAsOyafi80SKgo8RyWMbDktZ' +
'0pyZA5X733K2rEol3/34+I9vr2+1H168++7VdwoOS3bhOicrZsC4QJkxMlNqqRh5Znq1+YEyjMx8qjKZcy+gNafGqp/NAFZTQcZh' +
'EXV99+rNi7e3QOz/dPPqO4XQY/ykRMKmoxwT6hRByzVp8ZhkXh5yP6ambSs0RTrjV0HLagQtSI2tsGLp0k+KtPHbV9++fnXz/sVz' +
'MMk/v36bHxQsg5PkJ4VOzTlT6bzJ05Vn07HMeRtNAZqkTkf6JVbll9odoWaBnkziuMQjP/73H7XnL16/uH2v8vpq/IBExyKDuEDH' +
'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' +
'dvHm+uWN9vzvvn3xrjoQ6IMF/z95b7MjOXKlC+7rKdgoSBHubmTSjMa/iPJKlKRSqy66VUKVpmsGicSA7k6PoMr/RHqEu0tVwACz' +
'ntXMC2hmcaEBeqW7utt8k3mSwTlmJM1I4497pmYzQndWOGk0Go3GY+fnO98p+3jeb/ZVF9Lph2/mq29+/7uv6rf7m2+tf/36377t' +
'esHZsh5Isdufyhfz9X9889UfP/yvcPlXv/rme21CAs/1VtWzZPW8CgNNWSK/+db69Vff//Hrf/vW+v7bf//Vd9+o41i6Sd3NIjma' +
'1tk3//6Hr7/76jfffmf9x7ff/Ka+mHHXry+G5W98J99//d1Xv/3m361ff/Xhf4OxfP1vX3//x2+++jd1kXiB69cr9SndVD2t0+T4' +
'DK+m5cEDmQZZmZrzLk+f5uqn9i51QPz8PtkCUqd+bHVhG76v0pYv5qmohDf9njQ9fes1SwPv7vGzLnhv6pxJWvKCYzm9Ypo6EC0m' +
'ReUtKE7JZd7aq5hT7VaxDHdj3ZxDYuUf/g7lj/e71Ytga5YlvCrhWXn2lk/zPH1y4JlLl5AJlrLsY0fisMN7VaCz5d8rbwAP2eGg' +
'Y1BCzS2xKnI3UeJWBh/dZ1ajnhiTx9q4WyiZDpgvL5jBVEoqJ2PLSLSA1ky29rqbU44tKQy+uxFw8AVEG2MnZGCEoeH7gxXZDdo3' +
'8DrC1vVG3aKqZVFY4PktUz6z9T28M1j5SBOMH9tPP6nHQAzoR0C+qGjSTXJor1nPYeWaDStyDqg/PEhSWC+G9tBUPxNUgvTlSnow' +
'ZAg2h/y2AjLHLuKfVJ8IA0g5AR6fWCvxZXpHRiO+jVQaxKOsppC41Fu2EcgMXUA12jDLpFhNA6hR5OLPoQsjWNnYEqoYARc9Exl4' +
'vZd5UGTTheaw4PlAa8i9ogxax8Rmg1AZs1uu/Z41z5whQSl2CQUEm0ucwO8p86jkvoJ9tAYTcK2T0XSmv+qv6p7y2TqbhhN4ZfY6' +
'm3qNpqbZuffwomgCAkG+iRAm69534QSveuON3pqzVLO5/KzQWBp08dam+Nt8vztesyt+qm2wLBD87Xo9/6sIZ4YBwXClH0moL3W5' +
'RPnGTOJ7g4BUQb+Il8hdzhGzG/IKrcsZwcArdoGR1YhJVC6lEZFx6YgJVDJg+jCmHDMFqxu5H7lfP1/mtnxGwDjYNJgZJCGfTGWl' +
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
