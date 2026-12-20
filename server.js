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
'H4sIAAAAAAACA+y925LkSHYg9l5f4Z1tPRVRhYhEIK4ZWZnN7KzsrqJVVZYyq7tmKMrWPACPCEzhEg0gIiM7p2hDrURKlHGHXI5E' +
'aoxrwyZX5Pau9YNsTLJdykwPyj/pH9j5BNk57g44AAci8tLD4UpDY1cG4PDL8ePHz/08+cAJ7eRywcg88b3DB0/gH+LRYHaws0ha' +
'n5ztwDNGncMHT3yWUGLPaRSz5GBnmUxbox2yK18E1GcHOyuXXSzCKNkhdhgkLEgOdi5cJ5kfOGzl2qyFPwziBm7iUq8V29RjBx2D' +
'+HTt+ks/e7CMWYS/6MRjB0FoENl1a+omB3a4YlFpdDv0QvhqznymzMCh0Tve1nODdyRi3sGOa4fBDplHbArvEzo2eIvETTx2+MmL' +
'o6cn5OnR+TPy4uSzk1dPz8fkZRjECYvIp2HE4uTJLm+p9rmImB0GAbMT2fM8SRbxeHd3GgZJ3J6F4cxjdOHGbTv0d272bZzQxLXx' +
'Q2JHYRyHkTtzA9nJ5vF27Ti2Pp5S3/UuD06jiZtEYTC+mM2T3xmY5v7INPf3TPMHosEZ/bEzp4HLG/RNcx8aDU3zB44bLzx6eRBf' +
'0MUOn3ycXHosnjOWwKLw1+EDQh5dTcJ1K3a/coPZeBJGDotak3C937pgk3du0kroojV3Z3PPnc2TFm7eOIloEC9oxILk/QOCWGlM' +
'QufyyqfRzA3G5v6COg50aO7PGXw47pjmR/uAD1MvvBjPXcdhwf6E2u9mUbgMnPGHZt8cmFPoDnsC4LT4MscP5TofGvFlnDC/tXSN' +
'mAZxK2aRO93nk/qQ0elgOt1PwqU9b1E7ccNgHIQBw2FjOwo9rzVhc7pyw4i/4PjLPGYn/IFcdPEFTOvDOKEzdrUIYxe7nrpr5uy7' +
'QcySsbnl0mwarGj84Yz6Skd0EofeMmFpX3j+OMRU6Ik9HU+80H5XXiaCbpkkYZADnhvMWeQm+/YyisNovAjdIGHRvu8GLdF5d7BY' +
'w8dtPvUrOQ50+oHrw3GmsNEPCNl9RFrp/8izz5+qPx/tApTmS6dmaWL4FluxIIk50L9quYHD1uN+ijU+XTdYsGrEdMpaNGK0hd+3' +
'knBhmIt10+jAf0nHWqyJTT27UfXBJEyS0OffrGjUaIknLTESvmmSxwQ7xF1eLy4iusiWEDGPJu6KpVsxWKz3+TkZdxZrEoee65Bo' +
'NqEN07CsPcPq9412v98UjVoRddxlPN6DzzKkwA96Rsc0rJ7RHlrNMgbBsZxTJ7wYm8Qknd5iXRqm25eTnrqed6ViC0ci8yN1UM8N' +
'GI1aM5gSC5LGnumwmfGhaQ6H0yn8y/rw74hOp9NpszSDwWJNRKN9JAEcQjgSaXdGMWE0ZmJCHp0wrwYTJJZNPbbep547C1puwvx4' +
'bDNE0B8v48SdXrbEBSEfq6gt6aNKC/B97H7FxrZH/UVjtFgbVnuwuuA4w99fcDgBNfVYAvgYL6gNmNfuWMzfv5i7CcNnbByEgA8K' +
'jZnC6tk6yUADaNDjsDHfizMQhRdXuSUW14O9tyYsuWAsyAEAmrfihEbJPqengPfj0WK9P6P4Lz+sS2cSrq+qUWrUrEDTjmUalmly' +
'DLJGRUSFU5WeRNhyABxf1mJCoytBnbrQTCJcJz0TspeBBt1hQPn/7Y4G5ZXldtMxKzAb/9yM29OpxQZd+HdI+3tlnLbkqYJJ9QbG' +
'3p7RHjV16N2PJdxjn3reVYZpCDEVsYYaxDJHzJdYNJmyvel0H6YsiXCn3enn+ieTK9F6OsW740M79CfhFaIeoss4gi+RkkuQ9ATU' +
'sGmw9K+2Py7WoLCIPViEOsP9dD5sr08LZ0AlULjHpmmYRnsoCBROqD0PE2VuaXd7jmlyiE/DyB8je9notM1RM78YZVPS1qTdseKs' +
'GSComG+vhJPWRpzsN1UchB4KKJqNVEJL9cYXIJI0WBKFSRLEGpIIY9VeY4V77zEZDYCWRXxwWFaO1CABcdyIcebADr2lH0jiUbyC' +
'6TIJEfGA2Z4kgTjfPeV4498aIrEFeek1ay69psQoZzrtTVVk7AyLa9r6hlDXMgb2aMWuirjV3ushau0+Ir4buD5dUOKEBP+dRTRw' +
'2Jg4bmxHLAlJEALbloQkXi5Y5IYRAdC6SWgQOqHuOiROGJNJmFz/HywWTJDoVbPXyp7dfNs7exbsO9+hfi/bob3yDu2Vt5ozw0CQ' +
'kstxey9PC5HSjzIeA4+vOL0sYNHsMs8XpSvy2DQZd/hpA95qfE8c2SBbqu8Gjc6euVgbfXN10dxXaCCMrsxROf/DEkh6G89/V8eG' +
'bWD1ujkg3e22Ms1JFziwoTPd03FgVsaBwZi/845dTiPqs5jM3SBZLL2YXZkfGTCagvT4l0cT9qOG2cwQYNR/369q1+oD9GXTznsu' +
'AC2Y7VIPiESrBTqGGRv3zP1WK14AyXP6PYo/QJQff9gZdkzTwge+64w/7FKLmv39yiNx/xjUyzBoNMoOC/6dx4w+7A7faCvdaN55' +
'vGjqSGZ2GU7VfbXDwLWzbZ1GoU9afHPT7rjIwn9yKDYfdT5qGhp87DWJWcACoAWkaxYPar9pIIbACeYaFt9dN9yAxNFsoozd639k' +
'KOJ7c5ubY3vuHO4YVfivuLHjAjqNxxM2DSN2Jbt7+HC/SnIY6jdPOdbUAa1Vuge2G9keIzQh3f5HxBp9lELDd51m+gOQtkmG1kc5' +
'eOOYZDvImnnIFtZ4+EgjU0rRt1NoTNrxwrVDhce0+ou1lh3LsFTLkKWvNSNwEW17FnGv3dfxiDoJSuGi4GpSDssG0Sk/w4Wd3GB+' +
'KIYUBbwCE13o313EeTENMBgokUYUKX9KXMEtDTLqMtiIn6Vjbo2alQO0w0CV8bLdLlwNw5q9bkeMOpeS3+5Qk5mmnKOyMxR4FsTP' +
'eIFfkHa/z2X6lhu0wmVC3GAKWmFGqJewKKAJ0w6VnucbHUuYxHQ6VY7UsPeRfi3yfOSXpKJWprXTfMoR/5YfA07mPq1uyVGkuPeC' +
'ZJd3vfhlYe+znVvXTLSa5+02CzyD2OYruKVK7Tv3e+/0C/fO+yS80oh8Q+2ovYpRu6Mc1iMkFnMaM9jMTL5ExqRAFwT7P6FRhLz/' +
'JIxj4lAypTEbkyRchATutIh6BvHCYMagkcOckDANvw9f17HHeOP3zY9Ii1iohroF7w8gbu5ruLUfNlp98yOVV+7BPhkDC3hlecUM' +
'VK5ZXNc6+UC5smHqpG31YwNZNP6nUIdYXB2Srrz95ZJGCUuulFkMcRaD1UUz3/TCTeY2jZz4CoGD7BRnAgdAerMl4oSyDrsmdNjr' +
'qR2CTWm7K0K5sopKQrg4jG67B1pCZHxLd1ovU95Mp6zLuhvUH92eMRgZ7T1EVGAphe7U1OkWiyIHdp0+ZJ7nLmI3Fhi79Cnx3GBO' +
'ySKMEG3HIKJ+Avh7toznJL7+u5DQmPQ4cseAuGJzQsIM4oQPCPwvuP52xTzSMU2TMJ84Lg0SZsCX3Zb67SxaLkJ5NMh3P/05iZm/' +
'iBhZuTF04aqHYEKjwoVarYwoXLNCd9WGblTt6SxynX34Tyth/gIQvsU7iQEp4PyYRs/6qEk600jHqsJQw3zf7dgNZh670vfamUZq' +
'Y9Ke3BjJRjkk43xTSSHYV3HKGTpsv6TbuzWybGCzUkA4jDpXqUTY65deytVjfw6zw4izCMiKJvMoXM7muY9YENEZS79LFzia0q7C' +
'YqTyKmlX8Bhpr4pMryiaixI5nLo90+hYltEelawvQ53obxqWMeKa8q2NL8rh5nJ/AafKU+4quHc37cBoapqWhTptq9er1mkjreGN' +
'dIrsgWKnSWmy3LaMqKY7N+lObr5zoFpbugnelHHMYuIwJF0r9hVpZMTKDoOpO1tG1AmbY9JvjYAUWcBJLAMac0Jlhz4JQp/tk72W' +
'ZZL4+ldInYAGxtAcwMQMoErEDieRGxFKEuZRGPLH4Sws3NFtnwaXV8VruWvm1U19vGtGZunygq81tK6GSnWmEdImIETdxZoIC06h' +
'y5TubSB13ZEgddBdv6KrjGAhAaoZUcFUjVqk+B2N/C1AZyHorBLo4OubgS5iC0aTRt/oTKOmvDQ0nW4AnqDopY8QTKq5u6prBUp7' +
'm6GU8jcIZ0P3AgFZzdnYcwqc2Tq52iDdli6VQXapcCWiaulHHZvO6vThhAYBi6rYV5BgURKGf8sMKPKfBjKhRAobGePZNbfkPOU1' +
'lFMbiYek3Y0NRYXUjRWE27NWF0Z/kJrw+WLa8Ty8SO+2znYT70i7ABAdGhObRglF4sVtAHTC4IFBQkJXbgwiAeeLVtQliygkHgU5' +
'gRsIyCKiJAB2TNKlmISL639QBQc+1WqOGA6lwlLDSrtChNCsxyzuwnvdIBwym7/v6D+XT9C36qrIS1vAS4O9HaS2+g7i5eRKqz0q' +
'8edwOrrAnRf6VKZwB/bfAieBUbu/ujB6Ax37r56qsg7LJJYioHb2hOmL8/5dYUDnzH/+7Jnq2QNg3J7FFHCyUI5BbwftQqy8HKM1' +
'4w5UVqczQoF7ryTGKIy7cB/K+wa9psuYCkGapdLy1F2HsUFoErmTJTAHUehRuN2Jz9xQ+Z7f/Ce+lFKol4QEyKRpkCQEATyMSeKy' +
'KG5ygafby3odExCR4oQSGiTujAo2ImKx7VLkEzzXBy0WI8xfLKOIrig5Pn315vmrz4/OyC754vTFm6MzcnRKXp68+hyP8TQEPYHo' +
'CriLNjmawTNKFrBUcv0N8jeccwGyQL1kGVGSQO8ORcEpuf42WXoAEKAZvC8ECUAAQGWkM7dDf0HthCKESBx+hSJfAENcfx0xypcA' +
'HTMSCkYpg7JN/azjKHTo4voboyy3MUIXLEquv4ZfbUGSYDnsqqjgV5xShHof936z+mIkTyz2S9rhShxaj6053dcfRziMZu7bizmL' +
'1O/yKKi5ZJS7s1dSXWt9NJTjsTd1bK26Oj0CqZmDZCdgRoN5iIqkBY0S16GEJtffEAqoMiZ+yBzgWckPX5MJ85WdEPvPPwR0UvZi' +
'Rt0gVtZd0lcX7ggAG5oAc84M0ounDd3B//MeO7c0AMG4Za8fZDAkXEYcWCW5a4AOAAOjPbKauRm17RBWWi3fWZ2uMewZ7UG/WS+h' +
'CbJlFQdYL662dN2r9L1L6Xuxc9Kere6uidoDIzdScItrojQ3RgFgOPAGom5poDPol6CjdiXYx+quFFgUuyLt2TuVdTVLx0/re1c6' +
'fpIZo+6ac2FT10uiEFVfQP3HKfmlk4gBTVxQLgkGLJgv/fRO4ASSrRdhnIScFod2uOQEFbsnDbZuj8nx9V+cv3x+fHreNAgFXbXN' +
'fBQ54VSDUKkcTJgMiyqPJp4l4PvHqLipMZkObnSA+bDg/LfJQ0aIiHUOfnBI9+Te3ApxUS6pU27ZU8byVnLuJwRuQkZve1fFXrPo' +
'xHwDH/UMaqQ9tcNlkBOtTNVGyV23Spq3fC9t/zKZu/ZVzoymI1SFzzw2Y4FDo0vdl1bPGPQMq98B56jCh3YY+9rxQOO1Z3EQjUrj' +
'IRhsFjgsSKom2+sanb2BIcQFdbKh/Y4p+sF+X9sghWjp7CpNhVmqRsvVGaGaq+RfYzXls04ne9YsWDAFuVLdMrYg4iV48W294WzV' +
'Le8pjhywNSZ6CDVL9lbEsm0usX41Dt10mgp+9SRUYY4d0xjwZ6V5du1BHSjVLssT5Th7w1mq+NwXk+wNjB5Ct18G5WS4Z9dNUe1v' +
'UHs+brPr8uz0+uq+D/dg53qabZ927V4dkuakL4lTRWJQbeMdCOl46XoOCBKCySMdgjoFRRdkbnfjpJrx1iVXS6S/11JXrguvgUuO' +
'ukFKodOveEO4IzCAJR/GsqBB67KWX9zCHa/kzz5QrjsUxbn3Zd6HMCcsFHiVQUly7/ULlxtf1oRGwhU7mbuB8lChuMpUB01SvKWQ' +
'rwAN+1VZnMkLJsp8u8hdySUC4ltSJSnxYDyWO5FOSqgfQXtZ266VzJf+ROPFUBPs0i2Or3qzA+XDxdIkiSBs8eqmnr752AkpAt2B' +
'hbE0LEynpCvJTZr/lbv3xBWk1R7p+QmQGMF6kYn7DsvMH+OcVoPYFGRG5pM/6Ay5CTgm9hL1k8iU4oRAAX5To8Qgb4iVESbQHTDZ' +
'XKnOPxx3dlsdtfHwboA3dYAf6cSAdDqS88q5d7zPXmccVu4Oy/chuKncFaL0keOacrQ77caeu4utGHCAUBajYW4VlGM1a9jlQem4' +
'IRjVkB11C2GiW3KrzfxHN+RV0++2Y1ULH92MUa2zlna6/fSOHvaM/siwMBClwEoM+81sCk6YKGIc36o9xb9+k1Of8OaVMXQlDULm' +
'qJS1SQfn1jqujVExRSXxOu1VwZBTiINNr1wUQWlwifqzdFBv5RV1cNs5WZpaL9CtpCe83dxgGl4VuQwBXPy94WCo6seU7KsXYfGq' +
'FoRWqEFRL5rq2cYkWAY2JTF14Rkodg2SMNC1frkEi0+sEGDguSJVAcDZlriEOchTmRlPpU65I+9mtQfSnrgz8KtX4KLGAWs+mM3D' +
'OMnidWSr3/GZ41ICfmUSBoMR6FGvUAUitLs3U+FaQg2rUeLmwsfUNlxZWwimKm6V+gHXcuZvFv4+01iqJK4wntTFaDvINCayh6Gq' +
'9kjVGKLDjHsu34rFrVchuadtku5tyoOCTSh3uqs+TPc4/RQOB3rwaMKxX7JgWY7H9lmwrAnDTT3QzVsqgoueM9vHcFsYw23ebwz3' +
'/pbCW9foGR0uUBLzo9wzs0m6vdKjvpV/BDHbBI83Hs77sUSCzdTomGDO7lUaIvNRACLlAmhlTaIztW8GCLA2pNP/SMYdobOuiArn' +
'S0zluKyzlu25izEMt699WNLC7fNTOHaicCGuxkbqOqxRKCtwJfGCBlfbLWRg75GOid7kwBjytYCnlGne31qUqQkuKXNn4ekZsp1t' +
'90CQKO5kH+zcuFkusjziST7sYJu9w4h0iy956Eyndg9RFUPJBpN7XnK8nPBVTxSZZ8q54vTlVYUlrsbwZuWt/oLHqA7DFzJw4Xqp' +
'ttWJsF03WIADXpH52IaLH+kdCDs9ZC4rFRNlq1UuRnNvrxhrL642wp2x1hst8yL6EC1BEBHBuQFLiQ21eneLmOrywwQHK3+o7L0R' +
'Nc3m95/JoRRfrzCcQ9q38jERWcgWd1lIJY8RKmN7aUQ6WlVv7XEBZKusHvgwpisGypVC5oZbGIYqEBGYBxQp6bql9x6VUdYjo2vW' +
'4aaiweltQM0+oGZPg5Jaw2i/qfHggRNtdNsd8E2x2v1iLo7hBmc2kTKh2q25QuaQG0I2e9fkRZi88JXrqg3SomgNshzN0xei5Ieo' +
'WV1Rv0RHGm4U5BZwunYgXId6K/DoEN6tcN5d6o2Jz7w52EOZv0B/tDicRGzlrq7/fQD+Loz4FKLWMWuBYAp5nwU8HfxT4KmF6QC6' +
'g01EFM0U3Ou6FlN7GzFVSfQB4uS9Yyr48rPBLTA13ZR7wNXdR2QRsRi2gzju9deRG47RP+jvIF0B+lsTcOKGmA+UdJ2QoK8R5Glj' +
'cXL9NfHcCYvAwYijjENd77Igoo62vDzL6pP8po1k7oGR1M7fQaXY1Zmjh9n+jKZ0NNGaozsDjojbmaO7/aaOQ8nj+3sVdKQ9c6dJ' +
'Ia7XLGoscp/oQze3YYQBMQz03jdNMjBTJrjCJFU4LpapdxhR4gBwiiIQYLhVmGi6qCRyqXeVp331qslhv6wR7Q4gjUga7rGZV+JJ' +
'P9JpbLKiQXigODFAVP1d//ofY9fmqUJYsBxX5gVJAwalw18miscwfxTptWlgtpOa1SwiqZu1UBf1FNavV2b98Hhs42zRb9anK6tM' +
'3bJ369QtWyQkkdybCspNEa+5xu1wOs1kl72uFvMAEp2+iXjTLoXNZojPI2drU0pJ1OtjxGuhaVd3yvb6PJJVavIWEZuyKG5FzFna' +
'zGn5ocghAD+bV0VSkR1QDGhIlZ9I2YHqF64FlbyDLsejl1cpTvXLh05oP/aUsyQ+06kFhUcn3KhDjK/sYhRrxQ14MWfMq0i/VwyW' +
'wNCcfQqBz0kLg9LGOcNURwa9YKdXW+VU1CUFUYOR4QbvFYORBzIY2dSSnP0L1/Mgz0cwY1kSjGxmwpdpU+hFq5MPja2I/k3zbaYB' +
'/jw9Tz896qpGRq6Xw6O2DWZy6KUtUs5Dp9PpChlWhdKwmUWEWBnqRCxeesmVmo3SzFsjOzW+vXdxtByAoyW4WXa0irb+7RzlR03F' +
'LXiUJo5wgzLnpL4aO24MOXRzvlYSuLOIXgqK1pcX04LGsbsSkesBs0PCvly6C+qEBnFYQr05cG7Udn3wWhdGZocSL/xx5sIIXTDg' +
'IMpO1SIRz95NEn+p93W/v7WJrj8yepbBndeMgqlzr9msFpG6G900uvuqvh8dFUuY9L4Ai6Knwk31FDpMQg1NPA8XYpyrgpovD/R+' +
'6g2qkivLuv29WjC4bwwis4pa5nbH2s+nU9DkxcMVQgZkJhi8G/Op6WZX5SjRcKp612Z5TtIgLbqIwrXr0+t/4CKQatdzmAwz6Zrm' +
'LgTE71rwHwg34Y7DDfAAFj79Efpo9M3dYd/c7fShcR/CUrg4BXIUePxz6SlqStYP7e9wybQvaBRcab0B87+yixw+g69Ie7AVn53a' +
'7SvH4159+V+3H4/b+6sGE/550jg9QM3t7QdT/QSq4Vlws4Nftx5SYf3kl1rGr6dz3bO0jF/G16ptRzfk/ApIZWg23ihujlEBQA3b' +
'yPlm4NGiajdCZEvy8i4cOzINvTklLLBDb84wggrclyKpvRqTL5fM58FNEB8jg7i5NZ6SxfXXMzeQVxVmLb8qRhhLf8Wcfinn4Yiz' +
'NuWst7BvVroe7m3leljSTVmqYw4abzMHxDxrCQjRL2bXGXDOMhde2BMCWkemDwLYgEOa8WFCJ7HxoR86LAovjA/n4UUSGtxMZaTW' +
'GSPVUxqpsjq9/vkJoxNNUqxB6Z4SVut2Qic675XbJQzt9utcn7KUoUIffAf9vanPytFhft5b9O4pWxSb/Ancj9ffxolr84CWFcSI' +
'JaFDy5Z7aAqGTwYWq9SbQ4QBz41uD0WpMsKnx/Q377orAWdxH1QM/7on11gFHBucWWsb3sGbtY0d38bBcpgXafaK/fE/c84pA30b' +
'0l6pysNOOZ5f/9W7qw0BO52US6URKwgrVp4hFacYxYWa8D+Uls27aHL7+nlKEmBanZHFttGGcrcGmV61RllYjgyR8KhWMgnvRwR5' +
'ECYslxi85Cs3yEyXwohdEFn6BUzRSyzZcDrP6jzNOaPBOzeYAfNCPdIIWAwcDpwsbx42y3QnosG7/5/sSLKTQmMD1alrdxeiA/3e' +
'o5N8/gofKYPc1YOJJxepyXp/w9jUKidSmCtg/zLO0bQ7BXirObfy59HiIW8+SyLXLhV10DNGEqr8IyCmgj3SeG3/VrFEFRdDzk5n' +
'FRe3fdTUh6PpgJqm8WGf9bpmt7lfDIbLy3CoZ9hWuS4xY8vMcV20LkwjTrHqfH5uxcUWHPhrw90GhjUCJ/VM/6VKHc28CsssIdtA' +
'OcKQhsxnBWFYFGypBKTqBpLBcRHGd6EFw8w5pnzOlGtMzHocJPOWPXc9p9FpZhPIo8JWhGOvWdGvVe6XjcB2VdG+q5sHnQxp2j5w' +
'7Xd3cSDSeat3+tsm+KujjjKVjN57ahMLYqUdrah3T0gw1VDadBjmL5LLDV6DyqRFyF3KZ0p3uYLfP3YPe6Sl2hUsuWhP3GCxTO4k' +
'1aqXe40pFWzX+bgNXfGu4r2mALkiulFlkpDGqSXN0MNTV+sMX4TLBECZKgTyQBlPQ3sZ34HGCGItOxUly2qECqu0wt79R/upjMr9' +
'CRY69zgVABjpeaOjWvDXKggPyLECrYBjdaUPRina1m4RbpuPd6+Nt+0IwwuRWfLk7LLrWnUy3NNZQ/A7qJkH39ZlJipKHtWiwk2T' +
'F8nRhRoi50LcK8xQF8wjG4Gy7AYMk0l7zgjwa9Dt9FkzHzi+xQHsVR9AmeMOitiQ7/7qb8gnp+fnPJdWH57FYwKYCFk7SeJ+uXSD' +
'Obq9hJGizeUCIygM2xGk8+S6wPrEt6ZUMrbgk4pQP5nJddBXFj3p2lYJXfs9A31dwSkl1/MNwEy7pmmNgC81zc6oWcj0XORL+3RI' +
'b5AgNi+MH00oh/TZ5+fPxmmQmUiSysjEtecu5pDC9M4UTbkaGX0Zz/+/JKPncEIjpEtwbBLSa9pVCOnqyDVS+jKe29PZ1VapB0rS' +
'4hYpjW9gUO90gBO2RjxPvsairnWWtywNBndEjiuxvDbUtQqDWHNoK9mdupn2jJ5pDLjv7y0mqlyqhYmWFSbbl1+c0BgdAXLVFkW/' +
'd9aRbE4EjkSuXtQRmzPU7k1hrrdI5pXvNwLHpXqd5rDEpVQJJ8t4HidssWDRVqHznYIv0DBVirNFqlaBdYDlTDpK9E19WrrNZ0zn' +
'ZJpeL6PSvXCD2orDjbUVU68h/Z7KFdcevIFW0LB6eJ6U+XOfTRWS1dptq5lrV/ZT6lrpjLHgZFlkuk/nrV6nogySPi+rqTk2MkeW' +
'9txgmcnKXpRDovYSLH0R81EVA7iV2401KBUE0JRHqJq2mEFOF5gdOs91WKQ6QRa8+Mvyorwf6WLBaEQDmwuE+8XfCsKpboPSa2mo' +
'3IBmYT7KJYy/W9EyCAC9WklE7XdZonxdyu1y9gX8SF9FrVaQKZRhqpsgZxG2BY2IxVNKz1mjPEFr6dZ2m+A8qJskWFPSh1pKnKVt' +
'lqva1adG2/ac1MLndrPnMjSfvZR3tpGn1Xmm0/LDr1p4c/0WoZIyJwSTQA+ldpg1+GeODcUl/tNhArq5J/V+LHAChXqhzdt/37Ya' +
'6x6NNVYu69dQMc2ka6m+1gWk0pa/WWHZqq6mUsKv20zxrmqTKr1lbnZcZN+QUukGYtvINPqWrG52O6lNjgrSkGauetFgK+uKkolQ' +
'23E1f1qKgC8yqD2jaxm9AoM97TqD6iXUc2lFl8q6bvJcExgiJ2b1B9/DrScC9JDW9VlXBOjV0OOtVnbPBPn+J3mbUz2aDixuPeYz' +
'qDzV25iOU/W1CChDqC19H7Kd3T4jev92eeilXDZkGoegnOasJ/P/qBO+abxw+r0DmBFd3XOwLQa2b8wmMNBdqPYyAunhGGZbG36Y' +
'yV6/MY8rOVqFw9VnuRCbMJrRwP0KgnCgKozNvKVHI0jeuLj+Zky6MsUjuEELp2cWJxCY7fOIA0o8GkFhLANr0GBdB174AqNPYz8k' +
'CfWh2gBh6EY9E3nKV1AVxaZeO/WdDhfb+iyKcktdI602BXWXmrw1SIWtKLyIxxbyqfwIpPo0NMDkqxEIQXMb/TRWt/wv231V7MMm' +
'59XqZndyXZ2HC6i9owmsVFU1FVGSRZeE2xFIjW58G1ea0S1cafZKnjT9ZtHOrlKjvtjsMu2uqGBuxYZ658gn8sLB3znAbwo2Txu2' +
'uSmeOduZ2AcaVhUYyELh8mIToS/ffUTchAUxiWjEy5YA9YJCJZ4DxWsYiZkXQtCGDfHtFNq5DhA6nnE2nXREo4LfERek4bnMGqTn' +
'GaqKBue+LJWtV9c32LqXTq9coh2m7iaXFfH4cJnw8Ni+EmtvKVEnmLsOTglpiQx0t3bguYFGebRFIfacSwM1B51RWdFR3J/qS1vS' +
'w+Iemmlm01xfeZwWdQJsGqxofKWJa+03yQThHLA4boAmntfMpM6MdZ2azeFB0rm9uUFB+23K2WdAvEn6DTVdlkZllAUz1kN8qIF4' +
'no81edyxztb8hZtEENHafQpMwyl5Ce7fwCME/JxrfL9X/JMsA8Awlx5OIFPX7JmsTi3FkRyFCagR2R19VIj13ZNlEtJ8AqN+kwxH' +
'HzX3f5P+HWk5ObFublLXB5rd7tIr3yhZpB2WKl+EC9Lu9iGV98S1WxP2lcuiRtsyOm3QOhidJmQhmauzfOfa7+7GtuscfbuljIT4' +
'ZIPzdk+HjDmYcmVDXuV25/B9qwtVBttpncFinaTRduX6lEkP01LdIzVpoFgEuFRWJ7OtlepE4HqVVJdWD0uHSuiM1SbAUMs1KKx1' +
'd4istVlgra1eweigUYJb20X1F/U39ad+KE+9AmVLMfR3Bly3ZTXJoJhcdW/QbG4VIVmXfMMaqXxCz9Tsulmu/azuRWvmGenfllOT' +
'R3er/CI5eoUmIlHQaBbRSWFcyTAqLSZuMFNbofdgTd4QJYlDXeKQu/AhWxk2NZnualMLbeF0uE2+QvQbLdeZVSHosNjOuel1Kitx' +
'3cijIFX/3k8WDKsuDcbmaiXdUQqYPQBMN09wAAh3ynqhD6Tt8YjC9GqNXDt3Ddyx6tiwVLJrq7tpmLubZBZv/Zbf6sbXdC8dQo3S' +
'84ok7hXf5zDVKoZaDvJ30ii/yeUhCx4AOY/dge5jjfPHyNIkqbEyn80utajZl1TOYVO69JKbpDjI8WWaHAXV6e7z16lMiGat5vm7' +
'EYrq5TkVxW0HDkpOkJESjFJ7elC8inlEUT4vVf4aECm7Ta7mygXf40hZ9fY7hHHlw0pGOROzclndMqNMTXEJWMEkDPLheeaN1bId' +
'S06529dPOU1qHa5TbR/2gSziuLuvNGiFEZDcsdSO1uevUc8G7pE+wQQ6t3zv2Y/3tqqdiU6EpViiTZlSuxr/f1VL1GsWislvziTc' +
'3IQbOSWXCnRlIsIFIB+QUcgxxC8Unbtuagbt1YYY6oy1xTHCMNIPIT09zEGzmFhUP0bqQjJKA8vfMYWkxfN3UNa+kHAmnr+7Mj9C' +
'AnOl5eHM5nurX/GuBblr3w+rXuPb9/oyEpCoKiTmmLAYM7hEJCQLFk1djzQgZyw3Q4ROLn6cWy66JPbCBJNbQH4Rko83B3OGQyGo' +
'AKIPgtBnWB4cUpi1yWmanZB3JVMUQonrLA+yk0+AzGMWRG1rJ50mCE3hPhEVuyc0iqjsYheqb+9m+Z9imAX9cumCzz0YZEJuc/m7' +
'kPz4+mvih3ES0baSxLO9iMKp67E4y/ctyUDKYYomdRqFQnyIohkAczpU0bX6PEGR2iP6Nt+nT6XWiNe9SSXsvEN7WqhWTLjC7lBJ' +
'OOMkYok91xmT6rLrmGl2nQpH+219eHrbe9qb4Lsw4JG6isWhawqLQ16CBeVC1ypIsGCzqTMy5EwKZaNDEdCpPX2j8aByOkYhd37e' +
'CYZnJNJlzOg11cn4Solx1cS0ld+3rkCjsidKlKAQo7WWHbM4n2ojzKhfmjwPdGyt3NideOxKRkUWfOfE41Y4nYIiwNL6nqtd0xVN' +
'ZMolAOUgy66Cf0ouVtNTMVqv0oEDda5SpdKxoHLaXhqYbpQCUMnQ+kgjdXOtPhDzyrJmtRac3JclC44KE9jqjbiiF8BEHXq1N2Sf' +
't63pcec8oiMs2A6pbUFcaOpTTlQnU5xukV2quDjS5iLC9kmoUgoBRQsLVd+4PUlb1K2kyLHqgmTzPKKe6ewqxQnFnHgC0mp9xiYH' +
'Gat/twRd6jzuogbp5pdVCMLv3jQIv58jGhEEyt6mXF/XrKydUuZNC1SwXN5uiwNZU+Z+WKCEtszp11Vc5Lu3z7rRq3W+HWl9b7Mg' +
'+lsKctrLhtrJxpCarGlb+GFtCIWtC05qlvgAnlRBdBknlx4bOzSeM0eb71y5IvoaKA5AKd9N1bPpHZCqLUojF++7711MrkH0lDBV' +
'Kp2bGxaB5DbXWY4j19dr3u70i2wWNdx1yV2tZDqCWO7rXznuDFPd+u4s4nlux8RjK0renD49BfktCmcRA7muICVBQDcXk8CfCsSe' +
'mRdOwFgs6h/IkjMO49/F5DGRSd9BjAvl8Gm6W5gCUAVQNG7N8enDkzTmKk2KgZ6GY8xzhTc2b9Vx/nsW+BmZ6LUsLFdQLgCqUez1' +
'Sow/CCRWMSO6YKXzqWAzy9X7Ihw3Mq/51rfkXnluJ3eGVUo0jILVy9rcE9sGPX0vcbWDkvm6qCCT4xcz5tRpK/X2XNnT7W9qa3Dz' +
'mzrb8lLphmF16Yau/tua+g1Fa3u94cWytJnx84NKZ2u96WXLAgDZ5tdbwPp5DlI7E51fb9bIDh22xVx7N409zmpvV19Pe7VhQ0u3' +
'5YdBiNyv8ZIFXmgch0EcejQ20hel9DeFGskZNYW3EcOWPIgxjJzWJGL03Rj/26Ked6/phfIw1qYXqnDo71Xngss6xezWmzfO2oRk' +
'3fZmNOv1lfjdPToqz6TCeTytzJW/l5V7F3St8ZisQi+hmIAliUKbRumV7MmbN3SYYEtuy3Nt1LtxkW5z2it93qsRFtlS8l7dQyhc' +
'VVaFnNm7V9YIWvoqozqPEAWw6iZObyBpqn3U3OZpep7IpRHZJREDNTn+yda2t3Sj/JaLHks3wGBT8Z78hzXkH6oSD4H4D6S/nNRu' +
'Q6FBdpGar5XaU/xHPW1EBe5vUKOl95dfbwz2F0VW5ar9eLZFbq3eJooyuAE9Ue6tbBLaG0uRWHgSuy2zgG17aW0+4GIXRndMbDfS' +
'wi9XRJ3D+D7voiL0bpLtTpdsK484dhhM3ciX8n4hcnazW7GzZ/asPeNDqOPXGZABVOHtOqZp2gU8xkStI22UbeoRxyuGa2LX+Zy3' +
'9dDI2bkKHho5C5Bi5FArk+ktj52c5REuv9TuSGMSv3ODWOO9jPT1/gxu0N0/H2sbzPampjZVAs8X8iibX2pMbwO9rS1//O9q5JLr' +
'23RzZg3vJAKLTtpgK5YEoI6BH91cd5AaDet0B7VWOq2kJUuCp0tQ8uzVpT8a3SbFWLaGgWEC7b/jGgSdKq2hIipqemurZo7mSTfi' +
'PM1MX6uzSRUjmHcq86bqK3k8+gO9yurO5bu6ptZhR277NqlJ1LXclwIHurqjBkdwmh1QNIAtbVhZlU9X7yJ/WtUZ3aKG31BzfLRd' +
'6lO1DXTZU7IuC6qmQV3ggD4zM/SCjssbpdN6s1nVKrHvXB6qtKXQbn2/1iecEhgqVZ+afX0IGN4zSjXce479uld7Z4mWaZaKDqJ1' +
'rfkO4J3meuCDWxBRt7BF1KHKRmtEbqBMAMmMIruPuJICVRNwHNO643boL6idhMQLZyGkmHXXqPKQvla/e/rZ0Rn59Oj85Jx899Of' +
'c4sEFt4DlwE7rVMOPlls7YJXGfRPgC/k9ZdZPPHCL5csq1rOQ6xc+93WhojOTdignCGioGQYtziHXXQ74lY4XWqVmgrXRf//Mrff' +
'q6iUrEJgE+uUa0za8EfuuutmaqFtTLZ3vu6wvtHtrjsl/45GRi4t8/Y3YVWH30s1le0sGprpFL0R6gPWSnfF3TwsNPO56UVi9W5+' +
'kew+guh1loQpKYpzJCIei7q46Il6/Y8+i0LymNgs4F6n8IY6wjKKlKYh4uAZ9JNQcBXF4oVAxMRXTSPNxrGIrn+1iFyIosc0zmHM' +
'uwLtbUyRRPJC8YKuUeJTIGM4FBC562/IhPlQjDJHzkqKvl6dqacunvaWydDVWShaQ421UHB1ECMxSot/3954JAZGZE5HU/RbI62o' +
'P7p5Up6BzuyuUcWl89Gr4uD1l0ssE6J3oZEJ6TauoSPkUqVPWTnhpvnqquPTNtw5d1TQF4oIVdWALy1wUxI7zRdVWWp5U8yGU1aS' +
'5JPPVFZF6G9171h9bVmEXEb2zZtuKpfolqUGRxWZef7pkul0xX7fLNl7ZhctZdJJN3FDKp26djXJ3nOp+7TJdLBjVLVtn8Q62/j+' +
'SOfcXF1HcU+WLi9ny6pwvKU2DJ+lPekXXG9v4N6e5h8serf3ivl08pDZWC4xbbm1Zkdqb7RrzFxptgXKQOuPDLNK01gjvc64wW6N' +
'I8KteDxkanTJrLUz1mdo3Ha5I7NquT5L6H04XyPo0shF/T3QK0cmWnXxYthpQmfF6qW3qPOndf3JsNCna2W40l2uwddyczoCs39G' +
'o4S5R0UmTdkY0XNgMy9fiFkNA0PzBK86Lu80UxfU/6MG5iCCkuOyXUdpV4qb3VhiXFpUDFGEu2jhSa0ONzLvWGMR8wW8ceTrih8X' +
'RtMaaNLa199LcUxpWfkQyCWsU0lwuoUnRM41+RaeyffoCjEo1HDkth49/6UsdlPOsg/teRizAFpf5TgbEe8tki98L6W66pRuNUu8' +
'TSonoAEyB6qG91Oz3t/EQykDHjfQ3NgaXEzEXO8+Pmpulec79Z/iVeTzB0snkCB7WcqbrS3kNijYDO9UHVqE3ww3hd+Mbpe/S910' +
'MuDJcIflxLdlQ3unL717Nxnah5WBf1XVHVNg38Skd0e84l4GFjVNk96/l0G6ok0M44fz8CIJNZrtgqC/ob5mt1+v+c6GqtBtKxfV' +
'a36VERasl0k4JmydRMzH9Igx8Vx/QWNDaJiYn2mMivHSr6hwdUA/P34t7uKlGJIkXISEBegIQRrJ9bfJ0hNV2AwIeSbxciKe8s4Y' +
'PqX18c7f/fTnhGZqJhYn11+TIEy9EEX09Y/DGY2aBglJFDp0cf0NuJ05EB0Nu8BbEjeIk2h5/Q+YoLbBPBpjn0Jl75NA6M9yfoxN' +
'wiCZLYXqc14CiSY9d8IiUNuvqIsKspmaTteANLlCeUbjGL5bRIwFNncPYfGCXv8DACqJGAY6oFcaqOVmSxZFzI0whlwsMBfJ7YXU' +
'CZfJ1Y1UYakmTO2CfFjhPYc2zbYFJGqv5kPS9tiMBU5Ws8ANsA5V1mG7D9SsZKUaFRK3mVmGEfi/tszEkx8UUAfGNYrPeUR78TE/' +
'f6Uw93wjO3SDhet5V4UylaougFvoedJVqQArd9WGrsD4IGwxirmhUzjnpu57nEouBUm/shnMWCSCL6TdEId+St01JVP4D4Mc1QnP' +
'6qzHsy+X7oI6oQbJ+C8k6koA8J6V1w/sWdqJcoY4r6TKMV05fYGMg6/qCJnmPLs71LZW2MEiRijcX0E8k1MZCNWFDuXpJC5PQCZR' +
'1+ADVJZUGTxT0ykQB3fFI0rLfRfrjNa6xHPz+O4jIklRgxEoWOoGs10sAdpMSRDQUiTfwO26EYWqjsxHMwCo8IHw6XBBZnoughWL' +
'TnORq/ABDKt9o60GmWovJIZoACa5vHIl5PLYnMvL+V+KUp4hjWvz0EG3lvWRTl7FHHRGC+0C0p7RM5X0unvW6kKjdNEIU50BOpbv' +
'bZVAbqBVbldXWC6FHG+sUQxEKhPVNXnoVOZPNCRtKzYURpB7vnEAQ1aaC61QXwCm2Xz/QFN2lEV40aJE7dAsi0ssQvrKiVzOmU9W' +
'1986LJRsRQw83YLF1AnHhILNCzHcgZwtc+g1oGQeQs56JtLY83xZBo8SjAV3A3VO/RAYB57OXhjKQuA4QuItEzSHBUtf2t68MALu' +
'iQQsDDj3Mok460GD5PpvA8aT4AO34MYhsDIi4X6bd/AHfRKz2TLAEApRU9VAtsGBWTshmbPo+lcuMgmSy/rkxdHTE/L06PwZeXHy' +
'2cmrp+dj8hJmzSLyKU5oX7A2YE8EFu/LJfW+XLKIeMsZjUi4JK8/f3F0hjwN6M4SjMGUAJdsiBskUViTWVIei4FZMrnmMiZ1zJHZ' +
'3y8gSAG9ekJ7UpDQ36fzaDthwK5q8TZrLJKh3S0pZtZd/M5daDrLEjsLPx/uXIdkHZNvV7FrvA3n2LhSlD9piYOKb5rkMZ7V5v5N' +
'NDsbwqXR+Nq17rngk7bWxkhR7WAkLI+p2KJalogCTEFfLYH1dBTllNt/45Lqri3t05tR2jJvmVV5Qyw+BnHwvPD3giAW5tStMrIP' +
'R03Fk3xKHVZUVCqaXP66oMnNqWt5xsFcLM4dFCTggWfsrS6MXq9SPVK+XgvZlPs1Vvpy4VhuoK8wlNQo7cHZrsCT5VX4eaFC8Gdv' +
'kMxhuHvmcZb5Y5AgXIWqSEpoEl1/jffO6vqbJYi3cO2Im8a1KVnQJdxwcOlBPRWMuBMuGtiWOmFE6IKBGKAIzSh+plfOUclThKL/' +
'WzCn6uwcIYcH4YqSRquFxgBhvGm2Va+P5SJ1+AD2Y+sszL1iauWeVUi9PhrwzOvvlbE4N3m7w6kPttwuEXpvq0ToynmSn25lGwFH' +
'lCZR8nBsMpNIcNw947o26qNXyrie2a04QVLxwRCaqKbe57jmA5HYPOfDKVZWys5+H0mRMqIz0OZmrzPXaRO2V62Pp4mE9aWaheIC' +
'Y5sFrJQ59z71zlrC2hltzp2vy/ww0qehF4txg2l4VfQQ2eBNXggpzBeBroszKmeolyClK+aUQFoXLtgZmHpOyQKfGshgM8yMYNyM' +
'WmvhGcgKYrU+jZV5UjdE7uFsrX6OIBYyJluqh0ZHqlzKaLKHaDJK0aRA8yZJsFh6MSPtEecWWm7QAoHbDaZu4ELeTMiuHNCE6eie' +
'/JwTv60NE2ndFk3k0BZWC6CapbG6lmasNDt/rwLTtxhM3QR0btce5Tq31jov2o3RdjcKhVTuTkNFHE3i6t1H5CTT+vuQGhVcRdHn' +
'NEhCITFzifj10efnR09Px6Lu24K6AfNSd3rOb4DMCx8SFoMI6oSG4mH/7POnhAlnUwd4FSfEwnPAzBDmYzvBt5wSH+RkYkNjjxKa' +
'gApLhGLuy7+WhuCLKIrdEUwmREf8VKz12Ip5y0WVXgiPC+xhLYeeOZ/Cf0FUgy3PVEWdvsJtWIBmxsBaXTQr5VacVdljYDNvo3jN' +
'Cq+X+twGG4OnB806p6+BTGF637UZM9RPo1cqC4plmT37KuUCdw+QcLo6Vq1XrFmTQlz8mfdE3y65dbGAhPCvFSgmq0t9CBOLM5/P' +
'wUjXqi1iZPX4wbvY0vVpmE9wMJR1Noo6vT4PYN3aY3BvOwfBm8bnb5fJNk1olfn6VZbOG8l7T3VvHJTLbnCP2u1TYqnqioGZGoyr' +
'Q4h12Gltg564KeMgmbfsues5DauZEeuWw2Cn2uYgfl9s19W0E4HKyiXN57KFaPLDRqtrqrJJf7Ns0t6qrCBO4ZYxPJ3bx/DcqM6w' +
'xjtAIqH61GyCI4ZU1dgp969l54qNVGCQeCUTeFhKyl38G5TS7xgXQ6au53FVPX8qTBJW25IP4EjZdDHGlaoPfxy6gXgqCmQ4UbgQ' +
's2xwFqNbrGXUzGZ51xIQOtpvdjUlAnIjkra38nQZUNUiDoLipYX39K4q2GcxStXaIvSwGHmksnup0kf6MoAaxhOZk4Lrb1fMI13T' +
'zOpXOlBR10nrWPrX3yaw/1xPyf0+L5O5a1fkm9qOdg574MVnqUXtRsaIpwXfNhdgXTJAWZaATzVm1Ct4CLTUsiLZxnx/1STv6j1X' +
'X2FS1ugQ119NrAiHCCz+qnAP1yeQrQrB1NWnt3pgWSz5Ut0xIMZsV2YsLDksVSfBGXI1wa1vPwWA7WXAGaR8ylhkLO687cVT++Lk' +
'1dPrPzx7fqqc244JBzcK12gkmwohxCfhMgJZxnZ9NNRpjjB3m4FcgvlTzMyeOZ1se4p7A6OHSLA3aBbP9WC7UzwoJbSwesagZ1j9' +
'Dset2+yTwZfH1QSddievJ8DKkRuVBUoXGlVB7WIUJ1FlMf2yEqC2l3x5vjRlSr95E2f04m7roYm4jfQybfnPg2Tu8aPDsfZmNXm3' +
'opjayr2lnRWRlinsisR1cDPiqvQ81AUbmkbP6I1y2cKmXXtwN0PpbwlxzcGwlr5quY87Ik6R5h6fnr88fXH9F589P1bJroVkV3pQ' +
'ppR35YYeSyhSYNulgUqCPRY43HqlEGE7jP0SHzWkfTufd7uOAgOuALaAy69M6WeZRp8/uREFTokWeEHvWam/9a0IMF/anQiw0sWN' +
'CXBft5b+jSmwLjvdrQiw2OlN1Jc3+20gvVD73NrmBE2Ge/Z0qhY7+d5Jr7qnMqczh9zdCG+uX03sERQO4IGdqT1oz7b/iyC7Gfhu' +
'QHNFSsc7YkyR5r45O3p1fnzy6unJqzcneRnVHJNJRAM7bAGDSxaRG/vXXwNra6CDfYIyLar/FSqLah6bobW4HC+LBeW3lln7PONc' +
'SmtT/nfII4YFBe7dkALrM6llSfJuRYJ5jBW3lO31b0OBsx62J8BSKB/qljLYmgCLbgr1p6Wqa+82NDiHB5sosdr4t4EeW7RDt+Jo' +
'pvg/ydHAv3vMnnyfdNnS7bTMM6HC8Y5sMfTe7RodzA2ncyBEzbuVS/0uDvg/fwJdhOONWGP4330hkgxASzKLz5ZZNtDosTGxsiWT' +
'icIYpVwTI/RYH9WZC3MhxN1agyG3pxY3LR2dtFd38F7C0hTZFii9vrsqeOxtMr53SsZ37K1c4NqqBvFvKsQU04/V2SJ/6wJKFVhu' +
'zMChKwTe2QR0PaC7Nwb0aHP5FhVThPN0bQj9dgXCckvfBCNNdfHhAKuLo7NERUycmoi6Pacx5DtT0zOX6hblQ5VEusjqXqQ5rzWh' +
'sRuPe1ni5p6Sf7/Xy/nGWJrKJN1NI2kLotd+Ucgz19/UXmshqvwkn85RvZA05V4zOGaRVkpslRpNpY2f6vZWczmTLGxPtXQL8l5f' +
'h573UIQkiOPvq/odpDPPJVfPO2nmW1TH8xXr8OZvcTJMTfileLnyic/3p1QyFajYz8gH/ikXZNbgXq7EWj79//uqEpHo5/W+otKi' +
'VZpnVmdQOR/dXgmG4F2mO8xqMTP1hiqmnKgu/qrU1MoOE4RnFopf5ZZXrkvVKZ4OUeilhPj7xbNRPFJaZKqiUd3qs/U9ESQ99eEA' +
'K1OZnny+iZpU7fAtCcQgJRCygytkHcHdpRWFF/HYymC/+4jHwIOzHR3rY4d96sYYXxzKxAEYkMBdASHiTCgDNsUVi40YjPKuOYOM' +
'bPDMAJAwTUGEniZSW7R3qOtdFvB/UPRX6wm/yaJXctbNxZwxDyQvpUCDBeyOMUS3PU2CETl4xOKll5SYFWV5VkahYD8AkUX8oTLa' +
'qCc5mvfYahIGy/hK7mi/EFnODyK0Q/IkB9I2E5hQCpS1MuaIN4cI22rWQfpN3sI3EiruNEU33JFNhte3S7R/r+C1ZaawUz2GBCJ1' +
'sxOtJ6Fab4+UWr1/8GQXZbrDB0924aY6fPBkEjqXhw+eOO6KuM7BTpzQGds5fEDIE75l+HRGfbZz+GSXPzqEILQnH7Ra6M/aamFr' +
'2cF86ewQ26NxfLDDoyOxN6XFegGIt3OoPAAHH+jfcVfqY49OmLdz+Or6T784eUE64j3+N9/lfOlE4YUYSDyXc1g6k3Cdviq9xHQD' +
'O4dfPH96RJ5MeG8LkN92Djum+WR3ckh+EEzixf53P/1b/gd5AtQIW75zPY+3NcHLN2Hxk114qU4yP9HFhEbK0uf5pWu+Ks6U4AYe' +
'7OTJxc7h69NXb07P5RJiO4yYmNmGNSSuL1uOYcGV899iJhbMJOua52XDviGbOOmQ7376t+To7OTVEXl1cvpKN1j+R3kjsWM79Cfh' +
'jga++CJY+juHa3ObNRwen7785LRqt+w5BfdJmH9lExgwv6f4qHJbVfTVYPIkjGM8HsUzlGsR4Hn87q/+hnxyen5eODfQYEKjWDO8' +
'emAmSRBnJ4YnbJWDujYyWRzYEIbH8BeNXNrCQ3mw8xqC86Kdw+/+zS+++ze/eLLLO9imP3+ZlLs7D/2dw+/+1/+Q70idukKOfBdU' +
'XosdgqTwYKdjjnYIp4UHO51RT3TNQXewk0TLHPXKQYIFLJpdFigSf5jfVv6svK/qHMWq8QQumO1Sr7TQE/GCdCDGoD8mryDi8Jh5' +
'LE6YPDwCbCBshTtqd/D78Lu//nt5cvKtOb1U23NEeXX6xZH+i4Wd5NrD78Oe+VFFa3cR55vDg8MnrmwSAqLuuodP3Jp/5KHPNlqA' +
'UN4qmJ+wcK0AY7VThjLyW6CHQDgnlwt2sMNf56H+whWJABwWe/h3HPqQ/eD6H2PXpjrUm3cEeUw8tnPIkxAgPA4hFYEOQCJt0M6h' +
'SFOQrnTeKSCdTPmzc/hkcvjy9NX5m5Mz8unp2cn5G6TWQCY/f0menjw9NcjL5y/I8enZm5Nz3UmWeXMEpoqpiKQ9O4f/z98WqAOm' +
'48FbAR8jGTx8eXry9Ajmi790w4hkRAJBD3/9y5/9ETk7OT49A6jwO2fC4gTvHXHn6EDkhMnO4Xd/+TP13eF3v/g5VptILy+6Ynh1' +
'7Bx2btbRX/89OXpz9vyTz9WrkK4YTZIoLkxLs8iUGZfL/O5n/zt5efLi2ekZeXPy8vWpulS4N+WdWT1HeUmmStshpaPyzH/9y5//' +
'b+Tl0fPTM4I3kjqQuOzWVbNXjoOUDgp0ZOZOE6QkGrL461/+qz/MTV7th999r89OztFw+vQ5OgtqTrA4uTwTm5mrGcdLZBpE5jnB' +
'zGNt0iWxFyZQCIDADpEA6F96v/IgcW8e7oOAFoMOnTgud3ZhMp1aLFxhYk3J1rYgIMruqjqcPKuovAWueOfw5Pz49MWzI3JKXp+c' +
'ffr8RZkpUT7x3LjIIJR6dYNk5/AYPKDFJGdLGjmUPJkcclO0geHnBvFD5kCeFpGgxcCsrLGyZqQPMVvQiDrwHuGWgqudnwbsybG+' +
'IL1No4jNNtekz7aEF0ywQ49GkF+mUKKeyWozICQnSydMN6BAsRUlTh3F/oxF0Jlu8sUpqoygivZc01OB9T//c4HGld9y5FfWX2rA' +
'SfhnJ2dHZ+T4+i+ePv/slDw9IS+ff3Z2dP3H1//ytDhEuY94OdnJwwWeHL5gK8zMF9ZtDe5HfhtKa9qwRiz/oYXQdz/9x/zH1ZxZ' +
'dvLL1SLTcy+rRZbPZaoL08uNBfTJtG15fHlTKMMMe/zn/1bSUeUzzhK95nDk90tK95RmEOG9kyfrOij98X8nCkBriWJhlUXi8vL0' +
'aV72KLDNUg3Ia6bspP20+O+qbeWaQP2u/uLn//k//qweK0Q9uhrUlzrBnUOlVNQmXOfqwuIiWojux2GQuMGSE5ZPIQ9HZ4vuQM+x' +
'c3gaAG45SiYrhlIRJIKCsjE8rwckq1Ic3B+PSZdQ0oPvlj6coq8+uNnZEQXDgBv/C8K39PnT043f3PrAiXP2RaGkV3rc0pxXaTrR' +
'XBWuRURVSo4pRaEXyMrCM5jSBYVnueI3MfVWtIKQqyag4sktSDxiigDoytnxKVXhtKiApQfcH31TC3ZZVqoaodM6UTuHX5y+eHN0' +
'BlQckHoDEoqCTjt5eCBGcyQGCHduhFdpTaZb4kgFAQG9uXL08OdtyMdf/c29kg88p2efp+LU9sQDVsBpR498Esa8pFTlUa4iHoX+' +
'OEE5hmoBs2XEgBjRCSVSz4JiWQCXrc/W+DZeUuWg/NYTkNxdhCzpk8nhURTROGHIVx5AsqSE4UKfTA7fwPkULxaQii8IJZXFJr/+' +
'5c/+069/+Zdf/+f/+DOCPWEdgSm1KWdTaeJG1CeCV92g+cpMJzlmWuEu0mIFu8BJyIoFDZ6YWOQEhQhDsBehwcYn9Mul2yyzHJh6' +
'tZLdyLXid3a2HwoFVFKyAhX6MyJ4EOB7irDPf5llbK1jgV8C/8cJvAsiE24H0sokZXamKCbzax35CXkZF7ZeK51A7lfN2gRYEjoh' +
'3C9jR7Zu2XOg0Z+cvjo5Pj2vXmPWQ/ZpfBFGzs7h0dnLo62+JPIukR1wopUpPW8yOGDHDtdavDl9Tfo3nDpgFHz+F39Czt8cvdkS' +
'vEoW3LI6V/uFNF9WvU+tolW4m1dzQ/MC/pYbCFKcwYa8OD0+elFQeJe/A6AsBVOq/D7MC6RIJxZhRBZhkORoQAlu+SF8lkSurVp1' +
'dPcbNoJihhJRHZrQFn8srCDSNFLe8uruCv2AmSfeOTz65OjNyV36QZOitGdpULDCxgDQ1SgZ8vAKXPtdCVpusIAcRg5/jb8kwcE7' +
'mvh07bFghkr0wQ5ZeNRm89BzWHSwc86WGNbtOkj4BYHdwYzXkPPGYwk72Amn0x2yqwOGHBbUOzuH50cvvjg6227RypL4NXVKuNUZ' +
'swFCdj8Sh1+5wRwnNnV9WSISrprEdSDhPvUMTBtYQsefkwBzzYJCaeYCMy1KTrY32KGEeVT4InwfJxDIy+dH5+QEiMz1n56/eX58' +
'dL7tQTx0cKVc+n0yiQoHccPJyyNwPKcRSw026S+Y4r8FBeXro7M3z188OzojL08+l3pgzd4qM0XIcdpWsRZokddir/j4XtISJ9BU' +
'lNmizTt5Lsmb0zdHz8+1ltTtB1KUrZqRFA3tHceZIM9atSJ5yZ2ck6cnZ2enb46ent51Zaq+WjMk12+DPP/0zmtjsUbxDX63VevN' +
'mROenhBJse80DS7z6PXv1WAX6n5FMrnjJILKXcZT9PTonEP96M7rpRErrpfnlqpc71//PXn+5uTVOTk7Ojs9J0fHz26CaHIs9LXi' +
'3vljFFesOsxAPKzalirsLBlinp6Q89NPzk6+eP7F9Z+8On5+pPegqL5ckB4FYcJtcM8TFsQkolEYj1F0YZ6bsNhQ06MvUYohUBoG' +
'5c1F6EA5mShc0IhEzLv+9sulS2MCUIVrhkGidRc7Bp04Jj5xoHhBhKVpQH4E0YWbL8KYO51NQf6KZchZ3ZX0AWaTpxmmjjE5boLZ' +
'3XGCjQ6hxDKhyEv6xrXncG/GqjKoYRJK+tAOrlY/VZyJBO27YeDQNjmn3ioU1ym/ZNqqZihlVqSH3r1fkFqc0RdjLNZBGjb54T4+' +
'ffXp888+B339J0dvjl48O9r6dl1Rj8teCBoACdyxcQko22MgQMqezqpXzt9z6OT0AOKN4BuUy+L1qbKwskFSfBfRAHy8QDeFCKL3' +
'+SlPBkr/LViUm3CZdUjYIuUcUKsC2Njy3QCEhZx4y4IUV3cOv/sf/rWOsy7PAr17MpV9NgS+6KXrRlM2h4vGsH2z2S+80uThsMq5' +
'P9bKBCVwcm5cBajnOiwqDiafcj6dbxbx3eBgp4MM+8GOZe5gJUp8sqLekh3s9PLz+0TSqCirs5BueJFhL0AYLa5JXAKCeFwLQN4o' +
'E31W1INZoiFft7lbfN3DXb3t16Odw9Htv+5YO4cd6/bfW+bOoWWCBnELFNlMKwANwER4Z5rx61/+2f9NPnl+/Oz5q2enN6cb/ML4' +
'nukGX2sN5ZB32R2JhxgHX5kF8iEhdBcKIvqvoiHZKu6NjIgRqwmJKQhJX0NIzAIhkfMr0RKOBDemJRIct6YmJnfkue2JNsGx9w4n' +
'ur9zaPVv/33f3DnsmwQO4P2RBHkR3Zkq/Pl/Ii+fv3qu8hPHz05AOtmaLli/CbpQTRXg7f0wFTgOvujmqYICobvShSqqkFvFvdKF' +
'LaiCjr3oFiaZzQ/pgj1nM+pkdMG6HV34J6MKXdzk23492Dkc/BNSJM5jwOG9JUWRexAvfZ9Gl8WTIB5LR/iCryC0cACLop3DzdED' +
'eNhQ6j6NwWaoIDrK3YhIPrwRklbHTEuGYYOA14BJuAwtrWPUIOC+ABmzfvgaq5qBG12bnCoXrBRvn0wOf7yEDO1pLbR0dKlGBvHO' +
'IDaLbOxyFdrX/54sMHMpXdA2OcIWODEIEOD1aXjhMWj/ZHIIvltxoXebXn8bMb9NwGUFR/czKQLnjxDB84/zB+12Eibg1jU5NAg4' +
'AnLBPIxFex9pHmgbwIVjSiNUhVvm9V+2yTlDIzZO5zFOIFzC35woHqIw6y8haXx0/fUCLIxbKMBFocIKi6gMuto5/O5/+T8Jdw56' +
'dcSdezvbGc0wHusOhul2hVWa+1E68EfEfHSna6Cl2iD2nL6LqB83ocexMFdz43XgQAlg/gFurbA7gF8mzg6hGAPCrViE1XSljXYB' +
'de/QRLuc0TbM5Dj1RkqYLz0KtnBLmhySE1RHZbon1DohKruZ5opgYMDksE1O5dECdMUO/DAGs4lUZxnSaYIpmqs2eRlGEVsCnsTU' +
'XX7MvY3gyEHBAypcVMWxwRoIcZpjKW7r7PsFz/4v3CRyA0a6T8fg/gY2mpAcRV8uMeqSB0FAbMRjgrt2EkOkZgTaMGzdlkj3MnTg' +
'MHafAqBWLEJa0HjLJp+9aELFBCyF/C24S4apD6kwB3Gl21j2NHMVYxIjzvXXuHl8d2kkXSxhnPRIe6AHhPPly15wZIPYWDM5FHUY' +
'Q2I9TXNHxUgd2CRCFyuYQrsY4rDiwEn1ZqJ8W2oHj0LQfkEO73AmbmM/dOAGQP8P5X72mDO5TDsUzF3eA0K8q3CGFm95tSWuJ/7i' +
'+Zuz569OAOYya+wRRzjdKc4PXbPVtZ+jf099izRcUbxXooREk9bMK7lVSOQReIWEPBKFxShgXppasU2OlIMO2BK1i7FEVQNbTq1f' +
'3FOBJVvMQjtiARTcUvrdH/2cHJ2dHZ2/OSGvz47IZ89B2QlkE/4i56e/B/LsFoRe9MpdomqbLCLXZhvaUKzZUONswnOl7JS/2Tk8' +
'+a8+f/5aazrOdyGTieQ6sb0QHWT+6M+IcO27/il5cfq7RzW3URX1AqdsjywXQKTDhSi1vmBfLlngBm4w5/dLuWyMrGOXK+FSPP0i' +
'3HhD7GxaxENGqIjY2IwdC9iFcDOwBDf2QYllk/U/Ml9kQJDfPf3sVJa4qQmSwYDmHe2rLIt1aRm//uXP/zURk4XEOzBgx1SidY5e' +
'n7y4/p9PzsnL6z998/z4VBvslMvkWjsG3KY4iKWMkaa7roikkvkKa3u2ZM9dpWc1qau282KurU0AKg+Ry2F4XoWj2iqM4IiEsW+c' +
'+2ikVQ/9pRMum0auvpE8XkhceaoEzuDawkl7mxqMshNeihFu3bS6InDPWalFcAXG3Arc1bhhz5n9DquWNEsXpCjkdH8XpFp6r3jS' +
'1BpSmmghtRwh+t+RV6dfnJLjk1c8n/p3v/h5hVNYbswvTo+v/4S8Pjo/P/0c6TWyytYHtd9iJb2dw09fYMCgDKWu+UDGMtT1CaXk' +
'im2qSXRWU4uz+s/PyOujsyMiF1DpeqoUENs5/F2VOgIrDGxl6sUfIy6xeMGiTArbhst8nUaMUcSJhI6lQBUuSYLGulkEST6FQODT' +
'9KqlhkRdz50wLghwoWuAFbVj0kAP4OtvuPDWWSOP6bi0WURXDKITOFqFswrSpQ0qrJ3a0oWWpSvo1uRhfaQcuJcnTOmQeBd89vzs' +
'hByRs9MXJ2/4jcDDQsnp5+TNCTAUT08IuG+qDCDE85Pjo6dHZECenZ4daYlfmm2kfJDwlahSVBG2rWKkwmXhl2kI+MA0sxBw/KGy' +
'Wmc8iTaWOOe4UYoH10xbSXeyc/i5n0UiSuTJY0abfBKCLBEl7ANNfKbmFMULNxB+Vf/qa8GqyQ0ohFvVsTo4T8HofHpy/CzPKxUO' +
'x3Hk0ojskogFoc/wT7a2vaUbydiyItXl8VC3R+RcJ4LuIbEsxVaWkTL/MY8VOn15cv3HR+TpKcknBimlCZABnzzDT4oqlpotAH9s' +
'ny1AdOnHszqPXsXvUgk6u6H75avQZ0rEX4Ot22PygoXNOg/MOpItko9BdEMEyRb++t+R47PnR2fkhGtqboBxaSKzwIbb8fjo1fHJ' +
'i3q02yaQc0zscOEywiDKlClBpqm0zmNNUSjPok31MbMGyUXWyi5SfYWRhRGDHjGhyfW3MaSqjUu5B2Ro5oYzcHMGJO25xILoDlGx' +
'NQSxVsWd1hH649MXJ6CW++Lk7Pz6X56Sz16cfnL0gpyghHQC7o3kzedPT7UcfhalKlXFSitAakiMlG9qY5hDxKgTBt4lgXxc6K4Q' +
'L5jnIb93sDOlXlwI6DzeLvT3ya4ctWqqFzQCLuUXfyMUgp9B6DUjE+YTZAWEfkgkXvg5YR5Lo6PLIbg5/6dXMCWs/xklrjdniI6B' +
'G8yW19/44I/FfAJ+6RANK0OZwW2MuP4ijAB/QTO0zPoHrZIIzkP2wmGL0I0NMmMRaATTTiBsr73dJaPsw+ISXXj/J3J8+vp5FrN8' +
'g4OfdbbldZMG/3FJZEOUYkO4YpPHaWX2Znpya4MU2+RoEiHHhxILhoNifDzobNHzLo1/5MJHGo+MHyETShqB+MsQXuap3ELxiq8Q' +
'Se6dLIhetyIK+bbf/dE3Ipbs5ExEMJYPsfikqF3Lv/9y6drvSiHY+WAltEH9eOkvDnambhSnaZ6qohIrv+bWXLBMlA1hGz9GE+rh' +
'41t86dM1uM/99+Tl9R/+8PnLo+oQ9xxoShE6mwQl5c79i/z2FGFVf+tiX+LO5dqsmpMHCZrYmCTX3yZgIRGy/9Rdh8KutAhluond' +
'H74mM4o2siCNoUjPnQ2JElFSggqKEVeqJy6LSEMeHApnz3P9BR2TgAXzpZ/es6kmYL0IIW8iKsESDF8LwMSBvTcNAgEu3CgWhR6d' +
'MWC3r3+1gFrMYNxhbtYTqhlA95YuBmofL66/QfLNazNjFgqpsO/2smtf9tJQSkA0DfAMffP81edHZ4RJReHRKXl58upzEUkYM38R' +
'MbJyY/jOjcukAOB9c/b4MNW4abANuryYs4hVHFR4P6OY0KfyPS97WdFisnQ9pxRblO+gqLutwXYQlnyWagVSoG4IUy6gOQwqy6pz' +
'kvbm7PRYjcq+aW9piijgmf6EnJ++JCfk5fUvzp8fH43Ji+c86OGmvULEKnaaR5gKKlI4np9BmU80GhbwCHItwvNbSlohFlzQahD6' +
'dLhJg9AbGHt7XIPw6XNIQIVa4c0iGoyKYR/65FE8fvLBDeIZ4qSV5ZLSxU5URYhs2/sWEUV36H1DGBGPZKiKI9p+EDj5FYE2jyuG' +
'5iqdz45ePdMEnOg2D7aWh88+2Mp9/3bxpXXRpXIG0hVfhno71QFuel2n7KgqY1M+lDIXgAyflkMsFUFfNrihlH8kAixBpJXK8q1j' +
'LVXXCzk+EiR9sGXtglEjm+tJZAjQY0f1HUDhQhKU+/9SjG43ZndgHnWhh9qww409pkQb7/Zdcvz5+ZvTl89/r5aXOpqwKIE6xlhr' +
'xQF18YqRxh/0jR74j6CmiGdRWV1/67CwOQa2I80nnTId3jKhvJ5qoHpjoJzhhRFaXAIWBgbpSU+PmTvDDEqpFERd6MEBY0sMvibA' +
'6UxDOyRORNPKVVBH0MEw15DMWXT9KxfCkWQfkifkSQ0hnSERKQvH5CXMiUXkU5yOTDrAfZu46OYtQQRrhEvy+vMXR2dNkF7T6aFk' +
'XGaO3CCJwrx8n8LU2WYiO2X1HvbJf2+jwlPOCn4Zv3MXhewLh7gg8t3/+B8qcCFlm2gQMDU5KH8gczoW8rHiO0XayliC1DoYUoUi' +
'yQGfxHbkLpLDBw+XIOZCDHnycP/B7iNyoPxvC+Dl2z/afbACzdmKHBAntJc+C5L2jCUnHnA0ySeXz53GQ+BCHjb3ectkDQ5YK2gE' +
'mZrYOmk8tBz5+i05IKZBnvF/nr4+IwekY5Bz+Gcf0q3DX1jPA1KDJGEEM9h9RF4evT4in50dvXrKdU7H1//tyxOwIX16dP7m6OnR' +
'GFKIYRFMcJf6g+66i7I9SOyU2Nd/67OIu+ChtTEU6j+QU7wwmDHS+CoMfahM1kRrfIjpXCIWUJBFaOC4PAqc5ycDyUF0gN2lRxM8' +
'7CKIBAR9Eepkrr8GFZcQBDxCISO8E0YG+SoMaGYlRQ0Feiy9fbv7FqCTUJ8Khw/wy9onb3dzj7nuYh8++eL5ydt/8XYX/4E2PH5P' +
'fsnvPBv1EqjuaLzdPT56+S9+7/T0ZbMtN/jl0et/cX58dgLxnQekyzdLNoPNag8s3J8O7K6AJ6T3c+g+XzY54CumU3CGcqjs+a3Y' +
'clyVyTvmM+bP02mLdzb1f8jf2NT/ET6HcdFTgsTLBYtAmcOAnEUOAkJMx8BYxBC0tBC0H6cA4Bh09Ckq31gQg/FZbveYrJgX2ugg' +
'isjiocyMgiJ+bEcstpmf+rU9wNSG4SKMUMeIyh+MySSRm/ghqErfnLw4yrZW+EtyrMryWkLf4AzvMJjfdBmg4ESOPm00r0jEkmUU' +
'kE66UfvkfdbGpv7vhaGvNARmhx0cHDyEC+sh+Zh0yJgo3wIA4VVamSCUIuo0dHPjx3bEWPAmfBtGnvPDhr3OBsGNeUzs9W46gdy0' +
'cp/+qGFf5j79EXx6WfFpGJzjx421cWn4WH7FB3w6OAiWngfr6ZlkTHxAd9Hl+hDm0/LJD35A1k/g78ccqx7jo0t4/SP++hJe/4i/' +
'fvbY33+gjLxcODRhxxQQqOEkRhzQBY7vThsfQJZ/FpGf/KQA4OYVAuPA3MeVwb98VvtEFJMMvTkFFewiXNqcX5tGaA0MKHHciKX6' +
'afRU3Y2pJ6tEwBHwwvDdDw8afPi2vUwSN5j95Cfit8fo4tBsfix+OutHQ+vR+SPAnLG5r3Txo627uHzUL3eRrA9sj/oL2cn6Mc6r' +
'JciNZZjGS5rM21DqwDTevhUvms20g8t8B5fYwY94u2ePzHa/2Mcz8Y734U4bfDs4tJO1AHdymYc3jPXuoNPCnhbhRcNsm6ZpdizD' +
'SZpIPBYsQvdrDvZ4SVdM5LFLIhqjZp27DOMWIDIdNJJ1C/5qPnrHx4VHl/DoR/BItBMrhD9r4YETT9v+qGbd6om6DOzXSdRAhASs' +
'Ig5zQn6IBTXfB/c/DCuW1B4tDMGcKvceXEbhyoULW7B1DdCm22GA8j+aSTxOE5spQeMOhpEcNABP8sjJ7izeEYANudTU4Z3D0J02' +
'gFsKp2SRRB8cHDxcBg6bgo/gQziSiyRqXsF/2+uDAsmBh/a6uY9vLw8KVAXfXiL1eA9UXfotj6V/kVFyWzYUr+Vd4drByI/BV4cq' +
'14e8r3z/eHVQyeqI8SQ74/vHyfoAPvkY/lNiesZAv2TTtwf9nkF8/9nBngX/fgpFTg/MfWXD3a/YSz5CI6VC0HFTIjxQRuxoHztC' +
'JMLaag2OXL7/9tGz3RS3OsbbJhSD3bM4GuIkuWkbWlr7/IkwcPv+s0dW2gxVBVnjxw8X64f76qvsK/5ORV0nohe6lSRrIKcfvH3L' +
'/3mmLgxv/wNsZJAYwPp29+1bg8SXMMbu22d4kNoxS97I0m8NC8u14n/5OWvbHqPRGbMTLOXq+28N338m3kFC/nPUgDwUhXKhGF3P' +
'aA97zYf7okHFt4BT75j6dcfqG1ZPVOXuiB4ggddbhFkHvpuGUQPW5R509t0nCpe17z5+LOqM2e0Jm7nBa5rM4V602xAf8CbEvXR3' +
'lW9gjWII7WucbDrVBk68untY4LN8D4XuKxqo3b/fBjaj5kMVhghgoJiP4vXjdt8AgvgovoQ/Ocl8FK9bHUNcE/Flq4NDhdEkbk/D' +
'6ITa84ZEtEYogOhOG2EbBbSDg4cR81z7oXiT3/iwjS/bqAHbFw1gh6L1QdheP4rXBokuD8L25aP40iBRdGC1B4/xQMVu0ICEJK/C' +
'i0eD5qP2cD/tXw/haG1El60oUsEarR9HkRFd5p8Z0eXjYrtW1g4NqFn3sBq5u+8Z1FfOrR5UffrFPxTFVB9WzpxGdkOAQYAAasGa' +
'xqBt7ZXHBgTAv1nAfJdptodl28PaDqOOeuA54JnkM1h7bcDF2cRNYJfp40t4/Kz5KL7czzpzYyDvlcu0rF6vfplsbbBLo8GTwfGr' +
'os1Vb4ejj632YNxtD5rlnR82H7UHVRApHQZRxbZIGtpW+ZziTuqWw9pw68AMP26w9swLL37yk3Qnm2OWbjyL7aUDOqSHH6fvx6y9' +
'An1HkEALkZiGvwfd78Nxg7Uxfw0+gtqmD8cPUxX/nmV0eiZWNH7Y3AKaylS7Y9mx1e6OO+1hNcxwP8uLAMZvK2jmYEneF3Bz4lH7' +
'3bPQ06HnZJ7SYBV9TPzfwwr6CcudzPkhmcz5KelWra64gkmv52yDD3zu3PZy7IWBbvaxrZs9p78j0xgORbHyZt1K+CGLbfXwpc+y' +
'k2dU7uB7yaxzNl9MCU72Ym0VRAjlfC8uCy+Lp7wIOdNkfQ3kBjVrW6wtY3FpGd32SE/Ccwe5eG3mCQpHvM1jWW2rAk6lqxJ9s9vU' +
'hrLP0JZ7rB15izk9aA/6xZX2Spdoe2i0h8CntIBK+/4z+FfwK2pnHeDNYEcgTC0mB+S//m/2H2TMWsSA8eR8GrQKPeft2wNgveCv' +
'Zwec8+LKOs5aukHjAlTLF22HrVybvXbXzDsDZx/g6zoG6bT7XPRKWBJyBdGY/IHPEgi+A0v7Ar6IUTTmEXA04pIDqIVE3y7oQnH1' +
'+6gxVB8/Q+YTlyo4Wjk5zg6/JY9gxrAHkr/NN3gmG0AXyTrPVj59fYaMpfgXG52nq6frRns4MjJYdNqW8uut8ay52zNNznKnuq63' +
'ijYnVXo9Ux6ClkvIIlKJBqU3Jowr1lC4kko8Dirs9pHKVXI127PcMy48ztwoXO5GzAE5MAYHxaV0liBZMkzUoxblSBjxgXCnQCc3' +
'rmmFeGDUoKKOPw38VLRjqSyIGHVoguiHqpQPUl3VD35AGm/ffnBwgE0Ae94+E7+eNZs4KqqDUf5rvH27i+2Mt892eROkkgpWqyy3' +
'ue8+6feR0+Zt2otlPG9crcccD0Bw9RtN47LwO8r/ftRpDx63e0ZyUXg+aFsjQadVwS1HDtMlZ9ojsghjFw4e1K56ja34R8jK5TRS' +
'ZkEhkEECeUY8selbfwXcMIK7eUWAizuI1vsE+LiD6BLUgECC/JUk1Psq0SaKauiN+FJ9JPvQMHv+qrmf587xCWBU4dHUC2nh2QNC' +
'koi6Xr4hmuIKH0duMCs8ij0az4szsfO3pRgEU6EXWrLzeVgcJZ6H9rsLuir2CnUPw6jUrYa54Ct1I/amvC7tfc7fvLs8h6TX5RFC' +
'L9FxLs0rMmkvitN/L7VNP+RbiLIV7NyD9w8E+aSOc7JiQfLCjROoU9d4yOn/Q0NcBM396qZh5LIg4V6dc0jk8NBIERAU0kBFXZ+F' +
'y6TBOzMGppiWosDGa39lUGOS6YhXT+jHdNxYHU4+noxXef0wnLhGrjUlj0n+MDYmLZr/ynHjxGrQtUEvjcnamIBCGgiDsz6g69Zk' +
'bRDn8oBetiapPpE460fO+rFz+ci5zOu22eypGyeNxdpYXBq5LsWd6awPJusW5Z1OLlv00iCedaB2KNWi5IB4FvlYgKHRWMB3TWjX' +
'WMCHzUfOZXPXAzai0yRjkmpkbZj4Y2f9KDGIDVOHjhNFKc55nC+jpMHXzqdrrw37sqBanPq4T41EwMTnqqSpF4ZRI9kdgJtbnHv2' +
'EW6kGMh//HD88HEjftIxP34IEsPD5uM4B7GpnxyDy0kjyDZNuX2DZjsJzyHqdtZotiOGfg6N3d//pPHxQeP3navu++bjxscf/L7T' +
'bO7OjIfth7i1oPFrpf8jxzS5/tqDuLDsIdwYr0HBHsbc3vP/kvduu5Fc2aHgu75iqw0pM8lgMm55YbJTQhaLJdFdRZZJltRtoiDs' +
'jNiZGarIiFRceFFVDcZnHg48wME82AczPhjAlv3QUB/0UxvzYGCe+Cf9BecTBmvte2QmWSV75mXasIoZlx17r7X2uu+1qgRyv8sR' +
'eQnVKIi353k6OEMjVorQHGgimIMNZ8l++gR9m0t2/3ugr0Nw1Yv3fV7YEXqJtbGSgkPOIJsxBw2gwDME6ih2iQKMQnfoaypPPs5E' +
'cYq/x1AlBMyhwgi2AmAxJUyf+oUoYg5PiNmsClpwv3XKrlVtAALnoaAywez+pwgSzf8KVsEdvMtVkdcQiEgqXoAAz6OtWIElRbm4' +
'XyG08NTm/c8kyqd4kA2jk/BFFSKE5G3Qga4+IeRtEo9aWZJ9T1sOgfMqo9Yp/CIX+XJaJHkLD1jU5agloIaHv45/qJM04eMzUsJR' +
'lyjJS3gaz4WPXIfEy/nIcyDfn8XwB++kOfIww5QWy7wYtf7Cm/q057ccfsEftf7Cjb1+ELQc4P7VAh5xvSiIWw4mbo9af8GG03AY' +
'wSuobo+UPeGAVC1meGEa4IUlLd+MIC/gvSPXWtJlXdBErfaC/yZHtFiyMlk2F+zjgnd99zMZUuQXep+RmGZ6xUMXuC6NFiPUIXH1' +
'Xbf3GACGM6/v900AhLFLvdAAgE/d2PMfAoDwEGgAzGY+CwFmC5YuWdUAQXQ3zYu5gsBRAj9rRk5ZnjWXH/DVBu5n5BpC5/jLcxuL' +
'ByOVLFYjrxvIpWvUd91ALx5AYq4/OAj9cGau3xt4MULEIIC+N9PrP5hNwyi01+8z2m+sHy9cJ2VeNJZf5FmSqdWfwy9yQd/UBW0u' +
'PhS4F7jWoBCUoNYf9OT6vZ4mAwULv2cAY2gAw6aFAfVmiDUFiyB2Z/7QpIXQcz2mYTFzI/eA2rA4YNHUgkV/RtmWzbDI57WGxQX+' +
'JE+Fb6kBjR5ff9gzSSFskkLflaAIDVAABDgsQgMUPRMUNl1Mh8O+OzVh0WNh4JqMwWe+54YP7wv0jJmwmAaua+8Lh0C/iawBmZgt' +
'8wzZHwfNU7a8/9csyTdukj6HRd/aJP21TeIq0PQNIlGQ6WvIeL4BGd8CTEhd5jNrw0RuiPxBbZi+2/NcDZgo7NNBg0jQq2ptGH5h' +
'kRdZKeBC64Lqexo2yXKFZ6QLBZ0TeYV8kydxEzwDDpADCzwHa+DRlHOgwaOgc2BAx9xCgQUdn3phz7XlidvzTXbqUrfvDTV0pgd0' +
'GB+Y0BGePQ2dIQ1ms8hiJybVKEiJFzWkZixLbhWUnt3/IUtuyTnLaAmJKk04DQV39W1m67sG+6GlOJSRzzXo/FCADlxWGnQCdnhR' +
'ws4PDdiFDVHkU3dosx/PdU3K8vsuNbfczF3fckOKO2xty0H+jdxxN2ABNqkMXdYadlVSaZ3kMqnu/wXWfTYtkzih2RrwDgS0Bjbw' +
'+ibwQNJDPsd1ck0179bAG2jghQp45ra0gGczLD/wXXtfulOX2vvS81yPaugN4yGlQVOToW5Dkxmwxr4sV8kb1gCfeNMAH1uuILM0' +
'ZgYPq6ElJ7k0b9nanSsknmdB0fdMKGKe1f0fyzJZahIMhwKKAUh+CcWBgGJgqgOBydz6FhBdGsS9yAJi6FGfmtu37w1RPVDbNz5g' +
'QxOIvPvBJnVw2/bdQI7iHUNpwjoxWiBMrimo+l/R9P6nqOJ3bFh6AnhDG5ZDE5ZgYDTosa8hOdSQPJCAHGpAmtQ4bKhVsR+5vYZa' +
'Ze9lz3WpqUqwYczBtl18Ksa4DXgRXbHmtkbVFOG4v0OMunVgscBxNKBI3sxtY78EdDwiBlZFUi41S8ADvQlYQS/lDRv+QnMPbN01' +
'CExtLq1/JDyduqg0CvyhFNUhKHEcBz7qK4CEEIW2wkJfocFfI2ZbnUNiDm1i9k0cxAezvo2DNdtGUbdJzA/jQI4BkwO4VnejFhR3' +
'g/Yf4CuiBTvCYyTqUU32LEqTVal5yDmFkldgRR+rOzbYhcUQ2iwktKRYlicVI6xiRWYw4r6Eek/zEF8aUz1TivU0C/Eb+pFPAe4W' +
'5btu6EUm1GNbA2D9OLKhvqYBKINiKx9+GAVywCYK7v/25clREwlrasSqSJZ5AUeJbV4OuihQv75po0LYLz17B/R6JirAbZAssTyf' +
'OrlgcXWOkr65EUKOkn7X2AbGLujavCiMg2GDF0Web/Oi0GWWXjGb9aODR0zcARV6heZFH4EROWATI6IQWQMlDTYGhSp4XIQ/PsGT' +
'H/zIhWjpElHelFi2dhEuHs3OFvmSLfdoAaEZreewiKUwrm1miEkhwgRuuTVG50nK+SSdlnUB9WtnSY4aYsl9UDwjtaCrJG7K7H6o' +
'sWtsOKk3DgDlEr0HescF4Bejq6P4RZ2Ouv2hhexo6DXUoAEVckYh2w/o0LDn9Ssa2Rij1chmw1mIFxasyEetcpXE7K5lWijo7vhQ' +
'XOLThqq0MEyZZ0nKk/Uvi/z6/l/yB5HADb8lLSoQW5hvXhU0xRAalrEiBU3wsHLJ81JLiZFSO44U2xtoge93+wILQ1MB7WnLJwB+' +
'WC0gG1NIgY91q0T+AB1tW10Ja4oUaPLeVKFBwG2TwOEK14fhQ3xG44PvDOgVzorC0LiKJY3h6BAYA/+cJQ+jhhudVL6DZ8CgrRFP' +
'nIGdEdFsgQfKoXt8SiHiWbEUsouh0qu2Sz2FoKGJoKFA0IGpkg0M/PQdMWxjxwztHaOAang6XBftd4kq5ST8GA+guMBRlRTITtR+' +
'4TbZv5P3fX18fv93J2aBxZH0Qc/yAlNyoSMj8ieHF82CYiao5dXgnU/S3GCIN3l6zaB6p96LDJMKyOT+9way1edMdHPbeY4VfPF8' +
'D8ziOsE25zSbQ4IuHDthZHb/b1BdoGTpNdQb0Dqf7yv/jMEMhd7tBaasG5jbcGgj1+aGB9T3ByZu+6wXWrhtcsNNHr2GGq5e4bg1' +
'4fYIghXo1lCMz+stOKXVkmYbdO3THAJAj2GDG+MhBO4iwfr4gRljgwEnrJcJ4AnLskC8gZaGWa7xARqFwEigtHDPUj+GWv8IgTMa' +
'KBmABokTGYVNk33gzxome2yb7KHXR93xw32MagyOHQXJdTbZm/anA/rhWBKOb8N9C4eoNuOJl1pmD+PJ5+b+dZ47QlCVeUoLLqVy' +
'qGkdwZm6FHCnENMLNGIMtAhnt28Y+gc9Ayf2NrHNfkXQGhHU7/U/dps0fJpKrxBKgwbWh0us7RtG6xD7O+TrsxfHp5Ovjl9ANYgz' +
'8mLynKffzHPwlizQop3SYgrhxuxHFD4LKF1SY4PkGqN0PC9HlD7TlSn3I1UfHSKNSqBNC5pFMJIQaODfBw5Hf6xTPhSUa6v5uWOM' +
'hRbyGKVwIab1j10RYYXZXp6fvHx+BprPGhWJoyY9H8/jkPv/nQQdeUY4y0HVxYMmWA8GvBmy3DtWzs54DJIXP9fcPt9bGuaMqBW+' +
'Xin8EQLmPhZQGDKsHkMF1P/HP/7+H/7HP/5v//ef/+f/8ud/+E9QAswAv7MGfQsoPKKrKvpjhf8lCZ5+anjye57eBEO9CaTTUKls' +
'ftfVinMPDCdjE/RsO2kWSuNf7gIlPtQumPq0z/49ikDOof7LbKPtuwF54PtPXutzyuTryZOT5ydP4ZTy/X87PTmakDZUvD35ZtKB' +
'CiNYPZS3lOcvwMdORZFVCGHDadf7P2RRQvevE55AB9ltrChzjmsIuuPJPKAEUDRk7aDc4Wd5QRfnXawlhUorjJGYYUsrKPSKGQAx' +
'HuKMmQqS87keX4whL0REyEdXLcz4Ice3qzQvk+u85bRojho9BPRjltxyHQefynLe/xwVTNGiGo/Vw9sxHq/HU8Wt1zBhFZmGr2Bm' +
'wVFx/0fwLOKDfwMPOq1IXCvlKEsgXjgTyIzSR+ocszymDNsaTpeJT4kI8Oiq9bJOy5wcp/c/w0FzsR6elAAuAgckQsVPQOKTOP+U' +
'wRn8usIch+WqLoyMC6x7B/kR8ls83Aqfuv+5osCCjqQ6AF+bUtQL7v+whF0J4XWwXXmZx5V8Q7nolrySVKBXCDi/TZZ5KaHIQ5rw' +
'PSzcev97SjA8hcyktf6eqPTkDT/jhnvKsGcqtFCBKsQRcF5ZGBAiwfiQOAssvimDhYC5BYWOIyfZDHxbCSxRGH64RPDExMxYaZJB' +
'efAEj+eJuTmw3GTJG49ARSxa0EJ8SYfeRletCyg5mEpHKY+8teAgZAJJfNywWdYJpO3iwvB8PPanFVNa1bd0adELr7EZ3f9BfI8H' +
'sEZXLRG0Qi2aE8kSuoYUwPvgDjSZvGY/YpUwSetYpVMkClPugMLiX0i5paxVDoEs/jGM+IyuWpfghlrm+CHYQnWJBjn3ZFxDgkwN' +
'u188JGtlECY69sAZ+Sm0w/lMNMrBMKP4hA59jK5az7gtAJvm6P7nGpDF1aCIsqXsD8Ktd72jOB/yVX8ih9D0/ucljsLfjhWE5XYT' +
'sYPRVeuYy2FyRKEmPANQ8gGHRGwFhJB4ClqLWF/fSJUQ49pAlcJfjsibyUqa0lduU2WvQZUFvAA7sF7imqRkhDSmGorBiQmpXSQ+' +
'Kb3FsFD+J7mETkZ6mV6oAAdLEQ8JNXMDAxPlEfSSpK9zdNU6hVLypvtzCzfhnDJBMY7l5zWlzEE0U+J9pigUCFjMUHzUctTBtmO3' +
'VU4uGHSjAhKNWXmd6HYy2MSHzPN0xXSp6E3EYjnqgMPNCpbQpVq7JNkF3+1fQ0F04Gamb2p9f0TAgDTeoALpz7XRKYlTSgNvDY8L' +
'0mkEihGuEs7XtpxWDfwdrwJMQaVJoAZgmRfX60v2XN5laAV1VQ2EmgBYd8CI6WiLFomXI4nTL7gEANMKdb7jb0SeY/A54QFQHbEF' +
'X7hOuNqccBZB2ihbdofuZx0xEWG8IdIFIOBbpxC+MEWlXD2IyyXjXG6aL6eUd4Ja0vvf0xE/7p1kVR7d/4TphQWLajQGYBfbbLgh' +
'1KTtAkyLOyhpSQQvAbaFYJZuj/ae2NCwqk7TtIOVcxfkBitPou9AUayYAVfXARB0CgoFsk3ewcbkYWpvR3n2fY2cmpJoUV8jJJQR' +
'YvE0iyBL0h7q53g7FbsrFEtZx1FMvmcy+c3sMVxjj5+8P/wEkyDXs7EjlQe8GksV8CrqJvFreRgAD7NBb43kmp3Cue/Vlfv6UF97' +
'yspovLryXuPRdnG8/OLbs/OnVs7lG1rxLAZuAP0Gf5LJj3W6OeXy+f0/LxPI5UzvfypLoCS9C820Szh9N2qVkIHOFfhIKOlBL+I+' +
'dCiwB7YDFd5dkaiZsmwUutq5AL2IDN9rhMzkGy7/N6VIXoI+gB2zkiK3+6kRn8xSFi3QzYNc8nBjJzW1jgO1kGl+gxYR5PyL+Kpc' +
'UP9g5mJim17QbOa3zNxLWFMwdHgNeO6f65lOrrKieo1PKO89EedQSGnONqdCctUcEnpTWkB/MakAp+IdIyNS4KKi0rUQaX/bAEPD' +
'Yuqz2Sxgrpq6J6YOoWU1dZ6T8ibLozfgWzG8QLCx1SoknVzAVZHKtyWx8ZyiQBBKmM5utNKyAvchotLZPWohPHDHFxKIdQQOnqNY' +
'S8UVSZfWFticisnDXcqE0B5FlZNozbr3yKxFSqSaNQtmGvyhBH/okBXYiWVj4tc8yY1P+xiLrqH6Tc7zW7o5OfBY6bxFfovFbaFu' +
'blTpKQ96D01Zp16IKQfM17sXYg2SYKZ5vmzMF7ZyXNA5Xd/QTws6t6JcZspeY0uHahdLkoFChbz6HC3FjjfiJu7mXRw2cNEb+L6F' +
'C3eqd/FQ4sI3d/HBRnrKYxotdGb3Gf7EaNG/bE61k3tFWRDlkmLtEc1RvYcp6cCN6OzAov+ZQouveFDP3siB3seAsJTG7NvRoMmY' +
'qiK/3syeMPi/Fp808+C+SlCsp3lZYmNFVAF0rMNAzUbuJFzamxfly0WF1qIGclGYH2BGJk1Whf49vecvxAVycf9HsJHoloy0ixxc' +
'HqAkFxQ0XKjzs+ARVtWoc9lgwf5Qr/JNVkdvUvA4mAtV6XamBOmrhUoBYq/TV1wYQ7B4zEy4z7ifj1OokQQK/UZ1TAt+ka/u/7Bk' +
'tCTPaFbRTclLnr0BVftSJVihSg4JCA6uwyofLGGDvgmc5BpAQ6pFkd8c5XVWjQKb+/hsOvO3UsRAQmpgQco15JVvQWfoa/Ck4MfW' +
'4kvZOJNpUi7zLVldE3EUg2c95A5WoKx5haQUM5QKZiR0DcxdvGIgLs3lDWkv2spcA7WL+31Lk/D16oYb2e4SSDXWO/gF/02+qdMI' +
'Atgbcga5jiEfBKubXmNmHCgdqHBAIfSiRptaKksGndNb1vpw9hpwh3Q2AtFjIK7X03u5b7BaE4de1zNIPE8iI2wLvx5KEePqB4og' +
'yXobflFpXhZcoMo0Z2OlZXRXLdgjQtIk00DJkt7QWu3QWK1nINJerdszEYsJHwZieQJInJO/rO//+OM6Xrn6csJFvmbMWPheZIhw' +
'Q97gXgbNLuhyyYomZoVjf9NiQ4VZk3n5xpbE/ASTeVm5JNbSff8/In1T9lvW547EBbQr6I8bzpr1P4gJ9kjK5bjNBw2KWj7GDHu9' +
'h7lh78N1Mamv2DvKM1hhbwuNQVrBL0nRBO0uMuJlhoK3IYxmpcc0FLy+qeCBv+8h/S50e1sUvP5jdKpNhB6m0q7ZOhg6NtjONtrs' +
'HvwiiFVFIryvMu1OXIBmrwndoC+K/JI1saNd2TrVa02zDwfug+JH5fiaaoiiJ1CsAEADtwkgybR8i6DWcsJ+Ub5puaRJNksy8xCG' +
'VJe5DxliHPK+DSuugj7LwTqWIZyNoALnkNi7EPLT1tuB+6DWrRLTNrG+vjSG+r61BfuWfmoQl2HibQek1NL7vyxpSvShz8nZ85MX' +
'L89G6xmkKkGKCq8X49UKuWuXQR/XujTYKYBw70dWl2ZqNvLev+YXBU74B8l6hpxI/siVo7hgCbpl4UOsHGGxxX9erugcPIVLmB4z' +
'XE2Dvmtu/7RqOXLKo1YKVVqgI9ZHGBYDqW/3bLwFmtI/ihHwhW+JVK+xgr1VXrIkzrN1nhAz8lLffBSsXHPPM16GfUkLLom4lwjm' +
'HC1ogZkb6O/XalxoAFRMy4TpDa3YGuOI/K2MY8jToLLRwN8iigKT3D8IfOKDxvEAdH7sgWO56RCBvD1++VGQcZ1ecgIIxUMmOnjM' +
'c1R4NesQjmaM86xlaFr8wgRcAbu9SYpBbDuuDL34QDCQrQbu0GIgBs+QtvyHUiMq57Yo36OrPG06ahiZiKuPAjPYJNkHTcmOTsOH' +
'/Tdh6DYFvL3BtcQfPCbxYzaQsO0ebLQ53A+U+OKg0wfAdgMDVi1sH8xUZTMGQXOZTSKYH+fNmgGz24imybTWrtdjeeWh9KWJiavQ' +
'JnyOGvCaQ214FrFiJBIEWIJxImxGsWkL+AP/oS0Q05vsI1ixF0pe3G+YStvswg/ZAgoCj/Hkgs4zWuRv1gznOCfneO/+/3rzCGR7' +
'QrjNkiVRda6y+z8VcRLlI6GAKKm2GaihZwIVTWsNUj3JD9ZMvGF3sz/wwHYpbd0GW03TD4b1Wq499HCh2XwPsbam6UGTjmROnlCQ' +
'5A/Cm5tq84Jec7svzkkNhlSB1lp9a8c3Gc8VhBKTZFoXFJx7GZsXho+yHzxI0ZBSkZcfYf774QZpiAb/B6jRkqiHts7hfzDcTRUb' +
'uRH3vmP8dGTyZpn5ATrD5PJ88s3xxcXkhQ28Jc/HnCUp3ZTASckG9JF2387e1IwMhU6+bNqOKuCqwrwPZmIaBuWIDLctCbKTrrmz' +
'1l4SruYDMi97rrUpG2IJasNpqTT8CK+2u9Gn7VmO+u0y6aN5nZUpObk8P3ny6vKMHP/26Pmri5NvzlSCJDZeV+mRE5E6IVLzOMsq' +
'ePYi5jWKlMg1AUbu/w3cjY/lRTpb0yK5+wVEKCYDQ7g8yTOZ26uTG/EKdBFFFbB9w+gqzyZVVZxlXyfV/m+SNO1gd5RJSQJDHGOV' +
'owoct+uzbytp6Ci+jYhF1u1optPhGdI/1Al2851j0UPodw4qJO/sqpas8jy/PZ68PDv9bnJ5eS5yPUVkHlMtcvKSFTgfI4XJhWpT' +
'BTaTlu0GZFYaz4FZiXfQktv1eq7KxiDstipkmgtG2EdXLQyqq6xI+FCp9o/ICdLpO5jrmcQ8S5CnlPxQQ49P4RKDFBgoE5WVfDSZ' +
'yIKhbsiKpOmSGjFutSpfrwoUHW7AwLDwvAxyQwXLaFFHMlVrS34pD0nLdEgei245rbU8s23Zj7qul06FhIUFzbQUEUIeXbWeisAB' +
'LVWUGLLclFQXiax2SinPEFmaWSOq4Y+dTIchXyAJPLAvci39ZjZnQcs5pgNRMsMHtTfIkWlouGdM5ned8DxDgypEsNZMUdSRWpM8' +
'ZCBWaYnLzXmkvFTZRhCKqCmQBitzGS5t8co+JtXK/mVYC7rEhqzYqww2HZA7FTVgi6Ke0kJ69i0CFCHN0VXrpGgksuk0SE2F3DUB' +
'SZAyjw1arlS5mc4m94OiPBFhxNxmyMcTkcXcpgYMI8oo4ohTeylikKbBblD81gxnHuAbXUm1yQzrtfwmzSNx0Aj+wx8i1zkU9MWw' +
'HRZdVWsTlCE+wwNliCeMdanWMzJS1splDp6UsrKnCONQpdB1agoyRH8Dq+7Rqrj/qcTcKvExGbuCVdFrSr7BEhUmBMH0h2IqEKEa' +
'kU0ETVa4uYQRz4lxKWGGESPgECyZ2fUEzI/E7BpyAXl2H+Nd1EW2WrEx0V1Nn0doROYepoFrIuubDFzsT0KrvIhzA2Q8G8BGO/T6' +
'Az4iE3tlTAPzFKu8yHIjmtFay/bOTV7E+QSvFTi9/9esLpH5zKE5i8ELtGsfcFH/aBqXJivYnF+O6aBrebxZvdxCZMo1PrqCsNb9' +
'z4ZLvAU58mu0vMSnxHYpuFsLimN+6FmEhrMZE/dN/7LeuIgzPFNkuEe5k8ghc5aKU2yWwwjyuNkPNT9IIk8kKNepwWCl31TSSE/T' +
'yEZHqDp00TiQ0ICj9isqpldCeUnWkE6QR5pVVItemwehGvAQwZuOOCR6rrN9hY40+1MUG+JQ7lRG7r4ku8PPzPRXwjKRKcsTpaU4' +
'LsiSYpcggz6Fv2p01Xpy/4dMMCXlr5Ip2divEikVvRhLMfBGGSyXpBwsgvCB1UlVsOW0tGdEc7NMKmTCWcK/Yln3kgaE+Y5qHirV' +
'LzDn2wIVT6ZuOguyh1J1bYN6dNX6yrSJXwmbGFJ2m0axOnvxgHmM3+YgNVGQi+TcZ1otEMnBcj0C9loyILJDg56ECOB705EmmcNr' +
'jOJZlPs/iU5oP9Qy030G9cGV+6SGQKvA9+NIhixcnhe7noZ7o9Jw6djU0K9ujFRc2nlLbrq0qgrMw6WYh8svYBIuNZJw93fIEct4' +
'LdcRLCPLr5U7eUZLxpsOJhGPXwc+qjV5CXqxTLnl/U4LBoXl6xTPMEPF1iKi/AfQuO/iyKUjIs3Ymy+iCfa9J5GYAowTJzNWyADD' +
'NSuQRNpgLNfQIFVZtTCWzHWK0gTrsnPLqHRUIVg8MAek3+mSGfbtxCd549oc7Looh8afLMql4iDkN56pS3FG/Cuip6FDsFwwdKrM' +
'cXuskhJsTpae200tyzzdT2tdXfbi6Pj0WKU6C4fC+fHphJwen522lDsNzg3Br3zFz1lPsWrPEjwSUKOP172c5lgEKXBDt1HyVZT0' +
'ghr1vGpsyKvGstSsF1LW2WhGU0Av+AZG6Lm/HbXiugT3NS4Rv+e5ASaAsigftYo6Y8JHxuf/8nxyMiFPz8jL+78/h38vzp6rlUzh' +
'8KdaiT/13F5PraQfe9OQqZV4fVEMxarXGRor8ak7M1aiz3PWqsgNLgTS0DasBAog+nol5YKlKR/sHEIY5qKePT87P764bOBlhr1j' +
'1XLcvh/gAXiBmNDruTONGM8VpX3WKthJxASej6jjy4ESY+xgE2IGfDng+5ylCcaNFHYCr+fGak1wsq61cSHYUvarVy+On59dqAWV' +
'iyLPl5rS+i4N+npBsjykWFDP9bE8g7Gg2Swa6gV51OXliPWCMDNubUECP+UqL+zVxG7fwpCY3jIpq5Fnruvy+AU49C4mv3l1PtHr' +
'kfnRmt6QdPl6POpScz3UDb1GrVyR+yzpzXWHvMCeoDeRCr1t5/BoubEer+8OsZoWXw/et9BzenxGLu//7q9enZyRo69ffXN2caYW' +
'U9Aku4uS6k4THPV838DPwI29WK/Hd0OXbiyQJgkONsBQrSeasYPNnMATCIIpmOjpudTr6+XUcZzazODp8cXx+eUZOZqcvzi+OHmh' +
'FgPtTwq9dYLYC7GeJl8JlHHGvSI4Qej2sQaWgRlR0UqsJAigRN+Hc4KSZrGJl0jU6uQLgTbHmhEE5oImr87Pzifkq+eTo5OJ5mu0' +
'LnKD0NzQG/pTjZjAcz2LE/Rxj6rl+NPZbGhsHCBEfEGw6P6WjeOJ1WTo2lVoCUWlPL6aJGJRQaM3FmKOJt8cn59yNnB+cnFprCUq' +
'7kqeM1lJeWHJm6Hn+9Sksr4721gKSVMZC321mOlWKgsUG6AFT0DWS+qLj/IlQTEaS+bc/6fTy8npGXl6dkG+mXw1ef7qxbHB1m7o' +
'cqXXM/VmuM/lrvH6LjPX02DTtD/jpabVenzXM+Qnnc3ijVyg/wCb7nu+qxlBwVi8ka198+r50f3/ckZOTp8BujSSrnNIr8o1a2Pu' +
'wNWiFOocYwFoxdo817M3kMh11aytjztAbiA6Dd1NG4iviS2nrLA4W+gGuEX5gvC+haKT519PLsiz568uX01OL03kvLlLypRmcanl' +
'zjTgpRvEYnz/IDS2z9ALeRl4TXHxwKQ4jwaiIopYzCzAIujNxYQCQYxWC0xxVOhhvh/q1URpXsf29uHFGo5+9+T4XG+cuymOIhbh' +
'u0OfmWpaD0WZUtN8N9pYmF2paW4/MBcRDzYLz4Ptu2YoqjluU9UmX509PSZPJxfkOSDl/HSi8QI2fGzIztBzUdcSOBk8KjvFsS2J' +
'k9id+syUnQfRQ8oNHrEsMovGfJfTLF+OeMJa0fnxySlGhL46fq4lJ0+4ljLTpyY363uRzc14HWK1jqEXhzNq7v7ADQ/07vdmvRn7' +
'GNY89LWgwbvm/C8m30yAK5+9Op88NfWYa5oZJkAQe9QSl55ri8tBU1yKo2daXPbcgYGMiKIesGW3p4xeW4Tlu+KDgh0XtCy1wOyb' +
'Kzo7OgbG/PL87Nmr06caJ3nEsL6QFJh+38RK4A1NrHiizcN2TUa+L2SMPIOxLmP4iqb1dNrYK74Q2WLL50VDNftq8vz+b357MgFe' +
'fHJ6cqmxM6cpvTW0sp7roURUGz8IXJPCXFsrmwbDocW9fNdcC/OmDDOC1ihMCphNO3/g+sbOx1ivLf4vLo9BXz578YTXqBEsjJZV' +
'qjeLR22F2QXZZxoAgc3D1OEQvRTKCykKPUYUj92yWZqWZuwOTO2/4mrZupQ8f3X/X04nF+Tl8fnTk6cGDyvqJNNixWU+NyiVIhN5' +
'gcmRY3e4sT6Q4sg+9UwlczZk3oZdE2xezQCgaTDjxGZdT09eHJ9egLD/5uzkqSHo8fykZMJuz9gmXs8mrb7r2dtEZXlIfERuGBoy' +
'RSbjr5NWsJW0oDS2oYqVC1rYsvHJyZPnJ2eXx0cQkj+anOqNgm1wCr1TvMid+aacd3m5crWcwJ09JFNAJpnLkXmJ6/bLRox4riVP' +
'pnne0JHv//YVOTp+fnxxaer65vkByY5FBXHBjkOPmsrXDNSvhwgrCKBZgElYfSUbTcLqb9NXvMgLDftFPmDJekh9BEl/+uqb41O9' +
'RZZwaIObdXLP+7PewNjz3iyITaRwG9NgX6yHDR8kjfX9gzA2FzNTNGYuprdZQEYeRTVjm+YlLcqnE/L8lSatDJIsG0alG1sqi3vg' +
'Tk3yAkfZ7CG0eKE3MBjxrDdzt+yWcKNV6VI3MoR9XJtWpd+z3DIgG8FZ9mJybtjIbFUyw6oMfIrzE+vxvSgIbCFpqcV+P+rHJv8K' +
'AzecPS4k3V8sI6VYmVygYJkY8n5B66xisenFdE0TGTo5GTp+2BQtlDHL4vcGnm/6/rzZcLOz7GCLF/MB2bLZ9P/q+PnxyfmEHKOi' +
'rKV/SqPE0PvdqT8zsTTwvaBviv/Ys6TM0I0Zs6RMQHtaN2PubDCjDziZmhuo7/vB8BHj/+x8cv+fQdQ8PSPCxNRMml4bWn8fhLxm' +
'BkNh5W03K/uxiaWHzMqNHqZ1w3JoGZY4O2stxy9OLu//FjLsOEsgR18fn0wMbg1NLE2h43qhbZcx33/AfT51pyzqmTqNNzTsMhax' +
'2cz7cJ1m6E4NxazKl9N1srNczy9OTDfNicG5eRlb5aqdmq5AJhyn21y1jA5di2szdxZoV+BsOJ1udGq421VO21cLbUBtBwC6MM74' +
'9jH4Ane6C0EauD1TkLpuYArSeJ3cvAHWMZXkNnX7bt8gtyHt9zaRmzBsaLmwvYD8c4YXELMPsQ0l9HUkY+I6ZMrK6gIyI/nPaMGi' +
'N6s8yaqXC0guGxMP2xq/mJycnWO8DJo9T1PItsHug1kN1UjjZJlkdSJDQSVLWVSx2B4D3+atEbFmU0HxHGdB2pjeUbKCoBWc5AW5' +
'/ydIxoKW09c8ZQKjXXQFiRmQIpjPCzgQ2pFfhGU8Z9AF0p5xxltDQpYh9m67/73IgIRUvSQlbezeeP8TVLOLWY1ZgrQz4v9i8mNV' +
'JNMaU4+uKQ+35eTi1cvj88k5ZhtCuFDMEeKisMYZZExif2XI8diXwT++BvyQGB/KZGEC5c6+2SKYZexZXiDwsOyQaL7JA2xXbdXC' +
'2nOM9p6rzrt3XmfP63zGn+umLJtXi9dWT09sWHphYof3DG+gXbR1N0ZvPADfcjzn4OCAN082R1x/2brdefeuMZjjOc3hjY6o1suy' +
'C3p+k7H4aMGbRr/FIp3iDD6/xRvxwj2e1MlvHkrihDfJmPfDvHJfQ0fOFF8hY1GxCULK/OlFvrqkUzLGpB+QjCktqwt9tcVjzHk2' +
'S+ZmctaTs4sLcv7q4mvSplNK/vx//BNe6oxELbJSptHJ4mQYZJ4m0YLnUGHi6lKdQZlSTNDdhxyRLnlJ40LkW/BQMxRp4ePx2DDL' +
'FvVSjdYlzyC9rcQEJ0X8DknmNU15RknJDxyqnaXCurCE72Dm372Y/JaMCWRM47UXJ6cnZ6fias+8aj3NwVjU5eJJXpZ4rJqMSejg' +
'Jei4nWfyoqsvms8Gh9g29hiacN//seSHlmKRG1blkG8M/y0JP8sEG6p0cLFQcQzqGGNNWajH3Blh4V1RLTCvaFI6nNFAEH+aOxIp' +
'kM2YVxQr90HtSH7kHAtOyC/ASMa5eMIT53ipRmg5kBcEVkHO63LRtXb4rGDl4nkyYxU08MUNKIj9LcwphWzpcuQ6wNSOYFoj18Eb' +
'T3ByI9eBvt7Q/XfkOkWdwRVINn8GjXnxUrl4Ak3X+BD8wfd2H3KaJVXyI1OzKAtdAS0fN2Yo8i7KIoJm6CDr8hkpiwg6oufT71lU' +
'tXij9zP80X3D7sp23llP73iD34D/JbN2Uj6DPC/89tWb150Oya/evN7APvhtxwV+w/+HMyKiV7aAXS6ZQyrmTcZkbR1md+OXAojQ' +
'QhmamFvNkjuyZfPC7qsM9VM6TqPb8mdwVbZchj7LxrQWX7jkS9Je8H7LS7Pf8sYezNAvWvd2hjUB8U+EGCox0RmlRzkivDgg5JKU' +
'cjPf/xOXQSCWsFJrDVshqXl+KctqAFxekxmLFnlNkK5zzDkpVbbXknOKEutlplB8N6My30kl/SsGAfk5cIzh+LuTpxfjK8yyg+qY' +
'9QrzwGZ1AYddW9cYtmrxSpLwGxshthJelLRIeCu1Fq/mBYUPocqrLPgI+WSiADr8yf+ZM/6BvKhq8Ce3ykQk/PLDNpCvr8A2eXn8' +
'/P6/Hl+MUIYL5popWBKxLkxSFEpD4Lr8tEyLrnJISeNZqlB2lJc2hbq12I6kFUEyKzbGtPrv8fqNoDm0nFZa/8iLhlYJX2KOdYmB' +
'l8gZ+8aEzeYaHzxlaDUq5vx9nUA9khY228I8NPmVwPjK0dnFi7Pn93/31cnRR33I1x8SiW+4trqMUQ1tqa4O65+8PJ+cgory9BhC' +
'Zx+HD/lNZMny3KrIgYTEyji5TjLaErL7xe8uvz45+u7V6fOzo9989/z4m+Pn48AVEun58VfHp08n57+z7wME+QMAmubbvrprrmLt' +
'Cy7qBBREfCrS8ii0bcMkUA0JkRKXlKruOYug7jOmu8bYGCBNprIE6ojwJNKlLAS+CS0gh/ljuoU5wZH0swP9EJ6mS+//NF8bEOqf' +
'QT4iPAavVwXNSsy7xOp75qM+PIoncPBWnJSQMJaJs+CrPK2Tgs+BK/+2Xi24iMDVt5PzUwnr3hqmjLuDno0m4xZMfQOS7KHdw4Y8' +
'frVqd94K8ff2/aHN1tYlWRJ33pL8Kolfj91DEERaDJENcvbVapOEhW9+sGz9gAltka1JzIUrTHajdIUHHNfpddByqhgvXd/DcyMS' +
'UVrAqD2Ke3GTFFbLh5RMLATNtZxk1v60XnXks6aYtFdXsLiOmF5cWS8dhLg0CurlbrtewcTfvXM7h+S94ypZuaf+h4e4kpLskpJe' +
'M5ICFydtWyXcz+g1w+J/HeNNWFjA9eRyv0zzildspteQLypMWJAqwMIwczKP8xGJ739Cs7ZimHkPRneEGZb8GA5kgkrVOyrw9FPN' +
'i2lTaUKClJa8HLsVrPKkJFB1H+1LGAuf5AXiIUO3wJ3WhcLiVFq1c2jkAc9wFjkSQ+6DZgBDGOZcx9EMyeEGa+mImZf7onyJtvhz' +
'cRBQHPXjWfJRXuDxeVNBd6QOjKx6X2jXKyzND6mvCfIm3gdjxdIk5uVhsjdJNueI6pILMH5ySFnPMJ0/W9AR4V1Tcv7MRZUXdM7w' +
'ZOEZRzLNqmSewxLhF55/5AyHMyc8nQJY7fCze/ygX5ISD6cCdREoLGCJ00S9B7skQmY4K3iCbgP2yPv00TUYp8TEaeDv/FBllC/h' +
'INOfVvzEAZzE0kW9BdJolVxrs+ti8s3xd785/h2YmJhSvgeSdQ+WuHfttQ6J+t/+jrXwffHZvDm0anBxfvbs5PnxxYbRoXNMkrJy' +
'79qHL+zvQCK03AaN97+7eH52ecHNs2tOufguGZOsTtNDY3pXfBrv4LpDtv14LT9AIzhz85KPB2bhoV5omldgEtdwupyWwEsTqKmd' +
'lGSe5lMuStEuTplyRtFr9jynMQPrXjrO6DUDDbsQsxVWPb1mEzREDeEAVv+Tu5O4bfIfUUQ6SStWWDWk5QNQOXo8HicxyIYr9/W7' +
'dxwopmgAh8PayDIxvjH0jX7i5vGhUbjAap7SitoG5vXIc9D9J4xD9P2N3KYHZuQ5luNl5DnKxTbycNsicwfGwcqRkmYO8ADxW9td' +
'/HnttBldicYqrx3DXTO6kkdwX/MXhKdmJB52pJdGF9HGxypo8YE3TuIRYjOmSXr3nJbVqNXSPyaVtI25GR062gVRilvS98DKUeAA' +
'lcSTavSUVqyb5Tftjm1E4yoFnbbBMazke5ZEb8ZS9p8m0Rt+25B33JEM/3GigtGq8SH89qiBR+cTvevhCyP4j/DzfTEOvsRrrZYj' +
'2Ojo6rU9X2tjwdGJtlH0XO7fzz+Xf11Zz782Jr/6ctXF+bdbgnu2dtvW07teB+UxuH1z7lpCowiO24EW0TY5Uwf4ORyuoFUunFTK' +
'sWW7RjO6Khc5blSbrBEy15IyOYHjf/kFTenqL/Fkg+ybrklJh8ZOsH7p4fnWUH+tbRFDE6xXApV8s6z5YqQDY33fWP4Vdbmzxi5M' +
'jqKfA3UJmIYxrNh5a+Py6x8wMH/QHlnuW/FvN4n59f0dAhY8bzcgawdAqSJQyBx+4HKmHZUoNKWiAd2heNEDuQmM0zOxdM8V3A4h' +
'SDpAb1QEKFDW/0oWKPgVEBwKTaHCKs6CvOS8zgQ7+XJVsOsLpriLfE4tyeI95g9+WzMi9ddRSpNl4+7EuD+p+E2DUVnOU31Xcq6G' +
'I9V+wBjC8qvKjZKvztkNLWLU0o9w37S3MICtnKELoHz4bnfTlzrv3rkb5/Hb1f8nk/jtatMMJtX/2x+fVPq7UsZo/eMTQt4L1gkV' +
'LqilgzGpVJKGcgcdIhZKDaSkPaXRG7C1TP4JTdSSshLzKrVRJicuTTPg9VVxx9mqpWmXrDqp2LJtapEO+cuLs9NuCe3/5snsri22' +
'6Nvrke9wUIwsiDjyeyP5x/uOcOnawmiDCOLNOMBWXiFcO5vnJ/XntbmJt/Bz7yNaRYs267wF3qQMQVTwSz4gabPb7gjtOzAFrmmc' +
'd0bCbYp6PONPc2YChw55PDI+yvPVBWMZBKHeG/rkkhVzdnwLXjnYBpImHkEGjpnm0zHX9QA3/DeubkWLkrUtOMw34Knz7t2v4P1f' +
'gcGslv5efBaGI+/ekU8nRUHvukmJ/7bhcldNyZzTLC/aMK9k7B4mv7bMgsNkd1e4I1AFr/KCxWNrqKtEo/NT/gB+nf8pUCtsKqZp' +
'Y8mW401DJJ+OxxaxKG+IeGtSjdtLtvz88yVbiu0q/1rbmofakdI25mM9B36HL3DcDjEmpLQ+qRfy952kIwe11/ReLkBTDIyCeO4Q' +
'++IHzN9mrhpsGD4ab16Lfsd6JWZpRcf44p41DwVzfOILV0EaFa7dMV7eBkKlIEG0+gv1q6N1qPHGx7eixFbYcNRmNPntWnz7gREO' +
'0Rtn6ni/bo7XjHc3B3gv5mpjDyFpLMNCZucteRCb4m2ykWTH22lUWxRyWvBf4FI3UJDmpvvdd9P4BbAkmCoZb2VPh6ZP85p9payH' +
'KGW0AFs6r6u2sqs7h2s29mGDveFu38LoTTaznWGit1L4ddRZ82Jk5oqgfwaVPMvAN8DyCSEPiW0yblgdh6KS25rTSpZYKUUCQNP3' +
'gqsX/l2I37ICDMNPx+MWVBebJRmLW52tcwHbjoyNFw+tAZH3H2dVkbDyQ4eUEx9bbyNAmnqC0Ee4e5B3ScxFXLxCzyfXVKA8z/1P' +
'UBWB/E/erdmVDX2ciBcoRIB1n1CCmtrJDzWrmTbtYBsqcmqIwhuaABpVJozrkAPX3WtrvO5pfHNZb5JjySpJscqy6bzVjwgpqwkd' +
'HMz4UQkJukrBUKmF5BeZFRs9Ug75kfFuyOi65PS6KqiRp6HTLwTNyDSoa/qjcArLchMWxOhqld4p/0BMK8q3JHIM91CbvfCjyQO9' +
'wwYf8w4NJuwBzLTpODaTbA5N02/cSLFR5t9YptccKvNqbCTXEFKvjCiIitpvyj2wjadxq3Vo2k6wONP0UjqSZcqJq7ZBN5aMyTKx' +
'xuFhMzsFvrFmQ40D5EArmYyT64QPIx8H9UOd1yM5waeALuCBYgfDz0+NmI9B8WY8Bx7rIoI7HZXHZ+4DI7RjPrtxHEUfnY6VCPjQ' +
'eMY7m+fWEJadDTmFa0GojW8aCWYPZA8e2m7/EllTRJervKOrycVUZPkg9JvpifYC7Gw1lJlfbpmx/eiGPDYyaq5erIbPZmN24qbk' +
'Q5F3iOkEUGsp5SEPQi62rX1Eril04JTfYEteh1N8WUaCgFksGQQiwHECldtrkGEY3dCfhwlCVUVIFIHaurRYEpXEqMqSAjCl9ZnX' +
'EBdKk+UUOR8Vd1f3fypFA+EOpqAAau7/KNkhAZdqBr4gXgpfhJYIdFgU40CWKAob3iZHeIBEWVMzC3Sd0rmiKRCqSDyFqyrdco0G' +
'NyNeD8eJFHOS+NAj8vCInPOBENIOQRxT+wqBK+CleiV0HJUyMEuK5XqyD1dwdNrTmkeRUyt4G/mAbHsuHY7Vtm1AfN3wN37ZuDC6' +
'et15ICKdzNpmFKXTcEmOQXKgOY7A2fpt4ZP8snnl8a9boZZO03HZ+L6eXBdlHlS9gQfM17pc5slbQiuJFsDb5Eolh4ChJKuMFuC4' +
'MJYfLaCuUcdISo0WcrjyBlCppi7HwxmotIEbNaBYUHmjRpQpreWN4Do6/AodllJW0ZEqGAri6/7f0gp0jDl0kWuDpwkLO5I+WeQF' +
'LTtkl+9SdNjK0rCEJljxEkRgXdI471pcCVgXFnglOXl6MiFxzscoWDmHUlttJck7I+jQM8sTssi/Rx4AoV/0AkPtN5jfP5ElS+he' +
'Bn14gWPxoXiSjKl9QpJCfwEz5EOJWIKMAZNfYRmj+3/5lZiliKywDKviNtggQiOjZJnMRSpOt6nPI27UQiB1gzucWp2m7mI/uVGC' +
'GqpNB7DbvPiF27HUn+Z9GJSlJUMT3fo6H82az3gMu/7uoiraHcNjs0ziccZu0FAC7WyZxOBa+zqvi7LtOvh/wqNhTgUem3Plmmtu' +
'79fBZKlqGlIwt09NQl57+DX5/HOOp8amMB8SXNj6yNpDYjtE60nbUn/j6cPmQQFTy0BBWwr5CeIWmhlnFS+wKdVBqQCSfeJq/a+j' +
'SMdGunb3g4/N0kY3iyDjBcdzrCztzYqZETIQnzD12+0fke84rtPI+374O9ZqbL354Y/JVRnfM1aG5hdU3DRc4FCNDDIDcuUM35ga' +
'wHG4Ky32zrotJZ12G+KiG1zRtvkFQVGM2qLrDs1oZazbsWAMn/JYLT5nmt9j7u7gP/BJHc1VOclZMo7zCMs5wnY75gXjcEO0YOAk' +
'W9VVSz2eP/A49ENrvJLM2lnSIVnSvaZpzcZrPoc86ZB8612x1/GcS3HOJw/7XEK6hRFE42Ybk+fgwtm1dfH9pox1iaKVk2iPuWFH' +
'rTYYUcr/hMCDmoE2Prrbo/MqvO5/uRbxTiDKbQbldSRfbYlVV13sfGn8MGP9xghIQCJG8fnnckn400wIlKT2WIJAc5lJ9MZ6SNKW' +
'TXSS5BrpDmlO46+srAEdkRDxol8Uk2jBCK1NMQkMSXz+OXkwIsGFlvw9vhL+6ceiE+qN7qouF+0meTVjFU7S6aBrWF3zX6PIUr+9' +
'1523xPg1Np48JMYP4YlIZiYHxO9xFtMZj8d+hxhXwDXDvbcWE1rno+YoEGJ0HWvhe15Hx1y2uV7NuMksKcpKLaQ7S7L4JIvZrVaz' +
'jfNpn366OhQ6tPgGvv7F2O005o3X5XOoqhiQc1+PrcQaueE8IBF7HNd0ahMj00ur9DD6W5l9sJbLh3YmD61CUA/lgzwRyG4TqIzQ' +
'TBNU2wdeXfcCcw2hJN/XUEUXjWqKqZhCmbT0SJl+gKdW2JxGd2ORjYY/UHK0WvKn5KWSwnHDidce23IyHLp9u1njrcusjaOeT05/' +
'893pydFv5NCPDCtXYLGbx6aOH3l+djR5Lr9y9brV2fAhlNfeduKRlM/nYmRbCxga/PUtWXmc6fJ7h2u0pQN3GmIdeAtTv/Q1/tWV' +
'J3nq2ILEYYN3rTwHCQDzIQ837HhXKtW2urLZaU9UCoFFdA9miJoiHNYsJvocMGNL8bXbKkwgvgn7KSn2oZrxMvmRFo4OApjZs0tW' +
'LnPuDOItEsDGw9YkMkVoZ19Gq2gcH1+zrHqelBX0YWlDZS+2SLCFkXTXdw4/UerO+gvXSZlMkzSp7uCD2DbciAHw9avX9cMXFa1Q' +
'BC+SOGZy+SI6gJWGG6nn939Tx0k+Isv7fyshVLBLyjwryZwVmEWdGY1OMBJi555D6jMtfqgTngt3/xMMRlasRAchBfsGkkDufyZV' +
'judDs7wCNOM/sq7vt2w6wffacPCLRDRdwglHfpIUO2ZDzA/4GByILLDV2JQmt9hiZkn5CRTeAkJ0eIE+M2DVABuDLkEd8AeWfGUY' +
'9yqhMHKV/CjrIvN+LUtszNsu6vs/Qk+KJOWNaHaxxPAugRrFUV1UeadLXrJSNjYB6nCwIjaWX+ZtOdABOc3RTv/zP/x3kiZzuh+z' +
'Ev7lAZb2zDrrqo5+6gNrRyrrdwm9gYuvaJLpS3WZRNaVcnZr/YaTcxcsi1VcEw3mutIJxoefINOT1zayNSurGw5utjrIgWazls3a' +
'tIUCuNRpIpMjIapVog4RS2M3pC02DOL/KM8qdlu9eycu3rDpm6Qyb3XaSmzz+gBL8FBOjoS++vQuo8skKo9yzKsr86JtpDMsV91q' +
'AUw3T2NhFOx5/UN+503GmLjo++JaQaskFxeH1ji0qmj0Rtzqum4o32Apo6UcqOvZb0V5lrGoak+Ouvx4HYyfqRlaSFZrgt/o2VB3' +
'u3P4D34CAuGAvC/dUfdgfRz1Rfi8/o5BOeufkTftr7jmHTmq/pAaW9Pg2sjilj1u96Cn7zwwLviC5e4DOST2csxUvfZ93O/YU6lg' +
'S1UAXGguKlWE3lkEAxfa3X7nkN/r4n/BLaRn6PVNkptNN61tNm0sKwjNl25YtemtG1Y1XzPfiqlN3U+SH2oaP+OZrjBjChR9t2Lj' +
'VprfQOyhJS7OCvZDzbLoTlJ031W5QgZXWJuQvGfPymu+qhCF0FKwU1cpEBufibw2m3IoNd78RKbImu/fsEoAZytBGAlxk6OxPFeg' +
'3HiTI7TGjjCUgNKwrMsVmO6QZzA56hasrKXrTx7sOrKMSKhN1J65zsxz4rpwAMzOdZ46ONULFjkADMnjOAOFPBHB+5p5ANUYYF0X' +
'EDUC6tpty3EgPcsh+Vjh4qyMkjSFZi/tjkPm4yaSwPPPsQ7/efeuVUJJmkOSG1gvWfUNIG/CPZwqhuS7zsztOJUYRb/Ablc5nM+G' +
'SDRdri7zra97HafajWseKZhzQml8zhUfEHfTJGO0WB/2Ok/fvet6vlPtdl13aL7y4HSgSaBnTCJXZDLvHJK5+iW4inQVIb6M25KY' +
'xRhQoqaCg+z4d75q4wd2u26vY9FFlicle1IXZdUGugCSADBquoBfx1mMFPMfRh8py8aby6kAkdPlKmXntGI7ABPlTpvWM009T+rZ' +
'jBVtz0lZ5lgvdRwSj6f1DCT+0YJmGUvRS8P95rZ7ImUZd0rEmOeH88CckWW7s+PveZ2dtreX7KcsU7OAI6KNWVzkdRGhu74sou4U' +
'r8EM5CvmtBs8b2aRPgRtBd+bdf9KSl0UhLPt2wFuvHvnDV1JqOAB4FjrWO992K4IXYlzc2vAOjZu3s17BuioQvL9+A0AQFR8FmH0' +
'yIbANxTBc1sIFXIU8XDqhavtkEAM3AhzjXe5PgzaMMuuWZqvGClrcTZBZw3DCKd5xaHs3CxYZvPPqK7y2cw4YPyhjM95gCxsnmjz' +
'Qk4U8JuTRVNgztae5VN89w4avFqE1X+I58FSP5Dt4bO7Xdd/hCDwMUVnXdcHUO513X7nI5klDrTOLx8iFqXtWfyRL1KySDnsOpfE' +
't38D/hikgOs8/QUYN9AqhFxDajVA5vV6GgsfLN3CUKDDCz4AHb8E8F2v/6CgMkD9EKC7/gYYf00rBWInX7FMwVmJjE1yog2Pftn1' +
'+qOuG/b+fyEyWotkvti656E9+Xa2LTHOn73O049huyZ6NeMVxMSjhMhtyxHR7g/Sfn7/E/zOC2gXvGLf84ZImHnVQf8H9460z+9/' +
'5s99Iny9wkficBcJWdVpiXkTTIxzaHlGCI0TbJWLPg70YKxYEdUl704HTpVOl4RowNKy5H3GwB/jEK9PxKUVr0uFv5T74sWri5Mj' +
'7FgLyxq9JdPVcjToO1AYACrRinONPDPmyvNcx/ddx+973X7gBP5Btx+8dq6Gg27gOd4g7PY944HXZnSIkCsvcLtDz/EO+msjHAz5' +
'5bDfPQgd/yDo9vuvxfu0WI2uXCd0ho7nO57reOFrggUUp7SqUiZm7YWumHbfb8x7EHRD3/HCfncYGNN87Wy/Y8+8N+z6A8fz+t1e' +
'aD/92rnq9RwAjBcMu70Dx+uH3aHXmLvvhE4f5u/iEmD+n7yXvp4yiV7kMRsbLqOLiq3Grvhxym6rS/XLyCk2y/wtWFyn7IV8uV1W' +
'bMWZoeQ1VTFGbF+pL77GuNGn1VpG9JQWJluCsfa9fuez0CGl1x/D78+8PhR4HFdFl4P5akqL14o5VGz1tC7GfXe/KrrT1XI/PJRa' +
'tlzueNwCmmsZmVVefzweu/wAFWywmSj7QnnmHvblgwRDdDZLWtbeA63XRIsr7zVXbMRUdryeA/0UaTaHMu7Q7t4LXdf2t8h3/Q3v' +
'onBzgBM7Xn/bi8FDLzqgzW5+z22+F+r3Bj1noN5TgYKq6NJi1U0ggHaGoOtAbMyMtyXx7fjKc3wnwP/3Xl9teOmz/uuNM0ri29c7' +
'vj2roBs2YNhzgq1AxBHCxrq6Q70wr+/0fGtlRoANyTAvyzNwU8kYAg9f8JQO+2ACuBLMuzLS7upITen1PwuRvpqaT7dnPTUej71w' +
'/aGg+VD47p142ocTN5ak73p9B0I7PG4S0eSWjohwWe9Ci71Vw+u1TePaqHDhiWshMRU+HvQueAeG8stf/0DVy/NdqQofqLc361/g' +
'J7A+8tE6mDG9f58a5vnNDQPo9w30K1RJuvC/hL0GupaDfncxwP5OU0aDGL7/VygFI1KLk4qfVylFc2s8y6IqGlnf3rz5d/CJ4Xg8' +
'7n/pj7xOc9MMnFZJb6o8rxYtp+sFTt93m9Qo2SZnldwHC/mGdVJRaP9a3mXVYiuvXNvq1hfdoOf43nZu+djbD7wcPPayPzTf/hj+' +
'R5PxFbA+z/FfX5nizOvv+53PwtemH3eRVwajwQpD6xwGL38x9sPNa6HJ651wp73Iq88/fxihIBZ+qGmBfND3ndBfXyHnfhyrPOoF' +
'Ug+ujlANhMAoJKAZmiBkdtNUI1kTh2RVA8WzNrDBIDTzLSRZrRGr13V7B/aKbAIFGXlgM/Y1m+gSPmuEn9DxppSDNdfbuu7ibFMy' +
'bhYQxdaaE/k1afjtuv5QEMq63qTUL0ePIBaiNTP91K7X+awfGvfxhd2xmNthc+0xK5OCxfi99prn8YNCxY0sNCPCLh81z+uJp7mq' +
'JfO85YOQbgfpsu/eqUvRIs/LxrUVnDWoV8ZoXPFeH4/WpflVhS1xtKku6Uglt8q4s8MPpACTFQcGGnNuks7FXRZZkcu183xZNbYB' +
'vc2FKxYAb3w6Hmvye6sRiroqPHBoquaHpmoOvvGBYsfqLczo0jp7x9TfobIAnMu7pmlb7QfnwODqn1rjGMO85adkm6/zc7JNE0EF' +
'XGD113nKcz7MWXbwcnN3da/zdGcNsV92A+BmeJDWDkFG0Mw9vRDbKUYBX4rCt41H4bwkLeasMr2qTjdseKfqVUwrdgHB7Cd1VeVZ' +
'qVMFF3W8PQkVdtO0ylT66aKGMjOLOu5CcBpj1Fk15hHZ1p//z//aGrX+/A//vXWIj5QwLXF0pt2iRUL3UjplacsRLzxPoMh8CWa4' +
'zMZojVpPec5A84Y4J82LBmT1A3NmWY1xe3PicBGPcmf1Y1PHZ6KUliXkpnSrfD6HfCWI//OJGzNBXG6fCt5emwte7fB3N03mf/zj' +
'3/9n6JlFjsmL+/92cXI0GZGnxxfPT76CVicjuP+/Nu+Lm3YpaVa9gBHb14hsHH386afXKid0Y32O9fQHiS6AwKgFGUabqlRw0Mhc' +
'iEMzLmlEMz9pxOs3UrGO8Ds2i3HAFczPaa0TtNoenKcd2vPC8OZwCK4F33VAu7asr6E6P6zygoCTYv+DjJYRK2TJR15uBLIV4Yg1' +
'5CS2CzYvUKHQFSuxnPkPNU1/qFnBn9uvWATuJ1AqIW9RpA4xnTQUMTy2B2ovKfMf8WzOzv5DOVN4fI0VcX6TtRzzxLREgwUR8l7Y' +
'UQ8N+Ybd/UcOt57VZY5rD9cRlf2xX/pbPF5cLkbm80YwsusNna43QKPZcblZz7F8AFg+ACT3GrozzhnOYdfV9mE9tApAi3TAw6TH' +
'hfK1cN3pugc29QQ9OfKbJE23Dx3gnDwPhw70yEHoOj2+HEOX7fXUisANGMKKGt91MKbCP72oC3tVfNIHrhMOna7ft+0eGHsNmj4Y' +
'Q7DqoStHzYvp+qC4j8JQQEJ7cxR88yTbMJXAGzr4n67bNxcaKggP+q6D/wFYmU9IcODweI7TGv+q5wdOv3fgDIah47lhH7/zev3w' +
'4QwOJ4hcB2fmdH3bC+N5TrLTdYc96XB4L7/5I109TDLof4FS+AbBQEFnf+jiuMZqNLlM83y5ddggdLrcnkH6dlQMT43v95zAd7pB' +
'XyHB95p49WFukA8DdYRdhddpfbeOIYAe/H+TwD31RW8A9DvocVo1H+FMlA8uMpS2rizsIeShILealYSY44U91wFPsrV3h44ruQ0e' +
'ojBH8xFOAQLaGW4CVOA7AQyqPWZ+wJf1XhRCx1xNmVqF6ZRlTQktS0haq5EhZ3khlGrx2G+SLB5tPNeKhUBbWF8eqFNRpOP1+kPH' +
'dw+CR2kTTEMP7Ei9wQ6QOAcGbQoL04RGT+5jAK0PzFEHglStGXkKkc8TGgOUrQaOBk7Xd8Jhk1UduE7QdwzXo+/wYKjw7rvorusG' +
'4YYFxs19E+I+7wFxxsgW5Y7bMElsKoDAlCB0/H4wcAIv6H8IMHtO13QEIygPHgFlDwmvz4GAEuFRWM7yed4E5QFAKcBB+huocwBM' +
'wulqTur7Gp64gQMg3Q8AKNB0CBwIwNn41Da4QjEA6J+guDRIuQPX8ez9N7D3H2ku0MMQAMiOUNGKCOYYK0OM98RMcOvNCsZ+ZBuE' +
'Ra/vOj4IRs4K1BaQ0+CPIR0ACdg7pYf/v4VfBENcT0/RdhOtgiUU9RzympWjKK5pCWUOCl55m86SDNOnY4b193PMJIeSMNybxAsf' +
'wJvri/OGTs93ukNbQfH6jdV5fugAETafC1D2G8vj4D5AJndgiBpw3VprH/Id5wvdxqYQlPfXrLBFa3DgO4EHMsSHuOLjew2ijogN' +
'Uzz4sOG8oSVXIWzXSM4/5rVojSuyWDSYz1AVmzsysFQHBI/fEeF4Ie+I9LfACfm1fgYjssR6R1GezVmKQeV3RHhjIP+HZmUijhvz' +
'bmGbX0DjnbxDOMm58ZOWOg09Y8sE621fveZtieTfeTGVf87SnKrrFfSxE3/PF3mpbkzzVP0Nh7Hl32VKy4X4hGyHRd+IVnGLpALv' +
'vfhRF9UzeJr/ZCldlZj77jqkXNGb7JL/DdUoTvMbXmNbpJpPc9F7Dv681G3pjvQt0HdFw7pSN6sr6uxId7Ir6uy3K55SrUtVMfLb' +
'l7x0CW8FpQ+VtJd5WYmzGJQ7ulQ3uVR2knPIrVjg7QocR6LTFaS8wqkXeKyUjfPyJGJnKyz4KA4BwFBY6oP7daxCHkbrHjiXDO12' +
'OqJyGZSLWsLxGV4oBfv3FLJnDy30JOnqKJbwwswNFj9ndKUohF8UT5SLhKXxBOt9QdSdLleq7xafKlhSc0jjBsOBgLRWwwtNBEpU' +
'zAH4ob5mYB368lzq8WhR5DeSlNjFIlc0tpJ9AR3e7Q7arvHmdtCMTUD3CeS/FNYhC3EHC6m8EohZ8R8W5FW9IGzax+tY8PIxmJoB' +
'JYeNjdh28dAEVOLSJFDU2QWEql7qqcpLdp/BmJEcOvppyuIVrkXYu7aaLcjRkdTBLUnGZA96ZS54cr8r/rw0dsSLWpAi/5VfM4nz' +
'/Eb+haC61MXsYYavVq+yNI/eXCoQ8oPzBVbuqMCxACApIuBZeCgS5g21MqA8zP1P8EfBVnnJ81gAfm0IS0G5kDhHFwusmtcMoQQe' +
'VHUUYoZuCg5uOPVVwolLGFHcW9Eir1XzxvxmkiwVaU7zmxf5Na9MJ+r1QzG3l1VxdGvV64crdxaBgBz8KygjpxhbWcqiby7/+S0t' +
'MrMVgA5B632D8einbIZntQ2CNqLVnCdiqJH/vk6gYxadg/be9vZ8F3IfVD0JrGYCJc4BZGY/wEMS7IVYsAAItmz0ctpVFHNDG18m' +
'xrfB0ZPFCoN8KnkNDKTKS+yUMEXUYXntpcKMgn9ZPqHFRTLnDQ352IZREusBEJn3fyLQnSuDjiXiZBioI/UqJ8u62c7yLosmCnDc' +
'IWwCcmzlADTrjU/18WI8Cf7ptBszGktVWr9rDaO7InxiNb9ktOAPNKchPO/WvADIGur4U5GX+sXBBhXpROHfcpFHb+A1LZj5FvT7' +
'uAHXS/CQNuVmoa6yIwrszIv7n6qkVIV2ZEsnStpY3MuTLEdRyVqhPMculOesF8pzNhbKczYXylPOaJ4GOFaCrUqge+sUO1fxLl7J' +
'La8sJbKbYyFjSRvegUqW+CtNlis+fYw2lWUCTRtj7I6JLWhGJErzjG+MUyzHBFwposWclvsYtS/wtGHBVIMS/sJYqix8VDZ+i9eP' +
'oEEi5AXwv6By6vJy5DvCPrkceaFTskzc/p4W10kpnqSFbMy4WuQsS25flSwWrXjLZf5GjAg12i5HPWdJ08tRKFLGbhhd5dmz2/Fb' +
'UJtGrnNDiws46yb+voRRi6RcUpAK0K1RFKipxNqwc4Iox8Zuo7Qu8WgoL4kvq+RTAcgt/d1I2+jeBsmOdis2dRtsFe5antYFjXKS' +
'sTmXFk+SOXlCszmoByWiFQo2zfHeU1bjNJ9SZHcSazDM8e39z0WU8PSGC94aziGibRv0N4ZTe1gqk9cU5W2LCONNIQjv6qa4VUqj' +
'N1/nvNaDAyUK2CUotvirhHY7N0eSAhxSvrkTdSolPUwTUC3mRzFsB/X2JIrGgs2DjnpR5StM4JM/juLxwOGFh47isdcNHT4thk/x' +
'P4/i8YFQpaDLIfjuofjvWCsloguc2VVoBXVqpNw8lu9xnbRYaw5Ms/nTZDZrU2eqQmvxuE33pp3PeA7wy5MdX0Yl4i/EpQ6J98bq' +
'trz76z19e9e+LXhuLNlaUWcnsW53+yK3i10K6VPc/1QKhQi1LCGe2h6hxHcxnVXk1zo8q1bUX+LKgtUml+fp6LKZvJ4CKhCy1cMP' +
'dVIyTM9tu4SSntsRnZigPNOS3eIBc64HYtFZUPpNXUy07SIZEFmq8mvndMkwhjsmLX6L24H8b/IO6xlpNbFcXFR0znT72ie0ZIbW' +
'CBYlVGgxFGNdVUnqKq7ZDvdSGTF6+VLCY9QGVVlMD66jXBQYFWV1+f5/ASYrXrz/QymSiUcEtjwarKxQpZMOidchz1DzyGuNUTT3' +
'oQYJMuH98k2SES6EFJjALBYabEsWMOCA0gWeAb6MvMPKMXldyVeTrCpyrhOo4nqwOWRRjiKPYY0jEuXTgrfTzWpCq/ufIaOLFvsV' +
'K5ZJpk0hYRecwLiXOS0ry+bie47JUgeiTjT08mW3yTRBYHIbKzYqg0hhsshLljXowcGFHeEty+hAelL94Xgtg6x2jCLVvNomztw4' +
'/MZuXqJxr+PlS3r79UqWYi0gAtn2oP0lVPnkXVUWWPXI64C+4Pd22u0auyLUq+41qgTv3hGVvMb/twtdHc0HRSvTzc/2XOtZ3UdU' +
'PI4L/iapaIpXHXKUywoTJ3xcwoxrMSXHagjZYBYF3NJo9aMrMJHb0bff7vsOuRt9+zX8O6MRtKEiNzR9MwL78wYqF8k/nibFyLNS' +
'wBerEQLR4bCUP4qR7+5cOCS+hcHiOxghya7rNBsJP8YlXopTaItlDggGN9yCf5/WhfzzYsVYLH9c3qq/7tRfGHTmnanI9/Vy9deN' +
'gaO6qmAtwiJhtwtal5XSLbiv5nLkErseE7fXX9DbtlaSPUCat+t2vf5Ovepi890OvxLChbT+sbOjSIiPADXzrfZhMOlziKIaA/cB' +
'ajuTZ23j9YLRaAFv8w+4w+YnffnJteGP8jyF+K/xBbcbDHeQ3Ff5TdsFb6QezrzurK2Du0Je1OnaUmZ5muY3iCLjU9D/c201JTxk' +
'rGYNgH5PQxBBjMuTTW/hu7AjTDUIOBjE2nmFzCXUoJNlLEyhHtXVt0lcLYwZtsP+ru/i+NBHubNzgRPlzYdu4GGxWg6Z8oeiasNy' +
'OjttoZZ84X7pdfsjT87rGapST1GV4vOCypZzTI/lUuO4jGjKrbs4J9dJWdN0RGhFIftASD9KQvcz0u67n/HDMR3HlLawy7OcFzZf' +
'YvGNFLOMDkmug16g9jP+KV6LGE1KlEnLHML7yKyhkAN8WMmb07PzF5Pn3z377Rh0r4uXx0cn/KfX7fF2u6AtQiXjKZYaxrMGkNog' +
'VIAY7Abo7ghFRcp8SbnTFQo5Gvqy4EsN7DylS2rthiDcUdiIl3NNRPFyjliRnhuTlgQmOe3gXgFoiQv4hO4zjVe9LlIcdnLGC23L' +
'KwVnvIAKLZy3fTkY15o7I8+gcR6LucnTa1ZADOPzz7lT+UtvtzuEA2NG5W9+p7tYdfaNI9LiKjLTjhpcNsXCSA+q9Xu0YGXrS0+c' +
's0wyCApIK6irrB+IgneQSPd3yAVDxJOvaoh+jMju8DPeghaOXkGfUkZ2h+5n2GcHSVqUp53c/z4fkdn9v4FpXLL0ms7Z0uEKA74A' +
'w1J+FIVQXutY5i6ubw18kk7LugBZnoF/o8oJxeBLc+cKml6jj7bnuXCgl7vBd9xur0d2uVtuJ+yQHWJSjynUBf3AJeTZSACiGbq6' +
'eiAu8tbi6nLQICF+3eu6moiAN8JeGTf/B5lfx6dfn224Y64XCnq3I+fWc+4859Z37nznNnDuAufGifI0L3j7Aei2lL9hF9Ud1KiD' +
'64ckwoO7yObGN/LnEV2NW6jctOSlv8yTTF3DwaZsnmQvKbBHeGgJDtC8jVPoyLfgAszGugATwwt8Oqo8VZTSgoETZQaVdPMarTVo' +
'vU3as1+7HVIvoS5cQf6iKObz6XQE2Zb1Eg768a7m2OAVWmCgHYc1nPgLGMIDhVm0iC1YlJRYHoWsKLp60B9tEdCCxuwoT9sLduvo' +
'49vZGAuinWRV+wLL48L9TrdMk4i1vY4jTr6iMTFuZ1984fU7n/u9Hpz2hZ9D8Ws6zuAPeRgf0+1JsTtu+73eXtHZmR2Sufg1x19T' +
'8WuKv95/osrzFTtjbxceF/9Oxb/vjeTfYj5tt3bbxTu3s9tyWrvtufprin91WrJH8zqZvTw+vzg7nXx1/IL4T9fvA9BP5dkyyBS+' +
'RvsADuXArhYoas8LGifoX9slaf0jN0IhEW7XQF6ck1TUj0eTteOQKaipcAgTrARwYIHtHdUpxoeMToNtGCTf59ZrlcN5/f1VDQVx' +
'oHAgjYsk3f8+x77SUKM2/5GlOfKwk98gF4LUvhzMMV6GEywqaIkIxpoqkwWfAN9A6UDIDwu0g7mWQA/ukiY5L73Nb3E7OskqLOwF' +
'qXxgOdMVhYO/97/P9yNIhc3JLK0TEWXkXmgQttcJF7e8iyUmHGZRsgKp//Ls4pi8PL//u5fnJxPy8uycXJ68PCNPj8nk/MUEmw/s' +
'GbGDDKwpnnG4qm8pOgOwYeM0B4sbMsZnKZb7Zxm6BmPZIAq5cgHsHV7EPZZiJTP5/JJEScTrme2RFHsk7FdFgn3oR2SWZKL8GYkW' +
'eLJ2iUGLuoRoRcmD6cv7f8EoH//iAtJCOw70iKyzBRW9JHjjAZgLlKLNsZt1roaGGfIZzCDMNyLp/T+DBUroKk+2fN+Bi0guelQ+' +
'AywontJinjcGX9II/Ff7S1pULMVOEFNsztD8zPax+RDwLAo7EwL8GxH9HmvIccjleua85UJeTEF5YjB/qLremCEX7vui5YtsNL72' +
'KUcBCNuho19Iwh8mDBIYi+tLqsX+hUkGlreAM1D3iKzAUqekYNesKKmDvBn3CujTCAicXEloig2iYrnMEnJhk0LPETnBLdSCzyNs' +
'RivEub0+iHqOCCvmdYIZuNC1++datFugOflrVuMHwP4fkRY07mmRNvdX7oOtv5/m34PxTVpFnbXgX5oULQzxViB/0Vj9wsUxKNbN' +
'x9AZlt+f5+mK8U4dIqMX/AldS2DEBb35lhbQHQgEsXPnlE60cMobB+xjB4xjB7/h0HS1oE7KaOZk+QX6RR2YtkMx1iZFNW9qRaIu' +
'hkRTqPd+69xxuRlRaGC3gyOXSuJMyJjg4LxL3ZfeCH9xaY21ttMJXIBKWOoUBzh6eOxfXbpbYa+KGzwV6ZBpyn+lLHv3LnR1FwRo' +
'3IjBQAE7eWdV5OoqPCC7tLS9PbzW2e8OfEhAgTYsrg4KK0irVjxLPFSxFE4eQJySrgydSUtx+pnjG+JQ8qvyQXAf6ecA56LIfMHK' +
'VSKdIFmuucOUIjfjrTv5nnCEREuyKIWsH3zBmCu6r+Fg6UJ6hsoka1c7ftfr7PD6PDyeB8XUcOpfEpeM9KNAHjt+B84nyofr1e/0' +
'w2LwEQyh8HRrDwYr/ZIEZGRCfs/v9nYBITt9MiJ+t8+jQkWeRbnJX9Uynl2M396OBrvVrXM32vMGu/Xqd+8d8gQv7/Xk9T5ex8GQ' +
'3ZV6hAUrcjhKQMbk00+jRRd+y6Kun2JaJNbvwhA9+Jwx5Aa7cyS0NJH8LrQ1jKNweyCBUTPOYJSSIAOdEDfl8fE0ueZOK45oI5mI' +
'b2gRm7GTjAjRvvwi+ppmcRviKYW2Hd7ejp5ddG+54RTlJdzv7BTgCHt20b3bVcjk19/rYyIvx29pNh/tQUbhbDF6ewvBrLvR3vC9' +
'M11w/9N0Mcnm/M95kax8/ueqTtOR62DCBvbxAjMv0x6oKln9Fp98r3clvRuvUaDr91RfEk4aRksJLKU/V4el8Cj0eNya5jctdQb0' +
'ZZdm8/FeFwo/vuzOFkAMfoCUcACUsNPtvYc7U7zjCSrxDziVqEFWIsT4a7C7viQ6nFx33goo1zv1TjvY83fqzuH7Tnu13+31bA+o' +
'/t/IbIjl7bVXAOHOvqxsIyYOwBMfFeUp38sUSLnWcsVo0Xr3Tv4Wekxz/V3XqlfI845Wv+76Q9hpgx2YrT8EriZXuDfY9f2dNszM' +
'H3b2u/4A7nq9Pc/jV3G+Yc+YLweuF+yy2wqJxIQv0sZ4z+ttW0h0Vy3YGt787mB3tRN23Z5AnyRxvO9gSubjg9NbZsBoQZdLVmz4' +
'VNDbXUF9gw/51sG2dVR0NlsnP1hFv+sPA02FXh+pMFBQ2jzgmyy5ZuXaiF73ACfrbZ5r38AL7tBx92BvteN3e+Z1mMYTizOIpztQ' +
'tILcwU2DPRg3t8+2jt6k5nxxo9ZZtNCbe7Ujo4SHzV06NOGzi+/tCEAdiJ8NgOmVBHv8gQHu4J7g83L9OPjmSUOy4gZy8Dk5BA9D' +
'mJer4C2wLE2WO0QhQoPJTAWVlZANC0Id0lYf9XqPoFWTYF8iU1XNgEWBXNX5/HKJKLo6byU76Blg7gG4wl0uqPl2tdOtbb6KQSlu' +
'oI3QXtOarzTYMm2lra2w6w52gdVv4MZyBqHJkAU35vfwBrDisffR/BCVtaZt15yd1w0H+A0urFTRf4vBAX0F4d403en2QpO7efgu' +
'iLaxN8D7bu9Rfgfz2mb7ORhuNvQcPVWv64YIyJ1u+NiMEcM2G+6rmYbhxzFNfuaEG5F6nkuhi0Z0mm+Yav+xKR4gDfA54rQC9xEG' +
'q/GZO4aNyWME1SbU9oKPQW3fRGzPQOxjfBoD1g0jU1iMxvF2PTNgNIf2FPYG5nZssLk9DzdMz9qxksv53a0UZ7BmLOPfMGJ/qJMI' +
'1VGrIs00r7OIcdZNp2XbUNB63bDT2fG7fpOJe76xHESs7+3xgYydjUTph/aNiRxADFmvfrc35k8cEtBV9a8n5q8H+TraTBROrDaN' +
'8HUaCfwGd+LsMQhM7rSR73+I6yJO6DzPaIrSAMXCGnschBsncNDAttjHgw0CgCbFOv/foBN3Q0PY+j5uQJP1+lIX7v972K79yb5J' +
'GmhJHFhsKfw47dDrer3mgF7w/j9QJQzN8bkwct//cjVwuCZ4Ybofo/h1B+YQQxiibyBtz+OIdI0NBZXbP1Rbkx9p7uCh8Y2Q71x7' +
'y36MauV117AW+Na2aj5vwc03ZMVWVYjLKeHJNLvirOrlamy5LzofYkF2/WET7qCQLlc7/u40n8p9ibvE/UXKyUbvcYM/KL0QDS0h' +
'KfTXP9jI4tln3AGi2VOJyVFUifd19njQa37f8zdN4BfoFMr9vK4Tu+tf9TZ89aP2YnfgNwftqzE/ZkP6XZMwQk4TfaFTm+OZEtzf' +
'2/SYIcUPPnLH7tlAGvBpDIQnbMs8hnv6KT9YnwYO+hH72uaWgwaiGlJzzZ3v2H78dTXJwpgvdCBrcFHmpnkqBRpxoaUCuQK8D7aM' +
'voEqsMwzzDxe8pawqgnsUiSZia0ozRy0b+KkYCoLDV50Gr49iD1lsjMtXTeMHHAa53VV/D/kvUuT20iWJrrPX4EeWVkESQcEdzzJ' +
'EEumylJl553MVFkqu9vGZLIxkARJpEiCBTAUZKbC7Nqdu53dbO+ibi+u1aJX06ve6p/ML7l2jjsAd8DxYCh7ZjFpVYoIwOFw+PM8' +
'vvOdwnPIq1ESJhVbEfIaoon979A+jtQk6QptkmBalkxiyIzyKtkjhnAZ/35uGy/Fs4XR6c/fmvwC7zTpCSn5G+iwrJL2ikIjUloK' +
'yksjYlJgvKYFTbYYsSJNzatkf1e2bxnNmzWAE3LefFdRFx9xMOxOltEY6FfBNCEsvJOcX3osSlfCi7mMxi4WZWiKMvNoXEhvYKMv' +
'LYqKdFOfQIDt3EOGmhn3ID1fbqMPWbTPDdQk0J0r9GFEZ4rJVM4i7geW5hF6aFPJjXXM0sMprfLPG7cx9BU/uWp5zNF8D45EHmkl' +
'mgZ5Ke6BfKUUNONCGoUJjomL6hNL7GZtc6v0TUiT68NVE+tD36T6oE6oDy2TCT0G2yx9eHWoOWfgCfOWmmAFBk2EGjN+DQ6qiaSq' +
'ONyWPFVnZ1GpZp6VjSrKgM1LnXdV9UoRaR7y9kKDJqVW1md1c7qsblxULGzzqySDmqRKwHxPLjPpyYin3BSST5wd8fhZJZl1IZcZ' +
'/Dw/Cvu6OEarWfB38OKR0mroI+s8wefG4gFoMF6/4PVLcb187WL7pyyORciCcI9h1XxiiduVOl7YsKTjEkTE28I789L0Z86o1Id8' +
'0eOy+iM9OlWE7KKQvPSLkvwYZNznRJVqy0KBqUqOY2qj9FoNJb/M5IPpsehgfqpiB4/KQxYH6U7j8eGokdtjmiN6HCAf4LwdNdw/' +
'yKoex0Xqb+wA+Hv+67r02DDnkSxm+J0gu7Lp46Oc1LvqD/nBwv+GRpHyefGn8rze6IhitFJj0F5V095YyTpKHY5ah9OsQ/kGtbQr' +
'la4RDee0phYQI2fqpYlqt+bvMfBFOR3zdzky4lGdFqPx9FGBaWOjctb7ZPleqMEQk6oxY7bxDjI2CqxrDBCiVk9h8uE2P5P8QrZn' +
'sr2QHSU7Ro6QcbLqkNV5vj2b+Rkw7fPtxcwvkEygQgevzuPVebK6jFeX0adPlm3TasPeR+fVfEcnO2ZaxXUMH4IbwMR3nufnyer8' +
'fDWGK3fG9jLPL5PVpbywmvOfVSbOaH67o+MdNXdsvGOT1Xg1en7LxqsRMbZSs6RO5MWjcTSSzpJ99WqQ2qr3RsQ4nucm/E6M42UO' +
'RarHYgo7wP48OZ7HW3KZ7S+T42W8fSRGzPgds7xj4h3pWfQdAtlpTEe/57+w0cuYzmJh6io8tfF5Fu+sM4kv8BOGZ4YjNNteHiXp' +
'JI83HGhVIdVmRrS+PyS7iGBkExgfVxDgAxFpKJcCeA2xT4XZSeLb29zKAMwHSh4YwC/JNlHnw5mZZ4xxmF+YeaFd84G29uYSYnJ3' +
'JZazuCijMsWlEpkJnf4ALYQ+f6ihNPEmNBxvsvLpsoBZFDBFAekmNYuqTVG1eHq5S/O4AolCk6uG1RCkUbYUHfhAgSvHYtOBD/H+' +
'Zm0PAXNlUqpZKgx2m6gYWAqeqiYKtny20b+aHh5bXtnJY2BEb/YzFhFdPbY8qa4KFCsrYyIT8dfpbi4gFdwUkqziy82nT/K1e05h' +
'oV6toOUvb55R5kTh+gZfMJMKJVl6gPvhmvrMv5FvLaIT1AkPu9SnS7y53KWnbQVuSU/XNO/lzbNlSG0Wt7dj4dg2XSjtOG3TDG45' +
'EXOp3XxU953y/RTCxF7ePAsi4Gu7md08syN7RcMSWBRle/1XVO3taGqjPdjetpFYbi2I4Gs8JPeR5huqsWAOCxi/GWX7NCuzw6RZ' +
'XPuKroa0DFBb84pvXq9XnhtVb2dlQpld+jF+Si+KGhtvrL7YXtgrytQSRUNnt8st0D2nGUyQqcvc9c2sBHKXrSQWkzIAPSzmJQrl' +
'UIF9DhJjL1IOvaSzMtIF4PqFrMnRy6UPDziZl4lgs8coulPKcewAa1pAUMvx899yUE7hT6GVCoOKACYJ/+WowsEVOEHpGMk386VI' +
'ZvBjtEqi3TcCYX1rE6CYJ/xHIPaRfAPknF8D5h+ipm9tAqjw6BaIoGwCMBSggKqXsnxPLee4o5uWGqlS0i7LyedUvimu6eCN0GIJ' +
'30iBtbJRxHS8rqNAfLXmJDCWkAXzlGaxdCyUjkxQ1bhvkqtu0mlRNV/tslHLqWAsrXiHkR63vEbigNIbEma5+Kj2jCo2+qWVpTDx' +
'bgEgCskQi4m2AJJYzixwn1VB3amcASNZ4zS/zyJppkQbu32qmCGBRplASCZaEm3s+lwpKr1r3mwfdglxOn81BvpTyJs2ln2fI80c' +
'iTb2XdvYYjPbRQPljbJ4v97dn9HWc4qXCSAuCij6Mkoqg+nHVLGjIjIYVqmEjlzvEEsGE+mlxRhHXb6kEubypRV4xswAX0vJoY7h' +
'1NJ3o6L3klnuLIDAQPwLYgIdyy2HG2IFQNBEB6gIQSCc7AUizu93lZeZj/oyOsbSqMOfYgvOl1G2FrqWSFWGwWJz+w5/vmD852Si' +
'wI126zl87vhWRKLNrJBBas6HOXyRdNlXc1RXG9N3mBKwnG2mS0zmE5P6JvPHuzVxbJOG4926kn4auxR/ifgYaTPnFwgYy0etj1Oi' +
'eSBg0gOyDL25a05a/npr6s+s6WiYEGg6k9N5bPlEgKekEhiIEp2S5df3GS9LA5N60BUmddEetnsYW9BNtskoXA9Nysa79WT30FkP' +
'YyZzoDxzTerzB4gJOMMQO5qaNOBXx9RyuptEzamoaSoesQJYeY5t+spg6R6G/FwmjHFY+/YORQBnMPZ0Of/qUjrfYyB0qvg/sGTe' +
'1EV3t0N0bxk3eeT8cuSY0vqWb/VN6vKxY/LY0dBkNlyndnPwmhJ+kabksX0TE7RPnLfnGINBq4pLIpgAr7YZwGaUS7vBehcd540d' +
'yLHYLLC80YSb28TFWSEzFJtFnqziuX0HP14w/FHbKfLNYQ6XX9IZkKZh+Dm/YAVsVqbTLup7SObs7iH5/dy+e0hMUxp0vNu6f9jE' +
'ZC7JN4exy8b4EmK6ttS1D43tQ5H+lsv4cCKmRT3zAdgo3VHHs1T/rCeeHSkjWu0iD7pd5LahgFjhzJqyUdEORMO/Mb7HuG4xzmBo' +
'4ILP539bJhCAVrry+qcydJJDAA74kIzd/skM5W+Zi6VHVd9C+5wJTJ7xLY6naQWQgqcFj21wufAwvnUZVOWUVTGsKlSrms5oKYr3' +
'tMxXq6M+VOep1XkzK+xvmkvMlk7p3KGGbEhhc0Oid1cNmUfAL/IFQ+b4Tx8y+4lD9rTtTMQ/AhtAlnASLZBnb/9yDzEe4AQGPoL9' +
'57+C9BI9j3f79DnqdiMp0iRKsq9TsAoWmiB6XWZAJ2Tto/yDUGx3+/iEv/IKsBTXIA15kaOcBCJFydMkXiBtpFtJmG5uTy7f/qk7' +
'BsmJFILRtilRV/HF/BV4no3umkVps6hpOTrBebux+42AcMQR05XPN93ZFvJiGOVDAH4AB2NATKfvQeqa1OZfDyINSopwolIHBB28' +
'zswQf8GbHVUFpi8qcrlI4fe82yGmY2OLEXRnOq7yQKcpsm9tN5c2a5U1uvrfFANg9/Vj0UuwEEU3wu5ATeoU181A04/yahRLjUcc' +
'o0UCtQm0NuRl6DG4BD//9wRJ74HJ674Ink+LAK2RLFrUDDpibfT24LTeg139J9jiYBHMwSoE/+Hj/MYfdvfZ3GmxAhQd7WJHM7en' +
'o5ldTVgWYF8S03FAihazOJDn65iW6o7U12rL7DsZSCqHwP2dqqcVAtEJWPLsO/jxguGPmoB1KnQuuPeSWh7s6MZpN+d/ezNm61Qa' +
'vKvb4ZzRTNULe5Ua0Zu4BCdQ75hZbrcq4FUz2JmcHnD+uuZpV81gB8KgsGtPsnojTOUmw8JUFLY8c2p5RfExRSL5rvc7Yn3g5uOX' +
'D8Ju5PCvoW1f07FVPOq9hnV2gig3JsYihXXW6j2EkOHv4s3tNjmSdZqeyCrKZM/hz/PkA9y0zgT+vWAh68x/XAh1LY//Uxow4zKM' +
'LrbOd4+Su26Z7uZQfTUduDcBJgMbzfgfVfFtwkvDSTnTrGbqF9avnH9A2cafrfgM/1yIZ7nEsaaFB+xOljgQVVqB+KGS6sGfrS38' +
'tr2YjDhWQJgVtFYSHQRfrriAHA9xCQFT14PaAZVB2LTYSLVit1gXoY0T4JjEdjpoz2uxRUmGhUJ9aGoGwkrU9TZm+fg20/IJtZwr' +
'jF/1DRuN7CLiAyMoVilQPJZ259V9JsEFaxt6YZqv7eEdp2D71lyOtOwYkwa9xg1TSZNIrHyKBAMl5xHgzBSRjE1etGqQ8BLT468J' +
'cJ5NQvxrUthEFu0qpHBwoaA/umuUpM2SpiQryzNisekXFLCpLg7+9gLI7LpDFlvPdAUaeyH/0KKog/MXr4iPl440ufLyPrP8+lCV' +
'TeM3h4hYLXZ01+OSAdz+EfISq9VTmPfQZPngHbi45OLNqqHPSGABSi4Y3bWpKsUmDbgXgL1MHwkAVqxFlX9DKiKXWEu5j9WViDYA' +
'sdFDHCASWRVsuztjlx42EBX4y/0OOTvvC0a0OD9l8Q6zJ3BDsFjBpXJXEj0XOEeMl4QlA3S2MaSxAybWfbRJJfgu4fpWfQ9AmoV0' +
'Ef9T9DHm4ocVELzyp136wG3DInLmnUkJ1WQGyVeKGJO1Lsx8NXaJS/LVGFO6lUdx1nRbPWMLZxWuwV1Vvwvx9TfP6IJFfqy7T8nN' +
'M3tFAze40ZqAs80waShfQQgw6bSjwqdQ4sEn3VLH8iZFx4G3n9BwUnTtuFuOwud96fkRuLfwqnzNKV7xT5Uy0FYfmHItbBmsK6fv' +
'M1xYfCHRfHSnxaRVI6AOCVxIatPUqYInQy/+vTqkbtxobmP4TY5DqA9JnMRH1RWY8uyU1ISHxW018u/ehSjNvSfvKCSrYuw9eRcQ' +
'5r/XLauTYijXiA75apyfIGlHfnpH30tzzQEhwmuTIgwpE1ZTpSnuasRfTigyq/YQiftLB7Q8pVmeftPqKKIOKGMEkiVyWwwv32nd' +
'BdkNHdStD0DeuaJkayFaFuFvVvQpLN9kv/tK1pQqY4nkRdDMO9RA0EtCKCsfoV2PUIBFTUnYdh9yOoGnprWASSkxGWlrY+t61q3l' +
'4vhurmKnLr9VMIk6w1udDa4WqN0qNDChf/wG44CqLZbjLjhieh0dGJLwf0IPd0k1br27w5ZNs71vKLWqj552zzj0RpKp5Qprpmr1' +
'aIhMELWtcuMZEyNarD7/6z4+FIOqA39Ac4BB+D/1TTgnHGpJajUNURt8dnip+cUwvDCItKmHtFY4JabTVh0l8DpHU9lTbI49rWC2' +
'vhncdYbfPQV5o9YWyUxV2vNaZGz5ZNPcKE42vwukA+vDa1GftedOy6lb9FRYYnG0r4PB9FHOb8GOPPZJ6DiRs2gHYUhAnAWnG1Dp' +
'I3k8yuBIUSnkc0mUPxSLoLRGaAbdpoT6jDjTK62kHdOAtk8DD6cBszXToKPSkJhu2wyHM8nU1yYNW1MKqsQjQE9qxKPpqFVPFjkB' +
'sx/ngcVqqjOMt2vi3XadWCo0hvSxdIK/w9WehybSQ9XfVzxkDn2TWXtT7Zv0h0n/AioN6t1LxiVty6UwbV/nDbAJ7kCW77X6SSuE' +
'AJubgBFgLxAqwCR7eNsUxU1FNlOAC5qNffQBlMwbDwkbjXUWpqdU7JpKva12q45NEGwQUierT0M8N5C+Q+YUnp44yXgmOKDFQxJ1' +
'HqIiMgzp7Xal82SYpqVZbCUQ5MgAB3JkL+Yu/oRh4UsxYvP8yJ67dkFKhWqjkWdsbvkTccu1fBkplp+dOativvKIjcZ5xoiRXxwI' +
'v6+C94pbYytkEmYI2jOf2yNJDTw7JEd2aZyj5ZBV1x+/0il2164PPnjU8oavEARgi1n87p0Jzrwp6nj8J16g4gIVFxz+t6NTAo+K' +
'aWXVCgc+vrPfm5Qc31H4YXkELuCfxJGgeyuNpUX0w+iucdfyyc2zxXQ5Xfm622Bo8Rb+Ioj0hpbVpgXiKbfNaddSu/SRxu7CBeTa' +
'umwdJmEl7zi/ug9KlP+V4BjwSzNXueIRM1QuwJHMbazXBMwU5x0rT3xRn19/Y1B74aD34fbzb8tdnBrb+Cw4d1Yxz28CGPccSZWj' +
'U5oZyyQDv1emc7vcPIujmge3OPqD1XradO0+LG4pHfVuR9szbEfbM3vhw7/lZrSN2Hx7Zs/9ci9iRUKt50zegLbn85xWG9AWdhnX' +
'ComxvVyAfqPagIpb0uYDb1c3n+0ZYswujc2nuv54NRRB73ehtTnd5X/WhXZItud4Fe22IstZnu4gSSBI9DEfXcyXxuXdXXzSe9We' +
'ItmFo17hw79GPVD7TESYDD/zihmVXWBGZRf2IoR/yxmVRWyeXdjzcKwkY+s3S0qzK4MpFCAWRppYxdWm+7v+6FT76FR5tJoQj/pj' +
'zVm6/WKfY10h+InQnGpG7e4jY5nFfBaBA+IU89QukI4mzZYxZ1evqUXKbhHG8TrQTKfpeuHCBzSmU9AdEsKnU/gUbVOOrGqp30HQ' +
'r2f5xNO+QzsS8dSLBsCFAqx7KvxvDS2B34Z/+ewIrA6VoiociBazvlo9i11ba9HW1i1ON4mqUDS9AlEEHaor2nmSbkwVXya31V2h' +
'CaNpSKnCvbIG0KWDehucq9RxOL6DWht0NYiAoirsSRhja8kqjOdGfn/YoHlWgMFykeFP5M6oLPdAq/f3ybEIgrFnNSoHwWTYcvC0' +
'BCDqjU4dIaOzMjByAORuSpTxmlqeeiEAz4vXZjGhMFyEev1O7gbkS/naZgCmunUWZxBC9e07+PHCwR81MNj6PDdDS4Cf4UAx1rs5' +
'pZPbWyxMR78DFddyZUlnvWFtzpb1mQQE/pmsd+VRst4wXQwY95w079adJvXBXG8GnpfQDnlo1ucJfGHQPB7X54lvhRMxHSHwgn+A' +
'UkJX4Oney1aPx12Po7DLnB946hOIU2g03Z+sdwQAQJ7e7K6wdonMHdxiEK3kHB4N/iJMnCvtuhrLvOkTfp6JwETLZ1XTbCoTDOXL' +
'ruANUOgK32q+3PR68xhBoHOzLPrxPTuw19og0+WmZffEIwI7GOPQHIuCLx1Mw871kGAaDpgHSrserDLnlizXNK/X3cNasQM+wSYA' +
'AHqKEV2W2ctpZ/JjBC3zvlXJ6ErcbIHfTwrijHXyEYzet+DD2+Xc8/MN0GYloFb8kAIeMR01HXra+O7lNGIsqMXly00ETxQgeOjU' +
'YsRruGjbsIrtdVAh3XSJtWrXhZG/om5NdYCcv9u5fYc/X7j852QyUl4cWv4Eb6CayQGSfmmGefyqY9uoKqEoaTLxeDikC7w6xkqp' +
'hIIg+JWQDaJltIhEtscKFzgr3B0Q3bVIwO8Rq57bkmENsUQF2qhg0IFQtTR7qv+va//0vLqa513vDuRhe+0+E1hl3BXKheHBfkGQ' +
'yoM26Z3CagsJhdSpZSm13sZG3zPQgfCEvXsHc42L4+/Juym8AWY72BVDEOpDK8TrLv9VY1/MPpaTX7P7ZB/BUpd9BFMdtew2O2iv' +
'M9e71snpYXxmi3/L9OFuSEyv3NOHjFPQVWfIqwTtxhnkOB06c8P6h/u9BmdP3e07PfEN2b+O2Sn4aev4nNb1CZD7coWi/ewyNx2n' +
'cPtDem2IM2ls9EoEwofkALhYGVzDdyRUo1lAYDD4flglC46WMWRvv5UjWlsN3qZDthcTKDAokHKVyWDWnRIHNowHYWlLAxWGKNZS' +
'ghLNh2ojtdZt5m9s8FR7pH/VI5WyIeIImme0cJtVamRp3uao7prGjtecx4P1cumjAYY/JQKK2zuzu7yPSE929fTYax0gjuN54OHY' +
'a0TQcG1HjOlE0H3nAFP7mvEt/aZec6+s2cO513TLvabbQV5TOtkmDH1124tZQEOaJxWW8rAUkR+ZTLV2i8ee0a7Zdof44pomIWa7' +
'ts4w/lUnJYsPH0q51EU8WKFeiwDdbYkp6jNBNhBVQqCKS7SOq7phpsdBWDeILkJ3MczUAbj2lsOROqYITN1eJqEUVGibXnmdBuJG' +
'0BE052FJBpGZ28tE9W3hTAr6fEvVln533QcXRld4sYd6ik8sWtjliTVlVVqkThsstalDO528Hh9ZDLzxBi7ZZ2HkRZTdDAXpta9M' +
'sMJvLxCtIHdvyK86GmlRIGvb6VeojRPVBZQo1CyeOmk2vjhcu9zze9Ji7IUlXnO/6fpVELSbnoMAkkUQFMiLEbVbxrFS5XgvEQZy' +
'tGOxloFZTeNwXR8Yxxoehtrqq3T7Db6wubatygBHBfEA2AFXGoLbq6ahqJnZHRUPcRzKTnGYZEm7OZFvQZQChhI2icKPmzQtivL5' +
'2rjN55mg1dMVwIkW2za1dRMt2bDuI7g9do9Ll04HixF8oE2w7yfULsVBR4ug8JfTG7SZOroPFGYYXQH4wOU0jGztB643zoDzwCkO' +
'9pYzwS8Gy+YFO4LIUP+FSDkSlAd/O3oNh56grDXpPEm4TKE09Gnx+pQxEoLj0gp0+LIeMeN6hEKrz7GyMoqPAkkDJB7GQzj7cR2S' +
'ndIp93u0WLVX0esVr3WSLvzGv/qQovwYrrlTXPlqn9hTByV0Swbdp3YhlOFJUrhFPVzqXcdJVy1w4IJy4qJTfKAQULRycLCsdqcC' +
'GyGGKTIc9wJ6AFp48TsFraBvbi/W8VQ7t9drxlydP72TYlEWi/ynQjS0PdQuvQ+TiUL9AadZBTbxbeK0LoOuMfFxEwT7kuUSi3qV' +
'6Bl4iujZN/Fr7r/atOeBzE7PMcvEMRuW4cuaQ4gtHergGbPQnTGCUlUbpzzkjAl5l7hdbCbieOHWUH5+SudHoTqEfMKLIIYSPsef' +
'pXKgsfbEMamLmIVm8RL1xu+pL5iWLWKdpx+WQuGU4fd2NYcrSLBESC1EWhN/VJRt9uTQeOomRUo3d0pXgIaiKDOc5+AkmYKqPJiV' +
'W9KOw6IeiB6lVkC6qhl2ik1t4oLBWxMvMRzZLAG8ebf7FlOPMeVq32pugBm6zzHBX91l8eXHqIvCQ0hK6lRUcr1WJZdT6LGBSmA5' +
'1x704jnClEZ3zdtcOEVfneb7HjZs0MYR8r20c+vgpzAsDr6uaWPboGKHUDGwKDPBA07/rhESr1G42DO8ZtViC4Ato2tL4qdSIVtP' +
'HMmjqt8wwBnEN4Owb7+wsEca/Xctx5VNqA8mK89rIbjqkisKUFaP8luN228yZqYvJoRXSNctRkuudvuk1oKnAKyV8e6eG17/F4j2' +
'gE8p7PwCvlZ90nj/v+O54A08F8D3TIHstSOcfMCx4CIrNoUN7kuOhWcsoqEd/gZmN7Ht+paKn+dLzdOImLrDoBY++Mb4/tV3M067' +
'8TFGFm9k8FhEyPWB6JxfgMlmuY2OkFEXGNoAdw0M1CW5xyECwo4c3OtVgCHQeWTxMj1s4+Xnf/kYI0AfKo2JEZ0+/w2TqcUJOvO3' +
'6POpuJIKCkZ8OUQwQmg2JBCMkBeuZBjPeUrJXCYG2WTx5Zt2rA+3kKCBxCkMJPiI5pBha2+NJhJNAW4kWTrL5SpsKYKemNV0GoW6' +
'kwgfGHIWCcN5F7GhpzWeFzR8KOj5vaSGuL+HxPQtt09q9vlW4pB6666wqyMcrJposbGOshOkTUSANsZo7wowNs6XGlTsib3JZSfa' +
'rRJ4ZV/gPGGiU7u6xBG9xkpmSSpkZsltgd7oIqMC//ryW5oWMPF8VeNUHNd2f3uEjdMn094Pxo9FpCn/pfeEh7LNjrzygJ+CmRJk' +
'vbYz3mvdIN+ZkLXAZNjDQJQUakAii3OLh7EO7Fyc0WjYRcSyOIsOdzy+lsjiDPieCRUKVzEgfnu2nKHgvUDTF16PIOPzM8DvkDYm' +
'DHxiYv74+ojORbJJV3wdpmWu4EW6jFqDIVZrt8/g5RbKiouSLANPusOeei6D0lOaGzvUPggQi7IEAQXS4TYp07MCpkCJTe0EhVC3' +
'r30BnwlM+FpBWrSYNyjmopwD1AkJZSHH8Xa/rthtLB4Tw7pMgM/HRrrbprmxSA+rNE9zzO8C4xsdlvFuC1kc8KBdxHtjk6V5XjF6' +
'qyPOIrpsVw0VMQwUBjgiIVNnl3WybbiFUQOrcVA5t6/rzIretZuCwcfNHt8H7b0muZdJhfBreRDdOdQEu1rHfrxuuPvcoe4+HUpN' +
'EkPZEJOC6VrTDr+LbzFS+i+DayJIhGXYtcI2pyJ/v2dNieg+b5DzD+dxdr+5BwQ50tAjH/fPn/9qfEzujf19copgqSdRF6MF2FcD' +
'l7gthw7t/rrizGsLT5ryPYqheZ9VAITGTluXpl9999Mb0k2rpxJjSvLuNjp10FWhHcG1hWO9pP2OThp511m5a5RVNfe5uMtcx0b3' +
'uaYESLvUppG70km7UH6AeCZkL4gi6RFVeb4WXtrpKMx4EReKhuJ32/IKMVmWyXbxx3gvMGeLTDkdtEKT6UBoGde0O1rAZwUkQ0U8' +
'bd/X2Xx5AKJX0xlfRBUe/haONaEftNIUFZYSoHMRdhBPvwr47BbrmU/snKcr46ujJaKXBygOj+gtOu/dO2yaSYP35B3Am00GLAYm' +
'QmyB6MDjdPCW18Nsxxki5pzGzsghd+oE2eyAVWLOLOoNZAaEBK1mnun7kadvzc+TPCP5pZMnUJQk+WWSZ0NKmtfUaSp1dhFQd2/e' +
'6g4G3FuRsYuyjWDNRRPAKjZSSEinHXph1R22jfCTmXaZQW2+uHBdeo3ilUVVrFnWu2aZvGbZb+oraaFp9Ed9qCUwxTKLDvWGonMv' +
'S/YdRwruvlPCfxaCMT7TxYiqKYBUHRUnqqZEkxZVcQLCAz2CJN+BwGNCQUtygViuNShgMMfB9IlvLR3ldlj9PnUHOoeVzdxpCU/o' +
'bRXYeKmI0FFbReVmUUhH1mVR5BlL5PwjPR7hBi5pq4H3LYOVHzOUMBrwPhm/17gNU4U5bOlojW3b3xD2fEWwZcU5CJEKWZQArWSG' +
'bEkpz5AYHaNlXJBKdtBKOr0qock1mQkPkoPj/iostzK3vOGTq+zEUAKCUBUJ4vcAQZ5C4zcA5GQLFwaML7cZOF/M59c6DNVrhXzE' +
'cOPlZkChDbUPgvKhX8Sx51awy8J1xZdfcM0g6LRdUY0wNrSRcOhdzHzLgMRHpRTFM0ne/2JMylxKPBEMyN6wTri8AJdEWpiPaZVZ' +
'stx10nT1TT/iU914DP7YANJeZMnXle6LK8dHWvnbytMZEQy2DKGaVguHWbanDQDvzIci9PY26RzfBkZcIrDytsLyLWPlJ71uyXbD' +
'WREmTVk7i50EJuRAKbSnUthIQkQVsi8Nf6+ynLVrMyViphUuCgt6Khcbys9nCtN6V+VTEsqFuoL1NfOTDupdgSMCRZRR5IJhmh3p' +
'y/dkb6RhDCgmpMeB8LAhTls23/roaj7YrvgO+w1nfcD3oDtNj1+k+QI5t3DiYPq5IvUPGNOF8012r+np2WW8pT+sgT15hGTHHxUJ' +
'omhgTitvoAirKRJEtfPHPyppWSAtnbxRf4gW96d0ZpySTbyLCKhuBCxVpxgY1laxcbhfYk5gIe3EEs+Ssl1/iBZ9xirq1ABABj41' +
'YLMGgnVN2b6tGp7o36kpD7NuB+uqk74E9MGsZxj+UTmHysh8kAohMh9+vnD4Tyk0Tm0n3v0de1l+TTODPKYQHV2RVxZOAxMrhtnB' +
'5xH/05H2lrZEcJarPutXzxIz5PdwGlp+S60qkhLCpkRBJnVXmw8aH2HlAyG54nM6D7XHazINOZ3bz0Abldt/lqC63WpVd4WJ0eSG' +
'XuZcdVBNO+qmfmG9dDtr1m/nLcQerauMEqcrD72c+7JIW9fcrtZZdPg5Kl2Ypzg/KfmjNEdqmeySukMFrVCAIHqyzQXCsuQS8YWl' +
'g73FWuxWD9gSqrz9Eb8yNzjFWcu6HigMAcDOWbhjuj/CE0Ywov/qnqx0pQ+SyG5HYwUp7yG9fdzhZR4WViHaJ9Qt9nRnYY+v0OH+' +
'PrfbVzgwoOA3jrvUmZEEC4SieHXjlsN2/EF7y9xy+1ZaxmXmsCUMWwqWT7ODnBMc/u6GcDEXIVyl+RGfGJZimyt0jeJoP4rsiLo3' +
'2nHER9SOcZ8whhwjGrRt456AQIMU1LbZtnonO2oWoZxg+euo9wlmIbfPYxp2Hi1is8NETsJ1zP597EVer6Wc0uGcVdXcXWbpw0Ga' +
'u/h3D/5wyidvacLCR7pCNHUl6lGaujLdgZr8iSd40jp9L5KcUkh3fPL5NerpBvSaj0LY9MF4zbLTZpWSENPtJb0yHtG/kk2tz5BG' +
'BWAawTF9aT9Ajzr9RplPghpL9TKZ23fL5IV3t0xqTI7LM5ub/mSZjMFlaiy32zl1qpwCy8REJke/4vw9jaeTZTIaSj+8PDOTWW6v' +
'Fg7lcKoE5nK7BRAkXKHllZ5nJ0K+EU97HuEXGy/ulWB0ewCnF+LsNFXSwhkkjUUIBxd5EIhGjDQDoYdUCLSYvzw+H7M4R/C0yG6N' +
'btAlOEkX6SFepsbtG+P7aIdYl89/M1JjD46EZXTMkiW0SdTD+c0+/83Yx2fMW/+X+0SQ21VubDHKOlC4wRP0SpyJcbya23dVkgWY' +
'L3nyYrm1kpW1iw+b0/Yuh6mDRSdzfmO5jbKv01X86nSbJ6PxbZ6UOUzRu7hLDh/mt9LEoZCHIY5Xo9/b1nTKRi8t6s8KBpmCaSm+' +
'xOw2PpMN5ND7VSPKw41Pn2oCI34pf6S2TuCi1p8qaX8twmZ8LmVNFxfxGL+pXehsU49AOlO+p22Nt6fUq9o04ehUaJcVAGyOev3t' +
'6pS2e1/oli90GbEC1v++x+5khU3MXsuBDW/3BHDPAfRd2K01ltNokaUPDDC/0WEDqZtbpOJlupPn0mDRvV0SWpyL/c61XDM6bOSj' +
'a3EuNirH8ifFTZ2FrvyQQ5rHX2/j+MPrKLvtlO0xptgljqsHFzveE74mtNAg3mrZtgswbChFmA1OWolAWCCWcljHPKgQxoy/wieO' +
'OFI71mE3zrfDW1H6WQPx7RxX4UCk9XX5QKQB6QAhtoFOq9ejl1UgbVsnTBcd2XB1uBP57JZ+VotiwJTZTmHS1bFOEXTGCKJDPdKV' +
'aUU+rR7bk4prLVHXc2r4E2csHVll8uxWS4EIRnNAox4KvullxmgJhWxZvO8cBMuHQPGhQbTtz125WsVC358FzlzervhFv2VNP/YO' +
'kQwdQREKL/DMrFGWxZindYU0rqSCS8TGKsmXqYSlUFwL+TI6zIFr/DSGpGYgT/yO+iMzvBs218OuM6dypsFrSs8tsKrBbA2vc1R6' +
'V48jJw8ItOP4ccg4fjxzA40SSM4vtrkeH/udkIVRhXmjvk2LI6cx1H7Q7twFvuh9C71+21BMZChsmjC85VeWFXAJAm9CZuamz9u0' +
'2Kg/13QXKNd5woksvp21UcWGRci+iFTxBzicNScy8wYcCY6IXOOO5u7oDd2IlEoVzxo/E6kfYAvY3MdZFidSzGc1Vof73U7Bm8BR' +
'8HcVnwk4DKSrEi+CPKh13sOXFpuJ/Mzq9ZJRb1YKiuLtqmx2pzmcihZ9+mRomRpqNzgBo9JTEK8FRnMME9CokLfRMdpERmRs4sPn' +
'v2XJMjKiwynORzozu5CABgT2TDzBL9NhY+dRuMlhfosKIXzAOj4kZ55jgl/I0kNSS7pR0S3JiTTjTK5nFe/TQ5LKNZ2SUyT/fcyS' +
'fZoBserNaBBRhyabre9dk4QQVMwsOaCKyWmIhMzrijiwih4jlDkg+WQvIJX4qVhHae735XhvbaTOxCMiKMVXK/xVNs4zmfWqxX0E' +
'x3lRFz8m9PkIy48dKEEOkeDFS6cILSsCxtpoRORNW50UYtHwi/ES61YvynPj16E7tK+PTu3z17qSo0zOqMN3YtrqFlG/LY/291mU' +
'qJ+Rb9PN/UG9tkzzfbJMb2SxikcYL++zk5yO8wC5c+LknMouUU0fuARDVlqUlC6tsTAYLcBgtAAD4yKpwRq6cQlgEVokgEEWAkpl' +
'elyg6dHydDACajHpsanFeh5rSDzX+JmfhtDukPIwPBdjChmmP/A1st72fEUvbs81PqsWO+n2PBFReSHZgiUiFHit7s6SXXmjgsa+' +
'kdFJ4nCHlA3GrcLsvUyzY0pKQocoN/af/znNRw3qd6S+3M7/bK23xFjAL4utwsS+jQ6rXXx7puRCyZmRCyMPLSm7mEtdO6gNzsPV' +
'rjx8lby28a0toU6HLN0VySsA9r3oTrwNc4g6EKpotVsIMLvqeX5m5pkSY3WZX5h5gd/mXFP9S3a6XZ3Hq/NkdRmvLqNPn6QHj+e5' +
'ubo8XxHjeJmvzvDLgT+3j863jG+/612aZrer5y5iqxTnQTKnd8mLw13dc3A/T54fiLE8H+dnOlmdx/fEWF6O8wuFVtwP9Q4czeN5' +
'/DAGw+LycjSPF/6H3N3L83EiF5pUhTpAbo/ypMm30fqkzhnJKNgGRkx3xCzYDf+nTKCGbbL25rHlsX+XV2l2Nfe3n45d7sQzxVkK' +
'A8tcApPoXPylfo5SjCnFNHKMMgsWu2gVv91GxxgMw4sL2oZ38aHcQPDL5r+eZ2XeSzDRkkuVYQ7+fiTGX6CQubIu5DJbWedHifw6' +
'OcK9xXmyss5jqPwyW1wmK+sCfzzKzIptvmPetlNytM7476VkVmwAHyBvUxYjrWLNaeySIqlTy9NSroiiJBhGw9FIF4zeniEq1LI2' +
'9g/44jz5i3UeP5DFZfIX6zJ+aI+6qzpzDJm/8DEIPWGk6llx51LcaXZfT8VeaPKKrUCtF29cihtns2i1qbb6N3BFN10jDRDGFdpK' +
'o6fRLVr09hg3tqt63Ar0/W0F2t7u32/a84ZYdNBnQRvdolENMk/5I0J1TEPWv1ussujhPx6SdXz74Uw+XMiHqHWX+BApm8SHaPRY' +
'xN+jsPLhbEJLIIb8wwW2Df4rbx/Fq9g2+NWVAkqH5/4GdVTUB94YUV/BUtKiv0v7oXgWVFnxLP4akcVujHBD2tZB98sPu0YX6RP4' +
'YCE5j9+H6ImbDULMuxL9gXOooPr50LFvfmgGH1b7ZuMuhqlGLNanXPmwGUKm7RIM08DITMz+5l8ft6fH7g0i12ikA8xiVd77kMxN' +
'evcheTGHf1vztzTSTFPyIRn7FqA9lKg0BpZgfkvBABXlJ1j+GnyGvCpsnzk0qiXC+/Dz3L778PML9+7Dz10JaGDRWP7kw89jMPKb' +
'/uT2w8+QuZQyYcrscDQ3UhKqSS0PKdKwYqrbeI8a0czIP/93IxVYD2Lc7wHDcb83IMlten/KUg764L+On+OLCqNRUe8i3Z26c2Wu' +
't9aZrLeWstD+bKGv+aq1RmUwxy9diw32CI8sdrhZFE/9ok1mtF7FEOLduKuuu1806269boO3/TJE2tiNLeB5w6ayBn8r3vax/XbY' +
'OEe6buKjjG+TTPdkwPhbqfau43bdDUSLffab8ILoRIpw6LZRj5AoHavDWEZQr/9lLqOBgtG4B1WKPcS7QNEC+CgWfTNZ/1K/6RY3' +
'Nfd8n98L3eLmMNitXUxv7eB7pvomk08Xfo/pbjp4L3DNllao+0t9I8iPcQTJnIu/T1myig8nOUXK4v50AjEFdgRzlWTWeYyt8cgF' +
'rl3w2kVckzSTQ7z8UDw3qZ4LxGOT6rFAPMXVa3ifdSb440KgFuvMf1zQO11v6ks4TL0oiMCx4kZs6cU3lSUlOnz+W4L8T/EhzoDu' +
'6RAZ2yg/xcjulu1a+J/kDa2R+WDYzlfYw97BlmG5TGOfu1dsIdl5rnbWPTGyy1ztrYEmkexsHuPsKISx7ML/QnlMnkLZeaIUm8jF' +
'+rkJexZ4Syc+Sf3gE6H8KDEjys9qV0LUB0Mxhd1aBaGYxu7ELSlRS2tm7T+1Rl/USO1alb6oktqTqagzbFFrGitSNstztql4b6xT' +
'CIMBD94hzj4C6AE8zVm0qyzzkiwuWskbV/YXb5JD8Cjn4b3FPJXi8cG8DE5xqmM2Wkk2ZdwgzmzOX1bMpXw1plS8+TZfvfRntmQb' +
'xmcu4plyxlXPXDTPKDYXVn7U4sJqX5SvXtLpjPmSAqRCE4Yscn9wjF7/6u9bqGrPld3mE7V7yr7pDO1Sxpx66qDT9hldn9ONZphd' +
'zZBzXPaG9XGMUuAS5tgN1Fgheq8SNrfvVgl74cC/ijMI7x+3c4EEXiVsbDnO6Hd0QBwriOqiw0UfsaLnb1cJM+loTGm9l8RAiE5k' +
'xYhUD0xWx+2YOgpvUg0wq3caAadFCivYPMZ5CieTYPsFUm3J4/Zlydc7Q1nU09bRIvG6cqsV21Z0jiUxYhvt93EmSxHbOFp9TfDH' +
'j+lpzhcr/vl2Ge3iIgNosr79s3XcAfRgxfWeIrnvKk5Owh253H7+55Rwr0h8WKb5KVph74EzqNoL8ZUggbApucxqTXvJ2IwWgodR' +
'tqteSniVn7MZtVgol+bNtsLyIpdeJCkpJJJ4FBIWQIobD1msvNhxq3RvysZbtrouN7kawcl9bH07pfLrIVYeKrbO4udF35IOjbD2' +
'vKwXit7jMwX65bbsIVL+dqXeOG0ejTDHFIEpaueQApI+j9CQSFizqMOCE2myQ0qqZKRRJYOILu3ShKOu0mgzMCoYCCI6Y2mZDRnd' +
'IfOh3VMMFNOAdNcGzCRud01gWSKNdvWwugwFpzbgwjXJsC/JL0Sse3pcCqO4eQEIwWuLOW/N3t6aO6uDGZcUAWU6NnUb0jLrIXNI' +
'THuIjGgZ55Gc1mD3+f/dJ4eW0PNWur/2JRR0oyzBNAXO+8FoY+TgPCYb2GWFC747Sl7yCDmjAdQ6Zg04DPRRagotkOvcvpg9ZT/l' +
'XHOsw+7EADXOqgZu9RmEiuDKbTPBp7xTbHUJhgD5V1md6lxzbAgpDyShZI7lEeYSNyDeQAhx34J7GjeDLgWjjtVEanNlny7v0aC8' +
'1fKwC7dDPbBYWJ2vNvq3xvRy1rcrsPedSLagLybJ5PCdtuSD7UbiFnmwXcZTpALLU+UCy2uj0Ggai5aX0zaWpbpTetSYhny/aRry' +
'fck09HOaHE4aGcdjTRnHY493Up6XVKJdXt5nH9twMc+ob4fMr81372rQxSlFl2Ta6QDGzxB6hIvdWygJLsFvtc7i56UfQ/HMWdHI' +
'9xs5N93/5Q19Pi6PqIqvKd4byzTNVvEB+ZgFWmkG51oWH9P7PDWEWlOoREJkLyV5o4R43cG1TZKlRryLeGyHgW6PZTnMpdvwu9vd' +
'mewuo18FzNn49TwTnyBm1K781N2lQ/MV/13E08XcK56+jHeXxwLdiqYLe/7drYnpMcIRMRY/Jcf5d9xczC3CzIXLX5+ynbgubM9O' +
'MKqagfeZKEAL474PT9L5d7cCDCxDm9vPsNrIEWgS6HQ/SY70vHmoSYdWrktaXQrH+gpakB+jJ8r5yp42JOvewoZvtDuBGdDJUAp/' +
'6jum7TFWPMfgQQp/Uemh/xk4jesTQH55n+gW/Sbeo9n853swTkxUm0UKh4AGpfgbnNTaw6w+2Z3201P7vLRPkisStT02XagPUmI0' +
'3KKyGE+kmRHvj/cAngYTbWGWWBWbHCn4SY9ZeanYFpbIan68P4OlQ2Sx4k/HBhe4AQ9bUAKM1DxmybF2pDrqaepIJ/A22q3neC67' +
'CuiMQhVQVXVOQFFRIfhu8GZ5bJQ3L+NAha+xqiazqyazu6ZFvNtdpEZVwoJTNaaSFuRvPKTLD8bc+LN1vN/tfm9btmO8hFNiAa7t' +
'C/y4PHYdCzOj+gL+Wq9qNX+lJ8kmck666yXxriiu1iM/OVKOl6Ji6Qo1Cb4cnGbw41L3CMPY8KdY24Jf7zjjxGEJnLorYHDEOYtp' +
'1rLISA/gT9vFxj6p0quh6S7KMomfAG00P0XJDgaQN0rqSd68Wk8WD/HJ3Bj0gOlGPWCPHQZ+vvXIopTzG9j3vV6FFr/cOhP+Uxmg' +
'iG+6Uduma7Rr4NxCrNe7FVWgz/TE2zAp7Py8LZOmdV9pcuUtLJ8oPYatD5mNh0ztQ502Jvj0+BDlPZ9uLK3NLl1Eu1e74zaavxoX' +
'5PuG8Y4Ss9eh1Rck0RjUZliJKCJmeiA5xQCsJR4U0z6Q3F9eLfBCra7Y04HysvKyYY9ihcUmX9y/iPtX0FhKQ6H04V3dZZHxAx8O' +
'PWJE6/tDsiv2hrw43cqdsC1HlRpjsdRkPfWu2v5aBR44QdTjDJEd/LpykuF1vufwH/3Vmi3VmvVqa9vuAHRrOwThq6c4Iv+36Ma2' +
'ZDKyRMaDazCnjJirZTYhMWkF3laVXmDxqiJLeaXslarMRCrjSZk3r8PiKmPThcFte7rqq66nIZz0QQQGwqI25bS/2H+vQL59nZ/i' +
'HXhfUwMZpmZVwrFDufCJER1E8t77X4xDWklYMAIppCbj0kXJ1I/gHF7Rlabvjkw3lQv2HfQedoJm7z8da57lPGNz33JlojJ/coIp' +
'LJ0k/cfECZUMmCt51hJjXxaBfyBtE8O/umPv1Ifwt0kuEVUPeMh88pvM+psGHycD3ENypq66gXoY3WCPu0PZkHgOp9MYgp3x35Kz' +
'ZJggphF2iwj087whtYbEyE+XeUNuheuZMw8qZ9OXT3xqX0HonZ+KZuaZQ/JT0bg8c7pnR346Q3ECFRTiiKihkD6uqMJU2mBe3wZT' +
'bYP5hDYM6gf9hG+ZIxXSo2lJP0Xrdc2Q/vZapz+qx+nprc4CrzHAqyDL9PQWrD7w4wLWkLfcKAJ/eRwWIFHbVjjKKMX828Le83O0' +
'Sv/d4JNlHj4T4M3AjOR5/8sglL4CofTbIJS+AqH0nwShBINblIEkDbyQGQrWqZFmi7jN1eFEDDAcQ3nmB+hB3R3Dp0sBwpPUEUdM' +
'oQKTJ2kiThfkgFcoVQQ0cLwqqQq42G6vEXU0lS5w6om6mjqXO2CQgIwceh+Bl5//bbmLU/TdgyyDss4myeRMQzAP02wBy1JpFKxl' +
'pSHyQk4rKMuPETBOlNb9NFtYZ5MR+HmBLOb425n/XTpHU32cBBweo7vGXSCoUc37aTOuUw38lM+ldHN3ffyH9lCWP8W3wuH22KuV' +
'pZ6XYwKO0xhkAm9SpBJqJ+1VYp70wDplh221UjeOhg+H5GOcF2dDFT2IVkuwWRLgMnhVxuFUJcqQHVLF6Wiqx0i72gt49F33K3iZ' +
'1pf8KuAh0Sp6/iE6RRWORWhT0hE1VZ3Q4s9inTBxV6wShtGMoeSOuI/A1Jp+jHb1BMftsUyl+cSX6y62ck18E9rUu8KVYLIWrdps' +
'uhAjm003Ffdm04cYUYhrNz28S7bA9YRWZ2IDLcmRj3CoYBCFdQ2UIEG0pQ4H/VfqcPiTYz8XOwJKJz71T58+gfg9xhySZSbEdM+z' +
'WqP76TdBwnamP5VRErZodYngB3fsFc6irwSbySo+RbttDM4fHrvHXWkp14UJ4sByDgQDtrJFluy2yHKSxYeCqPkIenHhd/8f/+d/' +
'K5icUwwJPMY5uDoiyFFQrAOx3P+uCiDs2TBrFtPQa3oifxuTU9HPfAfxccvF8xn+nbjWgNzueuOkLFs/pNlKwiK3hThJJVAal/5W' +
'cC5f6Mys/ATvUIYF5mMdLeM9SWqq5HWyrKBpud/lMYTxygaMYJKMmUVHY8v1huuG2RllXqiwLu7CNYjkyrT2b3xwonnQbHvwi+wI' +
'qHVvk0P8D3OLhkjoCaQEv7Or3eRpDjl/MK1iXUBWh403rtAlgKxJHUL5Phx3rOlHUSu85U9MLOqMJq3VNkvVK28hE8sfrCzKktOl' +
'bQFkURbjtP/06fo9OGikNcuPSBR/TF448G8j2COP5if0a+RHmMf2VJ3y+ZnxdVLyKOTRCMIxjPyCdy5mWK0GuBdcYSA5M5JfmOm0' +
'JV3H2yQ/s4kDv/WYG6ri8HPiDC5uXl+76Twpg1ljhRUsSCo51yKLPv9/aW5E2SlZ3u+iVZpjZtZ/TmW9tU7LVaK3jtH9bpWB0rkl' +
'qyj7IGdESXdzLcnly5tnlDlRuL6ZwSMvdensnNGs+EvHo4nEmHoWSfWq4L1WKDSL+bqLLjH0Dv58wfjPGq3VsVVyzEHMCEmO8xJ+' +
'nCf8r0mliR437bmJIOmYw0x8KSLGWp+ipMZB5ZRPKYyzUsrAvqiFQsSEZvNPgBAsXqvD87CKdwAY37fc8i8KPLeulLeWSXlr6TWR' +
'Bq0Yfm+A1PrYnRmlKQi1yzE4dMDRj/2AKYm6/DN6oQWYVI/JhzjX7rVfllT13TsklTSD9+Qd5YQh7nuN5JGu11c4wPGz0/X6nf0e' +
'ySlx6sLf9P3ErbmbxeklPSIXN/uLT/re8AWSw6OOiOZVtoctCVRW3JdIkv8hWsrb08/z5EM1/7EkBEXBjwuhoKziP4WfAB9/WfZ1' +
'PPpVwFVjC1JhjGPrfPc409+/e5R00fvjXN31omz/NV/Woxn/XaJISGuF1yke2by0+EPYg+ON9Dk/W/EZ/oFQ+wCtFvdH7IiXwJY8' +
'0whONBwVWipUVVXws7WF37bc+AEDuU67q2IjyeC8TE/px3gXA8LouUjuDZiDwynmZ49OJdSfC5xjuzwYukxCVfOdtrTlV2wfg15E' +
'27MfaHeNxtHJL4tp87OWX+nvo8PqFic1qN7gh6qgi9wtu44xNxDArT+mu1NUADqJsYrhbN9H2RIPecnIuW21WfJVgZkP+crAQAcg' +
'DVWWS7Wat+0n3maXfsS5azmYi6/9lCtLmkAGphms7aZjROpNo9eYTq45gzgl8lGRF76ALrA7xzm7jlW2kHHWwN60BvKm9VVMvLwT' +
'kQRsDdoGcr455TRASrDihsoyoaea1VXnFvOoXh3c6AJ01mtDDj6qqQ05+Wgfoa1yihSHxx/eksWWnLL7GP/B0sW9P70l6y1ZR7s8' +
'5v/i3edjFeKLoRN86UGgBZh1iJHeoyksNZJTvIe1ySnuS3vPYvunLI4lxvqKBr6L5am0+MpWUNMKKn3pIdp9GI2rjA2DfE/u1VBW' +
'NKVWIgDEvOpM8HzX8bpSgkOuT/gRljuL17TNxuHa5Z6Rxm1unJ2uF+7S1RYA66zre663vtFuMd41aWJG/Vxv+E0eYQyScTpPoGtq' +
'sWx0Y6bq4yx9wpeFKGC6UhaoYZ4hMR2VEok6xHRYPRjUdKZXUC1BHUzx1eKL1CSSTuMKvCYYDbB4lyfrYktsaUWXThftqpQTDbXV' +
'8OUJiCQmMJ1zqvT0ONpz7oq0lxDBOa0SrjR4wYY0IkBDMJiB/UkThdPdnWqKqqeTl7XBVGuom9o4YP84PUE51SbbioIEowCQw6FK' +
'zZAtiOBFFvKLgpWIStlOuxfw0yanlOSkf4aqO4TYU7WIj0Gdu1jH+rns1bjEN8gtuUFuyc1wbknen9idk00y7knEzofEKYt7lms6' +
'YkxoeTUw/R6DakcokXYERKqX3mPbFLPFV49uxfDvj8aVbaWWudGlPl3e3A2D4QleULjwf6TJoW+RlDVcnw/YJlKueM2wBJBSHrM/' +
'uwTSzLeXBFJUzHZnW6FCh9so6YkQ7M7qTF7K7K/OLN5sDmilKT6o9t3tQLPWI+k33AWq1DpXbgJC9aDBtI1hlunnjG0vnOskJPUE' +
'CclpHMD/J05LOnDtKmx+nhze9xI91ZOKA0jAIkjhXa3AFHeSGoBVrXuriloqqufFePzqKwzJivIt6Air6JACdeEuXaLOsIl3wIWU' +
'7o9git9tUUk/pgAphN9AdU8P0Bmoulf5cQ/x/vKn8+2SxDjIyfo2tvAlv7cla9c6EkkekgPwXIgiwAgtSeRrKTS5ZghAnAQYUkyX' +
'OMUzaw3BRuOkvpmso8lNaRFqPGP5nvap23UEfs5R17NU86Q90onz6w3rRVsASwUljtcGtngsuzdLf4kPZf8+HxtvDqvI+GYXLRNA' +
'06fFUBlrzL/1C/pVDPBWZzjW93t13AvtdJUap2gfgR1nFe9inA7GGkvCTFgme44cWH3+K8bvfYwzBOinh00MyX2MY5Sl95Zs21kl' +
'+3z+K180s3cMtjH2nqyj/DR7xxgxPfs9WWT3p3j2jgXE9Pz3ZLNN8a5PTC98X2jiD+luPXvnOsR02XuyOaT7WNQXviebJDqcZu+c' +
'gJi++57kuwTuOsD8YZc15B/iXXxKD1XVcb68X0FWt9k7xyamz94TFAMz/iLHf08W0Wn2zp3yhuZxdozhRS7lzRA176MNNCYkpg/t' +
'T3fxXjTGfk8wTdTsnQNkSOz947vYgtX6/tMn3gz3vaSSPsyhv8C+jZQY+Ad9D8m7T3PHl+Jit9HDfLmL9sdyOjzHDIeggTwfg+a/' +
'TlC/h+HFEMsswlBMY7mLsjgpgTAYli3zoVXmUNlmaHme5vQXovuUMMoI80SKyb55vkhPJiNbyIxgh6QjR9/zsXFKDiecwEaeLjKg' +
'puZRY8nhBOPW0ljH1Ykq7nrprIP+9gGMdLJIT6Pn0EoCCDzzlB7hz66mKivKWEfL+BSpYM6kAwZ2So8Eu6Yw7m1atjZUlGCrcXmW' +
's5bygMzUcCQGYesTxWYWTAmdwksCAkzPN1obsuWyieW4Y5iIzb5ONk15MKZrbx3ftFJk9suDIV2564Y8SN1+YdDcPvCcC2X3VtaA' +
'7QNcVixT1S0MFD6lRx2bNt5mIdyu34I7jssfnDLd3VBU64bNu7w9jqd7LvCVjxgs3mnh4UXUmpiyBQWDfk0F3sRiXsuA3zxbrdf+' +
'el1jvs9RwcpRwcrrGZvyszPPkzF8lQsBLNs5hTS6eTJho985JRl3nzaWnx3Tg86cKLag/IwgcjPf1q5OysLDSf5BbsL1DOA63Egh' +
'ADA3bveQDvhjkn/+l49xkht/uUe0QpyfPv8VMt8t4WDEkNZR27Y6sbzxLTWhW7+EN917EheyMoVrM5vK+2DjrouLyXTrNdZnvjp7' +
'adhW6RaTSWGdnraV8jqU7bt4sVGVZnnJldGuZrhMvjtpo1qGHR9hlriADvHH2IBsqGmO3EOwnvQjPtVHcHJ7kLJ6DgBnOkAaw0N9' +
'7RzOFXV9bEHS6bFrTw4Aa3JHuKR8JuPaDpc5fBJlk9tbKOVMpDxrogLHHo1+V2ZioyER557J7J6s44czOVz6c1Sg9gFnJPoAeTiK' +
'WCFy+M86PZzmN1PbNuj0eDZ+jH5ebaNDQvLokJt5nCXrcmaf4vPp1S7ZHOY3SCKV4bqAq3+I8hjGdH6zT1arXXyjtYZWR9KQk0YZ' +
'uZ/i8+n25n/8P//3DcFJaNJgEM6Uckn+saZBvb7E+e2SnMmFbKIj4SxIPFe54iXWYeR0ADnf8nhixBYpB16UEQDUOG1CTfuzE2ji' +
'hWS4zjgop7UO9eDhOugc/jP++PqnV9/9/Wvjj2/eGt+/+eHtTz++eWvcHqNleophT72PdiNeFLr1a5BRT8kxNX7+/FcQCzHyF0RB' +
'kXo4vYN9NzKW0R6KIqF5pbUs0z3U8jHd3e9j4xZCilcx3jLj/C/3MTrH8nS/gLjuPZImj4gBMwlzwqfGCQDXMdRxX0bvPEf6TdwF' +
'cDqDalTpXqsYoQaxkceZ8R/WacabAa3+D1BPbGwi+Io9pJVPeBQ0NJ4AUjslxnEXLcFjl+cpgQ0lOiWHiEBoRLw8ZakFdXz+vw7L' +
'lJMlZLx3AAcu86jt0iWcUaj+QSbW1LhdRHlsOGyEehrsDtj7r3/8zzAi3343h0knFLZfzzObXGZmSLLzjHoku8wcm5zi8+wmuz/E' +
'N4/EQFUOyJGhHLWxoAMFmc8L5sc4Xt08gq7EFT2lUkblSpdZtPwAtQo1DPzUWDHDspBZYEbDot70lIt6o1NRq9QAGvCC6/sMqxTK' +
'G9RJIbAR3++4clEkHRaVolJXtNWXOoCqHcDVvaIgZdVXFT1QfNVXhsF1W7XWEGtlvOxDkh+hVlR3y8/HggwLUl/+KqgSVeGiSlY1' +
'lLni9bv0tMWWopZcthS7inm6/ocZgDq0Ui3v/+KrFveLBe8so9KjaxMhkCs/gs1ZVF6o4mq3Uf4CMcCQmQhq5wp0WdKVOk1t9leP' +
'd18pcJXvYSnG2R/jU5TsShMVx0mok77Qyu/AwvJ3KxmwiZ6CXfowj2Ejf/j06ebZwnVX4rhGgH2y3M5jK8n/kOb5p0+xFe+SU/zp' +
'E+zsSZxbu/iwOW1fzD0PlXMeYbFJNoBBmpWxHcBHyU/B0ljPvfp805ohD0J+H32E3fGAC1rdwIxJsYPBrgSLvExh+7EVYQPwmpWV' +
'ncHWRQBgs7KyC2ZlYQRgLIASwfu00Eg+bvqNbhalQnH8qItZajWafWzRSYvUfEU5+Uz8uOk8rZSPsEKX8A8Mw7YzC9gp+fGwwIHi' +
'4AnYQYud/TZL9sYu2WxPcJXb1iJ4aFSOnyTBw6SpSwHFZHlpBTPLCfkHVPJ8eZtZ/qzdr4jGQF4SE7jLQkHxVkV+QUFsaE/5oqem' +
'VVJ0sNgw6Q+/ia0YIP3ACoMlg22W/A5iyRUg8drhC/vAKc72yeHzv+QnsGtiQFMuOFxvl3DqF0nMRs2F9KUTBPK685rQlEOOZ3K8' +
'iM9ZgczJI37w/Pj0qbqCp5R0odg2hTwPwj7I+cmLqZLT+HieA8boNgcAfCGiT+kkGQeWMzItbzQWy7LkfICEytal9ogHQTuONS0f' +
'wbSOesRXo40vNSvbG93MVKyaKxMUq/lBu7QG7ECC8RjY4GTCmzwaOxW8m3oS1FvLq6F0P3a2AjOT4h0169ByWgOZ5FaabRn4dNO7' +
'hbKhbCQc3MoEAfFICzuolRGjQX2bMFfY87zGcLiVBXYYwKaagaFmBorDIZwosyqAiehBKJiYhJ46CcUpEqhPOc4kGYdWUM5Dp4/6' +
'Dnu/y7t+PJseOV4mDjmezdt6h1FnFo7gtg6Gox8dLkpoh0M7gcLhIBBpuy6FhCH7tl+wBlcj5fTvFS50NqW1zcLRjpPnTZKx+PXa' +
'IRGWk+N5ggOhwO+OgJM4XibUU69OXLjK2OhuGNhBq0M3hg4FcmlloSg9fCR9ryV1w1Xd7sN+O7UCpdepttfdstPdcNBOqYT+N/mF' +
'OsbL9KzaEMAAeNo42UeN1aqlx7lELx9uqToEXPUYiqly3GuCJ1uHRenjama73jCDcrXpBaxn9wHRAfqRcDiw7pm+sCH9CVv/Qlc7' +
'8ZLfsZd0Zha7cOmja/aBZO1LnrNRT48o064nq8DjVw1AI/gfBb2JsI2cYoxVj5NTatzivgdB6mmeY5xxtDfQjr5Os1M8KqHIlRpV' +
'yrhf1cKTJYxSso9/SB/GvhAixhRoABjrMrb277ylHE792bQDPwKj4UjaE9i5y2ddy585FhuNsdFDYkGwJU98m9AYet/WpBpowEVK' +
'S923P7z9/F+/+eHbV2/RWPeHN2/fvn5bM83haK5SI0tB4waJXdjwSvucEe0+/w190txuJxRgA6AoX3HO6jSaASsB8ATnwAC4jcB5' +
'DaiC0+d/gejQHAhxEk4gfBBGOUAqgOkN6lhH4NGqDG3Iip2j7SdCh3iMNZdEjQS07iQ6ff7nwkK4iLIFso6gWf/zXzf3ETGS/THO' +
'olWaGR/TZIWVI2HPId5kqWWVhjTomf/84+tvXn337Ss0o938+Ppb40+vfvjp1dvvXxk/vH7zw83s12V0jGc8BtVjNwQ+cnaTJYfN' +
'DcGvK41ARQXf/PDm+zfGH18Zf/ruzY+v3/70qqrEXjkr5haVRIfTLs7KanZxtBbVfPfmD2+MV9/96ZXx9tV//IcfpRrciNqOXdSA' +
'PA/F80ewTIgKvvn2m1c//ATWWuOPr9++/vGnN3IVzLXDoor8/lDWkEeHVVHBm+9ef2/88bXx9Y/fvv3p1XfG23/484+vv5eqgVTm' +
'btkh+TbKVlVF+Bev6Y+vv//833749g205R//4buvP/8XqRJnZUdVW9a7aF99T7xfxMJodvP9q2/eGF//pz+8/rHZEKiDxUUd23SX' +
'llUIox+OzKtvf/j7V9Xo/vGN8c3r7960DXCyrBqSH9KHYmBe/+O3r376/F/g8Vd/+Pat0iG+Yzur8luSql+5giZNkT++Mb5+9fan' +
'19+9Md6++f4PP34rt2NpR1U1i+ikm2fffv/n1z+++uObH41/fPPtH6uHmWt71cMw/bVj8vb1j6/+9O33xtevPv9XaMvr716//enb' +
'V9/Jk8Txba+aqZt4V9a0jqPTFoamYcGDPQ0iHxXjXRZv5vJSexdbsP38EO0BVlN9tjyxNeur0OXzecyzzY3fkrqlb71mse/c3H3V' +
'BqGNrTOJC+5tTFmXj2MLvMUkL60F+UN0mTfOKmaVp9VUuLsxN80xMrLPf4MUw+lhdc8ZkUWarHLzLC17yy5qIReObod7MJcNs10W' +
'byzoK2h7i92NQfYxWwKaKM4ojeHtK6OWiIuJa03AKuQaB9SV40+gfwQHkrZkyEtAaSZKO+3FqYslKTS9vRCQ1/lEaWMrDmCA9uB5' +
'vanMNSI1ECLCefRcPnfKsc4NMOcWsZLJ+hZGDKYz8uviCvr0Sb4Ga1u9ApuGDMPcRcfmRHQsVkzEoGS1gMS9vex+1WRoNk02HkEK' +
'RU/Mo5kmtK7e5JclAnhqI3hJNnQwwGITIMCZKrmxdGOk1cybUKNekMlqDBE/nfkOgQXQBlyhCb1M8tXYh+Q+Nv7Z92AIMxtLQvof' +
'IHFnPHSt8zEHslPaUBwmvNtTGoKWKIPSU2KyXvyL3tbWHGfF3KaJ7JnahAL8zCaW73XkR5SCRkHpWYNet1ZZXFrjRtWhuqXuZJ2M' +
'gxEMmblOxk6tqK53bh18KBzBhiBGIoDOuvVsuOGWtbm12uq9VNGgPEr8jxoBu3HS/SlLD6drjrrf6mwrMuu+Wa/nv3IfZeAT9EF6' +
'oQDbUtsVONspEwhb3yelJy90C+ys6yJqNnBLvKzLCHpTsQp0l4ZM4GIpDYlwNoeM44IBqIeO4imT0LKh/YWH8PYyN8U3AnDBpP5E' +
'sxO6o7FIkQaeOtA/nhvLLAFkwSnef/4reh44FjUqcwrfRlx7wYxGyeG+Ah7UHRFKsxnZclNBbV3heKr7OAqh6iWUxbSmlUaplyBc' +
'24yGNzNZt+zRfilT12qz2mDmtKaTU1gEKYEUjSYkKGs1YdU6Qf68/t29PfWl0g6PTHkrShms+q2FuftR1zgcDqlxKlKyJXixr3EB' +
'iloOMcvZKP3aEo9i6D0Qim1bbjgoZ+Wc0eUQGEiTTv0OAwV8DR1Ke/BsvQ4jezjrcHFIZHBIZOC0yOrouCyaZ8nzcOxbLHQmRRda' +
'A+1/JXtCBvRfgmoINgn+d9P0rTzAbPUBZncaA7WDpJyrHXF1gwbKrXWs5Q9YsDQgPrFY62rVNhs0XHWL4hpiTSJFlVzl6crn9Xpe' +
'vishxaTE472fNSuHgsuwKCjCv97P3pUzGhlSvYCxm/e6fQ/e/o6+r/caVSdbksxNdpckL+bwb226Jds5DUwc9WiR3ybJCFnmGoeL' +
'N0mSMQX3l4LN7IoKAP3NTLaVANZQ4kT7R3caPD/es99rKbqSgYnFk2QcIimVgq6Gq5Pb5rC+bHx0MIH+YJY7s0fKp6h1VW/oAWO3' +
'LBi0e7WsGD92I8YGU0sMUnz0vpZ8NQ6ULMRaMRwiNUGwhIzszL3KmQOPO8RUfDlQEygLztU1BWUSdKkqD1SKlqrkA4PF09hb3PQe' +
'bVAnZ57wkPw2X43bgcI99UCiYxezKzPLx5q8Vt+EXujmcQ9ae3LKbdiKWbk0sxzeZIs5asbFlpDC+ZMmL+DOXVrtCXgvmhfz/5Za' +
'1Jukydiy/dEkTZ5DeXEyFcYfib1d4LrhNEmjESiURnqZm4xV2wlcZ76c2XCbHFZz+f4L02KeLmyHl31pOd7MmnqK3IUdgU49tPry' +
'Tbu8iKbk2rXCaicLaRopNz2TVOGFSaMx004qTTNewu49jZfuzazZnpc3z/zp2o7imxl6dZylezNI1PJw/th6QEeNnEPZcMr388Pn' +
'CV9OLV/77ar83SqTh33rGsIY5SUNnEmuEr5RXelhSOwJCdd3jLBMtwjulUmgRLBMO0wCerZ96NV+b3inizXsS6qeAukYIykQjjmE' +
'tpN46XsB3QRaO9n14zxwZtU+nXP+ODw3PMOcCEzoN9VtuINlGLJshlcOPlL1g72BGOhaIQY4NogBXp8ZRpclB4iPqRDy2rRcSs9x' +
'H83LUi1Qlz06Tl6WLlxJm23IddULBi+hanapLwUn1ktqTWes++Rq54bUKGma2PwywP6QfkzzmRFlECBAjH2aLeNNWkLYYwLgdIgz' +
'+8s9Wl8ECB1cqfH+878eEoixSdJMidQHI9MP8cNrCDdRbEySjegLTCzNFScAaWKpdWzIDiPczFPZsKu/0Rp185J6s+oaGKZuXjq2' +
'dAktU3iNMeK3YXvhcx/ShRw8BcRk4jxC0EFF9w7GrEqmrLrCJg/pYkwtKcdAaBwjiA4sWYwx646xj8/xoS21EThv2YLWKVJcSyua' +
'tpquSzZhkEd2ABXZ1RWU3XkOZEC7ZBwS47htfD21ArgJR9PY7ztgdmf1PNmdTeoRak+O27FVvwN8BnDnKtG0+YYJdcjU1LxgQqfE' +
'sU3tC8qgs2ix+vyv+/hgZPEqPax4MgiMQTMOcXqQI7TzVpw8OIpCAvwqjDC/zGXfpISjsbd0MB1HrknHYbvUs5c32lz1PXq5GcCr' +
'UTcH8e46VknGpgSAo+hH6aZx0xiHbDv2Iltjc2jcwM3PG8DcNlVkEp9QlaINuPeUK1NRokNmaYlyLoy0mCcyExkyPn7+a5aAgw0D' +
'ODUMsAhHcGnQlVUTOd94BsAnDkZzLNzmWMgBgtQDl6WPRg3GXPeGQEKGVqo31kOiB8tH7mbm1Pqd+sTv7/dW2jxFu4RtQnkbtft0' +
'/lK6Us+HivjkYxoZEUb4rQR/BccOQUiYuvXK+7fJ7EnjCACIliez0Si+UlHKAcwz1XFhPGMRdT37poPjLrRJEHAB1PdaOe6utj9o' +
'nJVuxVvZ6ju0S5cjaNIu7G9DXJWOT2zZUelQEvQ8wiDGlDsgaZ8LlcIGi18QXu+hlHmuFxKZUBMZQSG6gxavWGiIhJ45K7r2Y9jI' +
'Fxren2f2yvaYq9vJFwO4fmwC8AT/urxK8gRq4wBoBKmnWbzbiqy696uoZbOrTd6WjXtamplkes0aCadDMBb6aXtG4w3NFwysX3Vu' +
'+Oso7vs6cI/76tdBviaTqZ/swfst96lf2HiL7iUD3yGfDDYxAxIoB4OcBIsffKvY+BjtjwpzTisPQWtHuUQlhADtkdrKJW6ie2of' +
'oYVPrs+v1R9g/QPGoC5w45qte0SupxkGEj/lbAN2MucKStn689rHNaef0AClE5DjwfJ4A3FwEIrYBI1Vjmox6BI/S3CXJ79HehbT' +
'rNGzsLmZQwgJT4Aju8tLvcGDEgDDqXLh8OTXc+rgw6UdspEIryZfl7lpYHaRMgVNJuW2aSbHywEBf/PMjr2ltwQjoB06K9dvy4Vn' +
'M+Sq1NvfNv0W6KpRmK4ja9+9uyQ/3L41kQ5OhwpTosOMVZrl0U67euvvCMQZ0RTZmwyJbuEdlTA4FDA4c08F4eA9mBrrZEwZMdYX' +
'Ng+1M2Ndnxlta2F9hkFfX5QVvz4zuGSq4uj6zCZeWbSXt2eARrD7/C+HzX1kLJL1fbZUUkDKEqPmA0clEIiziTs9OR6ZWzKJOxq1' +
'kQV2EHGicEenNzLGFnqicGcA0U9IWEv6eH6EE0bMoJ1dlHH+xYI3XHefesQnpbdb9yJGwIFTtmT4vl2f2P4gFVZRmwDtiRiU0oFO' +
'mOW0IhI4MGowAzHPvH3Y3MfyWihcQJQWnh5ml7RWbYuBuSqDPXMnvGbSoDJSbklPTIvLrkTyPPQZSrUomCeICSDtK4sXbReqQmj5' +
'hLKrVUDAknUZ5txK7tlHh1NqZFG+qXHx7TvVAwd2dqeoZ69TD1hMIw8Ok+ZtXLCB7dBIt2D3evWgtmCBo99pW7EBrFiQxrvWG+h3' +
'iJTtLEV9AizI+LJ2rmTmE9reHh/uFy3+qpdTrVc3HunTAzRUG5719JCKUdZKtAVVR5MlvH5DPQdbgE1AP9uV0EfzEBi3IJEuveop' +
'HzbUzoe0R5tIacQ9A5//dkqWqZL+fRn9LC2EXbJf3C5JiIMH8OAQt2iGLvabZ6vpyl16N/++GTuYTRxFtgcaWMduSdqRZos/t8X+' +
'hQNi/+LpyrtiOlC7Y4gYaCGm45NgXDRrKOZNepuG0rrrXZRWLys+3K1+m7jD6R+X0UfMioWxctHx/hdhI2hZSXEYs5XdR58KUI8p' +
'THhKu4wblQ8Sqc0ZhfK+peeYtyPbp2Hfm7EixyYOcayw691tLef7Poj2TnfGa/1Ehk1Z0emm/MvkSy6wuTP6FPmHAhqMuZVYr+oO' +
'ivB+Al/QCQD0J5TdO0zxk1OCGRdNZls140d5i3p1mUDI17KIVXS/h1uHmOAE5GRt2oClvXbZEIpKHJa2kwfppAnQKPsdwisGQlVJ' +
'X5pnIBNLi6dw6ThQgdNZatCXHHJD/DAa2QcdvXrhp0QgPqSLkQQ0AfNPnImI1mO8yiJZENrkD3Urt3hOnA5mCPLBJn8YQ9PxFwrC' +
'EfTXzTO2ZGsnvFEfmcITZvmIWX/GYT5b34xqpxYQ1+3SPIdYcHTW3B8Eu2aWAne13Ogo289jKzp9+On3NkRn22qTEdrm41Zksgm8' +
'HpMFEerhH5BbESy8juM761rbMUrGB7clvISYrskfZ1N+gfILogr189U57qxc6i77ti1s1rRolk0giUNXJr+WasrmhaZSldlVV2u6' +
't/Y4ndadxHHK3lWNg5QwJl0fZh9jjtrbigHY4/cYNduqBfqoNMvTavIIPm5lFmWtyFuTcekZkmUVelemcfa6kbvmSkCm4zl7xmKH' +
'OSvdfVgH1KMB1Wb/yjYDdkZsI6tZIU02bZjPVVUPsKIN1mk6VRXCaU1Vg3jJ2hVmE//J4r4vQvuYPtlhm8BfUS9XmKJJyTbRArPQ' +
'BhgwHYA+iOwnObOZavwO6u5t6hB2Tb4xry43gFvErvtSB6jpPKajw4ON3uQOGo3paEy7lJCaVcBfTntfx1A6u0apKex1x/gv9/Eh' +
'MqL1/WHFcxaoIbKNHZhv8P258QJiujDB4dxyr5/B7tV+fEAOuMKPj2EbhAK/md5rsbRXlDXMUU9Jjmiy0Ko5n6RrjfXGA9+SXLDK' +
'5qcW96EmhZvW9qzPMucVOve7d/zQ9jH5IqbueIdWjikGrpqup0s7feyF5R8hx7RLjpj4WaFBesfek+M757160X4PXFZQulfMe+zO' +
'C1ST3RDKVrluSrYSLsV9/rdlskqN9e7+hDzyBMz+WcECAJzGpaAkSIBhaPQAB+pqbPLhaOzrszmE+lhI2W5ZkFhpF4OSYqKxnXuD' +
'U7dFcew3J0jQtwU7xHS7DM8gDTIN4sMfjT2Q+Yn25oRif12VJrKjGdgKMSyA71db4TCQVDU321vR3CtRNN52MUI4YcUIAWzEbVyu' +
'iM52BELbL5OANB6o6FyRlpB5jTQjm21bnhEbOQF4xu5QmzVpsx0iB9GAOJ1+B8jiSswii2eHeufapMgq2jqKFPzs8ivLbIIPoHVv' +
'HgCCuXmo+8w2ZwZRYrdwB3xHoRyO2HjL5sxAA5k2pqUz2TyIIDLAbW/AdQZgwLI1j08TyKq0MnpIfqjHliB6Dqi8lpHxMfol0YG9' +
'a7Ycn/nOarBfsi9YEcAgUyARJd5VNpvS6MOwAoa5+NwnVBAS08NgBM/ydSF/dTnqCsmni4KvhoWuzpRdukCt5y/3EVAVIyyZGOt0' +
'CVB8UqKBII3JAijZdveqX2SZpffIZr3cRtkmfgvRBfP5nL70ZmWz5JOGl5+Utoe6KWGkSTUq5Y5csnpKIP96MAYKCx0bgGtr939w' +
'FIFdwHWI9ibsvHqdtSd/rdeerbBNeQ7R/SqpDK6rFfAxeu2E0hiQm1VjV+xCD4gDf0Ag+EMDCf6wO89v4SZ7adJgRr3RBP78HasB' +
'OB6aKHFR8KWg453Z/NEXDDispQwhwozysDuTKfw7eThuxyFQABR/UAdOO7AT8hpvntGIuU4IAA5q05AFNy0xh3Zkr+myP8aretPE' +
'IY7TEe8l7Zn43Yuuw5Mhbq+YzQ8LjUHAcVzqIWiwcZtbBMSn6gqg2zC0V1RrT3pY9ALEwYyJNAJAtWD7V0EL5fnrDsOIo11xlxpR' +
'lsXHBNxKPWoCGP7W7rQWuPCAdC8P6+SFD//WZ+z6jOGPD8DN0ockeVifQcaSF9LDGsgSTeaY9fn8sIbA5HrZoAQgDskKVWimcbHD' +
'tny37zhu3GcJxPBWh8D/KLBUeMMOI1UaQuYrZStx6+YI10P6H9n7T8yne26VnW8QKrXmCuBLvke29usmEQTfuzXweuGBeQLmEMRz' +
'1ZoG+Rwd1fLolhHbvy32FIzOzFWB9+jwUz2jdMgHymYG1Dk8AQstYC/6eAHbswN71etkwzAYHjLo9zn4tHARWNQ/Rw8NCYNB0Jcw' +
'6HszavXY3eDEVCCzrk2cyc+QRa02Xk8GoXJ1TnoDwlLr73BtHKi+t6DMVpOpOoNkMVbVccjU1gjkIm/ikHzZfgelt5R7lhEHAV62' +
'Nqq2PbhRY+UAtihJIoW/UwNSKsEGOTOW2+j4+W/3pbNZ8MASDnIkxiHKkl8gEWlsRKtoo1jst6kIydCImjxDyWjs6cRUc1tmaRRO' +
'L6YJg/Nrni8XFD0oO/aF64uNpyhQWC7h23qFJxUPeRigVT1k1p+iC+ZTV+8yYhH17V5PN68RRBswITpP0FrMwVVw8GmWbDB3bCLh' +
'bLAfD5s+1GMBQt8cNjoQlR8LvO5BJw3xAEmdZeCw6Y2xQGsu9a6MsbA9jE0Hk5Y2WK7/PIvs2OYgcynS2gF/IfOJ12mpbwRvU9hm' +
'A0A0VOORRzzP7D6NIZ6jT+gC+hPKet2Q1CMeQbxYl8fwCyij3C6MFIe0OdcBqyCEhjBt9F0PPgoZnOubCzgVmeRVtrwZrbm1YV6M' +
'sRzoFEz8CoQS0lzWdZW9tKe8q3TgnqoiZ2jnY3jferCNvQXXVgOHFu0wmRpo6/jFDU/FporLzPIHpKTVjgfs+TAqhyXk7EuzfXw1' +
'+kgDGKFOO9gZMCOEBl2GQEqJg45f3e0Q4A1UYufU2xIFUqRfmQC/Zpqf4Lwrjz59cI6YRJ3+NeqRqeU/CfxEGRrROqxgNQ8WDQGy' +
'heB1zkJOrbDF1FMMX1v258HGHhCBqTo7AwQvuS0urJq0cUoz9QjbnjoZlOEMq/zl25PmEAO4uItO/sZtOMT82I5orIXunwaZt1k3' +
'ghds2y7DaW13gqCcKbAfOh2WMnQ8B4QbRbuRxS4pG/YEa7PH+YBpYA9EQn3p2dMJ68Wua8H1DvTsIfuEJPOK3AbLZLlLjzGHWO6i' +
'j9HM2MUHIOwQe11sxPk+2mBugfbAEwnU5apSrNOD3QLYBgquzngK4gf+RhlxIBab45fcBnwLzlUuuIqnzMZjlAJDvl7+YfaKLgfI' +
'sFDjxCWOT6bEfaIQO7CO6uTfJR+zuACa7WpAaITUgCiC3OQTrB9+g1Bd/pf4fjdyOPhf8/3e0o2CXpwsVMrsslKbTInlDBLCMY1K' +
'VrUdZ0LSTlwBpoWCEsUtpfFEs5H5sReFGIPUuI2gTmfF1h7T3kc4U0Bt9v+T925LjiPXluB7fQVOl5WCJJxIuOMeUaw0XU+qe1ol' +
'q1J3HllaWhsIghFQkQQFMCJIKdNs5htmfkA9D8c0ZudJb/OafzJfMra3OwB3wHFhZGpeRsdOZRBwOBx+3Ze119ZL69m4tA7hQR4Y' +
'LK4OiaZ1MrS5FuQzaryXMqd1zqcRz3PUL2ugDMDsHma+nviCkATEtqi3EGZ2Ylth/aMH6BYf7jHPcJI/Fly03WZPkBtxk2L24B5s' +
'jIDvj7hW7BZnAyC1nRYSqRUATt3qymQjmSQeaLuFRsI9N7K6IdS12mafAF0B0SHxUwZIwBxIko6YiQiJIhQkYJyVKdAg7eJ94/Ja' +
'Mv921ugD7NZW90nGiQRgswj5ZuSaWBPwEjohcflFj1/kO4fnurbfs3OK9Tfm8gxJoFYMQHOO9RxQoHSkTp2qZEqxTm9Y0S1oxM35' +
'k+wGoQYwXjXfQ7LTbjjIzAlv3Wk2FAixsrXOkGQ3RXJqhdIBlEgYVLXYbi4e2WocfvhSuzja72zOfa/1qARjMk4SJWxdKe7v3i0R' +
'FvWevAMhLXpP3sHs+xxElKNFRNnv8bLKIoiYKKX8JExUi0qxC+UjkLEVUARG+ekfcLZxmgLthjV8rqIeDfZ6MJm4Lz9CXjJQPQnF' +
'aiqGPots7xL3EagDHlJ/GJSgtoK/rL9/eAwREAEGU00mLdHOB1KksQ0qQCUC/BfONa2fEFLKMFBFdWZhkA1TUY1NqZdQkGCNKooa' +
'tE5H1Tqp3Jgxw7+yk46a/SmitDBZSpuqYjJseQrn/NIlrk08+wsY/TEfhKQA4W/jPt3Fp+yQlzlk7OOYRpBPuukBZQ62Pz/G5YMc' +
'4CczNFlUor59yI9syB9A5zWuoesOaMw3nM+QLfmbCf9HOufK3aB0DZhhkK2bgOFy14OrQ8QwJsSxefaavgcsj3TYwiRQXbnrTZRO' +
'IfADSjMtpK6cdHIydwRSB4BpAakbDkEG3ckdLoUBn2TklRBCC7082CzKKQbUqq71ZytDNEmjGKSaDbz5uO3dxpgjH4Fky37znZRZ' +
'E0B3iOTSW0vBOuxPJuwLRqKeYTd3h5JtspEwgZGDRZMDte41AIUDvRBx3pN34EYBMA+IQTxc+Ur5B/OaVjJO94tcE24iZo0gOHyQ' +
'XbwVAAntCQmm7dsw9LR7fYh+XmI6wYT2O0JCUSuS1cUhbVGzbadl8rhJsyKXtu5f//jL//arX//2h+8xXyUk5HyKd1AGs2cWewzA' +
'MY5pCZD0imIoBUEOa0MTa5FWuZBqS1i+x3j9KvUmZOw0YmOLGTo52fqnvxuP+xjY2dNNahnfG3EBji4sn1f11drbDPhskcx2buzz' +
'8gRAeWMHKKT1Lv/zYxpv8jvRPCDO3WNtBF5S1wU24dzYFnGSW3rrG+eToNJZkPaGSyphlnU/Ac+oAoetTE0e7Itp+bxAtzv8we1r' +
'gNWgCaMdq5yPG2n9xFJ9hHls7QY9gYiRS73t2C7E6wOXMPc4vsgkd0UlcozecRcnzV6G/TwIxFPY+1JtYJ7nBgizS/WBeTHbup7u' +
'PlqyXBo6tq4z00kWe7eGEmlt5xGaVxnrBOHBWdn3GJqaKKHuZx1szO4FagWfaSwbM5WxCobWPdsRaeFU96dFW8Ch6fTVF6ILr8cj' +
'BAk2xb41E1vG0+PukBaf/vaU7owtZPh6yspP//GU7uZD8U7I4OiEXEyYMC1oDfLSSFQu5qKE8RnBkTtDApCDqS+jah4Nux0bo9ku' +
'Pnz695gYaXH/mG1i4wiJ6OCfGEONTnGhrM0ijREjXnvK3Y6nHAxjNFrwougrYn79yxd+Q7ExDdqo5MdU85R4O+Tzul32nrV6mpKX' +
'cP4BXadiCq1+D9kG0nDr9tgGWh6s/mhTdR65bqsZXtstb3cKeC9xz+vsN+lunxvbFMJwualZ5MarTvUUVk5edDW7l5xIwMcAYFgL' +
'jTrXAnnk7c7/57sYvUksbJhstsc/6/m4CboDCxxuY/qgqp4r6bAHeVUa5JHgw3AkBjHF9Y9UH8Cywsk+qkxbEJZ0p4iR3xt/+P6H' +
'H35dS4GHSuK7BUEMhL4/P6ZCYMti49QKRlnv8uSnf+VZK/Hv3+zi8uE7KdqtfDivaECMErI7dnkIUS/x5eL9tF/lw3npk/LhAiay' +
'8uFsUvxlupUqCQ+3JY26ha/r+OdbMFX667D2hHWfs7zWg9h/t+0Nsfsg7QiHim7/0FCLTdlsmjYwdhuNz1/oIVf0UP8cxa7zeDFX' +
'6sgl9dsCD97EGk3GhmsMxVhAhUvKfww/suSPOPwR/iPUtGAZYOuYO1wbL+V4RNsLV69DecNqTSLMbKKMWRf4q6NCqzdh0JHSA4R/' +
'bfJKKevlRqgxw1NxOVM2w2DSZDJ5N6rsCfV1k4a6Ccj4XGLtZ6jNK9O9R9zrPCQqY61jZJoxvOq6fgW9+UTazlfUshDXM2AcEu71' +
'BWmOp0Ct2wOeS9fvMfsOmnlFtl/JXFAnoTHuH9OiQEMBCAZpeUSB4LBNi+LxT1w4aE/Grq7tyHbXUWoiVBtKzjPk4h8g97ta/roG' +
'n+2QZf3Msv2Q8LpJ+kJentKdbGmbAG1zXkbPoDKD1753dWxq9mZMgVoWEOpXdpKglsVltaTULItsPKmLTcri0g+ZLIuLyXjy8OJi' +
'Bldlcxmouq55oOKPOpS8S13Hb6GlEZQJiMSuftPeBKvZE3ALNgB+PAwD9tCe1p44QnDo5wriedVBIa23rFITWY9iAef4LR/utQe7' +
'p7c6lJPi4DHYx26z9nQuMRINaZARWhqYT6IXUZwpUvdLnKlflLATP2c6sq+lFYstTPZNdTXfNkicMw3QYFEKrTUgzKl/ULHLiE1j' +
'WPOVHuvRfL1biHn5p/JzLj1Vm3QmKL1JtPFTNh2cPiGsETDpfjtoEXNwKeFedqsIIpLlxr8Qqq7HMnD+zM9ky4S03xDpQced5RVj' +
'JnAyRtUzvvRFL2HN9JEBCEgvYaVEL2LORJd5iFGBwIbgvIA9E1IRtn3skfhSv50bI5qSW+LzODRLJNEskUWzHKfRLJEsM+TAaYVF' +
's7nTSeGupdGsxsOz0JnEaTGASNNrmWH+/Jiui7iPaMOJXOZuR6IFYIXAHBIuowW1bCb9CNR42GmoiutNMd4ET9Um3eeHIdJv6dwX' +
'gL/YyA5PaXnKNvGtcSpShFtzw5QB1gjuqHlC02dt39TGaSovBCplnvMEomQI/wkOQ2iD1AiRb0Ukb6xMIIqTY6PNMQXVLiKz0w72' +
'mrq3tj5uMLUD6t4Mo9Eg1C8kVtCjOHyJvFOBFCvRm0AKKDfc5abKPOUhbyz/PfIohORSnxcV6aeA28OdkOqKYlYpQBiPJaDywT5d' +
'bhYRcV+egQqPh8eNyDqHxvRNKszsfYqEs7HjTjpI7/oDOxxOwwA8XSHiwGROFK1P359AMdhCuA1D36YYSQGgNt4u1Ywj2EevfQpI' +
'VqY/dV1km/AF7x/L5HGXl6p3czOq2aL5dVM+QwCGi39QDNaNSL3a1ScC1GvrJ5bqI2JutV2vGWjnBzWWYHM/lhihnl4bLaaXMtRi' +
'One5jmO7lOl0nM0kz6rf70KzkckNA0mdjmfVGfCsMr49vNyzCptrBBndmB5AGl7nWe2GMVhsAgOeSLah865y6AClV7pXeytErmz6' +
'pTeHcDSy0dVxbAXzxdWMog3h9B7CfoFQlgdkqatU1faAoKJzIncVQD4YIY+R881NRT694NWRAC95iNhvL8wqAMvFGphfPbMMl7we' +
'h1aXvGVVTYh4BzuVsxG2rbybYJNegTeqhOBNkq2W9G6TZN+u8B/JyDQsDHQaam6SbOFIBSuVLKoKRnLBWp4z+rNiyXmckodsW6Sl' +
'kTwWT310sB4PUBpBkEPQ/TWORmX1T/QztnjQ+KbYOvhf4qIO+h2MGKvkifg2/5pcdWBE6nVbOlgpMNP01PmlpQWZMcB3BA3NdNIA' +
'3tLhx7pbhqyheRhloFLqSBmHkAsxeQB35mY4oIH6tmMnU9D0HC/hvJBxp17MqNFuTmAv3pymL2UgId2AEtulD3brG05LSbdc9ZkR' +
'QVpa2C9iyhG6TdhZgI60i0w/g4Zh8yGAbFx3yH9i9IPnvzIMgC7+1/xQntLiV+kpznazhEDsFSY03j3uU2Kc0vMJ8IOAp0z34Dup' +
'kL/HvDDqjMeY/BFnF07R35x5TV91LFbZdvZ4NH72M+PxaN2nu/w7u9KlT2ctq1dEGIB2vCZn+OmsgXudzq2OOp0bRKF1Jql1MR22' +
'+JEwe/HjIuVYe+IvflR6r26D0P+/qmNecRU9ASZpk5fGHjoN6L63eQG69Cw31nlZQhcZsSh/Dxo5hvmd8mMuAFw4qdJddkqhD/4l' +
'tbLyF/Dgz35mpNbD8dvU2sfnNxVwGLEHz2zlhU2bpczCF2AJuSw71onXlIa37VQdIDWoYeKvw/A2YPOm6oUVSt3ZzeiIYqHPqkGo' +
'LYGpdV6un9krRtYXRtbPrCHkV+pJgUj0+cMHObOdth6TQk0mJbP1M1uy+SLZxfvjDHroleghAF7OhWb88auPX1VmAqOG4/4i31xw' +
'Fv616vd9dsiq3oauyLd8BYjL0DNVNZWFR74PldV1EDGpSNV3P5LUguQOVQ6kWneziaJYYUu2HD8ibyfc8F7/lilXUdTcZ4eZ5XpE' +
'PLxo0uoObrpDQFv+BUvqSivCkX+48o/BJKMtq7S0g26L/C/pYfK3cmlD/pyQbtxtfMXnMPlzQvlzws/6nCI9PRaHal+orYL/Av5o' +
'3GJv+DKuLm7j8tS6tC4eTxCehPPqdymfqGLTFdVXm86PkFAgJuJf47+nu/wvRmr8ong8xfscLHi3fNstjd//8Ol///0Pv/3+R2PG' +
'TXt5aZyKT/9Xyb8nLeK9kRv7tNxXKepQUs0L41TkkGt0blWvWVWU7rmRHjAZV415Bxvip7+VSQyo+09/22XoSefWpU1qbB/38ad/' +
'j+9ES1fiTNjH9wXo98kuO9RV8UxfyUOa5DsjyeJDbjzlCE5PBZDvTv5QY2Xs47KMeRP+bzRkNBVBw8H/gVbOtDwCu1tJKomnOa94' +
'0o4cNmSkLhBQe7Sxr+pVzI8snRtMzC9+yGKkVrkQS74UJ13PliliSAaOcoeRZnfmk+Q1C25pRHpFLTwB8vVKAzVj/G2ybXqdrxcC' +
'mir573ZpfPjwwa7rK59pxxxEDA1HnVnHdognO/5IoY1y9Fx2+Gk16+YjtZwGTvydbUWhN38NpAP8URXwwReYlG66Ne9gWHeP9yBe' +
'QpJ5NHoRKQd1P3waUn9y9DSbCp+m7jD2GahKghH0NJEcptoctegxHuCJ96BI1FD117FDTb6EAN8zRLSD8W6UcymMG53qRKYprN99' +
'DF3Nc5qqZsVByx2To+d0XHxrRn003OmJiz3KHEdzG4n6PNu3N1rqj2nxEsNhfRHmO0X8/EjC04iM0SWBXYWMvBGysUMewR6yAIhW' +
'dLgaMNRqinZY+lnBiB4P6OyL2dCDASHh5wGzvsNUAT0BZw8x9pAwBLAwcMDF67TgBBm4Lfev1FA4TUNv0joFxqA+EwTaIjnYZmCE' +
'0IQWjBRiiP6yyVBKBxewLHZ/ezzEukRyHVMiJkpjlx/u8+rg48e2ZEqUVmRMV0vLa+OS5wvL8YgRs9XSijp3TYb3VaNihDNpSe1m' +
'44kB3ewvKoiIFKDJ73RLs6CvNAsEltve2Gvmd/L5Ia+cVBmdL2hTmfQJ/E67LIv6yrIIsyBRZqcy9kmj5QOXRmgPZ6gYNGaiKRMN' +
'md3kHKu+Bhv3AKPrNHoM9XZ/JvcXM1u0iBTvz6ZveXDLkW72mjflnKxmVwqEqEY0N+nNS7xLpzLM9ZoNbaSXg+UWDkd6R5hj0+vF' +
'+qF7hnEe76E9PCByiz5nx5wW9sHTgfdF+DOeIAj4DpEar84JriECdFNQADElePeMjOJwu7H1GcHHs5ywgISAMbCnGwEBAMRsjbU1' +
'jL3k+lQrSDsjAD7+AoXLl2OFIujR8UrGkPN8zH0beCwoBOyHOnTJMM03skd6naRo1bURXAoqmzUsRUj4FjobETsMulithWFAXRUA' +
'U6b7Y5GCSLfJymNcSFBDyOOSHR64avWU7vIk28QAVuFRi3r8wKQ8JBN8PphAZAewp076kN1ltWS2ucsgs0ZXr3DhTqUHjYXS7S4K' +
'Tsqxl7O6poi/I5h/Q915VbJnlxR+djiReX9hZhSJT7E6QTGzAtBeg2Am/vJ5dhBYK9Rl7Yhrji5/pvUTtHoCXXd2SpO+3K+UObE3' +
'SrrMawT+Qhct/OxFiav5l0yspXb9cwNBnBb5Jjt8+p97yBQvCS7b6fHXW81WSBMn9pHYe6tjEqQ2jbkysdVrE7E+Ccr2fpIASv1+' +
'LDsEz/lK9LUuFo/nMB8sBeIYSqB0MKkY4/G4L8MryqvZnyz/b+PsHAv7Tle8b1FRtNNujeXj0nlXBqBIyz7cBSNLwaPsTU9ZX8nf' +
'sI/yvRDE7h1MX9gEIB8oWOKqYvJ8julKK4h7xNjGbGUxrRjeksJFWumgERa3KGsjLq2poL7YLgjex05BBqDwsLOhSHhyn4RyRSBi' +
'u7VArVSHtzqlmdNbmvH9jzrMd2P9XraBFCbTqcY9yVNyXvU2xViDYN1tzvCMWp/J+tKmJ1+fTeqQ9cWk6lW4VCGKrwzQQ/FbZyhV' +
'j2A03iUSlqs+wSpTUDhfuFrhzF47m2iKdM7IYGyiSFVtlskzGnmWFP+WqIL7HqIuf8glcmjmZM7OavQnIPqGZX5O/u/wxqD070/4' +
'AtRvneYLXMubqMQrsBEevo5h6/1gfrE6xqD0CI+jSB9vvzj5lv+ClBNXbuLBJO7MpRP1h6oDX/HSjYZML5BXD3Gm/aQfSEGH73lJ' +
'RIbSAy616SihQIi6HMhICLMfTLGlm+qf079yM5CHkWIzXEj8LBSh4QZpacj/yk/FR1AocsV306gSQkK+L4DyumyLxSEYQ3mKGuZx' +
'qRhRo5SLcdRmUccahE/Q6glaP4GyHUbnOb3c4PE4Nziv0vSA2yhEGskXi8VTa1EwgcgNnnHZ4vgIbi2FlABteq7Opgc5jMCmF+pN' +
'ei2YoF/9f3NErlFwCNRzunOxLsl0JcFKgey5CY1d1kYWcgmGBnJNIDSEOglB3OoWl+x57eI8pATpwn1me7Z+IrieY/ujTKJXvhfC' +
'hXBtWc71zFWTOzciIRkkWr4C2Du+Efd2wdLXdsKyi33uq8HU12D28CbVZF2VK7j27MqLY5iH3kW/6pIRtzra19o4WZcFmERTn0Oz' +
'nljGWkvehSS1mmm3nuSMiojIn6gnacJIX48n4huyhjoEweoDpbA2JPYazkbDeJJjGrwo1QaYzf0vRJDPXsCQ748w5NNgKkN+Eybf' +
'jpJnPUxfmK6shxl/MHpTMI+3cniF6LEOSDDIYT8EYqeehSj2aWKHmMlDKFgwCXuEWtdlzmKjj0Fybx2+o+quCcFisB3kvVYkCMbi' +
'aGuIuZJVEMPIB3NT5DqmeEXmUPsxvx8nxtgsBGCfUsTllxv00A0glXQp1GEtD/CI+3qYaJvyfRPWmKs6FvWIsahHjEU9ylZZoYIe' +
'z6tys5iBPnTMFj6AR46X1dKh+JtZ7l1dXov1laP4juelQ8rjRSWGL49nE8YM7qipquEOMEKJR6QaB7aqyoD7sZca3gAGG0hggRMR' +
'kEUC4i9BjPZ5loBu3hdQF7PY875EQF2vFoPYBEiKiiQS/jWoetZfK+z4ro+oem9SDJ4AdXYhzuqNQT9Pjar3fGFCvg5VP/ZYV4VD' +
'Cm+JkKstMTBUER3wPeJxWiXh6tJw4f7ghigzaEmzVGFYScJ1z8byMvPX46ZJh91v156/k2jo+CAqPpo97Ad7APLvp+P4l765zxYe' +
'Z5iTXS+WK254bKkJhtxncym+Wo6ftEK1xikps8scs/2lEIW9LuKn2DAxA0Qvv051Cn42vw6tF5xoP+Z3tq5atE67DswW0FvLZwS/' +
'jBkRPEHCB6sO4lmiz3HJhqIqaqGH9yWO2Tr0BZRmvkGDlR4jFfrCX6Ykk0A+BAiACV8cANObQxpd0W6HXsKxVfsypuKuy70opYTf' +
'fRGlQHmh5puhsINOeNWVQSSa4JH/v8SMoHFMsYkp7nuO+R0IA3leeS5HJw9HZ2iDM55fMYTG+/Axzz3RGUNRGc8Yk1FVAYEZz9PC' +
'Mr4CBgoRPwQRMgSJyGMgxXiKiwzJOONdGp8+/aPIYIIMJMnqhnjU4R0IQc4O97/Md6sqpuY1RNocivg+3byuNzfIo9UKQpnPb6XY' +
'kNf8/m1qifbh7lhNQ/GOGmchRzKo54UoWd2SQxzqBlqeZ1rOonvUzW8t39PxHFa1qjtfXSGlt75sdeHTvb7t3kp6cpmeQBX6VVw+' +
'zOoS7ygj4fvbdz4J3iv2Gyj2/XZbpqfVsmpm85jr30rYUo1Ro7Oq5AU1S63CpP7ix7lUJbVoeEvn8k3Lkbfdr3Qhua2No47TUPLe' +
'GB8+GKkFs7G6dAP338ZFHfbDObZW4kmQBx/LDx9o4C1+lMBaxyK/X9ElXwWdPGX89x9upVf9Yf7K8j1cI3faGaTLRREGYNS+MWeW' +
'HZoWDRfw2rl5Mx+hWRnI3uP2cWgOZPAZi7sxabj4kZQFKYuF5TPtATnJyKOwS4beVH73nuZgb4k28b8HoiX7pk83TYUSvddEJciZ' +
'IowV53QHZuGa+a+iGL4zYg58hr2xyg6R5PtKay3TU2w8pcUe5dPj466ErZKnjYCoQgy5PKWonMpELtJsQthvkfywwhUU1IeH0uUq' +
'n/FrHb+nN7+5la4DJLoFwp7C8dt6EfVvw+5O5S1+nChN6/eVJZzN8M34n4UVwTRMrfvHuNj8/HC/pFboSb9N+N27k+j1xHWc/PTz' +
'w/1KqkXEwkj7wuOuTFeWD7u7t9AQRQxPftcnUURuTKxGXufKEm7G84X9Ir5kCbZs8bfZkHvpwKnx+bhKrbNsxsfH5osZ1GtSZ/Hj' +
'nBjx5bgSL5WN+nJRaAIvPrTz9XaELjwrPh9JfDnKBIXVV8nBSgPCMch1ikIKvQb/6Vysrg2K4K0Ywr69RWwhKNTAX7+Ik58aCRqT' +
'RBSf/n7PhSPQZqpUN1XUdcVpjptAN/r1rh392uxWh3yfGmZXVIWSQloT4FCRhiJTHJD79fMqBInS2K8vPBI5cKtTfS7tN+oRlx9O' +
'q5vIto0bE/QMOFLNm+PZ+CH+0+YhPmSkjA/lskyLrNGbQIH4+S67P6xugFE6LXB7gau/iMsUhmZ1s85Pp3zfsynZ+L9eYgd9jDLf' +
'x6Qif0jPIA8DTnYXX34X71MMA96vL8tAmstTskxV8rq0jSoS934NQjvUDBNuv37mk+669qq1mbSqDwT4/XpYhJfeNm3i/gZydTQz' +
'9yHeIWXAp7+dANKZQj6l06f/SB6Bwjgv1tmpicvD+oS8rTtZh+dQPYO+h1qL/PDSGbTPNptdqp1BqjrQZ8mUh0Up351D4vZvk/xQ' +
'hZLLgfzP+W5789oNb31XCtAfCCkEijBn2og1MZR5kdeambHdPZ4ecUzANJYacW0Jl9b8Qxpvvt9uV3+9f8jL023gE2jprReSe9hN' +
'bqntEmQXuI0YweSLt75PKrru2xDM89kmLW5dl6zj023gkjItjunhdOsyso/vRRVAWXAbMoKEBreUAm0+9DdcA6g7/MvhJhH7+I73' +
'2/sPH0LppE7K1Y+LOnQeknfUNAc+65G/O9G+S/HBKklCdxwA3reQ1wyPEE5KkpTXZPXQqax95PbRNKIyX+UB9TtMzIB6Ux2ZmhQJ' +
'7ULdeupXfUYukIka+2CSwEGO+87SkJgjSqTQPMz/itPn3IApDwvKAouaDoXMIgvXCbzQ8lzPqYL2jTO3V293eV7Mzkio+mphLOv/' +
'GUdYSDwsID18+luRQeK4tEwPDxg7C2aO+PAUixRxGSyE/VyuQLZ/rI+/zw7p7EzWcZmSB5IIi4Rqz0m49UGx5ZyXDwvLdvBB+JO6' +
'BC74BP/GLmmi1Ow78PM1dn1uhnpYzCyfLTPIgDonxmVV1WWHy2zxsLBYMGBeE/OSm6Qu88YyBxfJBerhFE/SZVMuq04u8W2awVwf' +
'fx/v9k0fbbKi7if4kNN5dTY3WYEtZsQ4VR9S9ZksmydochFNkjWTlmGR7zbxeeZgtwpherAjsH11sY4Hrm6j7dWD5nnkdCani8b4' +
'2NMchs1xmGaA/dYAx6ulxTwYXpcRIz2vTpK8H88XOEAL6E0jvaxOFykgEW86Jk6l8SkgPqEu1/n07osdfK/mnXz6kfRM0kuPSbZ3' +
'bXTaB7vICVKrnC4mgCQ81dbbzLeBp00PnvaJq39Wmae/SuPNH4q0Xs+lsp4nTcPOyAeLcurM65t37qLkM84JFyU5L53qd8AW5ejU' +
'c3kDUGMuVu/eLTEdHHtP3okTCDKnAvAo8t+Td0DFG9rvyTu4Rdn79915ui6sXXq4Pz1I83V4h6kb7PuLcmiinc118S57/85+D2tL' +
'PGXO+EX6HlICQQ80pUSJqoC2O1qb0Q8wUK1Rjg/58UJOxePhJ+1w451J+0545XDXGy72jzdpQC1v6kuWrl1XWL1pyVx1OLSvG6vX' +
'7dRrMq+el3ZvvdLCx04fXL3iZSFMe8dflFcv//OShfXHwl/47VfXYja1wKcR/NLx7eTnSZxk8WdsJq2B9z9/K6lXogPfcc2sgwjf' +
'1kbiumQZ+LiRQOZl2EdgRwnhEt5zv8j2IRppX7F1yBP8+u3imiOqMu9VUxXmlwezhTo4R66Za3VdS6deogF8AQ5W9PL6TFw8vL5g' +
'Qn3KLP4leI4Pjfj2DPOYrKHDDpNl3eeFFTAxkATjeFyRgRJSXTV1db+kvqjIq7ym9s5W33no3FlAIAW/t4ykWhvJdmFVD3OYW1vs' +
'FQ/7vfc8qdoh2RiDNBSvb9VJ9VvIM3lQ6tN35cMyqDozUOZuL17X0fjgKXdCjSgJC4uGYo7rOjds993kA8UcqNocqVqdqMWlPMW7' +
'7n7LszXFxaaEXYv6xAMY2XvyziahS3Db8ogHUF7Yy9DHt6xEH+3kVjc0XnV3U8PXgm7DC9RbkFE+rJpLFC8B/Zd0keHF51XEt1ze' +
'DIWbD/zVlC2yu0mLpjwvnzVSR3k24cW8f8uHzs3nRiUandaaNobeXc9sVNxa2inJxtWWsdbDTUgJwU+Cwb1ebjZtTasfH4o838vC' +
'4lGz7YnvcgGbD+THdkNiphkcZWlVskXvqb2sd288F87LqPrthuJQVBZN63bfedmq1Wza8dXoaHfGmoV3HfnuOPXUdKEpIKoS6o2d' +
'cspbIzb5FShDSiKg8ERxP9OVH1tNbJ2nTMnGWG0+x/yEew/E2PoMNFnQucgyYMTjf8MNG/cipMOC2DSt8oVVTRSguOyKT6jyT30J' +
'N5/6F+46PV0/ZaX8Id+vld2XJEVl5dbuo9l21pToHHTgWS0bdQPwfjBNXEUOlMpTR5nQzMdn+ovTWkqE0gxKi7KtI3pYHKlf2z4W' +
'qSJsS49Kqg1KYlhQmo9d4aT9jtF9eGTLZWGvGDAmCATVRzG/qwLqbrac+dMqp2G3cldzc0DP/1/AFVuA4Hpp6V7qxsXurrRIQYWQ' +
'zG/6LuVpJGIPtZQLfjJORepKe7m6zLSbDWYuo2G90YwdM1H1uq6pl2q0+Xbxkf1R+jL4ogtOBaiXOGIJqrLaLn/cYE9ydSKGL9UO' +
'EN65e5FGdiHPQOYBMqT/YlUM9AKXXEAStR2oC/9D2Yt1MajQExUyrBD/S53p5153431Oi2rnfeZuCFLk+ZY8Z4df9rokhvWPGmiZ' +
'59vWBi1wlXm+neRfWFh+qNfLKjXmeQHgpq7sLz33QtVKmS/tw9TFE1TTDWa2eH7lVLLjwzIkz688q0qT2rUQ8G7+8KELzpIWp3y0' +
'1R4EH6g0qT0fLORWZZRR/8Vjtttkh/v2wIMTmpTZ/WHasLeHHB22+a6UfRaSS+35FQ3mc2IU+XMpe1mkIg+vmDtXHBzgYSy+hUfu' +
'Cujx6nqysu+Sb+Ftd0kty2TbGff/wYeYxYI6VmAmi8Ci8+/AJVWHtihfpjziWNRM5t9ZAXtdqb+MRQ2OsYWi4zxxNf6jPRKmbyaL' +
'2TMkC38Fba300cgsFrMH8NC+gk/DKE6/Zij52Pj768GYJDhDaZ3EYj4DWZV4dwhxibVLnbuiAnfep4pF3p2mNtuqbCImhRRO3fqW' +
'fk+NVHPi/iY9JOnsbJMzJZdp1k4lZnhwG7HhnGobX6h8cbLFAapyNTW54zZrVf8/r8723fnb1Znenc0Vc/VyLASIXSBgBZIOO/Yk' +
'QQj2Hnime1Y7TnufbJWd7pb9bQmE3PIpnAAgBxjKa7vJ5bK6mOt8fTfVKvqVxlp3ufTrtniiXvA4dFxyFn96bMgR23rGrN4xTW9V' +
'Io5Sf+16N1OECS5NjJ7VFSIABQdo1pIf8kgPuHE2FZNuJ+LDS/0kvOku04VFoRZuwYT/BvhfV1tL7Dsbkc9q1Ohm+3W9WrObJ24z' +
'X3PbodLD0/pd3gT4TLvrblS+194cnEFHqxw78S4g0XuprbpICdef1DeOK+aXreub+q7PerYMpVlVm4ZEuP+c7naXMV0l8F4qCKO+' +
'IlwSn2P5iKZYPqqTdMAtx3UfVLytEcfe6NnBFuWA+0w13KgGlSUD8mc21RFlZgu0JxCklRtyRYmCGnCamc0XHq+C+6ZE0aW+KH9b' +
'y35wrQXzl3mhM4tfg2lonH5gqXI4r9nSY2hER0cgZDYExx+4Ah0f88l6aM6KeFl4zgVgAeVsoVhPeI2DsBnzGaJivLlsHZ8A6xn3' +
'HHb8g7XzkLVuOu8HDBwaxWPAQNf/Aq4795vkVHUgLTqqAN9mh710Y4e3zrSFB3ClnQRMc9tWNLeOp43VT4d9/rQXHOfdrSjwphlH' +
'rvqgkc/RfK8EGfN9nfvMbe5/0ePU61r5/EnOvr7PXXKzRdVap+f8G9qOfn8p4n22ac3V6ZN00hTtGyy19JVTq3KisvnNRJzMWAOU' +
'5k5rVI9pV9gbXJ1h1/9C3djjeP1FfGpJLkivqySyrxnBqXlGqWohAePG1cO+I37C0qZc1qhzyffoIdxq6SAq5jKkfEgFTV3dfZ2U' +
'FZvJvRRgJ/nzhYL1erkkNKWb7EndxAUSNt5NUkFTV7fcTa8Wxm8eIdwBSbggTY1AZt8aaXkqHjE081h8+scRItOBsAATYM4OEI7+' +
'6e9G+ekfECORF3MLDttfCTR3brAzlsbmAdV+DqEv8W4Xn40iPaanrECQd7pPITnO//O//h8giuxjzNZWZvvjLgVOoT8/xmWKBRvI' +
'PDJZ4PuPaRkXCBtPd4+7uLA6AfIQR7Yp8uOsTMjTM3l6qEf/4bJ6ekB9woCFtnq4mE+ID/aIcVqJ2UCMjBhnlJOqWh+y3a6cxftj' +
'YzxHs1+PkWnIhj68MdikalKFRgFZjctpq7Axn4r9InsVLp6eycNl+fSwiPfHxcxyTG6ZyxaBida54wNsMwsrmnc9Xfhs/b7rIQe0' +
'EombhQfvbjrpYpMLfXEv1Wq5DRU9PZMLXV5svXbXasd2F++5KlZK8JDtiko6AnCTnucgTvSRQvCg8HHKDHgPdzDB0lts+80Vurdg' +
'CuNpbzEZvoWhaxbfOPSyyhya1MFVcZEe4ps+26gddGyjiSVkndGp+wSSiltrufUMqyS97nXXv8rHOvTiyNe9OOh5sede9eJB52CZ' +
'WMciP2omLXZIIBanxQj8Dn2CPxxPOxvKxFrnp/bCD5RsSecVVESpZ2YL/lcgm9F19FNjWGjRRKo8wZUl/AiH1UVIdaHtP28J4VjM' +
'n97PH/W90Stoh970Hnf6dgy5k51uJ88s5poZN8hpfSAZsl3UEW23rdUyaUAgI1vV4LbwOukW1Q5AfZd1UJvKo1NHpsalPjXqFZ/K' +
'LvCHilVAtvGuVv6VR6JJj/BdW7yi+nTfA9IQ6V7UvqfPUStte9scYt+qfY+f5hatmwDOF6dz3kbKjNBZTsUtYYKeZablzV9FcCJX' +
'3zqzqFcfyF59FtvRvHq5MnqaGVp1fxNG0WyphIJru9KVIOdWYHMdHPPp2Btak/A2n+VxKUI0Gqe5HeI0Z3NzVrU1Em1dgtlHGnPT' +
'5Z/FaP1Zrvigm69tRpm9vpkPcTWBXxDY+CCG7qbdNhGSNXwMYpOpKcLwsFEM8o6GPQdhXw5jaX6U8U+PRdyaH3YgTRAS9m3YuPt3' +
'9yHHr1eZgxsRC3HyU9/rEQS8gLqsTxBo46CeOJChfoXmkKsXCe3e9EP50a5YiDw2VYm2vwLfHXZvX3WCaz8oqttse0Nf5Gvu+lR5' +
'WPdNXn020EhTg+t0b1+HwI3uNOKdzE3QniVuUH+UHXpELDS+cfefWu13hFvqM7/vHUEzEyN8Aw1IONdM2SCsG0Nd3hjaTWjfFI+k' +
'evnkZvVpo5QMpYqVotq9TQQOEApdIZE6Qa5eMLl4fH+jru3b25ueSgSShUBWn6YK1yE08hECramhQrA1GyyA162IYBh64G6Q71wp' +
'VkUGdMqNbjkQAl3URxKqTfVu4zaTwhXbLv5gg3vQBOWyW9V09dKypeD/bEGtoDrO+E3tmlPf+IV2iR6pXtpxA832MHgzvBp5LxuH' +
'hgRVx+vhYOwTPcdlRjwAHRcUAMumbC6+bGZRB/w0NsBSWl8IgevoxLEhnZ+mvPQWXZa/no0IMUVxcspW72CrsDCV+PsJojU+9C57' +
'332vKi1Q1yahXZOhTYgH7RO9J0aEKqdphylcDQ+c/qpqg++HZdBAKUjUK40Ur2vSlHf7/XEJyqt9ol6g2vd+7BXwmAuJlEDM8xSm' +
'tD533JPkzgkg482o3aQ+VRhb+gKuDlkBgh6xisX2xvamtWMJ/Bk8Mgoc5cONGajHnFrP0AmR8PiqGy0YFPItyYl8Brf9jmlEc0Wc' +
'NsqxEN5l38EKXi51xwJuIbZb6wGU1voNpfOpe2klbPuNsO0Tr0/Aov5LLFSS5mA1aswzEj3wsykcs9j1bX4A3HxXp6ciN1+728TZ' +
'BvDX2glDfs2Ptnacwl+i3Hu9Ulbrk1VoHVd1GOo6Edd1yIzKOqUv2XfBOA2BJRPm1lO+g3jwXkug5919npTRPWMbfcLVqhNfyhTo' +
's54GhG5jFOlM/5fbAyfLLX3tatQOpumZRmfR3b1ObuEOsCz5CexnsiHchzXr9dmnvYAxDboHa5q86uqP4EqOL1Yeda9ZeVUCr6vf' +
'Bzr4A7dPX7POu3KJxBTbJonodQWOz1m31qZVy3DntBablmpZUO3o0+N/sKOcK97sNRofVw+9kTd309SONadpzWhjmtXM28L629Js' +
'tO5dO6P28XE1m51gW0IjGGS87rXJWc5iRpfHx3lXzw834SaKbiZYfisxQVmBFpjgIMkcM4+PC1ZrKyxYHh8XYrAjuEcDlQjaGLCl' +
'a3aqQYnjsk4LhQg6uz/g+Qb0Y7GPZkWeb5HUjis46Vx3w6/Z9nabhPxu64n3w24NRLw9r56eXwXEWD+suILSSBdOI1wE88byWgdl' +
'ZIv1s8mnAFk/Lz2yfqglCkhkzh/HOA3pjPx4tT4HgeBMprZdiFS4k6e7fp8KlH3KYUNE+7oQ2Zcw/etagGYolImua8GoQwUW2cz1' +
'YZqzufBdOcH8m9nTs0ldez5fBvadNBmeLqtKT0UByK4JersDln3DXtcT7baefHf9kF4ZxuEO7NxjOB7mk6cOmdvTZUBbGw41/LrJ' +
'mTEYEvl0GVYsxm3eWZK2HSJMNnhTWhvGeLxbIz1XVkRxwCLQPvZQ6A3pxt3GN5pHHV96lps4A3RTOLYbSZKz5lHhR5QfjQYe7WhK' +
'vHXDRnrFRt/jnq2yjIGKC4DHJt5MZ9ptjJ52IEy7fHXXPdt3LAnvI3fL2P7cnGXf0ddcuL215y2/07nxrPEe9VnobG56fJYDoM2R' +
'KdfYBAIAyo7NvWs2VbeLoQu/iJWM+niou8JPBCYzR2Mcc1xdsZfZxIbWXJ6k8UGx+cJwOba7uQFrSTNfeoy+A/05dUNTQwQdjA/s' +
'9XE6zCzAZTUi1UhGZOrLmqyhmg2oL5uTXc8sFuK0M5XzFPZ7ajlmARKRY7mfY55c5+s/rmTMj+U3+eDbG0VMY5Ze4YGjvvw18Cod' +
'+qVTROebYrWeZ1PWUxWNumVeZrFuvrVDO+ZOk9SZM/7pTHKoyUWGEPySGdGzFWaPiVq20ygGYX/DmrXm9RaKumWm93aHPiAICbyW' +
'uUzecSd9Ems+KehrLJvwRTT8Ql+kzh7V19ecE0z4M7lAyXqqSj0ncry+U1SqjnqeUqHtzscfqo/evofGvyiIHOmbHFFfoFaHW00a' +
'738u7zVAmWx5faZMRyv8RYl7xdQImWSrZ7TH7x2yYNlkroBWckyH4yoPSykrRBnUrpcCIvvPqNvs1v15cLyRPlQU8HbntdICt15d' +
'xXU9NdEaJmaD0fmow/mN5jExkeCxgKjpiqhN5acGtfS4PO3asrsdKrK7O81TrMxzWttHbY4TCBipnU8tYYwyDZUDr0SodrYEILFD' +
'WfytJRpZxBc+IC7icxmfNQCtm68hzDbQ6hVB+NInZWUmIkIHbh50Y4dFfhdApUcKoo7Kwrmswm5rFZYjBcFpe2ux0JsT4zl+krcK' +
'n5t/3F6HKOC5fBre6KS9Sb7ALYRAtjXV7aXmANTpqr1ulmlYU6l2nd/RgQKUms/xEzmbzIWfHvxSatM9yfBJgh/lvBReevO17dmO' +
'nVyx3bq9zgW3me6NoUKx9km3xWoIh0iouHF2ultEYtMW5xPHv0QeqISB7TZIl7ba2RjT4hPXh/hknisGygiF8mDeGCcRH1tHGwAK' +
'MJg3xOUnFOGz+SKQNkkkUWJcb57kpso21UbXQQmqC7ACBN5xw2VjPGqAimFjQvSVb6NC44jmi0Bev2W5mkm+Nne+YHb/+mi21mnA' +
'37IkZdt0tCxL0BjKC/4RdILh+dXqvuPpwddYM5Z1dRWw6m6oe7tf3W3Z2wZn37U2VJ2+P9FiJq3nZkowzZTIXluBf9tGb09SoR11' +
'U1XYBSA/fS/rwWLGYCen7hzev6S3A76EYahKE/RRu00B5OoK5H3jNZijXD9gqZ3IkABIpWsbRD3CArJ8WYt6h1WD4IjdzRSJTkKI' +
'kmqvHXT3TZ2xwTXmdfnAqLX6QYSurzlQQgnA673MBF9DvYfwBFbYgAlAXUGRibqBPUkWTXdpecoalIoC+qeuBPoH6CWRtHvHJjQC' +
'aFc4v+mPGwj9z67CUeyj1NPV4M9vIB2B9vng+ud1buMq6ZGarWLEaTzZ+d0VM/zKSt/mHxnxJEWdzdn9/+K9tA99sPWT6Oa6FixF' +
'Cwa0uX7oDTIlahbKkmnEIX++EOh+F32eW2fj3xDLcXu0hkbUgvBkbnvGl4TzrjfYYiBwNMIWB3w63pxQSXtkrk8YaI/TRKp1GicP' +
'LRM0i2nssRuAMNeg/jowVAHTtyd1lLrbmxFrszih/Y67tzyzVQ0ecyQ88TMxygtbVW1pZEzLEWjjyOs9VplnWq5w0MbrcqZ6anHU' +
'wnkPpJNVPNhjTNhsGZDywtoc2MyUL19hqR4gGhAU19xmqCdyk6z6DMz67Ft2V7Bxb8m1dnsxIUKzYIs2Ivy04DI0g5swcS1/ktle' +
'YQdL7LUSxzCmj/lS8MRQkIsd9livfE/aNpguqES9/3L7L45lRVUeXmX/9RvgmkZQaO7aYai5LUeYhFO/QOQQ4w7X5gAOYOf5mgZ2' +
'SKW4ibpoRJUgv+Vg4cBXzlUszGw7ZvFN74YjKnux06I3dIB5kp2ZTnFTfL3d+luf3kyEWTiO/AJhQhYmacxWfgVL2MAEg7MANoto' +
'/jkNE27wFzSsfd6pJx06Y6mjHnWBAD5JVgWO93DmGFPDP84hIXEoXzkTTrkSkwi0baSREvHJ6FyOYjgi0KkBMDWgJhhpDt9lfuJv' +
'YgnSOwbkFckMuDjBTRSRN6/imzQwXgD3QsoDCaPUNnxoK7d53wZe5cImlmK4sBxR7Swz2fwb7/1wkCZ0jw1Bmu6XC9J0iWN/TpBm' +
'EWeHS5KdLh2EGhuHqMnANFy3LdjadIgaqzFqTIDUgqajZQtTD0iNNSg1hjA1JuHUmCPj1FgzCQwNaS3ev9OC5Kco8rwx62cmqIhM' +
'D5qE+FJ/CCbbK8RMMXvxl0p7DsYcKOJG1awqukONTDD0ZSmVCrNQV2XYKjHVtjU+M+PHIu+ED1OqeGSCq+PLp4WXO7rw8nDegwOa' +
'YErTxYcHIj5cCQGnkRoCHogQcLc57j8vUO6LgYAqFgfefL8PBMR0xV6GPOlNVlNjGtik0Chh/lhGo6FRo1UwlwRDqK2r2G+0vmjf' +
'9KpXaSIVfLNi3WPM0heoHqeW+1nABH9a1y5ZxTjPfDiNX9zBJqvCvcYqGpRZnuP9sS2y+MomUmG+K+hYwBwaA3RM0tZl6Jg3nKLE' +
'ccVJH2qJ7EAbnqLaR51TsuAkNQGTCCUaKgnqEKO41ORb3GWMjXf7tXrTcvRKPUWT86SAyOK8jEjR8rkUZ1O6eMUaH0FvcusR8yQ5' +
'oJ3vFiLcNZFcDuyjLmV2fDMfDpCNbOTSgAhZz9MPoKTqw8jsV/bd/lv3bi81mI/Z/sxWZ3O2X1IYp4ZUaLhL92cmA0Pn6lMd3+3+' +
'LJsMzD2Yz2T1Q6nO9lvVtb0IHwfgpsLfyGwUZKMBA8qUKU71AF08WOzgimhc0xtzbitT20VSYqlLPKIrEbSijK+zu2BP+VKwdVfm' +
'96bL/L6wZ/LPdUiNqxkQ+wexBkOnf0uCMC2/Z4+gaFB1mn1CZXgaGUJOou1W6RsoYRYbE5B72IenVvJijHH50yXDRAOlrCcV69U7' +
'FacUBZyDh3RJTalXX6Y2N0Eiqgm0weo6gOCpAJBD+fe6qK9oeKdsr9li3aIEGDD2N6ccRvgBhhvJDFg4r0wWCwqwqOZHNGSYrdMz' +
'CGt+Dbgk3HBUHcP15CTq/JovGj4TqaaANV48IkIOBquyIpPNF76urraPhbGxVjmmO1+417g8OPBDzNCOSwLxH8Lh4ZObrzdRmoAG' +
'bTmT7D+usAdoA9/Cxv7D4x6YZP+hNji/vckYuWN8n2+GCZ3qCEMMAuQCi0eM4zP+xXp2QEnI2T3tVhkxds+r4zOEBe6edpiegRi7' +
'ywo7EK7wXZtNRo3UaLrjebnjJE+7CmdNdtzey3+x0QgPGjokCGRlo/sOt67eYYKax2ZuX9UqSdUUDUx8hhc2nzF8Ah7PdcmQkePZ' +
'HHxcCHGimMukr1HFPNGOVonrbACT3bq1X2ZIIDhWmbarOdIAbdWGa4uF3kQrdYt+Srul9rwjIu6wB5Vb4Dbpaknv4N9vV/xfc8V6' +
'N3lNKiivl0R76hwz4a2LY0PcJCPOeycaf0rsZhL9C5FvuXoBVyeP8t2Cgj9NPegq9tnslUeM3XlV1T/DFpsirHuJv+aLrST24kZz' +
'Yavmo5rNc7sQZ5twinqeuRUBNU0FDV/VDhYWMyMChxKPmNxuw9j3eMQkzhOtaN2YghRnEMPAP9tjdh8JV1RhEHUQaXc6CZcnYIy9' +
'LFx95SYQ/z3Fh0PnoPBUR0FQt+7nSZxkcRVMIZQ4gISA73Jjuze6kp5XIW2gIHMptT1twbCu0unU+Gph3GdFvI0N4MXOdg+P6SkG' +
'6utqltxXOjcx7vn50+tF4xWPQE+ateiN72X3Z6BAu78snZZlB26E5P5yNTnB/RnsRdoaTXzVBNIB6kxqObPhPa7dfU+IN9iEVwXT' +
'vshXKmze5OCnhlPeNGk02hU2b3I9uBFELxkQh2Gl3QFxsAcj9qJKg75K/ZFKr2KXgHFmSu93DoT785J/CAsJFMfR16a7GzrVaBBB' +
'0gpfa21wO4aFUGtYcHQR71/UsuCD3UD2wziM6IrIThhv3LTQq2S0AE81VFxoAfiuOgIF9fJakc+WDPwLYFNo6BxDQh3iTnYI38e7' +
'+Hzp49JCAFQ6xWrcBMkwVnFmTYeYVqGAEaGQs6kOvn4he0S3MTV5AyNLy2FDINwxPD0Hv0lDDodM3ODqJdOlBKz3WsB6KgBXC1+p' +
'pmQryXPlyvbGzti41HaDm2uQ9XHJSNyB1sclQzd4fOF/djIh4dWgvu/qwfW8cl7Y9bR1UK8uEXraZvhNiX8eyr4rUwcvpaWQ0/G4' +
'U9gC+GeyujMpERdeZjVrxk78yaujoywE14KhA09BQ7soscX21kun7DLFY3YoB2jGSc3ac01gHquoBDnkLewlRPRrMlpBKhXOFaq6' +
'N6t3FiNQDpQcsHJZNBjloquR0BVWdd685mEB1b7L3hMK9iDH8aizuSEQ7sY+fIB/3F4wlyjcmaX0WiKtam+uOXul6GNa45caO6Dn' +
'XXGkg4slFA6ESSe6djdl3Cp+DW0n/ww0qCsxVi3w6tg5z9oehIic+3EVU1Ca1bhNdz1z6CKRmKvG2T1Df0llUJ7jAXxonJ1FMVh7' +
'E53sS5nxNCL+yz3BkeyJISMfXMZPyuw7FfGh3MWnVI6eWFZ8xUV+glsNtKgrxbi+47ZD2DF7ZEj8kCgPQkKEvEhnPaq7HUrxg1zi' +
'wkXg8XVAuKedTgoS2WXrIi56hK+R/CkNPR2PSY649dOp/aqc4yP/6ZcVE2fMUgdBXSz10gDBX0HsxRQBfM7WXzt4zUudmN8NYxdA' +
'p7jR+2t/LcPA0MD1kO62K/sO//3W4f+2oewXZ1UzDnomFmkj1SXbeNs6xFV3u0rpYrMmuQR25vk7biEyfvYz4/wt2hTCuZHkh1N2' +
'eExVa9H6wVkJAY3JuaCwSQ6dSwHY3dGoevKdlF6+YWDjddBgvqjKicyh8/dqhWqcW9h9G0+2TMqLYwps9XL9wB0LNo3I+sFpWaIm' +
'hf7TACih9KZukZ5IeiOfT6wmm/3YkzDe1XEMoIHpisBhweOuifNyPZmZvD9uWHiiIKRtLGzY817MZ2pF7AuHQ6sJL7qf5f9TwqEn' +
'cXlW8+VzuSqZLrbvxZScct9pKpYyb4zodSNEBYKigK000dzhHD0tqijhoQ+dSrqcdIi1DjAIzWfqwdUVS7Dnvhrch7IFe69dzyAd' +
'LKkNQkFvUDZmeU82Heq3JWUE2MYpqbmI63tUuiNV2jou+/xBbsy21O+yw34GN2zYy2ccdpiBr5tood+3KUXMm1B3Z8UMeUu3DLwf' +
'd9chN0NmWra/2FYe6Rn/b9O0OdzTqOn8ad+79nE9MkD2NVRSGXWHM4OIlBLdcqPi0j5/PJzi7NBPzv3Z3NyN3zuNfypX796BvGdB' +
'dnFUCh34A3iqGF7yIQUv/BFAIUgyDmKYxaL3Hd0R6+umE2+PDRbjOcDFPKuv0Pd94yk9ZGLCqRoN0VmUX4LXe5w3sYnimtABuP1K' +
'n8C332O9/UodcFX2OIccL4JGqWONgludxHGtB3QmLq8p4nRyc7PmZse2FUgPvsS5riB5U2Y74UQZq490ng6mfXHcNn26mgCrZ99t' +
'SO16aOSvYWOP7yvNxWWxt/UwRMXbir/Sred4NgYc+eu1H4ugltQLZcCVxhEBWHM35PPUG/KvX0dzqApzenrysAVTCiU+vo6ppSu1' +
'UNo9O5xV9oraxNhWxmnftHx3sXVadEu1EkZ9iXFs67Qc5YG33DoiglUvOVTj8i77xtOF2ERs+iLdgizUCjjYYgbH7cUxWeeGh9fp' +
'i9ApgzBlvxf2xZlmaSDOSUcD/PJq4BdwzKbh1uXArwapVoME5PSQaBa0Qxqy5KZbMhouOXRKHrL7h5OaRGsgNV+bfuafnivL89Rk' +
'Wa6SLMv5UrmyNOO9Pv7+UsT7bCNvcVWeABGZq+aeVJ8IJCY2wVfsIcDBpsxxbrTPRBKTmsCQIUFzYqdqOG/7PA25dRVjVh1vctAq' +
'ZRW6uAqkDYYi1qSoYzuSZlyE4cw2BBWHmghlKjN/eDxCWS08mrZqYtYq4fwSIMQJ03MsgxWdAiSYEjUt24qDgfRVnlyOqBeo7V2t' +
'n8jv9QY45LwWNl650IORG07Llx7LNJ5oq7xWJLE7WpX2CLWjVm4L6lydn274TNeKNu1kw9q2RVSlTA+Dq4We5zPjx7iaAQNIszBa' +
'2HhuyD+YCkIOFO5mFf2vsdPZsRN7yZRd5fnMyPOFqUkYRrNCDXXy85ktxV713BbD63sB3NPHwdZlfA8KiViplxOl1t3/p3S3uwih' +
'swvLi2qIP7CSRiFhNJSvKuCFSBs+EDbhAL1Ug/8ZGjGTQjAA3VFT9gVtl5fZgrVXbH3on6g/SBcz3w3h3p4ZJqNAODpzeAaKEBJQ' +
'uLYqTroN2KGJdfXmuCWZbV6Z+cIZwmP38D+PTMvtGaguXSA/sNzxoOwxQRRoa7YXty1ysiVycbrL3jume600KvPeUr8KHO7L6Sqh' +
'eOQHQ7cmzI20hLn6x7yaAyHQzOUmgkB/fPuc0wuRyVp0zii/Pp95YX9Oh5Zw/+WBXe2Uju0SJp0vqC0LDON+4KFj8yF+PJzSzWDA' +
'hUNfgH1w3FbKKUeQEofepBwjzJcYfe3EDpnd7GQugRBYoEuR55E+74gdVajnvvrkLTCa9yYj4c9cke62OXAHc2K7OgakSH72c8jr' +
'm66aFrguua28ITf4UGauXXaS+MFMySWJksD8O4t5+i13l51eawaFzW9uxX4A5hHiy0w53ck3s3h8p1+n2IV1QuD8G6cV3l7jHQz6' +
'3GhBx8g5RLpnO+MutJcSCldcjgLurjIKt8oKmbDSrpSCv0kPSVp5Y1GgFIdDSGqOa20wgCsZ3hFIH6cpEBR0LO+e31dwKvuxK6wh' +
'GsK/aL5gEkq1Jah4Lf5jxhG0NWo1JBBtz2fiFNDqLk6yJiNbBShrghEBn+Y4dXf9Ii3uldgESYcPpDRNNWqw+6Qna/9hRbvZ5Foa' +
'eDSUdssqkZI78NbPxjKOxpZqxKHKgOgKRhMtbzmXOdqWc85qz29GupuCg8b0XsoaMuK65fxZiMLG/fEhP6500c6OoLMG/1afTArw' +
'Hb8myhil/OULii4f8iOyiFA6Lowqfli2DbfJVW+L8GWuBbQl/pVv20ahbV8DGa4YiSi+tT24AtRFA8vX3a5xh5bLb385ZqFd/PTP' +
't0X4A0mLmK8/SD4jYe+11ghN84Kx5qnOm0nyTiNyyiTScPC0cmOjaHK/woqLND6lwKsdF/9axJssPZykjgW0s2Qc2d1b8Wbzy3yX' +
'Fz+e8uPMJnV23fld567lk5qER3ObknbQXksEuu/LS+d5ctRAYxNtHONsPoFnkIYdIsu+/HfVe5yh93SoHKiSZdOb311HUdSX+duR' +
'sxfazH9BRuDrAmw1bWBqqk3qDTWiV2BRgexVVE2dK9CDXIE6ohnB8k1D223iC7e7eJ/K2voSVeU76YY44MWNCdzg+/SUNrhPLaWR' +
'E7xAKbQDiacYm+wJccObT5e67UZH0eCsqIzL06hWEkUEnc6qKpOjS84FCgfqzdc0ZtT1BqjMaTTtIb0O53O7RhQMEdC2op0k8liP' +
'DEQ6waZ4yvfrcvUOVHREj3iMwEZsBWwsxuAP+X4NL8QaIJqgwh5r2JF4SIbDEmCszr5hkFmnRw2pw2kxVNlve24UcYjfnbiMQ1d2' +
'b4QeAcF+aTkvxY17StY0xwpfbnbmwC6mRMF3EAyBnFYt8nRkbHLUezR9gkvqHd9oI5HLkidstVPmTsJAZYe0L1jPjm1veKhqqcfu' +
'CBXdK5WLSZqh4V32HUzT5VLn4m1Hv1HaEC9G86ldpQ81d2VO2vt0X2FD0ji0t4lEPNuc/k36W8ID+kN7lJa2e3Kw+SAlWUhEYxoT' +
'e3tYKuijkg6v5BFHAJZ6P0HHwUdaHEANXHxZHZoqow4NSDcXuvKE9AC1SW0t0z7C1bwQoKWDTzU2h7OE0OYGBxXr14cVDTfReu29' +
'jDtEMnaautNLWJSWzouAocLuqa1ZWJAGap6EiHW6gVNdA+DWXWWvkCyQE2CY1F5u3QVlxCieK0UergAEYJJFHb9gWTyT4qIDbZvK' +
'nSnBUCyhiXNNJEDQDqjubr26iOt2IfkAsqnmW4KgXWKyjNJsDlZIlVgx3KPq3aiXgnNsf67OvUAoHs7LI64cb0IVg56LdLcb5gl3' +
'nasEcc7ErUjivi9J4qwjiLO17dv+Ta8uZFqULRT7jqtVhmjgutMVEcWLXwvQ12lDmmQ7cr4eUBQxnZAd2/GAWOu70x7SxJDyUh3r' +
'oPfSGFKvlQOTuhPy2KhtSsNNknQTNV6Bt2zS0iv2DS0eo7ZWOFzecpoLQS/a8rqsE+ONCFqN8IOJjdAgV23hfg3Hcp50spp5RKG1' +
'n97LioCr/cDWcpEyckTD39fKutbD0YU2oOtMCK5k3LfZ2LL9bIuFajUZNv82FgOnoa/mMK7mlljz9a3Wk5W3xyc8C2Jzp3LviDua' +
'Df7VwigAGPoU3zZMSffp4dPfiyyJjdnh0/+ZG5v0KTViCKFMkxSi4/dGXhoOM07pPi7nnFmp8rg0Tl8rJCCif/zq1cL45ae/Pxrx' +
'qfj0t9LY5EaSHj79rcjyW4PzwRPjkK4fd3kZE6OIs7w0Nqmxe/wLMdLyVKS72EjiTXo4pfCu7eMhOWX5wdgU8fOPP11+ESc/zcoE' +
'DybUrVenbJ/+Ln8mRnbXOcSyJL0xPnwwupz0rastjxIyg2brVfe51+6tQyCwtjzp7lLLu9VU+9ryvFuqcA7UKCObMBYhXbGOW7Th' +
'FY0IowyJ0utroQ00hmB47Go2RbYe5BRNuNJizixngZ8zN29Ul2+ztcyotwTSd15w4AgZzKiEBCfnlX0Xn79dUXYXn3sSK8XnV5Qt' +
'3pI3jdTgyklX4zOmAzEbksw3sNbpIAdd//dTf7wDmL9EOhbeAVO/leHHMvG1rPdzmfS9gaf7YHb1F38covtpzX45nSy0/JCuV+/e' +
'GZwIw61noFvNNsjjdoOBT4xYVc41OJpCnKNwMOJtMHQxV4KB+C6BiWyx+c37Eb0X23FeHdI1jwtavFVBkVTQo7rEOFyqYvT94g0x' +
'DsXqLSBkZNDaQXZM/BBvsnhXOyYOZ3K4EJ/wfw9F3auHjmNCvIdBotBD1/Mg0cHY85seP9zhvhVaeTgvDwU5XPC/xYLhfwaHsULj' +
'tsaxyTrZusH5V1oXNfQDshSred1rizq3lh31WKY7xW++XrN0vWWcSDGN4vBmXLktzqu3jSdajbUVeeqC+YJeEWhSnNvmreJsvkVD' +
't60L9OJ3qUPegLNA+ySr7n2BUJSpq1SO7BhZwMklWZ2+CQj88buVDBB6Vcmd2XaWXJJvweIt9/5xlVySV2CuMcqzw0eiMnxBZYsA' +
'eh9Cp8zj4i2a+5Hk4Y1s+8OCDmBCANFnHmG3os7dOPGp+P8bc2ZFQB18nA9sysMc9WOZCp3lW3SYlBdn+QZBze2khZBu2pmUBF77' +
'BdD6duO16pV4E2GWP8za9FGIV7tsH4PMlMSbWJKukofHJxSunlJiHD/9/RTv4pIYT/F9vHvcpyUx1kVcxqVlWVDlr8AJtc8On/6j' +
'PGVJbnA+C8M0inT36R/3WT4nRpnujfvHuNjAzIiL06f/SB53cXlr7NKn1AL5DObM21///A9vfv3D//jNv61gKkE+qlto818Pt65L' +
'yuOt79pkkxW3lBjlc3y5tYkBIpDAnAGQu6ZM9+Y3H8lXhlEe8ueqEieESjxGDLkS5hOpEsw6WyeREZUc01O8K2+xEoYtcV21EsdV' +
'KgEMrQvZdP2mkvKYF6moxLGhEngzVLKkhFdiy5VIWcLC6mu2WZFud1la3kJLGFRi8zpsfZdEvBZKBQgTa0n367RQWhK4akuY3fkc' +
'zyauXMn6cb3ewfdAS3zs2FCthCodi01x7YaUD2uJywccHWwK71m71bNqU2zI0uKJtMRVz8aHTT3G+D3UVytRe4X3K8CcBY8k1rJL' +
'46dqfBjW4oStpoSdXhEE4PUAbR7LU9UUPlOY3epa1q6EAdrf5rw/YqbExU87McjYtaw1PlRtCaAtWWvObtP49JAWOD4UK3Fac9bt' +
'DDJOfFfg53incBs8NoXi9zit76FuX6fgVPnq452qe73l7ZJ1r+151Sz9d2Vibc/vGx1sn5UncbTUSVbgzN+DpLdvn/r7Cx4hjrkX' +
'UC5i7M+rt6/ktChc0QNHPJRCxg04p/uT40C0IdbHumbBzTaNtt405NX+TPYX8hbp1t9wSlD7RRkq+tIOt47zmumgdV1KYdG+o/I1' +
'Vx2eQIcn0OFJu8MTjPYQ53W2oJhD+K1ZdfIsMBPQeObfzN6azIcoEOrYd60g2eTMhNYCpfm4vcVhTLitl9QKT+ebP3zQtB+5t9dO' +
'GIPIWAfTaoThf9me55J5QzEFwIWqB7iUuT1bB0nQRGaqNN2ssgVlVhRG3J+3cCrwJLrpzgJkDSXni9lbM7LnS9cjxvoi3TFdGySi' +
'N82D5RGq3p6t8riYWX4lFGHhCCatFUjOzDO51ALZ9mxtsmK1Wtnzv4K1pj66b43t7vH0GO+N1DhmZRLvK4ZrcBCuzyplrOCjceaL' +
'ZsRgecHCWV8w/ZSExrVCjwvVFLJqyzrTepcdfuKJo4O+HFP8Xe68lzMTKwHga3sJbs9Wku/GOS7JhQRDqcN6XjmpYjYETTBaRGIf' +
'G0BHET+lu9VsfTFPCxzu+TezN6ZbBQNdVnwkv7Nf86JLxm7fmIwt+c8qqnV97hIJUSsCqvuzBbt0PTNwc+UL5bC5mRvn1Wy2Ppun' +
'xSyy5fnF5guI2PqGz1aYrt0qColDpSuNi2HR0CK8VNY+kw7lLCT7uZhUH4b6Md2VqdJiLsdVex6/xo999Zo4O1sf18PDdFFZmETC' +
'NJzMPdwHgxNWulwdG3BGdNr2Orj1NFeZ5d86lnyutNpQfUKbcKnTWULAu36EvYlLxpUnHNAftLMnXqssNYm1BplzqeWSy5JakEqQ' +
'Dhy/nR6phKGmS2SQwgXBWB1wQqcWLn3f9KfZcj3T8vT7pI8TK5j3dEn2jSOSTti2lHRi0nhQK2iNBx2CSfWnO+18cCXOqmuMq0MD' +
'3eCYVqDtBIbwexDbXrTAWl/td746eOlX41nL1eYkO/wlJkZcpFlMjGOeZkXcHLUv3A+qRjd9eMifwVcQtr6BWey2yX7dfJk7sCko' +
'gpHmKz9+BTaDFfzP+OXP/+vPf/XzH41f/dr4/W9/94f/9sPPjV99/6Pxy1//7tP/9sNvv/+RF4Maf5+D8AhmBvAIlenhIa8tDuAI' +
'MtLDqYj3RhLv402MHpxjkW8fD5tsE2/SW6ijcjGVxjrdG5usPMGag7LlLvtLfNjkxj7O4DfIOYXx58fUaLxFUMPsGBfxbhefof6n' +
'tICq52DGyHYPuXHIjYe8yP4CrirjEBtJXkBzoXnCsQR1cN8S3Cjz3avdY2ykxuM+Ng6f/v6UoxklPu3zcpsW/KOgDfAduZEasbF7' +
'PMVoLfneOGVH7IPacxYn+f4YHx5iIzd2j/dxcWvs88MJrsBEgsYSYx8XKAMn8VNaHODGp78/WpbVY35p2VwO8Sa2FDfYMc4Op/+S' +
'wfSQnWBClBba1wmNwZd1Wtx8+HBSc4SLC3GRgrogRGjjBu/Jj+dJGh+q0pVFV/zkAnzzMNxSXs1xH1VxBC2KvzFwQ/yNEJPqujBG' +
'i59P+S6JD7ncwPgpVV4iKUPiocb8LS4IO2pdZ7apm1RzyTUf8ZPaAUlcnnZ1u6tA3vpVAsMtfou8auJXGf/0WNS/BPl5/aITxNGW' +
'+K7qEvpTb2CxKjr372Gw2x7Pn7LDZqVMA9Lxgr5aVItkIy2S23pq/6ciLY9ZEf8nad1UC49vdxhHhUqD61cK1sNYcMebBcrTDxfz' +
'TZ3p/aEb3KHxkrRLgWepjnszb5ivL6Z3uajb9EPb3dI0FVxulsvbCc5xyRltlHEGPbXJjRjkGaWHZmW+M/JHY/cYz5vuAnsF0FIu' +
'k3j/b5iwjHCzhkXx2h8xC2PVwIbjWuN4KR8Pry1q31q23/2gMrESrkPoeSXRiQKxgeBAcVxFN2ScX9R2psFB0PDRRdrtz40CWcRg' +
'hUH+gv2leVdzeexxE+wE+irkW9NwetUhqEjJrxbG5jEujW22g/O8lHfxsjmYiFEfN3gu7dLDKeenEj926/E/FtkhyY7xzpjB7ccy' +
'NiyHzW8Ni9oC+EAMi0awurZFBWUQI5M/l6t3WOFfj3Fxawm6gVuAdsT74y2ASWKYCLeWR0AGuHUs+pHIT0TiCc8WTzjVE7Bs4JHA' +
'CqAr0BwHb7S2efHrOHmYVfvLrMifSZFJUybfblezGc7dIn+2jnEx/+at+Xb+zdt+YnZ52sJD2Aqdd7CAlAf2azQLbm47USyNXrbM' +
't1uS7OL9ccbXDCb9KTIkByOwbCmx561Ue0V6BFc7/PMtw3/awAetDggFF28lHyAaPeIy/ePqDfZBkywMjwXceWHzh7NSYinv5eir' +
'63xevX1FKTHWD6qjLFs4lmPCq7iRCftwf+TpUaRKlP0rW6yfTR6G8Mfl+oGsn5ceWT/AnsuUp0CYr6KwLdq85jtw38GqgGmPB8Ae' +
'trwMRJla1u178ZoTplVv574zD9RCbhqVG15RlNe6Rd2DcJhL3fRqAdifeBcnpwxExNSIi4Tvxcd0U8Qg6/GTCzxeXJSSm9qXc70x' +
'djqrWWZa3vxVtHhLjAQGJFrMrCZO3bMiaSAsX+lJrIOPHW3IoJkVaMaOSgaEAcWgtdMmZ2eZPL9ipM01k5zRD237ZvLQuWPWj7Rq' +
'HUmX0wzNQPs6cbJ/bE+xDvFfqxVSfMhbMWO6iiGavJp+BGhLswxazREVvlWaM+WDOzNQ4jITEzDbPcQw8/LDRj4V9NPM1U6z7Iyz' +
'jDVQZldZ3jD/3MXb9szKnrmfvUlo4svLFRnAiJFp9g7d/LM87wXzLzsvM5hL2LGdQh3sZ3YW45k9LBjJzubAw1fORe2ZsrBCXcp7' +
'LUGChBDQTVWnM3QDPVSdMM+I5XpGLBf+q052o0VQ9orai2aS1nnrHJke6xlBXaFZZ2GfcwB7q2FtY9qk7uqf9j9dWtP+8PiUHmDe' +
'8/kPqvouP9ynRLgccNMVGrp2KXjapVCe3dq9lC1CZRm8Bbu1C4e6I/xLLvqXGu9Dkz7E5ZuuL60oZZ92lA6r/FLlGTJauOiLYvKG' +
'raxG4NSr8KvyTOuuH30nT5dxOiIEjMPPfoZP0J/9jEdr2konDk5LQ8WyuDWWxTU7MBbXVG72zVrRZbCn2nVc7+jSlWdj72kvFF6t' +
'xBRoZ8/pXB3XARzXJziuAwA/tyfISWyKvrQpRrpNMRoQqE7n5anevpanB3J6JieNPNWxSL5aGKd09xBvcuOYH06Pm1yVn6RBwnfU' +
'JLLwFnWcTuf6BopUbre9dUlTX9PkfbYxeqLdoTFbwTawj09xffrJn/Nl5ARqawf8eGZIZd09HI8ixu2Py1kjqinLGLIZOJ4kNyhT' +
'nP9vqYgb8rH5Ria7FqsUF/JcTTbOOGm8VBCneU8GbbZ8+4rZ8AiOJgtJt4aPX0a0wRbznYR7jZP8yHXcT38rnvKC20YLGFGQnmV9' +
'VKPAsM7wVFmUWc05FlmuvJvfdQvXY9bIcgAK0Cs9lqfZlbSW//szZKpl5G1FUNFr7u/ZmaYkLlFufNRaaKjeUvebIj+cKlMdqFcd' +
'w3JtQahsy7eVHToBm1a2iY11nJ1jw+QtFQ4IYZJqDuQZHtPosSg//cO4F1a4tJTMUQocAvHog+a7N8gpiP8G/JiIJ1nu2qUgMlCy' +
'3FFXX2yK5S7uWu54K7ndjstKKtDDadnBthxW5HLmMjpHqnwVVQTQVPRLMQ4nCqUsBAOgcWSvJy7h/76V0MDbTr/J/QHhoZ0ifdDx' +
'lsPpvmOJaVk0sDGVFzaJd+mMknofkYws2zNZbi9jgaTSpw1HUalLhk/++4JHE1XeF/QalY/rrCNQdqybQpiXBvdPK/vuT99S/+5P' +
'yugeQa3nm8qfFhTUIRGXr8YKeOafOFqMhpI9ix8uzurNclbXEQBm+Q3CKszqmoNPoqT6BjIA9XLzUBNCSfQwGR+b4M7Huvx4hjQk' +
'Dmm8gH+C427Qqdvv+GsHT81qJ0KZrMokPaTV3jC4NcD/vcFX6Wb2CYm/2ruAi7vAPtt072Hi13V+0qz47oK3YbFXVlwRH1aixao2' +
'1sI+CFCdbV7sYV9NPv3PPWy68WETG8d0B27GozAXqbtFeYoLTVIa7KDTCu/WpAtcqQGd5mSdF2+FkZ+6qpGUKy2r8mRdQLLwa8O/' +
'hMO5fLt020kKdT6AU1yA+tKLKhBIPcihUJ6s0/O8h53q6zTe+tvtWJRvCWkHSXmyiisnmtGOzUPBuCfWTxvkh4Nb5jsCHhVwrBx3' +
'8QFcrJLThRh/fozL1NhmZ3T9gh/1Wt8LMfbFyrEXPy5m3Inyw4cPPIYK6xjY7TkCdF8ADU39tyOE3L1uWYALR8bW2siqCilnZGC1' +
'I9C/bkW0u+85GeTS+tNyLxaPdnDlNvcN71Bi+FeLekxg7cWHdAeDgG5vkCph3IRIOSG3u68JX/YWP06IvK2/g0KICoyHGwLB0CAC' +
'CXf6wcFdYk1kf6n+KDD0X3pbzRN81JDVbWjiphEc7EeNNHTzdZB6QcJ094GoyqF0HTH9kX+cMqgjyXQHQ20g46GOhGT6aGCXMYZ9' +
'FjKxRpYQG2wTx6JXpOBTqjWhIgerC3itNJhUrS50PsKQDuY4nNe4nYXwM6ceTBXH0tEgcE1bHy0HPtzPGVsAQfN9RnF1dejNIJBY' +
'ULfjNjOKrxLLwfHqweXdH74oR/3+XI2kGFLed9QZi3UyuhAIPFg0nlvDrOAOpurEr86WWu+qBFGBQaoF0RppNDdScCempxSBOOk+' +
'BSmiPmeOcVE5ScHjK539HDDx/Xa7kr2X4N0FCwBQXs71rn9JLD/GBcE65tWpCl++KfLjrExqQUh9qPJfDpVW5POuunrXUlZbaidX' +
'XitMFGitvD9aUSFYS7IToLHm2G584BsJWSXYAeK6Pgxt+1Wa5EX86d9RdciN5AH+OOYFDtotyEzJQww1HosYAHq7T387ZpsU5YF0' +
'n52AySBHV/kueypyKLnO1rssP6VJDKirtDzGYLCTBcPscEqzIrc6dAP/ihhnaBN0KFgzyaasRegNLOJNmuQfPtwUj4f0pmEgEIZP' +
'h9tjijh5iDePRcwnKcxYCL3ZP+6N2Djlm7zsOzqHmJ/dLoA3nAbqWDr2YlMSd7EpVRvkkjK4sXQ6d/C6h5fbYA7q4zPd2hx8SKpr' +
'OteW9Dq5xhAuU3eoxhYpaYfgSIwMnUsq8pISWglA3Dgvcx/1gpdtLtU1RPm9W6BN8IMo9EWHNWeUg7eHCoZi2nkr1KYwXGxKOdB6' +
'ycD0ygZ5wFUzLut0PphdPRzqaLEpzVofyQC22jsmHwf7EIITo3YX6i0bDOds0LxHwPZrR32fQ0oqSy3mBfNJEV82WeK8ZtiXBP8z' +
'KeRLNYVUnpANx/oXPKILf90XcVk2P4u0yRLSHnWp/GtNDGOtUQQ8nBBOfCmTTidoGibHWJ6WpQMzxpk8Y7IFzo2o2SL6HMeLACcR' +
'ruVsQXFYlxR+NtgAZylNr/nCbdeqm2NVL8sd2VWF/Y2bsPhm6hxgbrWHkXDCFFDHG6NWmhFuBaeoLZMeeK2JRQ4atbGimYaRbgIn' +
'2sksNeAn6UqzrCSAkGPC5jhfQkZLF797JvnU+HVchWr+b760GtcMBTd2K0n4QBfbuKYhi9NI//Za7dVOX+cqQaouBSxn12GsSlXc' +
'VgewLS/MTL6k9Yah7p/inPSHTq/OHtlpaq3PpocN5Kde0pBAVmrIK0jt9+Qdz/4Of4Rk6bzvSTf21/7DCioWjCubklS/KP5yq1Hq' +
'jpG0BWqrxa+nVFpJ01i5xIEHTKP+lLMW1yrfVZjFRt+krSOaWoc69e7TfbPay4e42Eg/T3G98hteRFu8xfLxLe1EILU8Ij08xD0v' +
'yOGilpKnP1Bxy+X78HwCoZEudZdwK60A3+VbLARG0mI1y75hrx3LvQ1hx6gEkZbUWON/4/miKEjDdAQ/G9TWBHaVadsCBm81w9Gf' +
'PuLma5rYvu1MZC5dcrkk6srSYS0rqTf4NkBdvTAd9QjTjLZec53YWGcE6OoRodclEmT1sI1+P36ITpfA68uuHOm1tILqy11J9egS' +
'B/bFb1XjKw/ogLyJmSesqUkGbbFhcSnAv14AeNxsdumQIiH4HBtD3FcTGoVbHNfh+PZhTzcADmmUfncm9M4DpUlCVMYGeZXq1m7V' +
'GDvodsvS2J/SA1yPquXNHtlhTDfsjBYG5dU7RAI4sgFZjYfwSUnlK+6ZsJHHGfMa6hTPmzi8+GHMrz/PvvIEq0eF9xNthiX8nOqo' +
'OAjppJYpndobidylNtTrs6F0jAwJX0LGok6f9NVrjRipl9tFqN3dl+1hqW7EzmH31Sve6A/p1er0zZI0KeLkp6HtBuzAOCmhp9lV' +
'2w1f3ezK7aaxV9TrYGSAxw/csNps2sYru+fEcfXWJL6r25O5gOVW9FTJm0DZS2xe/e0XKoUsS3R8DPU0APvpTpI0MfdrLWcGOIDC' +
'CMZea3LAqoqmLg9tr/zJhJNhXEjnYk5Yn6pX2MRae/YJ1L3GiPLYMFto9my8/frma8fxqLOBQHuRLkVvfBKqbd1bFg1vlxbVpcda' +
'Mr5eUZflynNbwusuCw6ssNxhC97wnHHr17bnjNuyl11pfdXUyV5co5jAQc+2PFhnS7SvzTyPbRKTzmYnsehKp+/AtKyWYCiJe9c7' +
'vKg0FbzBSrqbePlQ5Pm+Wb4/4u/ZUtJIha5487Vtb7eJlBNUlBWnPh77luvxstutv43TG80KEtwYfcoQSzCJkm7KO7WqwvuKtvwD' +
'Tcmolhi40imtjIaIwxbnNmYuV9k42haeXDnkNEt22Rig2h8UxCx1tjctnNFSKF682xx+xLDu99TCqpcmm0DbLWKuh43YRaVTvC5H' +
'e0oN7BeRTQKbeJxwrrtlOC2jfzfWZXgrwc6fLQEp6Vr+vEej0xW4RuRxR97S34w+x0Jrg2hmFD/gGT/4BqfU5nHUaCjSJWPyc0/L' +
'vu9OsauPD0qXvlaIPDNgTxEdMmRht8lsGVRFyeCzYzIlpB1rNiNMRlbpxFYotpYq41h1TI5ICaju2rLpun8jbZQWp9/wOFwHs2Vb' +
'XjjZllfE2a53RgxkKJp2bHPlfdkVILs3rhAgnbaLTKl08JCdmJroc/2KkK68xyxW3cLZNbDiG+OpELlcftDxySgn4GmiXMA7f2sg' +
'44mRCmYWA+lRXuR493vCDEc9HcJmE1xtrbCmvoGfr1qr0JC3YTjD9Jhz2668pNclyPnYjqHgcAs9Rhnwh1mJoBDAbNxCTkXjWHz6' +
'x1GgemqEj4nREEBHFBtlejhlhYEURrs8iffI6FCDzlXaKveu2ytImv3hw83XNrNdm/PPKMc4IIEIIH3If//tr9/+j7f8nzd9USPX' +
'zTTaPeTdGrBdrigAWu/PtszvDe15dV/OF/clMe4v7Xt/bO6d4X7VotYBBKv7/ry6P9t39+dvV1Cpyb/v7v5sru5L4UASy/r+jF2g' +
'Lmhx0aw6BNcvVnxZ3V/su/sLVlwVuLu/dCvG3r1vsQdKreH3Pn41yVgMLCASvGgACWTMIKgmRsbr1HjKyk//8ZTujE9/F1RY8Uam' +
'fUnKFfOAMlkzEkk5Bw727jAkZQ07Ts5Uvi1/37yqoFOi7teqpprxNd3t/rhKLvYd/vXtKrlQ/qdpzpVS/7ZKzrzUv327Ss681L91' +
'OVLx8sKBqDmsZ+GBr5gTplLHagzxElvqt5AhogVxR8zUeTXjr7GoQn4GrKi+O18kJTE2F17oj2adE6zitrR8BmUaVfD8LfM/fNhc' +
'+D/n796+XfIL3719s2S+rg0oqEjdKb3BmS8g0n5TrmYqq56LpK0yTFTvVNucyaYKq+lHkA0EzvTN3Pjw6e9ZlU1H0BHhlJ3lhw1E' +
'loHfOwHAW5mk8uQ8r96+fQXU1ZfV2zf4xw+x+Px9dphVKMFsO8sPPyZFmh7+X+7etblxLD0T/F6/4mQ7qkmKEASAF1FQMjOYEjNT' +
'3ZKoJqWssityKw6JQwqVIMACQCZVmbnhDu+M3Q53xE50r9vT64lxt2ftaMf0l+2JiVh/2A/WP6lfMD9h933PBQcgKCmr247YrQ+V' +
'Ii4H5/re3+etTtbG5MaA52oFOOHY6dqHsfO42zqMnXrX2WrYzSXxlHEA3gG6BuhgqBeyGzsQta9jX2TAow9H3ORdj50d6D1WqNT+' +
'BmSEcnzNbapFicMJJ/WOWHLeA9syslnUEBkmd6WGOaCgbzxi649gyfMSBj4pJs5M1rvy08bkRvsb/gD4TPmHnrI1jmKEvpA8dh4F' +
'GLYYsijkKTdRAtG2NEKIAABjSYBIMk/CZHwMd+tsxl0osKsEcqrf4iQU2+C3ngXLGHKJP9kimeC544o2xg4AXbAMoAkghpWIRIWm' +
'rZIOO50Spe8BPXCaULnvs892mx3oQbNjOM0tPch97+DwrtQ4jEaOknSUskW3AWj1kDsGGW2SHUB2nG0dLtaNx93PPtvlf9a78iVx' +
'ePWTDy3YUC+gdleEiHiqvQWUOYvHyrX72cvdhzXNH7yzdSlKQPoeDOsGRvhyl/955whtC9Pr7umGeOojRojz+5CmswfvHeH9Wcdn' +
'LFw+RyYmU47nLFwCzN/KT5Y0QKAzNl/EzCAhgF6mkHgFwo1iEFLINpBVCE4BtW06ulQRA91/3G0fxhnVv4fm30Hxm4bp7MaQkdWs' +
'lcUo2uZ9NSEL9H4nx892TKdRdk3ksebo/4Yzpewg2od3D1YV/IJyX5BCT7NZwuvhrEv3ZK3Si5Mdh9SJqmZgOQ/zfE001DwazgDc' +
'3ZhocHl4zW5vBpVsvJifGagCv9FOYfLazkfMl60k24fzycL3WjwD/Q/FLu9hlnqW6cdwsFbrDobwMBa2/wD+0TE6xme7dtt4Cf+D' +
'oqPfgXvlkYD1/0j/ef/kUoL/5u7s7MEbXy9pwG0mkKrApsxPo8QlE+qTJOKocQkHNwiWAYQmJqm/YjFJIsj78DiS7zXIFkCPOhap' +
'g/LFJj4NINtmFQUphY+EiNE7jimZ3v63gM0iWV9ouv4RdCG96dqQv/88pnPWn9Ou3dZqlIyXcZIizDJCKRihgcD8RuBPmZH43zDI' +
'1E+u6YLhyZyuu4DFHC6D4KntTteYvXI+GJ71Tr98/jkklNCUArgjJmoYZHTRPzpR92T/OR0NM+Jm8508YX5QDXfM1s50vaO6X+M5' +
'MoCMAUonJXOWIkgwg0QEpYpKoGHRgYxUw3jOlkF3un5sPzXbjjtdP7Gf2qbVcdWZg+Fmz+yXPgOzUdaO7fBn8knSxcIZgpSDchTN' +
'qzWI/DswyKrLtSXoIxYr5mURdmSntUzMgD8KPYUyqvBvbUf0W+RY0jhNzMUyua6+W7tr48a9MVZrVw8aXBmrG1cPG1ztNi31NWzU' +
'XQTGnK5d/JBon28Ol28RmAeXd9v/BvsC/9Z2xPwYs5iu3EbT4tvGxf+/fw9bxoijlL+J3KRTM5KFH/IruwfGQe2Doo5ICOlCTBpa' +
'uJymVbdblrYxhArGx83z0Z9M6KImZiJZBP4ELHz6A7vwQE4kmAYRTVmMhyBl69TIhonrBxVG4BH1CbtZI+KK+kTuiV3hRxMX1YrU' +
'+Ug7RqfGF+fG3d13dnrPqzU+9ZAiCV1ws37okw7/e//e3v+QH0Dsh7Pna+0Qz+l6aEzX5ScWoE39cFbcKPrHYreDWwDb4R1rwYVT' +
'8WcBKYiDqPJjAQVbjVkQvRWno+12jLdA5Pnvfbf5QS4bXEA8TdDAATA4ZIFLEjbDZDfMlZ6zMIoRXUkBy4oUOGGBvn8kTTUSzIjl' +
'o2l3suG0O8YG8pEEkm3xodiOGEPTbBXmnnre6Jq+YdWw9o4k8FdmJbBbBl6phyieZi8l19HbZzQMWVxN/TRgRrIcG4nvMWXEHXe9' +
'aLIEw6s5Y2k/gITK9NnNiVetjPFFzqHveQgbr9RM2E1HAGUdArpNGrAHvJssx4U3k+X4/fsKGnPH5iSgSXLqA4JCNJsFrFp566fX' +
'Exp7ScV49AgHU3ySel61AmMX4kXAaHzpz1m0TKv8o5f8Hf53N2GpvK3wd2vvck3GDMQ81WrpvaxjsAwQxWXJksv8SwhWPPUn0RI5' +
'FJJoLdUS7VS+yK5kZEoTtjehcUoTjtcPRk9Q5ydMsuOIfBXNIsGiKYkjAKXPsPhzGZPTYJlcX7DQ88OZ2BOS6iz0q+T73ycJuOkx' +
'RDagN344k642bT/l3jH57spfg702pUHCZGa+fhfpxGFWNPGiNxoNrqDywfPeqO/qWExf3f6KpHEEs5YVrV7d/mZpkIjM8QxPABEx' +
'oCjJLBcemPpqBMtlw5RwiSAFGLgK2kWXiwqCqoGIBmUXoyQxVFlFwrAeQDQfR4hhMq8hGhSqZpNozuYRYJfg6pAwWnHAheWcjKMU' +
'PjiDVUX3BjSDZRigYG9ATdLTXoJBTSOfJDTgTUA2LZu8WUR+mBIoMUD98PNFtZZPe40WLLyAIVwt1Oo9EhMrrisge5x7ZYro5p86' +
'/EQtiLjSRWvNgv8YLFjYTWNul+W7QU0dPpaKFSTj5XTKYuadMroQlzhYSErRseNFLpZJwPIUUZyyvcUyiEQFBQDmi6nYv0hpYTcG' +
'9IbFtXeE/2FOlmnqh7MuH4+86oerZaBJdrnL4L4WjodtZ/8jiN/vQwcyNX501D/vj76oLnbt2qf8h+Dir+VT0Wp7h+TsY5PRykxA' +
'/TETll7E0YLF6U21sruLD+1yXaZSyFe5r+UyGl55NTi6/Ut5OC+GPTydpFJf1CuPKg9pFY0XRfo+MUM6V1sTjh9LuvDPEZR9eB7F' +
'uCWriwf12w+nUeEDSG4q59wtVKkDAFFQr5Bv//TXpFKv8u89sQUzfkqqlW//5u9Ipc5v/L8P8j9IygSZnpMQ6Ace30cVCSzrkmpl' +
'gM8ibh8cbZyY7D0uToBiHabMrNQeNB7wXHiFAS0eZ8QB5+YT3vPKt3/7M/I8+zKnJjDOZIlfj2LeMeFmAcJVqZe15W5t6+dkHsUx' +
'WwLuT0L9pSGOKxxcFtAH7YJxGhZ31rd//d/JyZBc9IY9km2rhzR27YdpcX44JTuFhU6eWHJ2fgDMcUGXCRAaGAmNBEWGQUxu/wk0' +
'uyi4BiscMhd/vEyR94a4d8yKnJuNlqJEMRDgLcJjKVg6tm1WxEndJBDXvuexkB/lZLo2cYMqkB9J/3g8BarNgritDfHHTXa2jaZj' +
'NDDXtGU0Farnttd4ne8WrRgOmCrgNaOhYLyFfH/X1+x9a2ckHuec9uXSE1irL6+Oka/NoyTNeGQOVzGMVlFSYOOc8H/Iyq1wvoNi' +
'AQXSFi0LO8WFjViQmEwyAjYNCHac2fAlBJELOisFCN4nqB2C4CJQMilORZkhvvwG7GpCxzEjdAa8vgoy1idZuUGqNgJNb38jt1Bc' +
'O4R4htu/jwwlj30VzbBIEJR4KdQJAsCN+Jy95ZQuY+UZ+8WqXsB5H3Uz3qvX1NRZteL19/OPopysb8aMraM33uPlNVKcujCSIg4K' +
'VitAIEGGDgPUODhden4EOwJ29nh5k+3r/CGtoTCDv64WVVhzvoumNJzSOOYikvh0XjbGz/DoISmaCDH1sFTKPZRCJuydETnrnYzI' +
'6eD8RW/k8opZuCfQldbi28ZPSJUj1yD1B8nbMeTmcXAvXLMZXVESI8IJ0Ayg9TWTU1CbdFVD9m7LEC+SLmmDewEEyiTx52RFfRTt' +
'AS4UeUVGUwBSZRGBJJgrI05kjS7c0Vzah8ZVse/T/qv+6ejLi/7wy4uXQFW7pKWZ4XAbPI9inPdqUHsnD50ewBDs2rW9YkO1ug0T' +
'qVpCoqXxatUSSjg7xdf521Ae/Wr4qgeC/ucX8P8fDF4MyNHg/FX//OhkcN47NXA22NqfMayJlFAf6x+J82xDxQk80i2LfH5hEI8t' +
'IphmgJSDhGzS2G8ZpGW3DNLetxBUBnV9RiYxA3EEYG5g36K2IFu1yLc/+Qtim01YHnGxJS42zRY0rh7llxsH5r7NTRTiTkPcsQ9a' +
'ZO4H+hvihmE7cAdgc2om6ScJxYHe/lM48VFfOL/9swGZLz2KGlA0Z7f/GGV0x/Ont7+d+AG6gFkyj8hXYOwVBdBQuYx8ErMxDWg4' +
'YUCibn9DKBn2jwZnF/3zUY9U14she0tjsMLVXE7BomzAqLMEFF5ja5piRBaQVaCPuPHEhP1PlnGAfBAKpE38CEJzogn1otqhXBBu' +
'WG5Z2N6CwlipWIIYdSa2XkTYvG3A9HL4QFW0DVVj7I6aIFK1jWarZpIedoWSmMHTLEwoaNVwHEEo4cxFFMPj3f0E1U/Pp/ziin0j' +
'RLMxxUF9+5O/aDRa4ueemI0wghW1xExPojm0chnBNHuMnPngXQ8jMr/91dqfRwascMu+llMKr0JXkYVE6lOLKNZ2DPR6zl1/U8QV' +
'BlHiV3AHu9SC9rPNiC3DVxqyb4ZQVTd6w3VWsFt7MmyKokcAJoh/ymPEtr7905851jXhBwptCR7zfFhIF75kOwewX2XnxdAcmBWG' +
'9zs2v5+NWTJKXEDerSxaK3eSG5ZlSEMGCxgJ/DErssn1YiutAqWvZRma3bZlcb/YInpb1Sz+Qc2wAVltr1XbaSEzADr5+cWXw/5n' +
'veHxlxcnrwaX3ZYlYLbgxHy99PPbC48RDVN/RnkFwCmd+IGfgtKmzoDe8Unkhy+oH54tgyxictGtAnxjNOVkuNvtfi9cQub7977/' +
'fbzyxKo9xT+4oR+Y5uNuS2n0NsfwEmTBE9YfP0zpRMZNwitPui1LvQNxHHs7ZNexPlVqChxKqPiYQcjLD+yazk61utiFQiitvAES' +
'RjTEeV7V3nH4ZT1Ma1U73Fge25jWqzlvxOPV7vSp7UKFKPLhEyjlx+fjLcAOv33U7X5vGXps6ofM+15NXDW//HLsHWXz2dXm9lDf' +
'KoqwZTMe6K4f5FhSGgkedwtboJbrP2yiwLBM7oku3im8is9lmy/YK963zQafznIX38n5ydnJizt8fEou8MB1h5wxEcLLcs51GklG' +
'Ekaq0RKpQiSECLBHwenzKOquTKCaceqDhBAZYqKj9CrZXdnFoAT87T/y0uYwt2eD89Flf/jlee+sP+q+4/5NtzKK5uOYVowpTVL5' +
'i7xiQfRNBbwwHovdSi/GupznLAorxpimbuUsiifgUnxF5ws/jipA2RIWL1gIjfA/EKHuFVSJNOZ0xtzKGZ1FpJ98vWQBS6OKMY6X' +
'KXMrz+JlSqFmAksqxiwK2NytvIB/YCIuoF5VxfDYPArdynH/7Pbn5ycDEAoHQ/zq7DqCjj+nYUqTuezk2yiYupXTaBwRHJIfVYxZ' +
'GM2ZW3kRgvVuBM5A6kVxxZjBwXIrL05e9M4v++S8Pzjn4wl8eH4E/5Cj298lc38SVYzkDXY/dCtqKOTFksUxw4lgyWTpwZ9wX/zJ' +
'O/XhELYGmh7BBuGDHQ5maRHTvNC4B4tpoCzpTwKuwLICK8QdIJf22WA0+nI4gOXFWnjv4Ji6FZyaigH8i8JIhv0T8rx3ftkbnfXE' +
'MLlpBJ0ZlT+ijAGwsUEQyM11zH2skydbg+krtPbifHA2IMc98vx0MOyPLntwX7RmWaxFLdWarLonWoMF4p/nrZ0Ong1I7/R5j4x6' +
'P7wa9mTXZGsi5S7rWzvXN1hCrW9yLY8H5Lg/6g8vB6I91Rrid2StNVq55mD36c0NTvtnIP0eDU9Gl71TMrq6GPbPBhVDtLfvTQ9g' +
'5mRzudZw72qtqU18PCCvrk6Pbv9sUFiI6bS17zha95q5BuE06XN31gOZ/I+f9YdZx/LNIRZE1lwnN9jiLumdnL/sZRvleEBe9E+z' +
'sXZsrzml21oTRKBiyHXtvzrpXd7+GTTTe3YyOiuOFbZJbtMd3LWwsOmOB+SoN7rsnw7IaHD2bHgCTcrO0dYk19qdE3dydtEf9o4H' +
'Q/JqcHKstpzq27jZ9Lb3rbiuo/6w9/zkjBz1bn8Kfeyf9keXJ71TNXOiDrm+hz95rcdcRElSpqFpx1vYo7UryijN1TW4AzN0cn77' +
'0yNOKEfk+bB3NChqD46Fcc5JIvgRcKD/uYVixyc8SPn2HymprnyPGsSj4JQB5NGvl1y63wNRMM0CWXh4RYLEasVQak4W9G3YD9n8' +
'BjnTOIgmWiQGGpTg+zWoDB6DnB5mShQLUMYFO+4KzQkrrmJAXexZzJIEbUjHUnfRBkVl19HIAY1ABsuSBkI5AqtWPKeBwY0CvFXb' +
'sj7VpPe2ZZJBwSSFUjLBGeSWWlmFBIyR4lGWTS+bo4YnrRV8qEL+Z9A9NHCiWQHMNpAbkaKQ+AyWZLhMrklK5+Pb38xFPAtfK/5P' +
'wThF4+AGXgNZCm7jDlJCFZtOUSTPZCuUrN6/FyKW2nLqVYBxl4KXfPtx19Gk1Fbh7pNu29Lk3kwEMwFvf0c9t+tYtb2mJcyF57c/' +
'fdU/RYW7Dm6nBCcr4QvkJ8JyxbhFR8hUZMG+XrLQD30ooh4yVPMkU4XncAPe/hNKDw1CSRPPRH+kO1o9XrQcuGmVewATqZtFoP3p' +
'y1AzCA1gGTzdiCy7yGOauMKPXcGUgdCLTNILUiysuRBWfZdvhdvfzhc0Jk3hthDGJrjUQMsA15Y1Cwqob8qmYPOByjZJFfHjScy8' +
'pfREa6fXy7Sd4uGv5Xf4lu0NbX3UDs9tbxaiAfLrJV+lotwLFsMwN846KHFsDB+ZxcsFGHfxbTKJl99QXjgY5wNUZ+ZHSkWa8cLx' +
'ifQFsXUKlYmFLZdU02hxtYAl/YyuWE1Z386uTi9PvkRqigawLjReoMhFJ5ew/c7onJ1FHuPoCYlWvx1+PZMvci11TAn4rOBDLmry' +
'hAKpglUc0xQSp7K4tAcf10XpMS0OqfRUVhefOrWnTbchDuLg/LhHjl72T3qbp9DV9mLL0lXRBK3LYMT4bejPpf1o7E+u4WwmZOWD' +
'9wAGCUVAYS0LuzprKmuFdNAmUc3WEg+zOIJ+koAprgeg4pE0MPN9xUs4QTWTJcRgEL7nMFwoAL17ChvB45EBBpmweJLFZIAiYKAg' +
'Dj0FTYYnO6LXAZqRhANsCciMYi1CEx1MhNNvJkaNB0llVIqxcesjRROVtOtgQWyN6MOhoLMlg9NYdSw5CfXc1NaQUpzr7+ExmWOR' +
'FkUsEsa5m77/8qxj7odnQNJYnCjLjdzhASfssFJqE3Wsw9zNlnavZWk7zMoZI1ASgKMnP1YNFXuCRD/uuXoqPVmuTLIq3rlxIetK' +
'eqJj6olUwOTrOK3yJL8d/o9I6NuReX3OAyIxw5nVzUUhkjiGK57FA/RaiLuk8tYy8aaKQYzv1i7Hqp+srVyIuAUojACBDIkz9bZV' +
'M0pK6hFCbuT7N1Yuflx//yW8L8Mh9RmeXDNvGTDYENWF4bGA3siFhC30oyVbMtMPPbYeTKuL2pOupTunskcwZo678pObcNKbQPQx' +
'tipJzSOqrkHwUfYql0RF5Ty4DIEccRf78v595xCvfUbjkHkyOkR4eiLu35ObXVB1V3I7WsISjYy/8yMqGfpWGlOV2RukCfRGZ/DL' +
'uWiE6+E0TFVKoKHMNoLBCdkB2Q44Knxh6VC6Oh7yaA6sfQyesYRTBY+XAgjTiFt+/dDHlEO0gYOBB8gaTASKzrLhKtCQtS8/CMV8' +
'+IW80IjjQFEpsw7kTzruVskBqwtjAtwJdwj+Jcos4N/AamxjeDV6yfnIWe/zLDJmEaWJ2Aj8RYR/x8vdL96Jo3vj7h5YHzBQRuJA' +
'yIed/MNQNhYfb30wxIVOU1wofb/x8PeNrDufvax3tjTY/LgGdzstbA+iRsUTdf2S+oaq9MPWt7+JJz7nDmKHV1soAdRcLi9CZQzO' +
'qihY8LwoFuZiZEySWpSwMcYZGQq73EoYJSSgWhGE705ivwORrdtQDsogNE9IJb3EWdYwlHn0fNc6TPzHuByHiY59oYgyteqJv4dP' +
'cGRcETBtWm3DtNoaod7BG+aBY0CMvspKxU+rcOC7qfRBC6j0QauUSt9HouHll/Dyh0Lxlb0dTgJQ5EM5mfq6/RYpIHe3karUDUiX' +
'dEAhh0SOIBL9QR2FE7JDECK7xHE+RSIFDkLekHIhqRAIllAQweY04a1kQQFAzHjWKfHDqR/6KSXzZZD6EMJORZcdKxNQrxfcqr8M' +
'08dd+6ktpqRhOnyJDCjPIoJUeDAdDVjhlar4u/nUPHDcLJkNQKmdXX53F9LELVEgcIWRGXM2YizsvvsAl95SzoQYbiqScSUmd1me' +
'3/Mdluf540V3UfeBl0y7OfPLeCEWEGp6R3O2h2kkKxr7dM7zSji9FxgHOLOEkueD4e2f99BUj5VauOuOyp2Ei1NdcGVsUW8YxJ9B' +
'YiHNqHnNRZfdv/wz3ya4TkgjSGctm9EswFx8tP/ln1H3haUC4TUit/8cpMAkgJX6AdWpAetqkovHplijzHintH93vDDwB9SZ5lcW' +
'dc115O80+UKrEwJPv4Rd4eLeMNYuHrgv/NcmhN6rHzdGGL2CKQxTFyJIDNxnsGQuNvjElseGmdDmKIjSrs+vyMX/AnoMP153q5vX' +
'3r+3IPBBJpRuPvBEVvXF1cPSRP4yk8lhgVwyp/EEwmHXNL79VVbbl3fqnM5ZV7ZXr0CIYknfEA/y5KTilt5rwL2Tils5eVVRRIqZ' +
'np8AFcYvZB8rlGUQM6WoJH+wl7657FahzqWfZRtCkFnbbInVqu1V+bNnywAL9XEHqrDFARQHkIsYmIfL9x2GBc8JVuIOZQyDHxaL' +
'WTNe+WWnK0/6IWFmvNOtmgfN3aq9Ky/z2sQirzaKdQeW0PcFBTSETwQghUIRyy2+xqchO/qcqEMskn7+1VU9To6TKWauDRTEd0EQ' +
'l9duoHDKZy/xGhrMnWazYsi5fmrvW659AKL/jhqMHrn30KZhD4AxmEtfTzpPHctVH2labsupGfJno225jQNL/Tb3W67ZUT+bZtNt' +
'inItH4QE/4zGI3/WrVQOS2V3SGxQyjnWRkbTg8sV6Dn5aglyLzcocY2dov6+nEQJqQIZqSmv9Yb5A1QB+OPMD/0oRNvHE4vH3maX' +
'UU/QEmEsyyjcrBfakErHprmlmOEgooJxfuqZbPq0gmpvxa1IO+Bxn1yd9cir/p88qigSVkHDOci8GI+LBpEKdmaU0hmrVzfG9pRH' +
'KNcrxS7XK+TZydHLk/OXA/hspSZimUeDZ8P+q5NXvUcVY3Id+RMGsYC1DZn0iX332EoHYlSyUG/8mrCtVupFg1C9UucP9I4xrmt0' +
'+zPuGx4OyEX/R1f985Nz6Ht5L7f0rOC6QEJn8Dk91qLQq9nB/cJ6LYnRY3O/JWbzPPNc9E/75PL2x5oH4xEsIjwFtzD06qh3Qp7f' +
'/vjo5BSWstBdlYIlD5vdyg6b3XAPIKrh2k+TNFpkxjZxITt2VscFGVMG/44BFVSGS/KjRQA2V7W8b7kdJzvFjtvIDq3ZabkAnpjQ' +
't2kUpdeV7I7dcU2Rbo6Ma+XPaBrF5sofxzRlNbJxSX3xiwPEseT/txvWa/eLfcCGMA6s19igHvmbmWhyayETnzL6oBuXqroFaVNp' +
'0RUTjN7FkNxNTQbSk8GYp4xvwkgMxEcjNQuRG4SCS7VAIGrIG1qWbsNHZsXNcmyuGeY29N+hauv/FxaoDWnuD2OH+k7WqE1W2EJW' +
'2Mqxwg6yQrjGkBECGNx02qL7tGJ0OJJlE6p/NmtashkY/6MlKXpE5jm3D5hducgNhiNQhJfoqEEnn/DMcGfAgjs7FwHDeLCENHab' +
'0uTEo8V4akCM3kZufcFwdbRwc4MUBqSH4Ji4ZrNoSaop+DK4rF0zuDE2ZkkUrBg3BeMi4Q2w8Gb+RDUoCLWHkHSMrQMj8ASTN7Iu' +
'cAPQih87lJbyBp6ci6N6r5viDgNfTpLiRr1H3a4NEe6a4JXd0JvE84S8t8R3gm5J3Xj0ePNlSOfvbrIJ4ZfEJnK2qD+k2SY7nfZ2' +
'fRE6eLfK+FAl6zuoSfBzu460qQoA0nxR7P8kJ7ObB44Q182D5uG/pXSt56Z8RzG6aRmNNpbng2JaHyMLK+HAbtwlBUgj0p2cf98y' +
'Gg5m9GiM3bQ7H8XMN5j4JufWzP38+jNpeq963JR774GGM/yoaLHPp66I3Ay4KHje9eLxprcAbfu7XS89zJwMeO0xAPeCNvAoM/fL' +
'7KjM/i+TVWWkrerTF9Zrg0zK6Yc0JGbi5wZ5UxwN8wR/iVIz6gM5bQB8nS9658dcpBTidHatVlPNuARefWI/1RorecPF27mmKzVj' +
'W++gb//6+sbFsH/RG/Z3R309CRJHk5ulj1UcMrXDIL3T25+ckePBSKoQo+xbPOWy0Hq5qrAhuxN+sqD2ZhMxwnNHyzqoaSaeBxyu' +
'tlXTqtZqW9Uq0HZ1MpJrf5pWa5qnT7FWYR7L783xoqaLLCtOviEIP2A0vf1d7NPEReyfr5cszoJZIkh9o5hkkUWEiuiEV73hSe/8' +
'csRjOn3PrUyXsR8lEQSdBXTMArfy/Gp4MhhhUJ0/gaDURxWohgxIFxmlJW/dhsVD16CVcQDiiwfNiFaenZ6cH/eOoRneyre/+Pe5' +
'dkTg2lvXaWbtsPUiiBJ/FVUM0U7/84vTwejk1aBiiHb+9v/KtSPCLt+6jtafmT+DudJGJeI3s1F9+9f/p9aOist769rtrB1wqYkg' +
'PtHO2cn5ibgi2vnTX2vtyLBNaEcblxctYz49sp3jwdWQT49s52/+XW5cPEmTvHX3MaRPhY0T6IEgFy5pkASMtuieETG/tgWmFYy3' +
'YJpLkqhocgxTOTkXB/G4/1zbDhinujuPmEeTiiFiVWXk9Jm4DPKKCqSUPW62W40224hM5IGJtrlvoCHXtc2G4c1n/E9boBDxX61s' +
'voJoHO3SAIJCRdAnxF33gmkWMp6okF/ZA3vsTAHovhAGKnvQbIkuAFuVXdC/b2kdiCnAZu1SDFOXnRjiRdITF3kfeER71gtnYtPm' +
'vurFpNMe671oyV7Ysg9QTiPrRdaFSTRbzlkQ7cbMlz04EtfIEK6JDkA0efZ91vEmk4a2Di0HJkV9X62D1cp6oE+DrU3DVMTA704A' +
'Kkz2QkXGH/GrYj/wqF/ZjwZ16L6zdT+oxTgon4dcN9JoGUe7WEJQdOESrsCePMWLvAcifFatBLP3bUvrQdsDUiF70M6mwsm2pKP3' +
'oaH1QYQhs90FjD6MZE/01ISL21+Le2JpZOiy2qKs6TWo6lL7YGpBCPrmpJTuUI0u8WSJ3ZVMlhBh28UcCt6NMdW64DTtZkOfFXsf' +
'CPpGFzp392ACR2O2ZF9FuylLYDXUHlV3yKW8I/oB2RnaZHhN1h5v3SHtbHlaGsnIeuNo80Fn0e4sAjYU+Z7aqJge8kK7zPvBg7bV' +
'Rp1CyZnvTjZspM9AVIFbAMG9ROBbPSIKLx+zadXngmveaJMnxkKERjURZIv8XdDmfKiA4XtZulLxCT1hKX+Pm+U2usYTp6oLI8Du' +
'LfSkqQX37OQTqaTaJ77CRZ71IvO7NvS8vFwS345pWZ2asBRBJlfiao/aVn2xY5ttcT+ZRDHT7zsWPNBAP8CHzYiwMzGgnMVCyfSg' +
'jfBQbXQu6JeFJQOUGa6jbNNWiCWNBTTwV4yD5rCQzX2WmNMo7tPJdQYixWrvMJbSlDONagwzPUa9Gm+hXj8kH6Q3Bfk2sHXwu6Kh' +
'Cdy7GJNzwOMAa2bG1ME7rwXNi7ByQjTzKMcmQH8kuMb82VLi61ctDBgxeJihY4nmM6/8Wxqm3Q2F4ylXn7UlkcqDilCtvX8PiJ0Y' +
'7gP7T4X8uI1DDXBvs+mNN9wD5anPfDzQL0NtNMuY0MUuzqQKXQ1L12sRRUG3cNYSBNWr8dyScie/blJFhIYoCsQZrd3VJndLgl8d' +
'E21dLqn5HJoiWkW6Ax0sP9iuQPnTfOPCeKt/tWbYNTzJOn6tbuSt+ztV+GMvrOXCbrI5zBfDAPxYbg5uW4bdusMcDHYSIKKG9BVL' +
'y7A0cxeQbGPqgUkFsLUz4/BN/p0itC28k1l1xTvy/LjQA98r2LOkAQtXkRuTpHM8b1MCSxBYfpS9x3aKJqONR5y2AZnKZlvBq3yQ' +
'iIsAg1bEStm17c7OyBDafVivZBI7OPZB8e8rrTrT942MAzp2hulY+oUDZ2dk8LEKoMjmU/4zESCRjZr5VeSHVaEiSwVe4BuKAAMF' +
'Itmoufx37h3sEfxXMWyOj8816IO20XIahtks06A/Un8WZzQESn5PMjDsOC0f+CzHurp5TnaYf3ZUZA3dDWZxWN76MZsmhfO9yXT4' +
'0ZiC8OVdglE2WqQJ9hf+6ML/3r/nEUZwoNIuC+giYZ6g+ZwugOYeegzURJkHpCWHgPmep8djLAXChfhJilplRrGRGn3xRYVn4lYM' +
'p/Ha+EIK5nbj9WuxQumTBrI3zDi3ORXjp+YLmZRp269r6unW1qel9mM72uOdrY9DSnDFsJvaw7aTPQ2hnPrjXL/LtW03tz+Ocq5t' +
'6U93tj8t9Kbc8461/XmVhlsxOq85dcdL3EcUC6yS299xlAUWQN5AlEDeAMfOyUMS81XQJhbCUHPdE0nBFeNA62CzdceApLahv+C0' +
't39CyONa8ITRqqc7ptWsaS3s39FJYQNomi19+a3tL3DRe19fIlt/vFlon6fN6q3bLf35Vv55oQE6ptgyeNyilAaAuI0PbkhokBWJ' +
'j9S7iy/s11IWQ44ZBUEBSxmfNAjQqW524N+/l0dOBrRn97KaPguQJxb+Y42VHy5QtsAv7aIE8MXCf43d8KdVuIoGRf49ddt6fUjG' +
'MaNvDskHGQqaIX+QBlFbNdF82q6MyfSY2LgiFpCXTaJTPzLg7/T2N56fgUngp7tdbfuDCKsEXh9S0rLZjLIc08gsf/VRhNIvTLTk' +
'Xt0Gt/DiC9nOz+CwPdbdFImatZpBAIp43m21xcTjo12cs7UUiT77rHZIbrq7cw4IKSNjxKM2PvrZZ/U5PCRfkfWwCg87Je1+9rKu' +
'twwP7Ja2BeUoFmlirh8hxFaNrLv896F280bevOE3bw5zMbJ2Pd3rtOrc8QkoS6aj5FuunHZt/a51UM9i91pGutdyLC3yHtHKq3a9' +
'CsDQ+EKrVdup2tpLjZaht9fIgmdZVwEhY/oy+iOndMJc23hLgzcKf7tmQI0mN3eSjGlAk2vXMmj65tIFBG+fBd6R51rGZJniv1ko' +
'wZu1axlvblzLCBgNXcuYxtE3DP5QIN82OPZokl7yC2DIcUxHj0eYXNN4xtT9NpSbBC8BXB2Brwo+jb+O/fhz/ccfw9fDaPJmyBI/' +
'SV3LYIGfMhczTrQvJAGdy5bg70vx75Gnd6pZw4tQbmGZuHa7tTMywELxRnTNQUGzrXc9WIYzJlsxO4YNPRcOARcjNMQPrGaQu3KC' +
'xuWKAfKR++gR7in4W2sdkVh74cy1DEiofoOTj389F2s0Xsbhpfj3eJHAvF9HcVhYJT9BAZ3PSuaWtgwZdgr9QAczzlFlAre1K5fi' +
'UfA2Qyq7IVzMrq19BNulKeTBuuUkgYUxnTFP9EPpDWrk8EuAxMNPOa2OCR7fVs3QQmbdHMLJF7DBX79/D/98OMxTR84IhZbIQDF9' +
'uegy83rRbTWtHTy74BNHsxEnDA3HaDoY/omnED3m3aa1MzqUnvSuDRWGmOnNZ91GUzrZUx/AM/+o4aGxG+6DktJVLgy4sl6ABQrb' +
'iWLWbXTwB9hankEshIM/tR0tXfa4rZUjVRVc3aTjNZWK0h8dXR33T4YDCDIX8lAKcKGQnP/1EvTdy6tjjk0GkSaelJUwUgvhA9Xq' +
'TgM2uaYGiSmwIrqMKYC3jTBTG1qEAB2PJtd7HHXwon/aG5GjweiyNyJVwBPQotmjuEYUCM4sChaM9EWJCJP0A0ZmkKmguiwBKRmH' +
'7jSyluDiis5o7AJccsIU4F8IcGwxEznSER/LI6nV5/bAQad0C7SbRmdjCzh2fgtYHbkH7HZhDzjUmULt72wPCA1S7IFmtgXsZn4L' +
'7G/sAKiVUtwB8C1JHWTUGh46mtLQUfr77o1UTde765prlW4exdXLDsmBUzpB+x3joF2cIPugMEEtNUH7mxPUbHT0CRLW3ZIJ4s2o' +
'CWpvTFCjVT4uVCPKT375qneMzsagnPzBVyNyCiOy2g3PocURUUuOyMlG1MqveKO091zbK+u9s1/ae7vhGHbb2liUpt5/s+OoEVjF' +
'EXjO2M6NQHhBNkfQtgpLUjYC1BHLBtAsP3RQINzepLyFBYCiT3IErcII7I1dJby1JSNoFdaguKns8lVBjb10UOUHpQMC0OaidMo3' +
'VaMwoH1v3PEO9AEJ3KaSTXXfgKzyU8IVs9IRNcr5Y8sxoN5ofkSNdn6VWq2tDNJh1r7dzK8Sxi5IBqmNqlk4K05rY1ydhzBIrq6W' +
'jbJhbZECsOJecZTN/Cib2SitjVE2nIaXH+W4YSl60MkG6RSOk93cHGTnAYPkVoOyQULJnNJBNo3mBsVrFA6cGqOzsZLgsWwUVpK1' +
'G3KMbY2KFxbyYGOI+w8YIRopyga4v4WiO0bHupegZGxqc6vatDXZLsvpbMq27mFTTusBI5SmolK2VU43IQHW7tzDjLeKKlan4TXb' +
'2zlxIxvifn6Em7vULicxYP0rZWSdOxjZ5oByFEbIxaWs2KF2s2VtX7WPZcXClPoRVN+2HIjr/K5kf5MTb5Ulmt+Nj6G5t3RNtgzI' +
'7hh2C3lzFSwdTceq5YfWyq3OfmermGFbNs0TDRGaJcm/ph4V6KIaShkdL6cArY5xkHW70Sl2++Bh0p3dsp18pwX63GannVZJpz8h' +
'omXNO4sXdrhtqKZbmkD5VWsjQ7c5Q4XQ7TYu/zWMm49feVw7hri0A0XEVfA3Fpbr2mZjs7O57uClHYitzg9AUS0FZa8bzfIgZKh6' +
'YrxrBsHl8nT4s6uTywHXAI0CmHSGYSXVO/b10l8gxjXUlH/jh+T2F4TGc4r/inoACU8QCjkWVhyzFJJIIVODI0Kj7SMFj8ztb1N/' +
'EglsO9B451GM6HSAHhzPKSLMByz0AJQTFF08PRn4NxYEI2y+WMbx7d9HezMWRHvKb5DB3OmIrQJCDwFhTd2nPF508zN3X4LBQn9B' +
'ZWq/fz9ecFh+PnlaDrpIPgcVgoenGuohBFGCYE5PFjsXNkOYcK3UbNNIWDB6G8UebtNqwoKjaxrDDwgxEZMCx8q0OzvV6nLx/e8v' +
'FyZMMEQZ1NBYabazO3QRTSjWntXu77eyB75a+t/o71ray95yEYh73MHzg+Xtb7+JyHM/hPlHUChMis9qQ7pqPRFrl3BwcLFJMLMH' +
'F0saDZR1gBvLOIcWWRY43V2YbZatQXehfufSxA8Lyd3qujwdHFkmQ2vTwBjlKhUB3ETdCjwr6ojweBn5bNsiVR0csOZKHBrc8xPK' +
'OJaBsp9ksA88oMWPDsmKBdGEh6wwNPZAPxfLIBENwBQv1dHCFD5DVJvJoPFi4s8XUYimJMiwoimUQYIcPUyVSnlKFMngETmCHsTI' +
'3g03uUzALoSZ6eWjCLcDT5rZAgvjZTcHpbhY5JNlcNnwL84o8lrt05bjFiW2p82O22yqAA1wQs5lpjvECuGyw0ZERCEZ6wM4vwg9' +
'xnE/SLXDwSnxRTlKQD/abRqYSq8S0pYCwoBIOuZY+UROMONJOD5uMYOncbMoEAdJK2ql1jE9+uugZcGprC6whASAtu+AC6Jutls7' +
'SDtqO+JDGVvAT3C3ydP8Rbe6mc7x/j3nfjIBqvbU7Lh2rbajlizP0gprws2/menkaaft5o3A2hOoDj5tWS6XM3N+lSb4VfgoLadT' +
'kwLDTtXs1E2npDcFvq5oaLXpyPlq1QSjN6r5HFOcbRdNBBCoUdI6yhsy5EVw8M0ALceqLxY7TbfRhH815bLRtvBWxyoIUx283FI2' +
'lLzVuVNUVqBB5RzpVh27lU1Zp2UsFjv7NZxKc79VN51WyUhUwppt7u+p2zn5lLtBVAgR90pKmSj/S8bs5UHsTcfJ5BBMtlhmyRZZ' +
'pBdVWRsQebOEU4B5olGcCqFDY42rNErBTS1zNDZd1Qi7n0Zpvbsy30pHtXi5xFcNjxqyB13ZrAock27pFbilV/5j9V3hml5x1/SK' +
'+6bV6yv/NXzcn1ZXmX964yMrv+ijRlFOPMcjWFWWBsxv9e5DlP0WlqTa5jft14fl35HZF/CdEl9G6RSp8A5EW58uZxAblLnOEejI' +
'E5WQUiTBFFiqom+yzawnh9lVXnRc3sJAZO0uuOyy9yZRqCiAxu/lfUwnQcyY3P0tMyGzfWrvchK7UqM29Aasm5FXBHak3rVVtrfN' +
'lnB5Zw70fD9UvhB2RG/bMe3DrG/iSzrRyCjoQdOo5u4hVI/s8B2928+pHnUwMdzV2SwpaaO3JidgaiZ1o2Lpp5v3TIw8EnyBuFJm' +
'C10s3pFmsvyENe5YPTEXYja5EfPjZrPGmUFdN9GUDA2c7flZLVra7hw3Jlrpg87GbLY7GxuwlZ/2zECquGLT2JgNc792z+xLQrG5' +
'zvuHGyouHzefFsXvqtnfoL/sHNTtjpxA51Bht+k6OAohipmoWFEhWHeJ3UKZXaIhS3ziKtc/UGqzPlUOS/rVMuHJKKcsIvbBHmxJ' +
'gQ57+7t4vuRFbEsU4JrCZNfK3hTrgWj8ag7apJ7bkB+RQeaLrkquF6/8f0j9k3KqGE93zgOPi3rXXFfINr2nkg3wmnoFBlC4iHSf' +
'V73OFIR5QUMAD8hONbu6B06QrLcFqRozMXIlkpSEPS+RsOdCxM7pLPNFbce0Wzv4TTR+1YpGH94dkRJzn7xqt+XHHdO5U1BttEq6' +
'gt/iUu4OZIlxRR13rrL2kDocGsWLUbad68It2tvwimK+eS9BR9u08dtCdHF1vtBKCZENT8s8fsv/ypEGuIrpLmryMkEXo4A0k9cj' +
'aSDQpEwWXi/nKs2XA/gprD+EJnEB35+G11CAkivlmqYtgAa1A/yVD2E0XYFvadgmABfk7YH8EUGIM1Qaflk9rFNKDS3Tdor7RNxs' +
'ZlCaH7TkGQ0DAlNm8DSJfBk+G+KHLpdvFCrH6EQeX/3E4RREBtLzrIO1sY8JCfsKCuLGsG3MN9hHFBnteEORYyN/at+/ZyJzQAW8' +
'b4lzVD8BrG9rX3PFXnOvaITk3mSD//Gf//dfZbE4j8hAyqkqCmcz7iYfQBMtyRLggFWYTC4lwT7IJdEftI3GgWNAcGAlhbmZBQwA' +
'KtSaihhQlqt4RU5SFiYkphCYioayOFrQuYsVpn779dLnwMa47olBBDcGE6cEL9VTmIe9Yf/LYf/05EjLX55EMZ3QLBdxMOzd/jng' +
'evHiRCLV+j/9lyz9T2AFZbmE4XISMNXC+e0vj077g6wMjsxC/we9CZwkPT1Tz58e9Y6gaBA5G/SPeyPot2rmX36tt4JBBFoSe0DB' +
'7rs5lhenvSOsAiOH879krYhaOlpK/UxLiLz9yYuT4z65GJ6MznrqfcjMLySw58vIwDoNacyGLPAn1bVxo4CuYrjS1Zbii82gPO2u' +
'ymBCVS2KxxmELgaS7tpNY7XmAXm7TfSNG6sb8dtuWcZux6rxaNMKfrpi4D8u/t9YUQgWTF3rQy6BZm3c7O7znJy//Qdyctk/w0UQ' +
'G5wn2osNLtKEIKoYm+T8wei0RZIQTxEq3nYcXkq5rUop82NiNduG3Wp3DNPpbBwULYuELhbBTTbB2DROceBPWerPmRnTmD0HPlqv' +
'y/DbeTIT0gKEimNvuBQrz4AGRHHNaKAzY53b7pjSiaPSHTO1QH/QUPfr0J54CbtRr+AlyDL6T/+lkrO16D0TR0t0TPg1jjDMFooC' +
'aA1KIkQuhoPzy8Gj7W2Ks6YNdkb9UB9sdd+qoyC6Y7fqYk+2QP7LlWgUw0EOXe9CG4ckXoZH2m98YGt9ZXyzUJZc4/dynqAlyAlD' +
'YrB9WPLwS8ZwT4KpSillJo+NzuQ/eQWSMiUjfWo2Wy7AFH3QV/FyALArR4PzF/3T3jEArwiwkunanMaMfcM4fAl3jqKFBIiLlCnE' +
'9vDD1TLQvp+7bLT1D55g0V+ODnMxGJJ2Ihb6/uw3PMqVOp8yxIbMHUjrngy6dntnZMyTmZ7jtq9TgM0S6Hr7CEquEYQSvtzMd6ht' +
'OB2gEC1FInLVsb8GiJgRJi3nWWbvcnjy7OpyQPqfH51eARAKwF/2hmc90v/R1ckFQG7ibvCjED03IVWlHnkTMN3HfrKg4MMEIRkK' +
'qkOVnzhlezzkForFwi0o8mroOh84LUVxYa4bQhEc9JBMsboiqaygGuMe4GVElT1hKqHwJ4TvVpTjFNrweCcAS1q6VlUuLK9yDXKK' +
'RAzPQ9G9ZXQRhefMn12PozipMiNGyRmPhxQ2tuek8BRQkZfyqNtlWiIK/On5SepUI3NtROaNITJAa49VPU/+sZ2RIfI/8+Sbd64X' +
'M/rST1XXACzAAPyDCePc1QBWxzucT0bld9U3zgfDs97pl88/1zZY/lHH4hmpsJnahee3ztQm7Yg0oulp4n35bNTev89gsPlQSGS+' +
'Wde78OguM9e1PW8HbuxU7d1qVLQl1Q7h8Rt8/GYXWrzvcW6q8SjEY/Ecy0ifVO2zhtbmHSuUpvEg5GuUtSNRAu7J+5cJRvgOIAZM' +
'likK8NkVfphyeIj8w8/XJsC/Zbzb97rK8OF7hoASAE3qiaUhBIhvco7wBoKuaSXLRM+1/altQd4TvMxz4WWCtqSBYhl325x6/vLn' +
'5PkJwPMOn/dPLrksJMGL7KzMQX73Vf6IUfmI0XAktGZxCxZXDWcbjJEGJxeGZewqoeODzgH5SGk8ibRx8gnuZhOcDfLB7M5qu2aj' +
'Uzvc/NiYJimNtk+rw9PJ7pzN//Gf//p/JRe9U17b8gwYqBAux/tNT7EWREIs0AoIR54s02OcriomYBmcdmrvy6St0tlKooDGWv9x' +
'ZkpcVo0WmjUxl4dbLUU6jz534hJMXq5XjjiOhW/jcmafLjrJ7p22/+135HkfgOqgWiZOmXcwbuAGa2+dsoN2vm9tI+M7RgblBbC2' +
'd24xL6Yz+sCN9t1nrlE+c5FHJ9d+2bIpy8f79ypOpFYrOVCQgJ+dp8b2zZ3G0eqOLd7JEw6SvLl5FgUw07mBHBicy2dKU9kXp3SS' +
'SeMlW6KVq8USMhp3NzlWw7JqJjhRM15FjXHtneDgnD9Rc21QjT/t8stjc22MtcuHHzKsDA5PwGisOgEJZYEq5LJIExfAXxmipzIU' +
'43ZGCO4KW7cOrwK/gfo/ACDKL9zU9pxdEAjxQf6MccP/EC28NkCTAzhuY07Xp/JvhT7nsPHUqRjTtaso6Qe1//PEFJot7H9FV6v8' +
'45wpAvRxVXQCOaNjWarND9sORkDDCdXyuxYsni5j6nK5ESNjhAUSIbpl3lREaLCKAEaFBAiSpkF06zgn6y4z17tKXCbeTRemWQnZ' +
'xMsJIusdb133bna8m0z6wNg2du2HHhrQDfFjxOOjmQqq3KYxRWrxwQvTBWHw/XsSCf0pY93yW9G6KwQNg0Q3XSFo6E/QIApn3WqE' +
'vY2wt3ued5gHv97b4VA9kHIG0M75mctKX+QTnuk4qWLDN7vQMMg6Xu1QNuixZMVLVqpJ56luqjUkLFE4e2KLEx6Fs8cObFYUXXyP' +
'PW43+Q+8V8dL2ozqJ0Wb5+zhQ7kYUWFvZYCa/AHVEpcp+EU4rPwPkC5krWVb2FM4cPc90gV/n1PEfXkSvPWe5xneDU7Xtr0+h/o4' +
'wXbC2L6b9be5IPXXZNQ/v+yf3/55L28yzaQoSd4fLq8Adn+npRpQ2MIOOmQ17OBtYoVdYEP7eSYpO9l07mGSExawJNUsEdv4ZFHa' +
'2KDzThmhd/6VCb2TsTP8uSE5ZCwNJ2T7ZKSx77Ewy3zZ5G12515556/+kpz1hrc/IbKIeV7uLso8+lTZ+1btLmL28WocIoVtKHCt' +
'trVNIdPfKuhxD3uruPcjbe9HmazecTGIQ5IT9VdBbc6w+hD3u4RMFLWX5nTSmO6DaMi1lxZaYzZeLFn9RewncyptE9oeeCQOts43' +
'kISnbNFV5IS/PkrZol7/tKkIIz7E0SqkeOmY7Y8VzcEFWhzpdNpBXFzbMhynlJIWAiFEV2zsygNplIuu541vCxfER38bwDW2yJ6g' +
'FG0In3orGzpC4aS3tugIEsY5v9rwqd1v2DLZyhpaD2INvyLPb385PMGiOH/SvxrlPQ4Zf0BEvGswW3/BXpuTKJzQtFpCLZtWhoT9' +
'BySbCjXMyY4rdqeU3vAASiEuyfWKNrhNyXLdzWl2o3nGZfZ2yHPkLegR7CdpzAIQQqU8Kso0z3lFFwpB4WyCRsxVxEvU4duK+NCv' +
'lz4PkBb2TyxERqb09rfJhPK4PvwG1L+kccxmHBxAh2wq530FsUZuARsoUrbYB6CO3iHQbHmZW6ZbkHGNzlan1NYCLoUR72k1b1cR' +
'AGP0zTKmBknQFRxj0cYJ4BVBvoYPxdEm1/RNTOeJQRZRwnwvCg1CY8wuoYtIhvMLA+5c2YpJVTes/dAPAogBW0MEzngZA5DDLKRx' +
'9AY8uP6MjGk44y0BnFkKdXsiwqYMCpmqwtYQe47h9cIXjB6WaI9/T+VaoHV4i4EP+lFl/xbWvU1TXs5ix+dd7hB9lRpmqwxzcNe2' +
'hNXHawFMmmGDz2C/ZM9s2ID4yspvbVqZOnfSQ5H4Z7SdUnootku+9Zxw0rpbOIky40m0ydui7bytaIkU0sxuRxyQ1r7jFOr8bLLz' +
'cgjI7HXIWx7dPcF4TuT4H+4n1SBzt3pfLVuFm23KlI1WrWy62/dN98MkLds1t0ywxiM7hn0gJ9fZMrmF2ZLkZLusnFcPxlG4THSX' +
'bVs4bB3pr+1knCkXNaBZaqw7IgealoHBPTxyALyyFQwWwA9nAQNlvLwl4mv+6T9yny15dvvz8yIrb92vN+xKyionpUSanTjctt4q' +
'kWa3yrJtkAu2yrIlm6fTunPzfLwasalEtK371IFNFeIh7zxcgWiV2goKYkpD2drv8iVt2eQsWVAPSgSwJE8Yn6/NtzQepXTyJtEr' +
'Uxqbt+t2bpn4rctupiFsvvKk2wK+tHlDyKSFbbzpme40+Yb++f9BRv3jPsimL676w2EPCsGUfHCnU6tXPiXHvfMB3/P7VrOhfBpb' +
'BbmMeW4KS39gAmq1FQXVmayTOzklLvp2QUSz1Tly7uYGOEoUjP5Nh9kpH2ZBlrhjoNzm04HwBT7Q4jAh9CCL+ip6HKTj1fPjNfzv' +
'RgpXbFOYehg0mKpew82WHCQMLZkyXJFvZx6tYJQghBk8zTi5/fvINM0ahwtb0CShPGJBj3HkbfH4xzkZ3/63cJngTywFmAcJ44X1' +
'vl6ycQyxkx6bMmiSBcxU0JhsG8KlHq+ai+/MKRBSu8DCWNllQDjLtIq9HV0PEf1R04nVLkmEqGgiiVXkrAP27DwKbn838ydRkuHn' +
'VY/ZEq3Ox/AKggxPgijEes0kiebjmNagFbpiMIc84xbLw8ukbj9J/STJ25iZKZADH0tjBv/ZBWtGqXZcGO9TMI79FYHgltFLCHrp' +
'veqPRj0y4LuI18P6239Qy0N+dNV/NtTvFzRraYXOcBwUVPpldIFr0i2DMgPmqsDMgCFoBkVlkafh7NifTqtaY0aGlFarPbbBeJtZ' +
'5gCs4HTwo6v+4MpVOmcoV9Egk4CGM0gov/1V4E8gBUNEe+MWVhNN5MQiLmPXdA5ztr8xOlcyAHatRztVZsZ129kZ1Qwy5j4XUDIz' +
'5PXyh7MPCKP92hjfbKq1DWeDlJS/pfTZfcswISaqVJ8t2VJaWVFtc7UOtevlRhgMjJaT/4hcFHCZy4Od2zW9YR7L2WpbxgGYs2zH' +
'qCRfLylUvsEyviSM/IQ9w6GaVgcq/BmNjuZsky6RLAgp7yohAN2KeV6H3OWW9RFI5yICr9E0phNMlM+yEh92AluHW+1TP8+Rx40Y' +
'EN1LKOs2xH5KunljP3lMtDSylmGZtkXqxDKtg53lwoRXYFPDFbsFVzzwKISRqtsZ+2mNT4FTt8y29gjOxyC4xoEf82sumcQcaIPQ' +
'BQuAKOFE7O3k8DQwSx3zqHiwO0dviJm3/MaHM6fBamTQkQs/BJ8lqZYymJqsLIzw65glDwRYBwbReEMugaOc8ItRmyo9WhpE1aNo' +
'RXv/PruA4qp+Af1d+gWl1+cuIqVRH2zqH+SXeMqLsBgN+y+GGMsiz4eLnCDw5wuaw6VfIPQIL/4ONZoNRMwUs4kALeEynFAB4Ckx' +
'HGDW0giQBTiFW7AEYe/J1J9QXncXOHQGJMEn20a0Fx/KyENLCYvJFJA5/G8wFVdAcKolKOO0kBwiV4ZkCYN+WAX5RisqAiLNrl2T' +
'dVkAkgKSfhPIt4FMblfIC5NoDnTaTyYxS/VtNYPjcfv30SEfIs/UUUj9HFXjpZ92s16CyUlfMyFM6pc2tsPG6iM3zQCesS/5z6jJ' +
'UMjSfvp83c2efSrW/Mvnn7uqn08VmXZR78P56XrzGXgrEMtZb8F0HO1VVMg4JBh8D9W7blVZzfA3ZkuC+sdK1T9mvlmTepdUQfaE' +
'qzuObe3gk+L2jbx9s3kbIpWFIRE2KgL8eBEZwH7GjQP7egJRsWKFIbvL4IJPJDA+xJLVSraXshXKEYmPIWgEEF4pzm3T4Q8Mx95u' +
'v9qIwbOnrSlDNtqCtwDIeuOlBwfG7bsAZsDz3UOAvAaQExekb59COWw/TFIaymP1YZNE3T36eOrHbNv4pQHuwHAa24IJS76oeZ3L' +
'Phr4s+t0+yen7ckBftLZNuUf/8kkpfH2Lwqp1NJ8AO17V1kKS20uLDU3lbWPWwqPvg113GZppSdH0sPvkmD5DQakQBIhgwKisO/9' +
'cMJCDM3OYn+E5HHXUBt/wKEqJfPJ7+kq3QhjfNjcST+GNn9n3CQO0zXEu7f//Y1LALAL2BiERnkRmfpz+Ge+DDl/QlChfIhOcS6k' +
'/HXwkZuFH6R9YQh/2Ka+a8ioPibagE9vfz33Qy5W+TPyjIYz8MfNYrriCaaL5VrfIsChEUt720ilfVm6iR82Ujk/cq+0yjdLTusW' +
'aUGbRs3NJI8y8ya+vFgGQbfRtO7gUQLgBkyhOQ1yb+bt4PvaQzfZQ8LWmH/oQyELRkruDbBGayYibz6r1VGCflp5hEWlDP5DnkU3' +
'O148vwnuVjVW7XQ0Tm0fuE6z5ubuW/r9hmu3ayV5CWoL8QQF/IrddPcFHcD9iHKGFKh4dgsYavwVFdmgmntRMmSJq56lfm7hvcK9' +
'p/4SxEIJ3wJYQDrm5suY+vgiah+ateUIP3ckVQw2J7c/jhkFRUzpHQLZDm4iYtpmFF+Jr8lhEMqNyUv3R6rIx21Re2xrnH25u+Jo' +
'ePvTy5OjAemfkdsfD/syMg1TXXX9VkZJipp1dwcYQbzkd0iewSE7tZwSj4GVHxusVJILogVBZyb8SLfhR16JHq6HIpTsDx6uU9kS' +
'RJ/tlSFTCGsX+IoLEhNHtGPITRMK22MR63Tx9ndYpicX8YmB0DycFf487qrZc9qWyjt6YFzrQyJbhZ/H65ZPfM4U43mPsVO1d6Jz' +
'ENyKPY4ON6b0u8ZYa6u8EW5dF268Nmzdzdhrp73ZwHcJw5a85cFh2LgBVRBhLvo629k4ZaDe5KOxSx4oic4u2ZwIgOVHpbuT67ca' +
'6eMk7ZqCVn4STlkcUh+NSmo7QqQLyito7fbnFEuPNpJsf/4eOSN3R7cI77ulee/bpcF4JbPwNgpWLPZDVikf84zGMQ8eorf/GKFN' +
'AUk4Unc6jhmZshhAMoDzJDScoUFhTniG4sbYHbP5kaPflkSlQhcQjB5CF2zBIZ2Hjt2fL7AQYJxzE4z8cLYMaMylsVeR72UDLpHN' +
'FhgGJQue5KnR4vcRlbikZH0nSWkBGYH3CEq5Z6ScdGeCHyq3KuWUrSfBEuC8lCmAgyB5VDPeoT8rV6v3jR8E0hcm29UjkEruv+N4' +
'zIx6CsoDnoI8QLAtjCP1B1dm9IR/LDT3Q/G0sJPCk0/GLEmP4K8aUX928VbuMdWQ9vzmtexFRBRYBmlXYFRyBAe8vWcDGg9aDBHV' +
'pp5LrhegN+/fO63aDrQgJbw57jyPqV3HTWVg1MubVLjVD0wuh8p8ZnAUEL4POP6HQn5F4GU2j5DucTsbK1rWYOa61X8N21qtDJEG' +
'O6vsW34QgEFt0+K2aVmDfhZNa3lZkKPNvH+fZUco441tW6749tNm23Wc7FazbbkNEL07RtNsGrxLJXJ7Roh0Mrz9+YKcLxM1uBVF' +
'e4vTLP7ogqU0SGp3hrq1uS3rAGNYtHYKcnTh88rK/tRpZ1NhOx13H1Hxq9okm62WW7YkUF7etWv6R1W2RTbTTdX6vtnS184ubbRh' +
'NqGCWQHLqAam1iSNNHAucUGPqm66ptW6CwWptunPgZCOAnAROe4Ph4PLHvpGyyGMYFMVopH3dtDIz77BmFiw6HOXkzBqzykoO+wb' +
'FtJ8aUlgnTK/XwSLZk8lUcg5McZwKjtI3rKYi77Muca1fMhixkWrhrkwsHbV2uHWVmq5gAk1162Wm4FJPe1kG6jjaguQ8+NwIKJj' +
'NmU0ZQKMpUi1n+Ez8l5yE056k9RfMbhe1TBb39IVOwoYFOXkmPciD/wkxBLFVL2kCjUr88YGMq8SBDLEmGVy/YwpiEe6rm7cMvKj' +
'2UhXEh3p5hywEJAACM9+mELEKVS7XbpSqxFY0Rk+vYE7I40mQJmpJqJzOMGEBivcYfMILWRwrACkWwCUJ9GYkSY+mqBYCq3rjVQV' +
'ABo4ZLGQvYdw4IuY1aCyPcSSiE7Z4O91LIklpXnV9YXIMLdQjV8m16OUzphcTXQSIk47TiJNGKK216vqSQC2a2YPJxMWsu7oqH/e' +
'H32hCml+yi+IZX2tP37NvGXA9wo+rYqOa4qBNOXBUH4EyCESV+kdju7Sn7MY8DfHWNw6DuUGk9paDm1ki7mCu8LB4jXaanTkz+xb' +
'RhNYzQEUUOzcY+NttHnqzX7LaGpngXc7DXjhyNFy/ICtrt7paguoZvIpqcLl3PnpdrvNp5Vv/+bvyI+uesPL/uVAp5Iu3hlAOnol' +
'v6D1Cjk9ObvoPapk+RcuwcfRx6k1cqh1brQcb+ta5a7P8Prr9QKtqeC3+iNyPiDDq9FLfEo0k+3TCnnVPyO925/mulrNKghA0fne' +
'yRW+/bx3etk7I5W6dtyRc5BKfWPy6hVy3tv4oNRU5JbceO2JnVPLEKneU0UHbMuy6i6hKz+hIj82IVMwmswJU3KeRB/l/md1crMN' +
'UCBXT6u4NuWDELOo1mz0qFJzH7SWha/k1vN5bwSzhkc2t47nHN6oUkfESEDI+tNfk9P++fHtj4cng0f/Ssukd0dfos2z86CR5/rF' +
'u4Tta4UrdI01uY7ePqNhyOLqxsE2JtcQSz9YsLCmahhMoDAKEHh4yCWNFlYnQKkf6hUYxG5/KjCC0CnpaQT/2z/9uapVoVcrcCxe' +
'iT2mpPkpvgnMCIM1RDUEHprgMUDS1AunQPmAuwDTyjb5Uw4lababext3DdNqGqbdrrlgP/xosDXZn9p9WJD7mGVar6g3BB4bj9ql' +
'tFMxVLqvLhCpZEuQpYTMVM18KSFd+TOaRrG58scxBTl241L1izbE3AOcyWvx5nLh0ZS9XHrVmhZZguUyIZrQ81c+N6F7kZ8QEMN2' +
'8SYPqsEwkkzwXNFFFPvfYPgIX20uf0TamqK0yteUa5QZtcgFa/KKnRqW6IZGVyZCvsuB5icBoOYngf/Ygf8DUr5mAoFGu8mCvg25' +
'RUB80uBmz3o1CfynTtvddaAqHreCChNnx7CbNV6sGSQRQ9UowJ+ZMRKeMN+su9iU7YLQwStotS2e1CieEFXId+H6btvK2ZU2XAe4' +
'fQZkdHpy1iejPjk+eXVyfHKFvgNRpFOmOojVzMobCIx0qnwjNOJBP7FLEurjiUST0yMoGKQWVij4AVYMoQs6wxQ9hBbzRKueH+OO' +
'wOWM5TpjgZGYJQs/jmraIkvA5Rxu+91rWiL87PPkWadzh/DDrZcNjPUzRM3uuwUlu8NB4DLRR0vkz7TOVnb07rO9ZU4W2xZeFrFB' +
'rpdxyiNTqzr6s0yssaHAeN7Y/xGuoO/oCLKtZtET9J38QHkvUNPRc9nu9wLp8BRiG7NkyoS1mIUsnvmUVD+/qIH9FDU6MomRSfBq' +
'0kJ0yRBORIy6tHN5jEsr6PpZ0QBKf0CKI2pFn18AzjrQPigHBQbnaDmhIkBb9kOVG/PDZeipTW/ysjvYJJb3oalPpQFMFjUTvaPp' +
'EiI62tanJMdIm9aniouCvAWlLCARU1YREmPJ6vtEy5ysBsDTXCGrmSru8vMLCU/Pv5jJd1HJZ8M880auzT9bwro7knXDj5ziCdMQ' +
'y0pNmf0PevH54nlMJ92y4j9l8uknXIjjHNw223taOsbG8zWM7zWbNeISU8W04Tb5HHCwORcRTWpHb714HsWnIANWOXb4TtZT3gNX' +
'g5v/REqWBeRxrhLyBsz14hMpOZYnkAANWmBk3XrBG+BQpzXZ7Sgen3eL72K2UqF+Am8m9+IrGnTFsPegHQTcFOwRmKP/GK8Cb/yk' +
'LG+v6NTLmKC4pNL59i1jP5fOZ1vGrqPS+dYLnszH+5Rl8/nT6nIBZCxdhpTj6uXtR5ZpN3ayR/7g3XQsY7dxbzfRVA4YtqR6GfHy' +
'ceTMh99Z2TGSLr2oZpKz/slg97I/PBsAk/R3pzSeu5+IuoHYiqoTAQdIQ/LEoyPIGGbAqGJhwHR5E/bet3/xyxBaWNFAlmsj1ZB0' +
'pdFE1vEyIBIaCFRELgeXvVN5g7ejUUto0FVGoSjGr3FKCEOlGNkb86hhpHjh7S9EyC88U23KL3/7k78gzu0vFEFxLLzUNFq3v8ii' +
'sB3r9hc1k7wCCrmIZRiyomUwH/5sGd/+CmgTPpJwspeI6meQSSPsTYqIiclB6lf1Q+49YpJ6RrL6WjRfBCyl3L7JUZmmWHVxJYs7' +
'ptHiavEMbTIr5pKMtPB8eAbMRSD488BmNd+mNhJewC3s2jXlEcFZ5Z3RV06ZwsyMPELu69E1DSeMdIkyeLq5AH6z7dRNq6MfDXGe' +
'8ucna0sDEp2sHNJVIHZPcwVROrW6o7XqVgvlUp7YTwtX3A2QnebTBpRrqxc6lzfWQi/2NKniToIukZ9XDuI1D5HkTVYOlMmwTcxY' +
'mMN5LAeM3pKO3MnoQgvhpjW60LCM3VZJNvJk5WRkQYgmWFgUEPNdwcVxQTly/iF3kkEGA4fK55gKE768xUwEsJ/nBWS9LlZhmps1' +
'8fgdNdCslnxI91Hc8QKEjnFI1xyevC6GKv8lkmv8UyCbii2Wm24pGAuC3ABYXKDRSiNuYVK4BXMPSeEbE66Wu1VYWz0n/B4U6crR' +
'4OzZgKwrde7TreRy0RxbX80j5k8RE89jpBcA0auKHJaaK+BJ0EfisRXEN3AzhVxIyKUR7/Pp0SPdPtKmYJvNHa09yYhWdL7wIZIp' +
'0r8KV1V0Bfw4ipZhKk3iWEVJXHvStS1NExZXu5YeH4BY9Ph1eEDe+U7Y83etDQ+EywPTa4YQDZJ1a9qsJWLmOhQh6YCfA8T/JsDK' +
'PcGMfE3zEYyl8YoI/1mIbczlhsr84m2BjXEU+mHZeXZycWsXt79JKSSZQbAjatsuWchrq4jOOWdsZHk+yI1l6JoeG7Qdc/v3wduG' +
'8BEMeiMf7kY8It8J8ijfqgA/atwT/fjRYWxZIFukR7E5TcNpqii2SMCHlr4cYeNRMXzNyaLXHK18yAGbjLcHr21DUBEOeIujfLS2' +
'ART9wYI2izA0HxG8eW/QJpTblmleRd7j6AfgPFpRCNkUL4Cizw+pFtnLkyGAQ9I743qFbafR0vJlt1mAgEO1hbXI2RrD21YFDs4H' +
'r3pQreVsMDzeyFLNKNgmHuS/RVwvDrk8sNf5Q26STtkmcXK7xLknxvfDJyUbBlIc/El0b/g4ZMsIcLAj6vEKr5Rz6w7fNomB9hgJ' +
'IQaqV5hF22XecJklqSpmIMdgJqQPabFenEEU7z3pZviSGzfzLBYuX0JVFVF47iNDh7U9EIWjScxYqNbPdiyMgKo+yj7Co4yvF0+y' +
'S+b1olbT+xEdlsUJZw8UbILJuqs1tjZIcqNfuDm8M7Y4We/aBxaa1pOb3YYjsZmT9W52GVGfxGVxxUEiq+1KTm8bGb1tFMs1Ab21' +
'TUentIJGJGsjyVEIu1OSUV98qtEU9mRwpjfveFwULWlLk3JDg3LKSAo+v7vP873/5t+R/uhy2D/tkaPeMYDWbgMk3GKZ1vvzURSm' +
'uK3yNAE7mbNldzYJiyQtja2khTdTJCx3kRbbtDdsxwmSlwYnLwlSl0aOC37YYEikkCgPFmWZM65h5cnsYbB4HIL3QuQJYH6wUuWF' +
'QbMmzDpxtEaTAsTzGtyQQr9ZBnDpUiBLQRsXCrYPY7lDSvoIT4SKRizDXfSoPFjcPHgNiJuaIg8PHEVBd3tW61OFWeXelfz5VHlL' +
'3K2JiVrC0p0JeE9VlL6rMshKQ1hE7w3bau2MdpQ8c09+mXxLA9VqlohDpYfDVv6fB0KPf5dUmnaZA+X38584Vj0fuF4ilJWBYpV7' +
'UhDNUYv2A3saBFknKuahNzKkKwB2e8KWv1da152JrvlUV2DbMsUVO4dhB0vug8GolNkSYBxy2Bo4wfRtmEUEgB3JuQvPT4NRfbha' +
'K79xv1qah63ajuak53w+IKmVZzRluaxqkiB7BIlVopVpCnMoEB+lGP4+emFT6IUf/lWAcB+sFG7DvdVxigWd0oFv71oOkXBbbjbT' +
'VihLvpULtACFJabJDEtrASwdZLxglosfw/bGGIfxEgFkQjbTd/c4oJM3L6OAlUMq7oyM1HXMJghA+G/qT964lpEw5rkCmrENKJ05' +
'qU5rVPjYGjX9S8m1P02r29WfpioOw6thXw2hguZ5/4Wo2TjeP5hoFdtK9TKVXeyUQYOXpY3kYWM/LmcEomk+X1Qt/trkmgG+E/eA' +
'riBxPh5zFqzli4hXQlVKEy4wrxuC2dnSa1pz47OoibW3Q/JeIhe8rxIIJ6Xz8e1vRJVfqDnOG8VKhp9rP7nPlvu2Z+hvCFmSqspx' +
'3Nu6oFDobR4lqUqJwvyemK3Qj9lFN6T0COKPLJJ5QmOvr4eewmxf+wGrrhdPuuvFOVtLmX+92BUXDnkrkBYjm8vicSHpvsT9BRMx' +
'oTFiJbFkEgXXKPSopQPkFhrJkz26uugPe0MSCXeUWCTwv9BgQsPbfxRQMoAz7QekCqkyOFpSl23wrxHqgzAWUoSgBqcTZALHOHPc' +
'/R+mPubWxaLobrQUETGq+DpUWg/8+Rg9/PgSPIdRz1mYgVoVER89z2DxMOiAwXpNWIi4yETEHoBzfF7T/GqY8oY9h4J7lND09jey' +
'EYTLi4H/QeX32GMmOYdkMthJCxbrswkThRvGJAP5tGwGZ3qFcyidY1R88vY3Ym1gGNXJdRQl7IjGXs0lU7BoxkSt0Fcgv4LrkKrl' +
'pGMsPYPjiKPlmKp2oXyg6KmpgXTj5nmilq6+YKHnhzP8kdTekdxvTMLKdituOCHaABiXDGxna38mkKUWqOQv4xUFsX3FePHFgFRb' +
'lkHsRssgTrNlkMZ+CyAJ3U8y6K9oDnHwPHZDRogsmAfLDTEUkBQVMLHyAkopY7OyHUgtBn+hOOuIZD6H9xdxtIhi3hncJWKTi4nh' +
'Z6y7EYig1R0Xpw6Y0La4a2BB0qHqkmQ59tGbIXYr7AHv9ldieZRfds7WDI8KjBrABWkWxx+yuZAx0MElo2eqXy/VDYgN40jvALcB' +
'pQcLaDSi35r2ErK3GJbaxYiJkhGLPGX+1BMeKKvMK/imvHmYMV9Kznong6FIXrj9HZ5VqF8NkUCw4bOlxdNvqLOFsYmiEKaApEdX' +
'eITc4s0i8sP0UFKB7KxkJe2jUOVqLmgcLTMenjXAR6yE1MINQ48GJoD6wSYp87RpUrfoir2gc5bx6I9KYyhJYnAEa+Rh3FE4Q0AF' +
'HqhwzWRIAObJc881QInh1gmEPovQa7opVhxi7P7VQgwAvsGzlnCfhYnP0/ORlwFq1/deDY5u/5Jc9EajwRW5GIpQ6c8ffY/UyTjC' +
'oAaEKQtTLRFY0+whVB3VdrqII6AM+AEXhwGxUhFxWhapzjlURAIXoJyZAX/st0TQeFUB2eMDEFvAn7BblgVopxp2JzYJDxDVvGwF' +
'R4joPBgxyT8FLcFZkowQ+8sRUSlsuhiRfUIZcya4GUcSpREJ/DHDIq0JD8xNfRYnWKQ1MQDBP2R43mVoPp9e5dWSssFjGMf3v8/Z' +
'+JOu+CVpyiNFUz7RVpJHjHffpRAu7nKEYhE937KsRxUjWY7dSu/FYNgjI6zpPiBntz89PzkbkJYFZRdHl8PBCCsJQ5rCo8qHw2K3' +
'zv748uXJ0Zef9YbnX572oemskxv37urdt7/8uyy0f+NNdAJjd1XsflU8dHV+Ojj6IX9sl5MjCNmHpk5GUO56pGr+jmB4AOMxKhnJ' +
'af8FVE4c/nH5YMpuP3g8ZS+XDSl77qNGpbIf7h6X3mbpyPQHJOTylq30H/5D2ej0BrLxOaVdJacnz/pDyBfBBIgG6ZGmzCWBHYdk' +
'BO50tm/FQghQldNEFZ3JkQ8Fm3wKJzBaon6NJHJO6AxyYTjnK07b0WB0tm1jb9x78EbYeLNsF4iHPmoLwDuD09ufvdiyuy+HvXNg' +
'LmClLh/UlicePLQt75cNMPfoRw1Tf7NfNs6SudtcuNw+v3Ob/9Vfbaxd+R5vbFsLbZufAzJsb4jIsPes0Jb+b33mzlX6j//3llW6' +
'fyj5+b5rLDonnwOeO6kKEbZlWXvAkEF2h8N4HQEILGqZoYhYBsEcZLxPskzWNI4m0ZJ8tQwRBTRgmOIAqWuiziMtlUsU49SnAs3y' +
'KU1R9ga7nx/OeL5KXuYRNE/Ltso1Y+KEGvlryXJsgIojs5BySyCdhZvawKNMQ+I/VRLX1s7mINgg82c59pe6qoDGRKWQVoU+DbOS' +
'LBcsRlB2oWJmShTPFBTLkgXKS7FmvJzhCtFMcePfgDA68WFeAEpL+ArZOgVtlFs1tqiNdfve9CuwNMk0bH4Aci3v2lrGYOXb//rv' +
'yfmrQl7gxfD2Z5+DPMMPgMv3LPn2b/+hkks8LXuXP3rcV8cB5CN8KtcL2cOSsoPCiLaZbpJV2juQ6cAfcvuWT5Fumdey/EQm2BFe' +
'ecmoJ/ieDHrNq/ku6lUsnPoBhvlXae7ACPUQ0r7IdbRcsdjgtg0q4BYBOhtF2ppc4qzMXGGX6t6Ywski0YKF4ofoLojQ0VJ2wCUX' +
'vatRD3YiP9dCdYO9fKjsEys2h45RyHxC66zQMDIzOfQNvoUzqL7FR6RmhomPSShJMN6Imyyvo8ix5odTekaLY4TaDzKWTf+PjHqn' +
'lwNSJ0eD4WUfgPfJqP/iqg9g/f3jQckLO3uZmROsypcx9YPq2rhRts6AJmk3hctf4P+FBrlrvxZ85hE8AXEF3Fa/Nm4MuGKu+T83' +
'tSe2Y9cIf1larsFufSMhvvbRZm3a+x9waGCWjZAQRFAnQfdehOCEmnF04AWLJ1EcQ25OFbDbIlC6EEoq5WlmamCTZTrib1UXa2Nx' +
'Y4RrI7wp1MZAmIfuZJl+5nvpdRUqRwMGSGYS3eoqZNlR4hBCHAljskyPvCdWHs0NPQqzY19zZGpdAnz2t3VmZoBsopmu2TjE3uiY' +
'B/miH5pzw0CfnDY+zZIuQ3evAUox84iaB5CHSG/G7JkPLGYGu/uD7sSAYyOARTWwqghhvkEJRUaA7AE3uXDrXPupWFK+3xDKKCEC' +
'1RFgjCnMWJSImFoOuIoZgwp9zwO4r6+XwqKn9i0s2NngVX/U/eITQt6FdM7cyknvBCnsqPejq37FgLwM1zbIGz/0XKgFU8HIPfHw' +
'D/sjnvh9fNJ7MTjvncoXoHCAeMfz6Sz30os/7v2Q53oP+6/6w9FAveQ09Zec3FuXo6sf8p71R5eDo95xT73W6MjX0ut4maT593qX' +
'o6uznnj3xckw+1yrJd8DZpB76wdXP+AvHA2v/oQc9U/7o0s1G2ZHvTiJoySpfPjk9SHO5sXV+dFLmM/KD3rPyPHJsH8JdYSgkd4x' +
'/PWid370Ev64urjoD4+uLuHayXBARrc/BQkWbl1cnb8cAB79D65uf/ong8rrw+wgzqMVg8x0LCOKe1xsE+Vlk4m/b8Ll5E3Akgp5' +
'Krv1Bbz0GhKoYNH5LxPGm8P2SmN/NmMx7jMo+iHr3mCRzEtecQGDv6HCa3fXPhTVPC1uSM5uVdWfdbv2KX5Tg3bBl9Acje0i6JyE' +
'5lp1eQ9VA0gp8dfZMujOV+Z8GYDrKMvkaBnYDnikRda5YOjJWz+cdW0pBscTDWeVYqqelyWi8KiVQ+4emTBRLkGYdZf/D3Hv3hs5' +
'lt0J/t+f4mY1qiNCwaBIBhkRCmVkQqlUZmmsR46krOp2oWAwSIbESgYZJhlSKCtzMbNjrDGLNnbbswbGXhs91cbaKAMNLNCzWMAL' +
'+B99E38Cf4Tdc+6bZEihrLa3gEoFX5eX93Huuefx+4U+czYVAAEf1UPzlWh8A7yWfnrJJfSISeiRcTOWIhK+QXzklmntdJToDRxh' +
'82sT/hrQWWNxa0Pg6z2ggVItbQQKLPO7fyhIHhdgf4M47iRKgF1HlSds2X3Eh/fMvqshUOJf7ePNHaf6uShh7vtYEZIWjWbubNbi' +
'vthH1Kz7b1kzpjqybkTfN4oMDHWvztmi9MGJfr9+WkUflrW2zZ21wT96HVDedR7dcDjd3hyqkdnwR2s6gBh7dNvRtrqHxg3CQITs' +
'E2UAGjTM+mf28xbBpBQ4osDQ/J5ngIJTj7cCGD/9JnswtmloLXLgeBAqJKYmhJ3sWNqZEaPHKSHF6DJBghzqo1cpcmzDtAHdXH20' +
'71m8T2R0RHm1TEPK2crnMTvVEdlBtKr9DpfRRwD+Dz7BdkfTES5Oz86Q6+4Clpb23hmAI5O9s+O9c9wznZ0dHB+cn5926P0wDvbB' +
'CZkHwJLrB5QuiBNbcvc/aJLAXhkFGTkBkzTVManCCA6hnzAH12IJ1MJzEsRzhneFyucYhUvILAZ+Gef+NrAPz4F8C54tsvcxuudV' +
'hbU9jyn2YZrpiRmUvhdlGQh1dhsVB7JOwLoSQfJ5gkAcMIZAAV7GyrV2Hi2yIkZfImJ4YRElKmUR3brDl+Yd6jRA3LftgnrAKSS2' +
'z2+nX4gZjDRyIb/7fgEK9t0P0Cx0S7e8pCjJlOsI8MLCzCR7BWN8KwjGUk5pPWRANc21EYojwJFl80WUgssNMED425kiSAsj1PdI' +
'sccwmd423BXnouEr4S60TZFN4RPYc21KQ6P6Y+H1rIrgdilItCphOZllAc39QeNum3putL7q4KvZELGMgbOiUReUIU/lFMq5hZgN' +
'BQhYi4vAz01tQzLNbg5gVC6isC0TY5484dNJQ/rn4nWa3bRASUE9YE4dRmz8Zduw97r7DSrIbWUiSLrozhghEKDnvr37oYwTQjvo' +
'OnpPfUS46+XIHyJpeImuqOOD8+M99rlgFYOoO9jbwshlmD6080SNcPCyZjD4gM6JNlRLHGJ3P+CQwkG3h9GHrDr47wIDE/Bvm7J4' +
'GiTBuAVGiE1Nf0h3h4RPekPnfnoZhQ+2dbuxsRsXuXdpfA0sotATan+ewZuUFwwhLYptobg+FrIhM6bzDaMDsvQSwAQ5jEoQ5YGf' +
'R/PqcDlMyyi/Bqwf8QbhOwaFwPRGPfkVfp5nN8WHD4p4zrMbTPD78MHpbJlWn2/vvsS9tOk5BTFNk+wBUyYx+0MK4ocTb5cJVdPd' +
'UQYUMV2KPM1oD5HkMMzIgeA8i4ry7nvcHYYZSgyGwfGctPnsjhh1JIwCyjTph76+eRccai+AJS0K2XabNcIjeB3Jz36GKkONGnAj' +
'bsE6aSBbs1TbRLWjDVw/VFFC/eZwBnuezx7ZaEhvj23JGu4a0TW4xQxDKyA4VpM9YL4O47u/R2HpM3EpSAtJlFK4NjThKdAn11FO' +
'6UDA9h1Qu1ebRktAQYBpmcPSY7DxmsIyRDE8QJJzqj5m6IVS4lyjxOtUhzHNCSnawuKSOxM5ebbkz12li9eEp0bKbI4qYanCtlLV' +
'xTpPc0fkFDaFo6ro2P6kNvj8znM72hlbBllM61en7KoIdaTVa+vBrfVKdRd+p9fWY12b7poqJMc4+PbQG6IJ5o4U/X56dfd/Ubmy' +
'SPxijqZPkLEhBFNfxLBi0Di0mMaBFxSVAtf/KKBxiidRlo75shFBlEGUgAaCGpWm69QTT0XXF1dZVu6hVJJ9DxP0ZlIV0TQuhInJ' +
'HBk2fb4siPWOtPEbt8XqJmMe4+IrjBSdYPHcRsnPomzgGiprFPVUSPeRdP3FM1dRDuHPrWIRh9Fti5vziLUrYBogb5q/4Hm7UejW' +
'RLPT0RJfxH/jtl47fFSpGjzJ3xynOFvol5Ln2gTjMDXrJ88nzB0R3O2NfkRwd73g3kNDf/ej+OiSfuHka25/xq+XRgIM66LLCyqZ' +
'oEyyIdoojjHsE/wAqKCKAEnUJqN5VTtkCHZ1DRHCIFEpxZwh1WU1y4JloST3ceCdGSDvzOKnrBe5cWkGKDz4XfT817P4GwFszApT' +
'Lu2SaR7573Zlqu0TvKdTudX65sOHeh1KqEMZP8UxDEOgUplSQAIR3vB0q11W602ek++iMX9bGX9jUGOj+5GM4QrWBs+ZA0chaaf9' +
'xjuVl8lj+rFeHXPuLxrl/nfROKJljryPu0p6C69rzVZfGrESeRhNSjOSyLYhsvL2xPAj4e2kzfPFOz2pHUDSG7/t2+V88YcKPK6W' +
'4bPaClfd8HYrvIW0HoMUiwkdr89t27PGOyPEPt97xaP3qHS4z5pRfzf3El6vxuFqO9wqFoChEd7Sn2jsYK80+2DaNmjjjCMDQvdu' +
'x/EWq5Jpud4YrAC8xGIBuQPFAggajpfJuATDJb+IppEmqacrys/hxyxqgRUlz25ajWKvKvSet+hftHgowu95i/5tjVs30bQlK1r6' +
'+VgV8aI2Vap7AyMbhfbJ0oDHCo02i16VsYtxlAfRUTQrN3vDcxe0g6u4PIqLcvy1yFGl9jX9O3/2M7EwKdly+jfr9yiWILE6TeTq' +
'VL0ZM0/HFZub6N04bUgMEfZYPocEXnUTd7IL3MmMdhk4CTzgJbB2jFYBplsD4fFxRrIZqxfKtBhOxBT4aNeAbf3dD0vcPXNttS0Q' +
'O8KMXFxlOSLpEMqQ7pOLaL6ArIgw0lVOnvujcoxQSyf3CzyJqLeuSrwEU3llTSSqmDsy3FHHIAtYe8CDabHUG0x0+viNiqn27cTe' +
'/fbpYPdbATaKAn/y7faAxXKUcpKvrC6sub2V1dmaceAJYHjoqC/o0oQqKoq2ZlLUqUVVEC4oKUQl6XpRFtwC6irgFC4zAAeUdeA+' +
'hiU9D7P2gO0qPGhVttNK8k/tYa/OuQYZnO/9BRWRus9T6VTabqYLcH9Gz/S4hiy4ECNyBmNsm46ebXoURuQPo2Ux5hgwYCBDHrCc' +
'MJsIDEh1RNVtl98J8B0YxIyLZrkwSzEmOT9NzVqqap7CXKqPQb4ybqzI7d6zufk9qmM/0XLv7C77/C6i9MlP79ZtxFKj5Z/83Blb' +
'Eq/wKi730lvpd1+7lit+9801V6dv6Xm57HWqYx03f2yab7QEfxTx9BJV0d6Nnw52VbhhLgViLgWqkkBgZLVVNURKBXsIeXTVmnRR' +
'RRGfWrm7mvj+sMBoQmqQQsNWEBbs/hoIG32WOlbXtrf4ANloQPStsSU1ha42pLbag0oatON1eC6nZfQEFEM13mEPAiwUaYLygRoh' +
'WWjQmBr/wxjyf1RckHbGSbgy+oTAsuYbAbiqrz2lvziK/EW7XBnlLZcSGNrzRA2/+/CBPGEGqg8fZBIyeKoVUYAhfv5iP7x4Zin3' +
'wTkk2p0uZ7Moj0J44+S71biEfi1vP+6yKxcYQcLKE/kReZBR4FzFELut2GhpoA0E6WG7MFzXCIz+2dLgILZ/mzW4SzAYDO0Sf7yE' +
'NARhnzZEkhs4cSUedNUOAJm7pZ+Xsg0N2L909K9A9AOgTqGEjPBTIWS0PY+p14bDDQtJlDNDOe9LRvjOxoDBLFw0ry24+80cQkOp' +
'tQ7runkckB76QzcHuqSiY0NiSD/FD4D+xA8Jd+nHsSw3MZifwFlOc4N3HqazOI3L2wdQDSI1ji5qZJtsqmbDCiCLeaDSKuoAJBxD' +
'zZWehWNYZ+DPLf6hJPIQHNfc/2q0B4z/l3Ee4ZGftMOVEX7SXIPjeyaY0kayUkJch6stuI9bMc2BY/Dnb2H3V7tY/5Dqp5YSaYft' +
'TMvKxrSUMp+vnOu2nmzUhE9Hne+gKPbczA+iXSjK2iXhxJYTCqfiRKk1L+AZXul8R0pRCHz9driFF3ZJeTtRPlw5ryAcUa1VNu/F' +
'akLhnMsVgHl89RVg7e9W7rnl99waQ9f46oue69Tuoe+grxJNEhelVYNNrpMl0ooY2isbhn2n+tKXy3yiHLJa4lu3284AcItQ/nSA' +
'VAJ04moB57DHntAH9HKVG8PVBFp5VxzfTqB1lTugLyfh6qn1vGdTarp6ABE7E6fXyySVbaKdNhjWGZsLOAj2sywJs5u0zaEn95Ms' +
'jcgBx+wHQXoSp9/6Y0rmkHLfMNidWT40mKfLLPVpjmAYLSBfTQG6USJ/UiiKhqUz6KwA3rcfPhXIopULE9t0GDAsnLg/GgRaaqy0' +
'mnHjJ+/4CfhtlGPT8z5qoDMN0B6IfCCCrYFdz1pDDvpx3QLHTZawDm9THxuujbjxmGMwArTlMsnGsDpDsDV63zFqHhp5WfgQU00X' +
'Wq4uVXz6PP6+DdbhiUV7Z1lkIuZ6mt0cZ9cwSrgOrBrm1HA6xVEW3hrhqiNXruXCDJeLJANZuWlMTq24ByJz+mpkDrVdmZbXqIJq' +
'/obddahyGLI691MlxOw6LljoegDozJDzHq+iAlxl8yi5wkzLgmT4C5wfzkO4mwxGtbx47D7ukQb5QdUg/2+x/1N2gBzWT/nW+9SP' +
'Jig4saIos3NrhBhwYtoB+Ka+9ZIYcADhKcpALCQHoDvFghQ1UlDXd0EPYHdSDs7mjc866hFOvrmWG54x2aIuL4iMH0tjzG1tYtzV' +
'0abWjyUVd2ptZLlKoa3tUbevQkPfh25fhYq3kn2jOjqYXZEZD10LIPkhKM01WoV/U2ZZecUMiGz+wtYNeF3pjG4OIhMKlUKqAlai' +
'WZ7Nf47//oKrh9q616D0KSeCZVnG6eUDGzSgCkmjC0VdBInyCvoa+XlO9sYkRgwKmtwk3PI+JobHYSZYOqS1M5pFKf4cg5//OsbV' +
'VnPOEhEx0OjdbV5kryAnvOfngFegrbVFlBaNay27MBlonFhMmTCHmxFeAVDq+cHPL07J+cHJxeHL0yfk5cH5l4enbxm8IYNK3Nls' +
'9RX3jyS04gYZUrOZE7lhy4C4zA5P9oVBCFGR9hAmqj3QQiNtXqjo74/rWzWMerMoZ4EovPm+9fP/b21palh+ZWJbjU27s1nT/suv' +
'//fvycH5/tuXrHFPDo72nijoVrJV72kaca9TJZNc2wn8EceldJGeCnCJ7ToYWIaN1xxHeAZse1MyI23T+kmrI+KHbgLGt5l4FIzo' +
'uggMtzznISp1QZSuy8rNHr1HLLtGy1/mfk0s16RyMyTggyN76pegKGmSYp690yQFENtHAI3JkuxOshjwd6fZfEpDvZaAwAExqtkc' +
'khMCABNB6JiooLFGCzXds/KeyU7T7LA3nRx/96fk/O3x4VtMLz4/PX5xBvnFRuun4U40mjmbyxxvOpgOKT60A7iTwxqb2NpHbdce' +
'2AEw+xkYfz0yvIdn5M5s6gZA+m3LGal64hwHA7l3LOvfcD7t1OZTZM7y7H2UqooKPQN6isKZ7Y0x1wyS/KJLSNmA0cKGhsr0W1Wl' +
'eDuMDHsoaMzripQ+qtE8WJ/m9XZW9QM51fl9bFsv7fMiNBCf62xPwy0mY1QDhijgVi/gtitDCegrZQGadWPjwQgLoEXByhvnczi/' +
'nDTzToXzyy3Rr+ZoZCwXps+UiI56xYErZVz6aZypF4YeXIDY5zSGaEK6M9iqyA94sPXcHI3tzta6Xdhzc+A1XM966FY3h3CR4+rF' +
'5d3fjknPsT6niXEQmhmDRrQfJVEBYqcHzKTIu0uO/cQg/KNIgHcglHzP8T6nY06odb1JOL/cra7BI0+cAsUSrek/ocx9r2C3OzE9' +
'T8GXhQGOKQ9gWsMfFxT1e013Mp1k0EfZgDsFjzMP3kNpAuOl1Wt1QcGl9BcwFhhvKGjLUD9hvduIG5TxTgLxxDIpMnKQ3P1Q5jFN' +
'O9uPp1l+uYzGkDMP+dV+CjFVjAAFIcDQnt6scga38HSrgUeDS/rFMmnWPdmFiWN6Gyl3/gDYLyXK/z2pOTiP/vmvvidv3h6dn5KD' +
'o7v/fHF2uH/6hDOQBI4Ct635ov+NVJcacv99e2fNOTioEFU0bJC5r3AE39i4W3brhazZL9N0tCP+W9kxY4esY7v4V9HE+qNP1sQ2' +
'eVTXxPoVf2TfW7NJ3lAb+6htUOlWU6hYZ1HqF0FMXXOhT17d/UMar8bExlSOBfK2MWRQaglEmIU4fe8XCuyiPjVnURqvGGwJn3JX' +
'GZx8WwioPmU6ymua37yCoNyEuOxV4ZaZhIWZrYhTEUGtAKZQlLGzg5O98/2Dt+QlwMQcnvwhVeNe3f3PJ4c/Z1cPX9K07uODi72X' +
'B+TlHvkSTr08IF+eHl3steq81g9IlBFyzGLowGYPMBoBz6oRjdz3AuBlBoDoEUCZjzZ6kDERMAz0oaeRlUi8cwjSamCM/jGc0Y+S' +
'flX5J7gq+DS3B1adnOTTpcL6Hdrg4cm9fo+20cPrd2m2qfPfbiwc6kwpNc5uXefjD8gZae0ipN/pdZRzi/g6EBGPHJy/Odg/3Ds8' +
'JwfHBIjm7/4UMibbb48J8lHAP2ev9zr1h+GtZwevz3C2XZy+PD0fg6siAGbM3FBpwo8Oj9/skT1yARwXFKlJgfzA3EGBWR798RLT' +
'+UC5gKyiv80EmEvKgFjnGUpEgVcP+wpMZADQegp1T9rUmG9QhHSDXEZJxsuMkyu6OZ1HZZTlCOgGCaMIxU1TQwGNu1gieGgHMHUB' +
'UY4l12OgwyKXnzcmACDLExUXUeFjYCMUxCoTSR4JxJJrI9Yq7JNtzM2hKMLqaKIsvjAxaPccMeSLOBy3AHijZUA1EQACyYgk7oOQ' +
'pXlJr+G5OMjSMZjkWgaRizWVKCS/BHg9zzMcu28MXXgg9PN349ZP7aFtWQ6gScCLf9r3Hd/yWgYpQNSMhxSHAi5hK8ODDMri4PjN' +
'wTmVyAfkbA8wBQ1WJ3Yk6vRX3yt14gYmWifb8QzH3TEcD17K6mQ5tgs7a1Yna+B6XiDqNJB1gi5X2gkA/8jroz1ozWo7vT44OlXb' +
'6W/+RKnTyA7dmS/rtGM4YOP3LKVOru3YM1knv+/hZVonT9YJaECUOu1/8fZLnD6vTl+f8kqxOolTrE7/9U+0vhtabl/tO9t2jMFQ' +
'7bvAGip95/q22ndKOwHY9aKIWgar0+nR3ptzhPX4cu8PD2kdWJ3YtZZB6/Qvv/7lr5RKcXB31lAjyxgOWd+Jhgotxx6JSjm+5eMQ' +
'pJUaCXgSNrUO0zBaTSwDkYnO6bnzq+wmnfQwwh5PvFpNvv6GT+YCf/MroGCcXU4ndHS7yKbWom9gX/1qxSIVwNedJf6iwO3Pl/77' +
'GACdEHbiO8A5KkHhRYT9j1wyIFyRnweYHkWzIykGRagKBx4kxSQbfwIjrJJ4vojeA/Z2Evn5G4oO1aECEXP+fIRFo25gJmAgPxuE' +
'Gc169qn0QMkGueqI1lZGc0ZKHrFs6DmmzEK+swC8Q7d8iPIangYZNke/M3vPFHCz4EtQhum5tuzjvogh3BpufDm/lBhECKUg41nm' +
'lxN2Cw9pUhM2wbMvv30ymYiHK6YM2PlGSJLJd2T6kypKXj10uMU7RMdKqiD/syHG4P9/RAwfjVWbZXk0Ye8FFfwS1WfthCQgsS3L' +
'0C51GedAH7lui+Uij+ZZh54bsVMUhqnZDlNcZZfLtPUccC7GdkfSTOYRBDT+vU8O54sohwWabRbWmGNs0xXPU9OvP43CLKdxdWhz' +
'WVcCJ3N7bpsDMOnscvKXNMovY5/s3/0ObsCC9q59CMZ+7Sd33weA0iyMC7Qln9oUrlhrJKA2tZTA+2Ix4Svm16oQ+eZB4zF4n4uF' +
'CZKt2yKtbrFAxKFuC9BDTy7ASlAsWFoFuya46hGTw7EesvCK59HAa7CKSpMmelBG4Jjy0DE10h1TtoKQvoki3/eE9seS5cIIAAou' +
'fT2PYgyCjDLJBD6gYuTxHBOUU0UhowgPTNjpsotpYQD1iBQJqIZRCQZ7EUivSzG7+dJH6wK+JJrr/gAumEDSYf4dpfQGLY+n2zHV' +
'ShVECXcJn5d5/C5iEzedpB8+9Pk8ZKB7jwvHqIklpuIo2Yk5Rj5+eqFPRKHN2yTAXpFhoOwreAoe7N+hAsK1LmUPv1MPChH10Whs' +
'eqbH3oGFPe4RzIi9yooonYh3shCRVNBG43VWy6dphz/AzgdZGvhlm76cP9vTHqI7rtqKruqG1RvkoqGeNcw+c0Ykfo5xyXQDISYF' +
'ihv27rUb3FqykOcZntcxyK01Cfz5L4DQmqxsuMEgt/CXms6kk0LLKrq1eEKBnlA0VBKKZErRcLchsB+Sila2nlOEZLawgZ2BHQbf' +
'023f2r1bSyQUiX2jWpQNt9oiIG5takBfsf/1pf1PSSSSwo2Xtr1Fcn8eQ9wgAw2lZHsGah2Mhk8JpZrH4WRRFl/3vzHINIzzSYWA' +
'yRPxjw120nkcckvmd6vxPA7NVRcK2cIG6rvGAMl+4cItbbT+yBhanY/3POWNjJ1B5akREFCPOpKfksUTKe3jyPaZ7swGrH3sj41U' +
'd4qP3aGUk+AdUJYKowXZS+9aa54WYRKWEoXkrH++xtAksrNGTSuUpvixA8UYWkvNMpiEU9INpV1dGq36aMniCYJsWw6L1P7Vkm6U' +
'X0EsKaUBjhnGUnDFMFslfgilCT7G59tzCh5CP3Burow5ayG6dZqb+ZZtDqvf2HA/3SbT++3q/bQD1NtpGJjrGu6AOn611o/m0yhv' +
'rXmUvgmiKwaCbHRd39WfZj3v8ACZtY82bo/YBnJTWepQ26PoQg884xXKY67+1weKq6KsPmhUvM+hwhpAcaPMzRxwVYHGWvGl3G9k' +
'5KWopkWIzars2SisFR+fC2RI4Rs1wS26i/qLtBI2WIciGj0NQdN3P0hPuDa7YNeCZsO5YjGco7HQoHaESu4TTp94zhlOwYlX2dCO' +
'hZWLmbii9DJLIlJR82B7G2bFLqeCUT+AZUAxG1dBPL7TjQvKjHQdX0fapMQahdEB3W+3ZTIu34BX903BaiKuwSIa3CrHmABR2btv' +
'OGJxfNbUCGmlUGZ/sDICla4OS7y6XWRl+8vDg6/+6CsD/3xBuQWbJQgvg89Lx23Q+ekkrr5u4Bi4AdjxKsKjNv2rL+k7hmuj1HGr' +
'Uv/Kz8PmR51oB6TOgEqdYVVwLKLST1r6bIe9CKRTFmW2kO3NThimVZcFG3sfPMtACMNvNJc41ra3wyJ8fvkrwqxT5ODk9enR4Vty' +
'8RYiDKlFqvXTaCfEWH2H7pkeI2maUqXwdHVDwO1mMtC5shYLssOB0fdoxMb6hfj+tdWwDMuQb6wQV6r2lMZ9xIZSEBtZk4GRCRJg' +
'r3x3oUUls3MQ7mNDwCQl4ZKyByAWCl8FdvZLn9IjJtEaeVddJCAJgArAQMq/gIq/akOoEpBz3Qq5hFLbBwt8FFDgd8jwo/md0RzQ' +
'5hiLqvAH6MmdizwLoqI459bGdkiTtZoshswyONZMg1GxiHM/8efoNgjQEkedF7QdwJmLcpVBMArBC3oxkKxRSD3kMWOkuLBjiosy' +
'kjmVUpzSvpYis+xNwlLZfuTZJYtRsnvKXdvyN1g6LcNWAqsWyySZtIcjSO/1rC0oo8P3ND86A1GT972IJb0pMh8h2u5DW9FC6x+c' +
'pzCswWGI2WzwZT3MX4NfIM87W7y56K3gHhQ3dMVD1VsbZ2P41AOxXwlGnWJz2uBjbnYybmms8VhbfC8+WK8e1q567WM1IB9iBXgo' +
'/lPHteqctmG55Q6quGgqbAhgYdITNojpviUGAaJCqtnmskcpGG+QFe2F39la5BBPIvuWXi2AgRmvbpkjGYJyvRr3tKfdvtXTHgCj' +
'/vXtWD/Zdy39pfaOJQulOzSPZh55bG9W3Vt6z4X8HrdrG0+xao7FUtORLyji9xFFWwFuXhe2Qpe5fw0EvVf+Ihozwf+xwnor3Bn1' +
'mTQDOCg2kYk0voRLYV6GpyomqJmw38zM8unEYlYb6TXZ8NFn/MlwGTVWjQ+wmURthoiYTs06NzN5EAafK/IRNiReZNm81akpjeue' +
'Ah/f+ZVfAu+9Ssd8Cm6Q14lPXTDc2YF+2MsoQfe04ms+OL84PPpi7+5P945JqnBBotMYDJIghIsinjM/CzV+QuIdmCyZqwV5U7I5' +
'upIZZK0sib2XRvJQXN8IfcEGFMkMpBm+0NRJzgv6dVEoA2UeG4yhMVVUDJDoJK1KZSLf2u3urg3T9aMIrRnOwICUHhoevU7pXJc0' +
'xTatruHsoIoEODJaESkgSckSagYL7p7F6O+aweJho8WQ6la0IXZrsRfgBOKNoTSrGpbd9wzTMTxH4iM51k7f6Nv9gWH2JT6SKtOF' +
'Ju0qcVKNZk7pbm6+7R5jpzoIGO/Tw2k7f/Mnynw42zt+QsM2aAwHesZbPw1n1I4lAunFclOforBVfRWnsIVQJqhm2BlzV0DgLzDW' +
'lNx9n0c+bjBFjAbutmeUdlROrLt/TEpAo0giWtwUFE/Km8kpiMXunWYsMz+DNskgze5fa4bRrXpthtFX3je9uCUJppfdOL0UW9K6' +
'Ilh0mmv07Yd3IA2zi1vLhoNPm119l04v1WBRmV60JZQGVTaOin3pvllSsV/960+S//onyqx4QjA4Axpr6sFWepNpAX5blB/atICF' +
'AZYuOpwhr+baH3PTEuK7Zkvg24VNRQk/qS1UQWaVHFaP8Uyt8z6tQ/y8zzUkHDk7D0yc9eOV277RAurcP2TvWVQcwxnyLLXBQ6U0' +
'DH1amYG7buh/rG7EK4oJLl1K76bRdcSR77gcitMSCdVEhqjamTwAjmoGsm+5r+gydibW7mXsPHUG8EcieFb18cCf/7zLVHlqwgJH' +
'BjistLNfoLvoejVmQHgQCdoBBRuPIbdvaHXUEHFUpvGiOTRss99Btdo2+8169eC5WDyUyKqqwjxgCrMzEBozNKWRZyVHMex3Ptag' +
'n1gEUH3QzVknzNW9MPCMgF48N2d+ksAkmIOuW98VmSN9SwT7Z7s3N8tt+mjzBmhurnptu0d3yphExePvbcO20Ytk3so7+lbtDnUX' +
'xLrDMVxHdkfPHqAbi25oXMYQ4w7kk4194NL9Cy4u1WvD5yJEWYkQlP3TNzzROwOxn6HrUL1DcGnNsvlE9ExFFs2FHJmrWxQeyrXR' +
'Y2J7Am8Sfa+5gjpNtFE81uf3Eepzb9QJlK2GrDyVESsPrDOVcBQMwsMD7LVZkmW5XnSn2/pcCVORFJJahhgYyXhoLt3I8EiMu+9V' +
'5kQOiJWKILE2OAAWPrn7gQ6xuR9nObWv4VOdsbavQltgY9AICw+Z/4Rxxic8zkyzfTV6TvRQWoEFXn4K6MZ9QRfYr3M/STichwAn' +
'vK9kavrZVcd/UWxeQqUA8JNUsVk3SoI9PzgmhyeHx4evT8/VwCV72Dgi9JA0SzET0AjMtnoEHGl8tHNwV4LMECqNX56VzM0PG2NG' +
'cE/BtSXXpqaiwWgXqlHruemNTdepu2yKhZlfTjElb73/wVNVR5w6/ruoszEykr2Gl+2B5LLm8DH8DefXx48Nnjv9sTPk+XhA5BPP' +
'F5iVdxmldz9AVt6YBWcWsJeCrQ5OO0yjXrL4UMigAVuFiNqk0wsRbgCYiU/6puB4PRpe9RIyG/PDUW1NitLDT4kAyJpnzWn2ljVk' +
'yA5o49MCwZHFEmTX6473FqWrkI5IQV7nTteybdTDP4jTsI3j+nE+MIja8IQPbI0bXawt6rSRyWMMzYhuGLICjHHcyrQEBiMI8NMx' +
'88dccnP9gW+cmY87o2Uada+w7tbmFHyK8GzcCFSD7OgX7Aq1WtonqVJVIish5WmT26d77u6vvxvalIYcVYUz2/P//wStxDO61iPh' +
'GlGs+lW0jzBjENCns3bUeSYSCX8kzO19UNd6dNpA3U49BuxWQGBvBHZL7/7YkDG1GeDtfXFtrgIE5apIUFQRboxrk+9fu51lBtLB' +
'6L6Anoe2sjsCcGWde/7ebezIat7G1oJO0F5DhckuX42i+WKZQ9AkhJCgFIDlBwxvaUaS5aUv+a6lw0kTAEx94RvYtQspooIrShN7' +
'8DniCamWyP/wv5Hzu//Cc7NeHe6DHeav/641rtxJzxoCT59neItNuxCgLFRNSFAeGFoImHqIofbL/O57RKLPlmXu0/hk6kGGjFz+' +
'kGAXWc7iII6Q9EuQlFTjimjodM5ip+HTrrIcQ1N5MSOLqerRnPwPtjFEb4YESjbJnoxjnaGGgPZSqkybny6SWdSzhrKxiHLq0JHq' +
'U58u40EUJ03dvm33eeJk1SckCuvoYbD5xN7Nn9r93Rw4UurCPd8CTGpGiowJ2OlYlLV+TbD7Dc/1P64ZEdQpIAYE8+KwzEXQZZMs' +
'QARBNM9EBjjo4xT4HMuIeZ0MluFI9zlsYySTEOdiw0P9QMwJpPmIRO/NVuYsj6L3wiF2zzQacGP+/unJ64OjvZen50+4+V44bqx7' +
'VlrWRsKQdc8663qPuHnnEfcOtYKZn+/jg0tkBYmBMerUxjb2rox0YaA2Ar/GModjl+1sGnqIBWuMCQ3FYJTlwkS31lk2osFAwwbT' +
'pubqWrsUDKhVc9Bg1dTdbWtdZeuWAjV4AX0ZURKXkTQp8uHGSsRwrK3ILAI/ibbMoVMZcGs8RSBZBaWn4hZtS7WS6pOdXSEoYa8D' +
'iSQRhBfmUs3wMetNTiduKmVjhcKnUjErDQepFoRUyxUDl6CSLmYZlgZuWJcS1LchpIQ9kFspTgmrpdTAd0YF4RKilmajqN7FruIa' +
'g20Ad42p3jDqLaBS/5MFPX6ELueLq+VslkThRCuN+8QelytCS/Tj+URd21n6B39RZQmYT6zd+VN7sDuvpEKUEz+efz3/3I/nbIER' +
'2io3GQq7N4WSltQuA8MddCDC8Kuven3dli3/uxXPsTD/Xt81+m7HGFkI2bTuuXxsA+SoAWbhseka5Xi+Zdp213Qxc7SBgocrj3Xh' +
'55h8mZIe1HUjsBLitL1FTk6/PB3DcqTF+/rTHELhGHy/2AcaGLemJeRry1XIbII4EDGWjUQ8RAPVH4BZEgsZC03jpdz9N1IsA2oK' +
'ihpT5ZXIQSQ1pvvN/NPHMm8OOZxlxPCaDdAOdFs5tgFlmHowLK+hz5pw6dbZkCA+jBERwB56iTS5GFqNiiBabsb4vdAoOW2TlFlx' +
'2Lc/tMBjKOz5wQkAQb59TRf5WgxsJS9RDa5WArHUgNWdxgXiwed5KDEiSq5Jb0T0V9um0c0a+uuAbTcw3U+OGVBrozQUWpAaeTHy' +
'kIHKu0eRwY6k80gNMZLoOxq4xjqcjL2Ls8MXby9Oz8n+6fnx6dHdf3l9uH96Trrk4mzv5Hz/4OTlwcnFwXkzSsYJBYF1LMsibbWA' +
'zpi8iC/JCz+9hG9mBEYG47rKyEu/uCIAv373Qx4we14YkfNsDnEOJi+4jwVrNemMMcEzI28Yk7kIuDhAamWc5PsMHi2GxehVBkzT' +
'LwHY1jfJBcqCRZTjXKbg5FE+ixOY7+ikhN0PlRV+mcfTJcbcoo2SsjOTFMCI/Lz0IUsdgYpy+KaUIeKu4ss4pNFO0Ob/8utf/pK8' +
'OHxNXuydvAYcn6O7//EYcXRxx0RZomkkL2bEL0D2sISgHDdmIh2aM4D7Cx+2QIo/VQgyEkbxyq/JR5nYjzzXAuAbNnZ+crlMC+ah' +
'r3Cezv3bafQivoSOlBkOywVoUcuFOY0vp356ybgnpvS+/ZDiDv8ImhhtrX1mmZbXtUwLaZnYKzV44tHn0I0n1zbxy7sfCADq4bFH' +
'p5ao18QxB/hAjtKe0m1Hsn3pRhbRUK4Rdx7bFILYAp8gOiDTg9dLL9vmkfyNnf5Ek19uZ9MUj5HXlOMBcIn2wKomeTShLG2Q8DFw' +
'NrZxS6X9nvLcTc3caoKIBTLPMHcMb/OHRY7IwHAdliPibv44TwzsWzRPZGTUHpbpIf3700OGTRhVn5ghwq3jKvpSe9DVZsGPyDar' +
'uQgHG6dTPAZ4nWJUPBovSvrap4kfvPsiS6IHKEUt1HP6XcscKC2EOk/tZBkH7yBquVl1hdAt+VLmyup31JoUV/GMoVI+hMv4L7/+' +
'i9+RF2/P9vZPycnB6zOKyjgd7gRi+6j48Omi/UK8iedkIGFStVKq1FQu1gbAlHtXp1c81hp+xcE7PYPibNJ2+1bXtbba7eXiZz9T' +
'BtqHD3bn95kYMb1SMiKmV49LhQifnil2elCtQMu/pFtSiLnEeCPJaYY7cpadgmdnuOgCLckK8hrVLQ9q+hG5BKdSGXGdHwKkATam' +
'XILKwZFvgmy+nJPrjLKKhfgGFf6XJ5icLybtvmV1GfZauH0GbbkuQ2KnmiEh8znOFzKj43yxBVQ89+V0nC+6yqPV22t5FGxMPFUc' +
'LOzUxHS8HxdCWo8T/dEDgQ8FzFe5B7GuDUgzXcu0R2uGtdG6zuKwZfSgsQxs4VpAp2CmriWWOO5miSVDC4Mw1uWVQDs0JJRAi9Qz' +
'SQZOQyqJyBwZWHpuCaS0XN+O9XODSr7JjvcjEknkIooRVY45YIkhH+8R5xNVZFUCR0BicbpdGIPPrF2WCCdU6pcHb88By+vl3vkX' +
'YwAIvcIt5yVklOUwShGHBxDpMMMszRRVm5qg2a4jzDoG3aPCjnXJsqHLLEACVchQy9EUjkapgOL6ZMxLRP3O9YT9yyyELc6rVRsg' +
'tmD1rCvPYbQsoNpMe95AM57FeXSR+3GyFwRd5Ntiy5V64ZnriLws9TwPAodBCh08sU0EYdpSqrKrPyXhMwA9g3oS4R8cGPhjrfFH' +
'rRRfQodWRym7WDDXcPW+3tBSEWRr466j4ENw65cNaBUd47Y3MhoCMwECmQb+cT3ToTt112mg9/1EfQoEnV9c7YcgxRlbrq42rQw1' +
'm38w2DpvSOfnpUzMvrO7kTYGxW5GfNO2zGHXMh1P7fOO0YI/TDWTOlmDMlbTU17xrlPVlGp/No7gdalgMKrUbDDxwER5tJ7URURW' +
'FxTApcX6CafW6cfmUEcmVG0/lPsBC1qQnoTB0AvLjpJuTS/ohIwq6a61Gz+ttqHGwUvDEsQtX8ffqLqRNjZm5sqYaSAS7ogPO7dG' +
'fkA/g8LCbzCWHFhUncpYokspUNj21+Vv9EYsFAlnpeHBumhAslG/gQuBkGke+e8qSosYkGI5OPj53X8+2z+8OAXUScaNMWZcesgt' +
'BGaSZAmcdJAo7YeZ5MbmZhTEiMjexykwo7X77GmDWhU8ZlPoGAoBEhqYYNmZJoAaD1R1PDlHgxW88sPsBikH97NlWrbliOUaSUFN' +
'XzAsnpO+Ggjblld7dmfb6ZAxgQGuFH+bBufyFUVbYBSmk/qroSlvruIkaivXColkxcjnlEv6vus53+mMv/oK2cn007fjr77YdihF' +
'oc11CuQn5OtEx8DIw7FlBGzxMG0DwvPX78caavos7ZCG05O0QU5pjaOIqobnH+BXldKEdUlD0HQa+fl94boa0vGnUeUNOVUe0+Gb' +
'orn01/z4oC5lu6C1W01eFoHBI7mKwAxCKs+LgAWcKmKSn+tBgrZgoJFRzxNoSt4xz7Fhv44/F4GVylWjoSu7TucbMiYcSoUWfLky' +
'LiFIUwhkzlJLLlcsVM5c7ZLLW35wC4a3ie0JGlTOTycJJpkPENgn43l0kt1s2abbjbfaMIj72wppSUMtJfD2pUJIK5R12KVs2Y6z' +
'dY6VEtQGQnnHG4AFjNbTlvVUNi5ss3W56hUB22td3sLvTbZayJprW9r6U5TRQkJ8hkax2BKrHHY7z+yHG7HzeTq/OAEyoTuBwy3T' +
'GnnKGkZJNadFO1x1nrkduLnODavsyWhPIXQg6zQxo55CSACCa8JIVLe2eIJynoihae+Kd/Gh8BS+RXnpGrucZbpsjylFg2yOCpko' +
'9sHtGJu/QiLKBx3tG14J7LVOdYNms8QYe6CzjJojhWO0imF8H+cjfx1/r+Y647hraziLcNLWldR6kfjx8HVrlVZ6K7UcMtVUb4jt' +
'MjT0loJTm2P6Z7qFInsymShDKKvI48xcGZnSGeJTVGXerRKc0BbJ6i2yvrgq/L/aJhkN4PBEi2TmqseL6GxnIZy57YmytrP7kPfX' +
'WzMGnUbrBE5ofauFw7fHs9bczta5TK9jca/SRsETu9yB0QOSlkYLQ+unQ78fKFYEl1oRen1mR5Aq3z//5T8RgTF+cP5mD5k0ECse' +
'IP/H4M7HbFJmx8OowmT5nkK0gsK28HMf4220JFNpHRQ+NUNF54vmWEqagWffD0p91x8AmPe72/ObLA81JcxW9TlgmqK123aoZ/jk' +
'2gbuE3rWACVzTPpQY/D+AYjOY5KByAbZQC4k9LMg7YdVh3Z7ykPH7Mh2xlMaPvXcjnbGVqc7Na8WnV677Ws3+fpNPtykqhANGUBi' +
'E+cnBQJK63uiVNkE0WAZ9vzX8ed6Sd8YJFzmE9MddWOIimQudN4zYlTL6BlnYDiIgCkDY2zXsN2OUY7DZY7jFP6u0VBhPtEgAI9T' +
'wCrwCEOGQ4sfR7lm6hqqGDaqeipqXN9Jy2t1/euGa183lbxQOMGcszdmmKWRvgdlJxU+HOYBLG5AZt/UiWHWxlLoT1D/3M6gQsfZ' +
'VGzfZSHliBF5z+2CNRVzYjTCTj5uFjBwFvFTG/6VKcQV0XYjRsHIQP4oeIUQbJYm2FjecINgcyyj58A1Jtq4bPOUWPtZH8j/ULj1' +
'qWjzHGEi1YEzKiBzvzeaLtGGKj1Xf51N4H7DkyxLX7nuMRo4poUg78IQzyQhN8RXHIXwBmGQwjetY5vqaHNiosyOioSEySFEJBvw' +
'u5WVBVg+TsmbvbO9l6djHo8OUSBz/osjrPHAaeR+YYuIweIgcZRk+TQCyO94Hl9iHEmWwrIEqw/Gnvj5Lkt/k8lLBSSRQkI9t0+o' +
'awxL8r2I59F5mS3oKlOyo4uJg1YZNPBhDRcYJbNbCefb3iIOhNqrUROuOMHCJnihqmVrx7B3ejZ1pirlI/w9xlUEfp5DBCfGtlTx' +
'3x4OnqBMdv/L77QueKKFdnsPhSbwYOBHYVuuDw/gL3ZdCt3QEB6gxa9XkT0exVoox6BOuU3ZtaVbMlJJuGmmBsLDRMRf5nc/ZAkD' +
'pEePR5RmOZLVopPDnxbLHEL1spxc332fQ35HY+wPG2kYOMXgTRk7+MTlTA14wt8la/7b3iKuMdLH2UgfZbRIdYwhukXPMV35ggcc' +
'7TQsr1VtNk7HjVKX0Zl+Mp4qEq04yB7WejA2hsMdW4/IG1UD4dcCqt73Om/AgJmRee0TwmcslYBtbQjM6EeFuGgUbOuCEvf3zi72' +
'zsnZ6eu3B0eHf3DQcAsjkdrfO3uJDFKCrImz/bCQQ5DeZ3haLMNe4ILZGcIvx61zP6HxfQFT+uOCymaa+ITRdmWcXkLiMhfiInzO' +
'5HxBx3afOOTIJbZLrgYk6TlkRI4ci+yQq96AvG8B+jpWMVwuElHHfZyeL+kpXj/LmvahO2j9EO8NgpGRlXTMZjQK1cTPATqcdGFa' +
'y6q4xLHI/g6xHWJ7ZEAcm/TJcR8O9kdkROw+cYk9Io6s1GyZxz6v1Ku7fwQClC+jJHuvtBoz1tNaHWNkJXOxhqzxDFJAY7LKwcII' +
'7tOIpm4py4Av69onI3Jl21i9PrmyPfw1Ilc75NgekgFJXDIgPZcMZGWv/fmC1/VLf76I87iYq/3LSGhpTc+iAKL7GJsQW5dsS3Zm' +
'CCz34CFWe9MhfRLAq4dkx/TIEGrnD8mQWMQmNunZLrFIYPX6pkf6vSEZ9uy+2svgbwhFNx/gEXkd535597s81jo78nzRrG8B74uN' +
'2yyfxqWfYFQLeCwgfy4HchqpFjD6oyADj7dWe9sh896IWMSHHodKW5C9oR338AS7+8q0bHJs7xCPJE5PGRrQbKK1oULIj6y2NiXs' +
'pR/QdTzB+za/+34F8fgRCYCx2LWIf5nlvlZPGKkejMw+sWGYjojvEY9YWMWdXl87hD6xSL/nkGEPh7fS4PFc1PLuz+Z3f4vxwHR8' +
'tmomMFrXvTL3YxIVsyj30TzAxzNoX1FIz82XsTaiZe0HpE+uR8QfkAFW0IIaWeTLPsFLVy659sgXA/KeHNuuOHHVc9VqB3kMfEC6' +
'PNjP735Lz8pGpgmerJF3PqcSwU8DiPflSUfT3GeYWVSW6S1NEsd0ycB0yJEDjZn0POKaLjmyh6YHHXEEI2FgDsjRgJ0AWQF39OH2' +
'gTnomSNNlPmpqPlLqMKLfAkZu+rYQJw3Vm179LmoLeYG0KQMLnkjKj6KiiQ7sj0C0qBP+iSB0dtzYQZ6PQ+aFsVaMlDlA+OTqoiz' +
'czzrq5Wb9qVAOy00xkimxc4J8G9rGmxEpj6Eg7n8Ag0lS1k+qt7k1y6dXyP8RScanBrxXzC6E/iyY3sAE5T9xmnYw98jPE1/y6kq' +
'vzaPLqOUf+sZHEQ5hSeRnzrYmVl+tEYiYhD4MoBtC9/UQM9oX+KRaxtrC6+3XSJEzA6IlB2yw0XMSD/uwQlZV85ezqu7x9nMT6Is' +
'ldXdsQJ/tqNUF8iXbOdzRgxHR3skxw/fd1XkdzKEGToAmeGaXq9PhqbXG5IdEvTcng2/ey7+u0O+xGmKMiWBfnN7rlJrtcbLXGA7' +
'amsjQgnSCu9f+UAXoIlsGiw0V9hARQS+sEVWlx8bqkEGMNwt4rsmTFePiZoduvw4PRuWoJ7T80jQM/vENt2eTRzT6TnEMQdkHycw' +
'rvme6RIsWJnBlEhS+TQGLCs/je+l6KddVJscYTHmZMjmQgLpjtV+uLZHMHQGJLGxBjC8B+TIg9HCeqrnwDrKj+SBY9NrPXmIR4rm' +
'kuXlMpW6Cz+s4hsoagsT7pj5AHOZqKKULgfw6+dvSLQqK+vV49bVIbm24ZdHdkwHOmjYs3s2/Gu6vT78S4KebY6I1esTE5Y7B+6z' +
'SJ8MiG2C/uPCoW3CzXiV34MPW9g20CCmAyNakYExZadjzXLIbNXnd79l58WSGPi+7wopCKKAor5TVQ6yINAILThAGDJWpAg/rYVc' +
'cj2k8gH6bkBG4sBGMU5/gyoF4t0mVzYV3XwfAINd5iTtvTk4uvuLg3MKEZTE04iZTVKRH0TEfoBN10UW+Iz3c35bXsXBGMyZ6jq1' +
'h7fc/XZRXWX7oVwR8NX/6XRMugPr3nULBhKtDvDpzuI5EUlx0Zzqm0ieWV2O+wRaAZYy4hEbtUxcgkemR448WIIdcjSE9c2BRkmG' +
'PVvXeEANTJo+cj9jSwA55Dc1K8fyG23Pqilu8sO4DudYXIkj/x7DoSVxsP51Ntl3iY0fAf3tgOwle3DsmVyfw8HiV85ZBFTqfYc+' +
'ZtEyaInvcfSMcHxBG9nQZldD2SJlXPopKNf1FnkDidFhRC7i8u43qaqAT61pFHi1BmGUf6CyKKuObBEDV6AlpHkdL3M/uULUNr/a' +
'xyP8nC9tnNUwT10yMt3eCD406LnmAGxpvVHP6416tkW+hK99zz7PoZIQ/j+yB2RH0RqjeOaHWd7Y9+wa1G8vmfvFWvWXfyqOUCoJ' +
'w+g6S67pMMAuFmH0wGvNYuchUV1+pwPSat92CWhptgUjekiO8V/QWjz+G0YCKMIuCfrEJh7KuAEJQA72vF6/N+jhIuxRoaCsvxIL' +
'pOl7JdkjOUxncRqX/jq9WXYuZcXAyRnFvtjgd/vKAq10teBphHKLwk823vfD97h42sV1D1Y3gpqUY+FpuhzaO3C+r+mwNCOt6ZPP' +
'+UVygClp63Ra8b2SMETotd2R9bnQZbs7lqbMKhKttvj1YbEDbZQudgP9sMeXPgc2O/jQEH9RzdXDXT37xTWaBDfRpid1YHG8w26B' +
'8T+SujC9LlsrWb5vaiewYAS4XcUU1KVizeDR6lUx6Hifk2vxmEG6kEroJwFXD3BVNEjXhdZj28Wm1gLZfgW6Tp+qzEP8Becs/EwX' +
'JsQIRP9I2U9BymraKL9OkytclV/yW5r1G1We0z0i20rqsjyT53HaK5vcyoKO3bYPytsOcanELoZ0PRrB3CWD3pCg6BqRc9To8In3' +
'5BHjRRn1WeNydp4l5DAtozwGkdesdIsv95mGjsH63FpOCXryPCqp0AblnCrm67VvOvRgi0AG7K9tgx4+IvA/08PNAdPEQfE2nZ6L' +
'vzwTWgcUbpTwqIvDBRSVfXMAiwDVyQdMJyd0s8u1IWyOeRyC+G6QeRn9IHJM73hA3MHi/jlXeyOqz/z8jaa3vAJ0O8BiJIhGEkFO' +
'U1rZBFLdF5dqH/7Qn6gBD+vnengSngNrwjXY+GzPdHD7ZY56tgmaMLqSmPYKa4EDmrDpEBv/hQYDZdjskwG25Q7+dU2mFLuoBEN7' +
'i7tBC0a1eNjDgj1Qt3X90lHUy6ODk5d3//Hs8HStgmlblmUIYImCzOm8Kapa57fL+H3WMhLYgId+fqt2179b3v32fUYo0IXorMhy' +
'rdmUd5aoCe8urnCmqoGka1uY2qxyQKndeBKlV5D5DSls/uUySkvN1gqGVdh0ofn3CKxtCYgiMGCCwIKtZg91sPd8u6XbGjADmtn/' +
'Gr9UKp4hW5xq1kJVXKkf7Vk1BdQgPceTLYEqGTXB5MzOQWzD+RzeBY9tF42ieMCG5b6Lf/qoY8JgLmzCVxrUOW2baZt9vBHNYvig' +
'Y+FfB5vGQcW16OHDPflwnz1s4738pe/1sddfB7ewbvg5leGXRGnIXHaVAcgS2qCpYYun9koDEMM6pVCt1FhucEKwM6uIBOdv3xyc' +
'nZx+uafAEWyIQNBorUHZAhtbi/gOTmaHyRGY7bWTPXqWPblvw1pq75AR9o4tzu+AvuDBP+heELcPYFMF/+7AaUc+MCJQiEdt0aDa' +
'uswwToWzNhl4ykNTi6soF+tcKHpTr0lf+7S8NI5gyBLTNG31X9OwRKg/h6p7fVCImdBRLRM0NLap1QQYiIIE0qqFBjYOVJrlAQoa' +
'PibzPMAE15zrIRI9TIJmIa7soxrE00aI7loDBcgcwGjEdYeNRhghFmzaRjBK0CvkYoPBegeLG/wtcF0zYUPoEDhxPGB6QGVss9Kg' +
'DIepFkMszTVtLA3+HttDupVc87RjmQP5eI893mOPrxdKOubLPVYXi1qLaWr1tzAAK/JICQ5pGWXupzSAIS2rmzcO5LLW5qhWaV0w' +
'jowWwTVAhDOoYTmw3aH4ZBycjfFzZ8HdP9DxUZdJmxi4ybFNVwi0fLnyJ1o/HSpddsi1o/oHMeppfctUQW0URJt1q2mloXgAbCCh' +
'cEQsLAbBcuhPoQKvjYRtiICVLQV7tBFarhybHNkuHh6DOfRqxCw2X7rYRC66PFBYJGADAAELv3t44KGZoN+jGz9mP+ip2zwaCrK+' +
'zVScn3V74koj0b7nwTV3/00LH8HRw9pMzflCcxg3CdwXTVMRHB6Z96ikRaGLhl8cRTv1UzjwcOBYOJqgVZgSEtioL4+Ih3r0CL3S' +
'x0MQLw7qOSB9cP7DNfw7IK6J+zgQPEMC945AFzehhwbmiD4ZOFjgDqy5PRf/DnojE/YsO/ikTR+1YXuzY45aH3/yzS5GYeRRmWf7' +
'fh4WZAKpaYAoSvGRQoDvS3x6h1/GQPqDqlyWhxEC6AN4ISC4w8RMaUqdQe2K/rWfAvJhCO61az0Kzi/LHF94ehOFr7K8PU0MPFmI' +
'qOsyK/1kYgEf6YLmPmOwSD1wMlBiioNlPmljOT/7Gf75OjDj8JvOhw/WLi2xOwmWuUwnWqZJFrybBKY6Kp+rw+yP3p4cne7/wR8d' +
'HXx5cDQOTLrwPYcV7HC/elGo1c+PDl4fnLzcO/tF9Ra6H3x+/IuLL6rPWxLKIXk2oVXrwPd31aQrrxcscyVqUsU3pHeIvJ62kro0' +
'TTo9u9PDRjACf9HRE4K1HlHyG+s9FRXlUQRr7XKBuVSQwHO7iLIZuQEJc/NkMvlsmYbRLE6j8LMOO2v+0R9Nwz21MDKpFb5bDave' +
'v8riIPoi8kMWwJYFSwDlNC+j8iCJ4OeL28Ow3UqjmwQq1eqYZbQq94FUNy1ls+FFQ9Sd0kauKwxvLpbTSmELCuOHBRTPbOyr56Td' +
'OjjfPz36AuTNb0i31W1r9/XsTrdFTvbIq8OjvRYNYR4T7Zl/d/oaFr+35wBNysiCcRcPMwclFgQQkj7JFnd/j2RbFAAxTuP0ClyV' +
'lMNiTvkUKJEjXdXhbbiq+ne/bYhxNUgeJXe/u4wpfcl8KoFPaawfAp4WGQKXRUWQJVeIBc1x1Xb5yaVBrrOkhE1EnoWg3678EtFT' +
'IwrLRtctVQJkiyjFFnq7aBcxeB6xgwPs8NNFlIoodsQhm7SCqywrAIYM5RMdHu0OFTXwUhBM1G1DmatkcC/GKS7KnJKyk+lyNgPS' +
'xKPIX7BT2OBQ/wzxJMYk9UMZGLW9WCYQ3+vnIcdIpF/LKY45OxsLyguWJVikJyIPAnMB6Ddi6B2OrzbNHbnGVRlyVUAAxRxakMz8' +
'IjKIT2Z+OgOeZUbjGWRLktx9z4DR1sYEQlwSBr1aNLx+ZLgPRS/yRzAvYHNGEgjaxw6ZC1Q2aKAsuYKUykKOWdBT/IWfXnFIdoCT' +
'pPO7aHuepYsj9SKIwWO6MNSlAmMmQS9IGUe5BPpbh/MHewo+rYQ9KM1ALWaJAdKuBOepDUmHV0wzCpoYVWEWaTmcr9EHTN3kisYi' +
'+ddxAfrX1I9X0ONq29z9Ts5iBnkUFwXju2hza4JnGWQI/0CaConghNWRyUV07uCkukfwIQVHdU3HlkO2I3VtR8v53d/7oUJnRJcv' +
'nKDK+55NGtYznk8tFsX6U82rJH+QLrX1pxrWXv6IuozXH1y7rovUb9BBkzdZlkyYtlFJPwiU7AO+lmPWobL2s2Nae3ag1gvRRpYL' +
'qpog2oinkifTQrEOsrGfP1gdtTYNpY+//qbWH/gOrXc2eY32nfe/iTYBvkb25SbvkG13/wvUZsXXVPt/k5dt0DfKKxdx8K6Y0GMZ' +
'a++/i17l2by9yLJEwo3Akcj9wgdp2hKeZwA6Smahls25pT5s2J2vGawgI0rL6JzFbR7GetB9fohBYIz54tLP/bSMKanjPCogFxKp' +
'HHB/Q4ULvfPaj4E/UBJlYeE+E1UClhxUvUqLi88TTVC9g4ocrB5yUIN8HGs9Fyk15e+RQ4fjB/zsZ6wJOVO88k55Nw9n1wb5JkVo' +
'D/BS5FxcX8R3DPSflSMfURju171UvRm1kLvf8TWJ99mYOHKZEu1UGBXFig4Miguiva4PVZZyrd5f8poCLVIvotYUnbXfvK6Ipj65' +
'twfWFVQbHOuHwroiPmUcg06EBVUh5sk6jHkm1re3VFUgK1RkYuEJOrn7T6csII/pAhSdTAZ1jumURV0HgYXvfkeKZX5J7RlUvwBy' +
'NnSaMjXCZ4KBKZZU/cHZTZO5uAQDJevFcjpNonYcGqCdGzd+TlV0PLyIViWegh/Klns6WbePinmu39QMEr8ojuKiNMvs8jKJ2q2r' +
'OAwh8hX1k6fiVfc8Afe0jCdQFzqYcEnf5Em6k47CFn6IuFHd28GF5/wzx/wzubxVGqdFxzqc4b5dWGcMpv98tXd2QlUKqksi5089' +
'II4cHb44OGPcJ8ACxG7+q/9GXu0dXewdk1a33aBS9fCrcUd592dfHhyeg9QumoPuyPHdn12gtsoVyFa3ochuq/OEUnOoXynmIv1Q' +
'TUkwpNZW+9x/+fWvfrXGR6t+M9zW/NHNGuGa717zIvm9zaU1fzIVHPR7pbZiMGWz4Ut/+cv1HkH9Y3/5y+aPbVBk13zp+hfJj20o' +
'rflLVclGv7eqNhmaplwf1H/5T/f4HbTB/Zf/1Pzpa1XxDRqg8jrZAmsLle0Ae3F1Neh8x5kQMChUCmZgwUJHNjcHwLaWG0EMZmCp' +
'mD0YdqxmAJpYu6pVQxgFCBGbMrlbk8a1hO3WCv86eu3PI2Yu4NszP8jmuJmmRA24zaU1BEj0Sz83aKWR93DB1SxWv/sNX8tFq6MI' +
'UT8MhbR+kN1piImcsqdOTsnx3X/8+eHx6RON6WxH0Y1oY7258ovo7aLzHVqG2BF8NMeJ/4j9lKMFhNlHyLfLFKgqdOPJNRgaIMqV' +
'fy7nUAZCEmFF6nC7Eke355+2LK4YX8cLP02jvN1ITEsZdFdr175WAGZNRumZrcwYivri4vho0mpJPaJuy/bzsHltDfLILyP2inZr' +
'uizLTHQIW/RO/DkYyoBrqYtF6Vbtlqb0tMb0FmbPbjGlip+WluyW1Nv4RWbDbjGlsDVutTqdjgL/BXZ42EXBzXQjxSuqNMTTML4m' +
'WPHJZ3BnHGSfkaK8TaLJZ70epByxCiZZ3m199uxpcX1JruPo5kW2mnwG7m7HJY772bOnC7+8IuHkM/YE5br9bPvZ0+3i+vLZ0+0w' +
'vn7W6jLcAXzvs+rLwQf12TNWABLkNrXg02Lhp/wx9VIR+clnzxB8QBVOT7fhgWfVttaKoSdpAbioqPK9UoDSK1oZ4jwv5le/kgti' +
'pQzeeVoB9CT7ir/+O647EBaFJoqgHS2bUqvEdQIt2A6W+fN26+SatLrBMu+2yD//T39O6Pmu3emMW8AB9KTV6bZYsU0dpPYN+P5E' +
'38ABPImdSB/kY8sPw4PrKC1BbkEERrsVJDEsb6qqjhIgAq8DnW2Siwfmqb8AebR/FSdhe6o4WRAM6nrysOSEm7Prqvxk+mdHY68A' +
'1xnStpUYEOgvy2x+9z3u/SiL8hytcBAefe0D03ngC7oZ7RWQL3cd6VIaiYcAZSJbltQI+HbxFvXgC6oPaKcmRVTym9XGanyN/JiP' +
'BrXNfvhQM+BWm5lj4silEGBsJLm9EMwI9lalHumoQDeKYJm0dSnT6dpskZc+TYbUyo56PdYH0vhZc2deU4cmj5fABkdqK7E8d7vS' +
'S8qWXMjuluZT4boRblBcqzDH+jojCegOzLwiLB70M2CVwqxdtg6wtXXur75YdCccx13gWkoQP/VGQ1zvuhoas/ISnoHS+B7bsx77' +
'Isda9yYl8LDxZZ716JcNlJchAWYxz9CVFWTFtmZbKugkotQ/oBpQLSHlThwwe6Eq19APPNqJ4zHVcFof0od2JBlWM8Btq9sEfNki' +
'+0enJwfndaqJpuYVoWzCAxWtrvxlUUah5oNSH6FRFh0J30Hd/jyUwi+KeI6xaKqem+uKrl6kGjHUqYPPxGlbnvvwoW/0O/Vq8bia' +
'DikA/Ud9mJ348MEcGAxptKIac9UdtJxrnxo9r7LcH9MMp+V24cfL7VkUXGVLA+kZJSn4AxptkypQW+ufkOoyX1vN5S3KQq4v1vIW' +
'vk6jBYEuw3CRrcBST2kRXGoVQQhL7n/4DTnfO4J1VmUEbPgOjrBSqftPw50Ahl29vj+d9YOBvMKrycOZZHpGp6OxEdYb8cMH5ZWd' +
'506/9jLH0d/i2GN7h2mafOioJbKJugFIi1ODP9sEEsYeefeApjU/uRMFU6Cea3xyA1gXl7EiAazL4HElCEg2ToxU51W6vwBad8el' +
'XmRAlqk/XwOT+ciXS95DrIMf7Juh76Gkc/qP6RvhuB48soV57DSHrMMW9h5Tgko91Wct7HxKC4kR/3Aj8cQDx0Y//UajVrj07/sY' +
'XjB8zIgPl87uJgPMMvqcuMvZ+JvplAbj+QZfMKQfu0FdBgwFidalUg9ZC8TnW962OWVEfnk7oX+O/VVbjX9oWEw3i4yg+GF6NFCP' +
'SS49lsjqfKdFPLigTeuWD+GZY2oli8wbS/bghb9E2lKM3BHROtSyhYtckxXqx5mCZFANstLLEPdsCasvVY8FHx8DP0pr4TM/wgJE' +
'kdNEmMcUKBiLsWYPQluQQfwYoJh4I9EIlIoFCMrnEU3jZgsfOt0gdUVxvDXbjNaBY71983LvYg0kViX6jWOJRom/KKKwy6BAAaES' +
'dCkTKg67Nn4Bvufcv44u+Alm+cJzzzwYZPwI9L0/XkbLCI5wYtCPL/3y7rdFGQd+gVsVGrpSC9nmXcdq9kxUCXZIUKUOqZ2aKJ5u' +
'9hxV3OZRcpXlzM8VSj5tlblchLsvQDW9hj5m0FQQGB7NoriktKDx3e/CSoYXewbIeLO0QvRRucSpPvhp8KateYJdqj5RROm6J9il' +
'6hPf+vl1XDQ/wq/V3jLP3q17C73En4hn7ZvIX2Tpq5V54+cXKGu0MxTev3of8iKoZ85LHwIfLDZUziO6y30NsJewX54BTA8GeWFS' +
'Kh8hRZTsX/k5U/BvID89B1xddKTz7dwzq/PI/Z96esu0HAfh66FirwCwDmq2vwTd31FSzNTkgjUVxMztuZ/W6icIrItsIWMLwajO' +
'QMl2ijE/a5Bovlhis5C5H1wtA5+zpZdAE898s9xbwDsOXn2h4f3ql1T0e/3KZEeFcZ/l2ftoL711VGfD44nfPonYot+36kjqkYlV' +
'UlZKfubDB8uIOO602R/bAgO4gXdGAfO0XYpmP2jgf1LBb4tPJcGk1X4H7H0642URAkFbM/dfp/L0LT6t0mNu/PR6DF7AkKeYRrWa' +
'GbW3aWXKcSEBopvQ5Sn7F79Z6cl77BzImvvPf/Mn5Pz0zdkp2T89eX1wtAe7Yg381VYqtAEELB1NjaRCmiLIxQEwP2zhM6JmeNT6' +
'aTib0RoMqKo6MNzGcjUo2DpnUZPIWORgSQsBd+n3K9RsIdNOAC3ijXjPWMmg/Xy7WCPKFOCNtcKMoauBirh/98OyoOAaPLeOizaH' +
'ekMZaybl5eTqaFWIlVk+XyPE8FKjEMMrE40vjZ5jLDLLJDHomZcTIWo8jUNnI1bThwktw8lDUkKnrwyf0mqhboX1C8NdrfLRbvME' +
'U+7pAPL1iywp1ZP6pB8ZDB1VWld27x+WjFR+fd8f0BvIBWSEjAW2pisS7OoQbYKnvNLr7F3N/c4vNvU8vzax3aYVrHkBe8TCVWNO' +
'AArPT1qbHG9sa5Ro9cVJpVoBGeOtoVpRZfFjRPEjJDG1OO8fHb45PyAXpxd7RyiHwx2KTbupHN6Addz7fYnRrDdvkKBitJ77U0D8' +
'QGFFTskxDNmAZ1lGRZlHCcb54yBGjOpCl1QFr1x7JO8vIqGTwU4yI3t5kJGDAgZ5TgNfoz9exgvASK8O+rmfXEza2hFKqufuWD0J' +
'9IG1OQEXmuYDljLS5aCfXzzMGvKjyMgcJkg/dkQHNrGK/N6YyLT3MBbRIkoQ8Z+NBj8Psl4GI+L5aOzpclM0iAjh2VxD+eu/U3ln' +
'Ls4OjvaQhfaUHLM5wmNUHGuzOSJMVDub6So11US8kKsm3lqlVv32uhQUrG3s5maXrhoNwy0fctZV5h9mL/AFky9SFX10x5NrE/sW' +
'dA3HWztqE35cIwjAe8fS9RGkML7OEHzhJE6/hcldZql0ewdrKOuCBDz7CWdHlz57oOCgvrUJf7aaCpAouQCJWT6dCPbR4FEPStZS' +
'+dLmmqom3iAxV0aQ6JZsa9QwlOgwEvf3KNmCeAiMsHRLBDboDR8WkPVsPwVDb1B7mM8q+fiQrTJ//n9QTyU5+Pmbo9OXh2+fKBqK' +
'YQ8UYzAjQ5FA9P3fLzOKqJzKjIIN+QhKFFnIppQoOPwrtCdQiqA9wdLupT0Rti0ZfFgJ8YRcs0492QxI6a2OaumaxmCBvNQtQ+Kk' +
'YhNaLqAFFepXiJJYY/CGCqqQKCRdpgGstGnBNEFqrnwh+MDb7EUNLMPydJXUU7mikilVK8x8xFQ21VUF5ieu0CbhOTRpccdyhevr' +
'uWgvcAMByKtpI0sKJ7gZm66nuN8FY4t4sTijvbpG0DZqZjESO1lGXtW3DJtyF3F+VslpZDuc1MhqYDKyB0ZvwGmMhpTFaCjgFPhO' +
'nDG0ORrP+0funxGNrTj11zW49OprHy5PY7PXaG+UtmSsJKJEdnx/OzqDjRoSfJ9uczMOdGooxzUct4kaCvoCOM1Zkw4YM9TAk/fS' +
'1m1kLuc+cS5pWcOPGDXeYG3T0xCNda3O4za0RuIn1Rbn9C9KsEyx8G9S0gaFF6HGruPrzNC2eUE2X6YFub77hzlVosPo2r/0845J' +
'P/kkI7ArImdLkAbgZIGkM6BGYplGY3L3A6anUCyzMr/7Hh0JCLJOy9hHfVvlCWIhywgWkUIkCkmhVFYGDaPiFaBOMM+yutuQn9sd' +
'07cHVwAIipnufloCjTOGcf82BVOFZ22PLDKNgysEDqIlwcdjIvwi4/AoEXg9giV6lNoDvqewDGun6MDeeIZ0PADCwkYAhWApCh/z' +
'i/nrIBob22YRFZhaClguy8TPTWGwufTn0XEWYqhbviyuUBETgkRuELDHlAkBi9iNfx29AmfKZB6nx9BzUV68yvIjllzOB4W475ml' +
'rqO0SHUPwlhwk/g6Op/7STKx5PrHGdlugJHtJn7K12zGbn6jsLOJdZre8vVN/A3bRFNlUjlN1Ur5xm5XM67IC0/FR+gaLn7DxLR2' +
'dqtnv/KvI94obWF3E8X0ZNnGQLW80nnIC3Y8XPzk0KKQSjAGojwSyCah/8fLGHLMAYifbxPFSl/lGQZ4gvzaV6L+zb5r2Kbl9Zhb' +
'bMu0rKHX2Wr7AexNKSmj6XljW9sI8R6EdtU75OnAVRqKfQ1/r27xmvplcKUTXLJabLtWp1sRvGb/uT1WtXqd4hELQ5pH+lKqMK1X' +
'/MVchHkjJQoG66WI88nZDWj4JHX3Yn+w1HiKYRVJPhiczzj3HIsDRnWJp8x7JrAgSCyP5p3aZJyokxF+HMdpnKX/HrylVBw3zFB5' +
'n75uKeebe2pHGtiVeyembhCbpyfSelypkyG3x5Urvck8PREkxtAhZ+KGoj1PT+o2RO3TuF6XFQWWx9Ux8BRfI1cA8ZOIkeIUY0CZ' +
'jpMr3yBT7D3gO0uzOYhXv6ChlOiRN00TcnYgCDPDDu9wN23wTrTeOumIN7GmbOgHvDzBhdsZGK4l5eATOZkausF18CRzZ9sDjSx7' +
'gZ7Pr78G9+WsBfue//UfyfHexSEguLw8IEenL07Pn7S+Mb5uwQdHeMuf/5/kxd7JSwz3fH1yekzv+EmNY+3r1uVVVpT4zK/+H7J3' +
'TmND7/4U4v2wzGIRh1GON/zF/01ODk++wEL3zvZOvthbW+rUp2X+3Z+Sk7dfHhzDI8enZ/sHr3ldiyRmdf31b8jhyZd755CBCtGp' +
'R4fHEHz6zTe7lVaYYFN8rQgLpkzhecGIXnvuZOJ26w/1peQVlJ/vkPPzXfwUH4NfFWkC53ku/P0mH9uGXSreb3/TbNlB0lcw1g5g' +
'99t3jFbh35RZVl5J4ldNYh0fnhySF6fn5wCv1ydgJYt8zOgV1FQCva4NESoQniAkmxQ26tBt1vDmcRrDg7o8EWdxyMubJra1S1vp' +
'mJ36igd2KJgBKaNFomxkIHQlIWHIFK02s/7DramuoHUEcEvwDpbS+7hrK3ukKk9t3p0UNxCYFYVbyucBo+dVXDa3CDOI3tS373W7' +
'nMJt2kRMX9yEwEead56CEU5dK/H9Fav81TIv32DJwGELvOay+Ia1jQYni0aaqO11D5sp1OdpcQMawVkXqAeV7HFK56E44bZZMBUM' +
'tpjmiWP8FXZQEvmL/fBCtQGwU9wCcOnH6TmLigvLLdukmsUiz4KoKNiVVytl/w201+h1pPzDsDMWUf3Qv+vs9mswhcfNIMAaeQWP' +
'1NATMR7jUG1b5hC5VPFlun/VMi3b2dK+o7PFvrd5y2mbXqfqeNa4poXkGRiV9tG2gpzPyYZgRXNoOCye/SO3dJjg3xftXGSJaFC4' +
'oAsEPKOq8XhC0S3tkQEsMxZaMwqBSsG0/WXun03ao1HXxnaC467r8VthDILvRUFwZxDtXG4IZXedhbw3Mvg3PBdojgr+O9ag828R' +
'o4Jv2qLv+64SJ/JjwkR02+CoOxQNST98q+1aXc1kaHfWhHDUIjjUAI6qb5ALdrC9V2Y7O8VnO0K7HWcQ9qfcJM/y+6bZjXYHHCs2' +
'w+DKj1MaQEZ/isgxekiXJPyNSc9Q/nkZLSY9mx0dL5OJDQFkbEGaJVFAITEIOHzoaPLzPLtpWFp8ubL4Zhgl/i1Whf2mdRGhonS2' +
'mGCykdNFvFHxGZJg+W1GMCkr8OPlmAeAEgUMh6Ngynxi30SYZwALeuKblL0epiv/zba2P/sZ8c1FHOWAQDUrqyvZwlKGnW9er7bg' +
'n65vXt/Cr1sYaQYmnZ1EKx4GAYfnQZZHEzuynQd945k+YTI6XyD1zoeVDuJ6aTXZgRmnYbQ6nbWzzrOJ1WkOk8hWk8xc9cAHSLLb' +
'STtjHoVOD1yCJFOnU7baylbd7HYru9VnDtQmfOaOYAFuDsbIygk8jo2SsSbZbmfhVrGwKnEYWfnU7DcXU2BjZWEvzMotB3yd2qN4' +
'+alo1c53SgvjtV3ZA1lTLAfv8wm/TU5PNlbY+ADzhz5A1NHgh6uJuMra1g9vJ+J5tY01Ga62th+utvxw1fXD2y0/ZCPILxYTnypb' +
'Hz7sQINv7b1qd3Q3cxTlcj21jbDc2lE+8Roi4fxwte2HW36x6MGZzhY+pdx0izfdKjfdVm6C9gifik/Ku/ZA07+gLldxeSCaoupG' +
'5X5nn+aFf/ggHMd4LIIvXKPf4Abjfc6fmcV5RIf/uzhljuc8u2l1Km+D9WqE6O/Abu2ip8xdV7os7Caatjr4PbUoE+UkBJrgIY81' +
'sQZjCDXBcHewZ17myxBiSWd5FPtyya28LIyLICs+6X3uGHMlIIgfC0HW5CwPM+QBiNOi1Bd7wiLlAdQ+hHiJYBki5GaIlUT4IR+C' +
'5BvkbenPp3c/zMfqnnWawH6EpuX59FGAzacvoKYCHww2UVFAoWE0iwq/o9aHh0q8oMnJEymgI145dglbotPs2oNLmncPVpr55fEy' +
'+fDBHHkdo0W/p2XA+N/2iwX8uIUf1SHAX/9EqdU96wFr072Ls70vD87PT9+OUf2NdFQ2rv2zBcmA3kH7mG4AoNjfuR8IxuTlnLQx' +
'L8QVxngoNp5Dw2gNSeRSMBG/Pnz4+ptdZY1AZ0ulHYn2aZBmzdtuorSibboQzeboz8EyLYcqPeZZns3TX8EScQ0H0pXcZt/1uoep' +
'N2YIYRuG2fcM5/444oW9yVKdRqvygK3T8Lu+Tm+8VtfW63UrdG3N+70u0g8u1Jss1nanVmBlwebYdzxK/u57SBOiYxxsuUyoaOP0' +
'4dVdW+FFf3S+U/qGrfC045TlXV/itWUe76U1juYkjdPLJTqaeELWdYbYqrBvpcwqSq2pe4ENeKtuO4DXrLoTHGCgz/rmLR7dbq31' +
'hZq226n4QKHLb8fQy+gjvr4dW8x5abvUeWm7zCO8bhlFN6Vt9nX/MP5L9fMJV9MrFg1fxInRr3xm7QorBtTy7rfBEiP15tOYpucD' +
'kUFCGXJIEKUIwj8maXQNVqnF3Q+ln/iF6m6DlHyf8kEgoB5gZc8NBgEczQH4lxRLTDcT9rbaZr5vegrQjj+fTr4r0uwGdqbezAfZ' +
'sIhKPylwqzqaBW7LiObTKGcnUBeYIp4WnJlGEcoTrgoVV+PWT4Mw6E+RawlWLsplMHTDljGL/PIqouwGM39mtYzCT0M8DMKRI4oB' +
'7WSWxOwNs9kgahnFIsvxhGXNZsGoZWASSp4q5X/8GtKhI3O2+ubDB/rTD4IoVZyHMz9JAKKa34ipL2l20+IP0FO0CSonAWngwwfu' +
'VVAu0O+s3M2+tXI29+OUwbboQzfw5z/vMvMwDTXtGLdjVt3ngT//RW8AN/2iSyNQuwPeWMKRbw8g8AhGPX8Mz/ddY+h02D0D1+j1' +
'LeHtx8mBV2xIKengJOnzKTKf0unAbnBhrejQicHfMBj3bD5J6ICjKOMyqIEda7YbFYmcQhqikU43CcNJ1b6DTrtkoj7biGle+gs4' +
'ak8hpGmaCFPlR/3t1NFTf559yZpMV8vQLoj0NGZ5W+blRcPNeL5yb3ED47B+L57vheWWy/SAdeDq7Dw6UUTzIqRbTl20ZZxnYzKP' +
'VpFiJ20DpnqBlEIdQLTPgXMJaK4iDAUo4iDOUuZkjCg0p1/Gub9LH6chMdsAGp9RLIkFzENQ0nm+KN6ei1QKAaA9zW5eAV9pfg77' +
'MboIQGRwSWMvy9ycMyfkLEuS7Aa9XolflG/KfH/1BHsH7V0lTzCplFgzjpe5GawM/HNriJLEr9tOZxvWGhDQK5rtmTSnyi3KvPOd' +
'rMuElrwrztzSM7dg4cGFTr2Zjkp5Kz3+SM1Ox9k1dGrup5dReAAR1wtgoUAF+sn9TaN//TPP21VB+XH6qPZoyoxIk6SFQm1Ifikk' +
'6oJYDX8u+42ok1FPcpDnL+Quv3ZW3+6rl1eTIPHni3pB5goigr/6qudIPVi96Xbtg7fG0DW++qLnOtqUR+jvcDXR3i6MjwZJwlvt' +
'mrRD7irPK8MrCVdbSbjqJuHtVhLeKvBvC/GWlUEWothb0WxJ+MzWbWFgJxTmhyQ0lJqcMy9RtRlW3UkSrraTEEwMi11++hZO34rT' +
'+jPhij0jbg9v2e2VOyGXDO59aj3v2WO7cvXGT951J/CCLdMaeaK0OEwUxQ4s1NUx3SHBsjyPLhHHb7EyFg02ZkPUVvy6FftzoMAO' +
'IBQFaSnufiCz5aVvUBhImmAPSetKHMplFkLYZmP8OnxBpxbhOaakdILDEstjG3derhxUizy7ZIPR7tUlOXRhZ1s5eLnMDcvgmwJ2' +
'4dvlfPGHbHCBQyfPLrfw6M1hZ8sdcbV+M+QF29ULrywy6lnD9Hj8BOggNE61wZfsbp331Kp2qiKALkBaUod6YWKKIYQn6hGLSoii' +
'AYNvrAxEA8bbWBl7XJ8fMH1+YGCtxmoVP1ZX/JrZq7KTcDprcxVG2scr9rC+sUM3325DrpMuINW2gcUmWxYZY6mEuLu77/PIR1pv' +
'thng1g4xkJWywMGgjRx5LCWh0GQ2HzmOo5tFwXWLJgzRdngKwrHGdmermnIJ9OXPbXM0XpNV/tw2BxDFRRPJUefwt+d+XiL1hh9c' +
'+XNO+7gL0ZFxefe3ZOa/JyXQH8+zEk+/BiqaGKxilFYuwraETc8iyou7/57Gahja2tyVypYvWJZfxWF51e6Ap3OLf/pW2+6aDnUJ' +
'xshR2dkS/dxgMlHHGZbR2QSOSXm5Y1reY1+6btgOqh9Z6UZnNLYH1ZN91xqjjXetSalRrssYgsQvrqL7J7ifXtJ4Yb/0UxHAECqS' +
'v1Of4jdjpZlkc8xWY3EgbRYUsBA8ehTaDafbEk2Hy0sfQXNRQwZ0vILprIj4QWgMLqiAHEJFjCWRvFFtR9MZg2mPvzzN4iJ6gZ1i' +
'2o4B/w8BsY8G3NieZXgeiGmjVQAYhGHa/cYBVF4Bk1gO9i8+o9gpEeB8FF9elWCF0R0aiZ+GUfhFXOo5pIATB55GtCmj0gfLG7YN' +
'hg2DESqTsw3EEJ2E6BCE26RJSJtuYdO0ZPl+Pg2uSaMg6wi8njmStwv1et2wUj9dETL100LGdD49XTaC7RXGjz8ug1AZlubOqCI6' +
'HHUWdyMz34ItdDULF188Mfu7Ss/pUTgiQ/v35arXDP01+Q6iYa2A9+4R8H26Mthds68JMKMVLMu6y7/u87/P6U+1Z95CHTL3b6fR' +
'C5rgw3AQ6WBGRNkA4JCE4gZE0AjElNOhi5NcHXwN36r00jopji48lojmWxVRPrhXbD9EYQbFOQ5Ni/TWedxkQpkigD7K+f4qTq7Q' +
'M3UaxumYT2Oc2QA7BGsuOkgQ+YCzqt7TLFdZ3qp4LOGchlUAJxSoAtfVoQo2nJz3whXw6eA8ArGAYRY4T7F+ne9YPcPQ2VW/IVLt' +
'4B91z5a8TSaEynOV1Lh1oAVauJxAhbt/n19LWpV7emnLge69BEQiZsy5RATT/5e6d+2NHMsSxL7nr2DWeorxYFBBxkOhkChZqVRV' +
'5SAzlZayqnq3XG7cCN6IYCWDZPEhhSozgTHWmIWxXrfH0/AM1g30VI+9sz1AfzAaa+w2DH9Y/ZP6A9M/wT7nPnj5CoWyqmG40K1k' +
'kPd9zz33vA+KbCSHj2nOBHv/w1/88pF04lnj3cDkOZhbpSAMqtjatQTLRWLRBmURkJjohwQuypcOQVwUZkxalBny5i1JijjIITxJ' +
'qUAaq3IAQ0tvlS8VRh9Fu+7GSVW+fuHeOmkdM79QUenC3XQW7qa7cG87C8nMQ/QB99gusOqQj7XsKQg0E7cqmLI9Q6a9eCUvikz+' +
'woU0pCpfj4UKsoNFRXigcv8Ld7O3cDuLMvu/cG/z9xX+n9VS+X9Wvs5OdOFu2sejdkEmsNguE1jsIBSok3NhvT03Pbb7YinbimgM' +
'70IEdoxjx2FLyLFY1koF9go0RXm3Ct1haEXWXY55SsLW4kXMbBQVx9G3ReVmOZQiShfOP0c/+6enV59NIfnhCke7JKgnx9IeMaqe' +
'pYrarKQq53VYEyiuzGUjkG/19fnz06k2v/vNGoxMfTBq5lQfto468vju+8hTKTBlBoogg73psSVrTcyRWDCFbOATRh13u4xy2cei' +
's5WyzLnDbZni2WbePkYX7qvzF9r5y/PLT5+d8vAFBy7aqewXBvH+UfVpR1mKXbwAVOEJqnALMhaF3LpPnFLbbFWKUidJ6Y/Uuf0p' +
'5Sn99zXE2I8WpijyE3ub/KSR1yzRCLkpJ7fBzA0+zSHc7YxVOoPXrXvYznZRCa4IKxfRxljsLq4sDhE4UTY45EnN0egQpCtheop6' +
'ZBmCck6CFeZEdVGnkqzJHrNJ2ltAbnYID0ldhaESmJDnw0voOooLhgL5ZLbJQRdNglCgLLhhE4hEu1IkypI2FI2x0EieeKG03c5j' +
'cHEbeW6Zy1ZCWO5apjXayxmGvFL7sI7LzZmCMhFVCK7PriNUddtK3glujb+nLb1gSTAPREnJAdeViCD6Xo1P8Pri8vIcHIReP7u8' +
'mCKxtLcgc5LszVfkTUzWTCmP28I0ZJjj28NDsUeApwYLLri3sEE2jSvMXI0mwIKM01phxgPyKOo2zaVRiM7IKlkWCy0uUG1rj5mO' +
'1ccqC0KW0nYOlgVM5sEkHtJBmfvz4ssAJSCoQkSRwZrNw9ROcZyQyzJDGXxmMJM1KIi3L0/+C1czUwvGwlU0d/2tIwG2xGWR0ViK' +
'8lTUNkkiQc0cFN6gCRccNhYwRnEJ5h/L4XOwHlaBr1/1C15cNyRIT4UQnWGP1iy3SW3lqH3SuWobs1TlcqWYLrw59danwbLrkGD5' +
'1FuAezK2a8hP7U7RChWCiGCUWA/dDphjaJKRa6qYsqH9tkrzQP9Hov8ehsouEHE9qyAn4zWOJW1ZrWFVKUkc6DxMWvngVbJSKjOU' +
'zyVhNBCGlYvX9alhDriUmAGQK8HPkKKruCI8kjg2Z68B187Cm2fc97eloOVddCN87SGnCWEnBpkscW4S4nHHXHAlo0laIKWK6L3Z' +
'KVpxO2CL9dow+zyteG5eJc8uuA6RJZXE27cZggQ6Dce0oJ/i2EuQipwLpFNONAqW0GCxhCFvmkZCNs+44FGlUNGcJlbOWkwXnu87' +
'wJJ9/HEN9wpZDEZDFAn1uThskcUeyePf5PSmF7QU0plTnl3WQ8E7qY6mZ6WPHbu/LROIWBRmXRvGMy8lvvDs86jv4vlEy4uhDL5i' +
'suKS2Bf+mjOnfzg7kt8PZ91uEZ8QJ2901mmNTXsy2JPlC6zfLOf8uvnRIu3OGARM2ixnBXvg2dnNzxdpd4bD3PLvgySfbJgNws/Z' +
'xpgVwtz2O1dMlDmqijJFS0jk/MkcjexxlweogYU0dPbvT+NStNfJHepZ9qP7VpSaC9B6FLgm9qonoVYIeQtl8JVaRq5eoZh4q5Yk' +
'6ZvXxVLwRi0xA7vrYlMt+RZi7lYKf1KeRUv9UK5SNrLH4tLIvlAUWN7KSNjLYtHa4EK4Jaor7lSSOMJdl5E3MWoxeNiRGAVg/MYg' +
'KZkTxVMcX4IGck0OmdojQYf6OGERKiCAItDWazTAZVpaobuAhOF+8fqBYMmdXOJp9vvWxMD4tRAIufaL0E8qgs330m0UpLKJ9gwC' +
'bQQYgSbUntI1KFtC7SUNgykfO1IDGH9FEXug2HSWxeCtpoaweysHix9zSx54tYp6DvvwNEo6+Zc669GDdh79s+AD2rmCw8xCDGH8' +
'AR5mbbRv2wqzVx8YFIe9Ynpy7Y3n++Ks69ehhwnXiv5tuQlGbtaz6QFC0VwFWVJV6FdAQJuOu+m6tx1XsfrGQTAYLoJfDmgRGIhd' +
'gBjqU5/MMSAxp9ADIAP8kFmjcAD0Yozjg/AXK/gs5FHSGRyShItnIMccxE1HEWlFQAPr7SCsuWnHtCYAXrf45la8aQTIft9qgkjx' +
'Kd8IZpYqUrYP+1UOH4JQmaNc7Vs0ZFUAY2JYk3bnqkPNZE58atxOJYhYE2Nkq9/U60IatDLvYhGQypoYQxnga8SjUY1GhTRPTfGo' +
'eBjsaR5iW7VsHSuWrfZYXgoqrUbNFGKaY8Dyrnp6kEauSEYpMCoBF1m7t3uu0bMMC1xg7Q6roxIA2cZxN3uuoWW3DhbWoo3t9LJb' +
'MCKznWzDTaBiyjN7YIoO4oax1gVow0QiYF6uyD+Z94ZDeayBlntkweX98cePqUl9L6Wg6rOZxq4naTBzaEP8B7hfAZ4V5X5ZI5is' +
'wmXG0gW4RzbIUrUTzZzY2lTjFDyZUx8zhoBhB6TmZeH/D7VTcKTmJ0ij2quYJhRTBT5bQyIL4jOHr3U+GWCDSAQOYaABnDJ3CQyV' +
'lXEJZ2sGpDqiSyjZZowConAkn+/+IVdWaKB7wJU8FNni5YIa2jX1wzm6r/OYXkz2UhSvgDrpeAxeF4yIuiaxR4IUIra4YcZywSlx' +
'iDoKlSu8z4ZTcNSzui23hw219/Jvg0F/OhwoofExFs71xsk2hra+vnWy2wLuZNUUckyKLiBkx1TzgmsI9+sSQ4vJN+AvEBMIqG7A' +
'l3DORSMUuPqEWYGCJY4qrOAcy4vMB8s7AnQw7JgMnkFJ7N/CIF5kfnuq9Y2RENHzGAZ2vxCt5ZrzVBrRLOiQlxr3Te0cgg8nEYH2' +
'MTM1+TajidYScZwKTl8Q+s0FTAmCcByeo60pyJDQ4iOm32Y8nUoQal5w97u5F7aB73Gz79R2CLJTKdt3lwJ7QJM9uTr/AeOZkDWK' +
'0Im2wPDxZtkRD/qHq5QtQ9npFw5eEJMl51ngwqMi5v1w1IHKJYKaF69Ixym4lTGQisMscFv4gqneWTvsBLJhTtHggjvHITnTWtOA' +
'ZfoWK1LSBOAUTnMyE+FWvAOV9B72UgjszeX1nKzvWSBJEOi9Y+4b+g9/+3cIjtr5y08+vzw/e/ZUJMe27eGwFJy7GmVcFBsOWZou' +
'SHRV9JTjivpqFZ5FSynKzHGsvjHiKnY1/g1I/nPt+n5ZohuQa28JbqLmtTeLSUrbWuVVa9KvlZ8zERVEGnEZrPAtPoG9G07Y5k0V' +
'uEHJsMtB2M2Pw1RAeb6JBt9vDqYuiweIqaJUSF9nmDKIhwhjYcOEryTSKgxS+AkEIQEgUQwFJ+SE7D+7n6e4irVsjQ6sVDk+Gs0R' +
'TwLXwJom65DnOyodHZK+eepdOzO0nikuy75YlXaH3afDPclNWEYe3UoGtWojqWkVdQkMfq+EpJHlDS0G1XMmkC+uk9OJTNeV71en' +
'Ze6P0D6vAv6AnKk5X4HM8akX/+wQ0bTy5p8fCmJBLVYiG+od3Yb2qF06DtRc+uGNMTAsSOA3tCtnQZlugdyvrgaXyavro0NwCqof' +
'qoiAkUoGhONr77HdKlhLCHFiaZ3ZVL8kcVBe7Y5jWvbhT7hwSCLzmKZgc8IoZE5KmhBpcPijlqigniwsFwLTYaFBxxzZh4JXh+dC' +
'bdVMcDA0TBvwkIp0hk1KzIZlTnyyrltkNZblTznjRgABXGqblgIjYg2GxSVQgkMprAPjEbogSzfiqQ3yLwgLNaUmzPCSuF6WlKO+' +
'IYE7HeF90zInXdNmx9Nw19zWVL0kId5km3u48VO08tIpSgnfl/x1ixcKGxWvow6oVKtwUpmRGK80tNnVNQat56RUTe691efpG3nk' +
'8LJb7073z35/GwSVT2KO4iogkd5GCGEggkPry/wVi99X9d12j+zRCKJb4OHuAfsCZ7qX3RZVrLkOwj0a4BX9ll2QSRoT4RifIO0B' +
'QajGXUglR90OHhVoOtrYHV6YdRHdKi8QxUxKrs35+RGzwNiGpYlhMMPSxHBk33nL4rBG5lAZVsccFbeL0exdHOh33vKQE+9dHCi8' +
'qN0jvopj5nmenzEW62evw3keCM7KzDwMES0Y5FlC/lWi6WDiFcIO077khN2whrCTiAGKNEbtU1cpIil65jpfcfSvgz0cJooy9CRb' +
'r8MAHnyy1r8+bKrtiFa+Yr2/Yj//TLzmd32pgUJZNayulG6wxtF0FQeCsYyKQTGPWzVExbF1Yk2m9hgNkyshU9ttOW4xVabGYYE+' +
'RVRotkuH4OyxjLMIwz1jPs+kyImxYLsQ8hV9EpEguybfFYOgVKfEV7u0JVXULW7kypUFLETL6iEMdIQSjFx7CdcoA9yFCsk51dy7' +
'7/MEli5Nrj1VCKGYOcubG8UZ6v2uMLONzER/WGYm/u3fQejO86vXz56egoEVcBYFdsIqI1gtN8Ifci+HQtTLg1J5iSuUFeZ727DC' +
'6j04hnvQvv8e5DEr4tnL/EiODeXaalk8hChqhkHajyAe3tD43Tv+A27jdlehm8fTPlhpVWP7vntXC9vtE0Za2+Zkcj91PTBMcCm3' +
'2iqzKWBaihiAyYwZXw6oSQYQDznsz2MKsc4rwMLX4ypyBv06ely94xvW8mKxcES0e9OuAoLQ4oUziLoazrwj2AB4UNR4pVZnxGEt' +
'd8OZtwflO6jUO6wUp1erMK0ha3r2kAXel0q+EDR4OFeQcsqLRXldjXDLnPZBkF6ib+S22cNuqxFKwDbdKCXcG434ThbooveVZXtf' +
'+g1XA5srhyN7COk62Ksk4hmOCkV6UIRHeGIRrBmrGBQTrDVQU2wFBfPTZ9nZRyOWsPvhOORX/0m7PP3z06enhQRIJQtCiTjAGv8A' +
'yLeB9N7pT3bAGfyiuRdngP+XYZv7O6IM1uyrMPSdr/QEc4rohoypLOIxyxjKPISziH2cvKE+pBiCRxQgQyWk8Qx9FmcpLV/NaqcK' +
'qrILqCoHPIC1Y2eIUdNVxGQjYuJoo+FUJms4lcnaO+LdwXPjwUzWr4Fsy5ejJkpz/rEaqrncmqPEXGZtGxCfA9Gjotyw+oZl9dsA' +
'hV9+qcbU2OW/W9neLW9v0jcO+m1jv4927f129fCJo5CsIQTvOhcCQCCoIc9hNLn3zO5wLP727zR2n8INe3F2qr24eHn1+vJC3K8H' +
'dD5rPibWwdgYHNgQiU5PQSq+9NHRre6kbCVUJE9bIVMmD6VTqmhlNwrj1efPry60lxfa2WcQlRx+n2sXn2tnF5c8w+tisU9qzI7z' +
'1bAFlrqH2Nhqs1zDtsjwbnpR7H9+dfb503Nmp8hSh7AgdGj0QuNl5mH0a55nQCYouQ7nd/9oaKB7LsjXeUXmuAF2fRTTyKNk0Wde' +
'VdrT8y9OPz29NFmSJKG6BKkhNl8Q12NmQa5VZ6nkwZoU3s7DIPGW4G3CJIqPyyLCGks899ZwN+1i2EsSLM/juGJnR80luCmqxmjc' +
'5ySLg0sAOOn8wFpoH1vmZHQyMIdT22T5MCKI8jajGVstvnpTXE0gf6K73xQ9kAGgRa9drgxkjRs90W3HTQ3lWXWVYlIvSSwoM6hI' +
'v2AiNJlf1TLOkwKHqhAsCncqKxdY1PxtIejokdUH/h45bAtcF9HWbA6Zv/0wywEvwgTpa8igw61aOTjlqUKqgF2RKmD02izNUAid' +
'+czoTUvCNd2LKQGZ85xW9Hhl4FmCqKm4MIOCRKFj7tu1K4M1C6vC3ij7NPO94E1JosbYZvwgLKuO7eGoEPSzOc+33W/C6cy4jMWM' +
'kfStoc3AqIrzHqO+YVujdjEiHDVLEVcKtmZgfopNGIMh3mdlUWkp6sqtaoSWV54wt6zhTrnMm+dYUeSIKqNJSY8jlpjNfKCkBFG0' +
'PBOu5rHtnHAb1VmDNQiHirA4pzHGl4ximkDcI+CAga8vhumjpp8Fy0KiKgkVjPUVsluWHEUUF7ByhCnAGdhACs+y17DShJWz068d' +
'czA6fPQhjLcy+eL4rBq5/eSnldvzwdeKpPk3oaRQx2YXJz7MCWZ4LrjiT9AV/wBd8d/fP2e7LEbfH9Rwon8a/c8HL0f/MAcjR7Fs' +
'2a/OuRwG/qZO4mqXRJtDuzxhjiFvkurNId7tcsgq4lZmeR2jPQLh2cm+85YZ7X1H0LDP9RZA16FpBnP2LiB8BNL9SdccjTryVi/M' +
'TcX8JXpgWZHxTkxbXQjL7DfcFGUJ71KR8NbNG0xGSvNehn5EcwsMFAICXTsVGliRw4SuuR8tklQFzAOEcy3igQ9Nx7qsKYKy9SCI' +
'X+r0Q3nzCIpsGIK3HRsDhMQfow4a7q4OGmJu51oNEAY0FnkhBf3+IB1QXu1haqA8sTikZxzxpLXjJkXQwU+gBxqN7tckso2SN49t' +
'Ve+bfGstsbWvHXM82moB0kdHTeCjPn326enL1+faF6fPtPOrF8AtFLmncb11hghwXGCdJrtd3UzSUTxdgjDF/GqZL6y8Fawx6Fqm' +
'3ZEmkvXYY5BjxoN2G3TiJRyS+FVy0y7T4cNaJMKqFtAIf7VlqkKYUz9bwe0JlGEIMjyoCzCM439TfyHYxQthUj+DNzX3gXxZYiTQ' +
'8o0zEra9bY5MkFWcoXIpSL4T3dZIsCLlSVXw+n5hNpNR7WzKOH07SofkY8UhQlRklW9ZAw/ur5BhZILypLL6N2EYOea+3YUsPorl' +
'fImvOxDjt4bqJQaLiU0UYfImnNll3WVxP0f1KwAVi3c7vNiyU1yeWFwHlya+9x2w9/iVikx52VpjttVxqIVZIeyZOEseBNItDn1Y' +
'4t0ORg2HCeuWThN71zwBFIMWRy+yqiqu9tzpkcuv43ADmQBRsLEXZT4zPRUKsTDTYgpWeHHJcdY94jzhVlW5oibnpVnoyDpmf79W' +
'S15Wkhd05PujQmcmpIiu42bxvbwmRjKfxjaNMK+VC4zRQoTTBLYxMC3woQRpcQ/Mo0tyMUnPV/yJklWYXkWOPRmVknrUK2C6NhPv' +
'oQ88U8YMJkwZk206rDFQwWS34keTNJdrX+wybWEx5Wk+FaudUxn82n9fzxcXBieHlhMLIGre56k9htWLcjDkeglrrPC3OzK4Ll1X' +
'7g1ptDdF2hPEeHRN0V+QeyKLm4UHlYXkwR5g3JimpEiL1vIyzVxwzt4wIMMAQowLZlfFrmzw6APZ4CoZczAWVIzUNxf1zPs1tMu4' +
'bwxZNpbaxIoPZrjHOzHchRnvaGv4AA57qFi0wXPBis0AJnvcL1ixDT6U2x7LVD1/qmmXTSzbjfbG3HfJGJp2+8HsuFg7hQkaFxel' +
'FLcLWxXZLetcuGCO8L2WwRMVRaj5FekxWogbOKnf5+EyW1M/7MXU08v5WJgxCiR2WIUpWBtjM9Bgou2BbXAYy5zDBd2KHIbCUIzG' +
'wk+imHt2366wkKymMy7bUeW6R1T2bZvpiSAVp5wFKMWV4UrGNar+1zPvyIa/NepFVqqoD5RDqNMJ7veN/e0awareb9Q3xqrez4CJ' +
'TcHg3wjCL5hXCf6sKgQZwK5noA+EvzspBN8/2qYFO2DGitsWF3PxnmqXp89efnYqFIQyJe9U/+Ov/81/p51fvbq4vLjSvnj2hdQa' +
'snin1qg0IJaJdgwWsANUrSs6w/7+/cyrOlZBW/YiiB0QhBWwnodJRLVrGtAAiU9mR3c/ACu30Ig/NpvASSi2zclhAwkj/LO8VJq5' +
'lImYHckYjLDHyRhsTpAx7Mej3aiXnDwbKjSMZU7KpiKDdkd19WFlFUqH5/h83yQMqdA6OH4lN2gjrSOonQPb2J8MS9TOw+BkDtC8' +
'zOg3YS+lSZjFVUghXNrmExliJ6+FClMao69QAXgwTFxMZleeW+GdrUZus8CyiOoFnkW+3H5vcC80R/VCK1B2oCHD9xDUh3KdHF+C' +
'qRah1WiulU3ApwNirsU0qHDTC5/SLytCjv2tDGWPz1HUlcwOTlK+LWtA19ebyiVe55w8NMt+EhgARc2AbUwYXqzEy0Rk7ys+wuvr' +
'TWd9vemur2876+tCdih0NIACe2u/k0Rd8Lhtd1Sn0Fv8fpt/vy1+F6o4GGbvYGR8+WX3YMQ8FuSXW/blM/zyo53NaR4WSaH+FyRJ' +
'dbAPU+UX6m/Uf51Yo2lFEKOWYgL8E2tfKbYMfboulGKsRqEeCsBP9s3R9ECRoSGnS81Y5C2OIXFaMYJFTTSgYpgSBUWzgG5lgbXE' +
'y+o5VBJeV73rqnSrsKwreRXxIOltg0NhRX8b03no+Y497oPzbYuab4Jw/uaSJphyrt8u8cBvNj30D+6wemyze+gpLF414IU8LTdm' +
'7QJndWZgjNGvIHIMzQNesHyD9anPS5nb25KM8mynf+jZR0XS7tCzJUElSn7jeHbXOvymXPSbUuSUU4cX+Mqzvza0J/LnN4W4TK67' +
'cZ6Ym94pev27t84T87Z3CgneXNdxwcMfXPzBx9+9NSBfvNM6NePuEzMGcZEKau4xpMTG6909WntBZ+0FCFGt0zweAHvxJH9RioTr' +
'qrjDddsGhgF0IG99z/Xbe67fMQd2wa8PrWJxzSGckBtqfoZO0jFRYlysszWzynGB72ZOewWDGowhEKMxJRj4Y2QBHrsC26bryPNX' +
'6KAHe1srYiM3sDjMifjjjx8/Ef7E796dls6q8vWkXzZAmd04rSd5M6d5M0+qzZzWNgMpJG+6s5sSUXVqwhFwNx1Y1I7dITd7rFz7' +
'UDs14Sy4tzXflBaeAM5WWpgpLTwBfK20MKtpoeZc5eFhHBkmppQUjsqkcJyNy3PCMbGhG2ovCMs4wnwDpkJmaKhCQxGwaU8oRAMI' +
'tM5D1DAqsRKhJlnleaMLZ/ctd0xQj7mGAZGotvDmRINwAlmcR1ZpgYmDCIYChkY+VRyGk1Up2zS+2nSdZCWy+SUrWGH4fbstvog5' +
'2B+VU/pBU8Yt/INJ/bh7HzA4eWAI8ZtFhhiwwBAii1myEpn+coEaxn6AxJdqkj81rEhSDVeEA8FhNET1zMPYJK6IwBZ3rUEzu5Df' +
'Y+LSevdOq0vfpCyzqqbl9qByYHVTtcaGPRaxV1RmULB+sjqzrdYvz5+cvj7/HJk2euCOWCNKxSXxgquIQvAGFPCAhvI7EimRzqQN' +
'dOn+hXWoQiLCXSGYD/MnYUFRyHyVzUkxulplIZRrO1nBZQ0T2vQQANncEPbqgnDjO3aEHHGSSocYDhIPQCM6Z9F1oJPj3r58Pvry' +
'y678dat8uT368rPufv8wv4sxUKm8WvEXTzCPj3mCefyJNy4+glQJxp1FLknpJ5sWJ/HY788yjDz9/pEYe6EcwBI7XBVcEXFAi/Kj' +
'rEVwhiNxhCM4wRE/wFqEKa8jE86PPNFYViFBLVsQoGza2LfDR1Ba40giyqiYPRPBtGbEi/ZbbaGMdoHxr8X48MExD2yx5KwZR7RW' +
'6n0he18Ue08hjG+187T9Ns37Voo6vEKp/VS2nxbb5xF8Kx0s22+X5Q5YWUdUKXWxlF0si13MQr+uh1n77azcAxZ1eIVS+zPZ/qzY' +
'PthH1LQPCfNiZX8AFzotlCP0YqDBIMKlJbYHG3F4U6WeY9lzXOxZpJup3nztt4iGTZf65Pa43+ZPbCSInRJlaIXWHNlqGQvIYSSV' +
'/K7sLm8FYO06h9ysLCRq7M0ySIeLaVwZgkMaDOm8qRYQbtBDPB6aJsw0uokwnAINMB4JxEeJaJKEUHLuueLiRXaVLAOaOi1rf9Sd' +
'9CFkj7cmbS5JKofr8SC0DhjG6ixnDTOZv4Iokz6JWdiTL0LPnWp3v1vf/b229JZ56nNYTGBxHqOPYRgmmIYApr0lmXNopl1JE5Rj' +
'dYU8VpcSPnUM4VTDB4Xs2utoP3uFGnaXiuBC65C6ZC+m/t3vvs1ATZvAxLnF9ixL5kDQcKth3A0QDLGQQUoigijz/UsnlGTrJtJP' +
'pIyMLbwhnfK+ND4DWZk1ak/Zp5wSqAts6x5h6+h46h6xGnDzh2Z63DcP2sX8gJHrDIb97sjuq5YAVs/dYzWLabtSKjTlMo5sLkMN' +
'IUW100JWMoncHvxud7COUgRkF8ha8iK3hSIF80FWGoYG5ygs4/9SZLHQvD0GIfe4/VYLzVsHn7HabcfpoUZJDe8Wwv0TivsnBPwe' +
'lhJCNyzvYMxoLlhQCOaSD3cZFpPr4KiUPW6/RfLmZ1ErNK+Jz6mbMJ6BJqopqrmSBgZtlMEvSKRWV3Q9girKO4yp782hTxJF/u0l' +
'ieklvGmFJn4p1c1JwXnoBQmuBvEPtTgLzgovYMhQBMb8bUYzekWuaauG9KtOZWTDVLp6F5vq6uw06V22HMfWiZ7oU11vq95yquzV' +
'DecZhEw3lzQ990FpnD65fea2dByy3jZTuknPwiClQerguyaSbAvKcRjeKeHnMGe1cJ85ABxV1vtkOJqCbQTrB0jHSuxL+RLy8Fqc' +
'bE4YzVsprL5n5dmJS0AFWoq2x+PwweTg6xFIrvEJqNn3jx6JsF3qf9rl+cun55c1Hzp7OaEHQZFp3EJYn6cbM5F7LjoDIQZ8SWMS' +
'JD7YBjLmCT8a+LdtVF9hG25Mbq7e3LYk+cqzSxAQIBIwFGBh1zCCJmSgoQHcg1S6dULEqQyDI34XhmvlEoOfzpys/4W0ccTRgxdW' +
'C74ZWF68z8feg4TZBvz95wV4QfsdGmR6Gwf9ggbZJ+gJ2OY3P7z9lMn1xGxEqHuQdK/JVFt4AXDkICODpDXD/p8Bd37tJRkLBsck' +
'5FIuhiSfdKRmxxQG63sBPSORo2Nv+qF8+eehF8i3BRmZ51iH3pHa4qGqmYQgYmFwNY8pDVi/X3lfmxtDPt4aEy6qKhfrWUpB+IFF' +
'ZVa2QjhC4sgGgdLZk7/WZCPK4S6lcfiGXqW3PnWK6QbVUks/nBH/1I9WxCEd056oH2E5MGmWA0anFVdv0rUKHaKX6xn0UO5Q+f7E' +
'z2JnYI7VmjO69IJXBJJzsaIQbfN12Lw67Xy78mLFteZF2Crk+LVmzpDzYcuCxfSwtBiwFqT7/9EU3j+qm4ZVWeK+ElS7lC1ifvd7' +
'zP3GotfmaSWU2LXCwh2PEaQSeV3Pay1yKVYO1AtzYyzMW3CZLSYIQ80U4ToUxsztLQBulcS7THvlWLkLEwglXoY3HWvcXQiz3o40' +
'R1XQaQkJ8WG0D2tXbAE7z6pAFHO27TIm7mEFoqU5dGWlLWUkFTCgvu9FCTjaQ1yLzlVn4RtgKgX/wruxaR+082G0tox2v2a4XJBU' +
'N1zxaZex9UC4ZE/YsEAo9uDh1a0kkiD1K+mOhqS6kpPdBrvfuZKD3N9prDEkAYj5GXovL6wdTpDkH/EkbOepCocAeKjQvAX7keoh' +
'gEietA7GD7qhuWnnAYOrJLCKcGvBnnfM38ch3Luy/WEBEarbxQnkuu2q+YQLtK9eSzGYBXWuOji1XTBj3+jFRSQYg2d3v/iub5QK' +
'9Qql5n6YULVxdeerk6QE7VwO6wdG4jmeUyCzG8GpBqAUoWqVfchj5OZcb0xiMtX8MCHgCM/C5mqzGDRBATP8n0PisFDzUqrE2b13' +
'z6vwNGbwNGhYEc7LVG9ptvWNnwt4j+9/7FgP3v8yAMDeTmpAoAIDxYI7QEH5XNdRSXq8nJGWDTHy+P/Ng7Zevv0tsBtqIi0KJ4r0' +
'x9aE11+EQeroB/2+pndbqJHo6tFGuyTfuCsSeEZCgqSX0Nhb6Gp7wJGd+t4ycPQ52E7FvDl4/4QkFIbl6GvPdX2qlwfymm5Swa6a' +
'3jwMlGu2GYzfNkynBmnn+Hw2qLsZ97fCARw3gSUnAnLuO3g77eM/I5MxlQNSCLedxzMyh/Ujum/T98nIlj0XNv1A7PkF5DaJw+BP' +
't+f6f/6NbgicIE03CuYG4K+YKA6L0qexJWSLFDWebZGCRToAVgW6N3X3X3IDmqsbUHzdAIl32a29CZMbQQ9aveTGjPd4aQVUiwxz' +
'9eY27VHXHI86yQ1RKqjE/E0Tgqv7grB1cPiohgmyhNP+VgqlMPMY/3TMsV2mUYqQVIVhbpNZhuGBOfzTjqKGVgKZgh8GEDN4E/lh' +
'gobFbqi99IJviKFFXjJnAUuQ9cZQcynkQGOww6pW4Wbu18HN3Dc3xtw3bw3LrgMYjChw5sx9Mz0ybVsmQGARhSSvMGn/mQ2OC80g' +
'pK42a/RELvqUXQV9w7YP2EUwaSuU9G7kkdWv4B/BM27dObkCXXBrN9C3vQUC7B5Mum0cIHnykF1kIqIvSRx7Ydyap9g8X+Urg6si' +
'DMHzwns0AJ37LAll3+DrYx6MpubY6Bvoi1sEkPPN3W/juceihl2F61lMwOOKg00yz8AknVEsd3+YexAsG92nIdtAHG5IVZfBBUV8' +
'sRuAKJnXIp85AP8cgGhQBqI6WFAwOKMB+sYQQplDOOVdOCjZH9syjIw7qW5TmS2pEh8QDWN/H0FO77ZMFs66QtXtd5M5csLtdldv' +
'Bswa5rARMIcPmSUz3BwA0zi0fwJozLfrqmMejKsQmcwZRCZzBpEwfZYKbmTXg6O0m6My5kwYuzQgAHgQ9TCKw0UWuF5uJgxGeHe/' +
'BwsfCt5SmMWCJund90CQf0MCkJTmQV21FhRcRxTydQehmgFDEaAm4HHo7mCBJEFXuLjYFkrBTWghr0CMXNVLzNvezLzlonJUycX0' +
'hlla5HnV2AiaU2RJSxAUTOYtMI+v22OZoustbhs35Ggfqp2xLNDv5d4ydwzYWXVXmnpqFxtmOzHLYjIHS6pljHKqJ95Se0KC5VQL' +
'7v4w96n4BDgEM7GyYBMiB4twqsaNmPlk/uaz0K/DH7NVHf6YgdnNDKx2BsPaS2jBiZbZykz3ZqsaGdYsdlrDMUQWqDm+sxU/voDa' +
'++Zo1O1jkolF+z6hlhyZeroYj5/H/OGtd6SNvpBgx+BVE3tHg8NYlVyXcVHswdV5UkFJEJtBn7bws3VSuSP32+LiLPBQUKndJCgW' +
'bYlbdLoFbQ3rZdOt/V7soSIoj6mEgvK+I1YcnLu6sdcWC7+VD1BFdrMYrt4D6MAc2G383Tf3bXxhtY2+QeB/XQxxuVVaW0TN+2Qw' +
'r5ujPVYgaOkgcxtTktJLDG37KUS4haTHMDbLYCPkXc2WJnFd7ABMuFp91HrCf5Ciq/zV3Lfh+6hv9Rd6QwvmgW1wGLBtY9yXLHFN' +
'e1a1ZF9ue/GKnS233DVCBjOLHyzRg/xsoU+iBBHGF+Q7iIBcxiOUKwTBbNcLY/SkEAiGAQVgGYOHv2UZPLmtR5ItMeUNN/9N4DLI' +
'o6KCi8ccAeeTDWo3JUIXbwGxy+db8EBtK+k6aRSHS8kK5QXTvfy5imVo7LRGdnd/0sH63YNOjUgxb0AgnfuwTMOYS9iEIjqhiE/o' +
'VoRCGzHKASAUWsAo8H44NqzR0DD3R/U45WALSpGtgZMoPSBbcUqDvqt10KOxBzE1SkiFqlhlCCEaEPcM26VV3hnD0LiDsWWxP3Mw' +
'bOMbc3/CXliIZCjB/3cxHM1PgGZEdBOc0U5ohgo0Q7eiGVpBMxUsQ5uxjAoXeGlUClvVok1ohu6CZuiD0Eydbfh58m2G8V00DPnP' +
'o2uLzFs724ArvIu0GG5WHdi1+jGrC3VBN6bIV1Znoe/U2B7fhwLkMNr17AU2XMdayK7DnQArFxoLB+6wBsI4X94+rHw1hwYOpeaT' +
'AJY+dtQEJ+EucKKM8qEsnT0YGLY1aJQn2zt0P8nFkbYhycj8qYvu7w8S6Cx8CmliME055JGn2oLMIRFUDOEkkiQPfUMwV3YVfEkO' +
'vUQYc4KlXA7KxNwYRNgyqICMVd54gcvNw5I184HPX97QWUF5knpMgc0Kay2aLChLbs/TaLfBPnMW+vgupWoyhmYg5wMsWOmReeg7' +
'JD8v++7iYFGU0KrnAIo3KTJ5g8vBTgfBUqJnkuVg2yGofDZHBgyk7lPTKSifA7Ic3CseF+PcJqUv7G1hGz9c46K4AW4d27g8tLK4' +
'frtKqof1i7om/qpQP9dggVlsSVmVvyp3/r5Z81KXb7iwkMjjJoUjwdhe5nyUUsHyTjU/I4J8TTHdG7n7B8YoYxZO8BVKKVxS8oAQ' +
'M4nABY/9i0lUzYLu5p7To3KhrI1G4kz/ZweL2XA+rNIk4yaVij2w921JxBRk5HRC6WK/BmDG2+y5qkCgvJZgPuhcMSPiV8+A95PP' +
'ljmeFGp8mxE3Jqk3P8tihAsmEkMLBRnEV2mprXyC+1v9VGi4Sa25kyJKmF/cd6TZkbHNhyu974XZN4G3UEJ11UFZ7oP+gWCmGCSa' +
'EyZs+ECbNIgHUbuWRVuw+yGIYwdrX0EmtTDSG8EfkBP3UKvTLvMigJLgM//a3BI0JPrbAYB2sxKsHCq7GfKa1LIqRFrEsvtjPR/J' +
'JZ2nLWag3bNhiigzH5qT0lLsAHc8tLwafZ6Y17cGASN6Q/Np4NjD+/neelCTQel3sBJ8EMANa7WMwr6gbKH66N7ry6dB+fryadAB' +
'lU0jdVgL59JIdFt3Tb0NRwjZ9V/yD1uB86HThHfsJFVuZPjUHVYvdlllvNuQELUlKYnVOzgKgxSDRdIkjSkjPofsbaJY9BTyfqc3' +
'DdaNHKeBbaOhJTHqmzvpTTOGVxTEuxnYHeyOvnDD9u1uEjcjMV7GSOKOaQ+N/Of2+1GU6xXr9VhXH1ATfu9WsVivW+nxgfZku16y' +
'ovu+Mdjloq1i0/f3cHPAwjFzDszdwbWrszDRErLOYuJxM44tTnnSbaeel0tAHADWBOZNt9awlzjM9W4vyS3RUQKx2NhOYi42jhNk' +
'vn9iTeEHz7+HGdzNoSHlsppljsRx2SKcYINhrt0FZJ2YRXRdtPVuwWCOrBNzNJqaMnILi2NKuKhEcH5N6LBwAfBaNbi/5guXkHRg' +
'EIeNjghySJdOYt7kwVMxSuzKS+mXziCfyHA0hUfIf2gOIK4JF9EKzxOAvhiVFJbh34DXfaOQdh76794Vx53fSv7NTswh72qLkBIh' +
'LOdqyBJdrOJ569LoWeYIXbNw3qMO6dq4VsDVQoGOOYEyA8jIy1aiwBSz9oUlZrETW+kFeoCetvVi2gZ09IBe0lWcqZlRisuHfQ2G' +
'srNdDCR7lx1zWL61Ljsw9P4WJmAnKyI2sV1HYT9sFHwZ942euY+Z4Pn6KlBQXb8YXci2rN6Oi6fK1mGY9si47ICMuX+/Id9PtXRb' +
'xtDDpA/2lgNSXZp5HCYK668eFg7Fw2EFjI2eqYB5ocCHzRh8aAe7QsyBgX/LUGMeGMrrui3Y3mhDm73GRpUlVbCMBStjNWIAo2ce' +
'GOZB8+nf2aVAuN94EH164QVesAoTjNuSEmZ1CRegoS1hh9FYhdOMYEcX5NpKbsfQGCxAYNaZGclcjkVHM/zyVR8cjOTjrTGoN7Fb' +
'bJyZemHDj91sMblVBCMEWjOgBJ57C/runWlN2qi77LRmiw3cXOOp1WSNlwtfG51ICmUYsfuohnyayO6G09lig9fkpNBxRUS0O+/F' +
'lOa45NWYHYbH4hyg4rOtQHIELr3IYyJYKrCcf3mf8xw4agg9UlzpDsasLB3Ug85ssQErz9JR+IBtUkFdNT618wUdyRUdIeHxY6xa' +
'LXMgG87bHTc0K5YFQFwFeVwoNFYlMVgBheBXEeL50yBUU5EPm0W2w86C2kbPKgQymy3tZuH9LLLhPEU2GBoa6q+BKs6ZLe2KML9G' +
'8K2ayVSqmEOjeiyai1s1PZRF/w88t03isdnyfrP68tI0M0D3MjrB3W895HSYKbJ0UmyOdFJVsYJXfWzeGhD2ZH8X+9DqUrFoJ3ux' +
'WCm+RgedVmwSLCeQJ//dcCLiJtP0uEFqFGMUYd76ZMp+1smRYvMG/2Ulh1P+ewc7T2V5DIzvuH8P9eQtWi3e/Lt3w/bxiEcx45Z6' +
'EKg1+w6NJKmHxjZgTKla45R0dds1RBNpk1uespLGYGyoI0LZ+k4k24Pnfh/ArmlKQ24tdLbKrlFE9Em4DKca8a/BbjSe88hazAED' +
'YqW4LGXlfEUguOCceFKIxJqrAfR1HaBj8OlGK8YF8X0vWDprMz1y1ib8VOwMwByJlzgRZklrM91jBRHepw3m9XBO/WuYIc//yB0D' +
'0KjWheQcC1A+q0nH+TJp8xVdkoIAoBYYLMs2xvtgIy2GaA4xoRgMewpJF4uG0TmMiPKQN3RcLzureADjwRMVrf50tMMhEku/NmP4' +
'/wd4gOSQbw2M/WFhsoNR15STbZyrbdoPGykEPIVGwSm+LYZdfHnvHCq29KORMdmHnFrqBCwbssSzCfTHpRn8mEUtiWx5h4WoPYuN' +
'szY3PT6tdsc6AHN2bXHrrM3b/DUG/j7MZb1zkrGQUOhEvwPGYrNmPgRlemfUudpCaWoPgEtrpzgEi42xKMUcWGx6YxBGLm57B5NG' +
'pfWWM7gPS1+nsJ/k6/YAN/rBh89jOGHz2G9WvoNNOfBWoUZCLabgEAC6cES1BbJwscVsCXs3bIP9O1SJvMVyZxqvUhbUy5XjXrBx' +
'rNQYT4xaQKtp3aqUbDYCWSzvpeXY3Afj7WJszMeM1xi4/sgsZxisXYvJfEUgiGnCgrhf72Sso249l/a21mhsibpkRFFqGpAHHCG7' +
'ScA/mFjDPqm1PVgsJqTOx1SoSR9oeyAzX2DiC+9ocrgupr1gQeWctbc36UBa4YGhrWMIYfxn9ok1hJjWB4Wkwt6itWbMp3p+pEEC' +
'BKNbx3nSMvZbTXBd4k53rfn+x1gw7ObeW1BvqZZ092HU7SqvHpo2VXWXPcCSVvktqNt7Za29aKm2Br7s19fIW1NrQNgdo9zH/ZYf' +
'iwEY2Nx3kHsDtDxA+4IPCHlwD91LkwhNCOcQCzn1iCfoWE73ylQHQAmy5Hv+3W/WXkBkdEPONzDN1Ztb1MZ8gP/xsN6OVjW3T27M' +
'lHse3+N4fB+FhpTZGAkbRtRU3Xeb3PWalLZW/0HuvhbmJ5uMd/HL285p4XQkVV07HfvhQ8vJyXEbh1l4sXXIqKi7Ba/t29542LnK' +
'abUh+F2iTpFwnbxLJDxFYZYQlLoC4Cm8RcGLHDZuiDM93H6kHrBz4yJZjAYvsBx46pLbnrXfZwYIBj6xsJ8L6m0k8JM0vvseWSd2' +
'oJqGb+U9KWpSXPkmC+4t457k6+2r5NBzL6AkluQQ6l/hwAwV0yO/1nwbA0S0DytfzVFBvu5XaZe8cg2L4S+3iGYLpprjCnLtWQwB' +
'TiofRvn7R2V7LPw2qtTZ9rq+pUrv9xrEVCSpE2o12z5u5cyqQvPcIAu9l3tj+IsRJw9whGr6nWVG4iIo1oXAqGl6aOKCHPBm0VFa' +
'aRuZrFnY1HCNwcv9AbiYZrpnATPHfbKr1xwz5VmHufpFHUODYAfSi+blMWWV6i5GYgi7VvJrL4dDjdKY/2OuQ5dlfQl9P7zRlVCF' +
'W4Nf7N9rmlYf+eIDbdOG9yw1zGRjwN9bo2X1a+ycMEf7WERCfoA0Qe7/7iPYStZsQaF1bj8QGv3ud/PMx7gGhGFkJr2EKE1ESzIC' +
'VPyaaD/8xS+1Bbn7XTInGoEsZsQlPNcX0EL+Ci2yJUsEoRKIjKJhQARY5s8cYIzL6O63KRFuhveEiC+QQFyfZNQK/yIhyWYh3fei' +
'GuJHXZ2I1G1KpFrHYLOJE5mQwUGwIuD1DZAl0hOR+I1ekMZcE9VqE2LXGxGz2rz2nSjptAam3Y1IKYaVCutRvcFqLg02ogSFVw+S' +
'uEQNR2O8O0MRmZueZJuuSbtz7cOG9OShYO/q7H5zXeCPMbktnJhtZ4ZDCq7TFuWMzB2h7OiKxG6+oxGw5k4L/0G2HMqiuTdI4ftF' +
'YVU9n1+cOuf0scH27kvfN3pRwqL9FpY1AXsB/GKXLv3ipw+2CawKffZL+ooPHvhwhBs0rBm4Lb48bNxNYeyU/aXrmZrYnYXn9OZv' +
'HHMM9HIFv9t2NzI35bEUMUkHW3jowTt4CBhjDx8aTOxDuGn1CA1H9/Vfe5KC/NrfGcnBjfwBUg8hbUoCEDclAbhwJ0FV4JQExEkC' +
'r8N9VPYG3fxo1/pEFVBeEpB2B6F5VMR7yodSMzn66zY1093azPtGSUndmkc0Jf4u2GuA2Mv+k2Cvis2YmGsCQV+3KTh2i+J3D7xu' +
'V8Y/NFpqcPeHNQV958LP0kwJxr0lV0xzCGHLqlPPV9XxPJgwuAAVSZhCCL4Fo0wwevU9ofg+MBBf8XAOeZbselELc8hUroe8GEbx' +
'W2BHRjWMsSKuV5GCDP9XU3GLgVoFgvY62rUXrCBZfFdbgD0whnQjQZjHNbreoiT5cs82PtuzSxk4zKFtFL+QDf+yz07vdYMGRXFc' +
'rZQpOrdyDcij8jJdL0tOR1AY+hax6ZUkATKtV929rnfVopfLWVcHKZn6smOOStrM2l7fs55lLgPZLazu6uGrO2hcXA44qy36qQGk' +
'xla0QqstGiRWVu/mQ0fSGqZcC6KrbWvPWSs11x0mK8hAICyyFWDWO/JdhgnI1GRkldyXPPFXMYBc827ug5Mmj2pjDe7dMu698wF7' +
'0wz5gtJMG3bnoG9YlXA6acP2KIUhkEj9fqQ77McnF5cvTrWnz7549vJ0KtSmQmAfgGcTOBLnAXBymQfGzPGUvXG9a7jRt+wMBi77' +
'gEUdNi6qID3dbSrZPqR2VxbV3QLzvDDIw61x1+zvV8neSbv5CLjbl1xJCKcGQnvLFpBnzlUvQZARQwr1hGUe1SCvLVvwLRnLagPv' +
'LU34/22vtTS/ydbRvwCapy4i5JKF31uy6HuW0WJpzPaWsOwYrtzoG48f81aUG0dG7NScYsJfBhA7JQquFZzVxfwcKzE/kXgFt2DN' +
'0Uq5R7QT7QqYvIk21a7aWkdrWSKXMQ5/b9Dv42sJux9/XITcE8scyixdn6DI5ymUJdNiZi6Un1MSwBgKmSPfvStOs62daFwaw967' +
't0bPQotCe9Lh72ALtKkmQU+sp+vTjg3k6aAh1QovyFJMQzbdcYfL9/I0kDhzmSAFQiFiCE+GfHPbNHHQqU8xsxdJ734LCJtnxK0X' +
'3Co3tN6VhxUyEJrDUa+w9Pa4v6stUCU/UhctS22ba5TUZq2DftvA+PTN1DS/kUViNgxMuu022aYZVBupWl+DqZpdRSHjpkg7lcYK' +
'THFZwfghS1dYrd7EGIKwfDh5cGjP2vuDJNzOQ1Fnhdoyo3GM93tjMjt2WiFpmDiI1eUvc1/bZ6aYZX8F5+vrGm0ypPF7W2KTb4BL' +
'vgEm+abII5dHwiIRQBtKpPVClMaeOerdYKSvbk1gyBsPDvJ+qWp+lm7UOGp4NQ0HhnUwNswDGyKp3ZQDqQljolIgNW67NVJtzh+k' +
'IRzeE1FFgNpo2Lnq3ngdFp3AaI37MHsI1Wi0LFwJ2xzBL3TL28LoNoQC4JnJtgEk3kHhzevwhsZO7WUSk2BJ3fNvMy+KqNtqN1xN' +
's/DmRXjtBUuOOkWjOdKMfLiXwcA5FdFYwNT5O/D7QWopjGNQFSUg1E8MJdMDxmCq+r3urNsp4xdr8iAEs00XNP4QpX8DdkbEwiMI' +
'3YNYis4uo9GPuBIA9vbrsP8O6AyPP+jmNEer0BE6FNex8lQrXqW2vON5smgoTrxYlBbAI1vhOiaAnrXQDK1psmahe6R2cR4mKclD' +
'CuTdclLi3TvQgH38cZ1KUQ4JaIYjxxzgoOIs0LUpH4WgnYi3Pg2WTg0yLh+WNo7jpEThaCeaqtWRVI142rTZGpxiP/AD3BRENjuV' +
'Rt2O0g3EuFWKVaGZDIX+Ec8sejRSpifoN20AnWYUiSED991gSyFEI6W7LYvvfgtBx7i0yw21JJzFVCOgyaZ3/0A+7Fq7z0KHY33g' +
'SCa1xMRke2jwLRYrFRnW1T0mFjtSFWBjXL3yRu3OQBzRSemIPqqX4zZRHUUpAmTb+f3Sy8kLERLapddkCRAuzYBVYqR5txQpw48l' +
'Q6xhwSCkJgz8/tCwB/1SRLTiFk4sd7hocHu07CpZ+MCYMjL04D0x1QSJlAKJlHpHln2YqjQSfiNO6u1ZNrNb3V0XJjUAKWl3wLY7' +
'NzoVb+p0p4Vqk0q1yXirQWWd3+PQHN0fl6YvTaDqxgL+2vtdAfaQ+LYD9uP50BoKNN5UP8kw9tud8XjLKPj3n9A8AxPh8YP+wMCr' +
'YEoOCJZCUkyQO0VxGKScxtLmHkio6Vq7Dn1m/3car9HKXHvtpXe/Cbxtp7uYj3sVrum659LegsZxyCx1SJJ419T8hsTXXnLmHjkP' +
'Q9uWDWj7IE/tMOqagzoabSveFsEof6pcI/chKszzgFG5xh/KDCIjXfCaqd2ALMKU21mEfC6LPpNFZhL6x4U42fD10mlNJl1r1OGl' +
'u0N8TEK/Lrb1zq5kYOxq1ai09++7S/f7w0Fd9qttWTYSmoI1JeTdbH21bxx8rWj14eXFYpHQ1OmJQQzGPwVjj6vH/rIMah+yo/wc' +
'hqA8E76bW/Y0i0xWo3hx1ujDIJMASLDNQZ3LlArQhdUbGftft38CYAdrMcSGw+FOxtPqGL4uXYczp384O5JTP5yVrsQZcZKVR333' +
'NFh2Z50W3ox7snwhIu1s44ih50rxGeGoW5vdOs0TyikuqDAcljyz6nNMbIxZSYE9I11hAmDL2+FgazJJ0m9MJkkenCsuN46xKu4Z' +
'/DYpx2GtFuwVS35I7sjxvbkjzeEHuVK8b0ww/tnnT+uzi2Pwdt95+/7w0Vf6JoJudEPfRD6ZUXhaiVerCPTBuqG/8XyfPyYQspA/' +
'w37yRwwaFmRr8chbwGfd0DHW8i1/ybWeszTIf0TzNP/hzcP8R0DWVCnnRYlu6NGKJLLrFQGNHz5D7PSbmET8kdeFxxmJE71GbOe5' +
'7bca9b/y3K+dpjz3nstDa0h9Sxa5JKWfZS5Tt1DfZOtoJrDp3IGeCeY30d4mekk3acfqY3zYPkiq/wxvBayHy46a97MwSCmYHby8' +
'+zdfnD/X9C4kK/e7uqb98Be/0TQuBGfai03UNtPweQhs7FUKUQxaepT2nlzq7a6+p3dZp81FtJ+9EmNYNY2dY4VVtMef1mTzWVQ/' +
'EQYshXkwnEM9P2+IjU1tjVcXIFZoAF4mXV0jEIQjET1JECyUTUSUVVhMDpiFAot1+tpb0xaFVB/UbfOyAnKLO7DRu/iBF5LwVii1' +
'JGv6gotK4ixZ6UKiof/wt3+nPbm4utIuP7/6DDfv4uXTU03vQrGrlCxpV8fX7M2TMEnOwixIu63CTyaTxZb0Kfv3/Epvs1IvvMAL' +
'Ayx33D/RtS5vTHnf1bU//vp/+r/1qa5zcctUa+mfnF6da3oX5ySHAQpYasKB6bYQ6o6dF58/f/3s59Dpz5+ff3H+/ISVhbkNekMx' +
'GmxbrKU4ioVlwrfH/ZOW/sO//aWmdwEnvyRrnngIVDp9Axf7KqURkEwarD5Uak91Xd0mc+6TJHnuJQDXy6VPW/oqTHVW+9ix+oVN' +
'bQBq/PZ6zzbHNYCc3Abz03nqXVPYhJYw9IAMlvCCqkGSiCyXC3JnaL0PZOu155KpZgGvwVI6JKEfGlq2JphGDF8FkMQ3izC0RXD3' +
'u2vqC6G11e/3uxp6B3ybkTiFPBGQbAZqXWbJSmvluSLWYZxya4fvaIwG5qKZGGzDXa5uI5i8UyNzMiNxWwgCqW8KrKksb0xhl1r6' +
'ynNdGsgUHLVlxVbceOlqTmI30Y35KvTm9CKiwU41+RR1o7LOx9ZODaxJcFtXewj7VHl95Ex2apXE69pWd6tNg5gsqasbOZzQxEzC' +
'NS2E4OL6eW1m8gpw1RQ7gFO5A+LJUU8jsikMhc0GEXJljl2BbbQvnn1xcaW3eQ9TrWaLpKZF9F+LYX503wx7QftqY7hCgE54R7zv' +
'UoFXMBTVG9BbOkrHaxI1bApUvvLDtKtP9e5M6ey/hJ/sBtPet81vQi9o6e/0PIJE4i0fOw5UeELiKy8PJZG/chJP+s3zvQY6xfSC' +
'gMafvX7xfNsY5arwsepHrnetIRw6H0FTcXijd6uoi18qiRcsfYrou6t/dKx3H+WuWk2V9GmxEwDMj47Zjqhrc7TnetfHelttszK8' +
'GYk/Oi6/BJz90TGrr/6VdslyqfV2OY43ZBtx1GWcrzzfjSk3AFXmVA2FB1HX8jwUj6Gpr7yvixakmsZf1xx2lxJXNx4/npnw1L6/' +
'gsQOUIf/YMrC+ha+zWh8e0V9Ok/DuKWbYrH0duGKy5WeeNcpN+wMqK+9WSMJJ5ShihVwPX4jrlu8F96zOzen8WsuXfZxj/3zgmxa' +
'7XoqstLIjMzfLFHoLJhVulmRLEmpe6L76FbaWwqTr4O+S5cGjxRicAdQ0F83FOz3Z4PFwuDSsbYkMCWDwgeR0PRVHEY0Tm9beq83' +
'X5F4SXVDocZ5lTP8IukhpaEqBMSUuLe6UagJNEy/VDualwjdSoUT/eri+evTx/q0cURiib1FyydJesU+Xq3Cm+CxI5p8Frh0w89B' +
'uVShjIJHI+fq1fnZs9PnV1+pJb6WF9h9i5lEsAZMhdx+QC0XHMKgJjw8pOLac7He2nMr1bx5WFpr05uHQblY5UJOwDUgjNPaYdD0' +
'NE1jb5alSFN4pCc47XPhCJjbAuPqdS2ggl2q6V2xuvJunAKxHiGlrtxnwBc7Csx4URn9CQFTBPqWyDvCIqzRwwgUL9jGV5HAVoDJ' +
'nQjMQtSRnehhoHOqvFn08Mnzz392US982OtoL8GMgcYLL9GYTcM6hLjjqjYNiVm6nhFvE7Kg5OBE+R9ocohmpMkbL0jQMZLFOkW3' +
'SBqkMUQES8MIfmwyTK0GrpX+ipjQt2TfozDx4OEFDbJ6s0mQIpcTSud3gZCqOV/u2fxUQRngX4Ak80PihpmM6YyOz2JmAdEWxNsQ' +
'bZ7FkAFg26CnaO0Ba5WGArG7/JsB6XikrjgAIztYtDh3/Id1pTIZlzyuTUIOnGUSkTl4beWAFTtJdJJEUPoJYGEvWJ75gEPRILU9' +
'Fdp3uSi3Tgtdk2NzRb3lKj3ut09icxamabjuWf3pZ52+yeIESL8ade0gvbLn0yQ3P7x1oMpkwrBiQovv98eHqiEsE8zAvn7ihzds' +
'V/EGYlcndZEQbEkbUyCRnfkqTGhQIKgPhe9ukqCdLAM5tKigmzSma8z/nLAtYwnLSZJQzfcg16fmk9swSzXfW0dcd7F12fV2zf0g' +
'oMioBa3DD2pTrq5Rv+ZbW+XFItCa1bbOiQLZ9uPd2waDiYc1DDXuaTRZUZru3GBhaSH6Mp1D5m9AUlEMub0hsox3933sgd1qTNZw' +
'ltGM3Qs8lhr2myxIGb5i+I0d2hak+44huQJ77YOV13XYVnAZ2MVCygW6xmMNdArVYppEXkziewCIjXNG4p1mujsQucTzb0FI+0HN' +
'xjRwafyK735rh91nRVFk2y5croyV402h4Gjn1rxgEZZawz3RgVN8eS0krJ+EMcML8xWdv4lCL0gZwyh4SpLAXVz6eu8geguSAOTX' +
'rF/C0ZFuQMEzREBI/gP2uX96PURSD2l4x3ZxxL0km5VWLVHR51FpIbjYU//zEOxjAiLWq1CpKGmUK14o02YCSF1rre++33hrMq2u' +
'OmhUuShTh9F5QVbotFK8ttvyRmPHIoV8mMJ1CjI8sAiIUQlNEjrVkrvfgzgOrIG+ufteoxsvSdk3jFQKpmf3HFYUiUTe/M19B6s0' +
'wCPH+lEIlCTQaaXZ43talcOtQgQ7Rw077e6+EzUAsBv49xrGVCdCt5jkFAWvJCX+ijzWp0XJu64x4QCMHYS01/S7x0KC8QB5+8yb' +
'rzBaP0pWdpyJS5N57fKehcHCW2Zg+0tAC6JJxQIsJVJ9a7rBrxhFBHYjIf414eKcFnjbgDbExMnShA0dKvPrDU5YpRDMA1JHdKv1' +
'pSAIENu9U0zJrBlVCVDfAeelZFaPR7FxQzbANOTukjaTuYzYy6kHLF5YemjtBOSM//Qff5FrcTjSaVVO0AmoNaAolzyWzsJe7UH4' +
'y99qaRzOSaxPRfUXF08vsI0rdWA7TRmyi6XNU8bPiHBQxQG/mid8dvHi/O5fnV4qM5/qP/wv/6f25xefnl5qL09r55k3fO+AG4e5' +
'Cm9SuK1z6SfUEZfL0ez4FCMj0aO92bHm8IxVAMpHs+PX4beZ+BBlPobF5s5FpvbHX//iP/3x13/zPUwPm8nTFu/NV+RNTNYJ1J0K' +
'O2phhb8nkxozA120xzd4hCaKpFpCNdCUxIaWwhDwXZT5/NbIlsSELndT88GRm9bgIZDQ4twAf4EOR2/SAMquGpAStMJFvhhsiHwD' +
'kjSBXI5mxwK/QEFTu8rwZY5WOMrJXILjoYgmYKxxGJE1lPVSGiRaTMCT/4df/TveDtQ6mh2PROgjYP3XGtiI3P3D3d+HbPGVsO5H' +
's2PgnYiGpPS3GQ1C6TUKhQ0NXBiFYu3u91oarglzNY9oQtzQlDTC/6/h5gyUd7j8ECqKI/5fcl0hUxJOtYFGtKF6beF8LqD+ORgF' +
'odzhj7/+X7/H9zMf+vOIlmbIkIANegzMzZSvzNHsGN4Cs5ukBCcIKbKzBOQU0CYXSeEHGE2S725pT7VWEEI49/+3yT/++n/4K+0s' +
'BN07ajK/IN95WKatUfQK/PFbruFqzcKAzkNcL1gPmA1aYBIBjloU3/0+ij2iMWt7FwuNtVUY89lCXagnuL5lfPd96iXaH3/9P/63' +
'WKDE+OFWvWR7MsItGfUFFCXy0B6Wtm3SZxv1Anx7MljihHjZifYFmqEGBJ042O6z6McgKQO/jgRkPCBODBMOJCBJgnzN/DUuDwm1' +
'JIso8I8JzbQ1AeKUjUDuXJG+1a7B7RUAEQVH4DJPA+R3TZSH1EnN0JOVSzsAnFBeArQxiXwP8hNMVdlXqPkZsAhzkGgBpaxIbuar' +
'MExQq9mCyxklNyRzvZBxe4qMprVWJTXtE/bvVGdJkXCoOe/jpHGGt5PkVCWfysn9XKc+J57mejHo2jlGxMSIjAQD0ZogHg+R2Ui0' +
'a+IxFj+KBSe/R2JMvQBBATnfL+wca8RMbS1ZhdFrMlPETjKPF/8iyr57p74hwZviG5BWJmqDoKXABtMwoHWdn9h2fzqyB0bdN8vq' +
'T/cnQ8O0xoaexh5BbaFhMoahFhQk13+1CiMOGjF14RCtiEY0P/wGgCqUDFaIkt9DXDhcN42CdxCG/wVh5roEIqALeh0iiJTBI99d' +
'pOywb2gWzjg2nMxDf+VhYGHONK6V3nCLcJ0GB7Zhj20DvIzVefcnWydeljseVsedy0Iaxy6FZTh+RiACDAqxEcuGQflsaKyxFVSH' +
'D84fdv+hw6/sm5C3G1yIbNSLw4oSLbZd9SqBV+eXnzy70loDLfHDFGcBRqTtalE4UaczlIp/A6bfP/zl/ywmrMn+WmGmzQGHZ2sN' +
'7hhDItd2sQK0hmukvuV3BIcN+PJNCDfu6/KKM6IHLvaM+MysZg53Owp5wwxc13m0kSkfwB7D1xJD5wvo0oTfvSHTXYgVNcA17g0E' +
'LaiRNCZcFIH3FBuVKYw4X11efPLs+fnPzy6eX1xeOV8xI9nFQjekoxY+jReE6l8fPsLzmGTrkBELuBNon4S7/ffhFGcKG+nf/SNK' +
'va9J7N19f029RLv2rmEWoKiBeaNs06d0DUAAO8mDu7qh1kpIQAm4ITIVBbatBVkwxzwus5hbH+XqGAb2V9l6TeLbFlPFo67KESfi' +
'RDx85X0tdQ6orhF6GU15C1qrgtSQa2J4ybcgZJgyHZoBaHIq3QDBB3AqnQHnoRckU/xriEhfwO1MSxydgVLEqdS2z2iSPodXxnbx' +
'Ylu0StI0Tqbw93WYEr/VNqCJKfy5ArtGUQ5egBHjVPLl4s27d32scwbWbcXP+Ordu/571TXVhWhlsG8ff5zeRjRcaOwn3ADh7Bs6' +
'T/X2CXs1ffteMJo4e8dLPvECL6Ut1yzP6ESxO2B66GoZwzIODg7aU0thX9PESUjgpd539Dkfe8s18YPkcnGRZLHPo5ZrEqFYTd69' +
'c80s4sisusvM+B62Gv4gv+mafNfb796dfXZ6efVV/2sBAPA3L4TA0H737urLi8unWIw1h9ChLga8aJ8oRhfFdcDP7WmfVWeQFCnw' +
'ozQlIagtTbtks0WYitia1qx73gZbcfivnRty1TbzKIfG09evL589+fz1+c+fPb0yY+pmc8VyLTHQcpqvddJtYSUwo8YQf9p7o89b' +
'Q0guTQ2Bunml8iJytSTkI0w0gH3+TYF55SIuKyUEnvG9ZIv4hKMeKKQLg9DH8AsTXQvEpOqH4aMixtCld/S1l3gzn4JBWeK0JE6z' +
'vz4RuPzq+cXrqynEGBUKe9DXe0dqzUNQ1ysm7IqXU5KtnQo6zbW5YJ6ZT5SFTeJzbemud62Yrz1OsrWasR4vi2vg2qZ488Zwg/Br' +
'kt3A0ohVs5S0LATiA0iDArGY8Fqj6yi91VWPlTXxgsbxzbI0DYM87gQUrmkaXuuFMlssMM5wJjD+fC7SokDvtryu1S52qGzrURKR' +
'QFiv8d7JNUlJ/JGGvTAJp/MR8CAfHf/T//Wvj/agimpsV9sICOdKJnm15Zj9XfELe/fy4osLRnM9531Wu25oFGylPjo+C9dgWYBe' +
'zsjdokeCxThxNwRL43DnJpNs9tHxa+aDyUUlriQkuK60bmn4yOuWOY7Dm9pV/uEv/iCaKuwbcd3zaxqkIJoEK7OWPvdRJSLPUfut' +
'FkY04Ojh4prGPrlt6QwKdcNT8qtyuCZRRAP3DOxsWtCJ/IoIQP0KxXObPsWokHsNN58SAMIyOXOic+NzqWTgou9019MjTdKajs49' +
'lktM1ccCTPCDo3eTbM0VeJIcZy+5G4vBxAzsXVSyyGXUcOK04KNA7xDxSvxGlH7czy9E7o7wi/9D07vCuUOtLLS3f/z1L/93cCko' +
'NASiQWWq6qmek+Aa+MTac82MGj+yhpOPNGbgwn/UgOLRHmsqB+rdTvsDz3rdMayDmbpW5ysv+uj4h1/9tXb6+tkXF6IpJiLeEVsx' +
'hAFI4rq431zOJPXncttzVWC2BqeRmIPNjh0iOvnPsj6QVbzFH3717/hbJEfAdUgwYhwUfvGXWg4JXQ501Z5/ItwDoFW23I1qTBzE' +
'ydlSSwVDafRbNm70wRumyBaCGXPe7E5YkGl2ONy0VLyHZDiWS3YhI3jRGkzDv+h5s9T10h2RFxStb1M/ZB8Lvlw//OoX//Qff6Er' +
'dbcgtksahGtK4jq8pnb/wddJzExcjPKyutTfcfouODjVzR6k4UuMNuyWPQr/+Ou/+Ss9r77NJnUz9zNv2/yhgQ+evksB4RWnL8BE' +
'vTBhkduHtZ9cKjIfVC7hWRqA82z5NW9FJBracjmj+QcTDjHhYJgLuZgUnjChEcxDtayM5k7NsWX4X28DT4F7sUlbuu3KnVRCFkVz' +
'Yzw2rL5tWGZ/ZAjMiA/IjxqWYe6DxbzRNxbET6jBIi/xqJmczt/raKE2v/u96y1RzLP2ljFTyGh3v9UqlmiI9aeKTNb7DixcfCgs' +
'Q1GuveUWs1HoAJcXzDGENay3bEO1IhC+UmSFU+mjUzDsYviXKSfhFpHSM7YriYGrn0j6guZySRA2XdMYBWYsBpgOzN9eR3NpFLLc' +
'30ykuof8yx5lkD6Vag5D0VVQ1PAkylIhk6CKrWK6iGmyOl2kkqc8W8EJ3G52ymQoRe25hjYxTtEyJqeQ8D516hj2Qy3OgitQvONb' +
'J2LNiZfP84rQziZy+oca8wx2NtEnYYwFmEShXVKcIIwdMkcAoVPQc+tnJ6A3uRZoJ8GyyoqX7xhpfs2v+AJvXXLFUWTnIOx7XC/s' +
'o4H7OvaIf5kFwmEepFmfMgNCJR2VIsQGyJdSdi5/54e80IXjccwVRf6tmITSySUT6KLrNe8MdNv+Kky0FqgDsqiNyjKCCYBoXANn' +
'KCOiceIladGM8n2NvkPI/0Gdw9Q2w6L8/4BvRyPIsiZIkrb0P/76r/63huPJTuaPtZzEuXVbW40KT3StJbU206pdTVt4Hqs6RLw2' +
'JVAZeGnVQZYCWPDTO3ZsCWAo7Lj7vWYLJwWQvsceR6KdPfEd1Q90rQhG2K5V4K4EdSVwQ1cHKTsHy0LqpeD1C2qeVKa4VUbs4B6K' +
'WcqLuQZAq+BZA5yPGsCsBsR2A58ffvXvtVeCduAGnbBYoIRRjBekGOGx3i5L6ch6l11swg/Ka6RbHEFa186ziKKUWQDVKCYSM7IQ' +
'TmlM+LSKo2aEzYchtGu0YAV/m9LIUfMNHAfws2GWtmD/4DluH2ry2UHVBybRAC1Rjkrwhrv7nRvy2FYVSNpBZwJjC9MVjeXgzIUX' +
'uOgNVMgjJmTBjx9HOWnnLVpY+RjSCRchFN8Lh6mEam+ZANMPeeAICNnuQTTcfMTwsQT+uoS0FnxFcV2pI3h/yAUtOyJsjmXvORe5' +
'uvYBqPVv/qpyOOQ2sYMA6lcUS+4JsINHSa1kay1k1DSgIUaUopFCvOY4CkCUFxeqwqhAhqOqXwq2Sh9BxAyx0CVk15DxGN/SKyuy' +
'azqBgod1HXhS+dMksQYyMnTRAYuPFA3kQSytHB1eyimWKhVicQZTn94r5A+vsZyem1Zmsx0qSdoXyeVkeW+VdbLMK3hBlN2vfwBg' +
'wZJ5Rb7t91bl5fKKUUyvPXpzb0VeroGB4V9NxFAyQYHdn8D/2VlJlo2ew2za98Sc4COvKcV53XY9EHDkhZtZiq2TS8Y5Q5xks2IR' +
'bgKrPb3QhNwbiZmr8895Te309eenz7VPnp2dap9+fnr59PTpBW+Nzeqa+BkFepn/jnwyp6vQd2ns6C/DtcqDtejGnGrPaShDxfFJ' +
'l6QY/147u3x2eqmdM1NcvYaHZBsCTtWGNRwbljkaGVK3masvt3KS0itP2ANxn5zGFb08f3nx4vz08p5VfflFUTqoRmu4RzJopuHn' +
'UUTjM8lEFddZis/qV/saTM/UJd++znjvX50+/wLMnS9enO+60A9l2dHRXkP+FEiHaRGLG2A4CFQgiTDsrOAOAMGnMlol5xNqduX8' +
'Z2fPP38mNuWkaVfOr65OtdO7f3X3LwHY/+UFRMPVvgB38gI8b3H/L5/y+tAxUEYRsp+ySckzcDQ7ZgajZRlyvfxYSGnxa1kS3D45' +
'msXcHtPQGu1xihIFLRf9KjIFlPJAyJY1mO+kuBkxsHGmnk+rJPOZbZXt1sIcUgXFDSuBaGn9VeT3J4DMHbxAOQlScMqo23nkSofD' +
'vjEeN1qlKTc9Fw+2tYSmguZVRYoMGhfhPANqTHtvjPslFhCD8xWpFURdHzKhCqx/8G0NBDb8avMZzPwsLklE+FbXjV2hsZhFQJWg' +
'EllZqiSYsqo8imbdEknRboGJOXxU1Fe+V5kVYYnz0pu/aT1gPRjSFsuC+J3HZbLFJcOI5ad3/8js+9YUzdTEfWlrRLPGmk/TmCTt' +
'x/IYPGAIAoJq5te4PI3LK2iOevmDtOmt5WsPGy0mz+7++umzTy+0p+fai2efXnIc3Xry/PTpudVgN/mESXGFfbowZEym2pLGaCwp' +
'RMPzMELLPh/5h9fge4S2klEcLmOaJGFZSIy8ewl3cgvKJLdtJC6zDKRSfi5ltVXLyNwAEiQd6d3vktSbE2ZqRyLqe5i3TRhH+sCb' +
'4SjQrDD0mdtnUeSrCadNNNUM1+jlYGoXzJSUSVykDwtIb4BjnioicxCS3/0eXQcWIQu7wA0cDVxDl2hB4SYwQKiu0eAaDUnQSjMm' +
'3M49oMEqW5uPoBVM95SGELitNGQwtqQbkpI1Wn6Ct8K6PWW3Edvt3tGMJHQ8zGL/2GSCsiRbH0ORniY/TbUn+Kh9fvm8l5AFZUOL' +
'iAtRG1Dc8udXFy9h1p+//qQ3mQot69vrqWVoEFRsqs984tIeZAbr+XRJA4jmptFNBK4h7mk6PVrjboMRchTOV8eGVNXyszFFuzuD' +
'nwX3NDW0wJu/eZ8XZDaFponGhbBJkc/D2wk9C0tfseAr5oaKYhsbCEiUrML0ChpiZniGlttKamXrzHJ1VZDIKjJjTS03JzSYUWK5' +
'angTUBdsBsESFp7RNBBKcwNSTdqOlmrCrce+PHMNDX3rn5MkVR5hpYRbGK30nDt1QW/kGlZWWVN+SKZfvYXFNjAYpoHhM5ltocHs' +
'DCGqOVw2RpoYcRY8c99//Z5BkQCqqfbJyy96FuKOga3NvDQxtIm2ohtt7QV3f0jmmQ9nd078OcusiHkr2EBqoGc6RQXRnITT6bVl' +
'Mie1HJi1M3bueJJ710vRcBg8kaBtsPIO19wfxQsWPp4/ODsQERQdeCDERsx9jh5x8xoQoRJTu/vv4ah5IGFlghGXorn2MsboHSCJ' +
'j2OiETfzUxqrTcxJggbfGoRxRwHw3e8jj7QN1jkc0YCkEKB8HntRGoKHEHQjTbMRY79+dvHy568uzz959jNH5ydZPyx9vzp9/tq5' +
'd+F0RR4jNW5PcBFb3yRhIE0ZZ17A1TQQttIL3PDGhOSu58E8dGXKISx5m9IEtDia8r3VNik+sVZRqMiQBbuGUQMKSW35vl9711IN' +
'WjRYxOZFgCGv60ysA1vY7sy8oOuwiLTmIg7XcHTOQpeaKJ5rgVTSYPWTDPfotuUZXhebUJhUmGsW0GROItpiw/788tlZuI7CAPTm' +
'OAXVJHiWhqQ184K2GVPkEVt7/3V3b2noPV19tQevfq6+crr/xZ6hl+TUch/O+NlpzcZDuRGJU9zjrm7q3dl4aGgrp7+ZWNb8wJ2P' +
'WCZAduL4ceNZjwuLqSxkt/1WW/03ToIEPSzaaYomGismNfXWmd9aGf1NH9zMrINBm4k++Qq09D77DxKxHh8f9yGIMI8NbI3bbTPx' +
'vTlt9SYlD5bM890Xcr7SA6ek2oAbE6ztErjamU+hoBiq9zmEPiJrHjNF6ppzk/+vClLcr6XoityCA5fDAXlqMSTYfHsxCXN+gz0l' +
'KTUDcNLhdtjqvSW9AsTtNY1M+fzuHUImYNgpU4IC6fvuna5zTIw3GzOaZy8EWl7TeEnPgzT2aNJCQob/gBMhretn46FTPtxwY0MM' +
'eS9YeovbFp99AarLuAagDKGtHkBhY7lWP99OQAGIN6rQDVFcc1Pp8HoHUwDJSymjfPw4vEYBbnitcFjgjEW8IFHZrPdF0bMEuwJL' +
'1KxaKYJNg964Ovk6EN8ioy6qSmTB6ybwRaB49y53pYDjC9aO12ZOVLx799XXbX7UDQ0ZdaUIozXUMjKK1YNsJ38qy0mWH2+zk2kI' +
'LhqPaxBuVEnQq6IAiPtlP8CUEIQ9XHijoyhosU7PgCZsSZkQzIcHQ2PSRVx8jHLB+Bguc7xhxoCcqbnHoFDtF+0KLxk7U2NfKKb9' +
'AEnR/Ys6xxAWXAJagedd24huS4PQ//jrv/7X2tnFKxA1cx5U3621B8mEtloqlAU69Tjgw0ZUK9RJibPrinPaKiVtLSX1gpzotuau' +
'LAlxCrba92zQB44y103DgnPSD6zUSgLvv5ayBtz2pxePufRRKi1/+VeCUEfBgVDlcwOaGTDAyJFXGXIpnakX6OUxd0v3Tbs60CbA' +
'1LT3hj3mcVPfq/NekyADfS5K2YEXnvteNAvB9+T01bMp4wS9MCBo7hWkYAuE84u1uX/3fZJ4eXLNlORix5SYjIkUEqQ0vn2LWcvF' +
'7tANnZ+F6zUJIOQMbmL7Ld+HQ2lp8l57PyfpfNWi7bfv1RW/4gOjimSC4tAonxTKCkxdzUAckGtvSdIwNvNpfvyxVvPavIm9FNEE' +
'uxG2FmlVcEvbTFc0aMFsDDaaXMgllrxo7AW2aGAPg3rjN5RGaCFTPhYyrPkOHv6Kz7qodljn9q8EMAqSbpf5aqtOhOA0iOmmpKE4' +
'SGFpMsVbFZ1gpCAJrXIw8hdzJM4YcIDCnjuVayJex/nV2cXzz549PdVaawzwsAfRHVj4z4RqA0NpXr7kDiIgwQozlCPh+xHKxyCU' +
'SEA0q2+gtzI8j9oGDieQnld0zSyHfMIZWdbFlPkPY2uY2WzEKnggewtQZojfbM0RLY25t8ZA40Glhd2OxT8M87LW2DRN7VR7cfrs' +
'4pL3kksEiVydR1z+A07VVHPvvsc5QsCFOECtNIGRixBr32ZeQmMQ3ikhGsSScUYdo4G4hIe3wJ4pCvCuiYemVdAQciQLoP+ZRAxC' +
'ZsVi1bnkQViaaQEKBdUGeZwCjUGfyfZ8W1DRJLfHrETqPykJp6aVMEpFg868LfYtWYGQj32riUcoQ/47lmJrWmjjx5uaPsyqVAND' +
'a7CtgZ8JFM2zQwgj05imcXgGuSPA8kQTVbD7z7H5iD0qlR5p2pdfOl92Xpy++vnV2eX5+curQ+3Lz5zPim/2OtqaRBhTMwCZ1mZg' +
'aPO736wpBuFZZiwgBZp8M/OoqnWrjO9wRqBaq28AduGBEnhTeAxJMsegKSmTExcbpgFdezRxvvr6EOIFpewpjGfsYeGHhL9LY+L5' +
'+LRchQl/OQt9/gS8IHtKfJKseJPolcIe6dUqZGVhu1fkDYUVXHlpkoa4mKssTj+BuvCD58OBxyQiN8Frx9xnphfrWYjbhQlT4Eny' +
'APADpYtYC4SN8BBnARLe/PlnEdtMSOx75rIGssWCxtR9TknErdbYK/waEy/kBVkceEeJF3+oRWksDdYK0c2dIY4d38hpQa6612wA' +
'agBrRym6wdWCVEFhzFdujhnfPtnwwVWioPcsBTyfEGBj5JhkDhsopWECGwbtxAtey4V8kfmOJZ4hOxmuS3jDxypTG/PXLHG4aoz9' +
'Ko3P1PHB71s5iGuyjlhQMZioyBTH2kY7HSZehvVksbue0gWKN1j5cP4G8iQIKJ2/ee3AuWnZQ2MwbB+CDNiDFl5D5shHqlj6v8po' +
'xqFAvBLLnxIU1b8WowgD3gEV4amuqHqsZz6Zv/ks9HmphRfT1/JIJG9uGSPMfrEccbJJqO3BxizPcEay7ul8zrqX6Xjhs/hx5kLW' +
'ReT/zlzHMoeHIskylGKPZ65zIFIEXSndctnX+ebut/H8/6Hu3Xsjx7I7wf/rUzCr0cMIxQ2KZDwUCiUzEZVSZsqtTKklVVVXy9rC' +
'DZIRYopBRpEMKaTMBNwL2Dve9QO2GwPbGKDcjfEY3YD/WDQwmPFgZ4HRN+kvsPURds+5D14+QqHM6raxjS5l8L6f55577jm/A6q7' +
'nq+dxLMxQAIhrwDkAA5mfM9ggmjpQ5iRHOYi1HmLQ/PMG5pkvghT9gs8vs1Ohzbha/N0aHVJ6kc8WrgVxZQ0+RFsSsh/EftRsPw8' +
'9b0he99PZ/ElLxFgoU6HPTKj4emwixKJa5/O4+j50nkLZGJokmuanGTUveS/T6HMJEhnFBb4kGFJoO/kk9M97cXx3c9O90/gIE7i' +
'0M/oUJjJhH7kgW0FDABgm2RAGBFnCn4jHQw8yvkeisDKCeDaIBgWqi2iviXJzW7gfoHSe6YA01DUrZsGKyeHccHzGzHO5nSRUq2R' +
'855Mku/GEah3AAI7vOoZEqzpkZKyotEN1z/lPYeJtXIRzZkaea6I3DMMc/LoRq4my+LkjQj0OE58UYgjnpWMwBNWxBlvkkiiVlpI' +
'IxLkUO2afKZyWLWKP0Hk4mvzpe6F7y1C5hmLvSdV2ZuOYQ87JtsSUcyYNsWHFWyIK3+2gywr8lMwtThNd7/SwjiaCoioNIU3qSll' +
'3BtbCAFsrpBrPeH7FVQbfa23cqFuLs/u9Jst/WvuNA9x+WalaC7ttgn3HIaI/44OLEAQTfUPw1ivyBVWZoVRA8nER2ZHvmox/8jc' +
'OHEfn5suUv8j814svLWioWDSEGvqkbz/KfAWwH4+B5QQZxZErwBiz09SyXEqzpdkQnAeyxibL+mVL7I0LIDYEPwOuD1/jys2B/Hb' +
'5DB93Gua52s9c3Ng4goWtxAKSHaKjRDuneLLTRefbFhNe5E/47okWBtsjmEOzll8EWG2hqJujrOJ9SiPLpIzRVeUpQEsosxdM26l' +
'5JuQP498sBNC0Er5/NVI+2Lvpx8BkvzZ/rOX+69fHp7kWKS/1E4OPzve+2L/ixEXGeFgqg1XvYqR3F8hNyaarzAigqLZvRTzo15n' +
'Daw4NISXNBY9L12AAOpXekDUW6uS5e7LXu+dnDK43EcwcpB17ydHB4fHe9qh9mp0NOKeE8VxkhNzvuTxTuAnNQ6ILRPcxeqASFk8' +
'g7mlFDssqrqz3IDri9HBnoatOxodn+7vjh6pmGG2cAQPdPL5slq9ktbqmeAul4kWF0ma1TUW2yqzdPqk0zWJsdUjXcMW4sHJ0hgv' +
'bnLbi9V93wLvxTqXzHP365yFAis1IsKoC1exd++k93Ni9ZlcdGXRPRuLRjeVchRB8i8KZiHorAgKzkehKERi5hcpQKl5nHMRYIP5' +
'U2d87XvszltD855CrRh7eO17jebQ5CtF5kLCBj5KkmDmB6gSFaQUmCikI8lQm/uoY6vgheLNxUcDR06ylJu3LLl8Zc8j2FSpxOQ/' +
'/mdtxHCiDk+0o73Xu3uvT/dOdKJ/cfjs7n9HbWK9JQto6VwwNtJbSk+sp7okBbt7skDt6HikHe29GB1LKTI8CGKrPp832CU8l38m' +
'oBTr7cE4z2HImmv3EHipb4zj6zzPU3jK+W+wK0a7h5oDqm/Ho9e7h/pQF0jAedzx8d4r0J+GeEHFRsfHI9iOjvbq8Iu9Yww7Pfzx' +
'5xBy9PkBqvM9//zFSC+tJrY2FZkpLAl47eAP7YwzQa4Bb6DiLlxzpc4vqPeIXB4uZPm35EMeflPPZR6lW2zl3ssWi+LbrvlQR3cr' +
'6Ft5Jvsm6QxMYmyTrtG/NyMQEPifTuwuPGGATnaH56GedwKiG86pTJZGfCWkUQVh/1UwTmjmN7VKUONsYJKuSSzbPM+Vh1NgO6qC' +
'yTweYf4fsXRoTAXynSdSvw4J3TyO2E0XE+FVCtWztFhodXL2Xl6oWLnNXE8v99gM1y1WHaNoTGA+VGWwUr6OwmOCGM7gIETcICVL' +
'FoOQb06TeKE18raBxFd6vC2d/I5EoSvrDaoQRQUxrXCPjamsslMNSZMqII15VbX4jQoGnnBSzTihwv0TzxnZb7BTZ/qoLh3HiyH6' +
'gai/KnO5tSoq+V6CloIkJReXrOJQ45nPXsiFxGQG6rMJGLOA7zM+2ygXYwjSoKwb3IIKcRlwe42TFdgo3Iyv8ILI1thT/fn+K7Dt' +
'Uh0cYBAaVq157E6zNq7b8tO9WMv3ZUSJaSkjhq3LiINSfqdf6i0pj11fQBCVa9ZbwJozie3OuuEco3FIIX+DDWfB5znjinOhIueF' +
'dcZUK8JG4UUE3ZnDoX98fHgKRnQrU57II/Z479nh8e4eTCHM3ioPJkyno+z1XbU7W3UXkK7SOdEC3xh/rKHhIK/7kfbbv/1jfajz' +
'TyhD0rWWrh0dvj49zBtccoe8p3BM0ITDE+G/+aG3mBX3l9WdLg1q5R6zfsaAR9tTmLRV85XzcgjPwO9UucLRq72Dl4fHwBceHSot' +
'raOHBS0k1vlnh68+OwSNpEYtwu39HAed0iBifpfqqMJv/+S/5yQBiAFMOPg++ZP/zgzijrW7PyrM5b211W05V+y1xJ8CcFJyvIie' +
'xwk3PudkEV4vI/DmOIO7g6DziU9DPFzTRYiq0UysHMVSn5LJBlZrWTCpSMYQflH6JGSND5bY1Nj+faiYq946ECWPpN8rGXNlMeDJ' +
'SIW/okNOYE1qZEU4hDRYDPmpJ1/R4V0cIojKVwRRRl0QI/9b8wrVM57pCwixZ/XElzJ2VbL+b3rQ80sKzs4qUH4xKcLtK2FdBHsP' +
'Yd7FcHeGApIK0Gj4fPwr3nrU11r5RrvmYfZBz7EPvtH83q4x9fovuNzEe8uwKDVgzhiA9YYJC6YIEPYPbAexxUZnP8EBp7Ov4N8H' +
'PMz/DhGyGDMZLZBtnMUpEMZYonpJlZxcx2PVQ/9KGKuPp5C/r0eA7yOI/7d8QKg8m9QdCB97qBaxxjY3tCN89WN+hUCgPglC6ZMn' +
'C/xkqFHwNAFKQcxWT5XgzeM0i1E+jv50wAl1sKSp1vhsdLJHtFd3f366/+zwhGgHe6937352vA+/n939zckrFnx6PHp98kyIxNjj' +
'5GnsxgstAvNCLI0wO0IXcKTuflPcdR79ZgH259DQHS3DnJ7PvF4D3vbEd8Gx9WvmPVoYtmu+9pMjbUrxRSFSX1lzvxGjz0/2vj7d' +
'3wOnEZ9o2ttL/2aog1WWThAGEn3SadBNnSyiMHYvhyaaOLCUs5vsInDztP/xP8vBkOlffXX6cv/Z15+/Pjh89qOvD/a+2DtQSmDG' +
'GaASLgr57tu/+itlIGU5B3sv9l7vjo6/WlWUG6czpTHffftnf5ZPgizm2SEErCojS2gElAVEo3m3/u5/lKZQlqYGF8v85FwxocA9' +
'ehr4yeGk4SITw20hXEOt8Wmx/qFrsD49FX1j1xHXkKP2VBnAoWuw+Xgq5oVPZYGTwqbsR5P4ZTYLc2sO8I/LT5eCCmTupg1WZcrY' +
'oghVZbl34wzpahiMheEctyad3f1zFoBKPV92iGxn90wiVQFiBFXcgiDoXxze/WaKObxYs3qmyRXyNHVQ/JQXY0p5EhKxJw5fZ1+O' +
'jl+zKWhy1IpJbMwX6UUpnTpZOZA0rGBw8Cb7D9ZK4P6Gd9CLU+aray/05TNdRJlbejR/5i+Hhi7dK+i//ft/0J7TMGN+8fRWo6YJ' +
'baYj19KFOiZ3UBankMcylSmRTRIjzB2sCZztmtJbujCOz8cr309rh6x+6+Wjhlu2MGz5/i0P3B8s7v75NtaeBxGaVT6LBSipR7W9' +
'zE8iZpFZHVp4rfIxYMJcbt39GseTOb0bl10lMnx6Gt79aoYQ88IL270TU9/R++fGVqYm73ZpTuoLrpsWTp/WzkkNHVMn5M/+rDgh' +
'kPzw4O5vXgAxLM/JZ8FUA00pmIODu1/OgogSbddf4F7bpemF5tdrNVVm6d7RrWny/UPbUYa20IHS6NYUXDe0BWK9doBXknaFWvzd' +
'/yiOcvGUKA/zKco3j9DtAdGeXSyu8A63lzLXY8/A9XvGXGIykABtF65Y9AOHeWXDHz7YxX6URntl+cqYy8HUj7jPRS9WHmkZ3B26' +
'g1z5eitNvX5ejd/1UxcMGyuVsceA3H/okI0Jd1R5cqYqgJ4bgRtHLV1bGR/lzWhw7SEmlC8onTZb+g+buf/LovNLAlAb3LmkSxPw' +
'LbZX59s0dxJZ4/Fy5z5vl5ryJnIVXMWVUWHmh+y6yM0FS6LaRlVT5N07uHAWMj2xmk917pIWKkphUGoKR0/HldwtvTnU9CEWwCT6' +
'Q00XZuBasZwZnedCq3HzLWeWdJzLMV5tX1enxvWDsMFkLGPjYr45BvHMyzlgGzU3LNPEedJ33jeNN3EQNbiItClkvFAqqq6qY4Sj' +
'VBkcBZEBqMDf/oN2JF6hQE1n+JGOflGgWjzB1KpYE4uKJrLRZ+Z584lVgIqoa5q8AjNpr8jK92KdKkuhhjrf6AXqgKpSzbpzVy+0' +
'bVhoG1vdShPqay/sx9peNPXcq1VVlQLkhIIJ/PzgdP9rEPIWaLoybLKfcG/CykCm4AEMRIYkXXtN88fHIjNSHByjOImy9JVlP9IL' +
'Vt36Yy+4kp4ngH2HvQ1+QnCPs8WMNqjoqcMLrp7odc6uICdj+PFl9f4rIkFbvojdKJnQES7Q9z+3YeNAtp4WnHczy1i1F5AG/mOQ' +
'LSVnJtOrT5989+2v/05TnqWMLEZEVp+rbOrzrP3ZseqahD8vFEu6/PTJq8O93ZHQwOI6TtIREo6VyFnXvuW8pnFwZLUK5wHaODQ/' +
'vpE/ObqvgfxSxoUOoMyMwoshLjIhwGDwr2AwBQf4Veze/RrRAYXHSKlsNLnIZiFHBlHu/8YkTvaoe5ET3kzVVwZnhM6z0fHuiQG1' +
'+0mezpUEunjNdRwnMy79G6C4uZU6K+8CHAx+XHGwixuL+ZlrcBdzT8y6GuB67ntOZrCb+hNT7v7HIowlxvFoOfpj5ltDAyeIzqfs' +
'41MxSayR4xgenLAVQFTwcv0U+AcMkoqD8HzHqn+q83aw57IG9ug5liW6U/Tg1NI/1Tya0TZMqfMpL7mlfypPglZmoFiitIomLlBt' +
'IAqy6u++/flfa4i1KTq8aoEOYTrw2MZ5zhfs4002DmwNvn+AIJINVHH/4wjzRQwuN+iQibhw3WoeF4CBXIuCc2w0z2UisbkitZML' +
'WFm/iP2Qj6kKVA1K+KcPWrVrFpNYHmUifBHAeAMt+EJuNjzA8qpxSFn1gglSUAPgaECyLWZWf6W45tZo6NLo7p/QczaWW3Uq2iq8' +
'cxDB3kuIBHk8uRXH4BE6c5M8/aoyWxYvr9TSU3RVn0svNeqiDg7zvAEMraA7MMeGQsgY2GlOWGCdF8hQaZ4yOU+4FRzHUSZ8533z' +
'zDzPN/00iRfzj6Ar0EZGqXaKK8jBEj9o8axcNaDHeeFTj58oT/QW1ou7WdINDGK7lb/Nc+BhnnrNRtYrp03lvIFmSGKBnVT5dtZf' +
'EVA9h5iOct6SAl3Ng+WL8r27R0PfVc6nM5pMg6idxfPhYL6E0//nf60d4OW5tFAlJ/WQ0VBukJP8gpwXofaD341XF6XemY3CgEic' +
'ZHUw7xsAmAFAHvs0d0zIslaOYFcWw9E2HbHcdmS4qKAyxxfBXOd9rB5YPFScOXwi2m13qLdcpr6onjp8HQVqBV6cgcu54EmlauaN' +
'DgoqenMrFlbOFV6FnzK4l6jViJ44PdS2KXqgKzt0zN0wimGozMz3WomvS29BDPsXzy0awH0Kr/2LMc0lv5p4X6TaQpDeR8Vm8Zd+' +
'1qKSQF6iggAK0f3uaGUSoZTKP5WjV5y8eVzqJnEYnqL5b1HDYjoNfXZJmMSJ6xd0LeDqK4yhYMNjikcOeyXni1TYTEERHu+qaqnL' +
'DCZH8qLfUIjt9YWf1NjI53fw/NaE+hkw7HifZddsNHRv6SAKqCgxScmwuLk1hUxJGo4ol0adwwrlGOTFpPkSvl9FS9EsQUXVFYpa' +
'awFrYTCxHqaulL+WsvmSr6VVA7zcjxm0YtP1AeYAjuoQAVDHNFgi1GZ298/ZIoRXxDhB+cDdLxIf/bODCacEFr+/iTh/pedYDOPL' +
'QOF7pYsSfHBF3m646s1Vo9ndr5AxTFRmQ1osKPfahwzk2udmScrzRc9Wc2mJK2aB3+9l/v1K0F9mHbF3rG0KnTOwFwCds1q83x8v' +
'aAigUqo4QcHdaFhsKDmcRVObx56P7qYSHzBEPIqvdhzNJEHKBe6vEsaQgqEy4LRrKhwGKT5SA1wGRchfCbD181XYHqyQErrHrsQq' +
'ZoV4cbqZXgYRvCAKiooGw1BCWe17R8ooAMfE9RHOE2GMubIUQ/z1hbZcRRMkotpFnORP47jpjgL38nkSz7gqE8lDv0CwLUt94xVR' +
'fvJwoDzM9DsFyTvKm9EARM0ytM69qjayv5hVrn8A3mE/hrlOV2koivllzqf3K71VQU+Ec/LjReg7OsKuPavcXlANI9bQfh2MQf0F' +
'X1L8CGbY0IXLzwdfePT1ui/c3Yty3jZWDIOA22NXxcL2jBdiaz4eP5nUeknjLdL2xPYEf9mYXi714jpHvleudT+Uy7uA3a288qOx' +
'gHJmqXpeXH45/L6t/wLhuHH3Iqg2JJY0BudGkhmYUIk/Lpn4UhuLliCG3myJdZPrAGEDXiSB12g+ZDo/CrWuU+9f75uFn2ajKJgh' +
'YtbzBJQjGfMlt+h+lMVfBP51neMCZRuv8Vqwqumlw6YqEM7HRpAquJWsIVaQJMehA2yEE+yUAxE5d4koXhCiADzijhJG0XPH2pk/' +
'riAXzVutZsGZWG7x7ZZ1/lR/5w/1dm6geE+EikDViS6Uzd2tz0HaUCBzT3Wp0ytEeo7jVFnAGV0qHtnH9U6amVmqTlKXW6jmyVd7' +
'5RX8KThRB8aUXbHqm1FQcFb5AV3hPRmc4FToljLvBpWONzENf2YFoEAJa6Y3C9nKFL6Q72//WLFdkE6cOc+1gnTCKSjbUyzuP/wX' +
'jRmX7p2c3v1MG/34832lNY8wKb+Oq/ly6LDcOX0J56opp0L1B19wAQ4Jo8UM7rnzdTIXTDzzM1r2246FFHy331NARqdQG/ak8IS5' +
'4no8rvoOF/VVjJZUp+MP8uks0ElKXIC4jteSX4ZryNzAtOYbfXAFg/8a5qBIRLeEOQD/F0lJwb+zcHbMqECR+Dg5WVpP9aVLtMKI' +
'rDnHYemh7y3t9ahgCSKHoqVroxeHxyN5eOabZu+4PkuhrYWpG4VhQ/8Bpv5mEbiXmqBqVZEROL7OieYb9EU9LZATfF94s5jNdcUd' +
'vBekdBz6ntN4A72dBEma6f/u3xUb+Nixmu/esRSzIFqktSn4RIuE87Am3ZMKnZDl0uUDUovnCBVasv5s/R6Hm88PtdpdhK7F5VmQ' +
'a+E3y2tRiu1N4odGPJmAZU48b2MyNwz8KHvpB9OLbNNuyQQipNhFmDTZwQZ8yc7NnepaCiaYJp/PJp66n+QkV0SzyWxq8zZH8yon' +
'wElsavPWiniYNSi9BoiwRCH4fWCFAUwt2Vg5s5IZ62zbpDfYAu6rSkdqPCuVmasH3I9WmvLIrq3oUhkZv3jtZBCYkeLxpGqSJKx4' +
'Slyh8ERUT6lyiQUDXBWQqQpiYfEqTKdxQhkspotA3UHCDYo95txHAYpQnCR9qMUFzZK7X6SoGgIXM1RkZVYY/3be0Fc5/v2TX0mU' +
'8aLLaaU/tQLC9R6tcxnhWvEgrnBwmra9XeM4bfsex1EHh38w0ja1Z5+fnB6+2v8pdxxVTcdFHtjtUy6vVQTDMBizdCppzT0iaUzM' +
'b0mF83SWTne0ivdAABDh7j1V38asIflUnDornMDVOQ3lZWrvibVllswIwT8eWrgdMed4DZek19gvF2H5YY9ylfwQYBO2umSry9pn' +
'cHM4eBlx0mv2RLIjwz8LF4ljWXxPptfsngFvLnGYic0ISE8Uocu0n/oLBBYO7345m9MpSGIXoBeqTYMpXIq1CQ1SBlorDBANkF9n' +
'fsOwBgrrfju1HZdfeg6CyKfJi4R6cKo0TNLu9wk43OPpb6c2jDv2Acz4GiYDnvD8LRixSrTRI6KnddEW5h5Q0xSchAsvpeEJvqXc' +
'Tm0ROPanQXREs4uGTAdzdRo3bBvaiKMegjFh3GjbfTJQA0qfbWuQd0iGdgakbXXVdN1KAK+KZ2T0lLWJtztvHWisXfqsH3oyHdOG' +
'3esR8Z+x3WvqouQvAy+7cDo7MteKUgTARzGfbfRFwDM6d/QkXkTi7aQ4bvmYtTtd0u6ahUHpDki7VxwnGJJecWh7NmlvsUEpt7W+' +
'qq5J7EIRvT5BFJJ8VPsImadMl0naH1JF2x6QbrfYmT4p96WP7h3VrpikpifvJWOi7MAsCdCcJt+EpywET7ajOPUDL46GWpbc/TpF' +
'PBPQs45n2jTOUEUOH5rKjlbldmwbWytm3Ox3Bl2vNOPbHz7fsInVzndM/n3fglNJlLJOje7vprKzNjgMtc6rF5A0h65kzqU6Tupt' +
'2F2ijZcdp2O2kSGm4xRSbgzEvVAlHdh28XZUS0AUEjJedlpdk4xvOmqzIbQPge3tUnC7vzJta1sp/h4C8bCx5nu7OG7vP2Cy1kwV' +
'0E6b7YFvFtQDZH732SLBuAG437aJXb8T85FmxM3a6hK7YyrEjc3xGRCMTvecnPW7pH9OzroD0hmck7N2xyRt24Zf3S6xBuc162Au' +
'l0GlAzRxG3NwPz0/s85J1+jCIWXY25WBfn8PRTaJtd1lTd6qocefrKwZjsROlxg9Yhv9h1AqkanbBUwm0jMGDyM8l9HCvQxBr/tt' +
'mWTYPeUIv7z3CO90sb08/WX1COe7pblTjSwe4Jd1B7hJbd+26w7wy/oDHLuxiDx0845nUQfoNdmyiTX4iLP0QUfpCtoghMmXgQ1Q' +
'25eB/djBf8A52oOoh22Ty8DesLttyyocdAMergbKxC1I/BBK8b66435g9u2ORfVSD97Yjrlz+cZ+3IW/6NytdiG2bbN1+cbesDqw' +
'+1uNyzf2D+3mRndAerX7SDZhzTx82B5qQ1XWllrfA7ZDcJVvBjhA1hwf9Tx56kHf4a/JF2PGg42+nR/GD2TZt7/3+QMMadsylYgK' +
'NbYhRY/0bbIu2TaB4gql/X7OIa04DGbdMEhUy51VS9HGBbCSfJeLs6hlm31dJGMUpAcMo9Endp9sSxBQJJY+IJ6XTs7alZXOfZrU' +
'UNlVjJndtbqdfmm5Dz6CMeuWeKXBxzNmv6uqVqzi+y5hW2apbLg79UqEr5zC6n34VerDug5LDPgYq7uKzNT0F0r/sJHEW9GgHMIC' +
'VvasdhnSpV+zCHu9FauwQy3XHJRWoWV++DLsDSqzU7c24Jihq1kNyyTQ8d6A9MQupPcxG7TKbBS4DVrHbWxBn2u5DfoQcQFcaU0Z' +
'WCGgfWBXByqdrU/UGZABua8g4IVNwq4+96Rp2yYpNul7SRUeegDzwUDm3K7n/2GRk55NeHxxIQieg04cc4dOHvd36KTAMCmzMvmh' +
'/TRvqwVkhxiDXlMfKj2wOmSryzpQe/ZKMVHp8N3aue+GgO5GrD4sR4K/YW47A/7RIf3mymvDyoPCvcku6jZpZ9UmtVxgkL//Hb7X' +
'J90Vc9XukwGcfu1O9yMPD8t8gKSNV7ByW3Rx+/f7pN0vVf195GL18obfQ9MedO7xlcUqJFur1k9dR62BSba2WD8HH8Iqw2kKoL5d' +
'YnQZpu9DmOULOpv5dTxNf+VpYlOzVz5NrI9gakrcgL36NLmYdu+5uHaBVnSFrPpi2q2VPffdbZA9V6KLV9dKNBwmA9pbIXu+mHbX' +
'Xl2RcBOUX5pChvlh9NquW+33i1t+sEV7NieEkgUekPY2NmTwUau5g5I484GL+QeTib/doytaXiLakvtXiPZg3fqBM7gssS/J4tsQ' +
'YhfF/sDofYDcuF8WTXfLcuTegHT7JVl1337Y9hvDG9LbVRuta5ml8dv68H1m9aV8vkLxuiBughS9/u9N0Pu96q/cHNfulkHlbLCM' +
'wcObKF8CStTpQwYJEMuLY9TfeZiUoLemod3S/ahnr7oIqgP3EbeX8uWl2yftrVLA1v1Xlw/oBnAtRfk5kMxKku11FbK95bOHYthe' +
'IWi35LCzmxvaKHHxXXQ0j8N4qKVxiE8w4AgwzXUGNJrkfnjrSJskWBXSVrs56xjVcafKqMpXCsE6JwGI65LAfjyAvwr3zP2wU9tJ' +
'AntzsNE37EEnt9arlSUpvBBDMonTRkJBqseh4NMgEgGFTHwSipl63VKmXreQqSwIel8nq8k3cLdPbNMqcfc1x5BZkQhWRFUVqvG+' +
'fnmA0kp1deylYB6CMHKH2ivAj6GRH8KiCRe3aHWXJX5IU0BpDTL16fyhh+D3Xifb944Q8kMme3joNetlcquyDUjH2CI9Y2tFvqLU' +
'jr0088izM/ZiDO84+CgM7zZwN4QAfH6FJx2gtX277iEnzUqLO026+Y5Yv6TTDJ560uzMOm+nyYoHKyURwd+tNOmy70KZ6zOy3y2s' +
'6YMytr9fje1yjfcKbt+v3Rf1F9iMTiYfIOnsUtu17O8v6SyLmHq/P0nng6v6EB4ZCiHbq1nkOuk25tlaLd3+vrJNLN/qwbWw+/CH' +
'SNYsyya20QXZ+yp+duUSQVXYVdc2VjobcqZ4XSsAZJeyUpyxpUgHp+XrWp6vMn1TxY7j2oHlPg6p53/57l3X6DY3LKO3XoaAJG58' +
'XWCFMGTDKOoX9Us8TrdLqomgNCjs9yHVs4z+ev2eB262Gja87vnmntWEAr17BCFrn29A5toFXYPBB2wLuyiIZA4SO+gg8e19lKEV' +
'bGwJ9SLJgHYxtLQRCqwFoNzLM0xUCsLPyeOtnUmBeVN7XC/7rBV9Dno5d/RQ6Wd/1RGqyj/hXtztCwGo1SFWh3/YRo/0mqv5rfcV' +
'DmvuZzRMKwPxjWPufPN4sPPNyoFQBmHQwT6LZV3uZ39Cfb3+8lTbTz9EqHvR1y5I5UVf++AJjQCzNGBBJul8UH/HMTd//SiZni1u' +
'0NX5HHe7Hlflq5vPeikN8Me2ufop6958W8Tok45RJyARaBKFB1PEPG/L/2mjMdWEu88hU4OfLsB0lmpjmlEwrfZiBV8hzwp1cCw8' +
'gBqTqX3N0qhmm0RxW+r5mqlRrWca2it/6S8IsyBdMKRy4dZBmKI2vgHcPvAH3tSYyfpK6260ys7NFxfpxWlC3ctGGgaen5ArGpJZ' +
'EJEZXRJ2yEizCDdzGlc0bM+CqLnZmNEl/gI4SNTNx/z11nkZ1MC9ouohHpPtqTgnt03PnxK9xYFSwJTHzVr6D0n1ALC6TRndrDXE' +
'hBF/hlOSG6uMnQJeJNFmTsl7KtFmYxkmE95r7wSp24CH0Y4WZYOn8fqcM6y8Ju/sYXnrco4l3knqPKDdbMJyE53Zuly8zZV844dk' +
'LGQbp8YVWrCMd7SZ+D3bgaLEB3YmX53jlIyJRcCLEIOafDX6CQq9bbvb5db+MvEsJTNissSv9l/vH77myU1z3AGev5R8nJLZWM1Q' +
'qAEvp80HLgZu/ZPbgI0fMzOhB+RlhkFK1idOob8PXlWVRsweM6bmQbnLzZjxZuQj+cAlWm3G+MHtqLZirDSjdkRqrPyUsU381M9S' +
'zWA/GALMPQZ/YMdXBYjh6IKktcIS8IqGOoCgjZs1GH+r2ieG/V+1hbMPbeG/dvvUIcxRM8etWWu2nrymi9mMJjdAHWvQU48Oj7XP' +
'Rqejg5cjgZPbaoxrPXIL4DOde+Oecf/bmGvWasxELu57G3NKP9wiM1q38wLGhRLGrcZM1AwLW1YvP/bqitE1hxWAo9JqsMFhxey/' +
'3n+1/wJbwn/mJYjB9MCpb3I/1WZpcjLvOVjLY6f79Ez/7tu//TNENv/x5/sHh+DmesubTNyufi740yFPbZks+X/SjvZOwLcdkRLD' +
'Slqbpf35P2r7r09Gr3nabc80q2m7kBZxj6HYvQOeuEe31ILPGHz/6Ojw2ehg/whcr+g/8M2uORnraKLPelk4Rz0Og8ijGEODzInj' +
'nVnVqHG8PEHO1dFNzdSs7nyp6S1I2tJ7vSJ8cOpnCofC4LQIIwDs31RyLdGYW0aiABolSzxD8907q3wWymmKZtVsvIImuEOtHItK' +
'zrGDTXDQbO1phR8a1hZcKbbQJHCqCwu8wIEBDEE046EKG8bCx0qEzNJ8W8Pg7Qj7SWTai6Dg0XhHKxXvRLM8TEnJeY1q8Z9omuSr' +
'pf+48CpWbUzBxjNLKIITaZ7vYSTjdZjIXNjDCqgTsxWNN6xuK5ptdMhWv/BpmFtFi8S+uH9wt22//fd/vdnShlqGmKGzhUc1C9rA' +
'LiCJP/czX0vufjEPmMReLrxxEHngNW7uJ43AI5Mo546zaCUhCLwm0TIL1wPRMlviz+ULGiRSIGgo2Byi+jeE7AMmzRUNGxk8FmeW' +
'I8rAGYMzoIqPgGabfuLF15GCkiCEDj6cP5Bh15/QRZjByLJG7GiTSFzkMmulmaMNMbJdk4j0e2jh2BmYypFzJpqxmOtE/A59CmeX' +
'+HRp5PqhXiPm96+UQ7DSQ/+KQIuV2uoHogwU4Tff1nb/vVgkVWvUL/ZPj/df72mdXXDseqi9Gh1ojZO7vwGoBbBobdYjoAH4XRhD' +
'LsXfsT/TvvTHLw4I2jRnyeLun70YL7Lu3W+8YBrjK+M8CWZBFlwx+DIwC061BmwSmnyzCK6Ep4XmUONPT4hue0Hnd79aoMHYAt0w' +
'jGkyppobRLcUr41gNO0tEqqNExq5dJOZeIKnr5TheLN3q7j4vBVRbYaOI6LFDAHMfMSJZ++h7MWLmYoa2osgoVoa38Ltm4CjQQov' +
'Z9o0SHIoXoamlgGaGuC1hYCAaGgn+cBIo23PT/3oItbsXZAFvImnsYEY9+wKjvBwoYK6ZO9uzlN/4cXtzi60LcZKtNkCHt4QnxHm' +
'4u5XDKxLuwoAUdWX+Gr823kbZP5siJs1o+Oh7l7QRCeAZDZEcEkyBqrNf09DlhKwofgvmmQp+/mJpt3Q6yFo3JJ5kLkXQ8MiV344' +
'NImX0Ok0iKa8mJCm2U+GJv77Ff93N6HTvcgbmiShEx52OjTJhIbhmLqXLOt7xTCa9+DY9xau772Kc2AUieHWuA4iL742ZjRzL175' +
'XkDhuKgENvTGPPEnfpK2E1Zae4bFgYUwfDf1Jkvup1XEty9YOxowkDCGjEry4YZAB/7syKCMjp2MjvMAKMQBWIAdJeMNvXZgKPNk' +
'OKaOYeUhYERv5p/KMLIrExBw0TrFATgPOvWX2RpYLl7yx7sJzAso4J5yo3rA77KsLRDS9OtAvBA84QsxzXDUNmqgumQP1XGPCz5E' +
'P6iDFZDIYNIQxSZ00tQYDS9Bi6kp1HlMUMtXbTSPOcF3odwBHCwUddUQLUjBwY2jrhvHYRtUQSpkhwYCGA9ZjqePHuEn/E7PoCxA' +
'LB7yUOZhVgaTgqNcUQL39+M4uHYBJRCz8W+WB+YrHD5iOWBf8SIB0BuiMMe+BwdWof81i/DjBoFoaeYUR/Mhk13nkJ5JrVnfdTxi' +
'CJ4L3yz8IImla6hQH2InBVjTuqrK8ISshk+kl7B/+rvvvv3L/+u3f/Tnv/27//X/+a9/qb2MZ35Ep3DyIVwitgRuYUNtBiAFV354' +
'gWo6ylGnVY5CAmfYlZ+gOyTh7I9qrugEng6lwxGQQtnxqPnq+WhoJ3e/gYOHca2g/5PjEX737V/+N+0QXXApJyjiBcpTEXLN/SSN' +
'sV9DbRKCs0wsniuMINQtBX7YT1M6K3hj8tFTKF0DBslH2/NT957h5s6ujkYnJ/tfjDhwCE5nxesVgu0X4tDjFb8iorOXx+MnRzEw' +
'7LYl8f6vAhw+dA7FAPm9WHuxoIkXwFSwVeRj0ihHjGQwMOz0p+wuAPMUxoINAKTIIEGFmjk6L2OsSGEqoHN//3Ppz17b+8mzg89P' +
'9r84VPsJKN+1nYSIe3q4JXs4kPM3F9Ap0JUsThK05s9gt0BCxgyx14TU1+DISAi/guALwwJViXxtspjy6cX3giRw/b3QWTfVmC6X' +
'M9x3HxFZKFIfXfLOUkooTwnEHZaYUpwb5y0qUAuGJfbjz/ePQDiRg3itTIOTkLuuBy5aL+EdG0ic76v0D+5+pt39qXay9zmgsq6q' +
'llV5DBCrCj0bHehD/VAbHT87BLC+vYPRcQVx2UCqfV8Lvvv2L36mnUJ+7cXx3c9O90/gTnB0fPc3P9l/JZ3nrGqZmnt0PHp9uv+A' +
'gUEHRU8cthWhTfe0bzLL0FlRQ0nd0jXugQhWJUMrPN17pektmRqraK5o9O7eyWcHhz/+fG90rIEMUMlXqOV//rLsXePjWvh8dHA6' +
'elVfTfvelj4gp6xKrwGeEwzo+xpeZaSgDv7OzmkF9Ku487R377R8OZaYvKL8BmAmS3tHLJrHlTUjgaW4u8Y1Q6XAaL+Jp0C3aELR' +
'WRdNHulFQEUb1ecBHmpA9PSbBU0KMIoqaJc0Sod62srKlrq6bCibWg0Tx2aJaRjVcXNyFjUtnSyN8eJGSjc4pha6e5RMDDq8k7ik' +
'8SOBiq62460muEF2j2ElqUXAECkFK8cpVwTBXaFJLvLecv6+clzxQhQgtyoqV/H6MOCYVoWFU+OYvCDqKtwjFJ4fL8BNZQYLEXLE' +
'150/2Bq9+SBwz1wAWF787x/E4oqzbnVlhY390Dvcg8RNYhUDDUimPigUZxdB2qyZjlJnqsVf+jcrRHrK/MBVD52S+dxBkb6XunTu' +
'60BH1DC9uboRXCZQbULip8GtX5ydUuXN+ouqlArytO0p4AeLD9urEwIGngIe6l7dJ2Tl2l5XHywNzRewEMtwqlIUK5TSoszG8Tli' +
'5k+KUoevZMRXIh+Q4SvU6WCNeUbn2SIBAOHk5q1WF9XwDd7wfQ9GzwWBS8NPkuZboSJfI8ks4tTcMxrAgtaOBpwh5RFpFgg2f8xa' +
'5t1vF4aFaN5NPgKFuK++7zgq8qCW4y03DJOh3KlxMGEropjQiD3CFMJa3s2GYZp9Asa3CD+y88BBrhVzc7l2Sex9n5i7frb8qxqQ' +
'48J2l1P0trqOGStfKxCDtxdA4Ixc34ji61xFMe/Y+9Lz8TR8RqMrmq69WsDOZjDIPEfNKrz2x9MQhLf+MgvjNHvYM8Un6lxOQ/4O' +
'IicyiaflIJDHKi5/HkaqJJpvUWtt6sczH85VlMkXxPZKKvXJ6Oqlv2xc+Mv8RdKZ0wT8K2UN7tILYo00DFy/YTVBxVCRZZ01GtGT' +
'J1a/+e/sXq+5CfpbGDJQAyL5+7xwhr/wY3ysuQhSYx4jnjr7iOIk/3DjED/ef/LCj2EEsxiU+4HbdOSMUDImbkmVbbF0xmClQMHi' +
'QFvcOGMwOqBghaAtbp3xmQ1f9rlYPVdLx83TX904bp7+6tZxy+mjpbO42bi6bS9uN65uiBbdOPBr2V4sN65uiRbdOvDrpg2plvkL' +
'O7M1+ibJGtFyI1q2opuN6KYV3W5Et/DoK316xKGDs8N6BYKZcIInMx5S2ON7UMQgNYwqg3DPwcPmZ7Yw18AkUZywJNFy0yPRDfy5' +
'3fTUJG4csiRuHEI58I/F/uFl4VrcKU0Q2IGUZ8gTc8TmNkuCwtTtqMF56h2tUvg4XuZlu0vi3hD3lqRLkt6Q9JblI8mtXAwXSydd' +
'btpEu7hx0hv8ceukt/DDjVMnNwi7Bb+EREuDyMmNwjCw8CR61FiSG3KLL9ZsJ7jL1nLDjdP2zUYaRERzb1pL+NW6gVCiubet23NG' +
'wxBLwjlqtC+WpH1xQ9oXt02ijZ2jRiHAZQHy2+NZeIBE3VZKwnSTvCD8nspy8PMiL4aXgoMO09XwyYRMyUVxOjBmTCjMB8ltEvK4' +
'CU7htCYXJT65yOexkOsCcihzrOYakwnxZa7K7KdzdH9WXQDJkiQ3JBELIPWnBGgYU7hI/amT+tN37yx7R8NgB/++ezdQHW0w5XqM' +
'YQr2kr+bm2xNHO1vBJuYgGhzS4Y1gpbVZOFFdf03jrnz5nHqT3feKCrjqPBkOvaGyP9mE9oLz9p5WOMNlAlZhRJ6vgLnJCuuv2S5' +
'IdfsvLkhF3XWxOWY3ORB8yauyOS2mgN+Z83z/LjNJ+aoMTdJZjYJ+2HhD0v5YTaJarTCVK0r0+fehPnczS0yt0likcTOZ600X6ak' +
'nktnbgORnltIpb0b+LbwG+i0dwvfNn7nlDr0I4XqessNbwnclHfT8m43PEl1veWmE/rRjubdiB+37IfYs0tHYnF6N80nxvbTM8AS' +
'MM+HZyaxiClrXCwd72aDLqEp3i38sNgZxD7M87a3ZNF4FrEP67zNMinlhErDF8uNxbK1uNlY3LQWtxsL1nBtsdx0FuGOtrjh/97i' +
'v/mp5t1sLG6hGYsbPNfg1xIasLjFkw1+3UDVi6W6D+pW7cesWblif9yYk4TkxpFi5cLh1Eo2Gsp6hY4qi3HjatkkijNMFNeB7lU5' +
'100x101NLrua67aY67Z5rsp98uX/Y1isCVvm8reFv21YvoXfpa0QTBqJ9cQwLbuZH3Jzq1yOLL+c167ktQt1qW3I89ZsvtjN6Nqj' +
'U4EuP8MkrRRSncMpxQLaLEAsswSCWykv7ZxoIQS0lYAJz0jc21YKAZd5QDtlJcnOZWRCkipTkJGEXNYFX5KwLjgkk/LRAxFjkuQR' +
'avBlXaVjEtZVCkdUuPqIyhZj5YDCS1YqSpcUrnjksETcAU/bwsOH88A3IS/iLDgn4lfLOieJWua7d0yOlu9ga+dNpVjYzfnCZkep' +
'KP3NOTKK8sNSP2xWnahwQPp1HU/wXldZX8cy3ySkWW5vkgk/SsWxcOxB6fDNFAoTbNoD4S+Vc7hQ6lNYg+rOPubrTd3ex+clkoAq' +
'pDUZi7lgEUtZK1sEi7HfmCuzulU3HOBW9cJP8hEBn8IkC+bkGqymSHYRuJelTTdbOpgM6GIWAHlsAqM6u+HBFgu2ePAtD7ZZsA3B' +
'yoHJSmjzAvHMZLnbvDCZNqw/JVEVVZsvnbZ3s+mFRJvfON5y05NnDHXOZsvWfLnBujS7ac1vxG9OM2bLthLfVuNFKRNIRWY3ZHbb' +
'wlFhNEKEtVlYcSPDWNLavQwxyJfWbH+IG9fuaYi5JLQuF0zZJI8qRozrCQ1EXeaNKEbQvAWfqGpS6HqYX/hRRy9/xvns4PM9hOPs' +
'mFtUJ/htg6Hp2KZ9Xyfa7uj4R4CY61lb3S2daC8OD3Yd/QfuNrXtLV0chhB6kJu7Eu3Ll/unUPCkO+lPJpDveO8ryNdxXW/AvyGH' +
'70/syUAWdPKj/dcQOhh3By6+UW1u5Pp3LdS+a8/jBL6EvwaOTYJqs0gBfM+J/GsmDUD/N76HBO/MJG3DtIl5Ts7gxaALvyzwfGVs' +
'Dwj0FAGNijl4MviFOSGpsU1woNTkKNlgiYix3SWG2ekRHBfu76WUzuyBEblhguste4Ap84Q5yAlinDy27J2kSLwS6iTBppVTMG7Q' +
'C1WM46UKSNLcMLa34YFEwSThYWb+XxL80H6K7R3i5JGESuqktNsytm3SNrYGxDIG0PaOzXvJHFHv1CYf2MQytmximFafsOLz5KKz' +
'KXQ2DR4PdtJiX1PqpMHmIO9qSxiGQk3AfuTdTSmYqw/6WHNOcGUwNt0wQeOM/emy5jcVbzpunMxj0LeJMlTqXKFDiho4RKjeEIi/' +
'+yd05Zlj5KBqQuzdFBck1EHnVOrbqCsYUuMM4uqAwev0CRvAvs3cK/1gQPue1dU5REAxB4pzLWL0YYZ6uM5wbZmiZuyWFsYR+KC+' +
'XTCtVonckrdBrH+xXyyjg+u/T0BczNY/x0vD9GJhd2AD9ApLo7KuZzDVs+Dx9s6sONUz6rQtw2rNgg3DHuAJZXQHrcYs+GGnuWF0' +
'cpyCWeIY/XZjdtM27OamZVgbhs3tnLE5+bKA+Z/R5sYsAbovVwoPMsxuT/yxe9XFMGYuKNJ5gOo3aTzWYj6GxflqGzZqMRpdm4if' +
'nS6RgHPl2XpY8s0NUK1JY7b6mN6PG0DtufYU2hUEhQZxJgxmrQfwGUa3A6g3sDLY9gPbbitvEJ9sC5pRnO7OAOAxcAlxSW0+vJCq' +
'D+2G9m+x/8y+MoY1SbfQXIH912WNyZPyZreNLpAXbLi1zcbG2uaNEDgHaoaHpIe5xB2q+SmYrHmoZAWeh2Fa0RYCJlhFuMqHBobB' +
'gl0Ig2P0u2xcDXNwDu5nQX1VDqxZGtVi6jNjwEbZsPqQ14R1N+B7VM0repYnh83fU/7AWQmog1ul7nlBgqvBTRa3vEu4PIg2Xywx' +
'gAKJ82i5k+1CL9swX0hCrO76XhZTn7Whwxa4yjLAScX6fhYyFA6mSjddOkbnoaDqnqtEVtZ+27C3iQ2LDA998BJs2MxbMDAfUGTN' +
'QvqIPCaxQekDSZ/RsXsECmGtZr566tJ3MDU7grbZD/0H3vY27bs67y30NaJJcFvXN8sitoF1YRHgTcMESmJ2iP4Dm1quZer8QlXq' +
'4YfnZNQNAW9gEdgDvtN7/HgBVg6mrbmD85PGSKv8EJQEmYLqNInTlJZPuHVFtrHMate3YADZxCAZYcc4cI3bdEBXdfuhuWAjoW4t' +
'HJFCwxYUS31UvwQLF0ZtW9o4mMagwEiTLK6enBayirgdBKfXOYe+8vOGrahuZSPBoEBiC/cRAI7AwWDYvXO2IIFlwfGpkho16wfl' +
'xNbiCcRbiyfTOSc7nZps+XRgpWw9A5aS2cetLrPwjVucjIflgc1esvGhYcYOwQkNllTRWF7NwQBMEzvTbKO7hYcaUONeF5kYoq4x' +
'zsPYRhfPEiTadr/MxZQK73FyaQK4MPJfJpA8pJdbrA715OSzzFJ3eeozSNqBCiHmnO8Ga8Czd+vq3ZK96rOTGgax0+2tPKxt7ND9' +
'JzAmbcOlx0ZO2c53ZY+thJrDHRaXDZw+MDJmj/9XnxYJawcq4EuynvtSC99Gpz84ZJgH8/XvTWwSdrPql/pYQjIcanM8Sk72jkbH' +
'o12mEg4aTfAayzkBbp0FNlQshN9V82TMIK2QjgUpV4Dr4g2ABx5VhFVj4IzHwWPH6u+Mi7zxOHPaVmscbA4Emwv5mbDqDO4KbcPe' +
'GGcb46xlWOyyNI+vG/KBYZw1Ab4H7hGtcbZhGaismMugxvE1E0GxgmH0bH7cb6uNfhGHnsMrn9F54aW4IILP34dbhtkZnAt9KLUi' +
'KAzmfotvsi2ZAhc6XoEYW4EQiewT8J7g2zD7A/anyFZcs8XA2nhmoggy/7DOGcPdZf+VVlIxr9VXM8PXutzYsbM8AzmD041d3jq2' +
'0g5ovrXFB7hf7DaQ3TzLmcWYK/gGysLO7A6/uUqOhLfcMkR1wArjQd9b1UvL2JIFdxSuq0gWroXMEfhgtV2GRbAEPNcYgbA/IGd3' +
'UMyZN3BzQ7VAgV0aUTQFCX1uKiI82MazMViJNEDrxU/RkGRMM3/WZJtPysCugbKngecrG2pa3JNliXFfkRdzoYtPXYCPswftYMOw' +
'iJYEqe8Y2zZ8SojZad5pk0CMuYXEayM4J2fQhA0sh0Bm0jasPqbpnOcvS4a1hWGWzcRIIJph+Ad0oA/zARYPSsUHtm7hUVhpDdbN' +
'TijLbr/ZQMkXVMxiGsaAhzbhVgo/bSS7vULTOkja3/zQfooNGcqGFZo0zbldE69lfbZthEhActLy1W6qXLprgGQ5sy9JKmgxpcUJ' +
'FMMQw/zFweOtnbhIQWPqxMHmVllmhkWV5EgxCoy6SHxyMVJMN+zmhrHVI0oQT8iHCG85/E+XxIEcp6JkQdBJzPV26sfDue+RyyDy' +
'hrqQd+qEhvMLOrTekzwZLuS21eRp4fNAJDS2u5WkhZTHK1LCAcqTwc/aisfxtUxyXZsCx5Gnwd95qk807byqXTajWRLc+qnWXXY1' +
'UAZaRLQ9o2/ihGhz6iVgMoU20s1V2maz7j74EQ2ym4Zy+OATOjGJhm/o7Af7qbEIC5URlFJeLUJQEpFycRdX1ihJ6E2Dc1JidYEa' +
'lbnjxuHjLvyFJzUpro2vQV4bXz/uwt+iEHMxEyq10uMc+JsDb3NQRrqYtRx6drnRbSXx9fnG+MyNw41u65I/Hbv8GyKddDErLSS3' +
'oAg36x75STpvTOKrG0LTue9mBODTyITmj0ITx9rEZZzRCFNu2k2iRRDcQKw1SKyq5k02eVFydCf56DYmNGlBtuZGNCFti4XaGxOa' +
'bEAwhJrnpVaegk85qfiEYj1HndIdbXZm2efOEn90zp0b/NE9d26FFYg2K03lcZz9pEF5cW6uiEWbJM01sKg0IyksF5ek7Ec7Je49' +
'6+U4zr76sEqgtHZaWJTwtaaSn35oJSkrmjd/7coPokCogr44qNg9TEPQqld1TQvfoGgq1KQ1ab0Obf1ApVmmait1VkE/nB0iocOK' +
'ghKeMc1Zrkerk7eMtkC9hEZg1RrQFD/fN7V378SJVVOAv5z7SQDNoWH7AaXhVuO66M23sqXS/GgaylGQloSoKZOeJK6jUwFWpV35' +
'bkejR3G6o5UDXwNAaznwWRzucAwpfREFoL0MNLOrLV59cbSjlYNk2iua3ATRlJVyBaVoxSCsrRgErZL548DTZjRAUwfI71BWyOs4' +
'cWY06zQWr75obmCjRR4opqvNrpzFqy824HcDOgpyj+YOlu7MrozlzW2eYRp+fRSnAaxDyHRUyfVeGoVO2EjOE98NUtwcvhcsZnNt' +
'EsY0+531WwwolqotRrAkVgwK5I2cCPTJw+DWb0DRzcJgdLRQjffdDvpnM4Az6PeaSmJWnRdMJs6MLhtenDUiEjaJCaNQLPJKKbIN' +
'bS8nuFAShK2rSi1AwB24FuY1XbCaSKdvmM0No9sr50mCGWaxDLOdZ7vi2cCF74bR6ZUagtrGz+Jwo2F07ZaxZW9AB5staMAGjgZe' +
'QLcR+LWVBDMlEIao22sWlsrzhE4Z+isuEzcOCZsguVBydKELCkrtoC1B0sRVD+ELZxpy3O2TPJVA2g4NlvUkXiSu30gvMPsORLjx' +
'bB6EIlN6UeJdQyAwLPKIAhpEhqnINDSeHb462j/Y+/rkdHT6+UnzaXoxFITuvSQUDm/zNDS+2Ds+3fvJ1ycvR7t7xwRpCKjgqkme' +
'H49evNp7fSoS4fYQZpSPrlIwe3o0SeupEpoMyFE4SuJpQmcNbrwAFnfUveDdhKTkKmUjUI2Z8JgwiC5FORAhW8KGhUfl44KZp6Fx' +
'sP/6R2JYatqa2zxMyxYP8EdNE8auw21u43TIqmUYgQexS5lwAirVgbroXIcvipN7k76OE5HUjcN7kz6LQ5F0djXnST9n1KSUFihd' +
'nnZdUpGSnU73JsbNoDcZ2IZWMgepUQEpyW5oIvQoFb2RSQPgFYve5PO189liMhHGI3z/gBUlD56Gxuj4ePTV1599/vz53jEZF9Jh' +
'ml2a0Uo6YLyfA93p2Iz/xibAeoGlsv/s693j0Zclq1ptrN49BSwK3kSgYwb84ncR/MafxEV4OgyYgopVLHTaNjviNgfLCYZBTdQk' +
'sHIKoRHYU8AiKYS6cdh8nxsUFRglhQfzEnqd82BRfC059Gno5LuAfBRb5c0TxirOgqhhE27k6PlXgesfBUs/PIZF9O6dJXNc8/R0' +
'2bCJgtrHGSlmnIYA3RvePGnKfBcPyffSB79DeUawEWTxqL31yHGugXjxsAtM/chxLsAIXEnnXO8U0zgXjB2bhsZV4F+DhhBKHq7J' +
'haBsiCyHJwiXSZiFmAaS6oPDY74Ov/5s//TdNDR2945OXyphIpMfgdF8Q6YAWINq3GcHe693RfAYkFieLyIXYk6On309Ojh6OYKV' +
'ffh6D0AQPz/5WgaLTItU0miVBMph53BVTj0WlsRBdXi6p5ZhD6P4etMyTTMX6o5lvDnMtRQ3LGOruQHiecmIhXQukxpmX01sG6Ci' +
'YXVahtlTDps3jriNggbQ9eYFqCJxL0oMhsy/dtgNXFwIYXbafaMvyCSPxJtdwYSxSfhVTLGRbOZLErTveNFQC8nLb7Nn7mazQipr' +
'DKBy0ri5oS1mgKi2mAE6ULzIkhg++c+hNo4j340lUA5hTwjwyWO4PyTlkqXiJMD1ShIs6QWvYIlazPlIzdkoZfVu9HfvCmFMWlQT' +
'eKw3i9WglUPs0rB4HxdNqNbUlMnFGI/jsXRiIsA8alrT5KRWZFcXQhskkKC31YLC2obd5TP+U1DPnTfXlX58b+mrC2+vLR0nplD2' +
'mQVPfrngSXyxGzj70toW6Fi0jW4XK8X7+OpKmBDtvi6IURb7QG7N/jDbYNeMXGPqimdGpVQsLWd8+dXnFUjklt3JVUNhrYzZFVPX' +
'I7OrB+eYiyxYJdAByF3Jbk0K+djBnJ/RwuD4TE00j1OWZB6n56QQFcUJi4ripBQFNwaMcuPwXKhs1+32IFHMju/naSBx0VuVpP5f' +
'+EnmLxm7yPgYTGyWEl8pybgxvEhIOnA0PD84HJ3yscy9Yecmy9MQjJ+vsYoUGnh6vD96/eJg74SYor+AhJtb+NYxHvYuE/6A+oYA' +
'phwWESldChgliE8lUammoDPlI9gYKyeXzz+UWbG9/98wK+s4ECk7rpE5iW7CtchVSa3L2A905aNyLEUnUcfUC2gonURdb9rkYgO1' +
'cE3CP/oEnCgxZYaKz6iqv5wueMKoOomqJDSbrOFFd1GqAyK11SudMQkvPRWHvTC8LOcKxzS8ez0b+tfpw2/wkrnKjUvZ/xLzMlgx' +
'B7H7JWuQdOnk6qLBRmcLWZ9ey+g1N66Jlt4UorctZHZY9IVwuzQN4zEN8SLmGJ1eq9EINuzt5g8ts7lp9e9xAsVspRqW0W01QNO1' +
'CaNS72iHOZpRa7JKCJUqQyGExxe2A99s68XtGQ31/DB3L+wmEoMvaZIEcdJwYah7MNKDPpEbEuZ407IGxL2wyVuQmwz1KI58nYR+' +
'NDSZ6cEwNwIAP2RD6QvxPbGIscWF0YycAbJKpoCQsbam17aTAkgQaywwUO242OD02kYvVSlH2HaNDE7DEIClrjft9lZ3o9Tqnkku' +
'VkSobgBdGvqNataaPDheiGV0lPjAXDZcAs3aKXgB0t4XwbTqoBfeflIEIGEgDQrW0EfhUOCs2x9Gfi8CwLFfkwMS5Vniyxw8D2Fd' +
'4kun9Kawo8rOZXom++JdFgi/zqP4sgCiUfUEwVFZyaP4km13+55EPA00uYCUFl8+1X/7Jz/X4CwHMLqj45H2Yv94dIwAbPBLOzn8' +
'KffMALBWAhDb3tVeI3zd6Gh0vHfwkkH//Q7QYQuAJafsoRAWRXzZfFs+p4v4Z3JtTbAaIT6oWVNvy3WqxfADWKK0sYY8lSsfVLqg' +
'8AK0zWkTr5HNIdh1FJFKWD+i+Hrnk5UIOwr8jlRSUgBtmk8M0zS7SrsRAUdJUQAs2nCM7W5uYy4Y6kf1F2N0GlDqDgeKeWLbptnM' +
'/a0W4HeyDURk3txgGN8S5NTzr+iUJvAh7njc2Bd2RVXEIxoqt0YJtedjkF4qi6oelKoKRKdmS0DDJs1KqxcXlzx/Hp7+/SdlV1sM' +
'eo0TvfQinp+y4wo8LOAt1r2IUz8CIeUjEdzURMIc+3glncrouM3OvnscySgVs7Rri8Qj6aFl8sRrC2W9e1iZLO36Iml0+eAiMe36' +
'rmc0Sx/cdZb4oVOkkuV85mV/n+qfHb7ee3YI3m34L6TReuvZy9HxCZfX7jCrrZlGNaq42WPQw4C4hIDKADobgUqJC/aD3M/Gg+Z8' +
'bSNHx69G0ET8lzfw5MvD413ZwvuqQhzIUjU12KQr84/9NEuB2yo7lPPT7ES45UUAsBOOr3l0QdN1WNnAXM0hXanUVC3jsXvhu5do' +
'0Y3fHGm5kKalb+qtUjptqJVC1rYFHsfLowRhp+DZRwW3BwjtYx8sXFLufmUGFiKJlvmzOdhNzWgAOFbxbBwzzywp4mWDRjAoRLiB' +
'UN1l5e3SILz5LANpKpcBoi+rKPM1LwBg7Vjb1DLEdfZ8NBcEfUUPE2AxmxuaB44/LwAYWmPYmGi+wmWC/jeLYE4BtZtDRoPBBPjO' +
'AJhvTKJat94DjcxhN0PEakRLzPAe7ohv2oIIUQlTaFiRUrOdy17bQgVruwyvvXuo6S0OHIr4nkYWfw6uZJ7h4uNon3mSFRjcpWgA' +
'qd75JD/fq1R3RcvqsbF3R6wFyMqvaSVLUwehXYgULWSr55UfLZ6HDG4Olg5NUxSgzPwIbEapN/XBcQlz1ANOTeIZqKSjYvksRiM1' +
'Nw4vuGcefh1IAm/1KoARgRQ5lw50/ghMp+/x3UWjyzkkyXMhJV+TDdOU8gFNXFfbIr1QckFr1y9UeWK9e1c5bwpB+UkpO/6wbZCf' +
'h3nfH5ZTOfVk9x9Yp2xsiR/CtrzlD5roZIpGl6DRWVA9UMB6q4ewmhtgl9OH5GUNKlRc8m5Vzo/Tp+w2vdibR44D3PUJ+wIFKkiv' +
'egPRlHiH54K7Mxi/JrEbL5CwjumQ08WrOMzAvw44vJkr+wIwg1OnTKqeIqswZOcxNg2S1SCvgtq4oiwM4MrVwur8atThMOdyd3EY' +
'Vsu638eG4pM930lMHMg3U0MfL7JMQNpr2pgtOaBODpIBlyae3mqIFjzVZWOYW8AGtvypDm7/wti99D0IxC4kNAmym6e6lgCSNaTO' +
'0anz+KY2rvfdi7mISOmjiPHdOykcUp4lYK36L7NZDlcp8ffzOEd/7AVXGnbP+RS6hlGfPlEx9h9vesHVE734oMKAwR9QEofNry2k' +
'csisdnYiLo7rKmTOUz59omDi1yDp17amioi/vjZM9+kTFcyesamrwOyrNa+vI46TT5+sKpIDzxfKxU2b8huqkw8oF1GCKoASmIsC' +
'xXLPiU5x0artY2GfCkcX7BMOb2xH7h1T0xqyKcUS8JDueJ8id9PZrcmpP2Yif429DXxqbdufavxdAD+ePN5kKYRPUMhTGkRgPj7V' +
'WzkeOr87PLHB9yfuMufTSRxlbcCjHm4bvfnyU9YM/UkB0Z23cGVN4zhapHJE8KuSqcLxPa0UwzkyNi71jlT4SK3O+fe1rkkwmxzd' +
'EoUYPwhAnedVXAxw5p2Z5vnC0N/zQx9euphjEjpOfI2qDvCm3O/Kb//o5znME2gDJjTZZJx7olGE9XV9YNpyVg6uAEkM7HzhdUyl' +
'og9a7SA3LXsZ47PTLEvxsGj+cAaZ4FTd9TMagB+F2vB15fGz8PuehFyeeR0p14wH0dP8LZY7MGAUE+9b0+TuF1mQalOagNI2d3vH' +
'fDVY0r0OkwwUdojivaHqiaxb54ms6sRBU4ccelZEq17lt0SsoFrfDzJ35b71PX1B8J1U9AihDusahxC8w7lzE/a/cY1buPSCXsL9' +
'U0ON6bERTyapzx5hdwoZ0M2aSF1p0O/WR8fD/XRUpzmfaGXCKxOUD0vBWcYnq4f5PqcZn9QOeNF/xrqi6/xolDpS9KghB+l+rxrK' +
'pYL70SgoJAB3T+cgAnl2EYReY6wwe3PXGRcdhjd0djDqzdr38hWbQX2tnLsErFjRZLaLLCep0NanjfonxXfvxJA2Jfu9+qESxf5c' +
'5SHWXJpkNN6R1t5v7n6h0TlN4BwAkqMcMILws1fOef5yOVefLts9tPTHeHyJtJiGEqCMVd8b5y52k6UvPDmC9SxIoTI6G/szLu7y' +
'NRfdjAnYF6YLUu//dQ80be/+/OR0/9noRGtpoMIO/OjBy9Gxdrz37PB4d68mm2qYV7h0vr1Pthdm7csgDMuivTCY+FmA4piMhj+C' +
'FDtrikGJXqkYfam3ZFEgEH0GidaVxDxm39uizzDJuoIgfVWyexTSG/Ay3JBFznlIc23LcCWuFvPel5e/NtT2Cd1g+2m2vowoXV1G' +
'tHZA8F64Kj9N/OeghvOQQagf2eKoQjoIYWDr79XVCeLhoufJKHAvHTQHiScazIefvA7cS5DRLCLPn4B7QaagKeOaT/PfSHR/qQE/' +
'rih760CEPzsY7e5pu6OTl9rB3ou917snQ+0V+Df0E+15DFsX6fV33/7Vf9L0FntTOUriSRDiYcCFkHBZi7Cimb/gPfCHmt6S89/S' +
'ESYlTh/9YSRMZ/AtBJeq5vlJEmfgfRhy1a1mXs8ILOhTDSKCmrS4F1t6Xsd33/78H7VXuVB9qNVuOl46VKWBSKlQslh//18itvmU' +
'Lvzl/6mdouj+TTylXjxkLME9m4jXBGfrfuZHKcgw4lSjqL1W7JGy5lSvsvH85jhfI7DIGLyuVJ2L0U1UzpL+zf+hsQxA++cB5ayo' +
'G4dUi+HA+GYRpD5yJELmFtGrYEqzOAF1s/k4pomHr9LVYOM6CTJ0lMq5jHvTsOYa2YUfNaCdBcdFQtXiWTy/yT0UMWd7pbiCckEh' +
'SsHQpStFU9AKmvhS1pNR44qGC9+BCBnEhEdzYQeoT4Kl7+k7eVQ8p26Q3Ti6yW/9sj5EfVEZjYzmVTEZknR9ho/wIqO/9N1n8WxG' +
'I3x8m9/ApLAZrTzLixl+zR4OIwCKC9gUJ1qEl5CIXvmwLhNDl/mLjWSccaGRRbWgC5rwJys2uMqtFUfZX4ICf06zdsorCEuoLA4M' +
'bbxFd7dDfT0Z0gnUNIQ/75sGG4PcR02SFBwm+UmC7rUS9rgDdHI0jpNsL0nAcKp2DxW87OCaq0+1ijE5Ot472Xt9uqe1tOPDg73T' +
'kdYYac8AuKevvTw8Hp2s8Ez/+Sx/sxN3Rqq5wAz1tYs4oWn5AXDI9DuolsShn1ENXzbxViFuHPECbAGKvjA9X1vMKOO+cre74DVH' +
'3kYNKOhQC6I0o/iEGGt3/xJmwSyGGmMUTLDHRPmIOAlcOuMvlQhLBExmeBFLT+67o/2Dr74+Ot7/6d6JA5ASb0M69sOhbpnm//yl' +
'Tthtc2iZJtGuhza6KGG6eibtegNQzlMy2T01k93DTFY/zzSY9KlpFjPBOYdjoRPuFhpNqSGnmefcoibteMWcVqE6i1Vnm2obe263' +
'X8zUK3Ssxzo2IJrM1PNtWulYIZPNMlkDtWM2NQe/s46Z5dHHCrt5rvFg0DfH+vtPzndwHq8vfD88jjMHEsLvk3kQRdKtFQ/cTei1' +
'9GwuaUgWe/TmJEtyhoahIO9Kb5ucJfGAo3q+CMOvwOqp2dLbeos7ZsKoV3EEqqktq2nMqXcCKkQNm+imXk3Kyq6kg/2bL8svR/un' +
'X786cfobfRP+j4ZHDORl7ifM+bGPaz8dit1ImKKG3S3cKTx4iP+SBtmrNFebxMADmmajTNqQmrmfjknmKClahSa1of3cFVg+PpDn' +
'iZlrvsE3KeRrDlkHEj+8+800gLfcJciesM3gxZpqNLz71UwDMtG/gD68L/VidEWDEI3EctiSQvcew7PY+5q+F5nWWRAJX0N+EDYK' +
'RWz2TVDO42fFDKVRfVMOEuaahHGcYNxm32y29JfgNRg+f9g3H1vmU93kD0U8rNnSX+2/VjlciADhPoYqDc5lePlcFeR6ogChv8Y/' +
'udrMJAjBFEKePtf5OF1XhYTAx5yZ5+/escIqruZzFY63D/EXjcM4zqL8TTtbZuuTw+GVa/mPswjtsLNlVlbnzVJHHR7hj7r6Xpz4' +
'FNB4ykvmnhxYrk4elbMAZ/noUZaK5lWKZHzSsqgoq8sDd3f/5Ojw9d2ff7F38EhX9S+ydEVWSTiB387Set2KVc6jofQ1LWLenA9O' +
'9zR05lzaIDWLoKAXlK8D5169KnbNlAaF7v2puQSCj/E4a2rj7EOuqCyb29TGbkWK0ajeqCr3WhSLwRnRUJCMVrYYT5MVcjfMunQ6' +
'cGa5N+zfY8ceDIgWOSq/wR+pCDpXksBam7W2LX0T/2tWzTGikjUGNZ02L2zTbgUb6BOIWg41W9INUNGSggcBo30aMy8hMhBMLJjf' +
'kGNCTUItGYPOYIsl5OYjajfPgnMDj201WZ5pjdVLr2z20i2breDTVHL3m2wRonrQPLn79SyICbKR+Jo0iROKOoz8WYmLFKUskX/l' +
'4sTiGMDVP/MbbAA37Ty9v8xGYTCNHD2B90psKAR+RlPUJHP0WeB5oa/LnsewIrdNU+t050vtECDakjgiKY3SduonwURfP5ZIpxDU' +
'ztua2PqwYKqDvYK7+jVD/GAjypHkuAkRi/8sXCROX60Ot3+5NuTIyHHb7ksLOlVmmgPPUeDAl5mfRAxlNrz75WxOPQErW5pooc1Q' +
'nFvmXKzWzocvwra9ynpJ7IoQtkUYPLa7O2FxZ4TUCYNNu1sGsVMHOxSAgZO+u83GdtwxzfqxlZHFQd2+x1xJ9W0T0uZG47htNwsO' +
'bvLQwX1mTEp9pgD8XYxjLqpWAFQvFuNVtnDusm11wX+U1SV9wkZ4iwHmXizGFUM4MSrNnWo04PMoKirVBBaRTHvF2OxiMV4z71t2' +
'/ViUVxX3AFBcVb0aQze5EXuwEY/pG++CRkF5Ixb2OIysn9y/yZWNhI+tOhvVVof5yc7vIBUoC3hZRl6rIsaAVxwgQCAmANXHglU7' +
'sEt5sU31GJPKiPPgHoYNYgv8WuKni3Ady8YS6StZIu73dB5EhhekEOjl1k48onBKf/ftX/yCGxKNuIBCFwpzUFUx9XqhhKF9FoON' +
'SZL5jOlSngOLzcofemtb9bN7OSUpzKuypbUtz1IuBnrK5NunQvdZ8nktPX+SH9a+x/shfaQdJXe/WeaSj1m1cUYWH8TXOcNo6Lzq' +
'oaZ/Ebt3v8ZXN8i+kLIaQzuE45OVLEc4DMZ423xAJXys73uEwBLiKz8J6U3BMkI8gnNNT+a9qaRf0K/qF6iyZ2BJlE0E+hyqLEBu' +
'HGGEFMEY88u0ZBw0lwbrTBxWdgIf5tUeVBThGZQnrsyA1sm8QJlGCOwTjQaRx40v4HmWqW4WNDjUe/48cC9PS9dHfDyO49BZfz98' +
'pKpCwGXxHMExrrnqF1zKrpkWwRNnC0y9hBQcyBDUwVna5sdXuLJE9c4L8werN/NnKL1JNfh/MhPMBk8L+c+UyzqzVodZnzWaG2rp' +
'RXRNIATKXaC8jPBuWiF5ClFWiHdRFqUiPf6+yXI9lbuH8r7ePTQMgwsoqjT3u2///I9yoipSokkH2zYYTrmjh1Sb+ymiNQoxMBMK' +
'Z3e/QjUTeAEIFcwDfB5jnEzhilTnU5slbjlz43pH8TgPStFOcYoxIdECb8mKLt6cau5i7C6FRbUrjPf1Dnr/jMPwsWM232KxwY42' +
'Tnx6yeyVhdby1On0zc268kvQQ1ytbAbvBa98L6Cw3yqBDb0xT/yJn6RtnrE9Q2PMIS+oqTdZcvasjgO6SKJU4g11+uaw0zc3JLpQ' +
'RpOpnzntRuAt4YrIrzYtGLpGO/WnG+CaiP/L1DdcrpOXE0rwngTLI0hiwjxLxOF0EYCkX06s54cZdRoNVmFbyGmbP+z0zVanb+IP' +
'uVOO46zlYNNbmFGCVUDk2uu4BMNYJLLnW6Y57HbMvAr+OIaXPf5yhr8RvlJveYukpc9SYKYDtz32bwM/Qa8bxgD9bFhNvbYoyO7o' +
'/Kqot2RvdM+fNsVWyYJvFn47o0DiPbkzPD+lrh/6TFsy3xKBe/kqdbZMgj9B1JE4qZ/tAxt6RcOG+jiJB6UFLw74B13S5Cpadg8o' +
'NWElMurgo+wkXmSFYlDoICuQ1WJub5G0bW70X58dGYwa6Tt/fcyFyY4iPs7Dn4U0mDm5NH6HU5cioyPl3Cgu9nAVwj1e3OoZdlZw' +
'W744e8vzHIMJ4tlFuoDQh5pOTvkQVbQwMYGqV6lIUhn0ghF4qs5jlY5K4Z54+gIhXyptqFATQXn0eqSXldV0pp1WyMJYNI9JOYA9' +
'AAJLxeDRvLBV6nH40NJybA5ttrr53337l3+i5fxj9QQeai0ohb/15c1nr7uFanmlbDbwI9eRq6v5L/5Ua+ktJblUjRfVlJ6QH2Iu' +
'qtRbVumr8m71+nsl3dAVe4ttUbPbJ1YPnG90CrwsuJTT3oN+Za68lz9HXwXjhGZ+U6sENc56JumaZFvCI6FBbzTx2cWCP7nWGmlq' +
'2niRpFnjy02bvNwAeK0cgqRrk84AUGZJ1+gKI5lK6i1vsg1OSu0+ATmnMSAdY7Ay9WSyRemgPvW6y1f/JbtaABlqDUzBR0+CGbMM' +
'Zfcjz2fM8VDjbLU/g2tMBluDmT6Bjnq6oMCtxUlEC9yzH3m4748XUenl5XgRlR5fcqA899J58MvLPPGvTnxBMeCwr2WAudd5kGhT' +
'97KZK6/CJwMMKTSKoxsUS3fEi069QsDx6PWP9l+/0A4On40OtEYRnGOFMsAhWI1pPXxWZ6/q6LSHKXOIt/VNqdVBtDcL8LcIzqfm' +
'fhjktgA01WZ+Cvy6e0GvUMNKgzf9lMCjJlx2vln4M0ZhkJ8Q+X0x1XiRTvxpkKJmZorG6kG0EHdkPzW01350sYD1AW4KacDawRUA' +
'WHcYncH4u9/geyr6hMRVxRQSxMpKfBpqjSmd+Rrc+5pEm4F1vBd/gs5UQ+SKfjMHk2YA+EIVJry1+UswtdBcCmpYKIQOpgHS57t/' +
'mflJrooAE/L16/1nP/r6R+DwdxxSz297NL1og+5a+8rSd/J0OGuVhIhMhzgGQTTNc+Sqdo6uE4aGtxdlSeAzH0rC0PWVnyWB6+jM' +
'Ip6gGkUQTSHpDa4mGXRCr3KJjmzUq73T4/1nJ87blAEYMZU6naCS6lCnqBwHmEdX8Mgf3f3zlR/qqrvllEZBFtz60NQGMwoQb5vs' +
'7Tx6907Xm0biz0Pq+o3Ns/9l1P4pbd/e/VH77j/c/W377r/c/df23f9ttre1r40/bJ9vTonOzZrhuJ81lLx/mLYgWtObRhoGLrr8' +
'7BcFClc0DDzRGNGUUiOFqZHTgVdnuNrTKPDA1nJ894sUNooXi4Uas7FncJNiVRGoBpSIOGudL6JmgTphY0BNDKaD456gNhHcR7ny' +
'JQoJ4/Eb3830egxr1NUsdME3IEwqRgXuJe/S4059ETi7jnKv9g0MahINZ7oYhUFNgQqMc19MgEFNoiFiQjEKg2RecCWMDHshjQiV' +
'UoMgfQ44Sn4DG9XC+ltYSQvLa8kc1e6BLJPHPh7AuIqvJ1a3a5q1GbCaxyakxrrYT6zwsQU/sdbHVm1mMW+gAbzvMXtoWOlo0sRD' +
'xXT0q2FP+t3aYvNB8A3wNIEZM940+PUk58Bbg37XRH2HSklsaTjwZ0fjs+zgX/hkk41/4ZNNLf5ledmE4l+Il9MnftyH7Dzzk6nP' +
'aVQjDNIsf3a+OV5EzltEh24gdqMRpAwmEtM9hb/Ds/NmVXbgq/hOpd1UxXCFu1DkvIXOD9lAEEbX+EBwssbHgVM1PgxEsYhhaNgw' +
'CkM+JkSMwDAfFZJBUVlKcHqHfJrf5xhQ2O8zbBSLO0e4Z/zG9jyppuD7kjemGu/gR46zje/HYegcIgUxLv2btIG5SpDnlzk1ZIVe' +
'nquSmEvfn/MZOhOHic4sFYiO46OfV2dHWJDTMOQEuWmATClPgW6GZMVns/M2PZvhMIxZT9vU4Kvzvei0pO0ds35FYGvPfDEivlTs' +
'VTWb1AGB9KvHA0tjw8GOnfu6UG11UREonost4LN/yQyPaPVk5DFiyNZXesbKwMFjv2pGkAXhnLWpwfe47BIf0l6xuWFMPY60AAj7' +
'XHqKCsQKB1I4e/A4PMnihE59uK3tZ/6sUWCEmnjiq0h470WhBT6mQDD+4OTwNWB8pf49NUgWCqo4O9ebRby9MpckxXtRsFoQBVQi' +
'iOYLFefvnuTASZay4BHc1KKAq3znI8dj46CpxXWxqgCbXvnVmYBHeslGcyZRS9HiFoS2ySQINZoFV/GOljPm8BI1pSnXpHXjWcw2' +
'FryagPNozxcewNGxtB/6RAumCxpqVJXL5EfdnJlnpDXWITxG/X1WsOk45yRiRSw7rYojtjoxHwFHnWiew0/SIM14yjR/dpfulQqr' +
'Kq1bt0SxddlZk0euRIILl3EAweSmoTatWXKm9L5olSNgTuAVqoHAXUHkJ/seqaEcDLh+uXJdKtlznbx4qR6R43hZwS1hcvy5s5ps' +
'icKyeC5eXnL1DH82z25W2kR4wZUQXmFCFa8DZhIDdTVBQZjAroLqdU7cHNkLm6H9AT61wmp+wx4DgxkItpF7ZytFCJmg76rxBFZX' +
'C+8C/ayeOSRQeg2O7x7Q5wT8mxZ7nMTXequRLzPYNpxhc5RN8FTXZioKCXsOTB9SKbj1KFU6j1M9j1SHuBE4jmM+1b/79h//N30I' +
'HxZ+/Hv2YePHn+rDRtCyACbjX9QGzVRUptUNkheYB6TFi0yp9RCm77Aote1s2BRglcX4IVWki3G5hnQx1vPIYh3sJqJr7B6MWpiv' +
'rzS9xXlGbnr1HDDe/l/q3m1HbiRZEHzXV1BZqAwy6MHkNa7J0KRUqpa6dWulatSNnDwFBukRQSUjGEUy8lJSDgZYYDH7sBhgdvdt' +
'gEWffWicAfrpYF/2YV/0J+cL9hMWZu5OOhmMzFR3n9mdOqdTQdLd3Nzc3dzM3NwMXjJlpVMFG0H3x4bCowDparORKXM7r/OtfJn4' +
'MkgeRu+k2cHLMoYIfJQ7yNY4XBxmIt4TtSN3TxtzHZ4KsUOa2jKmkCdmsvN2FUctby/LQPzNRZlBpNDdwO05LYBL8jRVlTM4XW8/' +
'wF2fiiqNq9bflWG+FNw58GaQtMtf0uweAFAEarbWBwTgyu82vzvQWI5lOiLVb8mbIJUGXKDDMwDcyjEyx9e/oFckT7CNd+noiqXd' +
'+PD2neKVm3NJAK2iRYvhn1ViM7LltqUQUQQxtIoufzWwijKaRKU6uLoBEkHCIUpHl81SZ5WJ63zSvnlijLDP7HxLniZME6htsTga' +
'oGp2iLxLk6oRraWRt5ff3pCYNy2NceVqZ4qLZhit1OK6Up9pYt8tjzZnWTxXaWJrULHuygRXERsy5zvJYFhZ0GUzItpDJBti05wO' +
'3Ou9vCXuE5lh93tg+G1RpYq/XRoAUAmRJLXKQMAR0QRG9zgqYR1oQNuNmd15jnEIwdmnFMBVRwkUq68ktMiCXEPDMM3zSkBBWzSG' +
'MhQrPKpNcqNTHjY1RrvzL//lP4EJpwiUnG5Fi5198evu6OiOM9MdfUR05JFuE8Z3DS9yDUH9mo1Zcs/b7WllvkdTeynU7eltK+D9' +
'WqT8xQjTdRgU6pmM8DmTyXe1LTl6pCwOty7euimBVpo6t0mA3m3E64hev53X6MU+i/P4Bm2g6alvPhLOhv/lf1Eu8dQWvTi2MLEY' +
'/61PK0X9rqNjZZTStMfMa3DMIEjHJXj4s3d2dhqcjAVfbGOCDSYJAwhhE9c/pnVGuXMWMWk9i/ir+cGd8/qv40zfvrjgeKkWH7lK' +
'nlXe/ccjdx7DoDouUNnVf02h/NRJHGWJ8WG5TcW5bxvX4OEOWCN3AenUDsIbo9nKY2gSbHIaMZM6M5Jbwkd4F5PS2XWboXfMKohz' +
'9HsUaKirr39ZG8ow174RldokYpbdikF9+dL5LXO67HBDr2zmlY287SZebuNtWHjlswpGBQ1MvZX5nRt8K3Pvw1aN0rLh7uzH0C3w' +
'EPkxS1cqGpl4VDB0goPnvdNZlN5/boQlnuBfZo0SOubOKRIbae69csJ3QJaRGIXS2l74WA6XCcA1hqkxT8PtnjCsknlRKHL7mfL/' +
'X+13UpS2//Q/KoJMyGjBRahhT3roLBG3BzCg0yXlifJkiQyuN9ZFsvaZdSfRoEpHe1B4wd2ZWSM7amz3Uhx9Y//a5prDhk2eSViQ' +
'RpGW04r4wQuptKHVZvMu6hf0Jkqv1hLy4ryKGnmRbiBGbLAIquyUjLXCoQQM7nO8naJ9hoO3jALoH+g82CZwT6GFGYA2zTCZJdtM' +
'hO9AbVmbPGLnapssLVIw24ruG2GQJGq7hnuSJGrHYKo9jk7Vj1nBzvLh3u2DA1BKDglQr0wgvAX/Skhs22NtQSQyLkoxovydcS+9' +
'/WZ3ZHGAAGvQy3o8t5bg04LAu2clk0c7xVuXdLs3z7O3bz7AtZlTRf3ptfLD8x/aXHiEp8mmyLhzUHjZMiAblkyvdTK2TK4GkwmX' +
'aZqLE+zyLe6K202ndgUDHWU2wTYHiVLFoHD5EXPM/fpnHgl0Dh4AYx5jFC9yomgyD35V1mVEtvptqU2RyWol9PZzDEeqvGMvI3I9' +
'zsOM0vWH9GOaJdEfVMoT1/1BIzf1b38sv/1RI+H1uCxJwpvy4Y8kl7/k8pdVGoEvDOOnHVKYYzDQgCS1DrkMcCs2mzjyJTQnIq3g' +
'YgsiO9ADNs4gw1BO4By12SYBC3e/RvcSyNrB7rNkSg7+bpnBZu+zlKVVPZoHYZArb77+D2/HDBxdh2mOMj3loME+FChFmkFA16IK' +
'4oo+Uvz4h41H9vVPG9ikLsG3f4P3b6ky3y4CAn52WRagI2pGIUhRGKfrwGDjdYf7MBs/3KSKjDnNxZF4XHHZWBATA6KWUywJbsTL' +
'x1mwXtDoOQSZ3dCovJGmVGA6CQ02RemeWgSbVzTYQOPGNYG/wqSPfJFYlsmX7l1rBgwDO2sGbSAFC/lTDe5j32c9lOdq+/KCcuG1' +
'X86vCXtzU77540TJb9bhu9JrGn09e1MlTEFNWKODHGROCDZBmViDjU+6BUMh5HWhmGEBAvdgpKZMzDdhIhSUg4O7eZok6RWSOorz' +
'wq7WD6kmPlTIGS3zG21qe32h4JdjwOHwsE7kMw/kOUZtDogt+2ZC976ZokAMea6O2ZqJYnAAlZeOGvIlMq7NZFA8HvGE5uDLWKSh' +
'iFAGZ0Xti7NcNoSvQsa0oGVth54PmdAMg8dqc1ozYa7BTXoIujAhxsHU8UwRoYLP8P2cby/fE7OwdCm9aw1sNx3CRuuexcKSvdWX' +
'i7T+pZH1q5EtsajLibuNFOk2XO5bj5DqEe6jsHbYbxbRIG99p3a+w6wjBr/zR74TqUJIdTBAvqtyepDvykQd5DtQ66Ei+W62jZMI' +
'DLnkO9wRGYRVvGDaYphGlHw3izbxddnQLIow2DS+z9K5lG4aJneSfgqI0IwJy75BhAMrSzUbMLEpzZmn9DYPMFRW+PWfo3iBEx0R' +
'YFtulibsnL+2/Nv4UttyvWM8QhYnA28w14e8TWC9B9iC5sUWHbuz4oHQHvFrVQ8XvBvzpHwwimCBB2K+33n55t1PH7iz3u7XD8//' +
'8OHk/fOTxpgxD2DYVSvH6PLaz4WPIn39Zm2pQRRZeoIyp/YZIK0hbRfNim0WEAU1gKPn+Sb4+uf06Hke4oYNTGfF3JED5iGPAf5g' +
'N86E1wcclhTZ1z/lUpJ1OEXusCvvX77ggyJ+0DwMNnSfrkHX0UvAswoJuGMPwrn/Lg4vaPZ2Q9eqZHd/QAMs8kgFompIRNZpw30f' +
'MMjOkq3uBxdkWXoFEa0EyGAfyE/b1aaEp3ZW8RrPUvYCZcFDONTogVA3iQx0h8IlSxH0xWshfMXjlEnHCkyROQ2XzbnDdqtymqwq' +
'5yCcI3JY5m8YsdclSoy17dK5fdxQnpNXokizUK44Fq5a4qKbm/qSbBYAdDqaJnwE26WuFqrunQgKCJM/xBlF/hEkas/i4VLuH+6d' +
'uvurbjei3lVLPZP0rD0Vkb/xqnlr1ZaaVNT4paPBjZPFgmanGwr3h9Td0psmd1CYkvwu2AoOdvfyLEOWC/mHBbuQAmey41+6wea4' +
'c1ZH44l5+NmxWjtJLq+7iaZlECB8QbRNUFjR7K5WGQrrFXGfgVtBOwXqE7huadOqesKwr/Hodxu4ncWzlGHyjDCYpVs51nkNXKU9' +
'I9Xe0CuRhhDA1dcuN9oHqDkr6/Qy2A8WhiZqGyk+38+kyU7k2UvK+UikCQaXKc7Lo6oLbeqbWrvosNeO8fTth6//2/PTdtvFA6LO' +
'7bcvlQFWtMkjdkWO5bbM6CKjZV7BMuiF2l9qSlBsgyT+VSSrDdqu0e27kbs7k1uSIt4Sm0cavD8SwP6ulfEK7oKDNOKcbz+oKoTG' +
'XbBg5fAFeBcwuK32IRVulHcB5MD4Znwngny/ZhX4VvIQ0EzZeKDNWBiUuKxRa0y9z0bNW6zCg9zf5I7ACVEal3Gu7UMA1VpI7wYm' +
'sTHbxdH6Mw9+pVlpGnsInmAT5pbwbxCO99ikH2yRbh1HtQrxXUER20k7Je7uYrnlP4A5NOWTB8FlMbDvmq6bmxLwM7ZvPADqfct0' +
'/1xtlbIe1Ojfcb62IfH3mLE1Rfmh9AG8qqDm9xAjjWgPNs78odAl6aFTHo/fwx9g79582yEWTFBZR+Fbyj0tMXFl9XBisUFtySPO' +
'0ovX0g5PLW0vWvcwHhA0kAp/CwUQysOI/Q37StXC/VD/li2loW/e29jfczept713YUICUZbsu4be7skZs2X9sgUndJFWc/fE9FtP' +
'ARsa755DQCjEru7cuxfA2uaJXL55afNcs3cPFMg70Mo9s5qJRa/v2QxQd/iWY+42HeVufINFcK9s2dqEpM7c2QBmUbhPeK0yONx3' +
'8P93Bge86h5oRQpJqO/lZX8/SN8wGrLSBs6MD2Ij2809LdQUzLvAgS/g6q/FFw3GHGFQxoL4OsAgEBBCgyV+REP1mLEmIjzYwaAJ' +
'0ZMSqhQxzSacc2FWsUsI+Ruv2AnX3VRmgTryb2CmIvD5nQcHT1rODXhQkFl63dGUcRmynYc5b7o/g8y7h9FBf3lqeujCjwjWV+UH' +
'37+gN9oTaGN8QW8qN6FSs7+bQW6LbxnPnBavtwWN1MdQMbpXtKLrbQ7pgv71mkBa/H3aYKr6KcB6ijsaep6xuH1oAXta3Bm9D8vw' +
'AH5VjW9xtmi3rbdoXZVksWOjw67c2XzLbH94w3cORhHMeizl4APHgWcqZHkKJ/UwS/c3xZKhfmtbrNY3N8YyzH9jW1jp2/vF8tF/' +
'a7+w1rf36xuko6pfUKmtKW5lgyh3ePQYzAIFvYzfnp6OlX/5j//5SCdKnsQRhRyLQREkyxRPoGbxOgIj7QaaBvCYVbDHDlKaixfc' +
'lZ+B8L5QMRNamufP0u266FkEnl/Ha9S8t+uCo7UHOh6oPBS4/nDgKyzzjcg3ofes++B/E/pN8Lp13+yo6MQGrHWWcOfJuj5ZR0NH' +
'bRydX3cp+Oh+FHhv/zYk6rSQUGqi0KLqSBMGTMVFrhjsB9ty/natp0GvPdIAXMPU9szBB3VBTJv/Fp1o0PuuLkldaJ/qf+NCKp8l' +
'PnHn0vrbFtZucw9catj033OWNxH7K2Y9I8d/+wmzg/oDJ1D7CdPJ0+fvP/z0/kQ5efPyNeS/a410d0pXyuXXv0Q0RTevlRLkOS0g' +
'qDH6qgYKqKN4R6YsN49BFUnougCXTAAS0mSbBJkG0QhDug7YJd2crpdg7FwHGMlUWW9XCkvkXF7nISy4XbDJ0kvKXUWkvM1H8Pv5' +
'mq5u0K8jzZVZuqZhmitUuLNheLxmPDEl2TJYawiFMMegY4AsxbydK4yUsV1HGL0M/Ub/vUdc9HBbY/LPNFcWW5plEBchR2DcUygv' +
'myWKi/v781NlRleY+Q+zPudKHtAVYDRLczjxVFPc7WdZnCwZTuDZ+0+XaUCUr3/KLjEgGstkFMwycN3RCJDx6z+uIFp79PVPcJ3y' +
'x7fP3gJlVhAKPUwxqDSELqEL5n2XKkuaff3nGEcj2/4K3o14gAdoAxFoDjlKIuYRJa5L76Z75KeqYYpdAiUzLFJD+YCehXSl/LIN' +
'Elg2SrJdwJ2RrfLup1cn75VLiDrIXA1ZZNYkwIGhzKUin1Q15wFcEQ2DWFlj9Gz4jDNvwyQrBeLpbr/+06oMGIjeQM/vCIuMBTpc' +
'b8GHZ5f3lBYZxeU6xbXPKz/h/+7kPRozvbas80O6piLzHr7AMMIQR4c/vw/mkKqPfTPLnxAGGEJ1l4DeBbFc7fk1XBGqnt8FWSE9' +
'/maZ5vLzjwkL3iOgUwhpU4Y8xHcsfW9V5nQZXFBAAXzr8Mw3wsj7m3SszFBGRcdadt2uOal7UzYj2TTsTR+xQDlshkViMkIxMdX4' +
'UL4E7/2fXz1/43uG6xH+DDPQd4y+LV58ePnh1XPfMUYj8ebHt89+OvVtw/UkX9mK4up8TVY5nEZXg2BstvlSlV2wsYxWS5pXOXF9' +
'llzPYFhr2UfKscbbtIrkn1ZdyJSb3tkoChF0WiDDhZjGrJH9394Hc01htveTdbxCbfTHDEIGlJ8xQjdz92OXtRsbUEbz+FfaIawC' +
'PtRc7J6LsND8qXltEzLedu6O9luBgkBUdF28AXupsvuuluJWtA6eAZ5tyr4Y3EUYR+UDXBQrM+zufinvxlbvhNOsfEVQ6n51W58v' +
'8aZlKvLLtI6cshG9jEP6Lr6myXsYhC9fLGIZHjtRgOiusG5Y9FfYfMYYEpF7P3M2coX5eVjMfjC1CNAYWQiT93T57SleYUnB/WRf' +
'jRf4tValuIZQSx9EhHY1wkxY+Ld+XRKL85y+GKqKzK/J/IbkYZBQMg9CKgdd+wwlxrzYGEuO5zfkemySm7HJKo2rqmP4Q66C5GJc' +
'T1DQJ3wO0aj+hcyTIF+OTTLP0l/pemySoLj4MDYJWEcWFK7KUmgoCVbiNwsyRQMoXMTrYtz5znYt23U6ZLmBlKur4PoF/sjGttll' +
'2MU5MEDmwEtoEhfcmZfMkjS8+JEhcbtLqafgyFyGFYu2mySQhAPlunSrx3Okr/8VAoglNIZ0wbBMYG9eUUjSNod1QLUxc7fC8CQ0' +
'L77+STgbfv0niPqRgoUA7wHTPNxmzP9eFlfQdiwEGpxjVU6UIM7UcEnyK3J1Ta5uyFWOg0JW6ZpsaBanEWGBRj9LXn/K53A5xlpj' +
'rDjGumOsPuYQxgLMGEDV7gMzuGMZPL8ZDLa1d0hTvrSlbY7djgB8n704eX96Zp8TFlr6zDsnhjUihmt5xBjZRLFIbcZ2FrD1dQiE' +
'53MgVY5rKliwZ2nEMhxInuPxSKpSA27ZwOCcGEOraqDXbCC/oAmFoz1i9G2pAQUb8BRi9FsasMoGnHNi2DYx+qYCCLV04SpN5qwH' +
'LoDzRh6xoArrgq0Qw21pwSlbcM+JMRhKLez2YYMKFVEMz/OgILQAaYxZC0NijOQGcpo8WwaZQkT8bYUYDsQtxwYGw90uRHQFFFIU' +
'oz9UiDEYQAN90QXXI4YDTqfn/GaKkJrxlghIfZkklsMWEdIMpNk4GCurNAvpIlUuUxRt2WzLk3hF0cV7jRe4QKTN09Usg+QS6wjf' +
'BnyNSaxXiFHVHlf2YBbwWQRDYA9gjD2kT0tZbB2oCekxBi701dxfGBPWdYgxAsI4OLYeEEaiR5rX1IdSdwDZqi5qQdqmMEgC5d87' +
'xOk5ZMTooSKPYBmUonTGwrdxqSsShNAgWUkGikawhbAryjpdQTZxBiJLMa0737UmSr7NwE0QYrco2xVRmN5Shocr1ZYG1wEBUY3o' +
'nLAEis3NhOBZqhQHbubXyBXRudG+C/FwVwbj3FzwmhmLBGJT0Dn+gBeAAN5DgJfg4wUvERkf/wo4syCnpwDex0agFOLm419WaR2V' +
'ETaUmZH51oBtHwIGvaFv53P/8wIoCXnBkRuNHYcs4mBdjJ0hwZUxdrzbM9G18y9fHFNAKNKNBMHrcwieyyF4JofQH9YgeH3ZVVuZ' +
'Ca6KJM39MAlWG/XjUR9yong2eDnjtYlU6OZsyoUBzLYEb26xf0DxysEonaUbmgSZtHiExsDDjuW5CjP25/dvTz88fw8Mr/P++Uvl' +
'N2/evn7LVpIFvMYzFeIYlted5cA2YPLzZbIDwuQgfjx58+Hk9PVJhxjOEDhu3yOOYZolCNfcB8I7J50fnr/++r++ecmQAI5kcRi2' +
'MUA0eiiv7UVjxNE4ffv66XsEYwxd3hPbGFUgBma5husqlFJX0iYNJW1SV9ImO0qanNTTxqye9rFtwz+6rlUshtVgas3n64YcddN4' +
'3iybIhjw/Z1YHuy/fDM2PL1e3hiS/Nex0W++Ht22JOe1+5hRqsIVO7sXVcPeaa3v7UGuvSMtGN+2CLqnmyC7yNVrckMwNS9Zkw3c' +
'NkKG1MgvDEfd1TiKqB6WYzYTD/st+CiXvto3G52yRqbWVbHBL19ERmGpCUGea3IzviGXnE6QMjXQupfkko8pZEuFFz3XLMPLx3M6' +
'Nhy7SUUHhN8x7MTY3THrNCg+Y8twG6Vtw+YhoHfo9i5eUzUk1wS4JlmSKwYPqSBnNC3zHbOXmMb5unfVNcw+Vu0tu5DM8KoLWyf+' +
'bpk8ToPAxZV/1VWtXtw17L5GlOLGL2HZvbi77Br24P4Ez9e94urIJhCylKdJhZekuAFArl17q5dFW7I+N7LSNmn1I8oxakgKEsWr' +
'0osiD/3TZ8/fPN9Nl5JLORaQv/t40xigdMo09awuJEgBRv7jq7fvn59+OFHePH/7prpDtygz3r6K1zTIyoy3LBHyC8R40Uxwm4ew' +
'DWmT5heQ2/LQYBEoF820tnlozNJiJ6ftYiKPPbT6kbd71AUNJ6OgMelKsgUj5CXNIlqGM8ApQK7JjZgTbD7AhpzXEtVVAUvZdp2f' +
'xedipBZJOguSk2SzDPw8xD29qwKDMTyPZUAOZrlaLqSiCwsBQltcaVpLRu/OdzSYz+d2547kxnlhXHc/krwwbrovuoYHv7K7khjL' +
'OFplKMxr/yNw2dWN/6JrWA5ZZb496J6W3xf78hmvrsnqhqyyrmGT8rfD0xetdsab5ca2XJNgxnET9jaIKLVT1Gopamq7eYxXOOgt' +
'hJGR2ZfIuAKTh0ZIk3tA3Q+G4TyCrCYmsUBvcT2tszfR8uq6B5RzPLK66XEaZl3Qjva01ApDRxhkdaMLYBmOYSsM8DxF20AYrFiI' +
'Aqps4vWSnS9ENIe7NyyH+2UAdnXImxIkSXCtVQsFwyIJcewzMMSx4ZpkOQZVbT0egbCfjDvfmX3bsYIOibJ4Xoz7yi2Ra3isxpCs' +
'x4OyhmsFli1qWE69Rt+BGm6frMf9soZt2eZM1LDtWyEXMSR3zZ+vSCIHg07nc7+nqkX3lYEgtO/Vj0evjLVYkIwX9KxJfOy/MtYS' +
'E1CUa1+NdcPToHz3o57O57qaYzrHuDvQk7jrWFrP8LTux65humVOu9qu9qL7CvUB/LHsqsZQFyAcPYm1LmrgH7uGNSCvjDBNarfg' +
'jrrsOCdlJ0prTMq0CdD3g40wxqCgcSrdHk0wUnTZi90JbBLbHuEchtU52cnBbprUC8w9ie1l9tkkWBvJqtx3deZkOJ5uOF2JW9p6' +
'3LWMgSbXaFkRFU17jKZgMrGNPenMK1rucseWnO9KGbOJZX1bYsycQAmTAMxw7JRLDEkqEnhWu+Qd2ySkbOtXW+Ue3ulAKjfgEMg2' +
'm6Vg+Xe+Mx1rYM47rXAgKbxpmYHZ32Wmi+YOylD6CP/23TI8W7h3N+CZ5/pDYpmkevjYNfo2a21Pr6QZZ7nYs3DPhlCVbNsOwrYe' +
'sA4MSv63nSOrA1PHKhDHoQXFY6MExpvfyW9kut+zNEBuexZsIBHpdh116vIDV0bY/L/2xcq2HGOgdT9OFNhvVcOzyzU/MBxY8q4U' +
'OHyR+6rhVVzBsED10bqnXdU0+rp6c/Sikh4AG7Ti+3Z3kU+aa8oewpoSoDxjpD1AeCVMbP1lG0RwFSh8ts24VOt0Fzm56Y3gn+ve' +
'gD1ZXneRPxwI1LAQgG5xAMNvAqDXsNCHHIgrA2EDeaccBDYKZlWagWu0EnBbHqxgqgSSNZ1ZncoxbuoMczao7kCPu2gBVubXkI23' +
'q470uOtpegz7gevBTtOF0xut97Fr2F414vO9C4yZplxuovrYNRwxU+b7ZC2PC1BgirAY15jvE7aksmYZ6FNeX/NFSdHgkjKei9HD' +
'EsiLiVjhOzRVqRaYnxtlevNr0pvfaHfItFLnWni2EhqgnqSZNJxwwTuI2aoG6T6ARLUQ2xmNsWJPFIuaYb4zCwzTtXXDtPrynsPZ' +
'Rl0sD0fzObUbS91tTIPs2vY/wuIe4jxwNF0G6+BeNtS6lnn/CsyukZOarqwoZte2jnKFJ75JLIB9h3llIe+zGzV7TKDgn+5XNJUm' +
'1SEPKATYzrkrC2T0AGv4gscu26DHh9gUK0seNxztSGXJXCJdAuslmRvXMsmSuZFv9GRubJZa1zAd7XsLWGhV6YZVutELpAqrgKVe' +
'3DVpk2uSsEnLM0mDWjaoNdem3xm70km9sDxhbEr7wXCfHkeTJN7kFDXWPjb8a/eU2Maw/G3uk12aa6FlWgvmBuJ8L9muaC4NB7ON' +
'7YyGPBiba19tDAWSRgyEXRuFzQ2UvtFL8xEr3TWGZQVrKI3IjsS3R1O2DZsBaKVvMJjPw9mDJdXBHcxnc002N8QyRnuU6FYKtwiK' +
'kNYwXk0haf2ugG2RPnFJR4/ild5hYsSu3QLtO5iOm597bJJgnTKvbhZ/aKwE2WybF+iFxqQZjEEPhvQ4WW5pwV2fSq1ORA9cwy6X' +
'Y0Z09M2Cs93K04sdg+EOmNXyYZZGpgXzBAhJleWgVKTcPupQfW2PemyBcNiHg0ytU7fAMS2r32CkpcrQ39GxjEGlX0n752yJO7Ap' +
'C00jDbmCds8avCYv9NmyC0eZwCItMlvetfp2BcRa79rFw6rLC9g6FvGxN1nIahJ+uvavdXUR92zWPatPlMXSny27qmVYVc88fQFK' +
'YqUVyTKgY9jMiNPaZ767LKDPrlR/R8Ra1FY/LMVFrMdad0Be9BbLrtHfZ8wHX8Q9dS0HK0vNyjIaV7MY59pgmuGl2N4hCimf7VH9' +
'oLXOFHbW/gPUVzEwn3xz8ul4NPlUm4nACvnk+9S1LBDVP/bYhP+of9S+/9jO1XTD3cPTXP0TkETT7mZIL3qww9vDnmjbBfUB3nl3' +
'cKqH8ClkMHgex73rKKRjwL1cOvctORBGI82Vhh8p4F6dyZbysnApJUpEN2mcs5iXm1RZxAvUt4JLzGBHFJZZWnJBBf9TdMMEn1dU' +
'yDB6HirbRUZXkFSHCecJmK/ygIWp3WFVP2TBFTs7ZDbxgmBE83fM86o6WWzxpiYz2UpEb+g7frKpFj1+XKsdgfVKxHFit79v6Ltj' +
'39zNbLrZqd0znKF2ZMgAsCXf6uEc2aRXqtXbEIedn9Igp2+3xVhk1ebuj3B9E5KupxhJtLTyzJgE7ktnzWhaMuxudZx97aszY36t' +
'499jw3vSs8YWbulDOPOgWrmzz4wbLHvTQ8mKf3whPoKXlV90XaOvzwxwrOqOxCdM6Doz4Bi9W9UVX8HBymdDMjX63hPDGZsTtuRh' +
'Eqxo8PXPkB2AZQhPQ6l/6KzFHeSCa9Uk/FUvKqrh2Ex9Y2RjNDNxpi7FluaH7OI4Hx4/+EXNTMfOVctWqnekYrjy6d7MuCYz40Z3' +
'zO5plw8C6Xw3mtNhOOwQqw++KQ+vyXwMiGWDc03T8JcF4TKApAcVXxRrJF1HsGBgTcPygNu8NJ9ncc2yWxkEBSmAUDA/kRLHgKm8' +
'I4WBb/XU8rt2ZBl9iXuXWtXuzjjjHhJ1dhQGXWPoSTUkJl3VkPiVZU7qFg6jv3eHrVh5CHtsCHtsWDdFsj6tF74axkeexlj0u5ew' +
'HHAOO3qI5tdJvUbiq46rq2oYd52B9r3d17RqxMDQtc88Kb3mO2/bmNfKcYVtJsRvEKgBZa0bJl3D83ZqV3ttVcx+EEgddrMwuQci' +
'LyXZHdr2btmiWtNPxAfglCAa81JHXWUZJEy0BfcgEfSQbxgEnbSERFtuH5D+Jgiriczz0Oy1nXBq9+y+tMKGpPV1320ZkeWOiYVN' +
'U22y86myVuL/lbaUuhJaExOsQZdOaiLMcrFXdAPB4F7E9xu8d4aFRafespDiOZK3ZCYlef+aRQ7bTlNTrnYJTfuW5W/Vl78r1aUF' +
'mNN/CPKlembZZHhe2jvg3dv5PKeFj6JaO0nLl0IPaGXHjkxcy65RWtD60b4l0ULzfXOhdPu2CK2deJSXkJ6m0Y0aktk9I4o+d8o8' +
'2RZMXErgRlIQxkx0BhcsyCB8xwDXhrJ6XVlPxCQU7mQVTXqD7qks+juGK8Z9oHWd7mnZDLJV8FEAEcXTS1bqSKbEMA9JmIcSarKo' +
'P59Hnhu0iPrz+cwxd0T90T2TgLPnntUnfdlwBi96EJReejUgvZpxDSKC9hvK2IdUbRbbhVQ2ttcMJ68TLsDX6MBXzV08wyQWcYz+' +
't3KGy6//xCJ+MBE/T2cZLcV5ugZhvGDCOGb2ZTKqpAJUUww4/7HV2IXn9/Ls2srrk9bXA7t1F32IYbyjq4bNxVowyNxR/W5b+T57' +
'+b1MfG9P7j+1BHG5OsEvNWKmRaEqJ+lRmPQw4XkHspal39yWhl7P8Lrl2j8D98OW3Dx5JI2pfMINgkYedT8ye4xhjrpUY5xV6rH+' +
'ghmyW8wIcIA3QFuMQ8rT/ooG+yduKSfvvfWoqHCBIcio0C40QQ+u8p1Ukj/OjS6od1yFBNm1pvedTMEWKgvMEFgGWSPz1ZXGVKHX' +
'PhCGK0YSJWSeuAg2ft/wavUyX7WNvs5xsAwbhM9qvzBgbXD26WmTh/H1G3rSVY2Bpxu2J+/TA8GvbVNrZbzNbfquzbv/TTNor+Qs' +
'9meKs2oRbAi9ITQjNOvilQvzjvXygLnC3dKZ5sTYXMB30UpdolPDk7wn7qItV/opWiltSdVHQqaQ7XBkmkpHV0Gc0PTO5lp5m83i' +
'IkvXJA/WeS+nWTzvSFsvvS5Oknix9jshi+c84W+fBjmFvQSibkdRQjvfIlvZbeZDd9Jq4rTJECycQ+7aVGYJD1b0j/4eYUB1+ro6' +
'i7+3ta7tarJRksH/gPdaIVRJR+c+88jlEejeXR/+69Q/PhRQywxo89oFC9I7vM1ENhkzIS1plv4mXVPGCH6Q/Cw3cMyrbzKWR1w7' +
'gl94G0n7XpzChHHIFB24yj2uTGCLNNnQGNJK0HAbTJQqSQrGcwl6Aeg6kgvWdr2gcIc3v4rXi/LIYXMMmhn/Wi7lzZHhuEK/FYxB' +
'hKbeHMNs5lWsCQdo9dRND2AdGVafRYiVKgztWhugQ0JxDyxidrMhDLI1800ehzvcom1RdC9I4ZIinB8wGlS5Wqa+4fYx28qxMdQA' +
'RNkhaMzta3K3Ku8UCFhAM97eLC2o3FxElUtID1NrRrQysrWyeq2tfq1jWnV1hltNxe13ZbWNghUPPTCWL+kr83RRu7dM2Uys3+8H' +
'X7sVnwN4/4UZ9ahCswVc0xOX56t5ME+obJm04EbYEQp4VkmRTUY3tTJgd/S8sgyOZNe3elgQMzniHMC/IBXhe01nnzE9FpsjYyX5' +
'+o+reB0gfnEUgKaOKXtK/K6u/U1mXF13P8K6wN2ONceOrnviJcLmBx0C76sbrHvTfdFrM58PypUGimTX6ULhvMS3yw1t6L8KgFYp' +
'2mNXxrW/MuYyRhczbNnprdgznwP40h6WOCKt+V/w2GDQbgDaTfeFzj6AJON47BO3iw4MT1+JnZR9QcMnb2ZqeNzyiZ+YYbM+/b2h' +
'9sSw7bFk7lzVzZ0rZmmVemTYtjioD77+JYcUZOtUidd5wawnqYipUC2FDKOQvTsWDZcoYNeATzxqmi1XxnVJH7vPhoCswCrh8odN' +
'ZuRXBvP+HxB8x0Lq8db8TXnfmW6KpW94nm64Hta+wdnGHW9g7TLDECyMdBum0vXUakEzXIWKsU+uxbZgrmBxDX6pgp9DEqdKfGrq' +
'3Ks9R+88pzHfHGrJZ/htuDyIt8D68eouTz/OAxXM47XIFIxpwsKUW7/gmCRMV5tgveQ3C8s6osO4GKcm5rGCn8cWDh6sgWPDadKh' +
'5eBSGqEmmUAsBNogYE0HcXOXUv0W7zM2fvle+2xdJmlgULf5PpIM0D0bzj5LhMAZ7g73GVCwrq7LZW6JKXl107PEXPVs/kPSPXiF' +
'qfkkDHpw2jrmnL8XBvvKSUV0qEJ4vM1HbdaghlRVSjINBz5Gwv8u+7ezNqRYOmrIb4WfViwiXDJGQXibpOiOKv4+IDjeTf1wdyYO' +
'SX2XYbd82oQ6FWS5UnILfRG7QEQKDSGbzcdjy4R/XxxbZjM6QxEXibz1SuFC6tsrsrZ45bMKcN+HSSY8sgmyL3S3KK3eUqQS5AeN' +
'kDtjyVWDrjbbLAuYiu825RGiBIxk5Q1n2pA4ROsrEDIggkqRrlCCAbcQLi2vdxhVqvyapisuSQEjA1NipjQwR/kExud9cNWkEwZR' +
'0Y7gprNMJ6bX+qJWt/yhOj27fCqLAxZvt0UTOARx2R0DrH2yKviBIzAyXr8Gz7cMc9AzzEGXQS3gnAsB6QICXAYrxc1g9UfmxNsz' +
'rK4oUULM4bDwxFfZ4E/Nw0P269h6olo99lvrDsampleHi/VrnV2/PA82TMuDaTspY51giWPDHGo7F0Hrno6VyRb8sgFryboK/Sbw' +
'p+msCWV7rDDfbLA/U1OrlUO3hB77Rtg/Gml7WYUJka6qVWR1hkK25hO5XBPypCVtXgqSU9ueU38xLFXwjMpYBtnYvv5fSRGvUkWV' +
'g1xIt15ga4fThHd7ppszKKdbFWBi186xyUgsh7pp0TDhfoYEgl0/6+G2Xkz9qtF6v8pLCc0QB+DcxdQP7jVRKS6NYEo1teIPd6gV' +
'UkiD3R6uqsRSq/JSIQQ5KI0mIIOr4tIs94gdehoeKwqfAyZbq4Y9qDsQMQ8FT+u+QNntDyBx23ZVB7i/L7kfAuCpbz6xxj2rKsVF' +
'c4u/ui2TVZUIs0gLNZS52lC7wNdn7lk2R4b9/VhHSagIrWqMa7ia1rX63VO97I/p7GDalxDdxaknaQY19BwNyOV1P+oPwK+GQNX0' +
'cCI0lgboqTEsFRdhRFvtemasWjwzsKVja9eM1hRAmYT+B5Q7K0bh7T0SW91v4+H3QeUdbVyGravHrItofI1LZh6siyBfCS/yeK7W' +
'ViIszZI/lN1q8ecpCxFHcvpZXvtqz7Bs3TJst0u17keiLGHy9+0ef/MChQaG3LrkW1G1lIV9srrvX17qXsKt7uUN4Ve1b6thkEsz' +
'NjO1XK0GJF/G8zI9n4jQhi4nlzRJQxYKCDQVrp8g3SpZhlOVY3eXGsKNi6ZJbNfDs5U7rthU/h15Ag4eeRIfD+Bvw40yT2785Y2u' +
'5kncc5jPnFvjO46p50kMvnha153Uaibov2/1dRWqdz1H+941tSOrb+6x9kJZcdTdWOUjbMUyakfesiuLe7+j5vIa3fZ7eZKQPKnd' +
'Jeef4DX6ClrssHHXpbJlWaArERrHku0qXqc5s09yy84DBk6E6qkUuAeofLuVZK3PbfWkHNYVpJEg2d0Ec8jyBg+YRnWKkSXeEjpt' +
'odSD9DPnX7H5xhDVlSesS05hNhEeL6kMl0QsUnQtl8icxiJwk4bFGOsEMU9pUAbC4sFB5DXfDBOwWFZxAtTF0gBG0vOjQpuaE85S' +
'a9WbEgHUb+nIYmlcw5/7OmMS3mbXGGFfwGVP7kp5JQX2GZi9JXfXK2kIzMwsATAzNEcsdtMl/XWXp6Ma1zNMtH4Vx9JLvTSplJH7' +
'QIJjW5zkXrjzhfkZ1u4A7xMQtc8Ks1fyvdRwJtLp1X2yV7kFt1Tb6+6qfS59KluqcWMfv9HpDgksCTrygg5xXHBBvqd4fbET2911' +
'g0RSZfF6Ubpg3j5qv52Mp+78f3Bw76GFqq6B64aJNvs+O8+X74zgJQvGLYFVWgQu4QGiFveU417nkEcc5ki4xIiz8qSqXy9rXnMS' +
'gTvLDjG3ysbLY2PgybfFNr66U0Y7Mgbe5KEbJzojOGTgIlWGSJVsUyfAQ7xjxFGtzOsGHJhe+ny2GqTE6Swfec8m2QaEzcGQ/8Ab' +
'fTVXqXtYb+uID9q6VttM/woc+33+wx7dj+Ou6bflZgw7KuFui7XgCvz6zbgeT1GYezZBVnz9S7hNAvmqFgvpJIXsaTLpTSEx6U2x' +
'l0nz2jtsR4RG2xTGte5vCuPyuhsVE3i+Yc834vnyRvcd14THR/sOvTkGR5sC1ADp6Fte0Zuiuf9zg3DRKhf077onURjXBHCFPxBm' +
'6P+rC1x7eYvgLFwk3qS5mAxMmge7Btw9TndsgLA1cQOSxDOWm1brYw8uHR9h1BP5YsHyxvZVY9iHXQ3Wj6yUwC0DrfWepEym5UaC' +
'dmcMgOWNTfpE/ILbzhyR5d77/9aI+VMZNrujvN+jVpRsv6G8rEcA+HiEd11dQIT9wEA38KdVthI4n3ZtuF3TKpHYjLbEFDIVhkuq' +
'pOnyvC2iCgQ/XsSBkm9naK8KUiWjUZq1qUZSOJo9wvEDROdhXTtagnK0jI8te7Js6kbLzdIHA4nn6cv4yLK5l0KllNr+xyO7UpaW' +
'oCYN9IJdXAarR+W+z2aY4y9vbB1sGb3lZgnaljVoV5Vw1sF10KHXFfNqz8JeXsOQOMQ2HLwK2+rec/vowQE8Wrj37uXm/XHpxwoP' +
'GKkwEyaLU7/G47pVeaaqQjRmvHkO7o8Yg2W91e5azZCi0Ld02+B+BrA0WbGeRRzYeds+2LXbQU+D8EL2YStYlEkLTswAvta1xIEZ' +
'WvnyytUYNJTBkFhWdR+8LnHUDcjglud4kgmZNUXYP9r+bYGfgrB4LNKWIPlCzfN7/KDu9HdCz4GnSRBRPzRWNMi3GfcuYmPZ0VgM' +
'bKJcgXrULARDLYpIlIoL2Stb/QhBZbQjlTWkI6TqFh+jyDwuyDwuNBln7rmF2d1bZbImNxzWAvDgNLb7UmwQa388md4877IzEPaD' +
'I7Kwdliw0G8hoEzjKwDofDeI5qP27xhOxhwM5vM2Zryw5He1USBqjxGvx4h3ZBNT208SIIY1ALnMGGrSSC/sbyeA3UqAfjjCDtpt' +
'BOAO5i3fLfw6CEyzlQD2LgFwhu12X2fPJRWOumUmDBVj1WGkBYJaCN6K0xRdef32DQQOVX7EmHzcv5/JEBIbSOiiOrRgnAMCc4iN' +
'rDIHQkHpXs4D1m8Xqtzpnci/FdkNCFIJLQpIlxeE4EEkBZWHIbJt9ICEyINhUIRLSI132+ou2ajouve7TuJscfbPFoRjs8ligSuv' +
'qLhwducLD8wH88HZs2Dmodv2nS2YmdOfdVrdGhfOZA9PKAMPtfEEs80Lks+fDvbNsvCfwRA2Axg1rYuvKz38IUNkju4fomHbENmD' +
'h3i3tkVZ2ccihyaxLJMYgx1qyN6sFTXqa4URBZzOcbxt99vI0jH3EqGdz3/DbvjN++Hto5arIY34cJdBBkltMBxOQgt2axSvZTc9' +
'wbj5+4rSffqFazcuLqMXEqUb4YVE6abtbKfdaM4djCjd1G4E5fsXa6++78LWQXZf1aFtHB/bEC/z5sKUDqzyjdODGUB2zQ/yVY8d' +
'EPnGaalijLy7KkliRb5x9Ae0W9MUFk79NVNBd6iBe2HfJvJ7MfMf4BfPPNGidJthwG7Z/tVQVblXxLZ4t2fymOB96tQnDxSX9h2E' +
'cOXXOwFM2W2/ethqABvhvALIGGxLshU1Y2S4d9wifqDJzH7gjbIQYvvCUDju7h0x/KqHV11Ampfi44av7oyVoeyJizULMn5DPIzX' +
'dBUoKmabXzHfyfLii65cwh2iQnItngUZC6PSh3s7buXbUjrGQJReMY7N2BtmpxGLmcW1mQWZ1gzR15sFmfjE2768O8QgV0BcIj0N' +
'mEJ/udfCIN/Evbzzvi5alXXDHlZ9Lm+Fyf283B9xGI64eV00IYFZb5vkqYJJ0DE6ZABHt1kU5GNMXbJIKzdyaSVl9wVbdG0e5FB+' +
'FMaNbA81YK04LukPJcaS7aFJVbajl52Cg1EdHAvke71a7facTKlsP6VuhZMyyyiD2rTk3VocG26rCa4cKqsHM1G7J5BSI4YRJq9a' +
'p1d35tpCFdqHYj2eNU07skzTLL36JKUQrEVVSUiqxsp++QIu7ZX1FdOtrdk1TZQsGh6JskwhpQSblP7Et42jqlfP39xVUmR+y+gv' +
'W5oXbem78GfdTRIjlNSzkT3mibLAH/Kx8JaUHZmaScjk3F5lQPu/MjeXlHCiZnF/nvzt+b0lyklWcpGjS8prttvS3qRmUr6myaO2' +
'w0Ce2aN59GWWLlyXMaQJRGvh9tc4SiEbTQ4JEVMF4zOl3BWT4mVbEddLrBqO8Qpm0msaxQEMwM5LtaNuMjqnWd6DZkIa9VYpEGus' +
'sGeto7HiNOcj3ZiytSO3IWFTfUcqlpLjCWqD6G7uH9cPpg/pGNNsBUnnjHV6pYoEdbiAeKHJN85wZtqDDGnBLE+TbQFkxbRpcFs2' +
'WUB0oeAyyAi/wVxGWpPOYRr9UMtVqONtTFjzuJbaU6G+evv2XctrnpMwCfLiQ0vPq4WZpOmm5FvtPYYi5UaaBVc/cBaGwO9iYI5D' +
'sDi7FISocEZ11MWkmeyYKoiCTREU8WUwVubQIiZg5TNVPrwi/PM8TRaByPUT0cs0uYTb4/kyvQKb6QZyXKGT4hK2Q56BCO+9xett' +
'oCQQ30lKH8PCr15jZ5+vAr/62TVGPLEEdMgzWXfYkEAeCIzwdf176ElxI9Wb2u4Tw/XG0htr9MQYjNF8VcQr+ia90n122gW6DsSJ' +
'BB/BTRLcxOtFp/IIWMZFXqQb3PP5bziDmyjbTQS206joQoTjCZfZ0O2w/MT2Q+GKiK08hlaCbU4j0Qgr/eO1KrvTlRiBmbkDi72W' +
'X+PYsGx+eUfBEap8w9BL1yQfIRfKC70PqT+Y4y44kbgaZP5gzwOT9BxXY05k+Ar8oh0N03w4PMlHo1XvSR7SNTWCEKxB4853M9eN' +
'5vMOSwPCgbgQ6lIjiyy4HPesMg+I6OmzABzdsbdKfrMO3xWZKkSsk2eastrmcXh6sw5VZgov8KJ3dWtGSSH3Q4AclK63Shgkq5QI' +
'93uiAHVFzF/BPndH+MuX6hUbDulNuEzTvFkKLi5sNx0NBkPV9dUK59b3tu/7pqbhsRNkWF4FG9YdlnJWvYN3vHzz9X9+9vJtO/vY' +
'bvx5RvPlTwguSYPoN8AMtMkjlNZZbmkavQO04C3iB0dJ1euJgqPl498f04yVZXdZJ48glWTi49/mNyXbrk9BYsC3/oYBEy9fVRUn' +
'j643cDHzevOGXhf+9ebHNMPPKn7WJo+yctvdYAB/f02v3uEvGN5NmsfA6F7T9bZ8+4hR7nSZYtdhNQSX9FUa8IhWapjG63yKFzlm' +
'NC9O4UyGPYZLGl6guICYTy14GRRF9iEtgkTVsBQsm7ezTzQsjAt6k6vp1ZpGcCqYa6XPJNTbKYOHdFIhDVbgbpbQzv/zv//n/1t5' +
'B9mHE6WjByhGvctSuPb2BsdQ7yghmG+AiyKjfHOpdPT6UDS6oum42jvKv/yHf1R+PDl9rnT0RhEsoKu1KXDcKPOko6g0D9NkGUfs' +
'psendBFkY6Wj1+qB8D3udDQOs0bCJx08GcvpFv35IX14mj/ujDuPQVOQJU1cv+WWG26zIpjAiWlBM/BFzI4g615GWMbm0kNXJG7u' +
'Hj26c0M8PsrDLN4U00fH4sdRV/n9+2cpJLJMM+W3wWVwil8UNQou4yhfxqtPuUaU1y8/KEkc0nVOkf50NdsWccQyTCfpp0B5F18r' +
'C5oFmfL79xAKFVT6Mms0a2PyWEpWW27ogRponzEx/CrFI6vXb394/vPw6csPPz/944fnBD9BrnU/YL83QZbT6Ad4c3Y+Eee8M0in' +
'HPkmoX5ZQ+StodNoEsHZL55kSd8hsSlgdlKokTaZT/ue5/SfqLMz89y3XfOLag0dzzSHh3NtOp1aQzI7s859yx5+UW1vaLrig01m' +
'Zzb/4JqOzV73yezMYW/7zuFcG8+ntukOBXzb/aL2Ldc1JSBWKxC7DsSyBQxrZH9RrdHQrcpaclksNN8hW+PZCNN1GBTqTLttfmEE' +
'fLxD0sNDtVl0u2aO0tbI0sjej8PB/o+2M9K02yqboRqQGZ8acCfhzXY1o5mYBTTL0uxZmmU05Ax2RsQs2iY0x9zD8ptncNnYN6v5' +
'9CwIl1QqBu9As/HPziskYoZEPFcv0zhSTN8XJNCKZZZeKWt6pTwHXFTxQT84OtBnWjkzQwi/d1xRDmCchecTLdT1Cba83q6AzSsn' +
'WRbclHB6oQwl8s1JdFx9wwktap9F535wFumhhPknmXzAihgBAokA+GJWVblQefnZdj6nGawofGRt+mZVcqVqn5nWcrBdR3Qer2l0' +
'8NiHYUrnyjNM6P4ed6V4veBZ2+0fqvrAAVj+tscWmfnr4DJeBEWaGducZicLui4mDPxRsI6yNI6OYqOA61Iz7fBQDfzHJgleB4UP' +
'gTZOC2hE5YqaKmoo6pnZG53/OwP/0Y5iDascHsLfM+sc4eAs/DFJg0LlrzVNI0GFaMaoWI2lRagPOeEI5JJf+IngMYupP5/MBZNZ' +
'gkf+VQz4zLTPIUaaNl6Nl35yNj+HRGKzjAYXE/7htfhgNT78XnywGx9eiA/O+S0I3VOfaryArsObcJrsm6cHH1IIhLZeKDAJDjRO' +
'aSWseg0d/My4Kl2HaUR/ev9SDTSZ2BndJEFI1aN/9z0QOOjNT3o/nn+2b48W5ECCOhOrQp2V3CR44oxN7TYwNllapHjf6POCFq/w' +
'81jaJDiMdq50S64yzB0tygfVOM18k4R+e71JOJ1NZrquBcYGkr/XC53NzslQu70lMxm7IMKPY9lfmM0HoGugzrRJjYcw7SLU2rjN' +
'LYnzH4LsQkKcsxhzGnz50mRZx37w5Ys5nbV9me0yIf2AIPeRScdZ4llwfjY7vyULWryuoOyjt9TQLVkFF1QuyEoEF/TlapOojy3W' +
'zwUtntK8eB3kF+8COCxcq5rGKkM5ucNhteeXvNntNni9bg0aPL1kks3KTUbZ/M72/xo1ovMHwYPLpHQXHhXstwJ3Rs/ZAOP7nBbb' +
'zTsur7/L0hkVNAErPLmnTLO93uABlUyyW62t0kn0aZsX5RBJJT7Eq3i9aP1ys6Ev1/MUx440BmrqDw4P62XZB2CUQBLfry8EIT9U' +
'K2PGbfywzNQG+D07fn3b1jhWq2BTwSjhk1C7JXsp11iKFbfvWZPB1A+Bq2pgAlZ71tQP9LB1meqhplWzkFVlgifUmulR6xKG12p9' +
'merh+dlMj879cOqbh4f9qR8eHqqm70dfvvR9P9K+fInEl4h9CfFLqH35Ek59+/DQxTqR+B09eWyOH1saLv7GGpXXtUA/8E3CeKg5' +
'GU5Z/5uL3iShNmF9ncPSf5XmxTtQnLA32oSjFUwjtmdHZOaH2q3YF24JG/DX6WVMnyXxpjYIwCAY7IBPjOerTXFTFlahBIF4TSVW' +
'arVm5745mctrtkxhCTt0mXzAn3cpga16WSt7Nj8XxZdiQ4/9ZZeST36j3NnyfPLp8FCN2Knnj+CQaRKw7JJInHnGZAFP/Iwz1unu' +
's07lN+KZriMEqJVEi/gcri3T9vEbToIdptUbTgJd16QFKe0M/XOxKGsvfRBXv7c1SdEaTmZtoGftoPuw6TRB40sAPfvebi7MGndq' +
'7xzON15CVGsyDQ0m8GRWisyIX7tMzqY3n24gAFAmocdztaVDyOilSdSzJ/bUX0wWEvwlf8tmUL26vjg/o/ry3O/Zvr/48oX9hYcl' +
'Piy/fDF9f4GKwpKt21sx7mXv9kg9SJinz15IHHiHLNB3q1zUrNePg8NDy/dV63A2nYZcmBEYo01znqTgH37kaOdn4feOvjsBes65' +
'H93KFP6mVvYC3Wnfj2R6wKa0l3+3bxzHx86XGYlq1MK9DVmKObG8KcUN/jMb4QrvaDql2qQ/pU9quNPzs+G5vxgPdz7oFv9Ue73T' +
'T8vTOYxbWe64D5Gd9obnu7BpzwIERi1lLQ++6tYOguU3wOhu1IeI9+MA5LxNXUje2UxJ5O92nVB/QBa+SZYtHyfLqTlZ9nwbl1bf' +
'95eHh8tebzKpAIODvz2NMWnO3hW77MXnjIqf/MfWZCHp4+onn9E0OFucT4GubFu7YPMDdkp1RiKy7MXa5ALLP/6kkbYW/E+E9nqk' +
'Z/k+iDgLXYfOaaCQRbofEnPaKgNE2ueo54ck9Hsh0/Nub1EDeXfyg+nbTp/9tHxrQGQ5yZcFahJVJKH+J0D9/enTJA0vciazLVDc' +
'veAbXtSyxUWwnS1QK4rRGkdcjYjnUkFTNTKvnl6un8ZFLsoHmkZiA/UydaGVcznB0YVmqdxsovv0bHleGSOA4y52YGvTYTfZVWNB' +
'L1UYNCW9pNk8Sa8MRT3QWyDoB9MDfdhN9APtgG1lbYXcY3/YTQ4PWZdN4moT87HfUvL74UTDQk/jQn1sMYgwJ/fgD2C5fo4lADwb' +
'XQIHP3fXkIpboJqWijWbCE9vCpqrC0K1W1J75+9bhya3k5p8SjANSKjnGlm2vmUZgcQzSwzElsns7JM0hiRhLyqbU+9iElXhMCJy' +
'AVy2fKYk0cji7JOsjV1U4sbKNyerY/guWl7pugbPZ6tz3/a8w4Cbq85Weng+CXX/Apfvmi3f5xLzf5cmN+t0FQeJmmgkxQZjFWCR' +
'tTy/e5ZGNn4KU1pda5NlHblm0QaqywaqSKRf/JW+qdWTiy15b36BMC1YTP1FG5u35frJfJMw6DMZdKb7s7OVTOoSF1lXzjRScADR' +
'dIU162meaoNaI/bhoZqfFbp+7nOK13tLHwJu2QZuKcDx2ZzfSvbSz3gE8Oan10+fvx9bBJ9OXr17cQLvxjapnxCMXfbidydvfvty' +
'PLwlkf/5FVQbm+T3Y4e8GNu3hPqf3518+PD8/RvTNMcmKR+ssVU+WObYrh6ssSMeLNMcu9WDNfbKB8sc96sHazy4JfOyrZ/fvT19' +
'+eHl2zc/fzh5+ur5+OzsnJxB9mL8x7bZP338xzHZPy7/RhxeyiWuKEhcVtYeEo8XN4nHajg28YYcBOlLNUi/Xz4MycAUD55JBm4F' +
'hAyG5UOfDO3yYUiG/QouGZkVCmRgk5FbA0hGwxpMYpl2WcEl4LNu9iuEydAFT5haY8Sy3FqDxBIUqxohlm3vNEQsu+yrZ7OXLuSh' +
'r/WMWOaQWE7VhskatYnlDHcwIRYnv4wNsdx+a+vE4gNju4hqn38YEouPk0wHYjk2scSwSfQgltMnVjWKUMPmH4bE6vdb0YQLQufn' +
'5DeWN7YcxyO/sYbjwWjgwJufX5+c/m5sW55tk7rUu0eVCI6PLXMiROQf4kUM1vde/cXc+I2F0aUm2uwffHw6Pn5QHb7wVWzmy0z7' +
'B3yNWN6SphJzB4r2Q1Ac1lAcPgjFYcmbsJkvM4EWFtlndQaBIZhoM10nwXQ69a1JZe/Y1VlrUHjBudHOPM6CnsWNt0F+sWMs4acN' +
'AT9toIbE7jhk0/fVmR5q39uTZhlLKjPb/W7JMMLvnZ3v1k4bzTJWHQ9Jp5sd2Tw1cKXj7eJo1XHsht/bOvzdaceq97cq2AKzgTeU' +
'0jmJoHTEnCTHO6LnLIiUlWRBO9ADODLYK27smS1M/jizzsG2CwpzwPXlmT8zVtukiDfJjSpKoZx4vVFDDcpr9Ykli4+7BwuzqW8d' +
'HlrmdKY15gk/bud7LQdpmRP5Y7X18u+j2udqI+afh7XPbFsuP+2lKegPjJDC/8sePBRf+258LetuhK3+fowt86Eof0YDsWtNZ9qu' +
'sgIGmDEezDyoQ+49HXL+hg7ZD+kQm82lSXcfAzbqZ0kqTmNQLyYz7nMhmzNmwpoh2WnJwg8MdiCmRoSC9tGzJpYwnSFNzWmkL798' +
'ifTl1J9VNvaYl2SqvzmlevzlC9XjqT/78kU1H6Ml7bEfa4eHC19qRV8SqsPbua5P5lPv8FANdd/R5z2vUlmxDz2rrRc9S7bKgMxb' +
'68Hh4Sfg/lVzVstLQnWrtWT5Gsznn758cX3/k8YxbGDXiluf49ZA6fFO07UXdvOF03zh7gDxmkX6HE/XrJ+eiWGvk7bP0d+PKCec' +
'9MJuvnCaL9wdIF6zSB9fNBG9YCpxO7LtqF7o+oRZN8qAd5Zpdi+OZkeznmdqR155tK77ltlNYFH5nxdJuqitp3iuWtNgl2dAQfVA' +
'D5jRgoNaGK/e/kZIBCgPXG92VufEnAYTLdBBP2a2iWDq215/ogU9fFcCe/6HdxKw8mlcaY+219dI2Wbjwy2adYZTtlhlcMtz3zo+' +
'Xk4qi/hwYnv99pK1x557/g/1F17zRb/5YnguNWRObM8rG6rIVW/03F9O4oYHQps8VvrYMGrf46Ww3q5K9wSxg9+x+0uHz5JxQA+a' +
'1gh2XtEsh7JC00FI/g6TdnYW6tH5P/hcelgYOK0EKDXUNJ2/w7pqpFWyBRM9ZsSEU/w0as7aJj69WuvHpiZRRjo/aqJgalqvhoKp' +
'QY/300cj0iF/s78hHOyXsKNdD6q2Ck3ylKSQXCkYMUJiamgYQonvk/H+9Oenr94++x2bV/7ZmQX6mjU6J/xXv/zliF/so+syZR9/' +
'2cPyly1+8aoDk3ie+OVCDZs4EAyi/MUAW6ZJhia+9Ezi2OKXDVVcYnu8XQsi1plD/NwfENdhcBxiecTGcHb98o3F3zBgwz7pDxGY' +
'6xB7IH5hZ9kvD8uNhsyY4BJ3RByLQbOJ5RKXtYPfnBGxHGIR1yQW65VlW2TEutU3iTMkNulbxOHg4cY7sYlrlQ1CRf6GNWy5oAsD' +
'+g5oxk6f2MQbEYehiio1oDBgxGNvbP7GqbpIbDIckD5rpT/CnpXE77MuQ7susc3yjcfeYOtAYIsMLaT30IRRcMnQIp6FH2FQoFnP' +
'IraDyDJEhhIiltUnI5vAjwEZOdjMbpfcPrFNCMU1IDbAHhCX09kt6WwByU0oP2Q1icXIi2+wE1DeYxAsMfBuOfAOsVyPWJZHLInC' +
'LunjEHik7xEXq1qcxF5JYv7K5q+gGx6xzBHQ10J7xnCI7xAGwOoza5cHJg/bJQOC978lUAyEjbPMIpbtkNEIez5woBN4/RmNM5a3' +
'M1JYAvrhAOX4+rJgCZkD4jGjC64My2RgYNw94mJX+LBZXjluNqe2NSjJDeBNYtkQHsvyAD+gzIjPIrecRdZAgNuFNiqhAeWBTFAT' +
'7Tu4UBwGBQZpYBHXY+BwCsBADhkLGYkF1i9XmNPaVwe5ANABpj5S3xLk9yrye3yWW6Y8zRGNPqIHU2TAcCnhiF72y15C73CS4KTl' +
'TMwCVKE7xAJcLV5XjOSAYwNTi6PjVIvWFYSGXnk2Nwy6bOCAoAMwfLIZxOG4Vbf6Ykq45ZToEwsqAk2J5Q5L6yObYABQzDCrBTGT' +
'988u+zdkZj4TySQtRo6gUyIo+mnbJTjgEztT1hSTAdgDjApOFmvE56xbzllmpK3R3+FwYKZU+DGyAX6eA2uKtdxcUUPiOcR2uEES' +
'9xVL4GcPS/yckn6IqSCgw+HZFUCXd9ix5GXOADpWCXAg2A5OkAGfZ7bFAVYTxeIIOoMKwZFAsF/C8yqGZkocDQjIhsSs5oxYCXa1' +
'FGzBRmyvGpOKSToSSJsPiT0qx8S1xaRpAVgREajHAMrsCGgn+JEpiCctUtFZx2sBVGPfYhoD0yiny0igNtodD7ff1tl+K8gKS9fd' +
'YeSe4ABWOQPB9M7X8EBaw5bNB8TulwPijHYXcblIXEtexBwisNQSZJ9DdCq24PYFRLOCyAH23Rod25aJWHVWtezcUQtEd5eOJWIg' +
'2VQgLb5AQGYqQQ53u+0KLB27BAkbTwvzck3e70HVbWeX2wBvZ/0eVP0eCTg42MCoUY4U/MuxqrEp17M0NiVIMTbnpOac0DimZieA' +
'rESOJT4Es4Tix4l0DSPUWq2yWa7MoJLyb5TK52mMSvTRjh/Q+KB+wyLkqtuRQyhcfpjjiem84TQYnjnduW6ekyX/aZ2TmP+0z8mF' +
'b04W04vJha5rlPmBA46f1CWJK82K3pKdPjYo0XJ/gFduah1nblcNepamm+fVlYL7ylrn1S2D+8ra59XFg/vKOuelfZEXZUN2e0su' +
'7lK3mW4onQMER9URDHPQke6mnM3AVWfQC74fardksy32eh2B+YZZ1ZmnP3Pa4B4/0+l01gt7lqbdYUWva/hCu2eA7u6CVAE6I+HP' +
'3x77s0O5W2y+mBoJhMdk2d0vcK9rOp1KML8favIFHV2/veUGqTPG9lFEhIVpAwu1uRjoOSBpwjt4GgzhWNPlJ88gpQzxSJSJqagr' +
'9oEfeWw7dJFfgZrEdleb8TATTi5xK+OByRyTnQTbAwuDEiE3Rs7h2Bax4WkAwg+i1x8QezggtgnlGGvziONYxHaxHLxB5ccmtjck' +
'Fp45e8BaLJvYoCaheO8NQZoD3RfKoWoG+48Jih6o2PBmYA2JB+rPCMQOfDOySR/YMxCFaUXekPRBExnCKTwK08DmQdwzR8Q1kUmb' +
'pkMGgxHxQHVBHdUyRxYZegPSh02zz1SigUVGlkX6fRD0mYI1AJVlQAYgWzjIdoEAlumBkGARD7U9y+3DDmt7ZGh6pM9lcDhHhtCY' +
'w/6Q9NmI9OGd3XfJyBySPtLcGoC86QxgCEACwb10iFoAjpVjkgEe41sjePbgSBmOv4dY0jb7cMSMTfWHZMiG0RoOiTWwcbsakhG2' +
'bTswYENzBAfcDhkNcUN0HdDQLVSswCqBSq/t9UEXG8JmYoMIjJ20+6MRsc0RvIU/FtLRBog2mzQDgI3Txh6hbAfA+wDLHjjn5yT1' +
'pWXKnYNrjADXx880ERfffl4Wbzfw2Z/dlge8FV8y4Fq6XzPYiUtRC3mDitJwC/FJhHN6QuHpzal6sCyKzfjo6OrqyrhyjDRbHNmm' +
'aR7ll4sDEki7jRKvlZk2M5ZB/vYKbiNsaFbcqOAsH8I1ipOCXRWmakRmZ9G5dE+L8Zl6d8R1p59pQqKWg5mJfOLKorseRRqpvV3S' +
'eLEs4DWCChMawP1yZlVdqAfYh8+XMb16ml6PD0zFVA50fiMs0vQD+YlgE+MDyzS/PyAMsniCCEXjGYve/Ao+3GqTZa3PdxDyepWs' +
'86MDcoA/xtdJvL44IC2lrdFodMQ+ayQ0gg3cPGdhdcDJrfZioR6AVHBAPsu4ga2/7IfUiQMSR+ODgq42EA744FarhjVGkYGdSMle' +
'UdH0E7pDxXO1PEWIySdN+NAt1INtTg/I5+sxJ2EMASn470/arTa5eACFpD6Tg2VG5wfk4LsS0WavL8CEKU9+HHG/4XI/EfMKpipW' +
'hDBFuapNtPKLHLOofAkRVPCVdkuCWxV86nAK+X61fMQPvoCMIljAlX+jSF+lVzR7hsEayC/+5kk6Xqnak/Yb5NUyf7kKFtTIs2o1' +
'sMuoRpGCx+xP71+pBzGUOdqsFwd8olf1ILyWEcU5xF7wD1CSPCANSI1C63RND6qrk5HMJdDwDbcxjZ/nPwYx3FGGn6fbMKR57gf8' +
'bpQfGj/PTrebTZoVDMuXwmW+nc9AHwB7Ko/VLhC4XCuaPjxk/xphkCQq3Iaa31fZlJEFrlQ+lEAET4qMdB3M0qzwKYHfKGrz3xCK' +
'w5+TCEflAPxEx2wEFvF8Alkg+i6J/+3Tt++vzN/9ZpGenJycvDn9afn8pwX8/An+/Pjs5I8nJyfP3sxuZgm8ePE8ef77f/v7l5b9' +
'zj06Gh5dOcPfvDz5ww8vn/7uufnDi+tF8unN05OTt6MPf3hl/tF9++IKaj397fufvOfZxW8Xi4XvHxAumLb03fcfm7UeP2np/bi9' +
'osUqMqKLXyXFxLHJz/yaMhf/xOOxDwn+uCRpHfGIVRG9jEP6Lr6myXuI60BCf98d68ZWhvN68i2F5f0zIpTMyYIsCfAqOPI5WKcR' +
'BuU4iNdKcHh4FK8W4m52YIiP1Rl94gfZAmdwlcZxkoBfVNLraeW3s+Tclx+6swm4VEiXy31xuRyuW1VFrfOuPyPVs914dhrPLjxr' +
'E9wOEnayVH3Vbm/ZmXWbCDF7mb8LIK5a5Iv7rmLQ/PKqpCRdNNjG3pUc4meJFXE2g/uOz7fq5ke2FfliyyZBja/XC1eQSxko5TOg' +
'ySQXtOBf1AM7KnFq6zpnmfcwqDvZK3LOskhrD7BeiUZjreFd21KhvkuGkwUmDrSUlwQtxN2USqKibf4tcz/i0hMlCz8SMhPcI5QD' +
'Pmsklp8X2mR2R/eFpCVLDJRLDJKDwoRyu8JnvrSEJPEJfOpX/kV3Ttb+p+5iUg8PmzyJKoFmHEmCF5EDwcJmUQWZvLNSGWNyRdbA' +
'IUDAYi3iW0mqXGm64cli5hpfgDGkpU5I40RdaT1RBZ/X+Aw1bnfno3lL5KFn11NrbGx3AR8eRowfs+Wv1UHEJfA9FgAJUr3mjvhU' +
'n2Hsexmas229t6/z1nVYbxqnmd/ivhA8kWhvUacbaEcWdcbBLaG3qjb+V1efymP/b9NXxBWRHY1l7u/RWRb+Wee4AEOagivNP4Do' +
'sjQbmxP2oxemSRJscjoWPyYH0845urBE3F/k84KZYA6Oi2x60C7X8yKd4yJ6eEubIIKwV2NzsgogdfPYnDDNoqNT/WBzPRHahT7H' +
'R8hWwlJp9VhkuQO90hxgLTyRlJSaMqXpncnB9PioiKYdbVL25wg7dCs9A6mmqBvF6zXNXnx4/cpfGJ/SeK0eHDC17xPE3i1F/jMT' +
'zJtiMHqfjHQ+z2mB3ANibCd+OSDlxxdsBh/ZkwtI/p3AH/UT54WMFH4CPVYO9Av490C7RycpN4wK64MDpmFMWKApf8cBtjF3PzPS' +
'215fKHXwUzIYu6Si7QEEczZN84BUNB4f8JQh8FIyKEfGi1tykKPWVokss8NDdeZ/Bh4wnt1qZFbdQ2ZWgDp6Z+G5P4P7xzuAAnaR' +
'Xmy54G/M9tunNy/BI0XbK5fImz8nUhX56GeMZQpR/cFS/Uu5+zaWfFPGwUD/XH4FvgtQ1ZYi2i1hTTb4dGOoSnYp8KNXykyFADwN' +
'mDLFtYd85BANHsUFglLUP7DwAZUoglkJKoJx6iBzU2s1y5gTfNdR9/V1Z086EL+r0W20VlY7PFQf18aV3yEVj1MfvDX31W5Fad9O' +
'JWpzgaSsWQu0FcFKe7QnnJz/N/wHwfNev3zzUnn69vT0+SlGmntA/ilFvXQx8N7JJkuv41Xw9c9f/49UWX39EzxgFFsM3k8VjPX7' +
'9b+uwzhQgk2WXkKg7Q1NUuUVTccAYpPmND/aZOkmzb7++ev/SfMjnsEqkGsTJU9XcD2TxyiOw1ShKwAQBqsggtCvMPMhil9E1zkE' +
'nQ9CngRR2dAog7ib0C5dKSsIR58TqExzqJ4TJUpnGUjuSposIcM1hvRcFzRXKM9nkWM2HANqndIVBotNMwgSG2RFCtbKLM3zdMwi' +
'rANgwAUiJiu6kmx/VSIMf8i+Il+Lo4BAnELMxwcEQ9jP0vUlXTOCxottkEA4wjLl+FhJs3hBVyw6LcQwVDANWLZJsT+br/+UQxdv' +
'/uV/+o+64xKlSDepeNHr24q6XWNM3VxJ0jCIcw0bFaFBIVmrGhIljohyTZQbokBI3SCkRCmIAsnZcdh/WimreB1jHnBlk2aY0ZaH' +
'RxwrEYU4pxDduEiJEm7zIlXSC2znb5mrENqwzB2pqCyhh6ZAiNrONgcRJItDlvsEGP2Hk58UX+kb9tCxJ49YROFe+R+QTH5kEX7L' +
'GGSLmbqk1ww4A7dWfAVjVr1cFyo3EkIRI4cojaqlEaVM4MKltDN1rUyn8Fo5VCCkvcJeDMvnNftxLsLPVtHe4ms1IMqMKHMZiRPF' +
'R9wCjShP+e9ZvVGIVK92IE9TpQudnJnniq6oT+HfngKPmtIF0LrSIR1F52F6a1UsXsViVawHVLF5FZtVsaUqLBFGrY8B5GIBGhIl' +
'aOskUHenawH2jXcIEVE4quLBrh6CesvxXFE542eTB/Np0Gdpojz2faUjMOsIbJql/Ap5hnc5OCWOc2XqK6byBEcQy5SpzrD4WP7A' +
'pJwOUXpzkVZjP65JvJrdjSeWkHEMiXJtEeXGIsq1TZQbmyjXDlFuHKJcEcaDqg7UFFjFV2qZ1VHgVHzlSspboviKyFzCX/42jdfS' +
'23tyyzPU5AzlDMnaG0S3LbE8IxTPm5zQoPj6z1mcAu/ByK1f/5IXsEVsjsptgebF1z9d0gTzPVAWKDxvLvz1Qs0pjeT5mCu+Au+U' +
'6XSqmLUZWZG6oiMUV3Olq1j9vuvZnqIrlmk5I9O1bUeTgZRgcuVIce2RO+oP7FG/pYMSo8Iw7fs5V75K02IJI78p8h3+VZoE70hW' +
'zEdH3RSgfbCFBr/XSk+xzpF1HCk2UUQBq1HAYgW0MimowtQ5xVfMiRIrx8p6ooBSp8i5dzYMvbP4nCi/8N9qDLTTlO+V9Xk1mTAV' +
'QVDE4bNthphuQElSNnCpT8EHRVd+kfFkKP7SwExksAmTNKcVCWosapMmNw1a7pvNJbmwNCNMGw0sRgNpKBgxyinPqFACiiVAdyNL' +
'wdwttu3smigZ/JsWezEXaal3akBoaZPA/384+Wm3octUbogoCZqolBUIDVGQXcjTbgGcpD2ZzLXSUzKlq0D+GOVGPHg2YT8su2wC' +
'FpPhiFyKzfQyrH3Ie9dMi4c47X6wOJq1pbzY7eYiCyCrtnJjMh5apBvey1lF1WYnd5L8YXWTsbo9HSggWPQu+nfgDwjcg34i0L/m' +
'OIitABIE5A9Ev173jjWNQOszuoE1lhAzu3wo53azH5C9KKN0HS4pxvLelarVvEUK1xr8EK2rQAX4QRQaLShRrqolUVpfYeOMk6SZ' +
'5Bf2YaikKZ93dkh4v7NBwtqxDGfPlijvY9hN3lWmH/BOgpqhrLcrJcjCtLlBxavdRR6YRAksvqPXuveQLZ1hPGzf2Xezo8pwqnxk' +
'iq8MJ9/CZkyBdn1zbwI1d+Y1+wxEuCLKzQN5DUxj6KfjEdgT5MervctSTvpk9PuYI3x3Kbbl+mrOrMU9pKnhQ5Qr5H8jIjPhekb5' +
'mhy9zQIgBx/9DFW1sEYZGFFj4AmtAHNnKV3FNlyQ0A3bmzyQiCGi2RsSxUXUqudsLxmZnM+xM2xT6Sobrb200fea5c3BHeWtRmlT' +
'+ybyQ6rveiceQu98E2QXqCUXJdHXWLcier39tpTqe5dR/9sEp0DxFRhLY6DoSqx0FRUU3/+Xt7fbkdzI0gTv9RTsSdREeATJJI2/' +
'nqFQIZXKkjQtKQuZWV1VCAQa5iQ9nJnuTi/SI8NDpQR29mL3BfZiF5gbTQPbqIu66r0aYPcm3qSfZHGO/ZNGd4+UegrdynDSzGi/' +
'x87vd54664nrtNAe3J6ngZ8T59wJ/DB3zsxNEMqaxI8mRgbLnXPJyhYN4FM7Z07bwk69dE7FnE30PcWLYG9yIxUmMD5+CNJh7fzG' +
'iXDXJclxGQx3jDsAltqUDZxz0E7cG8+g7LmtrMfLytZ1Vmoks7uNEg0YciFe9FlyTDCHGqhnTll/qEEN1Swf/n7TrFEhs4TEEXi1' +
'bZt1B8qSql3TsumcU1RXPW2bYkEH9xk02XGe1HWKHew63Iad6/Qll9ew/EKiGd9WA170eMZcVb3W13sFO2fAi8Pyvz6dOJ7jJ7AD' +
'YtdZ3bOCJoc+KCjaFvz41RUbOPDIrnO12kFL19e2dKXsnHVXsO/gD9nd3ppbGxctu85f9jaOE0ImBz7BtpUuU1xYr2l2oyRuDkEK' +
'kET8pH9nhz45gsFQ7AUk9lrQ7inkubpdcm1tydWHlXO7coplvXHePfzszKt62zBNKeTspGXT9rbgTUvrtWJC7lxngQRQ7UHXab+n' +
'u0/YiX0CZ5tq2Bhn+jxPnJ+cwNh+cFz91Dl3WNlT6A3nciYHaI5kVvp78I5RFuPZAqk+Elg/kZ/zs4nL/4wMIUqNSN8RYolQJ82U' +
'1cvmGWSFe/jXpoOUNB+aDpLDQZZOtlgbYHr7hOG2VWuyrNauU9aQVG7TVrQcrM9duT2wPKPM4GMuprJu+3PGOqSvFujVltWazaI2' +
'jWliplMGmjJYlsx1OqAhg7XJLsb1Wod3kXncTu9KlImJT3A/aXtrdEep+6vbQR8nezQY3U7covKiXeIM4OD6Fyx7BUYFLibzhh3H' +
'1s5IE7w2IXsz/PK9WXWber1ouqd8k3YP/waJ+Tp1jZ2+u52BMaOtu+3gzlrRdXX03vwVqAbi3DiXoPK6vHRC57eOnzjPnNp5Cgp4' +
'zwmNfaXt0/lxuzTwU6JP6VywVL//ljM2bJfk2maOjG/OxF5WiwU3qp9keN3Bws/ErlYrZxbR2yt2BBv09jRY3BNs0Tuqxe2wh3w7' +
'bYcdwzeD+38wPj8icv+icsM6RLPUcSzibAcTtu+IsYvcdbY7GMG+kr1ue46v9cft97f/ugAddnFPRhjNT+dPjKtiNWsbh85v1/WS' +
'ovlvBUq521XlnEbOu9v1lnb9QwjGgbd7LQKh69wRdhTFWVIyT3VzSsFQc+86bLLBGug6dzOsYJ69ElZ/BrsRqpSwyjPYd1D5OyFS' +
'LO43zfa0xAITvJz1DbSGJrzy3nnqfOc6a2ii3MGPIbNGYcHWO7iiKdP4Ulij9b18AozcTJWasVIzVWrGSkk6yv93hWPoV/LMSg50' +
'wBt0wDM6sId5HPKhXI8rpls0yv6djJaXy8K7yv4dkW1gPfsbATbA6R0IaXeE685xZxLRe6zU2zW9Cnf2SqHjOXchXldQz/y5I+Zb' +
'8yf7K017nxIP8WOh2cN9ze0i86350/qJu30fU0MhqTEy+Kl1Bd+aP9lftq9G/FPByLgsjWnjwrfmT9sX7myfssi33JrfjducbpbN' +
'3cv7yrAJGMbFQ4YArBTo6n7ip0fqk/JkYlXL/VK9kNGXEbXQL9LzsKbJcUpTYQQJkxGloFVb0e8fEywJBoqz//enyeRk3yw458wa' +
'E+k2mpibaKJj1GXVffW6oqbFqG7rzoXE0u9dZ9Y2I/r4kyfzdB5W2clj5sifknG96ZisHQcIF5W7fj4Utpk1Kh3aoJENlVIJjAYN' +
'Z6gEw+k5SqtaSzuYPsUkEWYw16nVXvRTMnouwLGATazmcuDHI+cDSj76UOg9SfIjT8XJkzAOg6A4ObLh6Oh2YYh7GxW715hZaWAc' +
'P9Zg9dH35XDfwFvrRon32FH2+ELw3oWw3vfyR5T0FZ7seaCNJ7d5R/QP4Zyub/oqm7K5W+sUugQmq7lbO791QueZ44Ujk55V83J2' +
'ctiDAMZ0x9iC+/4w1PPP9rDhd2KZgFVbsO3vnDncN40/K/e14bE2Iq2JJOFNGN377KBS2E45AHdqinAwcNIGtMPPbBo5uSyQJtog' +
'jNt6qdnrIak068i2pesOIkqR2OGjtoG836dQg5Ed/FJBlxUcb39KJkeRH09QdP6HpDvyphm37OAJTIvYYhjDhuB9OY3LkxFrT45F' +
'ApqH+Yht7clsmtEgHbOqDa5a+OIsCoKTwYWY7LcBBSPGn9F7tbcZnuQ0KYJ4sAFk0g0/k2THcmBHNleUAyJd7PqZZW+ppuWaTQ4P' +
'Ek9RbAy135VDLMPk0IXMtlKUy02VupIOS98Oby9bBW7GTWs9M+19t9X5CUbNmAbpF50fZS7dgsHq6ipwHW8BIt6dUFl4C3Y5y4cw' +
'SE5W4FngOljBs730hs1whaPNJqCvgvTl8O6gshgz9pCz7/ABVEAwGQV+hlIWu1YeRAPWFEoPtnkYHD4DSgTfP08Bn4RQ68WBLRaz' +
'3a5vCcvXVMMjk3vs58J8+D37iTSqRTaCP+YFwS9F7Lx+G8IgrKdw/ASUbb3p6VMNcesXCCXZEdf6wWsbBSa4b5m+FH7t5IP9t/VI' +
'VWMhf4G0kx8QdjwH7iTt+7Cf/HxUzOGu5hBB8c88guLSucIv/NWpy2fOyU2zrFbeqqlK2p248GJNV9Uz5+RreAH2nO+1dyzuzDl5' +
'EqdJlFYnLsrWz9hFmsT0xPno6q0vm1nj0eWcsuqq9e+aWeM8X86p80PVrPlb2Xo4I/OEaK0HQZXM5/3Wwc63oB5t6XrBvsBbf40v' +
'nOfqhd46KUIaZ1rrRZ7Ohq0XDcSALxuvrWpjZl7wF85r8UJvvcrLooiMmUlIQvqtzykoQVfUK5p5CxMpWv8df+G8EC/01iNKaEYO' +
'zvu2uW0bb0k/yNHz1t/CC1jV77R3amaqMAsDo/W0DIJ+613Vbqr1tvI20Nd1c+Ly1t/wFxDy8fuH/85fqmWt4jKiWvPpdB7Qqt/8' +
'qmmL6qbxPtDVpm6bE1d0/nv2wvkn+cLofBzGkdn5MIvjwbLCdrm5rd413rbqYDrUB17Id85b+U51v4yrdHZw7lf0pvFumtmyXjd1' +
'WWndpzeN87X+wljZeUZJZdvznznOtQgQGQadhBPn61ffvfze+eql8/2rl189f+NYo6gc57UKVnrmzNtmvaVL17lp2npJZRCSQ3+8' +
'XXq0qNc/VustLSnXOpdN3TmbW7CyOdW6acE1nW6aGh1CwL1x8fAvjeswQgKtweyxqkVLIaqKBeJsm7JxREAQj2WiK9pWSyOoye+p' +
'8CD+BykSd2vCSB9NNpw1M8FxKr+hfCIk1u5Of8sqnzlEcVSvX734RyCNJ0+mEU0KOGEnT9I4S6cU/4xJQtI5/klmUZ4EJ5wzEs5t' +
'krF3nZRgFz2hIVQOgbEwxoLzKHjToPkcYsAqFp0Ff6HzP04GM7DjRDjOlRe6Tnjtz5v2JS0WWqBRV5rmDdD4dCUMHYzP4kd3J2R8' +
'ZWlxHbi/wB8JSkTMX4kE2rOYP5u6DoHvJ8oIcQVzhk7tXel8jjEl+IRcO3hDFEmZw3Tgw0gzMcDgH/6mdhxYh8qqVEPlFlKhuVId' +
'GRpX5nAnhqHrRMjKsZ+B6wAUOf8ZuQ6g2uGvc7DHk0T+Aj4fUoHpPxOtq8qb6T/qU2o+5zso4GrzyqcTNleSpFlOtdl0nTjEuZmM' +
'+RFwES0AXNUIHEStfjrpcQZMHF7sOiTXeUPxNEqsNc5xQrJeDXzKFUcmT+lIfQM2nLL5QJbLj4XmSJ0gcUBu6hsWCFlWXVGBFwrd' +
'PvzN4TTp8eenW/xJHBr4frf4M9j6CHg0zJqZbgWslrIkiJDVEkvGrCCyZ3rpea1Kx+DwDaUJGRzLbvEn/Co0+CdsFQr/CWu4DphL' +
'wuneYygPn/NM7SHrMVzSQgtABTrOJlWdRCmkDo4eTJOH+xhmyHNw48OM8BPLJwQOCe76Wr7J2eCxysCmCeU8o9w5M2NC0/wFfBTa' +
'PndSeMN6wt7wBYOYJsOqCf5jahTSRYytMigC4DzGjHjDWl7x4wPIuQC7OI2ZPCX8qUnAoZlBFnTlYeOpAJMYn1+7ToaDdjWD0UB2' +
'EosBlyu/W7UblVFGuUQmiay7LSoC2KSFsSRO7Dc4kxP1OwcCrtYidp0wVj/BvgiwivI3a+16SAvhs3xLwm5kOzAQe8xOua5dJ4we' +
'R7AyG73KH6G+HpAknAUgy4FBk8TjKLbWcZ0w75UfLcvJ/qD9c9H+PqJn7HwC0++jHgrjC7VC/Bglgj5mLngF9ZvTjmIsjiKQVNCl' +
'+kRrUp2BkNM4aBR+y1Y1qrtt2q5xVrSogU7AvmREhPkSA5vHtyh66WBh2KFeBOQXj6sHUQQeowoeyVzHY/eiB4fXi3ALan9qJbSK' +
'qjnYp+zW9fiffMuKj+O//opuNJq/gXgZEQatAvTY8K8v5IDVpsdWUND2cjFLVydPsmoazOITbe/3L2t2DLjAfO06JFIaHK7/E0QV' +
'v4F7RCdXklgZ3wZ7fxq4ThYoYpVOXQBlJWHm+pFGlnjKWJOCGcQKXlxzPk/etU/PGKYBder1vGrrpuVIAd3thv3UlrqD8ylD0rw4' +
'kFtJbiqbZkujnjJEpRfZEpORqJVuIfQdiKDk4R6OifhclsLs2PVVOLiWFgta3rawe+u12rljlhQwwEYjyu5wr2Ftn77KA4OfZC90' +
'wuGFuN9jyxtg0j0iXpgNsndkWAsovBcGlhdAb+yNQdSJrQfEdXJLQwFcMdpzk9aBbxgTEKVMuG74OT0VQBMapsZEMm9XHoQbedDR' +
'2GdUBAikh0QyZ4c/wqCf2McbD6xyOEuxj7SBwNiR/KWC6YBEBkARY95AjMuAFBJ+w/WYas2nKP4ATcb24HUAP6NrG1O5cp1as85y' +
'UrtCSrOSlAb+huZY1Am6fjIj15DuIrhI3TJ2DUMvHs/ZbpAUM0YJzkrEFxaZKLwFYA6ivPc01jeoKptqm1M+xc0n7hEb87BxFWvt' +
'kUyS0lEm4tp1or6oY9xcEd4PoqEIvZJLnEZ7BXBdkOeD35+edIDVprygs+rhX+kzzB/QmAJrB3As66JaLgAupgPUGI0YLu5REAh0' +
'kQGfV7Rk1yFsp8U9sl1se2X423OYJQa2Jv4MM2FJgF8E777eS7Nqr+FM/MKinvbzun/DLdDZGT+FV1s+p1Fx4GqDxcm0GUP/akOg' +
'QHwXPjVKeACywoYQi7PHBhhxw5A2vkS8w6JToyIRv4jRTKhcGmWALY8KF1OJ5znmAxnuu+h64g44Urw9Q2XG5LsKGRdsNBfiqs6y' +
'yeUieLnCZjNuWLWRhtMERA3rsnkxf4V8MYm+Zc4d29jFvYy1Y14wsnHsh0YvmBLlUyc3VQz2vYjpwop5pMzqquyhoiDWNwXuoHm1' +
'LoVyiIv3pgw02E3nXNQ0f8nzwE6W9vN6zB0oCimhJ4e8e2g1K8uU3/BXHt7VPovfTfzERo93ihyrzqMeyZfdCtjtgzqi4VN5tv0U' +
'ut/3nRWx6iwI2+AXgXcGUskDAZibTm7+BmsSX/WEJW0guPC48sJfwwgvlUpwXNoEr4TA8NQcaqzJxPnu1ZevnOff/e6588PLVz8c' +
'pbDeVO28XjpgI29Bb40aZKatXtG2RtkZgu8bfrtDwIdTLR/+BqhL1ClqupbS9Xx5i9FKm5Y62/bhZwhUpLcl5RBYDossc50PVc1k' +
'72pdtTeA8bVpqw7QuG5o21KrlhosW8cpqeE1xoHi3MdWLbW6Or589dWfmYY6mefZLGe66CKmGfszTMk0ZsrqYBbmkdRQowHw+Q8v' +
'WeVZPk/nTJEdl1XO/wyCWV6l/M8sm6VD9XYQFMxjD5wztmqdDf12ql+ebELZXGorcUpxyif6fXlHb/rq+4jFLfDQShGi4yGHEqpd' +
'HasdfO5gkBu0deb4Qehyf1SpLLuCaUAih3+E4o9I/IFeCokgceqbOqfDdB7aN3Nugs1c/oFQNcf/wHsyiQbK/21LO8bT8bmQOkBk' +
'RD3Jo3gR/NndMamf8ba5eJIDg8SY01wOFbYL9gT/IOIPpQBUnwJWULJPME5PfSljEoNnfikefClA7iCKkmlenMiPXmvbgR3XZbO+' +
'gYiQ1W1X3C6brtF3wazBWAxQFjBtBNMWBEpDgExrKvn7CIki4yTxKdsdllAJBxLfsYsSLutcqgvYX+A9zDkIaCwVzBHvEfzziQoE' +
'hXcEjYzwJCh6KOULaIflrJoLqV3MmEuMxK6fMq5kqFbof7unV8B9uFT4fM9EjCe3SfGV4YGbHtt1ckuichFYZzSwwcRzLcQ0YTkl' +
'85izDFzsx6ysWcwMEXIQmCAOnBTxloFjMtWVpfzj6I9F5CZFPY8/dZmnKays5dux/eP4kTTUPwJMB23b+oY6xZIqBoMHroBqONUP' +
'/3SP306YBS4JEpfEgesTi9/O07PBtaIRxzENxJMkrgrwJh6oHbJH4KJIo/IYNooe1Jhme0IaU0tI4weMiUJJjAUVAlTSB5SEkFix' +
'h307ypgj0ocdVJ6YAa/43Dl3VOBiip84R/sg/+pIHaJK8Dqh6mq6N8zUGfXnGSqVOGkva7BJWWk76nvkbRLmOr1Fjf1hcnsUYUe6' +
'mKqbUr9BQG9yxAVykKxvKFAKYNIZR6QpbLQLimt35bhQciPGT603Vn3KRu01fiw5egNhbG2Gkv9IGBv4bkRJGpwMg9P6BcvpPJZe' +
'+8DWg1XEdazsfKP6pDP0vGON60R4p4jf6HkGE0+YBkt7jkr5KNUsVs6gpx+HCooejzvG3TqntOvqNWXgs3YNG5qTls1dnw0DKons' +
'VGoyRah9U1qXxOSJMP4YmsOLKdEdB65MlmvIjSGzlPWZMOSHokh+LzD5vkT7HuzjMDrE9AXqCXwv6n+PsRrySja/F+fye3gNhebX' +
'jI+cPKnSOfiXwWemOqHgQBa3cAEvaSt5IdGHyGQLgG6Ekt3ES+9JMa8o5+Gn8zKeJ8xxZT6LqgA+mEcDdRaTo0GYcp15U6DkBGyZ' +
'wYotgJbHTK1xqRSFShvZMs1Xs97elhaJfLFj2hDUN+BuX3CTvqbHWqCQyx9NRzU2i53UWTB7M3Bwj+CPkp7aptfLxE9lF0Q/E6kk' +
'ko9QQmPF/HhUdZDNy3xOBnTG0P2x5oQqJ5dfiA3NFk5Oaqi32HwlalaHXC4WIVJ/JmuRQCheVEOEP8rko0ioF8KRtsWaCt0KG0qs' +
'FE99phcGPbqsmlos+LU5XvbhHsfLuUljK8ZMQYcUOPR5X2ys7B52MkeelaijJs7Vitadebb55cVWQExcCEKq5EEOspXCr3tPRAL2' +
'Yk3b+kfrh6d+wj+Nejgf+el8ZE8HNIxJfkgdNrTtZftDN1lPcnn64I9wNOJCKAbprGq3TC3IdDE61XpH4f4iPhkCyREGhmKhAOdS' +
'H5qqs6H0lGn/5J2j4esdveudUs5Pwosx6hDTYB5Wg5k0lkZocXOEUHlH71wHJS3iQszTSMNVkkb5UGMpoup49+WiizVP4cm2va1s' +
'5adiVrhOG0E6xgqHgnRM/Vh0m9ciANC+7CrNlLVcNFwhJz0+gfsbasI1zbG2UswTDWRPKReNBUUIXVhfbiJ+erS5VskkjNyJa0A3' +
'fGLv5H3nx3bj55w+/L0DZwnJs43bnJ/QinGidkPzsYIdD5i4QsW3F8dSdxLnmnYltfPchg0TDtg9cANKz9E/ZokA6tO8aw855TDd' +
'yb0Rgck5Y9yj9+wYxpb3GIvBXudDoY8XEk1MfVtc28de3JEp3/VU3XyvodE4QQ1VfEDVHU2c18+//eGb587z18/hn0e5ZtNZ+fD/' +
'rKq101ZlAxw9Z/DbZtd4TNnN1dXNipve6g7fdg76FjfdlqJumzF+M1rvGOlc3dbbpmOVmQ82q6UcsMG8z0XZrrpZMV9wq8KbRVkc' +
'75fN9d2a8/Wbb5huOqMJpUybHdMozISOm4drnDwJs6AkM12x/eI1qzoPCqHL5tEc8Gc2I/PZfKjLnsVxyRaSjOuy8z3qWq7DBtWZ' +
'WKTJ48zxNqUK6SlVuNF+MTAasFPGgDFPu9L5At0+Ix/CooMJArspOVL5laLxmwiZApuQ6jx8eRrH/EU6ESZ/LAZ/bBY6T8jKJ4SX' +
'iCdM3xCix0XiOldvvkEe7s03KHu9+cbwPWWo+OtqiQYC3LlL8P1AaCDl4+jowZTWHua9HvJ7zXVevBZeAEof9LEvP8sDJg4WP2cm' +
'yxQYUhgYA6JoTJGbGnpKcJx48w0SODUdpm01ZgwtF1HiAUe7tw9DhS4/qwqXD0yotKUbCgRgv39T6jL3pnRiuS6JRRfoEdy3l4ON' +
'ewC7EBcsMkaEnjUs6tfzTZtOfFg1ZwuEBO+2JGCcKMntDlvmkN7xIb3jQ3r3iCG9wyFhgCAK7dmvMDDD709NVcpvn1zJKeZgie7j' +
'xzeY7qRMiDsFo36OToLXrjPNeuLLirYF1XiztSJzag9ZuP8wdcOIdyPnQkqfUeHkeRjRS2xxtLqHkm5/4E4xXqj99owC10fGZDLf' +
'xdJwXkwCTTu7x3mRHOG8mIw6L5YW78XE9F4ke6Q7eeEDaCrkS1JX/jEKP42yBsaHc2b2AwIqnSdVWTSaebHc3ynKzREr7wE23qDK' +
'vhrWCh56aEVTqexj9wr7QjosP17cVhrcVbQVRrFGNR/Gwxp7Kqjy+1T//xNZgqnBEoR+6jxzYj/bzxSAQCBu8qnJEURgnhA3vCev' +
'23iEIYhTXhwwZiPU1QE3IFkC8yokpsK7f9eb30bpWv84c49H9Z267ePEZDLQLKFzFFoAS7/HLIIrCqUzo/HyfP9Lxl2NaPE1QwQJ' +
'cpJaDBEfR7wPOde+ps68BT8olzPvnG/vOx2Km+eix8GATx8qkLMx1kX6lrFQP0AMSYsZeJT8ct5F/7pdJ6d50E2ZIxWallNW70rz' +
'SgqZJsxQyMUx4GNlIQaNQKgJ8/6Y7iOfTdtglLjGgZbNbUtLQDbfUTudlK6DMVCxHLc1+EBVUy64zOfFNCqZIBJk8xC18IGdCrHG' +
'It9QxzAyZKdCoxV0h0LcF88cIu8FMI5uAAV33QACSVNaxD2LwkU51XGad/KkCnJN2aKVfURRLxRKHK52TDWhbVj8caU9JAnMGRbJ' +
'NFhn9nTmmOJPz5y/3FbLh78XVcttnR+qdbVunE29vqGavHAcmTdJr3TIDQQtFgrAUPgxC0UcnMqMr/x+8Uqo5ozq4ECPztGZocYT' +
'FEeAdnjyc4nrDDJyREx4x1WYlvN5kp0MfQ77gkrP6TDpOR26OvsouNh0j8thmeeP1MPEE+fFq6//8P3L7145r19+e5Qapq2KRbMu' +
'FrclJIlc0M3D326dD1W7qkB9yYNOYTuwuhzC3kEdJkZ0A4WhIhTeBReTGeWvucDJ78+CbqhoGXwMWSBge3Nbw6c7uqFbhLcGvrxt' +
'1lYtjACleIQehiVXCQF8bNTzUA9vT2cJ4BPAjI/pTAL9+tIG5XB9iR4vdEfvR0L2o74VifvLGzEIzBMw1x+k6EIAmLQ8Hgxj6Ijw' +
'HGMuYiglpD0hYego7amwJWBjTp4UKckJo/F5FcZhjH8mRUADeiJvxRRuxaGFSh/KYCT9gUQpekaocahhyFF84iDKPIoj1vNpEQKs' +
'GZqL06AIioOD4BwuXJqwvXFf/jJ8glDwTej4Qfz4wkojMaqIIe3AVOxYnBoQSmYEnwcVKdioymkRc8iGWTSlEHGnx9iyPrNztGJp' +
'uyAJ44e6paUW9KwvFzd6srha/oNMhYs22AszzWM71F+CkBMR9XbaRxfosWAcACDEpaLTLI64GpPGlBCuFyU0DNRSATBo4KZyrUgf' +
'dVl0cgq3RoIOBMBfkDEHGCXlksAFq6NvMTZ+7Pt1arTSKdpqVQ1VaCreJmGgAHYuNNN9o+BknDyZl/OoZGtaFeWUVmx58ylNczUT' +
'08BNU9RfCXt/tIchHfRmT8yl4ZcJseGRFh8OmpQkcSGYUg+5ZDoC8J9PcAaRJwVXIj8bOh0O5kr5GoMkrkTSsaWKc5eQXEE8HDIM' +
'FzXk54DtP68/VAz9Zd5odrdPmTKzd5IGKRUzCaUuBdAIKZkx6jOLSVgYu1tvkClHEPWA+ImU8SH+cGyE2kSmqgowC2O7LlRhi8gf' +
'jbH0Au3RVYCKRkDQsaiLocDeHbM0otvZVAukHKCRBTygnge9YTC/n+4LveTQDlX3l9uqRcsFSJbAYpR1i85IaFXXuQ/n1KY60rzU' +
'Qz3EBGO8lc86EmnlL0w0eSmraBmwE02KYmqc6GtzFVkzsaE9Skdl2FD/ZP5J1MN0FsJ0PbTuqhH2SV5ayr0z1KJs2cUrAxYAIBca' +
'486ZZNp/DLOk4hUeN1PMlEv6TWYwaWMzRvQwUFVn+ivM3IiVIWYifJqOADxEnxhGzRwEE3MkRsRyqnksqgJmK9wcPt4Kj0bw0wPt' +
'xAd6E8XW3tjObdt02wYCoJZg+oVQU5e79nB7Ffj3Fwvmuz80XRF1maC+APQHY+cnETY1Vn7KKWHEAbHmWRFPQ8ZohXmZxGob4JrG' +
'epQk6Z1jpgn0wqmhSI18su92i2O0KEDrMtGYxXXmP7JtnMNA3SOo+YlGT5SHjoJaoETixwJpmB+hOZklGfuzmOc0rqzTGBvxlhpK' +
'PfJIJPIVm+RH/PYsUCzhH4znQSWRibX6h6p7tvqMXekLsJBgqYAkbFwxMq9NleSsoq0W8CzpIHMIT1SIEz4AQh/oAp3rxIa5R1x4' +
'Fu9E58os3Wur/61Bb/JeMLtnPBj4NeLAxuUuZTZSd7QGen/ypJpWcZlznmJGKNG2ADDeIXGnqWJlyb7YHtaVHjemR3KEQfYpSdNi' +
'W5AHZoYyEpkBPgsmg/JCFZaR94M8zLsACn0B4Xq/HQFwBgg5bpXO3TAN3DDmnL09A1qo5bcLlRw5xl4dzsc0G2RyS3hKHpDxZrY8' +
'b+ztVM3BAfsuHKn6pin7whJqKMBbTzKknOKAuSwZTzUw52ZVCw0bb9Hb0yQjAEcJFFw9JrRiUk2GzkZcM6bRhYJueKCffg0qh7RY' +
'V/Sg/TBJ1BP8nY2Rgit0cUm0w44IEXHQ07joX0U0DJLoHzWeDM5/QTej9F8fABMYYXlymjHn/CqJphH7MyvDQJfmMxDllTAf7zn1' +
'2IGh/0dfC6ll3upBqYBvSuoLEAUPAioy5uyKEB4xM61JjVmUSuQVdN2AORXQKAyhCYRjOxTKIHRnDAYF/suS86KOIhlRUvCZhlaY' +
'+7hqSfzGdtCd2yC786ii5ZTdvLPZnMYnY4kvbdhLCloI/MaAn4w1HwzQAuQBEisTZwkQFPD/uLtFGEx14xRKZjUclhWI4GXDwN/Y' +
'gepRBmZKn6rLhXM646f4KOxy25Fe0lW1xBSKICayKFFrpzhDLGkLyGCJhT2Sl6OK4vF0lcA8knxmWRbplKkE6BREaO12DAJwvI+D' +
'YVzHYYEjHUlVa16B7+EuSy6c9+AHBP8e4QfE75X3GLiO/N/UTwxEJc0zFUqhvUny5sLMQmfd6XuWjzE+fHsYBoY+1gqSWbyWE+My' +
'1sFFQswtzh3fxU+O5Oil/GUoeLFChqsELP3wZwMGrJBhNEZts2XtswPVtUokwEoxNS/8i/5AUgOD2QQiPYUHPuG0dh7N0O56FTJz' +
'3pQGwcn19UT02FDeCN7qSpuBxBgzDkj8CANjRMmhaMXhRY2KJXtqEFQ0jWVcH4mjUMHnYB8NH5Ek5OPQyBzwpUFDa8SFnSsGbkxn' +
'XB0Wldwfl+bBPCzHLNyoqik40AwGMES8NQ2EgkyLrMo5bEVaTdOR1sYbA8dfzkpHZVlkzBAQkpxGld4YyxPbtE0HEZLbW91yO65Z' +
'Bf16MO7NhlJdMLpkkqZ0hPHVHXE+d3L4t89Yd7u+hgl9eTqidE1w23QqHu/0FF+ihLFlbii/cRIy2btbWLJfl4WzjcTaHE4vP7Sw' +
'JhPnd89/ePv8zffPnRevfvf65VE21hUFRTQ4IzhVNwdXnY3IF1rQze2PPMBQYLqsHn7uwJvV2Tz8DAl+0XeDfgBfK6yjubJDst6b' +
'W/CA4D7yM/rwP6A8B313MOPKrGlL3AfMRCvA6TCXtc3KKsD5R6ys82VDt0Oj5pSn2rabPKMeFPmL7zgQOc3mFVP9JfM44ogvMgEA' +
'xDSHcZwMvduBtjHzeMAttWRgqY0w3tjgG7fmGgzOCIthXEHnrkeFRkASsCQ7RmQABHtD120/k8DIi2rlb267xSmDxcYpOgM8vKdO' +
'PuHgkWxa+54I0uUNzwbTZyCOHgYYJNfGZsbbcNnQ91wZkWAEjGhbwv8lxqOpkDvkE8Y5x+qRRQ/B4OVivRowyEQ+uPaLZl3Q7SmM' +
'vVvWRXU68dvqQ9V21enE1iRjsQOju+wzqWp1YGrG8Y5JKbmQgLA2M6i8+A6vkhff4V3y4jvD3Qu8w+O97l6DLw/FkxJCvDBsYlsV' +
'ddk8c+Zgg0AwDA41WiHCqMAeETusZDsMEK6zC6fsb7CSbTCYdITPHdM7lLA9lNIhcEPiJlzPolQO6B0tcuiMaRxgw3mKayvBRYlx' +
'br8AoRjSDWv7a5+CopTHRTsY6IPoI4hkzD0E+PqW2ulC/x21+I9yQ4+1LRMwL+UkMM2hYuoMR3SxfTjQbIho01IGsjph5+pTkfZZ' +
'myP2YT/s492wETVDOxlARafpPhjZaoWo8+B7fas7EtgTfCHUY64mX6X68lS6+2HkaJRMlS6GdTVluiIMiSf700IRHj4skgxZhCCo' +
'Wm2/q9fVVxToMbKAxCfXvZat3+5Xvt6nLNJvdn7ZamAVfPKG3j+xSQBRz2ISbNzzBuXFikk6TrCFtsOoJCMP1Ndy89H1PiSnRNs9' +
'oCU4jq4OnW0gDBDlbpwwy7zkxlaVups0NR7FvSng2nDVy9HRsHLaOUS3/f5oiGU0fcU1BltVLQYkYOTicGDClGMsh8vDlsF0NYbW' +
'SAIaBTacpX3souWjofZRwoIUxq08kVDyiRpZT9VUlmVaMSPPtJzGs9LwrwJH5iCwztPDv7Wzejsw5XlM0RNH6puxj/62Y3H7IQ2D' +
'KB9VCf9Kzenet7yLxNcmhjDr0qjLbnpsHQlosG1ryNK0pC3qNQDckVNeCxAJrGyU+cZhZrD6UeSbDGA4fDwWyE/iMI/zwzn5gG6X' +
'Wf5o2K4Rp5BEqJZS4/oY8AYhQiv72sHN7DX7Of2sPipXHrcUxDwvAOiF96ObjqYRRh8Nowta0l1f4hqO9fCjBbwdQiPkSd8b4TgN' +
'3Cx3QSFodT3YP/kyOmvQ9VSENw3e5Gxvx3tGpOWxkQKr0zBpdehuEwjbIl9WpnrXqCXq9nsEG5wkLUR7gBfGHFe0yugcojUOn39c' +
'22g13id367ZikI3l11S+CbraSNgPOs4iQOdmUkOJ8zBTUENwf7OfCbf2ar96ZbWWxl1rWfmU/5FJN82UuwVHcSgE9rDSnWujGNII' +
'MO+XnpfiWD7PIIGATamD6uNY7KcZIXp+zljkyKgrGR8++Hz0i1sg/DHFH1c7W9dTmQawpSnzJbHfLJrvCf8si/mRilxNyauF1Uxs' +
'GEvS4k0G4IUrJkGuIKguvXBWhlKfI3UbFt1IzYMy6bocXUZYmqe9Suom/ziMnAxFg4mKUz9Ct2qNBgLGmzUW64FwRyhXVYicHkIp' +
'WstQ7ZscqVuVthfpCVxy2gXquO3Dz7Nb9BWfV21Lb6p1Z8HuJqF+cM1f/GRK8G7994GzmcuSXCeWcu/9dBbNQ57VLyBxUNnO5piS' +
'41fs/MB91nb+Qf9M3PxA9rYrDwFSY0yAEZJPv5xZ5817GRTRRPZ8z6WsKwpmXFMPQc1AVjR8WEHS8B4mmqE0QqT5VGTOCtGZ098n' +
'eSvl0apS8Xt6PBYTHh4Lxx5JGpgr7337Qzkx4plnPrN4+0sbl/wUz7go/raYuuK+qStkNCKtTMuWg/dQQphta5D/Qiwx4TaUQEtT' +
'sOPdnqp3PYgca8ZvjcaLP2M5BG7sspjiLC7e4vDgDQT+B7GO0DuvBL/H4hqtVw1GIKKpaDTAgKgpmA4uGenozWd24hrzqV3WffUM' +
'mYOb997s9jOBcobizYjtRTfP+uhUhJOn/iS+cETiW84znwxwD5Q0/C/Njyx4h8vDOstJOw6tXz8yoofPP0/+IruS8gsp1WAu+mvB' +
'E9HIOpFw2X60FG06Aoy6AoSBO2XuZHYl2C9R3fKMq5xInDuRTkX7L6cj9Ungp7wIMSGv+q/3w1mx6xjjxZkxbUE/KJZtr5Ckc5zT' +
'iVVy3ctwhmKMYWznNok4qsDkEbH2CJpjQ54NrQO1q1aJnLzwQGtc46oplfqSu2aMNxnueP8p9yLOj2kHvN93+8wFnB6LJQ9cfhWr' +
'94m5KVAuTzQuRZXMzXJEPOl3ZXipGkZQhzboZd4OLDLvGT/9nllk3vctMsWOSDTw9xjD11+REHUR7xU6Y6QnSy0Qag4tGKfoMIPA' +
'BlgvBTt3PEzuVOwIuAhA2CTiGkLL8IW+2wzbkSULqWWB8MrYaQ14sSJyphyLQEJdWtwDaJBW+1H5Ii2PAca+sXBVdFlkKQ0QDiE+' +
'AqDPfiaM3AT9aFuFJDbhZ0Q7HOiDgBBgPSc5fl9jJKFQCHGfr+GO2oewN+5OkE6ct6/+8PoVZDX/7vk/PQo4TySnhKjtet5WEgtL' +
'SxQsYrZvIM0Ll1xEWrV1dcP9CbQEgWXlLOkHkQ2dORpAroD1O+o6tL1plpjtCjWULodFZ3nBrOHab4EQPyaXeXYol7kOqPea5zLP' +
'aUoTJvUkcZQTJvVEEQm4ABTSYB4UtlzmaclymfNkL/nAgyAJ+ijwg2wmnxASjAmX96csV1lR+lnKQ1s2c657CImeMpnnvOIZrwZ5' +
'kQvaFVo4sC4c6K0zrldEBvfe5CIzeO8NA1TNLJaoQUHMLxha2zgYStybBhVXnFZJGnOQxSQKuMKKxGEahnoQgpu6mrWfHGKtePnc' +
'nrP3kOQ5GDkoH827zlYmSg7yQBuVq1aQB2vGmVhmhYkjLfcMkdSZi9gs85r6U5YY4mVrDcnWwRjHNZL8z18t04xK5AeNcHM90VLV' +
'plVMI1j51yKbn9wAr0Wa2oiSLKyY+J2N5qm1ppMx/QRUEGbAICOmQ7g6TPvSg6tL3F7qFrhjsxi9NITvQDTtZW8Z0mkLtI2hH4yn' +
'nxIRE4YW56blICImzV1nyfz0VN6TOB/mjwcZWpellzuoKP7lGDBSlMY8a6gN4MqArAypkq3LNCp02Xp4VOEzFh2Sps7MtKoDT0e8' +
'EgaszPTQ4WaDGXpBLwcxNKD5xWFn1rws4/UyMV0qC0z2SQldZFoGsY3qdYEgSgWKUsNA/cAI1NeDhotFhcnZC79oK7qtXtOypsuv' +
'gfGs1tvTQObPReWr2ZbcnNCGT8sSl+HNttlAPU1OCyNEoZ9q3i3DKkx5pIIUEEALSfV4nVAevzwAZ3t0qbEqP7CyTRff9+eJVQI1' +
'YgFVDHjoRBj9is48cWLE4kyDAxmhq27DxAIQlWddDVB+VANWfAo+ao2e5UbgZ4scruKGUH8ej7DdSyGDOQo4qdfioTiu9SnCAzq/' +
'dbzIeeZEE17UEwB+WtFhM+OMQ/+CYQ74YNGKCUeO0fnHOJgFuYVtOE4hg9uRJIDdNpJUOzpEXQ7NhiVJtTHEeBQx4WOfv9VwHTln' +
'/wsYXdB2AqPr7eF0h4wu4YxuNnyGqdsDPfONY1z65m3fY3iR1lUd0xmVDWCGwpgVCyzQweRXU96T2MUN14dGYPmaGSKivKomF32f' +
'YHMQF4NzMEfA/UAw2fhzKhjrOc+9QHgY21wg8LBkgexncIBRngvQnYiregueRDMuophbjH415thmwD20wec7wQ/re1g8tXLA4/EM' +
'GKAGdpdYubXy22zOTRckl8keQpYZmxt9xgCARmVsJl4rrHQqIC0fCZVu12twlaoGX8FmoqBLeKlbP9BzvWnXnNN3WbxTaPDkSKlD' +
'nj3SuYLT5BGeqAxzott8vaWztzD+eTw6CNMVMi4fKqs86FqCmqZdmz286ZlVcpH1SjGBOSXI46nopypNQvEk5drzqXgS6ozj9cju' +
'WNxcPILdC+PDcUV7/G9ICvd3moxq34c72ZLbB6euJ35wSPmHv9Udi1WEbakI2NjJDNwIu5TsO5s2WSAZIPNa7QM6SLiA0wdAXAEd' +
'y2BEBZIs+BPwgM5MaZC1pvrT89E8xOjrSQQ86dTV0e/3xTgBXbCiR1nYJGdcx6eh1gphe0lbhXAlUWolPIYlPRYKxhzpVE9s7jkk' +
'1NKei5+90kTmuLGJ5KFM1YNHW4BvEnZWez97hT2t6eu+yA29l0i3LJVFEgd9zZspb4Mom4SjQrY1g5UuZMOnwL6OodmafT1knHQI' +
'iGC6fV1K10yKBoBdosf7fkBXum3VbffkIZ3Pc/CeGB6Vx2QhPSBLjvoySQjcVL8LPWLLyOOJvFLRI0wwIoMPv/J4U2KHGTewKErs' +
'1qkjs4WyPHqPZCR1vzduQ9WTyUlFqpY6jj0TJyeSj2ReuHAPj8RKilng6Od21nIPs9QXCQajkGnrMtW9XObcS7WHMhVfzDg/Xl2m' +
'Egv9dPS6g0s0phHdB2qoZ6JirD7k6dR1/hY/JrkImUCU0H4lWs8E9s2gq0NPJgGJzYr29fhMV4dy2DyMdEcmMemJgSGku2qrDHAs' +
'JynjFGYBCSw+2ocLaznvgOKzEE4whoDsPL9dVTeGLk5HBsdUhMhuojlzKs2ZttgKlhqNqfrRvpEkRIRI9uTTsR0o470f7d6Q+jJh' +
'HwuhYs4cU4k9P55+NkU5eXi7jjSPVjX0wsE43QPN21Q7w0/BEt2u9DwwdsYmGk85wEyCCUvz9RQ18SrXgJ/w7EO/Ea7U/QGeZgjc' +
'z5P3iJR5HnuEqY/F+5hlY0zF70gb/Ig5dsq4mDBL3BPolx/F8MkQ258AQv/J5CDs/lguGUDvyEatG5/gyS9hv3NuNbU55bITF3DM' +
'brP8wCuX2yA1NAgj/ePRDg6RXRqYRbYLO9vvC8Fhy1EdYM/HyG3HPtFAwT0HoV+OvlVHvVgEY5tbxY3w1+p7xmFdR3z7IUdldzur' +
'x+EGBC19jByWX4y6Y0wt7hiVgS7AnC6kQwVHFyC6NFqhNz6IKdz9IuGlCYETnuX7YQaqnetUCDMAZ/r0vfMbHh2b/qqoA9nEefPy' +
'9e9f/vD2pfPVK+f3D//rD2+f//DqKG8BZhz8ULVl5dEfb5cUE+y1DfsDYZMgex6ruQHlGKKnrpw3DCd1SQtmbxIwvpDnFdPtYTYJ' +
'6WSwpiUtQW3ochYCP2nm2ls+/H19c0udWT2/bQtAeOSfbUTC5of/vt5CwkzErG6WDIJ7s0Q8ApuDwZuq3YDNYsTHwA5FkBqIppia' +
'7wVPzTcvciocwXPA1Ua2o0qKmLF9wTxKSDb0JJBu4wKMQE+rx0bXqNEN2AMwrwKCVu6n+2GGgT2NpdUiTvEuFIdfGhpigAGKc/Rs' +
'08SiKEUV9LRvV9jvmw3KAxJxlOx4T4axwQkRCgExQACZBnoSACU0CaGdrPCFdyqxF2w2zjSajJsypxZL5gaj6GMV35DHLrv4lY1w' +
'egyk3xNSZWU8x5D6J3FK8/RxEuMedT+oa+N9cfGb3YifE9/bGEzOeQ6gRnvLq9IHzYl2DzFh2vIlcqFcjBlbjJnzuZNeODMr0CKH' +
'ohVJj8x7iL8xk63KSKooRNoNJQShnyJvlu6n3AwaEZ2dgXLPJOXORin3vhx8DEo+sev8GO9km08tpwTRVvzpGSfLqOJDAi5I9jMn' +
'Euo/oJFVB7ikJuhgUy/B5HLFO/1XZ/cM7BP3z5B6tLtnqE5p75+hNeDuGVx6H129NDh3wuuEFw95ccxiAhXiXgVWPmPF8StQPGCF' +
'Iz5YTjSxfxZxpABPNs1MCEFxtzMMtcEUmqM6zjcvrqLr/pwXjX8H7smPO36CYhWNvwOHOf8e/9uyHy1zNxn1eB12TdJtaMrxWCNM' +
'1sUn5/wJCntvXrC8YS9YypsXV+R6YgflgMH9h40B7cNsV4GCoNqwXHu0cZbN+sayHnb0J4g+M+Gf2PakIGB1xHnqELyH3z7/gxJ5' +
'6rlzKk8/nTifM3xEp2jW23p9W12geMccvgf90FhAGLsgJEXTQVNnYhKQ5eOzr3+LFbi/OF7Rzbg/1G4kEos5dR1Qo7DMXioBUC8f' +
'EFzCQ4W3NPATA8AlTNwkcqMpsx5rmLH8Yp4mGuG1RThnF3t06gqY8eF/rOpSIewdPHhKEYvkL1JZNI7PQX7UBmYn5w5hZyybWU+z' +
'FBLzd0oO+M7R25JyNQ5nYJ2O+YSXlFFhnbhu74YA+bpX94queYYuHhFGAiMZKioVtjgSyN3mZwkKvVfq0AfXzA9hlk9jVGCnWT+C' +
'Gb0x0AYCtwbaGFiTDO6J5xHY3jGnhpg13yct13q6G53r7wlxMOo1nKmcI+sccCg7ijqTYL/iAJWvmhL7x7pqBeeDGCWpC51iYaGo' +
'klxjzP2IltrokMJeZKzomue0R2hXNECy+UEPtIRPGjcz4jxqsUfGMcv+542J8cZWwUylUESRQyxtP65hw0j1hsU1bAZQZs6ls3Ge' +
'KkxGxjgTziSfYkeRfs8FPBQciLlzJnb7hCfZjH2zjXuCe8lzoGyU9zSEGwhu2Nwz0F5eKGQozmB3RrDRObJpY6C5YnXhQ2jphz/O' +
'mTK3yueEx/kWcVnweLh8Pouzagwid4zsRSh3JYndphpejOOZittVS2RrWymWMHLNfUFwQ6CbB3NZAKVurgCpSMZdy3KuAJadnBI3' +
'41ZPoCZZ1EuCLMV4jQAOXBlEpwR5Y8uPYEXMeq+RuIwoCC4/QOQkvPz0fB8gOCUs9A3kJswSYKN9mXARND6ccMoHDu8GbXVRXZWh' +
'aZK3wha4zGcYnhnm4dCGS4Gv0VBV0EwLFG/NPW+YLTe2hfYYQOyGfXchjvJCIsIudrqZg/BH545p2sVHsqLNIYMXmQrTnKol9Kex' +
'fCRSVuayA0L7PpVPwkhWGyCAM/Os1VCx4K40LLEkA9YYXDQaBlQuFBDpWOKq/meHyHri7Ay3puJCI86FRuDKDFxo1KduN7C6fOio' +
'3I8AUnQijBM3sN5sRQIGQBo5T+H9T06AhQ6yLjc7aAWhw9GO5EdH8oIDTjAa4wR1RjBjGbhMCdySO2CMKHHiuxCeZSLJaa5ySdkT' +
'oQcMOjbkCIJH4G3rNkdczKYbNcPjPXwxBCT8BEuEsVenZsiFdk48UFBZ7lvNSLiQIewqXytPLZJBptDqZKQOs/5xe27K7V79Shz9' +
'aU3HdOhBQYqw2heCzT6Wyh6G7MIYj8UGAQDgpTj4DGp926pDvdtAY6sTyXf0jvH3Q8I45XFc/WjvBU/Ut9Aiu0WHhR8Kx9vndFA+' +
'zvA77+hdj25CkHDM34wBWUVlMCdkDCNsIVwoGaVkbXF0EAxi98MxwMIyjwGntt+wyEzbHwNPqkM4UpWWn1Z4nvZrhMj9xMM5jkRe' +
'03iYpNb4fK5m22WawRiokvZts7dE2mdzX84Fq+c6c7qUWaDAm2awPbjsVDHRqSdHbJv1za1MMbaiu1MhHenxyyxGgn0DFAK81hdA' +
'wQx3yZ6lr8qjKp1ZQ5n3y599Y5TWkGGlSXRGdsvvENi6IG1hJ11ny++Oc2RgcfZQMusvHw90POgXy74g/BJSrcV92uF+v7gSeCvp' +
'wXYHv0Z0WNZA+PEuam1xirrdMcaffzGy6vc/ocEcGzyXEbwW9ZsN/92WXBnILqaZg/TPsUKPHjfC5RPn+1evX7z8+pXzT8+///23' +
'r4+zv6FhVCQI1hyHGbXtEBG0qFfCFMa1vYAdCTLBEtMyC/cpnupcs7Bh+hlpvWNUu6ycD3S1qQHq+wZkQwDDsBnPvm/aorppRlG+' +
'8bQYuzbhRmHwS7HE7/LXBB09tUDdL79i5rWUJkkmzGtEuKCTOIyjgEMuBTS0BuqGWRxrgboyWaiG9Z2aWN848XK61Qr8Wk7Z6Dod' +
'WHyyGdw5yj1ceBfAtzClup51VQEW9JpHYVdF02rOQ2zq7ur1DcoTgYiU54mVZYKfGH2xYxVVH8eqAMO/tjt1Y0x+GCs/8EB4lnqx' +
'DO5Rnt4xh54lNjdv6Kbh5n3Xd/NGiQ0UV8rNG1IEiVg/hvwzy8KCVOxJzpzvgjkL1GRe3jFskPjE5sV3d6OZRWOAvBbYc/FeN2vW' +
'dZub9YeqZqIG7eghLWgKOY3C0eQr+d4r6MpYM21Z1FqQsbRDm3HfbC1rpGaRHjMoQoTRGZOiMWgIlCxMXFSRRFaq+/GY8KdESxk0' +
'mpsGZ4Kl91SBCvmnDzvWswI8ctzJI8Yt3ZWJUN1hDuXYyKGM0xCzkGBfiwZOAr5bRdzvlOUL14HDrf7pKtct36JARYDg036SHE13' +
'HDC9J3ZUeB144FGQoQ3DFXgK05SnKo6SNNDJtDp5iquPY0l8EowZR2/QOGcRJeMuqlVeFkV+jDf+R1tydjneRxJ1M+16rufdZdQ7' +
'YhPEfhCW6ylE7wVI7PvlV6jc+PIrDCb/8isjymxsiGJ/ewz7LLb1sdH3tJpd3g3wzRXsW6S8nfmL8/EX/EbC3WhAtQ1VnR/HwAUY' +
'JyL4Ekv2VT2ZKhl1bU2NmHm4Db78Cg+ZmlMdNBw8+cNcRaDtS3U+7EKPpHOFaqCncg4xVXyS8SAw2LxXej6tBGH+fdO3JkwxL1eq' +
'PQXIXVZeZEGfop41HmZBXwH0GKrqh9Oo+oUWxb0Z0RmyQI6eoMBnHKV9WVUlXS4e/oXBwNzO6uNBsvJkD+bFqAOonl501AHUi7VU' +
'1mbxninHyOAUGqln8yHIKOcZT57kVUBJ3MuSJJnq2nTa/sTgBAzR0zKtslMnwfuNp5kAtB9L8irDHWQyPlU50nLLHYpmYAgealul' +
'xx4487zZYjECP+6lm+RfxOdJ3H/OMsGp/Jajo058+7hRfeZFqR8Pxj5iAmLpAHjO9lSl4KvynNKAp/mOIc03kwgJjePHmoGmAWQx' +
'TkZC644Q8NWiilyeQ0S9yJjrQwZtQy1uZC9UZO+YDNlqyoCi/nqE2t6PcWodqf2LmCucXufsArHSazvB5pQ5wwRyw4gOy61GfDkH' +
'GC+c7iPIKefvpsHR2SeZ7zrEEDNR3NaHVKWw7qX7HsvJnSvCmDJbJ/gmckoY0YSDd2fhPEpV/AjcJ7EL0XRmOM0gKQANKgiNG9dA' +
'YzQwUbvHh2t2RPlsbeAR9YGQm8oQCyaOHhGEHqheRPTE4DyAmFQxtaZuOKrGUCHJtRlDheQnxVKEPMdDOqQSHiMQUTJ+c47BWI43' +
'erBNYTfQDAZK9eScOzcNsyt3lKkgB6FkKduuga/BftieodYcQI71dMmDh6O6/zyYhnRURe/FmA+DBPryooI+tSrJH1mcp9vQyxNu' +
'F7SUDsXo9xUWpgLWk1CjUfEwjCOa6BmCkSMywjYKBgSz1oFxpdPpL5CqMKeOYvVl5KNnPgIeJ1MkNkF97NXgriGPkbCQUbDn7tgr' +
'YeVSwookK67Yj1yKWfveothOBgzKYUmrp54GmyBqSmFGUGpKD6inpxPnxfPXz3/4+g8v/8sr5+3LN4greVSECIVciOgJ8ePtEsCS' +
'V9V6C9EZQrrm0VasruSXq/bmFuCVhTq6Wjlbumw6aKY2Aj9EcEm7Rl8XzGHTyTyUEPbxN/BuBidTQG3+m1Vb/QJCUm9uq3ePAJTk' +
'znkMULK43fYhJfVwkFQLB/mG66vns4j7C5EqrXhkSFjGYB7CcJCKFDER+mqo+jVXdXNI8B7eNk/qoMFtW1TdvDQk37ZjUsa5qQ1h' +
'CNd80fj0PxXT/LhD/MhISctkqnyVRthk5Ic8blJDwOUuM/XmTwIv6JQIyAgAN1rUmz9zjzMElDCh5Vjt9+uqUtVjwquTiYuv/oyu' +
'O7yBKQZamvXnTbPV6ue8fjJx8RXUj7QOSyoHvWY9ZB/6E/8eq/YnXht4VkbVNHnn6s03zEvmG+Yl841B34ykaCzdE+AUwTrrvs6y' +
'I6dsBs7ZdyfgWM0f/pk//DN/qHeMaXbZ4AU4EeDscFx5oKF6j79mFPlrRpG//qrXY86vmvOAYrnu5tznV1nHEaOedRf/zHBGzPkx' +
'vYiUvGWG2n/sy0Ii5RAcg1+uKESEnNy4vlBXTwLzWa6B9TDoqDDQwKr2Lr4eR9xrHD0GUj/fL/EjojKRqeenuFjm0rHJ1PH+w6EY' +
'aVJ+3WzZgoH/KeYpWJfN47HBmk0FEEVDkzhjZBTJABIiSIYf5heHTXJs6tMDOEmIdLZcaadJwMowtRIRQik4nJLR6UYpJ2EoZUfM' +
'sc0Itf+7A5OUMjNgBQSWj5n/pZ50JE6lJ5irKQunCYR3C1iU6VQaGfL+7sOsfxmnBDwp2hEAOyJNaXIswA4sRL1GGJ16R53TGa13' +
'zQTlibJaG6ZQfdG5NRX3ERpurFqqlFss0QlfZCfOBJQO875kaT3RbOE60z3KtJDnnEksS02ux9Jn2CKg51EZKF4V08OCOYYczDXX' +
'T94SchAlgZts/Eb+99oSwfbxuPVYPfzbh2rpnIJjwgQxzyiPkjhiYTxYGeuaxNKGjbJbJm2cITqjYiI25gSLGahTkZ16H2oLqs5w' +
'HlMjz8mvtEAxtydEfvwpC+RlvRXycvWAKTT9/MBKieSdKO2hCijlGQo9leTqiHOZ/iq4VyOygu7m1S2q5ZKBXEXyrHmI+89gYUgq' +
'3Q3QQsAM3+ov+d6iJFbNqLbRN37KEGfYn8KPmfcE//1EwGm1gbGVUd0b6iaVKJ4eycYck2icf3joDs3nn6m/tnWB0jvVVmmveUf1' +
'wRa1RSxR1V6EIsHlQCYYSRoj/KFRIgh1Sw+77QhT7HmI8qe58kfJYVxjW6g6OEITkdJ8H9KqHNU7Pqp3fFTvHjGqdzgq4FpRE5P8' +
'SmMTwT0OoDG3Mt8XBQH7n+yZO3R8pkizocGR0AxseFb676euDrsbaPoLOE/a2+v90AReqC2uBfk4zNwsMyAJCOjmk9jtwRdozMr0' +
'kUgFxM0JYCBldpiCoV+3DuYuuw8Ak+CtlJoZ39HFHjO+56qz8gwxvorALie6BIKRlSuALxjkjWT5vkPDGo3MX7TP6V4n6bHF7msD' +
'pSZSx6bkiU9LMA9fPDLDPPqUTaX4kmvJNPaDUlMHE21aKZk92HjajzUWkcbq3LGY43yiItQurMAxMlwYjm11L9QHoFzqxwuTcOgK' +
'U8lsdxV6qsIhqoaxyCl/bzaYimieSgYZ8FbG+R8BQfNIsblPcYoWwgldhy5vTJXc2rIIHL1SgMgm0mHNQ3jmQw5bItZvgMHN3ePT' +
'vbDdyFrFekXxhJu75nFFudauzIucFizVXZCDpVdPIShdN2LLzAx5w7RKaByc7IWVsOCK++PGq4+msRP531gHJEeW0Wd5XQQpypiJ' +
'MYwYApqeVhJiEhN8CqSIGKF+VwyNj7PaIeewPnWlIh7sPmaC7y0XGSwX4dZMIw3ePKjSecIN8zQvipPJPi/9MrcnnTqI3PuxZ8Ha' +
'VH+5rdaQTQPQQS2GKpTLtTtz8ABY0cy0TxlPxoxTQUFiS7Z5aT1CGhCyXO2MfrMjYjcfHVdamkxHFfbOX24rp4N0o7tq9XgNDwR/' +
'vhyq4mPli5YbKve+og0vjp6dKORBpS9FnHvUKyCiTl9qnhLqrKMqA0xLR2vfzAalQi1l2R7TQ343sruo09SSM+QsYGeWV4VMXzzL' +
'ZfriBNIXD4hUDgQqDwbgjoadel+3Eb4RYDWrYD4/Gcp1Im15CRmMVxQz4jFTjA1ziezNOx0mx+SdztBbUUvLEvH4JC1PSz5IO23e' +
'W1dMlIy42gPuJIagDw8xS+gjyRs35kYG1v0ewibzL4TcHHs8ObPdA3oa7YjNj0p7HR+ZRduS9hpk5ojwWNTkuPTZUq02sEwizjoq' +
'IZL8mMCZMJg43z//+pXz9asvv/v2h1fffvXyKLvkTTNb1muGI4eKaO6wB7aRWzQgFgu6efjbLasrHECcbdNuGYLcvP5QLakL0ePb' +
'hmksGLBcW9KSmzN5MmXXKeg7WrJ6LCZ+6RQ1XTcuppQFCJp3LIksqzenD3/vCgqZFSkEwyw7cEoGz+uiXm8ba7wNvXmU7VLZ7i3J' +
'8DRrJU+DR/MSEMgwbILSPGLgddE8o6TiHtwxeEJo1srXX7KqCU3n0tAZscAoSJtHkpTj3pUh3FMDayVkksBtBFsBA3MCS2COpj96' +
'+Htb3C65/ylYLiEzpXNTs/S8MHvonqr0FhZdP6AgRJp6H4BUov2SYaZlsbTmp1Agdscmt5zuB9YM2LHbkx71OBA9rblgb3N21FCL' +
'AAlJyTM+F1MZLl7482YNBvKTLAjAFWOzc563NV3iyLfVbvt8Wd+A5eYEs0S1J2obtbfrCiDHTv79v/3f//5//n///t/+9d//r/8N' +
'//5/8e//XX++L/EYscD1gRinA/KeOadvn//BeeqEfSL9ttptT7EvV/W12xfn0LBiylvwjOUwNlRLlqh1uqFbJp0y6tP8kqQ4iCrA' +
'E+LooHa6qhzEyExlXcQfZGpkZGd5O1jMLuwO9RK01gQ1zxYFqopFj2QFeV+OZ1rUkyvmNKEchTqZR+DjhpQmJ4GOzg3IAMTNLUyL' +
'zMXOgrijQKULH7ImPeJdAoAAg4REKi4IuM6ntM2sYvpnNDQQXaEFVrNY/52ITDpYOIrYNAasW9bsCloxVbvX7uDDgaaGGcJsQI/H' +
'NMuZ4UkF8VGvv0SO5fWXLL/nl6agHxItPmG/Ypl9tu96K05myU5myaAby/7BLBG6MQQNDzrA++mYq3RpglhAKJibENwYCsQiCRRZ' +
'isZALCKBNkRn3WmJqlfkDP2I/IKk5uUOA6SJEdE5Hl1dGliapbqrI6ksdR1sM/Rxs5DDGt+q27YV6FvYtqYjfPf0kGZQaVkv9ujL' +
'wsimMOsGKR7BoN6hDkzLORgryatlEeL21IqWGbfhOOc9HGdO9YHsv1fKOucpUIq2xadsN3UtwsUT55nTtaZTD0K8dqbaDSl+2wIg' +
'FLw0tW/8pYlE+B7YVIB8MXBZN/doue8qLdUaf9xD1oNj1XSVusuHONAQpwyB4LetyiWjsai/KIf9eA53lT9dkqiRJPaYJEssN6eJ' +
'Fu5jv84ZfFI+Udt8dApEsO5r2mYI6U/jPdrmGcZJSgerhl8zj4WR3w9uOOrLTVhOBQFEYwuKihheh1lw4ICNsoYm6zCoZCaKDHjo' +
'A3R/xK6jRQ+pEJqMxpTwlBRFFIe5wQHo7fHlYeDWcnkYAsrY+miqN9Tp5r52kY48CVNdH+f1n12PeumPrmxu47L77gKyrhorepvK' +
'DnKgn1zHXOsvkc74oStDokYCfEUY62NDnx9t+OifkPmGjQ/3jtYKy+QRTnuzMXCm0AqJ/Dd0msXR/KS36jElNAwOM3v/QYGFPJWK' +
'HLX9GIXola9MXqARD7PxIAnOlvJqodqvaNDVYgfnLe3+cotRQ4Ba3zz8qya0Kusem3PdPz9FTY79wAlHglx1kvtgnTwp8rkQ0CXU' +
'PASY5DTSzltfdOVFP0VFPswmhCx/b6ejMjMkaq9zu0B8rAEz0+RPWyRRmGN2mEwFRBxCsmIR8VX3l9uqLRvwkGBaG6cRGh6+TApO' +
'ldlFVKwgup/k6udUy1EailD5qwETbmCq8m9hekgGqrht2qLmXlSGgslwndnS+fxP6JMQuhDDj/7LiZFGbkjCYkqKMB6couSTLifW' +
'BaZi+WyEA+bd5DbKwHXkA9HrcxTPD4KxSpoyhHkjx3RT2JKO6izRuvrIbhpUK4ztPjND75I7znTfESZD3Q147jtMQAKG3zuCoZ7c' +
'Rgac7cHQUTEFqCa+u7cTQbU0cDbv7hkQnraC4mlqZTI+jngEGweLb+fHQuv0AbyCKeVJYAapej5RsrPty2ifbKcqCB3NVNac6vtc' +
'vGZAblDAc8JROc/OeJTTuBzPp/EpYyOPG1suayIlHxbA2EcxOtOH2RqAjMLXLQhHl9jIMBbND9KLPbrdwaBk6kFU9WLbLvuEFRQg' +
'4JG6YewzQ0eZz2fS0FHmc8INHRmE84ChI8j3ASY8/EvzI7JqzAyx7t8i4rIHFr0PSZCOaXQYsI3h2P/mH5ld8h+ZXfIfdZUOSd0k' +
'xvjqfszDCDRx6mYRIq3mowloj7oUPjP2G4TAotuAwXTJEFRdVhxUZdPjRdaq7GVsBKHaUkwh1E3dVvVWN8cYlhgzEcb63dCokmt5' +
'RCQL0OMAiK5ywyQN63cuD60Iek+PYgj4LolY0lsiZ1C2kjDOcCyyW8x8PKiIrOqnbZ6nZ05ZgSYbNRBKoz2AYYVmHyf4Xl1FOesx' +
'939GVCfClaZRjs7L4Ka73z47dvFFPEpYhr7y6ehhGHJ0J8P3RBTcB6EgNtTq4eebWmysNWV2QG2DrUDLBNhJK1SRRebWUARxBVho' +
'hV+0Fd1Wr2lZ0+XXLS3rar09Xe2gOtIt8ae8oFY3Pi1LZOffbJsNaAUEpgGA7momnJEKLHm2ShwoqmTjVWRuKWByeGafYEQJs7rZ' +
'w7qr0eyJ/e9J03FFDEubkmSKPJ3ZjHBhsO8yYX3QYxO4J8pAzwDbk6UwRSf90J/yxMmBfMifBTyKxNMfeqKkp+pf9z1XjQtmROzS' +
'cGmEmfvXAqhhof59XBaS2cBWEA8wSg9itaS6UUMGQ4caCMVBhJpMAxlgu+Vx1Izswahh5DYyPLV4ll/2Zjp8k7CLStMmjY+ekbip' +
'nx+NSCM9k3RlJfiy0YCKxAQpzQRYR0ySYByRhvkXrwsUM3liTBmYAwpsFkpnIuUdq/66GEfXg+PNF4/R4bQHjbEnu9DHMbwaxl+B' +
'cPyX26reNcLQaqDyy+TpEg1IU/mlmscTdwIyfg/qWEx7HIBBa5b5TPo9h/qes9+wkNdv6jHI+l5s9JTFiB13LD4VW9/whI9CXWOG' +
'cYZajGHAUN8lnKM7YDs5kiEBjin00z7eTW9lRXyTZBiUuiznPo17PeKFbz6K5bbgQ2tGcvSApCvaVuABWXUbgweq7qvXFffEYoBU' +
'iopwjywQLWgegjzB0UtJkZBQquO0Jhi78ugWEC6/besOrBNLui7bRoKt9DT8vUPNPX0el75+xFbR51nHFS1sBcOp8j/NRN18lLUX' +
'vqsMH8xUuqbcq66HOs7dvmweXyJuftb2E3rQLaccSQ+2jAHrJPpxBkNwqj2AOyobxWvDtOdGeQzVS7R7kX007UXh6L3AYzfqHrCg' +
'2z3ZwiXaGvPRAJqe0yzhHvBRzF01sjIMdJV9BpC1R6bjgO+PuglwJVcJSq4E/u0ruRaYOMhDJ96SmBk0ep4CvcxnIeakDlk0s/QV' +
'QCjVjEOpRqMZL8gB2N1xzHViwK3tw1knQgmqLQJ7mmmbYnIg8wbeXUluYI31Aq8PqtKj/DjKR2do7xSHyIITN9XghzB8gZ1NPxjC' +
'xSnGJlFQe7HO2MRJxHwSAduZewqlVVAG5ehOJKbUjA4wsUYYwC7F7vLRxAyavpZnx44tFwPKehB6vqJtC2p5ZUcVluE9RlTboRjl' +
'+zI1PdNPN6MitxynaioiAxNinyE1ZrCKqZ/rwFpjz0zO2Bs8/ARzavap5lSjiwh+kOnAqtxzRq7YerC37cIh00gl+gnlQuIYt6Fr' +
'bH9R6vheTnNOP9+jZw7+MfCBpFDmPTH8YRKWeRKyrrb8NaOdYI97ZmarYKnbNGcYwhxeWLY1XUumXl1okgT0ceALwypbvGHEC8Or' +
'0u4Lc4xQ3PNAL/IpZT7HInWDho0Fg/3q9fM/Opd8Ak9ummW18hjW1MkzdMT+Gh6xe/xk2cwajy7nlL/7rpk1/BWwxAvqAe7UQrx+' +
'jj94gaK5uV1Vy8Zrq5q/f8Ef8RJzTGC9ol7RzNuKl/kdf8jLbMGe4i3pB/GNt/CAv+x4gnNvQzF3OC8i8p7zUhw+0uPge7wQz+8g' +
'Oivxszwe7SG6LF+I1uhN4zHv+6YuRa/Bex1m+eKzgV97va6/bDpcobpEX9F71+mAbysqe24J8COGZbqqy2uV6eUf5usJD8nv8SL8' +
'lzq98A1Fg9A2cAqfcy4vnfXtcgn4Mc4z7AFs59PO+eknJ5y4Dv+Dn0EUebbwKGC9xD/t5BT3182ymdGl//23P3z7z1++evPm5Rs4' +
'POrXhSqjTw2wNtpPKIWpbe43VTN3Vk15u6ycf7i8dE5u12U1r9dVeeL85//M3/jVbtO0205MofkUtrrehWf6D9f47jPjF6wlDOvj' +
'RHTkDrB97gYd+a148YyP7e2i7iYXn332+dOuaOvN9ovPPhd/iBAQ5/XL3716/f1z5+vXD//1d9++eO78+//yfzgvXv7w8F9ff/vq' +
'jfP7b394+/yrV2+cc+flD29fP//quXMaTp+GZOLIgJDfV2WNHr7Od1XzzPlPBd20dcGjLKr1w89t3bjOFqzrVddVDu02VbFFdci7' +
'BnerUzYPfy+bpyu6dOZgOPhPvvMclGnPYAsrRPNzEIDBvlM1a+cD/bGmMhbBh2ae3zSQpwXul1vwQe6ciMgudM7D35zbFcUx/eH1' +
'cwisgzR1Je2eQWXPKeA2Qrh6rvetnLaGhNcULkSnrLYUA8RdZ337oVp3T9cPf/vQ0AtWu6uXi9sK80SCnZWB760cAnwYuBYwJPzl' +
'LSLJstDp0w1t6XJJdxPehugrTOa2WlHnFHbCl7R4X7bNxmna+qZe06ULicbrv9xWRV02E5iDVVU3vI1qWXG0iW21evh5WxeNzEkD' +
'RRdNW//YwOBOH35uPzQtpKopGsCUFNlt0FBcd2Dba/H1pn34W1k3ne/7sqsLFm+zct6+/BPOp/gcxeJeW63Lqq1/hNU47So2q9Xk' +
'mbOpylYk0qFtVVPXWVcfKtcB4uo6Dz/f3AKoIUS4uc724efZLUQRYRyK7/sgnEAOForePDw6qFp3sLk2uD4QKboEYXwjluZDvV5U' +
'DOYU5r9y6HbVdPMKkmiu6xX2sFjWKypn2Nk0LSb8meDG+qrqqtWmWi8auSP5BHTwn954WdBmM593RVtVa9h0n2Ho04+sWbHIpwUt' +
'Fhg0RSZO5XQP/+YUmD6ebRVY+m9X9AZcl1poAAWbBk/oAvdPsahqKtJuU2dZd9R3Xlc3sNnq9ZYWW9o9w3bLqoPe42DeVNDSElxv' +
'wJmqoyC5L2jr8kTKG9zrWF7OBwZKSR326eSvn53cdpXTbdu62J5cfFbPTeJ0eXmpk6affuLP/X/+51n5pqjW1e9pvd6qewQxx9r6' +
'5iu4Nt/fX4rmSv778vJEfP1k8lv+9BncIWbdr1F4NKrzR8MW2AtLI99X69vfLZumNdpRT4dNyXe91r5db9vmd3DGtrKtWntmtqS9' +
'4e3U89N/0KYFJvIfzKGqKQSi7sn/wZHWf549/UyyA4tq9/pmdrqYwEW1uHyzbev1zenip59OngT4v5OJ31YAb1Kdnjw5cU+YlFPP' +
'Txf+slrfbBeXl5fRxFlcLq6C63P+n1D+h7D/XHBOb325oW1Xfbveni5czgYKSJ/1F1+E6X8GGXD9xRc5+wP+e33x2UfVYRQUFy6d' +
'/JXZjC/lCC5ES0yYPDkvoDMnLvwRij8I+4Oen4B0qbW7qneni9BdEHeOc4FcvGw8nLgz+YPo3YaPnZ6cIzuOq3BK4bOns6vg2oM/' +
'J2fzCX7TKBJikRCKhCNFCBYhUITwIqA40fq8rG8W22p9uoA+iw7hQFwV1zqfGOMsaft+rApf8X4ViGToqqqU89Jdws8vvvgi+Omn' +
'UJsLjSg43eVpdxamaZyQ5DwMwmgaxIREE6glV6p7GpNpPE0zMk0vgLvRvvq+Xpev5qddIT+7vewKH04O34F4Zor7WdWe/PQT/gAB' +
'4L6ot/fiAW2rNT2ZyMXCd3r1pqjoWpQuq2rTVVT8nFW0WGiV4ZXxaebIIoqv6nUl/kbhgP8NWFDyeT1raSu796FZFiAjaB2kHyrj' +
'I937+7oDXXInKhXVsuq2tfrwDV3SndZmXcouNbfrLa3X+iDemxNQ0G67lP1e0Nv1tirVp1bVtlL93dCbppQD6+j721b+am/rdad9' +
'aNvcVW1nfAuuknarqn+g67Wsv4bNzEuoVkqIDjQaqQvZW3rbNqoDN0ta1FWrVYai+lGdIz01zxDsZHObdZfZBQj7LNjxMrioP+f7' +
'jlO8Cwx57C67syg8F6+KBW1fNGX1fHta6/Shww3/2cc+Td7UawwiAX8YZCNOJZfgOuHOYA8mPeoNHXv7x8sp4B29/eYyJHlwAZqV' +
'ttq2dNs8c4pm1lYOdbZMz+IU1fJ2CUOrVqB+qQvaina29bJ6AczH5V8/XmjkkL6vXtD1B9qd3rkLOTfFZdkUt8BUcu+Il4zFPD0p' +
'sPAJ6gTuQId0eQd/LipY1suFPPKFMfsbuPpfiA19euN2hftafm21u3z7xzM/d1f3l2+/OfPD0F21l3F8dtoVflEtX//0ExMMMUf0' +
'srm7vBl12ljdu6v2zCeu/DvijjVQse+30RV+d7v+raa9njI8B4BTeqbZ1QTEVMRdLoaN+bGLxbvCpwVE4rp+mE9GCoduL76GlVNq' +
'rUuoc+HcmJrwG+HBIUfmBm7qQ/QZr8wkYtgjFOSf7pZ+EA4KN1LbduMzafH5crOgl3wO/DB65gfZhdELNv/QpHlQUjwbSm9AL/0k' +
'Oa/PhKPtoN9cN4VdF5ZNoZda7c61kOCzt388g0iN1f25FhTMn+6teu4Hqb26/kY2Yei99Nn7iJNlqBhqoBxIADRCzMd/o6taL0Vc' +
'+9QNIas6evUAC3KjtK6X05FJEvh1coHBaQV2c+J6fhTraz0M89rcjJ8KDxqJ3dW9+KM9g9wd2ndCYULYDHybTp5UaZkhOsngLWTn' +
'O3mSVUlWENv70D15EoXhbEpk/g5td21uDuxw++62TzmJWMJzFT5vzHn2iXMO8xT5gWXSlT7so6Cah5YgSsQawF+wCPoacDNOYVkB' +
'zuQB1e2vQJy47JRaK4eSxKHxMQhOnnHOkFVCM92A+BSftjAgurDPTf7KscsgcwUixy1vpc1G/xI/LgCSxamvn2ghsgwK8jK4ePd5' +
'evFOkhw+3fTy9enkLPUBn6so8QdMaio15Dc2P20xEkU5Cjo5K0qDZIhH7dmpH+Tn0LQfRhM5btlWP3T0I+jc/8oT9DV4K3fNUg3d' +
'snExPDgCtDPuJaHv20j8fEE3l4adVEzP+8vg4v3nIbl435ufjl6+fxoSnKDowJRI+qxmpaM4nRgqrU+N9lxrwEKQecHT0I9iNoOE' +
'TGxNmSW0RoeW2Y8DruJ3tP2O3lctYypAmnBfuzPaVX926WrjFs3SbeuVS+Guw+kZuwexhOAyanc3OBTNkm9y+AiyzSBl8CmH1WB3' +
'Y0i0y5GjyNxdvv3jU/A+mC0u6WpzBh6gbMBqL+0u67PZnbmz0NK2OydsQN5s4c7uvMSdLc6BT1IBE/UcwsO/gOBwo+Ls7syPU1kb' +
'YH8jN4p1T7V3dF0tWd5OWmCyIOmqpo++z9tkiR48zoNqLoOLO/J5doHhNFrINutc3O9dhlNwOrvzwnwiO3keBvz5wiPxxI3dREM5' +
't6yIdvCM1QERa7g6AVsdbqGkS1ps60F252J3eVqf+8nkaRicvf2j6xRsBYOzU5/12s8mgHPEV5M9067RQwet2HnF3VPievHkQp2e' +
'YucWC/PBuSwmmxhlXIRNb4z7CtgcG3tHzcxlzgQe+fH6aQ5jZ+siwR3k4a3hqsRxk8nkDOZBbQrZhqgvvrmX7+qvIAjigwWM1frV' +
'6I+rdO/oaESXKwzrM9azZutJCFu7ZPI0xmWtYVnPTv2QL2oI6UVqeUZF6ePWtN55NSwWDlh7PfBOqXd8UuvFGfFDt96dWyvuWej+' +
'VQJHwbg3ktF7Y3x/6P0Kdfx+6xjOc7M0EJd6d06C3mPIijOg5YpqzC+Di/nnycVco5ncGEkvPeJn53P9SneMUcb647FB2bukVbQN' +
'jgTqIpvTyVk0bEPdY1CAEC/XXdAsbUhKPNZGFJxLnC7bDaggLI4ng6AIGhyiVB0iZthyKn6a5svb7S1dDyhit0P+Cg5Nh1L6qR+y' +
'4wEJgTp+jsQBC3Nt7wwu2TM/7++C2WVwMfs8uZgZu8B63hyNa+9256czj0zOurszP8zc7l4RKnzu5S6+muI/QZagwG3wcM7gaH0c' +
'77p24da/IZeXl8Ex3RWBgTsPehG53f15aBD+bnduvOltdiwB74CKBtl+Mqp5c9v2A9fXDbZENuBatvISzHDdt3gHZshROFtBJDnj' +
'Nu1f0XjHb3feVlI2b7twt3futs+87Keq2MSZn8WyEX3itjv52MPJiZMhU7rdnduaOEBee7yPQlgEZIQ+4xWZvM125wGsmfjc+XZx' +
'5kfEzVzteB9/hJlyVFsx9O68DC7Kz6OLUls121kDGf28RM76EP238QcWDmG4OQ1OgW2LMIePhunEMxiGGPpCGOngTAOxiBGPYRsU' +
'12M9rUogY2ph56lTF9UzZwUeycj2AhTAVpNOj58c1Ltsu8ur6wEzJfhMw9frshb85Ob+ks3WKZ6eNDmHLQQTYs5XNjnDbR1Kz9zN' +
'tvM3t93i9Gqzczf31/pWrJEgqWnEEhqKblfZbrvNznv7x6ckcDf37AyR2NVrfvzsF6yNto1BTc/vnOpDhaktmd/BiMihxdQlAiJS' +
'uRTDPPQjrU43o9RYuzQw9hBCD89jiIrItSthSEgPH1dDutAu1qLZcJh2HKR5nd6o6/RGbAV2cAgXDJNk/LyCAuNm597cu6A3Dwij' +
'wWE8No6PXEn19Mz0RjF8Q7B/9fy0rVeaZrdVOq3v6nVFW6nTCrTz7sOn1a4IRGhJO9RlWfTew3J+PlSmp5ORwuFIoyZBCC96NF3X' +
'RyLR7g3o7R9d9pc+pIFumBl8HuGBM2/RzUjYgyaGmR41Gr9vm003VGdIc0nt7txOKCpAm3epVHqbttm4PgExZlWXl/zJhe4ZuKnX' +
'4KYHbboLoR950SylOls7gU8CCgizJxeG4O6xi9RbnIFuKHfx34lNaRcPlHbbu8vFmZ+Qs9PQe3fmQzrILTsA2Jz37mxx5qsEDnpv' +
'3v2G/JaPFHoNTOYzeRIPsRGcEdne69zDzt3ew2cNXgyYBV7yUyQx3IpsRl3Mn67LK+TQFXyoRyNKMW15UdR721ZyjTvigvF5c2+3' +
'VzwJyoCGpKd2DKOzjoyKkOO9hy/K4ze4aXbn+VnHuEEvIfDn7pzIJ1P40zJEQ40P3drfh/NYtpim2OJod7woML/u7rxYVQ/DdKxH' +
'Y99OZOXswLfPI+1DQcAmI07VMxLbP47i0rKZdZcQPRC4XkhyN46v3Sv4OyFukl67VzFxPVCrx/ADEFRhNG4cXLuAXOaFIXGjXAQ0' +
'YXPD23TmzmpT4z5q4NidgyPMWUe8UE7pOTi+4COc2lhJx7K0Uc4FLxg1aTZLiPCEYRvaNdTFA8tIKvb9WInQFeSENxcnE/t9f7P3' +
'Kt4/nNFLWUsWjP58mGOH+SsC19BsrBaT/r2YWwnv1CC85k0odc/pEXaS3TlwqBDudBaqpfVOQ24VSUH4Ji6T+4kfH7aQDC/mPgkT' +
'yDEaAZPXE0O0pG2J25/h1Xo+Yds/j13Y4GEGCAk+IbD1o8CNYtcDhIurKHSj3AU8ZYmF3paWjd8ttKlT1gLNy/28W2hLjm95kEoH' +
'fnATPcZjcdkt+Ja444TVfqZ6DJZ35wbunRvsOQ/6dZjA5rXaB+WpgWLRvhPDZvpiz0mBJuLHnZL+VezhmNT15t0Bt+vCtZcR/UXg' +
'eouhbDhWWrT6iLt6NEmqcRWOnRNdNvQWZscDq87zZiyDI3NsGSWu7MwRPH7ENX5msXbNLPv7A8fHlh0WbVBinHXWPVFGjMHDfthJ' +
'nXm2m3bkZI8qtIeWT9HYrKXrYnE627mze5eub9xltXbv3LLabNUJruen+ODzy+Cnn5bV+vNMB17QR2qcE1MLZxk++2rkx3tovOkn' +
'oOsWWXKzy5nuwLK+mZzBCJzq/nKm+6/wF+ZR+KPwvhrbldjBfTp828fP/OQ8dm1fB5eIaudW96MGWkcsCBaDBfH8mLhYNyPuHf4X' +
'18ILR6uc+1HOq6QjVcSKfkEmluoB/2KKX0x5bTPqjdfi29DjsXtPicu4P3bRxcPdi8pTUe1OiE9NM9dup+0oQd95wMYH7u4c/+U9' +
'2u6l6nhstwO3G5OmKzZou5dwS/ZG3/Xbm550JxS23gKGaKmhN0mSgSExFnZEs83z+uzuaXwu2oaEmHdPYy9xJa6SweY0zdzGbH/W' +
'k+pgiVPZZGBKd/wxKF/jvmVyd26ruufysKimNM+NKZmcDDQKOy+RknKaY8R8MrGUQtW/KBgDXG9ILOWgx5GXj5YciKEam5iMiKLj' +
'oozaBqYsKp4PbriPpncE98L96SdT/6dg4JDpvtTf/vbkSVDFNKlOnun+dtwB+beAvBPRNDp5JpCFtDKLtmlWUIbQpIIy+ss7utrA' +
'u7BMqig/eQZSb1rF9GSweU0ziGEBUZxwEph2oMlA6v7zeQ5eaFyV1xdEUBOr6WGgdDhlbg8ArdCfExrRhGCv0ygn9MSVC2tQNdNL' +
'kc+IHIsaY2KMEUbJdJEXTnfp58KV4cJ6R2J+v6KI+iqh7Kzj6rP/n7i3+3EcyfLF3vuviN5Gd0opikkGSX1lqQvVnzW+PdOzXbWu' +
'GRcKC4qiJFZRopqUMqXpLsN+Mewnvxi+LxewZw14MBeeF+81DOyj8z+Zv8Q4J77JoKSs7ovbu1NJkfEdJ06cOPE758C51vHhH3jq' +
'mgEA1u0nyP5IFgG6ASdwxN1O6F1XyJm1wtZWlNwoHoFfJov3NOnnoGvv13p5Zrs/6N0LoYF817hE7GzlHkLsHCvFtnaUA0DNW/ok' +
'un1LjQlrvWq0nNoiNaydkCmKadiF8XUZeYanhJf35y8UrSiNgX0ZDYxlNPBU4BklFf6x5wM/ZUtn5GSfUgQvDhZxCksAJnkQXXUt' +
'N7GimF5ERUngeUkswqtP6CAZzOWiV5EeMLZqnMNNxAwc+jz8BR1YdpJis0xzjPqxiQWUv3sKzBfAQh4xH0xD7ShhRe/xO4OwNlZi' +
'MSKwejUdSr5gk//4HJ7XK7IBMW4BLUopfyQT9uMVnrQOfePdaXjeKRAW8/2ZV9PX4PNmMQarpatPZsFoxJ4G44UXp/CUQty85AqX' +
'9GwYzq8a92sX0Vek3NkYGoU/9nyquPMoAimuep19Cn+47cebE4xVGPe0c1YBLpOopDy7KwvtmktrciTnenZPpz5MwIpOxW4w9NrY' +
'MI39gTeqs+HZPb1RaEHqzO4plNdtMpdqBdylWtEnIfxb4y+YQlxMzVa05w961YoCKI/ehDWOozcLXZ571mb1IoAwYAGgkJzdg7LQ' +
'GRiF4TgcpiLHWP92v8rytDM7PAFcI72h4F/iJ8PpExvFbD5lcK7RrfFVbyiQYAwh9YDIaBh5wxif0kEaIgmO4sHcx69RStNhfPXm' +
'NfL7BZh84qVt1H1jKx97PDvoXe13KGNCPu060D5H/TaLmB16U0jQo/r7949hx3ZQ6on1IogvAHTHAGdmFUwpR2H6Y0/XVs2WtP10' +
'M7sP+PmGP6lD3pK2HHLW2ZzrXZuJgPuIcw6m03RXjcS+UWLUosmdLWmDNANtxQTO7D6AAWgHgmhCtdozTxQWNoGyamEFPX90e398' +
'wn77g9v7Y29Kw25jud6zRRHc0J7v3d6zRRDAIqC394felNKuDj4TkFtaWyF6bxhwRTN+Ar+A6LoLDjMTS2fbyP3+4NwfHd93fJM1' +
'vLegpfASOt2VaVYWzK2DxhWXhl8R/kZ59JnK5tzKD+CSZqrgEfVt2cihw+ob6fkUUgWXDnpBCPrlwGsT5IRhBpJBsdlNr8aeR/zx' +
'9kCqeFP1q7TMFld6ZhmwcSrDNfK3X8QVALFTsDCdz/P0ql4nhlF8ffXFsx+unKvfff39766cKxo+v3Kunn//8uvvrpyrH5799mt4' +
'++V3//TF1RsItnjQOhOZ3aipIh8BGmNaEIAe+HywegNnPADvk+xOwHNgEUKcExoPpbylskUylx9QJ6Bir+PZwjigEG25nm0UGrVF' +
'J2uzKCyQM1gO1npP+mOKoIrByBmPGqdD32/oNljmXnaNUIyBwJj53oiBMwLqSDTkGRVC98ou5iiUWb3mjktDMLvzBXx+MHDGSqFi' +
'yi2ala/2VpgCW6SZ4flzooor15RPgiAaXd1ejI489P1IHFV64DNAUzpon/p0YBwEzdMZfHQwsXY6awLWDr1mXWcPcJabA0+zOWtc' +
'HNDz4GT90OuPoF96Gy3fWtz22o7/wmpbe8ftuuWUKq0FkGqghGOwZHCkukXWZqYfUj0DHMDjIIyH4VX3MVjGhuCcxAkAaVLmNUYT' +
'mg2RWUn5Qw/pcVyjxzrMwU/BqZ/1QGZe90TX1aWnKRPEK2hw1DZZRjX+xdWgOuTksQ1xDLruxHgzClvbc7reYHCm3p5WCyR2jDeD' +
'QWu9Zy7hguZacs8fcQH4IdRp5kIK1VhQa5tsC0j4KECi3Gblw7+sM/DnLQz5DTzftl0uZkvLw91gqLGjbVMmBg+cQeh7zJS2IQ1T' +
'WGKjKKaa73FLsoAdWmIvsZaDNrlzP/YGV1Yhd7ukl93jQoeo0A0Y/Frb4/s0GNnwvRr7GFyG762zN+ZVooWXUSEqgM7dpWilHEex' +
'H7Yys5GewYvYETD245PczGpcEdUtlEADwB1vgRepOFkVaKLEwR7nGFxknMAycXgIvT4e0MC1cHY/9bk4NPZsk6pLQJci77k5U2ZC' +
'5notL8How8mOvdGgOd0H+OD75qrsQx6KWejj8PjiTKijQ9uZmoD9QiMcbLw/PAX51VX52bEfOu6AW7UEjiFNCfcsT6W2YAI3DIM0' +
'Sq8MAMj9CQxtdnTgnx7VLAPul9Z7fP02B87L9xfiYM3Bu69f9w1xChw/dFQbhKltDZkq3NK9BEWM5kolmWp+RF6+cl4+7zpkOU3c' +
'Zbr7EmCvh13nis6vpBOPH6bC2RDzydJ10A/QVDkDckgmEnPwLLoGibh7C3TcB676JmQdZxWuox/3KVH+y5gHui1ELyghFBo4e+Oq' +
'W1RuvTu2Twr8H6/12hdXnNW7YxscDcgCcLdcP9FIibfgKi07hwzaEg9HDnhq4gm1WQ/Cliy+yDArdo4FM2249Hh3vDVRz7A1wZTx' +
'oeUGYTdkk872eVHF5IZ5Y0Z0mvKjh0OpuN645hJkoxDumyM+ihEFzk825ZSrOKlQbGOu1vuhzcHZHJ3QYX83JafUjX2tZJ8GT+VA' +
'TISvA4+beXoSS75ZPh4Qs5HQcRs0DNvHRAz0furjvJlp+puD098c29CkcKAR3bTwqfrZnSP7ZaRyAeQHVwy7uPzcaxpBR941/2oc' +
'8Wo4QWGKMIxsjARPpKPoKRvcCWjtF4OF0nbgKivVheL4JIaS04pBJ2PqVGU7oxan4nFgWH1oXbieQjSs+klAtLOG8qLmTWV1oJrF' +
'I61R8O0jjP5oHwwTqWnvR3v8pTUHfOoPazngZW949hjYgq60u2Dia5552NIpR2xz0veW9o655tId4giXXI2LHr6YKB3jndgVX16+' +
'F7FYJcNQvaNjh/oUjX3ku5HnDId4KGjeAYU12q3Bx6rX2ZvelRt4jbME7WfX4cX20TXlbXyYerfx4cnUp7fxwWoOFx/A7QYyVXAf' +
'go6RvGDU1TBVB3QW0MuuKTfwomfcXvCYPOi8VjN5xxlr94PBCZZZsFAHnWsNm1tR2HUwlIfDY8JcWGAYsRIDvURmgeIPus6u3KeO' +
'OxoJImu4urU6t3WEc1vwGsOvXF3u9FX3jMv8lbKwvQVJdgfuAnlCdmWRgE+09bYoocLYZcO0K48/iZOE5uRTlGh65tRh72Ua51/u' +
'DtNkd5AXirvDVIO7mlprndVLQQJN6wJuTBRELfbR7lhqsvW2dapE26Rb9LfQJt5UjXKSeAf4uO5P2H8jkfxIuz+9lzSGTm5h4CGa' +
'ZjyLIebTvGEohohV5ma1VYziWUDAYA1nGeobNpdd8GYN2UpNigk4us2WG1w0acRnluGeyCivi5q5ZH06CBaLqAlOxmII2AT1+UtB' +
'9LMyg0g4xgCW6SJPd+AdVzqzVoO6apWAwEjTrDMCSJntNTtfYxtWZw8TKIk20p13Ubda2seDDQTA08QgnDSPUyysafhWYzdSREUv' +
'3GSGMULSza5MpY/mfL9riKZhTTRdHKdawR3Xo8ihwaPL4sAdGXALCQ2fvWidmMXBWYBoyv6i8kOiIltHHwVSH0itkegSIXRxUgjF' +
'lphCKNdya0Lo4uD0FyeFUL1Dlwuiwvc24yGxIu2706SNNDPAPzR05KuI/RmyfeTuvEVpI405nujbsUHMd8sTpyLdp2XNvyecbbl/' +
'T7aQdf+eZbpNdylRrtAtDj6/fTmNfHpbO2kzT88nz9nfvnS+ffnIc/Z10PP9k4dt0C1NT3DUsDFykKMxdqxxfLmuAWwdqxU/T8mu' +
'WJPOj/t0VsZrErOBytC/e7e+emnd2SQ7WH770jmKh3LKbx79wNPDu7YbVBzRjuLolNoCT4p8mn0awDW1dnbssFf+UzEoiP2GgRCe' +
'9NgLiU1YL9usMKbTqeK7Xa0OLEFU7XrDiSsB3Xh1HnyM8LZmybB1apn9p/JGeqLcPLt+tzWo7HlGs162mn8cndbTGXqpReIHM3+0' +
'Nq/IFuJBrNPNnLmlZQGJD32YyTfO60NPPDjH/rcv2UPv25eWYMSanb+1adLCv72B73WOtSxh5S6yTVEnPj/ydEcONWHN4wdkAT9o' +
'HI8j24Q07p85FfM/PkcsUpfqz5r5eeN8BxcU8Rw7ITdY4fTVcsY5B94MNB9bxWaecS8ZSbwHn8I1x0D3cjkCrkU+5lPuCygKT9hJ' +
'G7oq6QGwdlxjI3CZzvr+0L/Pb6hzf9LwhaUaOPfH/tBB8Mrp1D2eugepe80KbJdJbU4hNslKDKjQ2PTnRX+t1oRwQUflaCZH8dyq' +
'iIl0HA8IhiOOQJ1ozo0jzxkLYOpJ+8bkQJ2Eqyy4XSPUH+g+H+WBGHCEMaCUY1rz3sSzggp1eMqcSqjoPac/cCCC3OCkT45Wazrb' +
'Fc0pMwRtk9H9Au72C2aKixFJyA2Jl3u8yLG58ID5WSrCX1ZT5Q3QTvkmut8IlSpNECdysJiOa0SfNjwwdicySh+lHg+zamj99ftT' +
'er2sLltD6FkEx72xFJaHfnC9rJzlsT/GvwD8Z7/96HpZPbIwzOezgnq+KGj0+IJ6tVb1RqKw0Czs9EqlVBEBoA/EQl3kQES1G181' +
'/dtjbXVKd5xR125p2DDijiwI3S0srC0srK0NnruNp1t6E5nuXS+wDdhqVn9b8Ernhs5Ws/cT7yAU7gWWAU1EXDqO4qsz1hToXwiX' +
'evsyR8dNJwwoQKHoD1koSTfqXl3AYFi1bNceahYQyNzOcZxHeBkNNG4CQVXY3QkCWupu9QJJRtVRe76nU+4TdzhwEKzN99MwtO0B' +
'UhBsFzvU9Yd+WWrj/tUBHNEFOveXl9EXe8PsVwhFNy29q3uKmIF+taI3pkYcvgT4QWoOTAd4WBx+9hsZKX4xS+zzIlmJH+bMxTg3' +
'WlAplxl517mMRhxlnKzi+V7EClPaIlSQGqRSagJBaREIbMKVNFlgcUp02B+LVqK9EUFKkHaG6Cpcv3FmpBPawUzykuesqXx5oE6p' +
'3XswUSeYwnuSHINpeaR1CaNagqXCEgwVljhwySHoTRlJBrgiIKd4E4EfTcOHbuAkSM3vT24DbUYeKBGwmGS6n7JWMgmbLrybnvTC' +
'GrSy3bNAdv3tyxsDZ/btS/1lu4fQFpCVx0UFf3DC04GmPPNqTUUb5wb9tXeBpQPs0868BJMfevBvID+3X25daOygC9x5/JZpHEDy' +
'LtNdDbeVA+bm07CL4+mQ/DjVrDyyG/7hJMcVBmpNdsvXjDe0ucbMD73AyY+9wIEa+gP+p+YopZ3KohYyayWyVge5rO8Go+bvQIXz' +
'CNzgY4n1/Qnf3Nvi4S9xZajKDVsBmLwflQj24/HEAYkjAqimcYFpSiOwO3PpeejQjwfnx6Mw2gk9Z8ytd06dUiwMubUJ0eV+wswm' +
'8UMzpVKm8dqjhNSHe6RtQxBq8SbJymSf7YqapLtXw7w/XrTtiE0jfHS39gdnf3SEQ8OR4zMf3ONT/TpbnA+eV88MzKVA5ZAaupF9' +
'DlEp/58UY1xgaEtz7Obapj0/as+5UFnqeD19LJunej9wfOohnESc6uH3wHPEW/vJL3yMAmV+oP05KDjmx5OmovMDJun7lKEQPWd+' +
'oD1LzjMnrkGNRzXdfzKkAKXCOc+5OTe1aYx+Iu6gKjgt6T/KYbKuJeNQ9XlBtqB9q20yM40IZhoRzO7DacCoIBpBbIhwyk1hgl8g' +
'5A8uE/JnB+rMTBWPEvKD0LZl9Wf3IQQjmK3gz+weLAXDiyTnUatthGF9da6CM4J1oO376321hPvA7cNfIchDi4tZHMjB0ya8kq8v' +
'UMuAvBRwue5xtBdy3iVo8DLaw+ZX744T5ZqdHQtkH5pHCY3YNhqxbTRi25R0GjDaGHmmAzLajrmjzuYIPqfE06bU3fNR+12cgeWn' +
'OhA1sYDRG1nakKuJDky3Q++wkea9Z0ib4DsK6Dt62r+u1uMLrj4fxdnq5DaIjONQtVMbbrWz7Li2I/vu4FSGy9JTEKYANLbBk9Ft' +
'HDRE+ziexsHNiKmVHFKW0zj4lD6lbjgZuKHFlkq5kIq712XpKJAT/rYcTOwH8BZ9bu36VbliyvK0+qYo9fvRd+mxFjv0Yxn38PW7' +
'9PhGu0V8lx6r6fezt2myc+G5I1NqnqvTo3AI8PmUdsk8zeFKyyizeu29eXPLDZdWKUk3h706ZZjVT3+axcm7iRVL7TCIycRy/fv+' +
'1hwIs1DLpbSI5QzBJXkI6Y6INV2SDCJMr0lPYKKbd9J32XKT7nYiYOT9xHNWE89JMESxHj5SJOzgwGaLjpHTTchnn5mFuRAn+lXz' +
'NYQXft7V4qrVvie3titwJLV1fOhQ51XX0X497565GG+HIgDsgAERWHnZpvPKeY57osO/RVTVxb5dDk6wpAI8tLFd+m0p60CGwWVA' +
'Bmij6Piu2J7GvQP6AlPviu2p3rh0hGCLRrLzwKFdsbW1UVTcoL5Xzmry3EkmyfvbNm7Aw4NjiPF03lFBXpNpBbHHHcYvpjrX4Den' +
'DDkkAG8shlAZ53l8YOEzOYwDz6AYWBVvsBWqZX4/1akBgVcOma+mzyGm30AM/DYup51OEq//AOrK3i5bp78r7q8FErECCexjI4b6' +
'Z5/hSwzwm272V0/Didftfjq/783v4Y8o+fj9YjFN8ni97fSTeP1HwLc7fQBmOl63j9g0DA24O7gywDxyu8oFduT0t3HpQCHO/N6Z' +
'MwcvJxP35vf19Nmis43LJ/P7/qvu2czXtJ4dIMjSsCDeZABzZaFxs3WsAUElQtmMFQ+81IRv6l/EXJvZXqXxbpWWlmz8i0YiW8Ne' +
'y9DOQl+NeKnc28BHdY+8vu4LnV8gdSpAxHTeXvuBO+xtV+BV7fqVuooRROJGvbcQNQOOxL1X3U9faeEnjtPn/Y4saOiOu9fPFXWN' +
'e+JLgNmDbvfTznOA1gtMCHTAADX4PdcfXjfjfYkyAZMArQn1EgwBCl6oSx7fjWQjItDXQoRNKVGJ8VMIsnqD/CY9qm3HUfytxg3Y' +
'FvohDEFAugSUIsY4y7j+YxYuD0kyefiXNZBrR4N3SaZw8HRFIqz6m29fMpHuWP/0R/5Jp5nlcXr0bpfHJ/C991//5utX//y89+3L' +
'2+WxN/32Zdfw+Lw8TA/e7fIAaf/A0r7CtAeV1r6imcjhsFASBmTrDuyravReYbRpA7DaIB5vdNtcEhxDdvWJR73QY44tRCLcAKDh' +
'DvTUYa1nf55LTmQDvMxT8PaFkDFtpubpporJNs0Lso63MRN7YmC+u5TcZdXD3+7SvGtjI4xevkqTwgYER9GjmoIWgiSWyU0qCAdo' +
'mdqk0hFmB19P0NEmrCuKaKQQ099VZYmZT9I8/+M0OXq3+PRkmhx99gheI/RUf5gmB5bqD0+myYGl+kM9YGiazqf44Trw3WEPS7qO' +
'hm7AeBOwKV+742arGnJ1n8B1AujYd9lmn94aGrBph1UGEB+VpecDvnbUvU4qUI2xRH/sQeAgLRGFRCEk0p2/Hp4E3s8/z4/sz+Hz' +
'V6/67MXnr573A8/eENDnUH1wtWrgFgk27WracUeR3oAQPYR1r19oITOrYj0rY7KOkwwAbRwiHxskKdUN5mow1SJKo2DloUKrMD84' +
'82PP967nlRPgv2P4x2vjoqJAcVCEZ3VUxNK6upWBIv0Oh15TZ14ZRVkPu9alySF18ebhr1nFgtJvdiXeabIVuYmrJEM4OAQpAePN' +
'eVbh1Uyl+GdymL4CaZskx+mr5/jwQzyfGiI539OLzQuE22L0zKMD6br6ql2C3YZd1mc5fM9RWTXsdnIeOd+1+kqvJfP0jdIMsmxy' +
'wUNftMBJjtozPEBMc/FQ4wIlnfq3JX0yjW5L2psql09IA1ZfSFoCfQKlHAsSpEtpv6QgPXISMu572whXey3Ilw1uSa9Zj6ivP3No' +
'eS1qgGr55RTHQhpxMoP4Xvl8z4Q2hrtAP3w28a1Vbcl8wde6LmXpxnLFVYQzOXJGzqtXEJ3g1XP4N6A8id6n9tlpbqujqN6OkNkr' +
'YiF2B1nqE3ORRS9oOHhyodB0GkLTaYi+r+xNV0V7lhYH9QZT95IG0KFDh9CACBsQhQ4gzq0NMM2mottTojhKykW1e7FLt9PA8xyy' +
'PQQA3AqE0LU9BDBE20PwZApTh4+9qcjUlZZjkt1ACT54DO92fzolA2OqgRtZubXCHhjlAtlcVDRLeLL096KHR9bDI/TweZ89nuyh' +
'T53tMTjXDJ7qET3E8b2kaJXwbA8tnKF2IPhtutl/Axv/iTMBbDt813kOvuPJD15zz2H3PRg82uQucDSAN3ibSpZZiV5k5+ldvBTo' +
'XuYr5syO1P/BA3MnZ8T3JfgZMd3I9uyeBHYIjWTAZBuA6661RLv6xlxb26XkAlYRA5stlq2hiDfT9ZOD00+O3VbGAESgj4GdBhoC' +
'ik3mAr8uIYSCAf3MVWuN5qYFtQYh/8Oi3LXIXI/h5sOoyRwHj+Tm3q/Ug5Ns3cZpoxZhADOnO9ApfhVDeEo/dHzvjSY7wOvvF4sq' +
'3U37UpkweEQ/woD/Qdf35zqit0U0w3aQZKu1KGfZDtdroVb3SQ0P+yCdPl4xtQ1uZR22gKNu76rpCRKXgMULpHhv9QOJch4gEqZX' +
'f/8P/+ff//3/8Pf/9f/++7//n//+H/7y9//rf7vSNQdNf694qzOVuiTwGHgz0GHDjTkOo54bXjc0P2AmCSFJTWkW3VJi28DhZKLH' +
'FOle82lL9Hgi4q3EebbybzhHzNIStDETsk6rdcyh2LvYIfESXBZoRoaS22dw4PgG0wlenzg7Z84DW3KWLw7/L778+ndfv6irXtlb' +
'6OAuLbXIUN2fuP65klBBbmFw+7772nvTBUxlukmlvt2qZXq03nh3PaxpfpMTylym9NXVuaeVuY30pjr3nDK3kV2akYOaLAdYTBmT' +
'nkC34oFQrC5UYMFNTcuVxHPGs7j9eMv9CrjYBCmLmX8uGyGwaslQsLcWKDY/3xk5EfODy8dPMwWHc5t+eYFNxBkcyMlNVJfs90sQ' +
'CtqRz+BwlGVOWq+QhA8N1x9iN5PWjVuk9CytTyytD1jrh2LumNnLPCY8Vmm6JlWWr/apMK1ObNhSiKXrY9QLPDXZDM9MHhWGDcNO' +
'pnjJUB/evX7lEJDDOq7QYmfXQ1AgyxMwEk817fiuL1MwPTegWF4AjD7miE7kY6i7zqS7/ERHT7qhNJBJmifaRPlGRMHG5oQRCuhB' +
'jc6x7w/AAOUA0RDVS6pZtlxQoMzmYVk9qhUVhI8rKtLbFrHyfL1AGukF1sO6KJv7HinjTAQqbFjaB01Le5i/cIhOaiNmYA/crDPu' +
'ZddRt5ddv7oGLOunnVc4ad0+OO+LDKv75BKr+1caaGnRsoZ8HkYaXLa6vo+rqM32Xk+rACmJxQI/UUKwxQI/UQIwWjYmrRb4SU0E' +
'0izwsXOauKMk36YBfqI5I0ka5qqu54+0jV0s+sQw4UnGi0VK5Yq1O1EAcwTwlBCNcG4DzbvN7toNUFQYATDw/JoC7D86eOgKvsFe' +
'9l4xJzP8m7Zm2XegFR85Vz0nfhmKTzyjATtJ6rdO5kiCljlbg+ssc2z47jBwQueqN8/WvSvG7Jr37cx/nonLwI1vHk/I7uFvu33O' +
'b5tLQGs8/AXWVhKXO4YmhdsKwG2Y4Azuwka7uSiSPehSTfEF8BXiC0Agvmb+N744/mbeudpluzy9MlSkVTWVydla4zk6VxX0W5J/' +
'VaGIipCKzW7KtXVXn8D9NGJbOIglx228vxRr1R9583Tp8I1i4PgD8KrYJd6nxjuvS4Lmqyg0X7mjLvE979Pu+6uebAH26icQx/tV' +
'9qd0wu7DQ297cHzfje7unQHdHrq3Odwblv1qGyfZZjkB+krXt7IgQq7Od4PDLsnoU+eT2XwRLBYkgOdglIwWCzKAZ88bDNIBa6dR' +
'fP8+nb3Ldn1VTT/Js+0ExvXW+jIB5jRBtrGNYUc2ymMS6gSgRH12eOt4JNgeiEe4OBAyq99xF6639VQeoXR7EMnQBhUQe8OokdL3' +
'tgdCByox6kcHUbc5B6TaxpufLhvEWeqRwacOtxkkIcXnWeB5ZBji82AO/vT/cwxis+Funi7Tzby6pPFpvFgsKFLAcL5YJCGJKM56' +
'PBrQ/1Kz7hE/VFMk5cWROUvVfsYWC6vhk/koTRaLW6iUFzXxCNAFTjoAix0sWpt9MC4Xpsq3uObuU/COMRl5nlYV+AJbZHmaxOX8' +
'5KAONO4QOsEAAvmC4zD2agCicsDCUnQ/zsCtF3g/MxdtAX4+J74bwYG7yLM54QB5gI+PZWu17CxLHxqxryb+aHtoLfugBgZHOAjr' +
'K6HrZJsq3cE4qaVn4mBp12ksOTGO/qi1Yxwm2OczPsv3ZSfYHvQpddfF/EMHOWoM8i8b45D+CmMMQxR4tTGOovODbIyjTvRJkW22' +
'WZ5fuklFIyek/Agox8wfOBA3Knz0COlRHoZR95IxGAHDpZYhwLU4Eh/QrcNYmKfqfWc7ttzWV2k8d+PtNt3Mv1xl+byTVBUXfpSL' +
'uIbAkm1AD8a024s4z2H0LHjRRZzl6XyKPgQ1dOhyH5fzzmLjgKM/lDe47kSqU9SlAyuiK1JADmhufuzsVlnlxOUS+yGOKOjLTpS2' +
'aUkpLg2lBzzeTnBMeHtBTexyARRRHE02ZT0ywYbYu6/Yq+7tR+pCXUttgJFkBva2e/sRXI7wd/KWomteWmiF1S8ynGZeWeRvlCqs' +
'q+vFeHFNTZlTz3X70T1An+7df/7n2fwFqLYw5fSnu7SssmIz8R2h3ZqIB0d4dNNBzk3Ys1PDOtexzzD0XZDHP3pyUyVltt19/tET' +
'8XBzTaa/8D+gji+fP/uh//tnv/ndS3Lnk7//d/8L+eHrb77/4bfPyLc/PPz33/zmy2fkq+9fkC++/93XX37/gtCvSOeL75599TX5' +
'6tmL5+S7r7/9+ndfvUCMVf8X/gdl/PbhX+dwLsg2b1OEo3719e+//80LuLNm/Yant8WyIJ2UzNNtgRALyLnONll/VlRVWvWBSNy3' +
'VdclL/azapft9hkDNsZlmRWlgz++3qTr4xfF/EjSjzgO5Hcpe4vIS5hePIqUKXe1OY8rAGyA6A9QuKrKNvEOTdexhKRgzAehHZOP' +
'cEjIt/u0ZKGeftzHVUpW+3W8KSYkrX7cA5i+IHG5y5J9LrC3v/l3cPaZF1nFGGNRVUUFrsLieZnlN2+LNF8VN7ui3BR/SvPiZvvw' +
'V8xXFjmrGSEnMZiyr+KSlRGjvmJeVLcEkDvFTVLsijvMvd+sips1qCqhEEyEPhnjGaBTdmWxSYqPeIjKNUkYCtUh2zTbgXXRrigZ' +
'3GdTkGWRb1P4VCXFw18Kh5RFtcNyWQEAn4s3SZqv4psCOrGJy+xPN7MiieGfVZqsYgdqhoYl8Ta+yeFYWNzEVcwHY5HvEYaYFJtF' +
'Ua4BjLcu7hiYxjFhSdKxJLa72OziXSHbQRLE1z781SW/LyAUbfnwr9syY5DbXbYt0NN3uY5JJy6TAlxYbHYxWFPtDzEfUwi2CTaP' +
'u4e/kpiIDpA1v/VM1yTO1s82y1uyTvMU7K/LXaxGo4xBx3RLWLRNcIVUJPEtWRRZkuLV6S2pih/3qDmu2Cd0o5Hy/Nt0CX0oU6BT' +
'We0taqdIWi732bxwXbfrku8rQn1wBF8Vm3gJBlW7h/8o5oSrNW/iJK2qh38F77R8MIoKRyObk8764c9VEsO8v4tnexjqZJUtyrRy' +
'BGmUBVxIVLBAdmkWO2QZlyX8SlbxFqCUKZnF5QzhKd+T38Y5No0tkd8WGxiKakKKivgDHP+KT1u5Ve2BIRUOgDt3Rb5fp7x+RLWk' +
'DADjKI+EEOxpnW0e/lYhNHILuNUKj/WpQwo0KPtxn/LhzKokXjsEqRE0ErjWU1gtFQdkw4AArvI+zt85gKYADsSJYReD8338HO/e' +
'vey65IuiqsgSFiE4lwbamae7OF+lZP3w50O2huiq8TbmPVjFOYwqjCMbqjLm3gIFlC9egy6K+VmEYYHUa07R6Aq5e0vSPNulotIk' +
'nkmGsC9jdA66efi3JE8LMfDZJiOMZWq1CGYnuos7brbJsEN3IQSFXZNCcKe7tMzjI+prFnlcrW6WaQ6cI1vu4xxixWxB+IBWz/ZZ' +
'Puc1s6SLsvhTutGqxvpS4MDfHDTnyHMOoIvZFRirGQ+GwAQY3vCWDxrTG+FfHI2bWbnfxesCnUWnAqHAioCmgm1DniXY3Q7cq93h' +
'EAjEHqNA0RRBsV+lVbreMgujG/BryyqMvP7IQ8aT5vs8LidEiNapWrdJATLyBqk4LxKA/3357MvnXz+DXRYR/0VJOoXqH4mxgWQT' +
'C0plUXgd8t98/cP3RN1Xw/pYs7UEtLFfq6UgiY8XUZTku++/Umx0cfjHfZxnuyOw9HgdQ8/mMeuZg0YfMbQVR1qwn0qYKCzKeJ26' +
'2k7X8SFa8C7N4y7k3ZYp21K2ZZasBPG9SJf7EnkfOKw+3qCQasrZW5gDbsklpuCWxNuHf+XUF5C0hPVZpcjuKtgOuACBi7PKsyVw' +
'zz9lUAS8uSvyu1RRLys0q1yiyXhfrmImWZIp0YQ84rrue2z8LxW74NQgb1RJh6mouwSOAlf7KiXVrsySHfdUKL7XmvbZZ8T23uXt' +
'FeeI24/4fdzLZ/9EpgTvvP1RFHhDcVEHY8DlIjIlXKvKi9ZkJug0Uahw8tSWBix281wvGeUrW7FK+jpVsErVLPp36b21ZCnEnSpY' +
'JhLlsjueukhK9rssz+YxOG1tfGNXP2Iamb71ziGxQ2ZdIg9nd+QJiclTEpMJ6dyRz8mMPCUzMiF3/HwlS8jTctuB3A5ZaAWAWrwz' +
'I30C0VvIopapWhfFbtXZQ4Y9mfJm7B3iOQTcRPFC9uQa/9cJSJ9Q+FGvnV0fbqAcvIokUyLvMzbkmvh06PqkRwIfEBDkmoTBMBq5' +
'URgFspYDbCoKX36o17Ep7jtaz8y54yALNm2b/XqWltqkia8T4tUKXb5oL/OFWZpaNC/I58RTpb8gE+JDuQIdsYrnzPwOeMB7h78o' +
'9sgU8EZHDRx86qzSA5s2fp4nnY9X6YH8/DNZpYfX3hvyMTTkkyt5wOdfrz4Z4X9X6sbvHZni1x65+vmK9MjCIasM6lWtev3uza2s' +
'aJXtVKnZToslQ6aAnqjS32x20EC3yrMk7YD/Y1937A0Lv7Mhn38Or8lnBHQqZClfjuS7GZmSDfuhql+Qz6fEwykgvSkBjQzpk5IT' +
'61J7t+TvZtq7mUbUhKDrCSjoekqA2LAA9TzTnt/L5hd7GBy4merAcHVK8jO0p0euHPy9rP2eyd/C/AC60etpc/w5GXvYpRoh3NYJ' +
'gTfDmBkyhSbd6ra8/LdBt6i+QrKJP4BsGqo/6Fqsd+pSCuAFsxJxgGq0oA2dSRDah039jdaU95y5fquEIbQUB5lrQvDKDjdvEO81' +
'4ei77798xk7+s2KTilNoZ/vwV0x6nAYhOy3i8WlNjn//n/7HfujBgYckaB4tJCdNmGKF3GVLxHVAoI2Cy8jSxBKCcezg4FiguFmQ' +
'YvYWzulVWt7BSZGLYT/u4/zHfYqwaua4+yaFm+74Jq22cEZHXcqfUhDGyowbxWjikhZEIp4LCtuk9+S38ZZdwSoOV8YA4AKLfdA/' +
'vEsFvWB2MlVFwF0nGO13FV1/vBSpuTQh08I1Ifmc+BRIXb1O8jQuNcc4ZIp1am9UCaw2hywNIwVOUUvdJT4e10CnAkexfIJHNpjw' +
'bB3Lg7uwJDI31rtvefchwhiBeC0EPLGTo+eQoy86d/TEhsUAiEeA7R/92kvYERGbFd+h9+GHP9+l+YTMitnNDK59V2SDjrD34JW9' +
'4A4NuCWT6BVvzdUdkPmu2JIeNArQXcWO9KAhYg0cfUd1o6OmQUxbK+YL+8a6p/xZ1BAdUDXz1VGPkQnNaX7xcdhUkD9tjmrOwPlc' +
'pdXi4a8swhw/X8Nk9VFxVQr7b8XNxCyhl3g+T+Af3iEHhxwd2BBY/w/mnBzIDQlRnrglx9p0aZ9K81NpMi85KSWMOzZBTgs0gvTI' +
'QU2LfCovm5+683zY3sg1AQwuOYofMPD44Mseg9QEwVTa5xBbapvFqH0WoT9np1F2a1bMj2Jq0HVSbd0IKVWkYdIMSwmAIpFLf9/H' +
'exhcclMUn8lT0g9CMuFla6/ZW9/SrjjPzXbVyIQ3rLQ2LKRtDYMPoiR982lI73D+vUEujvI9sWmjwX1JWhIKtMBPr6SzFOdcB3Un' +
'DtMzOKiAdrgyYJv+uE83cVcrBFgRrCayhngAcRnvCtJhqdcPf51nRmJgZtyPCk8z8Hqk2GsHdWSV3Qkezvkxn+tIsw0/s3OvSQ4B' +
'G2AJYOyJBd5jOjC3tpIXh39sF6hV/XYxXX3nArVWMHQk7eh7VwryCc8Jap8srYxlnW5AZOctSDfcE029avVhwkRzo1bUiKTlyywt' +
'O6kuaKVuVqFO6+efSQr2LajhkoIWVVLUj2TKRsUhK5DNWT/UFvsjeULcKEKpjXxOBqEsJHWZSu4p8UXjtCwjmSUYWbJQHEN9POhJ' +
'it6W2TrbZXfM17JQnJw5tqZ5DquLL5kDeNYFxf1OjFQDlKeiydZyQF/YtvXy2T81Fzz4VtRqAgqzAv74d1WQWcy2yI9QzHZXtTaR' +
'o+q2O3BNBJEwCH/03yjLUcKAuGQKdJqRJ5CG09EtAaSfwtNB7kwVlGkFmaA6tYeiYpK5T0Ghb1tg9KdOsi9hfvA2h1nsMy1rhRHf' +
'qm5tdtjpHks3+yyFe9XosyhDNSCkhx3ZkD7x4XeX3BDqkI4cJjOBzxLYxs5jY7fhQ6bvoFvWPLCJwBUEz52M9IjfJZ+SzRtp6tqE' +
'627ZWEP8EoI/SI/8qLeTNfHHWsvet0+J4m5Znn89X6YwnvDskHS+TB1yr6hJoh1h2Wd5bmIlOfOYL1NGwhoQHJj2fJne6rhqMiX3' +
'sDIgvCZ//18V2QYPrAwWrqONlb2ipAD8JCggKXKjqWblSZE36taA6GadZ1qiSLlKl+yIBLpZtnVMSLzYb7I8dsjb/WaHbmrnxQbv' +
'RxdZIfxmpOK+DaX7eUHwkhMualDMh/PRw19JgXGL5w9/Jv+wfvi3KtnnxT/AxQG7fKkviHSJTMR3ULoGn9lH6pB73yH3lI8P7KD6' +
'OpmDxHmgpI/ZUB95hF9QwFyquX4sd535gVxD8h6kuibzYxenTnM2A0X15yCYzsF6lkwh+Q2ZK8rYHkG1BLTBEm8Ptyxhf3u8Je/R' +
'eBLcwpAYeAJeFUJYIPTzw08aJgnCrJ5H5YNWZAvNv8ehgV9H/KUDgw9UpsKBk6loHVyMw6Wn7KuUWipfpmK19lWt5zDHRO0IfDJ5' +
'W61JxDzTrm01oszERl0yFXNptPhlrC8XZf8/gspAnA8UtNpcQ7Imm/W/bV7EKUGfHfZOy2eZKZlPmy+Rr7Zk27sufJYNLup02L24' +
'e32jeyOTDNg7a/f6RvdGJpGJfI3uabFgOX/Q4BNVtt7maUU6/Bas6k4QSCFZWFXjJnm2nlEbPwHb+GPgkHsLS2ljQQ65h2YPR3qe' +
'WyNLvXSR/l5MsZmRd1QhQhgYZCLvsWLGfkmHo0IErKNLABkR53cCugGXAhjNFN4mAMJwyTZL3hHAasCdtODNwKZnZVw/E2TvOtUB' +
'AnQ4ZHVwyOrokNx3SE4dLKbBbVdwRoYcyG1XcEiGvJdwW9fzNIa7jg+QKYclkwOBuOIrrPs5+RxTALddQb0VloYcmVzjp1uofUqq' +
'I6tG/zBHzRY8KV1yDFrvHOg2BzLOgRJzWHeQbQ7CRofik2riyuiUXExwupflxOSaxF0t07rZ2tgh62ZTAWtzetPBg5QPadYHwTRW' +
'Dkl9SLg+Cp4BryhP1VepKE/Fl95KMzwqC1RywwR3Uv+ARXbJ5/wFPWBuUw/zE0kPE57zKbZqQljKo/76iK+RmCacoCYwT+91scMK' +
'5ulQAQFxZFRJ1Ckr1SqPHFWQEtU2IGIIdXNdxczu3+tCN0PHvmCg8gRX9tEhMZgQ2RSvqHdit/CgU7o/oVM6oVRiJyff4Ueoe6U0' +
'amqNDI4+oLq34LoiaUBrycFLemty30ys+yEWiiZD02QaW9XMreCuBgdNUwfBKRjfifR6nGhimosREWuzLhAtT5iL8dHTTo81gaJp' +
'L6ZOqCCPJTs18ewoeq9d0JgN0ccKb0H0rrohnN9j457JOGyLDYMOLNZY4Fwf7hDusrtiQhA3Vzjk4W9lVjlku9+i7M30Ow64XM+3' +
'EEmUdGZ5tnlHPNf161SdHlPt+O2QDIvC9A6JN8vyqBN3sUXdjOYPacQTW6dEOmK39LMUmlAfOCcUbJXhsMbPiUsjXYrTK4EW3yqR' +
'EPS3OH5UalvdaMSrEB/9psDYbLsXe7EfXtnKHqiyg/MlNYVMbgtcL9eLNM0x3GOx2ho1vP/ohDDrgSm376ENw2mhrjwvyJ48XPCW' +
'+ka7O0g0QOlRRCYEuirn96OWg/1BZffdIOLp1cC01ACvsYpGDZbzKq6beSqgUBO2TBD5p4OlOgC5A3788LcSzpzsjjB/+LckmxeN' +
'LSEv7r+uLSCU1fj6qR85G8vHN1dP7dBSoyMRLhdYINKEqToj14S6xllJ0on13GiuRiCFEZVrctS2Js+TNhVsTZE3p2j9XiSkcpbL' +
'VnanrgVgkCAmc5rOHbJzSBnvjOvOLRB3ZwfUAZ9QYmT3zpCFXJOhG6CCydScbkHL6o4HEdCrLzWrQpf6awDpCfn2n77+4Yevf/PD' +
'9+wnRHNHeDSAyDv7DccRMaEDuLa6yFZwSQk15GKMBHqTwCP/3/9LmKRP/lt/CL84KpyE8IODs0kffzGEdt8fcHEID0t9f8y+MYg2' +
'6VOWUwIsxX16P6DwYVdsC9IPqcsK+ZJ/XaebogSoIMLDdWQ4yOpphk//oAPe/4HjXGERrvdzlLQ5glnJdkzkuwFb2pu8eBtryNAk' +
'LXdF1eXt+DUAeDjvGSA92f3PXVbBFKCyVkCl1xO4raliBgMtAYvK4Om8NxpoGq5H2eg4EuiLvrGyHZzLql1cueQf9+ma3TDj3bOE' +
'dO6g0Jjsqxgg0Is8XqLjSDDNeEE667h6d7NK83W6u7nLqqK8WRXlprph6G6JI4DU//zd99//O0CqYLlXm2zzNr6acPuqn8hsn78D' +
'NkodsoqzcgLWdZv5lcMQyFn5ZZFPyNUnfugnAbxOVmm1m5CralfGW0gGKPDFyzjLqwmh5D0bhqsqXu/LOOMViWp811P1MNz4laNX' +
'Q2Nv7lOtmi0IgtWVQ6p3WQkvwKIhz+PySlaVHGdFuRRd0qqSNeEINbs09Od0oNWVFGWKqao0XlcAQd2nspay2GQby7iFspZtsTnu' +
'4iw3exTMfS/wbAO3zTYTlJLGaTJT3alWxXK/aXbHt4ycXlGUhoEXXDR0DklK3pj9RtU8T9fFJiuaczaQNSOV4RjpA5l4oTFpciBh' +
'OGrjmK23KSDPS6zGOltFNk/K4n5jDqQ39yIaWmqBTfsHsFs3K1qkm+xgmTDVGRyEBlksFiOI86jqWTDX52qcdtlOrSCtC4Esudpm' +
'79KqUbQ382JjoMoieaeVCwDyahfPUyjdumbEuBjFDueLMYRMk8XOinynrY+iWmeJZVotpZoDgUFrdcqN2SqChy/jbVob8W2ZVeu4' +
'TrnueHhmIXqhHxszu0zXLFG1ist5fSWmCd421vrjjiMLlRpk6nmhn2jVrIuC9TovNsvnLCtwoDiYX+mdWhclnMtrkzJSs73fWOh1' +
'sZhHoTF8+lpbFet03Y9LsMu4mqhO6CQ0T4+NTiQj36OpXiqk04lzxZdWnX2o9mISh9RKTkfJeKC3FzwQ4yjO0ricQ5L5eBZGcb0T' +
'87S/AMz91UQfHjUbWcmGWasLvBn4M62uuEz4jFtY7z0oNstsk9ZYhq94LyRpdslP6DAITN6bbXFhyj7R2E98XO55fF+veRbv1rGN' +
'F2ubJecgje1yYNCaTAeqjLzYWpZPtd+mpaxOq2ygUdo2LS/Ym1dZmms0XPTXjHxrK0aRxH32p7i07PozGg9SGwuQ45eMk3Q+voLr' +
'/hnvkdNgEMxkWNeyFwWI9MlKl+O/I1MlsbxOVm421yDN30k4xHfsJbocFVIZN4SKudwEro5BC87u0WvSkwneE4oFPtxcjOMDk6zc' +
'FcA1EV5SwCiSp3K0CPsOzAbeMq7DXiI/gJeMMUh7dv4xrXbsI2xAvBgU5uAt393Za+SY8JaxTrMgkALhG0psxBBBPqqRJINEJSsX' +
'xTWGMg/wvyvASAGoy9hXmapBPw+hUSTYs+aAGAKZeF3MixuwiHTJV/z2gV/9puThXzZLOEFjBMh1zIX06h73acA9gQ1ekqFBFTcS' +
'9fBufU06zYNP/e7hnhmXQJM6yQpcmjlgCgl39miIh/U40MDU4SaXDtnptAYAIlCs36PHQhyP6r7AJTDL2Yc83cD70FP6byw32ywx' +
'Afz9nGhft2Uhv8DHp9zyogPqfnwLlwUQ2YhZYpjwn4+htV1sMx6u9xsNtI0UM+UfgRYZ5Xz2GflYVKcSx1lppI2zUiuKg1o1U44d' +
'1x6gGkCrc7/5PeIF4vydlr0AxD+nYF4WaNlAsZkBpXpkQpqBUrCwLlTRp2gzYn6BFmD9mpez/faPZAr1yeWebZI823DcNLgsx7Pm' +
'BI5iJRj4waU5c8/nMKJCo1kiEoqFjzGO03jzUnXE9QLZAdcfkIk+i33QDvTY9F5zJa6rYcF29xnOjpal03cjngWmWdYyEIOjxgRV' +
'kgPt7ijb/kE1zJPN8muN8lWTAhcglTJSNS8FRi8gPRhHjYJX8Lrvj9gHwEpCbVipNik4PNA0X5uQb17AMZIcJpipR8D/NDlOsMwe' +
'HwWgJEre37IJYxoG5TRRm4AvjML6JDIKgxVTK1AVB0qGhz9XemlwlWM2DsakRzraiPHBgtnzulhXP/DZMKCJSJ2kgwhTMi4o1n98' +
'bFs5XqDS/R7bEgOv6yNwd7GasMaBzAI1j8h7CG7KTM3g6RkkZj+WZbal/Idk+Oy/7T7PJ8A94rIs7sV2i6bo6XxC0NkIqB63fxCF' +
'7Uo8g3miG5KHxmXyHMy7YuCNpYbuxHZ+88I9CIJAt7UbtNQpsfXfvHCPOrWIjzBNuF0wjibG3oIBK4ulQ5ABM1u1bfdWs0dgzBlY' +
'16y4v1LZCfm9GyP37bteeEt+7y5WYtZpwAbWH/MpRab0HhLNZCKYbiB1lpSKpO9vtQpgiKGJHMD5VDYReDeoFSdEv9AFSu1s4RYa' +
'vt0Q8PqnF4cTJcuTISLeEx5SV+9ttU1BsfHzz0S925WokLKOguvRWyNOZXrYiaroCJgEqHL19tMRtF/1rQ98gEYqFesKJIPUw65G' +
'fxPiDwH8R+upecfDyOi4mhofuFB62AnKr88P0jtypQh+IsViNz4nbgB7HLZ3iNcKas9sG8PkuFuldqKh7hC4cgrmAy6rDFsplgIm' +
'dIgPkcdbm+WOT9YfH9LaDK7i9Tot21oU8gYFbnRxg8ZGe87Q1C5eLFrW0BC2EHINt6LmYoIjBy6moDFZstrhyWrfbbI7CBVuq9d3' +
'x5HsNW3t9MAgJ+SQOPxgIpgi4x2YCUTrv6jxLp6ZbWfYsS9qDMxIYbKDC4f53WafvMtrPUZ2t98khrQFA44/fv8bk1EIxjaozwXM' +
'EpZyTfyhxuXEy9okWccEbHxFel4GjST708ZXNECuQp5JDba1/6hyaiHxQE52eGqyT60xjP+cVlt0FIruV+L1Ni+EBRJKfoggdch8' +
'H1cEvNdo4a2N5lBFe9GZ9sgVN3ANHuCb8Xu1EWFOpX567GYGKxGEixN7mhJMwrZJ9rV9jSfHueVbmv+rbj593w2HWDqTPsDwHn2I' +
'GcTLaC0Iwaw3RwoNa1zfx0J2TOrFHYYl9IRB8eMZve96IR9QHK9zrWRMod/YjgZay8Lw12P7Pl9jp9o05lMv2C5rReB9KLP3XTDK' +
'f+xsDWpzFRlz9aE7ANVXnl5zf2gQeis36/uBmLJ6eo2VUfcMCbUy7Vmx3ySp4NpmxE9yTSKI88lOJjYO7tNa5/hcUpAVedE1wZRT' +
'IA0bKZ6pQmVVwLT7U57wlonj2u8var/RzaH2RjvnP5qbg/GilVfxnbUfBG28SrBymyASnixzbJtluUyHrcw4zsozvFiJ0uGoxnsp' +
'X4Bhfa6oeYgY1HisjOn+eB6rWjOok1AoRqLGosLT9Ukeqc+gH9kL9wOLPH6i9FM8zxBx6/WJfcqr1Tc+3RnB3DTCGUV2imFdOVGY' +
'4k5q0If1wkassEGdAiAAF6vGM5cphlw7WatiOFq9dnYxqlcbSiZR5w0nKxWL2dgL7BQQ0MawGdkaw03NXcqUl4z1iBIcKOrAUSLC' +
'FwFskmd3Jdj+cI93AO6AYNeg2N/ESn5jgvR6q8vRTHt2e9nqpiP71DIxer1FvVAPlZuKw/Al7f06S9qvtSDQdjyj2kuXn31xjyN7' +
'PT49UVH4q6xzr61qv73qxy55d0jtlQxqdVy09i2SSZ1QQkUh/FAcmjW1CChouXIqnyGojB8vp2inh4YwpdoszovDCxo9Uk0WR8Sg' +
'tc1Y7SUyhNbQsEXqaxBICweizdmnmhyoFwDcJn/4l3W2YYdD1Bg78qYAUVCCv7wX9ws7YE+oX84AJMrOmWiShz4EwcUF4LdKZkcD' +
'8sWaaQ1utLuX9XdFEgPfEM7JCJdFIC35mIPBP/uMXdCgLx+461FTqxUBd1roSgmchbECJkJ5ACYkzJloMx+7d2LC6y7eUCW+ikRd' +
'R9PtinddBzgIwE3gXwNv3OSv0AVZJe+W6oSYMpFCDzqdxIKPG7U7pIp1Bi8/3H7U1Cly/XQCVjS+uIjgeulKvFSErpM5isOASwWd' +
'CBbAcnMxuQfnBriwwy/85oH5dd1oPl3l3oR3d0rV3Txt8/p6U95adyBF8t6UN1YcJGyDzdmVbbwlGak7QVPZvluVxf2zTe1aUhbT' +
'J3g3ya6p8CoDr5vkV66pMw4/gbjvGN/W5lpUdmK+5KyLtEzlZs6fqq6WyJzPZwaBkR7RjnuXqgODs+rAQFSqDMLmeL+KZWuFwiUI' +
'lqYVgxcj7xUTEBufNn0fQ2Vdo8EwbtjkeVa6YJTFs2Hp+PHIPx7VR/2aarb6pkzRVJ05n5dkyuqSiAeRDDUBGjkzJZa5nzEJsSMA' +
'EU9hx52QoGsczQZqhsxDmFnWWBPS68n1laTnETuSdhPr16trzHrfctkqTh+hThPya2DZJ99r88fJTrA7RYc42bcfaciUTVypq2mG' +
'h05YeKMtOvnucA/UDuwxWeGQbL3d51Uh7/y4WMzA1BzkjaaYc/CmC06+wcE3htPV3HuTh/+dsD2Lsyjlj2m/+aYodp3tymQSleHY' +
'cbvqghOixU43VvC07WK76tZNwJRUAvyV3SVXB8Ga5UfQLQXIXLH8a/HH91WaXZFO+P7FSnBD2JUAL+GgixNfddUhPd/sK9sHywmW' +
'LKST+vpdpOlO35jLLr5CyllMjIMkaAGwRWAygwX7eHE7MUmZjkSyUCUTFVtI21KdImuuhAuAKbJCKS/UE4iuk/+pxjVK6sOTKKrR' +
'PlN3jZSxLdnFem3rfwoy5oRYJFT4BFAKX7LiRl9ZoY1O+lonVR94C3pct230hTb7wiVRvU5B9WyJY9HGK8EGfv8bZNU2aBj0k/UW' +
'0EETMssduZ0qUIaDEzjhl9sMYA3/8lbGWSkmb7/944ShLxjrnPC/DoOlTNgfhyEgJuyPRHRlWz42UgeFWI/3DvnmBWyhDvniBbA/' +
'B4UMJtaIzL+fkN87sHNM4B+H7wAT/tfBcZvgv47cWJVAUMOENdBYMcYRq4H6GHxOAOlubcMbl+uCYe3wSYDTABGML6j6RtlHShHV' +
'mRcwdoCogyftEy+4egcQewC9vcs27HM6moUjAGaygMWsZHxk3z0vjRBLjTg5llkg5hpJZwEk5ZXl6XJCFFiQ43eZ2075UkA8zdcK' +
'4Apovk98GsSjhY71U0kRTIupRgt/QAdXxleOV2WlMAgqYZt2bYS6otWzotg9otlPFQT5TPM4xNf4isBj/BrENPQ9exn20TCSSCTm' +
'J8M4op6H4Eew2Zz7Izkhcbm29UzrwummWxvHutA+ex2D2hZe4o3jq661KHNUbd3Up5MGdEgXYjprC0VOJ4Rdvry5rZP8iF6oYeOA' +
'd72F1EJxy7y4Sz9sYngN1nboY+XN0IpIfK/3h/MAvT8dHWr7STAOaYhjLWGzTe4DVsndJkx2l4KxKIkZRE2EC5iAs8DYcFXAYhMU' +
'm/keZTgxPhAwg1mJbTBWBtqWodBYZvMCdggpEqLkg2n2Dd+bnCdDZCF0ErVyyHcO2YK5GkSpQDvKZ00j1UXOwEpFlboCtEgBMYdv' +
'FBARf2onSneEtrjqCHIPXs5qSLmOXixFzOLQpXiTZnzyXTxauLo/agYGxVS4ce4O4ucq27oHJc4Br4u3qSnHwJsvC4QzxDlj6Ldq' +
'xTDXZXl8TEum7mWPTwjlj7obMw4fXcDpCgbrmnRYcjYw7gik53uEzd6lja86psW0ppXeNkV60WZJhOw3orXBo2XjLTjg1KTDxvch' +
'NK0PomoQGs3QHTRMyTO90e54yIys9fQW7z+aZXgfjlC7Ax4HHYUyMZI2jMABkNqHA901yRcO3roJYGaOHhHgEID3p5TyNJghwB+Y' +
'SqsAzQVczdKiy64f2JIrUwy7g35tWDi2jEUrAqGk0E8SGnVUCSONKiFPwPdslZhEoc5SHirDtabCWSiBQUU0le/hS0DMhbdGdsuw' +
'QGk9Ejhg6NsnaJjNe8us5R3CUjSLdqD2PpwrbANEpIbVci1rnyCKUQJCPvgUDnH+UBXu4CVQn/hjniKg1hYbjbASAoycKATvw8dG' +
'Ge7QIf0hHxFGL1qZ708TmeeAr8A+0KVAQBt0ecIzmaArtjLABWnDwdgvcDLmA0jlhEexEwtPX3oDc+nRRhdbxmWoSMXhV0X1xeeP' +
'Yf59nsb32lcfsTggO+uELPC6j+3s2OisZT5bOgs0xZcKDJLsZeSgSqoPdz6c/KjAu17ay/cfmX85J+LmUDWyYZi2XZnm2WYVY4w1' +
'iCRnsKBWlwshC07sjvVxU+yKO+KswBPnEP7W2ZVyXQiMlEX6qDLU7w6ZQ07gWMBckCvDXmf0HvMfGUwKOJwqIEL7DjTnCEYY2Am3' +
'SZgfvie6kTGO3FXE9gCerBzijhG4n5FPQb2IQHzraqyPdWMjq2vvkpULEktlygaLPN6elFQCl6KkMmhKKgF+ULhnbfzRigdnYJ4y' +
'UQKempJEtQSvIJiKyQig6yrTGEGj/LU7VG5/jWruYZrpLfz9HGu7z/r9OkOyShlMOgBpiB1pHbzQI30oCg1SuvY0iA3jaWjX1EbZ' +
'0g+oTO+h/BEOHBLW1pFFAOlYLe/cIZMzaVe1or6lnOMbMODXsKcyWCWWEl7GO1jWDoo0LB+aPcBkQc9kV2EzRrK6BjrGKeyzOayP' +
'GCswDEWBgV4gChH4emQrcIw2P3AK0ZuNuucNul/lYk7F7q3gAivbLFKMymQIOe09DQbWhiGXxNeRrWEDJjJau0rH9hKHosTQViLz' +
'JjTqXjpBnqiEGpV4JycoZAK6tdl+aC9RDgS1lYgWRG50YbNHWsEjOUrSTgvTwE58hmrPyDBt3lEvFl8Cq/jinxVfTqzNxuqMHA5Z' +
'aO3nB6xP3Iwetz7VCqW/3gptk4/ef/jO9p0LVr9cpGDqAPSqvH74T5tMUxagF2YGtTKwVbt7Wt8CIxcpPWpzIasxe1SNALNXjoAF' +
'YYRn5NrTrmRBUK+LddazCWxKIy6lOMxiYse91sLEe0KMY9+plpqlbDjKbXPnpjY38V04n3/9ulEPSlZmRW8c8rrPDk8qXWhJVr/m' +
'ed0PBmdzvam12nQZh6RhaJOElqrzIzgh2lexAWURXjHIlHznyh8//wzktsL3sDVLk3P4on/gxu1P+UumysBbU6WskaXCRXhDc3NS' +
'dBFZISQJqFzkz/pnri7ph6FDRhf6MB7i0QIy+ReQ30imHghuzSBN7HQCB9aAXlAOO0D7in7YrsNl5gF70VfyuIMIlrGiAUh6pqV9' +
'MlTlB+IsPLigdQFbSbyDgehzEDbyntyB2nafSw7O1Lbz0DM7jxSWV/xMtIIzUQB/62eiCw6dIZvWPpTCpMjQk6flFRMQzp5ADQbE' +
'iwIGyuQWcUZiVMSPozIpvDVXvjHrlx1MJUPQtMloN8VUyjKmdqfC+MpbiBYLj6u0fPjXTHIJfqhqqPIf5XN93JxU+og9ozE3DiKk' +
'L9g0/Npqo+KEClQt9VtiKY6aS42BuU7uHWd7H0U2mg4e0deLOIve+jqhjRw0GdMITcjKQ0t/g9b+aijQjwVVWPk6ShzgMA53FuU/' +
'DnYQ2jhK75jJnXfLnp6wrOxX8zi9u7/TdO+YAy4UIibckR0UJd7CS+qfVcjz5ErgwRbDxuKjNXXjAzAqfQNvLyAI0RxbvbKkGQit' +
'ffgYJbyij4FkT9gOtJs9p4wf1MgFuf39nWBLsAvt8hrFBLp4wtIb1XA3/30qM2uSEoKCUCmncjNnpNG5tpqyHzuSDeoF4e4p9yzq' +
'nxuTk1vYey3swEcK7aXCDsSA+zow0JeIX+IwBFeaQTTJBGKOxxh9LxYhwNekKnKM9J79uIdkt6SQIC8VlrvgMDLrdd93LKiAftu3' +
'yrYOWRQQHZGF3qtf+cWbd0jviCmBhO4BUSX4CC5bA2XEBenfgvOedx28dsPiXfCEDoXAb/ZwdDiok/2rnJ+nB83RRHq4lU7D8ZYO' +
'b+gwNp++WvJ0aa6VPNWc3YDbJuQj+KBCs/D4CmYz37oQW/WtC/EpIxeoBHI5JHDH8lmLt6BUKjidfNfjJetlvXVX+AxBEAJ3JMui' +
'QHfNAnVlDSMFfUetaYgXcXaIhR+lOXhR3cS1XM2dpjGI+iGNDyN7ZcbhkDswgJQ/+NyGUavF+MDIuIgT9WE0xLejGC836DaDgTRL' +
'GEWsCGorYhR127clIevI9YeLrUxnEFKNhyWyRtk5NYiRbRSFJhsajo2NBIEA6pERxcXBalqOnU2H+sp4pFY/ha0d6gcnHUOHqSJs' +
'Dsv1Am9UgXLkgE0BgmEDjuXRh/AcWZMjeRXIh4UiSNyJC0QgAxeBRxYJjuNK8S0/TWoOtBZwH8Hme3EUyY6676li96WdScyQw/WB' +
'0Ni8wAub12pexnkP5ws0EQCSXcAAKjW/ZRfCtCHQJqZlBgTQ62tGsbyskH+Xm42k9wXM11BW5g4EdJmDb3dF2mXipgLP+i492aIe' +
'GcsCfTe0l8ga1yMj2fhAr+NcDSGy9yP6bxrwoqh1zE7sqJesAOOyEIXmizgRH/iRGNeRHqqKd1zOyuhRg04aBbFu9+ACq6WgsFaQ' +
'UYSitp6OuDgjjNQ5/2lWASauzcPGh5y2aiQ9sAwtbXxtHpDqrGcY3TakK+HmjbGePC6XhSOdi7PQpts8ThAKlW0AUF/FWSHcjdVl' +
'pJdFWRWtmKi6dNQmXnAfaxoIyTF8qymkEnOwhr+/YTYJA93LHXpdfAUT4cs9AtwYZuztUJNSVtkWXo3dkL9quqDDavCHdJrHxwIg' +
'ZThI5AZddeoSx3cuvLlQ8QYEhmhSBoHDARQvGil4WGDQMgWXBhBDkQ11HdtXwLq49AYc9tQht5YNgeLo9NZ8Tx0S+GfLcQgdQgEs' +
'c49lRsuwi7KrHIGDzpRqb1v69AsWurmkI9vaH33Q8MN4eW54yYgN3FHLiGEBF63/UUOX8J2L/suZgkl5f//5ZyK0DIpwpdJgy1UG' +
'25zp+rYWVQGiF9g09NAz3DZHx2ADh2zv2adXTGoV3+Caq0VbsM3Jp4S2SIt+i8x9/hwvJmN7D9iI00dhPg3bI/N+qKbCkpmzaZWC' +
'yQg8d+iOLq8KpRbVThyxtoIuwFddBqtCaUBHGrhR4+7JfxwuwOyC7EB4Tp1rjgXVh51xL1XQYzSzCBuG+M2bJNvGuRZp1X5Y0YO6' +
'S0pD/Y9DfBU0q13eZW44+XbEA8LAjobibLsYqGdzuPdOjSDYRsaVL2JTbC9NZz6OWpw1Ls4uVcTX6ExxKuWwxp54qEXxOdTk8la+' +
'zndmbJTRKYc7HlUjOKZiQMLT46dnGopRxyXMvsqZONnC+gSGIlfkUodcNr2nQrOegu+FrTczJsGrIH5a6F92CdnDgzhEAha21qbT' +
'2EefEujo0lPCibE5te/Vs0FoCTbfQ8sCoM0FcF6OYep5QaBBcx0EkbYQ3IsEJE7BQCFMmVunYb1PgSTHD5VTLKzawqvBCc4H65vq' +
'a2gkJ8I/N3/Geo1ENk2OkeudQWrtk1jn6qgSznZFGWdgzLHINtlc90d4GgprXUyDDyPlgeJBxlWVbTBk792B7s+5ydiGWqGnsRPn' +
'Z82Xa8Yd6CdIMf5unUat2+jNNYln84f/tE43F46yLeqxdvEmJcl4xiTJeMZQnPGsKUmiU2jweaQ1k/QgyzUiYB4t7qklCs6j48sE' +
'v/jItooa5bLLj1oZ9fFrCB8VHK4roR7tJBnEWNqn5IZg0A/4gEE/uuY5EsN32NHx5/nCqPvLlBPn1sJQkBptEpox5g2KO8dwhtGJ' +
'onu16Wwru0VtzfX/WbwsNnFuDje2QLhKgrBSpxTIhtnTI0duJLYBv6n9qg8G9rGFUbZkCRzUmZ7LYmy2igVFl29NZ+IX0uhDRYb/' +
'3CMUjvAu+FFDNJJs2mD9J4ZIMQDQo+GZY5HdaTdN9TCp/tD3vfiCeKE1rYI4nvL7xQsl+D6xaBjaiqqtQZGaaseKs/K+djZoKJLa' +
'SjopQp/CEvKYnKLBvhtp/QYFGrhIoG70+LCcw6gellPurgNVB1YIiuda8Wg4BxYqePHI1a4d5oy5Mvg/s43Q3LdhRBVQ1dQ+cN9g' +
'bfuEFj7aDAhdl34jTfpl0U/LYgcJIQS2fdW33OaZiX9Ik10HXEVjpJYQSMwfnoeENnP7EeTFAvQGGQGntWVXjxJZCz2pX68lGC2e' +
'iVAwcQnGiWfHb12/DC5loJl+3Y8TyINoQBHe2ncUjAPEUJ3aW4jU1XgJAdtqnlZPR7I19n09nm1ygK44XO+NjbdEtW2PNd0oqNNs' +
'/VO845oIT1aNSs5Pc60OeqKUxrBiE1rsB1sAY0F4Ei7n647w622LWhRP79vaZ87leQC0DoFmlaLKIQSoc3JAXSSAII7sN37vad/7' +
'8vsbq07wLHMbRboF3Jm2+LCB4Ftf1q+/e9MO99E10tpw8Sibj5Fzh7bz72m8hVJscxDrloNYtzUQ67kTRuN8KI/KLBTFNuOs4eSJ' +
'QzssDoxslrNiKCtoK76NNC9dgOyWgtpipbdMGgttqMbt9es+ApU8IAr11A8dMoQHdDA4fPPGXRTl13Gy6ihE07x9rcziPBcqWQiU' +
'Nx+kGPwTXbu9hhpwLcxf+2/4RYuhbVadbE8ffOCa6RqckpfP1NV6HQHsYRaRgEjcVtsI87CU55DAvgfR6qnXAoRtkP99hl5j0eSR' +
'kifc+JGeWgOK9iW1BKepGwcEyr9mO3fCdW/a+4jxLMBYnOSuDXmZOeVRXutyYx9hYt7AthnVKR5EEnd4gf5NVWq/JjzPc/Ild4ux' +
'ZL4P8qXFjBW8hOVLfgkm7FhzEErYkAvxY5EXRdnJl+SGmdKd0I/oMwcmxnOmjcqPF0wfJh7A7OUMkRPy+cMPiNXIj/K83qIOaaFt' +
'iOXZqoEWYXNv65M7hiZEXMlx8lwq/NdcdhLFPWzI6bFPTmv5EgZUCsVC4MNibIKGFpmfojANnLnF+tE/yYwD8z3iWBpLzkzQVq99' +
'Vpst7z2m6z22RSVHAUZMJF4J313QAoRzKYagCjs76rWcSJQXV9y3tLx11k8d8NvYNYsYe4qq0fVS0+otYYiWUApbAyls2d+qjgRC' +
'MOO/h1IkM9O0mbU1W8ndR7W0MhKsUxMIbe8CWTt1RzWxdVAXW3mqy9tYG8nEXRQbgO5cjT2PjN1oeyA/xG/nq3iTOVW8qfpVWmZ4' +
'snF36WH3LM/QY8AVSEJpKd9/EVfgRwLrWGfzeZ5emS14mR52nasXV9oeIsmulSx4vOR2uuBuy5oOEHbc/cGOyanV7pfJqVJ3C+dY' +
'vJeILhZRQ9SbsUwWAXWktGT2sltUcipj8Pg2DWstsvaVxbC0lHyJeULrlHL0jPl2v2m+xPjojbcsuHz97QL8V6aWkjHE/YfrBvyR' +
'RTkweoRqoHlgtQ/JBcSpiHvLiRsCE/r4YHOvUsUorAp/7Td4Aqq0+G/kBqcfLGyrLRedKHobifTIQsKzFNSaGK6sqxhlqArMXo9b' +
'Jmtpah75uW7+Dx2YTmEG1II7bLGQ7i0jHEX28oPVy9JpUmwjQsPhfVNpEdi1P616klNYuNGl9qElP1qXcLQewV/bpJZggF9m5Aap' +
'8OWzf4KrUly1j4MbmRNZxl3GC8wJ5K9rJejyU62EoTyv1MoYNoBMJ5BILbOG/ODUtIXWo4t1RYLutXYEpVxA4qJS+Ah6asSrMnZ+' +
'ITIxJLKmeBICldz5pYjW1A6BODN4Y3G/LGSGUDVelae/fNMYkfMdE2xV75sk2EWGcONbeHiCoacWFpNmrk039OjYuAXz9oRN1HXn' +
'+B6M5nV64YcZD/+fwk2EUCw2HYw09NsW4kLTJtgbJmTz8G9JnhakjJMVIIIM71e/3jo/J3EwwVOQSe0kIzQjfX7NoH9ROoKwtdy2' +
'3D0tN23J3eOEisTbyO9bjk/25X2xytxHa7g27luDCgCaCyyAKoKm4ujcVEzha7z2AVfUHP5uU6BVK4dk84NpHoz2PVN4zzYqPXzI' +
'LK7arbMMGyDGZSyOPpmNOTx8Lhx+mn6z2hV5kEnUCi1BfC86jIuPUC97V63g8rBasYs1ByE1wv7ro9qaqliwhw7vUN9HW2VWohQH' +
'+Q0dSKjsNXWHOjPqjJhxCcsy7kqjgc5A/zBQH3h1Lvgw67vBKeb0SNcNDSlOVIUelobdxzs/bF27aZ5n2yrtmOMN3H4krSQc1FG3' +
'dNuRshjAu73I/D2kZ9YU94BQbbN3aXXK8ZrNN5pvcE1NuhTO+4SSv9pmLd5Gt+wWEC9FI5QuM36m2LL7QByQoZAHIJIlJOkzAjMu' +
'jsxtE0rusy25Yohy2NTgrUapIKmiK9qtds/C0qDCTeR80/B/1Nw02rwfMUWzMAXiYeOkpTVEknv4W5JuMbbTrrhLwdIaIpzylGiC' +
'HW+KLZhbQ1Rgu1HQs3JdNwkCvrSKN3PdbtohEGvlmQppf85EiBtLK/JkZSKyAP4Ct2WWKkHdUNoh6VE3lj4KozKYxBRmB0rFK1xK' +
'TUPq/bbFSjIu16YpdVyuNfPLoiUbeBU3GCu8MMys9Q7qhtGhZlgdaKZM2EJhFX2ZVfVQs6oGe76iXoLFdprPPLkRKKpCp41HWE8r' +
'/4dy5Iwzpc3a5lFOTWD817CYm5bPA1hi66P2TRk+GzAHu+58LVWN64YEspb6z7VUYz7KTEdIAbCycFzWMdwepYB2TTfguQCeNhCe' +
'ZlaQTrGHeOKrgixSlPUMf1PLFupDh/EI0xiJwcdXVutebadeIoHoRKSsOZSltEFiJ01T4dKeL/9mvLPT6Hir4yI/OksRy4MeKU3w' +
'Hocsj7q7NvG+IemcPyCcE4phfEgP2nHNzgvgvWPJ5I8BGzj4fFSfeeK6Qw1OcJbyeqI8ai2vL8qjH3BnbHNfqEP8NCoQx05sApch' +
'fNdvgchxpvxW35vAudrDX8BQvnz4F+F2bx1v5g9/m+1h+ynKNF/FDimLCkzoEesDB56UFNz3f5JW1cO/lhkLbA8uyjXwD2CBMNi9' +
'dQd7njKqv8iqdaW852NwOoesjsYbzeg+L4p34lsj/txTHqrJ+IpIRQeFTUukAB9duHoaRGmWZxuoAv9+v+i4wRBbLYGdCKevkkJs' +
'6MKEJNaGt+adYyW53oqd3SP+jlnGIbfDLRfV+KHrG7533mUbZDjAeT3VCD6xE7JLqx26b2HBAB1jmsEjwqFosdLS+JOqaYUT4KAJ' +
'8AWWWtiPEe8bWrqegDFC2jHvM7jYwWwHhh9gr3xppGfPzy9yWGJcpvhyzF8NTsI38YjqubIyPg9gZDDi84CsQjiaMKMrtpU4lJM4' +
'5P3paRM75gVyCaBGIG2DxJqGhOHzIYpkkSNRJBZan+G2Uac8dyipzz5rj7a6GnhO4Dk+sDPa6o21YXnF+I+dMJvEL04nApbK7vnE' +
'pEE/KAOkji926GBFgFDPYd1xTyFAGtJNXCYdS5vAxwnnPwIQZLEVAZsGPZhnj5T7WVGSar/Lcl0uPIcX17zWq3Hid5ycuBmux2FP' +
'favSrK0eGBvf9xxwx22tJ5L1MIgpG4FBy6aFMmZcvfsue5figUU569TCPumvWeid2kuAP9TfQVChK0lobINjXkU3cObaVzFZP/wZ' +
'LBDACfUuXZZxbkCHPxYNM/VAKWxUK6knS9FkmytUQRUCe5NxjoVMWZlVKuRYLRCS6a/QCMFE42E8H+vhhSDwD6Cdn2oiP4aaorGf' +
'+J6ak2MKc8IObbgwIgeb4bBNzTG3wRZnmLIU4U4lRaoGFwKIdD5VIK5vDBAp7CklFaPN5ayMN4m+/Ns8+ipvrSzWEesoZwgNRjP+' +
'BeY5Kduixw472wbM739dXgBtmNc9BY9IhaYdi4lwAHsMLZ+yq33fVjBz+O11T5vxbeIy+9M5kzI/9JyR54QCat+0Yoou9L3AdkZf' +
'MjRO4yfNOpmnn0gynBHPxHnEUPIINsK18ix9nhVJPCFptShKkLg2BVkWOcQ+XGTggW5TYFjD4uyo+DgkwVnQsnVMYGmYU/bZZ4zo' +
'MUzm5+B8xHz1BCzItLONnVEO5M4l4HNnNeXYm7HnUOD6dcDxiVp85nQraL/I+sliAsiIl8qCxmeM/1jFIykPSQFLib6PMf2bxeUs' +
'Jp1dWdw9/B8FhIQEh4Xfk9/WGPZ37iyNy7nJrmc5rW0s99mfYrABeQqxYyZkpEJ/oP7yPj5+cSZMGCgZQcZsBN/AmGNUu/YQAcy+' +
'qEcwQ0+fWgQzdMwuXQ2d8XfDO8qwCA6RP2tf+24An0GMx2GHoehd7HB6JeFcTAI1bNrs4uUI3VIJB5xfaNUyi8+VCHEuHHl+Afph' +
'GHCjheFZ3uKjbrm9DG4QXBPCR+7obMlDjWxDeS5Q7Op820RtbOUd5C96dviUiBbxutsn4Fd0aC2sj+mHBFGQip0ZvyGY8QuC2Qe4' +
'smajAHPI7oEV6zrv8kRcN/CsoU4hNUKk5pW5OIPLzJr3VjuB0scgF0xe1of/GloV1NLULatYUk0buUokJ6sLQ7q9lC4WbxBAiVJD' +
'tnkbT5TI2+P6ZxW1se2Q0eLGhR++BXXSx7AVcVA/4wCAn1kHSi0Q1jUF9IIVOVAlUHk2H0sFwOACtjDmbIG7VDTYAtoknC6Bp4sk' +
'E7QPwCMsheuTwp2bSV7/uPnQNR/hBV3hJq76OPYMfWjbOCpWOpIlaOov7+xs9iV/1ahhJNsw/LDRtN2eSLPJmr4KNU8QZD1w/cvN' +
'uLkDjbOF+lqhKDzcn5FFwGpwZAlYCsaEj+jt+SUr10t0waL1BYHDPe9CxLJjS1fqtPBTE4TPUlFJFYw1GylbKhXrkTYqFc2hxlq/' +
'FJWuOOq7eLbfFYKnVvF6X8bZTbUqlvvNhKT5mmmDkzKrduCBNp59IF8VnR88ZhlzVerR8KB0Yrz8GluUlZ8XwDylfw34OtZqDy7i' +
'IpzsTzf95CpGHytxRQBBho5tNMBPp1pl7wrNHYjhQYUKFyqUiSvxrGGxpc8VpDvhTO+Dfenxro/QNQsVvpWEdRJ7FZwzfWSlKHHJ' +
'17OK8fVdJZiGWoLwgrKHxkqsF61tr61tvgAdfpE7FpuZavRBzmLF0IeSZAcXkexQUXsoN/GwTavLGMGE5PuYQPQhtJAgHc44uqTY' +
'g5NqoFXgIN02VtGKGC/P4pdXHJHHJgiVMpHFLPVx0EZqxSpTAVamAq1M7XBlinhl2gQsR7ePPS/0lBcBBjlGeLlGkmN04qJBj0UC' +
'O4K5tcjx6QLHFx8ILvL+0G0KC5IzMAcOATPMDE/pb+z3Exo5oDiGR0wFMcOTs/pJAeNwHkFtwzxG3dsLGhPIdURxSeGe4DlAFpci' +
't5uuLtiISSII2WDhvQc9ZZWidvq7rCpKsdELX1M32zKr1vGE3GUV+pjfpMXmUfs71XfNY03ZcYEQJtnV+d3d025TxS6gNvzRxbI6' +
'O2VJcV+8jC5jl+rIY237o50jDcA62x857ji81DFS7ZozvODIqM6G6rw4uvjQqt0vc6B/7YqYXrTZ9JTSTJ1w6K91wrFdDko8L+rq' +
'Q3bPM4iEeRD4jsd7JLzw6WKA3sGHOLUa2+8ONVaAFySsGaizRq+BLdVxP2+ruJxXYsHivptVhC1YFp+EaVlaI1nbxQ2Z+PVrFpiO' +
'OmSMnhh8DO2DBzc0rwhZUHJcK6M3dlw5NbdDBW7F/lcrynweqMMPvPLfCLCrlsr83scHyhM2LUKIkVeAYes1vKltYo3w1pexznPx' +
'F2tv5T2ocfsL16CaQGNEiuRehx2yhqvyiqRkXdxl69QIVC6U+c8vUuZbjtAYftVUapzQya8SiBsTgr7deAfX63WeP+h+0MGbXsDz' +
'1bHMV7AafhN3Id8fKEkjUNAaWfDwAh264CYjyfsiTd1GBbZmUcabt8b1bws3lpWP5FYm6xhcoDMKGi3qE7mPXZB/pB8T5H5mm5ez' +
'enkrkTPyTlYFSfKHP1dVlhTAshDTdcr4aJU0JPMz7ikvOpP2JMyob1yanNKPivRjOeUjbYroBWU0NawDpXO6CGnZyoj4EJeA+EWF' +
'+12cFyTOd4WMK9m6LdjWOR3Y1rla6FJH+ZgAeQa+i53YLzn3Q1wf5HNiwoSsNxQfGByloSE9USY1ymRenmtamuCCcppUcbKDZ1zx' +
'n/e9tJKOHzRkIW3xSMSIZZttRFCzvCiBOKr4HUY0K8SGUwtMrzcC81stZrbc2cAWnA1E8NduLrMF293tDsyu5VFYdz9Th7sxFYw8' +
'nG7RklZj8EyXJPc77TvFi/8IziKPsn2xWukFi9FVbdwDfdxHDg+UaJMizqxaJiUYghz69i2WBeBrFw//cZMd9FnRwOVcBbFAFUSE' +
'DzYVxOJAGYiLK6gzrrOqG7gvVhjcJtLtXCBxnzkK8t1h3YWhKg4wrCzNbetYQkqmVoRRnQWed2W15bhMHQK90nf7cUPJYYmYRXko' +
'rp7kFXp+0ocx4E67IbEIPqJzHJHuksp6DF7VKD8SxVN3KD/X4xafYRDvTxsH4iLPCulB2rrCL4iPG3jWyALRL993deY1voz7N0HQ' +
'kb4OL7FQaJHiV0W5qZpyOZoVWgXztNqmOzAeAI8k2aJMK5Lsy7ui9QLEKkHbNlba2Fjph2lNdKdIunEjldaNwDcG7KnpUWx2EFyD' +
'+aPH9MA4IotdyUz6ZpJ3LKQPfi7Ymu+2W6TMdLyVKeC+v/ieOmjc0PZrkeJO3VOHDaWNf/lNtZ2S9MHEw7NvPSLPm9x6Jrg1d5WG' +
'epTZkQrg7chk3HYQae3GpnmREJ7xd3kZD54dKLbtHC+cIbPj3YlYd/rMJkT7NBAfIGjtWQ3zL3D0+dg+St93rmxicB6kY3RaZhyZ' +
'XRaTy9S2F3X6nFzYNqIOsV+EXKjnSMrivolFvyuyuf1Ltd+wDzbuCeCfWQw2HD0ItFTEcDLZ7WM4m4DK422RxRcyUj0cXnA+HF5T' +
'P/HB3HV0iYaC/mK9dGiD84QX6wMERk+c6w+WY2orxEzmpBYWObqURbLQsbMv67opKoTGQE+ZKF7nM+e2kLfObvPih0yZgX/whSrV' +
'/TzJo4eDjeDbCjNTC136/zP3Lk2uG1ma4F6/AmpNZ5A3QAbgeJCMKylNqVJW5kwqpdbNNtWMWlPmJJ0M6JIABZDxUOY16+XMvv9A' +
'dS3KtMhVTm9qG/+kf8nYOcfd4Q44QDCu0qy1uGIA/oI/jp/nd2offJfHcge6KvNZ7PS/jk1C1NFzoGHnu3p+139ENBom/BTzZRzS' +
'zzlPNkF8pXqb04+L7TOpqhe5MCvtQhMNWGO+jqdz9dq6cnUZPcRGdhpS5J+prEw4Xf1fd3/DRSmWVCQV8+cMvEvnrkAqZ1x3v9XC' +
'1Jirr2AEgXhnIGfC6AkoURWrNeiTRqHvX2LBmCfjpgBsTr1OHXNOAShvhKHo60My1LDh6GKRsthH3sfeDH+4LfaRIlRf/x4i07LI' +
'u/FSAzWuIQUjd6sDai8y5xt29whJIau3a2gb3vH9vNeS32pNAoB2tRaGA1iOd0OYAxm+1gVT2QDiJpBQI+yWvcxEEA1QZtcygnkD' +
'm5fqcDf5xh08XKduuItdWyG42gV+gJ2i9hu1/Fyw7fOsSB0ao6Nr56aT1OCJpH77FuISb31MLy0yiiVX3tpnNRRR4M/9MD0DWm7B' +
'lkcatjzSsOVRv9N+46xaDgIDPPSvsa9XhrlZKS3oeaKt3IsO2A9TMVl/Sklk7KEkX76H8oLQAwXX1P4gH0MRHkqFuU5+c/i38lEx' +
'vGYgr7Px55xdSEY8FS5ZeRgYWVTetuT5WlRelq92Wc7X3ZqUGjlteExfaDhEpBfY9JL6vMsnF9gUr7UB7ZowcwZ7jmuCo+t3fcBl' +
'fEo3FP3sPH/SmndbVW84Vfgy7TRsHPSMep+Rxe2RddxCGC097A4C7XO4tO4gyxF3GPM72DnJVIyxphgYXRBKQDeW9soc5p0k7wjL' +
'vGXGpZ7f0VE7DMEKZBgS2GJAOegLJL3USQqhjuQ1sS5OJUC0nNMTWELQhq1YuMKffD6Lg/lVK7gnvGQfGM5EwQDSELuQPGoZfzaI' +
'lVAt6Oo1zkV6ASOxMIjLRUEptfP1QrNU9W02hCurbd1qO3XO43sJYu5o8LDDf5kuJIHx18pu0nkHCd5BC2EZ6giM2sEsopjn0HYw' +
'Y6Z/WejS0JlUltVuGHg/U8uMssRc2rBT7DNTXc2tbIymu2mt65d+CwnFWycvjMpcQFAmMHSpO4/1BwM4tM491LcNY4s1a23jS81I' +
'ndAcdpj2qnjYNeK0seav63sQUS5WC87Y7Or12QsNGnyfu+wljrbte+yyW6zta5oMuAi109e1Z/je1PwWGxyyHDZu4iGcmREd8nJH' +
'X40EVHk3FO5/5Hl35BSsbZdKxc6E03CxrB1p8arVCqH62mXBNNGPI+tq6sgG1/DhjM0FZVovNavJVKh7sP2m3Jqollt/44NqkXNm' +
'fFBoDGNmfFFsBtOmw74oNT125nroocHfzq1PmteBtcMy6DVTdgw0lrs22rl4s3537raqdO7Q7ff3EbctAy8JhmpJg0NFP/vanenL' +
'kRmX44J8gXr8usP52Xs3NqItVcN0n1/argR4uZEgZuLxAGhNnZ/cBgYLLiLuiYHnkA4MBZBpoVp4EEMkZ9Zg8w3hIRhAX6M2Blx6' +
'ebjzy+BwXg6l1BDxZ1awdBdkjP6u6UyLZDVozKwHI6h5DSCL0dCqqzTyYicsuIO2Vx8CqDgAFpqHoI7oiCW8W1fGiV4eSSLSyCEi' +
'sA0AffHD888nBGc4AUrwT6cdWoJFdSzFzvwA5er+7RBX907UmrSFWvNtE7WG2aA1EGSucHdf6tyTKOtzhGzUC8Od0wHy9ty45A1v' +
'SnABfCU/l/zavlXFFkOCqA04m1YDiVZ1mcA43xrX5iUMYqzV5Iaf/2xgqLUBs9k5bwNirb0dL7f8Eo+uEHylzRUP48aDpPbvClou' +
'9YYdWDEVvjTjYHzSZBoMSTnZl6Zj1hkrXCuHe3q31cDMVgPPuyKDFfo3KWyuHaf6gnDcM8BlrWPDHE6GvZunDgA0NXfBGYLslnY7' +
'LKtR5IcpxPVZWGaYBhfjqtBfR/LOeBdPKJo5nC4oHy6r47GmaOud4KgnDJ8wd0TWkTmSZD1G2t/sKCOyovrsVk8ReWPQ6/D7QVZO' +
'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' +
'g/6dTGpjLwkaFBjtNHuLWb7wGjuLxGEpTd7imIusHXf/oBqhTNeo5kj+uWqMNvCg5ex30L+Krafa67Zam9DKplWQzDQOWk6fplEc' +
'cae7sRm313E2gWkpMJIHs8MPvZoMQLgdQ+V0Opy8BaeEGcBdeUvgPl3CgjsW9rmRvKvw9qN9pykNhK0i/s+VyJYOfe60A0L+ZZ6n' +
'uZSS9LO5eqqRu0j1A1QSZq+S/YYUk932CClD5rbaA/I2DemIWIuirwR1MEMpxY6TOulQ2krqTXghCEF8gihqNnORsCj3JnwrZMNN' +
'ogHNZCgjEmUoolaZ3L5C3QfHcHqg1d+h3sHrodO2fMurAdq65BvHpwIvieJQ82SpNdLUGqAR8y11EyTXU5fUWJpIaKhQM6Tp4og6' +
'h+aDm5pTURrtt8zE1uvePpUsryAmk5mz0WJel1g8aeauoMJL88zca5V2LdLy0igl+TqL+KruItJtkDWOVOmqPGPOmTVppYa+fda2' +
'BGnrpCdTXZ7mPJlaOziZuhCy6D3sDaQCkhriZOqSEGxTPizvpuYU5Ng2zOBW/RmR0NBTlXwESznGZiIU1GhyZWS0BtQq1zeBY5Ac' +
'MTP1UExN6Ty9KSbdt+LFKd1nXcwQwik1FkPrZYfV4T3L7UDnEqy9RYNsI6EdBQU9pb6SLuFLW7+Spn6XxfjKQz0vEw8R5yM+IZ9x' +
'MXscTthjL5qoODfE94VfS+2GBkJ/Pie1+MDysj6aKlbAzPPf/SiecXNTkAuCfKrPXIXGpIABPemQw9ydEc7gaJq+oSrjWRwn9aKl' +
'VN52w9zA0bSASY/KeMNI4Q2HLYeMSHcKMgzz1R9NbWn7yGvsjBKHjaa2vF2k78A+/ZbnHiW7B60dUg9s2i23ByJ9CydKFQVOYDah' +
'mm63tzVB4sI7oAsGhT2oCpzwu1BALXhc1DGBiu4Vt3N5IfY+E03Uc8P3TCIIfrbWvg6ytcn3JTU5OM9S0k8vnEGkRQ608nT9WdPe' +
'S6ZeqgqIBiDmww9tLcRIRVjKPPpGvWeh8NCv+wC4UR959ZZk294rYAbCFsR8i4VfZetNQ5IN8JUsUTC/qYCeg/zAwIqr84uYjELa' +
'Ton3JK22itwnmZwzwi3NW0MqLf1lQhytejFT69QSqfr52doIzUhfFH8RtRyqqzPymI1NjNJhTXLBqbKFE+Mn8XwRp2HGzxYcMaDh' +
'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' +
'hd2aMFiT7ezWGjVr9EXxpNwloR/wvnqa+rLJdSdn+KQcUo3Q2rrgtChS+9sci46p1Niodi52uy5sM4SGFEWnSnn2OpzzeJlZJHzV' +
'82NVJh1Z9sFhnT5xLlUvNPnyvlZQ0CCP10p5Sc7MAKz5/D7kwl+g8mnkLdJpnJl0E5R3osCT3C3J2AKX35tBSoRWedawMNZkGV3K' +
'liSnRt4hsWKwb9Jvy8Sbc6gHOtK/v6U7I+60hC4qQys3aRgjc+hL5Ig3L56PYp074mn2BCkqRjxcDurcZBk9QYJRfb0YmobEecEv' +
'F2KjHMZn3iLl+UMpv41GJKST+fRFcXo1vFMyDXyJHCkYSVOeD098PuVjSIdF+9g3i8mTTuOri2V0Keys6tjLXDdFKU/GJNcUahGC' +
'BdRgWVEFQrIHn56w85OL1y+entRyVbbMDGQBZGElncBHogfyE09aiw0WFRpeHQlcIeUk2m4qV/UYqtjXTXCkYVYT9imyGn3cqRod' +
'h5rDamtSG0ZlSioUComoqO0ahcJoew8UzmVOEdhtPHk8JwhQ4qM9KhYY2iLVCjN2kliSAw09XOwlTjWG++3f/D2cFeSjXm9RrP4o' +
't+D59i/+A0mUx/OMTow6wkIfnExcb/78i9OXTDcszrDKfXZyeZrniVMs2hfNiYNLMmrq7n/527y0zENTj88uL5FuVXoohNunlyTP' +
'lirqT08vLs5enzw921Rcl6a/+eYq+Yc6OHPSSaagh8t0CsKl9u2f/d80Enbx+eWP2NNT9ursizNqDjlfnL18fXLBbv6katK5/eUy' +
'kFdtugzUJZsugwZyhMkCRCwQM9VrQlSUY7QISsFldfqtGqCPhsi/rREcC9kGgKvQPBTN4HeDChiNSJ1mqx1bgVGqL8pHQkofDIYI' +
'aVWa6MRQa39KrSu2qzQBVyExe+Cw9ZxHUDk5xRPYYJxMkgQjxDA7wqM1j132IgBDD4CE2+yRcRiF6fRiGT2LiSNNGsTT+ErCQYOm' +
'MwUPinpT4gdCyyrEEhLsRWTuYr1rsg4sAy9FNkodVXLWxWoQEpePchN3vbJwrg1uza0K5h/JSHWVfYJ5CM/cxKyWFq+0Q3vEpd3D' +
'XYDPbcHGYlJsJveOMCbo0XgwFasrNjrx1aMgbjh5m6tQML5FKzJgFThhQp1wHpMJGbFMIccCj8kSyAkFAblHAis2NR8QWO5iGb1G' +
'QGZaHdplMCPVkYQsOIQ5H9lkeyNS7a1bQjUIxjwRCIbxzHdFgBwmZF6M8gwMWWM+fjznN/9AQjEEMleR3oiuzE+QQSrTJbqXKwhX' +
'ZhkKwlUnmo5jo+KcKorBFo/JqyollEMSsyrxbZxqaWZKsafCSEQlzsXHO3s/QFxeUlfk2vyBVF+5m3nJhGfCTYb47YbBkVbQFxdD' +
'm3kA21GJGog3Ks4AcWKUArGqQSAT6y5qvVe6K7ZkdCjhDNtV+31EsuDP4OZdrtFMrGLAF7GMxEDBGHjqx1BiCHNopY0boQ5z8xuK' +
'UhapAEoIMEjxAhEt01Qw37ztNrNSAiMD9ihsfgPBQVCDsMFKcAFKo2WFuvzg0LFSCp+2kFBqA5Sgl45ploSTS2muU6hjvyyymZJa' +
'awWsrt7rPNKY6nJL/DTClauU32mLt03mtSxiVzHmotoozcTerfzWPipQSEMtvpa4JJ0EUtGh6o+2gAQ2zJ8qUTuRIeXEuLcsiXns' +
'hIYO9Sb/LQOnja8NXSgYGMdLbWA8BNAf84QzUzFWWFik3LSR1l58jOOb0/8IdNqytzvZsp9FvGL7MfUIhG6oap7WUquVe61WHu3e' +
'uu6K8BPNoorJX12YvVUnC+scdfVNpkJF4U0rCOungooHxTTloSk8HQomgiXfljYzaRrO1XuhOP+l12JDBpBcoTtSrVJlXRro42lW' +
'rsF7NzpWvAQDrS+Zv23A5BSM1CT8A3ZAdkWaxqzSy5XmfBv0EjfY7xUbyYUHks2qZmkKxjSPNaeVNfsjH6PFc8ipNc1syOkVk7dq' +
'kpkmCShak5zWnP3xfUQK4n5/D7FCLoyRwsa7imTuwmXdwl01pRWsSshtqG7JC0RQLJfDRt4qnHhZnLi5ulSRsy8vb8Sv2ONZPKq/' +
'KXDgaUiNt1DiBZgbsjILHyLXowpxF7QNC+qGX7x4ffHi1Sm8hT09Y+enF89evEQULBWdsh4GPPS2G2C8jn1hyK40zuGSBObynmZA' +
'eiMC+tIvKrQrdHB5Pmfdp6RC9lM+ev6SZPH+zT8H4QQkH0/nHstufuOTTwkI2uFkMeIY0Rn7DASIR3EcHcGmJUE74Ih0L4EnJ+Hp' +
'XhIvF2KvdEBGBHSHJ1WoF2BAyxTBIP2Y5P2SjnGk9oZDxIGjGNeaFy5iPgq9Apf06IHE0NxoI/GDpfEvQkSSlscD5m5zRpN1dJTp' +
'zlMMjlxzkOYlEwPmjGZE48Squewn5AUP/oOXxjorQgTqBsqeUahbEn0mQymJ5d+j1iakIRHE6TCnq1dhSkS7FySoRVHLyMxd6Vhp' +
'SxX4prujlYosWmWhIv3lFUK7fchzhkJgvD0K30FDmW6QK7NS+DkdCq7fN6PGwTm1qPex6O+9NqAdh2seHJHv/WHr6BcURGgNe5fD' +
'o3/7sAXm3D24pGgiZFyIRRZRMTjzMtZvfcK6g08csTwtp3Pg7Lcc93DQEEldp+e0e457eNBvsP2DT/KwFiLojwhAUBV8IIsXIr4A' +
'o0JmvIJbYhXA7GeN1UY30nZoFBdWXapGV5niyBLbQ93IuJm0GVZ0SPLeHYQJFzvhx7PlPKqKGVkOwqMDFo7tkbwL/XdwSl44YAUT' +
'pVIwqlIsKh0+UwZzCDzfd2R8xIbdZcnZer/CCKrSbfuA4sp0RbQtK/BB60CMJ4U60tWwxcgdfmuxZh+3cF82hFkwhwU/9sagenZA' +
'TXJrb41yPw8DGYz4/nhcGFK30DwFI9T3EdG9AQeO8kPQ6+WHwHB6TzEYnG6fYgOZLuL7g9zbP0ZsBFZV9myInFc2VKvaou9wJ/cP' +
'1J0EyJL/wSROpLZbTnvg9HAxOw026HxSuK0DdYnUViHmFcP0hAVdy8H/3EG/UY7IaC7oZObIX50gX1dvlMazZcY1qKsM//iJvlfC' +
'drAcj0/C70nijexu4Rm4ojsyMOy3PjmScRdgR5glXpSO42Q+pF+Ibvllvdkvx+eieKYFw7xi9M9SSLJCxFrvoBQbt+e0W06n57j7' +
'nca2iLvtrrPfq4q4K8whzcCzIpKveNSaHEROWgHeKJiDeZkIiFSf9Ep4Whn5d/ME1BnsHDRKi4AlaKnjqBaMH4xb47F1vwtLPsCS' +
'W/e5b0dN6hbfWpo0G72/Kxj0Z3FqgUFa2+pFMgOZMHrltxloSvREmjmPAiinnd3BCZUqqU330VDtSLdge6KSchSjmu3bHV6nak5N' +
'eJyCZGZDOXJFJZxaOTWQLPZQLFfupuG9fkfvV9rl54/b/YeQGpbpAOlf4Nu/2WLdr98rZdxfyCO/uturE+C///CB70UrLzUyJjNU' +
'FclG7VK5TnBfOTIQa15Zze4UUOr+w2//7K/YycXFyeXrU3Z+ccKev7g4uSABJX6xy7P/+sWrH51V+dutmESW3r/FFZSKU3TfqEin' +
'vOQZ6s/+JyVmPNH7UfAPVdPOFDa7d1KnxDrpxGKIFzwaEsMQDhfGw5bDrr2rYdPt9x22CDN/OnTbDgMDoeWwIPEmE9wvUQOOELw0' +
'+xJZ+PEz9eNp4k1Oo0B9vsaPyUyGqV8k8UT+nMW+SvQSQEj6TVQu/bYj04thv4zjd5IQ1vEZphC1m+pdhoNQ7XjKSxC4vsAANHgN' +
'qoTVUAMKvUJ+LYs9+dHJxaXwrNp40yJ9IsWtJYbSVT4WyeAoD4Yyto9GF7HbKo/n8qdnF083DEip2TB/OmT+FEpvQ5ZeOUTmefGQ' +
'3Sutmt1bQaVE7MBPubeII7joQFPTtcOmxl7E8JpST6+Ib3zlEpQXWtEfd/t+bzyGpiJUduxS0k99DZj3eDzWGiZYOKsoEqT/Cgyy' +
'ZkpYxXKO4qua5ScoA7GqHOFWOKE6Zu2ecD3F3mvtmGab7bKQ7bF9rVGdSXXqN1M4GnLbA7bDMvyHFWC79Ns96DvIettQOpwTN1uO' +
'eH2RpQ5zW70+pj9z2IFkwcrsN4ssfdPuvXWYbL3TQauiLQd9v2m9fYsWKDA58fsGugn/eqZG1TWrIW2X0WXOE90W2hZ/RUP7uqHY' +
'z7y6qDQY6Er401Z/Wj2aQdFDT77+aeaNx3oHrMF1aCD4tU/L1MnH2JWLKBew81Z2RX9qHw94z2vj7BzqsaYLECdytN2eqn8o6uNP' +
'3/xDq470w6rZFup3qOd9/acnlmrLpBfcS0g2madlSQiqr3opumolDkor0ddLka8EEsXf2sc9r+t1Doy1qBpKw+iuulF1ODoyp03b' +
'ozqkabcO5Lqpnmjmb5puu+dAac5t996WTdJjrQpZGALbZbEaxn5xHL2Okd2m86/G0jmgwQzkYPYNQwd7E3XjHXVuW/mf7m176K35' +
'hmOrT+13O7SljZq40Nib8kStCWYmWugXj8F+p3Ci0XgXbffzC7hpAWhx9+0zfOv8U/86m/Lbbu7BxptrjNM6rx2v43U9YxnooVxU' +
'AeWvBVD+moAyfuRA2WPH7Gu2h2Ql5Frk8BjjUH4z0jCqe2yHddxOAyB5v5+PUJXx49Qq0zlgTYYEuimYRRGAp4t87RX4rlzGqTef' +
'k3x020kabIZ/xknqq7+VZ2kUr9W+62N02FHQjw4UwBr9oUG7/cpDY1fu0uNwqP/cCvreRUv/3YynxoxJwVC03tKL36Ip5ydTLWWu' +
'y8IItHQkaOlUgxZ78C0LqBCgoC6os8IElHpz9STClTGFN28EXuOwptvPH+UDPRkClf23FUN8Z0A/7NA7IGW7Yljv3rTfys0mECpG' +
'OOjo6zlDGZw9G4CiDVm7qR43whVU45iuarx1oLI3XMODRu60fMNyjOKZ+W4JFKVwUttuW49DLE+rY0OzXn68O3mWzLHsCBRKdaDu' +
'R0cWo1n0y0hTBdBrq4XBH/mfOGT26X0PAR5PF1A048wbk9737ObXcwi7yb1nOPccKSVh8OswipVOgnnp8inRBra7EkNqC5yDVp1G' +
'3XR7nYpLW6w/UJe9LU+vxs+qGrCWW2x5V114Ae8Psen+odfp7NcKbRgQqT3QSy5mUbWd9IBSlvm8lQ5Uvi32Xg7U6IzX2MQiyzQG' +
'xPazuiBZGu+VBiN4hB6bJDe/gh3tkCwHZjEEmOQFoC4FhN3A/TptmCJZy82QoSEAp5BfyEpPDerLSifV4Jm6DJaz+M3F1dhLDtnz' +
'ODrPeZwrCzznsSJ5vGQeQ3XEn7riJ9FF7VHH63dqjsjuGPkdUaAVtAfdrhYi+7M4m4pS4qdopdX2uwF0nt+FkcilX5TJD0a9A1+3' +
'4Pm+7MWHcET20uJ9ouFS30vGsgX6+c03qKFVl0ldCZLs5zwWOhULHoiD13KaOFutt84b8hGHX22kuIddR0zJ6QyKdWRB/KK6KAyA' +
'TLMzy9PjI0o57sGh47a6HQf8RanEZpVqo4kmUIQ2UFKAYRTN3ySNmqSSYEzhtvgA/+a4SQrkJAW1eMB2BIJx/gLYBSG24nKgU7oe' +
'Gv9IPaAe1C/DOEz8xcxrCmrJJkc835cYCrF0iostfC25vrcQTsYIbGC6LUy323PcA6ftDhyADto/B36b82Jtp+l2Dh130HPabq/v' +
'oB5tDZX7kPdwFUaTtMHeNNtOu+I1TOEJ5v0mypv1DZfPjI1y9Bj1CC/r0dp0WJOF+AZUa7qdjvF+qLL1NkgMWa7daTis4+pvwMWm' +
'2z3Q7RAwa+t8IqvppORWXOwT1mGP5EkfihXXTsShBMKTyIMawCjOPOmf/A7rMBInWs2QkCGgznji83k7oIjoFXirH7W2I661w9pK' +
'B67QGFXrq2p5clvjRYQXtDV6JK+b2SCOgF2xq7kAh4qi7g7yui17WbI4SS1VBtI6gH4R9BykHggt1kjR8C1sck8ifjTt3oGgdsSZ' +
'Y+i9LUJFjBRAYAQzxLLRFwq1iErCknbN2Q1kVXnrBe6CzroHfYl84dozDSJG4q5S0T6m3m3rbehJxEIdCD2NpkundV8Rxwea/3Bg' +
'jKWjHkxd77tVkxcvXYTv+N1uXuGQYIFxpwpHrn+AG9NSi5hzAGhlDjT+jACNiXfzD9AfgZAdbqZgNCl0ejzSWHEYT2EOSE4sRgkU' +
'BOWO00hAc7RB4QKgA/1pg+xwWwdvHbfdgZRUgxt5MFVFq+wbMKnEywGM0m0juaOeEF1TrfJgACUIB2uLs6/+wwMICeC+2VHTGmLT' +
'RT9dgMvBbUO0y74hYEuoqdu5fYxNzA2HE0iT2zroG3/sce7tsBmPbv4h3iO7b/Bd5QrnZ/xgIE6U5mYJSG+eclz2Ji5am3D2pjx9' +
'A02W9HUtqNvInn1vBJuH8i3uaPKtc0iXhphpBwLfkNe4Y0+ZatFhoyri2B2oB0/WaykmpbFSBMQ6AiZ1BuIadzWG2hUYattvIxjb' +
'geKW5qfhe1WXd2/upe8a+rVkbRwrCXx7ar27Gli3zKqrMAVDXNftUDWq0VewFpg4XTqr5pTP5jCtfV9Yuw49ba2uot07+xJcmbDT' +
'Bu9UD4w/QsTkohP+n2934Z33E55m1rjpuIjVGkjWFJrMqxtDj5Poe4EqzK1Dj7cFqnqUPDgQExDQinawLRfuUEMrPfz4KhJrJ5+P' +
'jqvwSVoKYJSdffovp5rgYtXGXXyJvPjAXgb4N8cCfWCBPrDAgY0Fal+hom+NAPpeI59k38mxP51RJJNLVQeoClZhqa5g9fcVEIdk' +
'Jej3QK4R/9Tc2ylPYhmXAPFYGoJE9qfe4uY3SxHbktwpjrxkRI/43JtoklgvaNs97DnEuqKP9gEUDd5KSNbDqnZ9PzgwVtXYi+5A' +
'b0avS5vRx/9L5L5TrtBrS8jc6jod3D9xEtxu1wH4EhXbA7uiKj2Qpd+gaBcPYpMwI3y6rbx6PlDCBjCnLlATOvfAx+i/Vt/Rq9vQ' +
'QSdNWdlIyMpIpuIeHmjbTGiMpkXUXZ+1WJ61WJ612DhrMc5avPGsUcMFciOWJEWXWAw9i9yIiRcquKWOmayrKB8X8qLtaxZHrPBk' +
'0IvDXIInwYeklN+8ZxMeD0EFQVE9CoasBm9eaebNajA5kvkjnQsptplDU9K59FVjH95WCChfRGH2/KXJPTADdoDshvGA/Jz3PlvO' +
'yuaf4j6ThoGKACp0EeDvejIzXEwKhgAliQrwDkXaruusXrvio8mM3C57s8XUG+LpdaCzG3qz0EvpGw6LpVRX/19FU3y94AiuEmXe' +
'rHnHdssB6fKxawhwb7JhAVbpZQIeQM1Taihsxf0u887j9IgVE1/FSTnxSTw70noQyygEC4fNvazHlp99cX7Eikl54ZWXXINnQ+2s' +
'0A6zk6g/OwnjyhuIw4DNvZCM3tDAsSdaeRUnx3Mv69aXn33R2KFx60poqMfmq+PlZ1/s4HcdkwWS2Tii9o/nK3d9/QujxmT2lQo4' +
'hlrnpWoftDR7rBZ0kXA/hDdrNudBuJwv2HgWe9nvbfbIj46FK13EHUX1hj3rLpuZBbjfrQMlBH8ESoZmaRorC8Lx+BjR/oI4q0fO' +
'rOG0MN1Coyuj0SaGiHVExtTImO2uyu2nC+4fL+Kret7HVPThdAduq7Hj9vqlSkk4pzptt9XM661kvY47aOy43X5xkH48O8Yi79Td' +
'XmfX3e/sYHKNXQxhh5ai7UKlGsvR2E3CuZGI9YFKoHUgniXe5AlUH47pMIANbJ4Fw0kHfDMR491haeJL5xkpOHeTmdQ/u8wLKUbr' +
'zBU1L+Nl4vN6OhW1j6hSPF+EM1Urndq2XpMZgIrIPIe9Hc+oFKCa++Tss/MXL0+/unx98vrzSzimSKfKHFHzmlYAiXLgk5n7xenF' +
'69Mvv7r80cnT0wtHwAzEBLBLPbs4ef7Z6avXuhxdhdx//4pcrdwbp9WQCEpD5pKcJ/Ek8WRQtMnM9bLM86dyyiiMgYjlqMgay6xZ' +
'iDi8oiXk5MMRqyTz8mUS1Scz9+WLV3+oVqk8YvEMuQRqJzOl0efKSeAfo9Qs9kkVawF6WvQrtP7grUO4CESvNQAUPD5RnGwv9ypO' +
'ag3l8ma2veyTmB60+Wqhyn0uAHKhIOCaanS+urVsraG8wImJQ7uLwi2VePt2kG8UVNxC/aYvxzLyteB0js1z8Hg5HvMkdwo1mbmj' +
'MApk8mTmQq3vZ189/vzZMxy60dgqSaWeeplXLgmM7BkgSreTB8mmp9/Ftr948tXTi5OfaodtbDRW4mKtdCUwFUzJxU/IO5ZRJlMm' +
'PIb3K2UHuMe6CsOic4BJm+XUvlvpUZyQ1dKskA65ilh/yyN02W0CbcfTxLt6/pJCZunIVTO9We5k5mxChNTlDBaJDv4aRghNIXGr' +
'gK9Cn5+Haz67wAkhh0a5vz4zYqyiYEgjuS6xH38GvfqfQtWX7aCb3L/O9I6Vf0RqyWZtonlEEVIiJpPmKwxNpgpNZkqeAmOyCh+z' +
'q6NCwWM2FXs/mbmrkF8tEDmxRVwQ6McpEOXPuJfQmyBV91tWTp3A78uzC3kEv3r84jX7BtlPT89f/8hIVdV45I1mvK5LvD691HnL' +
'VINIA/jo1Ut4sPRJQnPvnpKFzYEkfsaD0DMEYXlivVZfJHzMk7QpazfhtQMGo+K7UWuI4jzV/WBxVF+PoNSDxyS+Ii2OVkuVGsUj' +
'q1yLDXMSJBNiECJNWj3jPfg6F57Ne+c8SRd1IoTR+lSIf3stPRJsjFnhs6W2i573XsPsgHalOXB7EsxVF72Isy/1kkI/tuEwM/Nn' +
'KvPau2rkx3XkpbzYPYZkVFaDaAquo6hrAtAy38QAlzoomtnLC6ifhdl13dAT0/BICfqD61qjXFWNBpuT+4PI4w3arQhqrGG6b711' +
'sVXLxfXLz4E7YEOhVEn4Z+7OeFVsfEQWmtRvjiFJ0uIzL0vCdW+8qucPrjtfSb0TvH13rbLQdazOcRapGaXD8saotYCjblqtRZy+' +
'dcysCMw5yorixM4itQHK8uPZ27eK9q44AGFi+B285fVD6Tftt4YLQQ1FvuBJxtcCRxDvHRVuFQqvjGLnwrpFFXRYl17HZy/PTl7r' +
'hWrlZ4flOnszN0i8K+onxTBfX7w4efX85eklVZDzXkaZ4Y2w4tHqPDVJ/A0Eeyf4z/Wdusuzo+ZdzXvoaIdj93zTFt4XL84F9zMC' +
'elfOVI9XCP3r/hSPAHiDiZdwerXohVTKAA2trQ2LnZpoNc2S+B2/hPUvOyZlAOa7wgz8BEwKdszcA6TBYOincl5dMWfRAjl2Ofey' +
'Kfyq+q40qKtf7UETZYfYy1c7JHuc7ih5YcthA7dzSBXECAS4K3bdFonjcDZTQ6yR5dOAzL8OHPewUbvTMA4OxDDog5STCsNAH6YY' +
'vmwBgPP/Uy8hl1RVoVbLxeo+ddoXI+g5+TnG9u21SS18qpDIlBAa6SagBsszxF/k0ZA8XcLwitjk5ENCc+zAbIOUc59mIwSk8h4j' +
'EkZWq7qJT2C4Ipx0SAAGmxLTY5ptFlXtqA7rJKsn3riB0+zz2UkUzomyeAYCzCxgvI2JNyY2aXloZwseGaYiue+IosuNWRy/0xiv' +
'YWDiCNMSZLsC1Kiv9EqTir4VU1sOSjnxoH+PCiuT+5tQmALsDWCjzkzMAtelrZNWFI62pb8NOxsxffP+bry3pVubG5vhTsDk7DyJ' +
'FzzJrus1aZdXyyXdOVyVTkMLHj1zJ8R26XQ5KpX1p24EE7ldMu5QHiHJjeKVyJFeHoW5Cy27sFuhwvWCxwIZFMbTMWGgyaf8ISQN' +
'6QWyMCxYa9UaBeM5MtiCdZXybmz4sRaeXje70mTKwfGDvdFD01dEpIJcPBgluWHYK/IwQZM2nF/n3jSBNeaZ0p1mvlIfGS6YDcfa' +
'dxikDORitiNbkCi8eAKxOZXp0rmmdoAhQkwqR+aN3PAteXgOn0Arb8jkovLUx7uyoGROVpIi/gAGhmXTAzKOxUkyt1tIr8DYSVR1' +
'eWSMNvR2V4CfKheX+UUgZwyv44W6VmWvUt4yCONN/hopMw/nTpBFw0IhLDCgjS2rKGgLmpWJwrTpb2NGWTyZzPIZOexe/K5w2IEN' +
'bKtRqgDbyNKtjd8Jz6h3MZgUrlJzm9LOU/bqFFVOzk8uTl/+6Kz2OwL9Jkx8bW7bPXK2Xokz2q72c/eh1J1ihujgohp8583lvds+' +
'+wnTzHIGihjUo/y9JqEsumBNq0xDksXw4QYhpApdb00tiq+OSgNTdpm5Y0DkUofeKK3nLwguLoLl9Ixp4PnZPTaeGevJ2Tlm7mHv' +
'SPs91xRgafzqMXrIOhRkx24+IDqu3zeDr4jLUOJCqc7sIKk5R1Vwo4uvvxrehgtiYxybr0UVaMi3YdsRKpxK6YCzcI7peBVkxHeq' +
'8MGw3CWU63EWWYQOGRCroNx2uUah3p1jin9/yGfhhiLYpQawd3MRSp1r36DoUVsxF1onCvH7+yd9x6+D+Coqeyg1ABMhbiCIuPuO' +
'SyeCpymUa8nkz06tNRpV83+TH0wnP3sV2jBhkBO0q4IX9Xv+yqLkqlZTup2onpQ+dApm6LiwBTyzCHy+JFetglj90oK4PzNyfpYD' +
'J58cGEguwRPyPMsb8s5X5dW5K0eOQMnGQ5gkUnGeMe4uEvKm8ZSPveUsqxuap9vWAne6ai2qgagZ4Jeg+dqcuw31vnRYcG0ugJ39' +
'sx+2jgUYuhaaykWiIE83KykaQnMfmqT5kT9DUOGwyu5iKjtkaal4WdsW/I1a3eWi5qjf4vXOv2fcW/GqU85Xcg+q9o2vHFYOrGFc' +
'SOPFqzjQEmOqpJQQ5A1y58iXcaeOdHxhzW1qUCA7ETEXPuYoZnVgOi4deez12TnrMy4DvQUx+/HZ85OLhvB3lzur+335Tk7iq03O' +
'k+kpSDP2qJRUN1yv1UxHs3QRkvhqkzNKOLNOEUM2wOCUtwFJeiTwtWn5KoGwrEleURqNt6p9SXqXaHOx4IYpje2dwqhAGpVwXGmA' +
'V4cI8qFBvDvCLmhoihvJk0TB/2HAM2825RSsL/7aGyIU6M1v2HIOv+XxMktiEYNQ/LT9Hj6B18WEQgFLhXbbzaHEgB02gVY0h+4c' +
'n0uPf15Apj4IBCzbEDrT6uTQb9HAiUPxWwzHhRRbnaL/vorn8EooqKs9T6x9zPjanyFOaQxPG/zmH6C3B42AxEv2+M+X4QJdkmdB' +
'eJ5ewE91xmeeI0P+3vxt2c1ineIVK5/t3aeMi7DKC08EHY7ZSeLH7DRFQ0lDewrEAoezO/oK1IVL3gI/HgUi8w5e+g7+i5e+36WX' +
'PrHu2/30iTL/b3rqEw6pxt48nF0Pw2jKkzArju/3679vPxgfjseNYqf/H/TgJwb2e/ThJzv43l789smLX6/kxa938Lvw4ic36j8v' +
'L35iSYWA5wd68Cs2GvDU//+bA7ruwRYPdPm0q13QbbjJiyT0rZt8uPUmt/cXa9PpYN8rNiien/R99Vp/Lxi5oQvmjsLJKIuccoZy' +
'RPbeODp3ehFECyWnfNr9Xk+43zNX5KC8C4twXVzSbS3g0zg02HQvye9tu9sP+EQ5EcS/o25vX5+kTq/ttVrqcLaKB7dbsZ8F38TF' +
'+1j0S3hgjr+tHBBWLdwwCFNI3YP32kHxfv9IRAaGK83rFHz7utttqDEEgvza7s9Qo1Bw9i3YRU8piZBpHBXpYS3zRsMafH7VtNe3' +
'3BEcUGVR+W6+EA0/iGIANZm6yQvirR4Qq8ps8H641fOhgZlU+z40UYNt7gmN1/z2Yre4OjTex6KzQxPOG74Lb2sLwOz2HgmC3V5M' +
'woZ8vcruCwU4uV9Rrei/sOCqkN3FGaIGDYXGGFEKx/dNJLSyh7t1cIu/xVK7NXPh7uZzkfwtmjJpcRkRrVMKzMkYPuNzEhaIXBff' +
'DgtTCp5gpGfeSHAY6d4eFYNoxlcRAk/Keo/YPWXfQhlITN+gaTcM3rJhIZtiLOT5MjwDn3E/sxothHbAcGj45RAOKsuRjP4QkQDu' +
'yYY+/ZTJrkSkcxk2B4UudRjeoudBsQxgwBsRQfTq5KIZmVApnKnQETLv3H/RaC1qtN6mXPSDz3CuskAnwlJaoJRcbYE+fZVZk5ha' +
'7TaFJvADffl4XRCq/1xhDNDngTIN9H/k70HHucJfoUcLjhwN5zKLF/WWU6vAZBGpuFiyLUsqPd9ao6x7NFGKQqVR302Rar9f0qTa' +
'uYselVCjElpUQokKfd9dg4ri3BDvscRJ3VNKvQUtK9OnZ+4E5Lh1FD7odI5g1GjExwKvva61f8Od7r67vxvFVztup9/Ycfu7br+x' +
'c2X4kbsuVDhsu11dcCoKllav0yfVhnCnc9j4pN1q7LUPVMnC2nmJX0/XTnrtwL/Ibj38pNtoYKXNVcsVvj5sWjfyFyLsHYXl7A9W' +
'RROaaKSIJvXQWtVj2nCgzLPTcXt3PT0VfUrz09IBosB7BAWMSHtFDikYnMTyjDw2hyaPtCu+TQWuU6kClz86jL3/TtpvH1S121Tg' +
'CoHH93buwLFVk6IT65tvixh6v0UObEyTXJx5eCfccVvK/NmnyGN1/aXd5WNvWJPt93ZS32HT/COvSBQFcnWiscD07J4nHCrpWGWs' +
'oq6KeccJrxtia+uRrRZcmy92UW+QGPciW2kOGu+4rTt4F73BfDgb1UeMIkflKRS1ByFskOMTb1nmjeyByicP/xwVHjgUPipNSSn9' +
'EexTL6P9ICLmufFcSkTxd/dMCrLq7np+JnlUUgRSAwmzazonj4SqD/SzjCw34YuZ5/O6yHSEmlddY5Q1uJUXymP4IZRfh2YB1Ht8' +
'9ur0yZku+u1fQ/vosxP27V//Va003mrNRBoTVMSKxatUE6nwKI6WabE0aC1bYVBuplqDByPhRf/k8vLFFyeklahU1qhVQ+1NK6tJ' +
'lcBSoac89dWKUMOY9+uLF48/f33GTr988vLzyxdfnJX7UIpxmztACWo9t6cJfX46K6DFlAr7wJGhbGISfFJ1LotcxdEwLy8F0ctc' +
'RUioN0D2VYwy/+3f/CU7/cnnL84RzFtKsrNoWymauaDXagVPlmkmKJtb+vzxzZ+ym3/HLk8/p8O1sVfR40V+unGS3Cz+fLGA/kKq' +
'gKM1ACJobhnAv/7yf/xT9pqU4p5f3Pzp6xeX7NUJO7+4+csvX3x2ws5PLl6/eHqyeWBm/ZOLk1evX2xdFuXqHiHs2UN50Glo28eZ' +
'h6d/gqp1sx7UST87O316ckkKgF+cPbn5H9jr089osYoVzQE0Ns7q6enl45dnP/n89OSCnZ9dVLZUGMK//LpWepl/8Fyenbx8ffLZ' +
'Ld2zJrvbrL5Xa8aQjFNg3Db1rihybRGuH2fR0+JNDtdmWHn/HQrU76lrYhgoLML1uee/exYnL+iJK6h6PSoUMN7HgjqBHIg6WMJq' +
'zH/3NFdSlCXkkyQZO1ip2lGhROnU/+P/ys5ffElruQjXz+aZaFus4RMKrSoVpf+KGcwnVrdfXEDs89OLy7NXJ89PP6Mau2J56IHv' +
'vCpdczbcBAAaxUHHEalv2MFhi9jPEYpTsOKzhAzUaYmOJA5yHq4vp/GiLhx2CZtefcg3Lh8hvDmydgfV501qz78D1OqO2KHgOJc0' +
'Gw1mXa7baOo1/pvqNNo7J7Uaf5BGo9BmLJyI36s+o4mVfjeNxorZi107oV4eb8ERRNe6XMOsdOed+/6cps2I9fc/DQXkhowQ8je/' +
'vKkmH5J4l0UUpfQ+P6h4no0g4x7UuZ55s8ybf583ZR7zwEuV2cySYpl6bOJFUy+5l+s9m7qQH0yyUYyxaeIQFBn35whS+vXNr1hG' +
'WnNzL8pufjM/YunNPzMfriBhoEOFVHhSM+i94hZsYV4rfVWCgVu42MbbaC1uOl6bcXbGa3e0vG4Uvus2jSxWWwN+WsCAp6MZVAS9' +
'IL6X+/2yeB4ljrkkGLc0iw2xCCmTYlBWIOTFvMRzv2Pjf/1XeeOaVMgPZjmA+nOS4VXfCJW/AURWNZnwCJ5rpnhqqhvNS9Rt7UBA' +
'LSRrsaZJqls6hIbgU2kR5iUNPUJjvIASXkapBpzAo2vrDb48+/EJsA948vBjEXxXXScONlNw86skjNOCyuC5h3jk4AUhdPp5uBa+' +
'5qcIOi9iLLO6J6MeI9ix9/Ol0DvlM94gjb9ns+U6ZtM4AkNmyOB1NVmFiLrsQ41vCbZTEAYxOz999fT01etTKDKqwMwLbyLiEouu' +
'/Dga8wSmcmzkRT60BD0R1DqKYSge8RnbW4TrphfM4YGT0wXmUXbzdzGFJU7llPcIJPseJ0fr4AmHM5fd//HNr9Dlkof35dWPKFI8' +
'Rp152VJAnki2NgtHPAEHMNAhk7UW4fmLL7/6w1MoR9c6QX/c8vbbzf1x22v2RkG3OToYd5vj0X7nkHfb/cEAVo2q1vnJkz+8RJSR' +
'jxjk38GwtmgfHtakD7kaQbCaw3Kccdg+PARbEBEB+q1WixFPUFbtba/ay6u2S3UPt9c9zOt2S3Xbh7eOWdc+aFHtj97SmT2XxzNn' +
'Ru4Sp7IuQnkPSQNVhO8WTFmHjuWMrzxG2+LHkeBekjNnVB3FHoKFv7r58y9OX8qw1OdCzXQBV/znccATh2U8owYu/oC1D53DQ8bB' +
'+IfHWAosHbM5D2Md9bpOtVi71xgKjVOHFErRgNQpZVCtzeJFrNVQ53SqIn0M9asyxjjp8Gh+HiiW+IonZ2MChxqZACaxR33/UbpT' +
'/6Ngt7Hn8jUXPBItpSQ+kDRRNMSuc5BCXpLyF1FWn79pvyUnq2zIDg8tZiI6x2Y9ixMaRH2hkbEFotz0tPuoNmoaOfs6p1fIQUcy' +
'67CY1cnbK1Wz+jo0JtM6Eo67F/CzyOd0DEZe4gnGdWE2lcSfWtMF5gjhUGHN5ZGVOfaC4G/uekuU++Yb2dQDls/IJC9tDM+M95bK' +
'17A6Qp5otcnab4806x4eTXk6l8fXxEfuUWOlARhennBHMQQQbk39roaBvrEyrya46i+CoSqgrBoyPscTPLSf6l1pCh0nASWK6p0X' +
'wVCk2Q0QpTo0SxsQgn4qENGSnqE+KsyB6m6ahAi1Vz2D8vhv6dw+TqDdfSLYdVSN2sUf0ORFOqSKMGZ+Bp3veqeRs5TdmgOWMuEu' +
'VpMhnwV1jH7lzZa5yQTUmaQxtMgwbkAYoMNaC/2upFeuhpvOQp/Xmx2gzKviyJ8kfntQT7MkN9ci546t9bNnz57Zws484kGaJbJ5' +
'FXJQiFkSn/3xMeXixDyJA36S1cMGe4BgE5uCZCEOBYXIEj3X8c+nrLU+IDPSR6xOKQ8ewGT7j1lr3W512oBRefKR7v1Tc+TG8ajX' +
'8KhgXfzEd7NYrmB70CjwP9Rq9RqllYoDXvfmcOlCh8Jh2dqwcpvzxJ96xNrRu1drwe92bZS4k3jljvyRSywsye+RRdo1R6EHBnPr' +
'ehZ7gbTkL7bXamvj9DyrM6g5ehDlbIq6IhahIrOLzMODQVVer+Ywc97Fo1xRBRG+asJMv5gFLKD2/zD3ts2RI+mB2Pf+FdnT3q0q' +
'ElUsoF5IFps9wenmzLQ03eSSPauVWoxTFpBVhSYKqAFQ7Cr2tEIXZ8sR9vn2zpLtsC3HaqUIbcxGKO7DyA6dPviD+E/0B25/gv08' +
'T2YiE0CR7JlZSRO7TRSQSOTLk8/7yxfHJy+Pzp6d1DQYdundo/PnX9Q9hmkY6zFo0DYgadva2mro4TSGvW7fdDFSa7pdgL28Vdnq' +
'LxIeNC/FGs2mEbhr4jZT2J86hL9zfvKyg8SziTmbzvMk5VMB/iVIVi7FmvLLAL5tFEn2rtghhf+yj3X3bMSuqllui4yM2OjArjEE' +
'KjcwpOI4CxxBg7RGlBUjcmjYGYJ/OFlLHFKt8PMeeC8/FUGYIzedRUkOvAmbiGuWSB7dYalYZlgxIWE+T8P5OAEexk9vvglC4p7E' +
'KhdpjHySn7STxQhDkSBOCP4vUugeZOgsGaci8yFQz0FOaS7SKcXoJHPguAMR0VCIPWfgiw9xTYwHCbHkMEQqeBUkFebpKc6FtArQ' +
'0mEE0/oAjyPM4Ka2vzGOeCDaAc9mGAQWRiJrXwH4wd4VlB5fg6yfmAmqE2aUeQpud9R7CAcPrVuvYQwXm+6jRGrqVEp1gFFtgYxD' +
'jNFrhdRJj7YP5ewONvTwYRKxqUFRKnpoAbLrhsFDU/irxsqaxi9M7cG2jTHKh8niTLzlafAqyXn0tPRmzcM7OzoCfPyM5ypM8gHT' +
'52bzBsOcNoj9IJW/AMB8mmyW/K1GmxQIH7YDVJU4jDNt3iQhqnCdkw+rNaNrYEU2rrcp4cMfRulR18dyEfBcfJ7MxZnwQde1qatK' +
'w2arKpMkwdLPv+BjEaHRAQ+zxvf+JSwH/O0o/g7lHfP3iLK0NK3WBpTemoCGpDbKKGWrVz5/fv7q5s/Onj89Yc+OGWQkPjs6V0Ga' +
'KJnYepUzMQ3B6QjFXFQh54KBigQ0GjwV0SzZkXgvEOzVybOTc5ZkEg1n0MMESthgih78RBOceKEXUOdAiKqYLkWGEgxnC5FlCUf1' +
'SZjOeQqInUTl+SIFjPrVMiRhggxFO6QjQjID+f4gMtZh/s23QThFzC5VNoSuUTPSYUcYThpCzVMYkVMoTW6+kZqbMCCpvFACQQfN' +
'05PzV2yHL0LQ3ezMQvDcWQO+5ikW4eEgRl+KmGXCT0VOJAe0LjQMQlmZMHVLSGJSkS0SgE+gGqTdvRIpFfnxQyRi1AOOAjyGeJoj' +
'xYl4nGDJvjyENYSu5H5RmkgdV3rFQXWGs0qKFb3iuJ2J3ssKdfqcJomUR1OkmUWOgjZosuRqNByQAw3uxqY+M+CbZx0KxijC1dNC' +
'PEEH5rQTBmCpYSMsYvu+bkiIK2etdwbeLI9kpphm4Awrgozs58tFJtK8mQof4n0h56h2gE6Fj4QwFX4nrMqpxlJYy+SwCTgWy2Qq' +
'DgsddqkFFkNYmdmiCnxy9jq8UJ7b6qvvdHfw9ICNU8EvDVMHPjWbocgpX3ckbGNBiBiiZxrs/QGbUW1ferXwRp4A94r13BsIyA2n' +
'AZQTEg5w//J50HAaILI2nAbJqvICEJa89PRNT96VSrVGIbXCTfQYDo6ga0ho1rioWyAaTp1Ah3ZffApLonmJVPivLy/YQ8nHAiSp' +
'O4eYBAsnDDcO5RPTsEC7T6O4ZGEswaF4ZvRtdaUeHlhb0qGVly3lLyxPIDdCEn0bno2jg+9JFC4RKmAUjsgzSBgA+s23aehj5Q+F' +
'VRWjmTExf4AJK/BUYEBWhhiXzxG55Qk0gj6hNYgB2ZTn+CZUupgmGWgBoYv85teACxVejRMWhVdp0vZ5uOJge8QvEFMOJjdhfKbA' +
'NgVeDzBdGyHtHcDZCm3BxzehoBfhNLViO9T3apCRelRgo3ILWg56Xk2fkQpfek3X4wnVfwdD408mTXVWnxyyrlQcfczeFWePLwDb' +
'4oACEQF2B+CnQ2rcAGwDt/TxgBsFl6jzRI2MvqG9hC0Q6opTbmZvUePdlA6HVvQyTt7GNQitkyWQLKkOWytkRfjaSJ6FfbWq60fI' +
'KQyo9kzdAkViyv31iKkiK9Ustcahwff1fkkcULek1GvLVi8Cn4lZ1P47doTkEAsxKa6kkOkaYNOCYSaXDdLwqS+pU40V7tUcJOIB' +
'x5BwDoOo/+xvfvHn/23xXbDYqANCpf5oHPwDP75pin9mf0p2Dl+6ZZqVbn7+LTsiDEPcBI335lc3f53otwEEG1VdpNwyAOcmKCQV' +
'ssyLqhSY2kTxRBIjUCZN1B6YM4MSAqqrDbyw9lRnAV+PWMNrB+E0zEEdlcT5zLqzFjwdoSQi0hCcdWfJMrXfCeMl2C/1LV3hu0Y1' +
'ctvoWlV9iVyaz/O5dNmuQXu3cRySz2lhFpnioHKHjVvWqjXHNm7ptlibNXn5ZoE58Iv5HIQ7CmdUYYrBIlxBjOxHT37zi1/9v+zF' +
'8Zf1soUO5pO7rZgeC0zxC9t1XwizfC5y/tGTlyKeQS4XSUp4GAe8w36yRDi8SvybX6tELIZLWkOar5Il2m9RWCAhIk5A2HE0Z00c' +
'sE+yDZdph4yOgGDWChlCyRXGRGk6h7fO5ykONkPxiGfqs1IIc0oiVkcPpXFyD2EFBBFTxLHGdhu1o6ppFoAZGLYIC4pAsCUeSiJW' +
'QHnIJxOjCK5/NEOUKQvCDy7mZQG56Pv2hbPDZuta5MnioyePswWPK4+AJTU7YIRCiyz75LIoqYV9Gy1MMKXf/OJX/zuDKdhtyIBD' +
'DX7+X7ABeVGiOA5+4bhg0mMchmcNpFE/YhlTjLYaXFnNQJOfKNh27Pst9N//kz9vmF+yY5LZrUApPT5NTG2xIy1z1OjEK0+PkTtW' +
'sUKlfLPkH0oaF6RdoBQ1tT86G+0pqRP0vLHlNkPTik5ke585yYOClj5I0pXBqzRJcCYTq/z+fRXrQ2MS6ZVIn86Efwnromf4MVFa' +
'OjTG+YyNwymVLQ390og1tJol49FVUjr9dXNuGEfaqkMDR6hMec9Q+SV3tWCgx8mqSHJJ0wS5uQj9SVYtaGQFZJSplZRPlMeL1qUE' +
'ohAwtPBiyiw1CpZAMEDxV+Jac2Ec3ueScclQ0Y+on5gEn9/8bcrnFZHhfB371nRvoadzyMZVQ1Jv01F0UDpWHG91hTW1g84VwVNv' +
'n6bJPMwERH4l0ZVo2vqSicj9WbNR1jJBMUKqDyXyWQI1GkEZBXyKgNJbGUgEDakybb9aL0SDmGrIggbD33mTJXGDyTA8iKcflS0u' +
'7xgJRSNcEqU6GXRLVaSKkhimhRslAYfUXyO1QNqlusXetxBQO/lMxBvWFEZIDrqlVoGZTzLoJJc1Zo2gQ4NvtVg+g+x9wIEdp2mS' +
'gjc2LGHoJw2DhI3Xz1FXIoeo3q9SxwTcytfPg9eJ9HtMCkkHF+oWeiqTVIM5Anog1HhxYGRcTFobRMyi7oiSkRLJ7zuMaCzcoStV' +
'tzORpbCkIwFLOnRVlLnV7gTy2Ut0KCD3AZaQftlyMIBv6F9FP5oi4Fvqh8OUFEIPil8gGkhZCN9QP4oeLbE4MSW4ok0J644M0bhU' +
'BEX9rT+aGFYq8cuOLcRoRQoWXScD4vnx2U+fPzs5G6GLrWA5n49vvpmrYSmOFHQmHNW30jwJWMpC5Ep1I5hYAUuSMl50Yg4iKNBf' +
'05RlSakLupNCz3vzS8oJqKDtTTLOavCZrnJTRWt6fW1gNUGVlVAfsXsG75fgP5vF4YfWlhY1a9SwyihGG0vC1VMAForfSFvF2Sth' +
'Ux5FTZh6GXmQgrgMBOptdewPtKKhg9Jcs5wfdWfL4K5RO7YzSVJ0bgLB8SoBG/DNX0o6ePPr2A+5Fi3UIsrfAZJEqa9zUEnGBEFQ' +
'WbGnNva7qq9YhZ7QDn0cBodU+sBPAvHl2XNg1pMY8jYY/NuPca9va4gNWi0NJffD75uaBwYsEnoEbN9i76zqvRvwpcaTck81tjRx' +
'knpmYCa7MrCJp1TjAlvZWEo9r8VVd2IsDcjGvGpxVWk9jLnVnbOaQbXKp0jLW/IU6mtzayrn4L64VdWkvqjX3J28jTPy+jBoleZJ' +
'SSyohI34YBE7JWN4WWqobTNiRXW6D3egKPkRwMLe6kXx4x/X+RtsuK3dEBDdYoDgIX0NIobKAunH5DlQxGqwkXGHojI0v2kPUgbA' +
'AGKGK62slkuOyuqWXb9S797DhzUjaVYCR4xYj1I0yfPgolU6DPZ/I7s7mkm5PyPqBDpU0oaODgk5O2aUeHejM1CHnWgfINMBA43T' +
'/Fp59GiH6UUaxn644BE58KRlDx6w4IpIkAQCxiJy2Uevn6b2IVJW8TxNfHip7EvElCqrVZFevowhmSSeEXIIqj0p3w2qF+oMfR/A' +
'1n7PsjNwT6BLyz/IOEXm44IHxyg4VoWzRgFLqEsxQKFhmBjskUPXry/F+qLVYvoaTJmGfVDfr5yFx3AUisdoHZXPitdLI6UXSuFH' +
'zwMZPKWemeFDzwPq7G5noA9yB/ohHYKUMVTrZ34QVGy6jFVW0cxAX0Emrc34xYpBkzZB0I6X/IxmPP0EhT1rDYrRqgYaFkaGJ7oq' +
'MteqBpv5MytgeNMsJIq+Ba3VzANroZX8suCdWyeiW9wyk+xtqya0LXtbxCD+EJFqv00PrRciXn4aQY6s29yzVKvflrfXzhZ7KkU2' +
'0LZr2QAVVEokhAQYPg+XhnNoSa8Pq35+8y0q82d8DoQiEIskzMhbFcXIdKcIhoRYnWnKSVAzjPAPVGHYA+hKZJkoJESkh0jnipAz' +
'Nk/AuJay45evzo4/+/IYhowqOJ7znRlINosUY9k67BxmlIoAeolmPHUYx+z2q3AuPWWXKVdaTXQXEHFeVIprWvLMJPTJ+G+KtRi2' +
'pJ2+qgRRrvQzemWt5ZsNKjPd9T+L0sz0tVHqLyUZgdojxPoehthgiQA/jFYMU0ygZoz+AptvZYL4EIFJc213CE63i0r1ip06keme' +
'QtImccOqCx9sEuIt360aqaQkHt0CXTjFf3HI+mEVqi1r/SxRs/UdweeHAJ4fBnTkLLW7EEnJS2SyMUHArQois/DcB3kcSc5hk6cQ' +
'Mpwmz1AMiQ6x+tVRxLzQgtjN64yVts7ElimUTc3R+RuqHzuo6GGsFh6MZ2OvKp6t5qWi3yLNSm0npendNkazeN4DY8pmYIXZsfZT' +
'Ux3oPUKuX26QgXYs71Jjo/V7lpepsaU2y4EpA2rrEVdyIRSTNfbByAFXWoyXdVkTwISGgrEyPy4lD/Kw8cCUwslSvU3d6ind7V0O' +
'8jLa9skGV/6GhZ2RXyEHxMM7dJkl9XRSIDSwv6AjJ+3QgamIsrZIdyhNQneaAmjWyRLEdyO7hlLjJ7KKkGJ1QE8LGTNbI8anSVrR' +
'4ReuWyZr2GE1mnyK+kfXSG1P4OQPLuteac4SnLaAcQqzDIwSxMahVmHOU59rTq5jRthKpGmwBbZi0Eb7hs69huOqKtYNHLnBTQ8x' +
'8ym5JDYtrb5logUkK9Nr3bOgEbWsq2a0CFdQ6yPi63tUNNqvFMroO0PHxRyxdp0IsyIE1oxAJ/yDN8ssDyfrtk+DUOVzvk91Ifee' +
'1YXKtZh+4MpLRXGFYkVvr1W0CFfjZLWh6Macr1QREZpltxtczVibeVCypX3r6mx4/IOvhgELj1zP3fXEbeVW3J6z23c6g1a52oVV' +
'qmLPrFUyqalWM6xUq7mzcBQtNJt573Txp26pngcUiKq8sDDbY00RowAI1OjQBTP29kplX/oD2VsHewMmw6xrsvGoyPMw5bKIiVFp' +
'KhKT/MAcULdUoqS8roPby9+o/Ri07lHIBF/b7zrDPiz5YKAKDu05Xs/pD53O/qDVMjfOLldSA16V9WEdPs9vq4m1v6GMjdkF1JIy' +
'XvGweFSxTYOaV6xqOrDIdCDuqKfzdhbmAmtziVGcQH2rStd1hVW8Sg0V46VITEUcvJPbSFOt7Nf+/ffL7fadwZ7j9rtOZ9erbtlu' +
'q2V9H4SxygZYK67gD8rfsC7bL5Xqqila1u2Luf2RMMvf1YOl6w0cr79Puex7g9qqTG7f6Xk4nbpqT/o4eLLWknlg9vUR75gekO82' +
'HsYxzwSsLx3Hbs3r0O42kAXog7phdPS7lffvCXv2HtwBesr9zjoH1inwSshqoFbJw10d1kyUhNXbptrb+FYnuZTFrSD/82Sfv6+0' +
'APP+Oz1LKJVkIeOvUoU89wFtq4HjDwWRQBZw8UyqRCRkM5hQ2ba7iMdXKcuupo7+QQUoit/hfGog94fhfJGkOY9zs/JZcdfqGrwE' +
'TMJgFJkb9jcNrjwl7551zuwT9ajLu8LTwEWpue2lKRUkBDm1jeF0I/y3zaPIms08m74zy+SVSWallN9et2ttYLl6Wt8CKVWm7B4F' +
'yeDEYgkvxdJmeehfrg+IB4KKW1XexZw668rSlffiLetGyahmj7keA9hRixLOeRwulhHquOqKgOkCYXfgmE3FwRDCFut337dSmd0j' +
'CCnvKrjZRN7uUHcwnkx8fQpvxfiDQcv+DtY0K3/HrnzomUzH7QXJSASSeULBseIeBcWwma4oVjD2DfWovqyYfG1jLTDiLz9iUGsM' +
'ikhBqbGPGFYVQ8/3w49AU2Am8pPJ/czKYTPviUo9/Hhn5hlPFk9OIdmdSu3XAXdzklAhvUaczNF4PxaxmIR+iPkBKah5QRL0krLw' +
'gTt64YKn7Q1GcMUzaXtJMKEf5hMEawcl0CPXvJtvKGSD8cXNtxnjtseXTDUIsvoiCQRme0sh9iQX8wUk3oMUIto+5PNQJuTjtvqE' +
'QVbKORmT0Pc57TzeWdQWFpO8WXZb8bHCufuOVgu+3lAKrOwfr1/5KrU3+idnDBISwT59VBN7APw/IJ2iA6AYH7EUVFZxtK4AjZ8s' +
'Qo5VliMOHaoO6muHVYY3zzQghlfi8KNFEoX5hkptps//bZXajKEv1vcqpPabX/zZ/8ienpw+h5Trz39Gl+3j9tOTL45uK7JWfAlQ' +
'1L0+BeEHYHc8Pfrsy+PnlK3++Oz5p8+fHp2xL55/cnx2dPPf3/y7k/t9tq6O26fHTz//IWq4IVIp0NfTZZpSvg+Kmsccd1FECbNN' +
'ndKLbNoEKJDVZqyEgzqYYZ5NSQU5lxm8qWjHITOKdxCFaFArO+UI/KqPooAEfdnGGAo8ijLvdylwgvKu68yZVa/NhcPCYGVEYinf' +
'sIXUeFPYj/afW0jN+KJTmPt1dQg5ulsoAm2f0tOOO7DJSBbovrptEQQ9RwyEMcbVYIbA16BAHdWDkU4fZ6TuW4vzWEVFMTmvkkcQ' +
'RF5h7NjGsCsddWVHPxX/qvPN51YkWSVdi/X6OLVfxvqTxcvkY6fCfkB1fPMN4nGy80tsrpKxQs14P8y4jlSUNvLGg5JnnLmypq+b' +
'MHzdrGxTdcSo8WCz613DTil7Wy92LFkpeM0OXTMj1qyFOT/+Ugb+YTEBM2TNCoozDHbSeXF8vwTm5Tz/hp84nEOrdOQGVfX5LHmr' +
'DcAUY6FChwrUlAq/KFpTnPdbqgRgWvpKiFWrJuzqlk6M79U2tBsBWbpHKyApG5tRXqdARkZhikHMQGQEgzDDUmZ8O4DyQJi9DbFt' +
'oF1dv0pNTPlVShjiq7QGSxbR3oYZ7SdnyFhgKo9lHIhJGOtwd4bxPtSi+VXq6Ih1GADUlwSBlLm7Q7DQo9BBP5AaPOPp5Yg1Hrld' +
't+dOGkaUCzz9gprrSmZY2Qyksy/ElYhG8qOdp8bNzgsNfWjkrEQkqclbsePYvrwcyJhIQi8FAxpmRewsqXJNBTRoQD568iVmHhon' +
'uYwwQc4K/Ig0m9UWoKTjFCEt5mMeroiXhXMSJjFn4XTJI8wg/dAMQKRjAoS5cUoxDoADCD7gfI8oW3W5okiloAhmOf7JGcRrmwMy' +
'OPSC7a+w+8jjd5jk4QEP33zLOHntpmVG3SxdUpuwCymRysglaVwtKpYZtXHROlRsC5GrZOwz+YAsw1hJ8znItFc8akoWRwURSnYH' +
'siKqFiUU91ORgmuIKljisCGkIq1gMrvgSZER2ZgOuOyavAQ8kuxE0Uq7barNBVyuirjYlufvSvowy6xUozXKllrJa9Vl+ivNx3Q5' +
'lhlQvpelWUaxA5tBX0Eb5+uu4UssP3OLm5VsYeU5KaVnUeZrTXv0O7hzRhNc/59ingO0UIt5kbsAt4RelAcOQDUXVNCD2/k6rCNA' +
'UbRpKELMfplgFjbKpkC7xqewV0ueQVSuyDqba1eYSOBpGuL3SKKFMf7Tn/wNvVp2p8I9+Wdxp1JRk3JDHQaJp3RxZaB+In0JJYVA' +
'OPgdSuzf+KH9rN7pNXqJS5/EEGcYYo2BtNjRJvJQQUcAvcABwRXxYq0Oe2V6WNIRmkx2+S5vlGqh0ImAPGaHhbNRUDhTGa5lAflf' +
'vSK/RXCWGf0wvt+KnlbWn4JWNerBaaoU/CqE1cRZX39NomE5tXcJHalmOqV38dyr78UrdePZ/cjw2FIGRj0tI1i2wiIZcbJ1vhhG' +
'YgUr0ZPq+z4QWpPhjc7kwYe53lBzGQWtPKHu52GjM3lr/6e7fAb1UO/nwreBPd/o7KnO2KfgsAznBN2XeVI6Zh304Ya0BZyhojkW' +
'ORO2/3L5dFUFB0mUszASMmsvZdrXckPLwJXFcSye16HF316Y5geEaG4Mz7QQGmXyp9mX2UAkIjCoGJO7mXkwbkdbv70wz3+JAM87' +
'QzdNf83NPGLh2mh7K1c8s2zfT826FUVydGaSh4onr2TkMfK26Gw5dbzwba6Gmh+ucRHsNMqfaLCTcRoCVmMLCLNeJHRYISrvIZZt' +
'Uty/7MiIK0B5hjIqmdJLHXtZcie3mEzlSXqXeN8oO8h+VxG/seG7t+sDKi9sEvlveWOT+F955ba45ALEjTqoGhm8e1CBQsgfh/lb' +
'DK601oaCcSdXmt9d8GmydCpSXbkCJWONWutKxZ7iyJokGcSKgpZRwpnB4L5/YIRE1xCZWrxXoThXQB1CH8xMr+6mKxYo0aa2Krv8' +
'ISX9pA6nVj+DdEcRsiCJhUk6EV+UFQP4A5DGU/hVY2JjwsgEZEvo2vCGMkXpYGqZLuZX4ZTnCSDlcDFOeIqyas3tzts0zMUrsZLZ' +
'FW9t0oR5SzwJM61jGsprRMUHm1qVKAvDbW5GFQ60vh2KHT1N5pDNEbKiw9YdyGUuVzWAhICykGP5gLaqR/beGlHJmaBRwKh8WXRI' +
'lT/NT9Cde4OYYTSuLyG/iZjBWEol4VU51kshFkjbCl6quFUoJGqw973x9g+AsT8AV38Ilv4g/Fyxmh1Y2pqibGJ5m+rq1Oovj5MV' +
'fLdcsbaeDFQ8uR+8NwsFAgaBhNRwVkZKk0zcezYqjGF0R9a9GpXqYDlMFSYc2ZCiIjBGpWgPh1F0xMiOLnHA/JSNTL2XDEMa2TyV' +
'o3wDlPv7qMYl3mG+4ds+Kju7A58ogWhUysXjqAfE144qnK5uIHOVjarpy4zuIQ3bqJSWDXTzxlaNKpvnsKzYtVFpF0F0rPjuHzyg' +
'witUQEVXTWFXsNmA1nXmgxGQVj+iME8j4wHErqZiAj85xCgYgdLVErwbHkAEANaOqS/AS4V10UKwIWrelMV+m1U0/vXEKv9QRUJx' +
'/w/L/7HTo6cnr44ZFj1kzS9E0hqxiK+TZc4icBHEop1XovomFiBEsZCz9OaXizDgI6U1bj9hv3Py2dEZa37KM5HtfJJk2c5TgLed' +
'06vTFvCGcyYdEFOHqiqAj02E7BVVdVgkSx/E+kmi0mp12KslJILjEVvwZSYrNmD8TcpiDOPJeMQdFkCQMhlD52DWSZm3ggIWVD50' +
'wjOoBJQthA9dzXmYUbHRcE41QBepyDCFWCCgpGPWhjPCM0ghnGU3/zdwQcgTkSNUevPrOZVrjP/xH5gLM+Exj2RNUj7NgF2ERLGh' +
'z+cMqoFiUdNMQElhqC0B5Udp2SATu1jlKW9fua0R5SXJYr7IZkmObBq8WKQ3iaU/U44ZSiDtWzJNoQKHzHAFOhHu50Wx0HHg3TM8' +
'h1qWw3Mg65paNsjHmyz9pLR+LEpiyMXC2TXYmzC9VsozKpXIGo/k6+M8fiddH9Gtcc5XzTucGp0rnjbb8k5bmsdk8M02291brFpl' +
'n1aZJQ5WGWCZU/lGXV5EsDlgY4QtBx+NcbDE/sMBFBKsIDFqIgUD2itHQuxKWeP4m2XAIVg+VzCKyeZact74JTii4zx2Hs2St3ni' +
'PJongZiFcW7F41Qdc+ciXuoMLuwRQMGYp075Pg257knAw2gNS373d0Zxkjc7ULwsWeYt+lWkk7G/fUdbPZ47PitfwYXY5CK+awRK' +
'2DFKA8+MUSLPXU+6XrOu5YBfdmgdbnRTttxA+/V+/0On3ye//3J4UMU9uhQ0Y00lD/NIbApykD7Q9whpkHOXx2O0Zzq/A9oKk/jd' +
'fYJ89g3T8+5ixe70mN7tditfYnAJ2OiHjCSQfXdAAntnAkbpWfFx28dfd5TNoe5dHltu7jTOPKEVMHyk+8PFh/q3y8CYYU3AiI5Y' +
'6g9apbnf4lHdr3hUb/baLjyWAbtMo2TMo00RPL2esw/RU633VnNmQmZdgFOp9TRN3t4LuMzAugG5NZSWdr8S07b5k535BmdsOS23' +
'39rw8iLJ3hVRML2uHdcmB1zajw1dzcPgHUx55FpxNeVmYAh6V/b4qEK7joIckWRHw9I3RRSFiyzMNoylFGvWtWPNdiuDuuLR7dFV' +
'xuFLAh7dFY/rQhXQjQG5e3utO8MM74jGlRi7DsXeHT5amswtobCqyeZg2HsHmtrxBOUQMc+MmMQfHxhpOrg91NSYSCnYtBRN47l1' +
'R8BAmbkohaVhBBq8tSGuWs1qD4NoStEhpZga66gNTXoC3wVsFPqJAdke+EfhoYOp9Pq3j51WoITujRiYImYL0b8RuApROdVYre8b' +
'unIboh9+OKJXM8wuw8WGKfZLU9y7ZYaePcO7Ilxu82L7blQrEDyf5Xou1TB0O7quxOKxurjj/v34vEENvd5z+l1n2HU6ewW9DiaT' +
'vRJTVscVVQKwNx3V22KESA6TyhujDCRUGwG7HQiLpgRpNDFzcI2DY2h5FMnyNB9WcLhhiKUNq/SwVZrmyqgRekV6iWT8Rvh5A4oG' +
'XkHRq/cH9eV28IFplh8H0gPld4VR8GBRFBPVwk2RcFTnuKzzZLkwcqP+IF4xyqFxhJ4+zQV65JUcQkqufXIXivlw9Bc0N8eROTXt' +
'+etyBDyKKC3m11+rlda3HloLrm+rFPly7up+3cDQRaQoofjPPUJdwd2s3adaVQv13VKP2gLYSmVqHkU1danvWqFXScANUMTqkKpI' +
'lFn/IYBj8+kyin5f8LSJ/h1tBJFGV/qETUX+AupX4UO3qAzvVRpjW/qC0QoGVkYHtpaDdG9Qn6NO/VZCEk1jkk8jwWNQZxq1QgWU' +
'i0frAqorBA/ADobFLgUPWtigFH3TwAFoP3RQuGVGH228UdQpwZ8tiZDgfbzR+Wop0vU5WufA57oDr6JMor6ft1he/vKnR+fH542i' +
'Ima6zGbmp+F38WX4pT/sQXzAMpvd48Nei+Ve+dOfnJybXwZ9hvyyoeEovg2/Wtiq3NErcMswgjtAufYmAaMrewq7vJzLXMbkjaG1' +
'fqXclA3Q+zartKOqxdxmKY8vweeWKjvyGI3DBEY2tMDMPnn2b148Pz9/fvLyHPLzPmBUQqRxGUYROJWBgc5PRo1/+j/+/L/+/c+h' +
'IiA4pYwaL3gumNvtQvk2yGwp28J/04RHwLeA4QMy6qIsQf6g1PdihjDjqL5/84v/7R+szk85JM3EJJeZYC64u6ruqXMHSRV1PrA7' +
'l0pJ9FvEgf/F38C7smfyu9eKzx550mLn2HPP6HkPOn5wYdlGX5Bywgg6E6sCqQJGxci3VUdqMbKi+gxg0XkHjAKIPDUWUmbUORrn' +
'ArQx6YfgmBlF2ajrMFo1uFJThGvpLjUCu7WMsTEIwDumxjFic5UYSo9I+Vq1mL4sk5h5CXOS4aq6CmbonfwklG1Th+whli+yPe/m' +
'uG5FV3VxegZ02lUp5pkRm4eaokP2sJjR63lWVMyQqbbBCf0Fz2cdYEPnWQf222Fz2bSotafnXgpEldMixA9fRM8rMAAXtbA+qoRj' +
'YQAWfMJPKpFw8hEVcKsrR1YuRoaqMBnTpYYA9TK3ZU8EuNDVP/4VxnjBrLdZY0c+hymjRzqU9qp9qaZYmXTsfJOEMZmx39cciKMg' +
'aKIbtxUBam6vw+ZZUYW5rsKwudmVYszGQ6MsMzhdYrf24+LQZXTqFFiEwQWQiCoc2y6P89dUXahJF1SbcZs1Y7h0Ndanp08O1dLq' +
'k2x+z0oofdfZrLMPkpezycq27Efbh8U2burkw1JGf2jGRCtfYuM3v/gP/5nB0qJT/XK+SNGcWIb2GiC8R6bDhypYCz2A7lrPmo2W' +
'jl3AB5zyWGBh6ocW4soaEicjGH+CmO2OVA4M2+lcDrqjA7pfitsFp47inUqEmT7uSm8LMeuwpM/Pz2/+l+NzKOj5+cnvHNP5NELs' +
'DcRbDaqX4eS6c6U5/0i+jLCEv+0Ic0wD8eLk+NnROfvp8yMMmT9ip0dnr56fwUjO/hvmOvv7NSHod31xJqJFzQf/6f/6M6hXekIs' +
'S9EvrpjaNUuwhnXURRXSe25Yam2YVqU2DujJhi1LP2DL/v3/xF6dnLIB++yLk0+OvmDPjtj58Yujl0eshNZhy2LMg1BTJNKKOjRz' +
'5pSyj5WMRhhleJrEOZTs85fzZcTnTDOEeRJwPH9fLcVcOV2KOXP/8R/YlIOT5uPxE7fb7XSRw4ODBwk7Nmd3gAWUcGesB2ixdWoE' +
'pdrpkyXqoyc+T2XV43/6k7+RwFyQnPqtTtVW04lVQHtvRzzbu810xlNdSqj8wB6VM0OTCnzcgn4gNzwPPkNga9bJfxs8FljTXZna' +
'IfBbbW3WEf2eiPxkLtBvaBOzqkOiV5231PwZuGOW+DRwEgKxq6lLNAj/EpWAp8CREklkjw+ZizVzZKuxyCj+1n6OgNO0yBdR18cM' +
'pQRAxupxFE5EHs6FoRZStzrpMs7YE8mx2VTAmIpVtxwZApyMniE4Faige/SyIKcCvQOpyNOEwvExj+t3I849sKQo7JTEYfw9ymI0' +
'sIOGWU0CZV/stq7+j+JJKg86eiiaO6lU1cAmB/+K6lBgANXVfdB7clVG4ahZb8hnt6BwZWW5NYNS/RmtZFD6D/+WnZ4dnx+/fHUM' +
'tPKTk6Pz9k+fv3x2dP6wlFbJGgKYSiq1k0M/IWpsZ9MYP9nuldA0efD8/6f/5lcgmon5LYTlXt/8939f/uYZAs85v1ymHD+5KQQF' +
'ggLIo4z80dFbRDzcMKIyy6DsPRUe4S/+hp0eg0bjuMQmGBRkc7ab5ErBSFk9VHzyAxyvsSfpxvth/HOVc/637JMCnh6yI8hprSIt' +
'wDcMyTROWUZHvK+jIfltvnXoWFejChoHioqdkQCs/JhLvuGa1hEWhfrKhtcnElH1feCkC2pS8wGjiw8+34p50x87+C2f+qdQHBKV' +
'd6WDTsoxi2v9bof7P/1p+aAdoccdKK0CEVDWNEo+vmTjJBZYujnNOVZIDalEKjTsfN8jXx0JaTLlWS4GwqMcA82kHpA1QVXNUz/Z' +
'mXAfHC2pBSjzllN+wNBTElKvRQIy3aQ6aUPre475n/7ib6whnwAPKzNspCJI0DW60P3hDLACzs1fMkjxGObcKTwhOXhAomc1j8Hr' +
'8idLDI8SsT9D5+lFmMFhfDx+cn7yxaujh9AdhG+jtldEYkT6e6iYrTSkbCG+WooYam9z9I/9vhP+2/9oTfhcLGE88c3fXgljejEn' +
'V0iYTJ6gEzCy96BbxVYRFNrjlGAk4OwqDPj3Bp//85f/9e9/Xt0OBSRQUzfzlxKOdB6PfAnhhuA5PIFACjFC4BbwJtyFIu5ZLmlc' +
'smTc52MMNaQSgAm0Oz4/PX76/OgLaNP5vlTmf/1/IJP/8ctnzx061w/vIeZqC365u9Mvv/iOhEojYAwJ2kh0bD5YocVzARkFDEZY' +
'FpQvI+OCe4SoWMnUAf3AkFj7UQWVqwFsoCDEQX53eovzvoNmw5LfqxNSAJVYWXB0OVvGFQKtFdzBSRpOMZtLYbhWb8HAKh1VmATk' +
'/3HtdFew2dG6mc9CCJpOpwgGWVEMQ9NxIP+ScmORYqbqYxJ9h0yWson7j78Go4ZZeEIODeKNX+isTWg827DpEV9jXhSQxrS02DEB' +
'qognLQGGghgVuFliGXTfdQWjUgQUWdGNolQMF2zECzhf8tdeJNESqnZrg6lmY05hCEcyU6602sEtmUeyIUPvSg0LPSA2Bj2AqQiE' +
'35/k8T2T+MnWNjcynSVZDqB+oJ/r7K/6k8WzmiSA+pFtZLRVZlbLH0KJYS6ThZ7kR+o40LvDNuqNka+enypDZEOSEXbCKnSjoBll' +
'WnF6/MXROXt6cv7q6ByIBFpXgX9SlAGlIxGJDiYXwzI+L6kebJRbxsGbv2R5wkeqB3jtq6UMksbwFskMJEuWQADaRMC/FE9Lw/9P' +
'f8osrgl5IW5yS8BCLTPqPONhihyHSCl4F36TxBQkarR/+x/Z+XIcLjF0GSn9x+xYBjQkjOdpOF5iToE55Jie8xELeAy9AVmnwIY5' +
'my8hbAxMzLQVesA//y/sqWTfYFqSg5uEMAdi3IhnQ1ZIRoMQ5oEJpAKcSjE5WdppgOW0imgBCZ3Ayb4d0VKT8ksGni36qcWzi5nh' +
'XqTVVI5yIShjxEONEQ9qUDV851ZMjaol6X9gFA4tm4bRHS4j+7C8/vpraW+lEmtw7/VihrYn45cyQLkFVjUpPbUcqf6LPAAoTkWB' +
'tswqfzxllk2ioAUNSnyEzJFRfP9HzMMl6pppBNDPIlzcR1ij//JwofGdHknpsSWgjZ/85hf/8y/Zs+dPj9jpGRgdzs+PzkCPDp4h' +
'lCxjhintUDk9Tp/Y6QckOnltTmWHeawNCskfqcfS1nhxYM0sIdiCdQMogZ/mXNCfaspRgQZt8Bq5mAOrMhx28+MfU9sW9toBV+s0' +
'/0RMklQ083DhyKfFmzp7A7SXb5l4Nw8X5cwI9XS0olpW7iWgUNa+I00+5rnIdhTm2wGc0KrVEHzBs/x3wSOBIpE3pMeTR/myOGno' +
'xYBwrFSBl+yJ1Z+hO65jRb7+uoZRoV1pSd7TMEVr95VL1ja/IgmaOYvLgwfvHbaHqftqtDZpOJ2K9FyShDu4Q9Wq/m0De5W7rcVh' +
'oPSdokuGXhhq/xQfSKzw5BDdcG5l5OqQmvz2nXhNjqJVWmDDzca13SYK6KsuJwSPo9Xgy8Uda6lb1bxqLKTVYWUV7SFrt6PSgK0P' +
'3rIe9SeqFDFaOF01bfvZLbaaV+n6jMeXp2l4LYrTE71Fv4ZOxLP894S41DaM6C1s/cPobect4ktTxbazxfhCRMhrQGHfENJ/QCaX' +
'FGI7b/4h85cRH7GPYMZhzKOPmGAfJfoHmuwTwiyUk+UNZTYD1i0HLRilKkz0xCkzIdDQnEohx1ATr8N+yiOherLyGp98CVxUBEKc' +
'ehBYvm4k0IMDmJyJTPO0wEyjaJ2EAaXCF2ORymHycYrarzhRuRMprxGJQTAuWivM2HbIpH+BXsIOxPS04FjOQdBJvkjeivQpz0Rh' +
'doAWJ8a79YngGvWdILAXI9BbSZ0qqlpk2mXF55plJ+mvv8aUmVkyF0a+ciPPlKrrBzhBDnaBE/zAEZo5hSoOtu/LU7CNhhuqs4Jr' +
'YnsBcF5TpLW2RCtskRCXiOe65YQBxf5hn0+VO9s7JT/rgo1BeI0ZhyB90SQJoarjlKPbfZPgRUHfDgFOa6SWkwo6Yh4rgECEd0xK' +
'p9OmkjVdV6SUgrddyFRNo5rCr35JyuVMi2x+dupVMGBCDiVIpZGGcxHCVFjAv1qKSGGiHRXlLKuZF8ePp3kYyJKZ5IUa8JLnKURB' +
'61VU6YQyASaJABIqxb4IkrRVnLNFmiSTSn5DnB892pDyVUGwgl5cL4RKuXbKesyYhGZ49oEH+b0+zvMwFqVBztdtMCsXAIkcbhqi' +
'vzON3XZCXBTp+t6xdBljessOXqiknQusdMveF2n8/CT2ed6E75dcGmt6m9u9gVxOfRUWbRyg5GHLpzBU+WI0sYF+Pk3SJk7nPEry' +
'ViW1t35UMmurjVGPtZJKYnF/+SbRxOfmG5aYAHLAMoFHp5TlXh4WE/NJIEIYqsV9CjcZMQboQ3jJHtOL2nvwErwH7VLN2AACEAzk' +
'KG/dC0daSfI+APr0+l2WGPcyYtUn4AcIbFFYotAfi0iMIWdNE70TzPoWhpiIp/UOGbFw+r2H9Dc2XK2o8wO8t9FWV1OxY4O5rlIM' +
'p2Se+M0vfv6n7PTs5n948fyk8MCq1sKZ9Z5QQmegDpqZS7QzPXmHgdW+Z723eIIujC9xL+Sq3qdgc20aRsfInycyvwxY8H6HvQQk' +
'HQg2TaIFar0IJ0c3v2Qxz1gO+aHpI5BXb8kmYfKQkd/Aoq7ATI0ZRNacgZ1KLqULYL253eyvMGjcZtIYSwcu2uKSLv+R/ur9/a+S' +
'VQGahou7hnmeQ72nvGlguhC4iU2Ik+nQFWzxOtzelijHzAsr4WKHwNnRWOYHSZq9MW020MGRIoiOohI5UQlFYr5ngmyp/ZGpkS/p' +
'LwF2Sfvjfwh3V3TtV5m7x7ZqiQqB89CImwHmDYnJEoy0HE0coHdsotghS3jbKUyZyRQe5Wa+Wwf7w3xYV+GVAFVvKhbLMWwHppBp' +
'KcpUW8FeUdEcqXvL0Qtkpur06zi/ah37DfxflfGTvWoMXv3m+2r6z9I28ghqe61LjLLeT+87bqh3jx31ve+1Hl79gpSmrM/6gToJ' +
'ldSSBYYwGpNcb3pbikI9xiGHKYid4ECbp4lvpA5SudM+KOGYremgJvWvGpqOcp93mBeh0a26nXrfVMtgCHmBziFqHycwxxSbFdfS' +
'DbqfTOSvwrlIlnnTNjRVIy+odEbrwMxV6GEwFMZ9jpS22zEc/IvIEn33KAhGlsYHcKl0Bh2Vhu1os+KoZPtyCGuMSmoZmJSKwHu8' +
'k/lpuMifPHisLmqzsf30+auz5y+PWe8ZMB5fnPzOEepOXp08OzlnJ+fs9Pjs/OTl0WfHL8/ZMTs6e3F0Xp+Z7Uxg3jQ2TW9+iS4d' +
'TXd/x/Vao8Ij7CdfHn3xky+Pz5RTEHhHwCsxxwxsoB+R6hj01E5gUFNpyGmSHYeneMfBf7VTjkNlZgBDXoVAibC84wl7AVnRoL+n' +
'Ry+ev/z8hB2fPz354vPnz05AYsQ8YuCSlEIKupc3/+6Ecrr7YpFz5kdoUII00TzNMWEXNHmAcARZ4dG8RjdxiphpjWqV7JBnYbqD' +
'tSePQVSd33wbLKMEyIGU2t0O5JxOl2AUMxSF4Ef6TOQcsrNxOD9URRKMWkGQxJ03GWUlhrXihV1CZrILRM6jmWCY1wA6aYGGdi4N' +
'gidnzz97/hKti1IMh70GO22SFXnKF6m4+VXiqMI/pTkxoR5Qst84D+Mln4N+90d6lBL3eR0Wxm9EjhGkVDOY/Z4Yf/YF+ogr5yU9' +
'1iznU8GakPosDgT6iRU5zult71mLwSwzEaMtsQCUIJHFS0DFkcgB9DqgBkCZbpYswcxBn2+SORRYnRUYInmYthwmP8wS9bXPvmBC' +
'jyAQV0l0RU5u8PmEec+Y0krqmVP1I4ghgdLqkDBifvPLPPQTTM+HIMmgjyOwXgJkRJhzWa1izDUEL9KbbxcppbdGNwooxg2dNB/J' +
'JuRkwWVmP4ITOlo7aBwNwJ0LSIvACqXjZRgFnTdZawTZHLArBZWxmIM0jKASJMr4nEFOxBSgLSmOA0i4stJLlnEswAQ92aBLp+75' +
'y1fHn8nqkaxpfJ6AImXPjk9Pnp+bsO2g3Rm1pRpvAVOLa5wsWbyc6wfSJwzN9+DM9kAX4YqzXC1jDyS6CcRu8eDTMBKQtRRSDswo' +
'VvD87KnT0E07b7JGy2ks88meYSMDYlM0CWM/WgYiazYQxTa2G+EiBx+MSs2uYgSwTUbrJ2bnMWQnYIes0+lgWKOc3B9iDCeB1DZr' +
'/GFsvv+Hsd2s+FJd0x3g06XM0zwXysdWptdWcAsnUsRTHku3R7CzoTLb3lnoBNVuPujmIOl+fvMN+2O3C9xIJlgUTosKV3AW5pBg' +
'H8t+zMFpIEdHYVLydVoIJprEvGDnx599eXb08tkJUpoRhZLwICWljCQbiLLBpwKJx/FPvnx+evTs6IERs5GJ6BxKPbZwBDffGNnc' +
'0aOTxg+HTWoXGXrmSXEJT+qrFH0inp68/PT5Zxja8HuCL2CdUs4aWTiNeb5MRQMIE6ExgtrTBCq2BHgmaLxQDxjrA0P9YkCaLQBk' +
'ysrMmmpOtGIQjT6FuUGgB2L3j5Z4MpeQjFhaDVBthZcfteBAQBYGwIbZzbeOdJHEKbzE5LqYKjKdg6AtV0xN//zkD56//PzIYVMg' +
'scJhk2iZk+8IijRg8VAE9Ozo5e8+f/nZiHGTwhZZREGfg2cXgamlMRqAPnir5De/hL2ArhB5BJChP5Wcalog8kDSsQl4lINxCJhr' +
'bEBQ2lSYCHpCdMUMIkklWXirw17wjPAdmCHBeyJq+jOHZW9b2omU0DmmX+UpHIU4YS+Oz1+cMGRk8oS9m4pkBDnInDhJHT+J3lMJ' +
'oveITXHO2PXogbT8zEEZneJwlUom5/PxzTdzB7A3edXQRPTE/SRdwGgQYIo+EfT/SHKsBs/5U3nUn2GSCD2rgz9C+E8yHCBmgE0y' +
'hH6fL8TO2zCefoH/nu3wdL7DlynfmUbJ2x1K+CVbYoVP5HD4PNEHT0/2WcrfAklU9Hcu3W0y8nX7aglCH1jhAo7IBk7smBI/p9Kl' +
'9+bbdAy1sFF6yfJUOswq8nfFI6D7LQK6FwQTyFkgwyDzqDaBfQnzULMT9H3Ix5BnLUe6b+U33/hx6OMpUtRPrh52vGPuIPtMkE0v' +
'T8Odr5Y82Bknq51sMROp2PHXEcrZiZ/znXw5Fjug7NiZgMMGJP+OltdgxFxmHArqgNF5CVR9m6Uh6c5moF7pWLlPQCBqgFMVaE78' +
'vHHwAJ0XCN/I2lsF1hmxBrJfC5Qzd7aMn+xrCx19rTALqgbGPJiKjBxrHWZpLjJY2o/Asaz37CPgXfME+IUkI34X03VIvhy7Albm' +
'LMkx8wN09+B9Oc+HNBv7SSqy6m3TmjwTq7PpuDkTK21Izgqj5UysVLllrJ+pzQgZ4uGjvNltkXvoo0Lj/9p1XMe9KJqSzgylwn4L' +
'u288AlqZvXYvtuEfvPbg2qPrHlz3LrQtFdP/pJl4HudNVbHKbTnMHeoRhdlL/rIZt+qGoe40m/GTJ+6w9WNvMGjtQOIvhrf2rDux' +
'/mHnAUqn48/Fqpk6U2eMi1UsYvOq9Q7TaVHCCL5qdp0ieQR2i78wu1jzags+0Cql0KK0P1edPJGL7w6tzD/MyFNE6zdrpi38M6U/' +
'45b0hZ08cUFNm4qQO2zy2EUnSCQ0WNw+TSbLOAgDHgg8rWF8RQZKHwz3yRW3IASPDECCwyZFaRJ2aIKOzuaD7iV6C+SK+a+7F9tN' +
'tw1/W1vNSRu2zofNx5uuedOTNz1108yvZPS3NaEu6K93sTWxM03MwxWM7Ag0qqtPHJYXaa2soR+1HKy0Xdz5pOaLHGcwft29aHOc' +
'RO4wjhMYv3bhnqvueXjPg3swhbzG11WewqlI5iIHqQJzrJtYtdwWMbCFSQGNAp40BRKSQcDIMg3Tm19CLK2Ysz9ggv0+SpRBmPkJ' +
'a2bJfAwUfcmvRItqvoC3J2f+OsLs1zxM2B93OxYQfCYSUMeAaqizSOAIv744oJ8xlmbXP/0kkj/fP/hMJGCLyxNQd4GZy1RDcWfs' +
'+I5dBn65OtSL7LDl+lAvr8OW14d6YRViuFod+kX7q/WhX7S/uj70y+3j1eFyvXV13V5eb12tHRavD+Fq1V6utq6uHRZfH8LVug2t' +
'VgdGvi88vtlXad6MV1vxajteb8Xr7fh6K77W0B9AVLJo71vxwnka3vxVPF0iRzUFuwR6ESySSLonT0TKWyNis7RVnFZRAiWtEVDW' +
'aAJmhlmIaYJe4wpe1BSjlxo+aA+7RYrUBazRApZmAaB5UDSJk5SaxKsdyMmyxn+vdwKzkZ9E1MhPIlxt+OvKv7I/jC08KG07kPDq' +
'vgdq5wlq8jS0AOLAvF20PmCV7smoqHv3V46/dvxrJ1s52drJrulNJ7120nWR2Gx1mK12PIfN1ofZGi+uD7PrHU/7o1ynh7jlfpI1' +
'0+uvv+7C+qubWRjrm/7abLmWLddmS7xpmdVPmytn7VwbmtiVyw7Zasu/Tlmbrbey69Rha7qXXQMDs4ZnFsV47a/YNlu5W/4aGlxv' +
'ZWsof7KGxq7D/GvWhqeZfOqv0wulykY8eHjabM9WTnu2dtqza8CDh6dN64ZPN/TvQL4ib6jFEkZP2I5Nip7oxlT3RL9nRU+yI9xv' +
'gJWmcCbO1JnZkIBPxg4HUFBPrLcmCD3Tmre4I5xZAULWWzN4wwAv862xM3GEfqsCeMSR1sJeunLSNYAcwV4mpg5QdLKfZ2KKhaKn' +
'6GLuHTB8BLGt+Pfrr9m+lRExPOwehI/x4QGkNzKc1rsKMZ0+3wqREwY9kWvcbYbbboueSJuk6vbNYffgzeNMTA/e6E6lKRO69bZU' +
'F292YPwsd627zTfQMbxuvHlqrsbCyQs74mt/tZ2utvSZWLS29KHJW0aBx/V2ui4eLQAIr7fT6+qbcJ23Lg6Ydocv9u60ueg6ORxE' +
'unLpyjWv8OxqiFBlkCu7DETRnJTrLDwndZ3UMzbX54u6vdVZHILV4cIDOrVwEXUGa/jt4m9AocE1/Pbwd0GsIhFbhCdYbQWr7WC9' +
'Fay3g+ut4BrzjKKPf7DaOYxEfMCCtbq4pgt12FeqKz7OmsG6xZ6wzj77GLjkrtO9YCP2uuu4Tld/fbk6DNZbfAXDCq7hwiWSTD+6' +
'F+1gRY+RNNMP96JNLxn9RNYklqut5Wp7ud5arreX11tLNQm2XO0cLqMDtlzLv9f4tyD0wXpreQ1DWa6R1MPVCgaxvEZiD1dr+Pxy' +
'ZZ2fOkD/rmAO7/3EBvLUyfXpUcAOpHY73WoaIA6zNuB262rVKpcjBdpceWttv7WuecurvnVtv3Xdkh4J8qwUJ+UnANGpPA76h0s/' +
'PIBy+0f51KA5ly8yFAIxPQ4YjlMXwKvrQqpMRcYXbvUDxafv0adX06dXGpo16KLPmnMNCoR78A2aY8gPX2OT7QxaXQCxpBttuqET' +
'tsDt7Uz2duGwCG60jRsT+aLjX29ncOOyuNHOqCc9w9yZOGmVJ8qd1Lmsu33pRHW3I2dSJn/wYOykxQPz9mXdR8dOVPdRIJPRZjIJ' +
'ShrrxEAmoEz1j+jzDd4ikdqmetRYKhDaLtI/KWasI9nV6/ACjCN0uQ1IKsX/Uf8KGe85jD6DagiCqo/l3xFbxoGYhLEINC9fbmx6' +
'/BioxT14UxkkoJnimBGboMb65gIJQPHLtX55evTFBHYdNqhbWCDqtRB8phd3EvFC7l3kUmyrLvOh55VYi9zCguGO50lP5FxKE9A1' +
'kA9fojWJec6AAUWabSKgs4sS0oL/RvUv2y9CVxctw3sZFdEoM6H32ptlnIMzM2bmm4SxCjBIhR9mYEvwl1kODj9/vMfmYcSubr5J' +
'89AXGYlaBMTLsWguoOJ7sehDR257zcJLZaO59ih+Q2gWJq538lnoX5YQyHx1iM2ANOQhUIgWyB3ztbzt0m1X3r6Wtz267cFtg52g' +
'HtqyQ+Qo6O227Ey3jTbxEC0Z4rhYHbaD9U4Argzrw2C1E2iqyw9fz1fbi9UWTWu+3l6s1bXEgfNV23jeNp/rhGDQypmvnfn1Nq4M' +
'4Tx1r033bMQE68lrcRM8QV6/Bp3Bs3EtjoInlw6vewu2bVI8Kj0Z12NOeHRZjKL0hBdjAPDZ2ZK6F+7PZBCBqYRhO6i+wep3wA9t' +
'7ZQADl7eKGcYQkaVBfX6NacduJnwNlYorGeFQosV0hPWxOtCsSb2ue62ttJVDVqA+5vecTe849I7ZdJeq19DSxuq1fJwUa9Teyad' +
'F6Q1jkz4Yr5YQswQGDbFnJliK1S/hDAJtOn90fSP2KGhxYvBVBU57I/AmGM/AvPlOA3BvaQZ3/yDH4lkZxKCbYUxinxCk5Wy8JAd' +
'km7iwFQlbMMWyJoZeM0kactW1KFthSwVzakDbshvwSrlsNkKtB2g6HBYZpSYjhgEDWVvgcfKIAsdrCwp/XsDvz+Z6FTuYE0otYUa' +
'd5aBQIdBUC6Coi3ckG0zsAfrlmHA7BFAjl5GLXWjgKeXaDbwel7PA//ZKTmgNx75+9zzdhsOe5skdGcgeoHLG/UKF82jz1B5spXB' +
'qqB6Ba6uIWsvKna2sosD2y/4zPKL3crgsZGmjpzexsnbhhFPhL4fqfCX6RVWE89DH0AEauMBcZpEkEkTFPJQXFx6kJZpdZVau0Pj' +
'/Bb0uu2ybRbu7Cl5WNPq02a743lb+VbOtlnHpRO9SN42tUCYt5xey2H5ltvpeg7TLpPkLjk1SORZs9MdDEDFhWYBP4mczi783iso' +
'phoUuqKD6SbfHAiDspKDso+Dsgzbxm/0Bijby94AjGkQ2CcNw+sTk29RaxovcIenza7T7rh9h/QAWBQMr+HdoWdeADA5zO2aXwMB' +
'Aab8uitZNrp0i0tg1s6aHddtWX+7AxpWbWfusOgNrl3j+p790Tq8lm/B1NqdHgjxLTUy6qfr9vDFVDhsUL9A7U6vL988bXaGnrzG' +
'xR2aF9TLXmVKeIg6u0M6RoRcYOi7Letvt1+eg+ShCDT39Bjanf7Q6bg9PYyB/OvuyVHcq4f2LV1EZj5o+/BmOQcbpzy+xSJ5e067' +
'szdQ69RzOnu6977824MLQEEO29djJBsqrlGvr1FNZ39AyAbf9NQ2e3saEq29ijCQG4WIO7py+3KupQs8I26/FsI3d0kHUY1ut/S3' +
'X94PWixAH234R66V63Q8r9iKgXlBc92vG1KbdXpyRG3W2Tfm2FVwuW8N5LZdXQieNlRNGrqXp2Eg4hzvytTw6p7QACDD+XpAne77' +
'auV8wXLsF6ADVUML4Omp9UDkC5/62MSr/QHkbS0DlVxobwhVq8yO9yogX11lFQLYK5ztzaNkDvC02RkMHbfT0/265rCL0yz3zuxl' +
'6HT2PKfT9WQ/A+hH3TCPjWeDkdxANbTX7Y67C8Xu3N0aM1dixDDrZen1txOnsztUU+h72wl8vFhz+bc7VCdjz4gPKB0Mer+lD4er' +
'Tsq1gdfMY9Gz58OM5CpTMFXVnLfdPaPH/rDmvNEWYvU1kyqXz3DR5XDPPMIaHIalv9Zga88OX4k6fNgHfGiiw0GBD9UO9/ZqEKIB' +
'IwC/fY0n9gDSuhpT9PqbaanRB1RuGw4dmgn0sge9OHqTXU3EBpvJB6B3pH2SfnSpk26pi36Z6WlVTqTTKc7j0OnsF4hvODAvbkF8' +
'9j7uedY+Djfg4l5ldgYe9XYLRLq3excmhaHdgkr9dT6rg4iejeU8p7NvYDkT3oCTL+aO7kaLOlaXtPaHrlcxT4Ha9s2O66lzlS0U' +
'l9vpeWybaWmRb3md3qC1BWDBOvt76hlImPpZj7UZ3wJI3MD1Zov6/Qfw3q3yvNniMwq3yRb34XlZW++kwfx69bwv9W2xZTXMbxmc' +
'PAN7dS146pcAYP922t7udAcO/iP3udtzOq5BdTzzwgTyWmCa8fkcA8Ur6AVo5q7JbhkkU2PcOn6rQLCbWCTF9yuYxL+lXYVarffv' +
'cKg4LfrbL/D1YMOObOS1vFa9AFDej1J/EtvTDrsmNalgik2iCXXkegZV8u7bT+3mXsZL/zKCQm96ew1muGssgbwuwaSWHBCWShtk' +
'gvtr4vVBaLiVRagQ9m7fJOwS65ZPhmJYi62wV/D9hpXcPEHX+87E+DIOr0SGWTYV4+nP+GXK55mpc1D3QCl+802YtaObv5qHMam3' +
'pgKUYlLToPfEEt56panWoJfSa0pkb1nve1puNN/XCN4HZYYfPu4f+GVlhg8o3g93+lr36OG5OajfS43Ufd7akgPApdeUwHxwXRhQ' +
'qyJJHTVV1EDLYNZq1R4NpU9QvOVt21kckALZuEMDME2GU4LhUAONp/aojVXliy26vTNFZwY2Oz7YK4vbdseq1zYYYg0It+TZMmAX' +
'Yq3VlcL2LjCTBvflOp1uoafp7ZkXxDzsbZAY9USB6zGHZMlDFQGmdnPGSZRbgiDcOCWtHIlJriJ9OOq+0xlojtjrF5wgzA31M8oE' +
'X5Bz2aWhh8Kd3C3raszGH6xH6xMrUdHl7N6tCXBBaWjAXr1eqp4swRYUu9Ebmrux17L/1kjw79DUB3piCFWYhBDCq9AYn4QRD8Cx' +
'OUykVj3OhaPKYoIn7TwxlanjcGopmMcRD8TvQV1it9MbsJFKk2kJBV3QQ2nxZOCRAKvAcm+wNQ6n5iE0SdSgtUFe6e47HRfkFTx4' +
'0K/joiBUnMTentFzVetVHOuuQay7JtHXR2a3kNr1+fOq5w/UZZ6hJe3WCHN4UTp9RQ+gbyuOwsAppKcST2gsEkDixoO8b4COJbEM' +
'yvKUBTubPK0XIs2SmE/FvDYWAlISYSpgsBWFEBS+jMDaEEEIvMyDnyaxn+yA0Q5CbCAlLI9U9i70fDs5e3UsY0UacRi/4Y3Ra5AA' +
'4Tg2Mj5fpjxsjF6jkIv3/PU4Sad0a4DCL9ylcj3wqtPZ30frWCObJdNljC1d3TAQ8yQOE3ofhece3A7nC3QwTovmQ+plIuJwhT0X' +
'X8vDnGNDD2XePbwn5gusMC6Msck+/CSbh35iP2CNRRpmc5ow9tOHm8KPwkUm8G5fjg/6gIChJIVyGTREOFndXXhjlszFvM1TSJ0A' +
'r4E0jyOaqelgPwPqh1pDQWGRppV1eAsBZRBfRA/2nM7+AO6PeT7nxlr25RIvFyLVD/p6Zkl7juPEiV2AqRE2+/Oj52dqr+WGNR55' +
'3O173YajV7rxaG/i8e5ew1yMxiPX7457vYaeV+OR2PP3BpxSKhvjhqZu38Uui/E1HsG9LpjAiu1oPOoFnj8UjcoKo2Fu6O83TCg0' +
'+1DApe+hPdU2J55Km2OT+z6hgadAqPwoyWdPk6jwMBGqMjaGC5D10bwDp3QhAsQcr8E6A5T+wnndJVx74chdcQhRqC8B0+/tld+W' +
'r8CVfLfrdPYdNSrzDeRXqR2qZUBypU/AjNB+BXFU2L5gcOEFQIagWe103aEDjXU7s19QXDkEZl1vaHY9NHrWrG8KrG8aPna9g9Q2' +
'xKcc/YB33MLsrhxvRIDIv3A1560tUnbtOYWrub4JlAb/KNfE8Eee1i7j0PZAuSwxsloztwOINeWmxw241rQBQXJIwpbe/BIiwznG' +
'CqlAfyS2xoK4HbSYwN/qYrecgr0xF1u+BIdviAvexwUvGuv1y2D9svDx3kFmL18Gy5eFO3u1gkNBZvQiZrhee57D3M6eKTEUD2Ae' +
'rNPddej/fYdx39froxPwLQQk8xMBAf2IQF9ngIXCIze/gpjENMlyqOzLfZFlN9+mYaKyCySU4CLg0gEAnQMgNAlDNvVhQo4nySDR' +
'2izJdq7CjGJDLsMYs1WmIksirMlS9Qv4XKATvfQKgHjVp/rwYr41f9aBqrwzkSb0C68sUzx+6JA97cAFLgb+QtQAJW4m9BCuIInM' +
'HKODnnbwSgEj/vCK+55EJngHr9TXZpDT/hAxriqta4AsbFtfhyHM1uCv0gGXelhyiK3HAjVq8bd2HsgMmJBd4uZXkkkcK4Tiop4J' +
'MYqL+ssLNEUCnqFv4ow7+17LQUOaquWOi0WWpjAQa1MWn9/8ElaCYzj0NOUROAFAaDJ3wL0bQp3HKY99nsnI78xhOVQpAJefVBRO' +
'AWMlfnbBGQUw076DelZvz8FhuUNH2wdetyHwsaoNyQJbHaI409dZsAX0fLbeBlTW8XYvHLzn4S3gWD3vAjDNAE+zHQ5KwwPcBK+4' +
'9A70MgCEC6ytgQJoCUG1AI0HdR0MndkatfAoRxG77NV20Yb2/ZIqhnrq0ij61AkoKuu76Fbeaquxu/3Ng+/WJle1oSFMdfImmZ9s' +
'wX2RCwUCFOQ84T7E7y+xIolgeKiVVBMkG7e/B7s/QDCgk2Xuv9UarbFoh4XF2IWFAJZj7PZ4wwFWx/1AqNEb5RLA7BIwwknp9hSA' +
'+JOJP5k0aIvcPWOf8bAhcO3jXCSo9Xryl0K1kmTg5IBo7G/cZzQS0hiGtNcFxaHXazd6GxYRpBWik53SO7v33GbJUdobvbymkFva' +
'4wQy46IvWpwvMc+i2mYe+yBPQGWSVQI5k+ZJlqf81m3vFbvu3bbt7lCiL7kw7q7EFJ5ey3tsubFh7i4dqiFa+C0UMUSrfx93D0Cg' +
'u6cGuGcbicvAMyCYdD0krRZyQQzhDW7b9r4JepWDOqzfwAdyk4gooOclbBIRZkkR7o1sddO2gmeAqYFDvOCAmu85wxbSJAUI9lfu' +
'evNB9UTDsiEyHqoXhgObSPWBSDm79N2Yp+F1EVw659klsuoPH/oQrZ5dOgz5CHULf+iMwcRiSPi+F8jIweJGK7oCRxRHO4C9HhKy' +
'KDZ739k1kMSmDvYHxGGDvw2y3VqXCwfy8PDQEKDIQQPuKVmZfcwaj3Z5l3d5g43Am7Dv7rleQy+zNjHG0xSYiea9etV3UJyuI2kE' +
'7IilANgHEtj7DrA3AOdN/OLH7U5vMAJTkgX0OnW63Lcf/5gYNMy7gEKkfSsBmVXtVwVNwvl0AeWB2bt8Yjw8MgxzG/pVNNQmHNBG' +
'fOn15D72B7SZEHKP/QB92ed7vAEeKi1jdQuQ/z79mEc4SlhTFlmi1GI3v9SEdkdzX34i0/1DwcCWGWV9JVIRKFY3moscdrNA7rS6' +
'1i1cXX02ZA/FahvndBum16Z59STt3actBwTibmBYAFf3+4TVPAkiXcN9R9l+SPNguiEpLYN5j5QR5h2lBig8gDQHTEQRSMeF8xo2' +
'BfaoB0bfXoHb5ZD2CU5SPpaCyxWPkiILamkl0A8KOap9/X+SEYqD/15P0WCpleKjMlo4/ZKIA3P6uiMPGdKEC8WLeHs02j0arc/9' +
'WYK1KbCWlRxt3YeLE198GTpIIE+cyHnGJjyFP9tQLXPMmb9Mix7vhSdLiA72WjK+Lv2PCCMBTNegpO+rmFJyrn0ipfimiywsve3q' +
't98bB0ifD0hPClW/mqi53EHIao3w2AhJPARiBDBNhCteWkFYOcJNteegTQR6X7GfYOAn8Q3Yz4Ixk3oA3MV9IrsDQgsEKVqRYory' +
'ur3i5rrEgiohXZ0vsMFIjgM9DHA8fWI7qHvkNVA8BG9sTLlDk9VYkPrxlJzUJtX9noNec9APoVLqba/lKHOXVKQQidUWC9b0Q1AB' +
'L8XOVRIGO4XidYcUqq1idS0SrBmpbkEY0eJEe096qjp+1yWJDAkwXkoerfud2EE4WrSgmofvG3ckbzIcqK/st6r2W3xroN+SbFxf' +
'bnuxh+9r8J9UoLc0QvA0/gId8Wu54QPQKoFqG8wpFms6vK3TYoydnmvwuHuadptQ9v6BLeJBuvWlgCK6TYlud0jRCgkfozkogPxU' +
'ZD7WhN8BDU9inCVNjDaQFTC4dLUEuOvACAspsKArBlYHHwnUbKjTdeGAYyf8X66GJwk/5KmTEH8veFBMTo9Oulokl05Fr29LVXsk' +
'+LvqqKVJLvKESqMsC46jlttHOyqAeY+OXbnjOiJZJXb3RMy2bmSI6wbowu1LYO8TuO3CXC8kTSPpJRj0DTbwfQ3Y0zYAkVe8sOSH' +
'DYgvoOpTUPiBrvVVmlzd/HUiQYhHEEmmyE+UhKkBQiUWZhMgFZDkIDLruU7j0f5k3Pf7jRIwmdh5iLKoO1BMvL8fDIXXMDH0PZa5' +
'FNbSw6CWTVsgsY3XDrcA45G0CU/Ap4tutui84y9kN5QywYMxCjHxzFyiNu0lVgcRRKEtAb69RHzfVw8X8TXIMtFPwK8e8Esefp+6' +
'qAjpbWRY2vitXSnDovgn3yj4IoNrvtcbCmwEUfajm18lI2bwwnNF4SKeixQyL9eATZX/uRc2sPbMHUqMrAgE0YfhnlIW0BQIAxkb' +
'Y2889YH4VtEZggXUDKo97kk8dos2sIcb2yfcJBFm10LfaQg8DXCzkM4yY83Jza9jyBJqomZA3BozaxiehIdt72ACsdQHE9OhyZjO' +
'hGBXzkeSKbgpF2p3r60jsiZha4ss6/2LQspVKlgPvB/QoAMIZ9zrdkmgnUwGu57X2OAnLtGO1IkOipUrUbFZOIG8gc1AzG/+Lg6T' +
'HSlY7ORhfvPX9mrMkrQo9PCBDISnZB4bPtDJtFfIGwPTfASC4H6dOtF+l27JZcW1Hl4ozgI4AN8vHWk1d6TETSLWFb7Mv/kWLa47' +
'hYm1DBvJ29h0G/JBjYBOGgVVZx+zTr/PRuBsU0Yn/lrSaV8TbeKad50i1NEdbnKmG252phuWLYr6q5b/HGwHftuxvOcQoVlB/OXX' +
'dvG1Xr/83u6FhLXuXkEdSzKfCaK+Ymn36kmj3ChK393MBOQzD0JOObBlHuSvliGILzO+uPlmKdWuBan0w/i6llSWFCcmhkdvII3h' +
'91H/dkE0s9uHren5frAHCvUaPF+g7T1pVhgScGuqVI/tP/A9g93zhga71yMwGhDrT5KX59W91nPxNeQJ4Pe+1PQi+nWHSmob2u/q' +
'5nt7SjMsdcUusGoK1w/JiK4kv9rv941h93eJSx2gzrsG+g0W3d2nz/VJDy2lXxchz2bJlJOQTHIMGfUjkScyhbJyE2pSKDgFX7/F' +
'OuRYdiBZYgIKyBX7FqurUQj3KWUthpcg5y8FbsfhXCaCD4NIjHTkNrlBoQGWL4TDMCEw/TlzHshaPmg6Zc0x5JJPtmEcLYdBqmDW' +
'lHl7lXtFUxmEVXLfuoDwSuplymmLiq+ipvQVnR+oBksOTa/RHoxWV8imChkfyDUKW6HD4ewcClfpW0XiiafSQ0Zae0fwPbL2yohx' +
'd+zxgddwijbeSLfxqE03cIfgLEMVEgFyqB+yFst+uq7fC2Qb0BuOMB812qdlHDnYu/p7vvqW748YteE+iGDyW10xAE009QNCPH2L' +
'jNrQpv6FBzKtEiqOTWv4bVZ0yHOtQrwt75kah5vCSC6N4+R/Aj1Q5Ms7SDWAANZBDwSAwRFrKIBrOIxHixkfMVcSu/p3ySugeBmC' +
'TYp3AelJ3wbqRuZjMRNZZMkYshYvbr7JCiWrTGtdcgOiu5jaAh1tXBT/hxhD1XjU9bq9Lm843nDDeNURkqOln8Zg+54xRhDLWXPB' +
'Q/SHpyypUMMEIvPBryWAwzTmEY/BIhTTgS0mMOPZU47pDB4+RCIPP+5SE0uzoH2z0GYqBbLs22IZ6FvWahVPnsrEoOXvACfYHXcD' +
'12s8UPl1bh2gHgu+CiykOy5eJY5L+3GANbTEcizCw7Z7sIB0BAcLk+mAURY87yJElsKFCL92BzgzuNMnY1q70y+o6MCR89Pc3aae' +
'QPO2K3sCJQZi/b53YRv5ZW/guDuwI7uq4ESYWAIT/DDOjMMW4RVU00S/EDUNifhGCgG+t0wTPCukh00MZDbnmrEu+MkdZGxsrvIt' +
'5o68P48tyxdPq1Ak4chVrj6WjYCEiT1OwgRYYRD9FDY6VvjvGwXANnWkpBIJRAf1Ur+dygKrVxV+2OAjCDIT8hW9rdBiQVH4dzs9' +
'aIE+6Z39AVz30GnL3cM3ewPrnY47xDZd1wOnrl7PYSRG+R4bMd9t2cU2K/GIfSsasTxa6UYDMlv7zRaphLzqmDt78jGMGS+9XRgy' +
'upx2XG8AQ/MgYRkNzYWheZWh4be1OqeLMVADae53HcvRzzYfVMEfulLgnwWPu7CDyJagVImciUkIhkaBInk0pBLFBf+9NgoL9QeE' +
'mQcFnfPv8hhVLlsppPuCEiGQ0T+AnF9+suLARMVY/Gmc5IZyg87PnWcF0Xu4+Bm4DaKHwxYwOA67jIVQNz1X3pwkSa5venjT4mGh' +
'I0c6jr3GHhyIoEcxHzIxUDcd15VXkpqbSja5nebLaMpRr8L/NDtAmwqr8yYR0UyEheNIwRobXblDQ3ftDSwTCU7A/Cxgapyw8qCC' +
'OXTVHDAAguagBmObM+WraIgCdnxfzWCAOmf9Wrf2rR5ac9RukDOrcsJTroQQZuGUjEfyfekOolYN3Mfs46D1lASMO1tQ4zpIwwj0' +
'8mFc4wdCwekgCMlO0ZtqWOyhtmQZ7oTdwp3QI1lmKN+GKA97+ZSfh3aGhWQ1Tqe3q5fc27NmUfFZlvIzvkkqclQODmx72Abzai3z' +
'0rJUaLJjUlqXZSunq48qxUoASxnmSQryDh8HN383F7EDVdYiMec1y9uHFC6dfk/Otg9WDbU8df42XUzqgBKx3pMebkkZTAD9Gbuj' +
'JjOUKu+Bp97uI6zar0OUlwKzW9z7bD9m6LpnuFkU7nCbEruYb5HWS5raC+Kr3baMeLUNWv4P9dHxpMt1zzDPm2p9i3pU3gQzRs+1' +
'xz0wzQhl7XntBCqG/rHJBZAjOTgh4A9gH3ug0HN3a60u9nkY9snWhdrOwkzjef1+Y/OASn59FuBhjz2J3koHwXCvq74zlECh1EaS' +
'Yy/WqH5tbL/imtlJXa5b655bwDzhVbICuxp3da3Iu7pPeMXQUWXfN2hHtalSLg9rRiO1dyA0Ar3KWBPL9EDBrax1T6JtQWBfHl8X' +
'c76YlGaIvFCBYc19waNqvz7co0QzGt32NxENzZdni/BSZBXPFOy3r/rdG2r19lB+zEPkriwXJXW03Y3upW+YHge6HyDlnqFgLQW1' +
'WE4fitRFIr75VbIDrjAC0v9pSeOhEnQ3yKz6JBQBG7hm6CM9BKJe8dMofC9cYCvQtxo2BqmTfkE5CCvpibReTGRQ7TsA3dwYYtoc' +
'BokZE0qXlxTyeXQOiqzX7WK1dpHcsug4ogdDvctoRwI+O/qcxwE9pWDePqp0Cwoenc+c6DgCzkNzbjhmSRhcg9pDO+yQjuCeV+GL' +
'NMxiM9Cc0YWrLrwLyzfqgenTKM8/+1hGXZBQhY6oCm/U0iaTwmz+LqnbDdeZglwp7fLdpkE47V1c2tuSMEjIVmPZTvRo0KHGGNGw' +
'bG0o3tlyO0PjPdd4bYCrCEoAxK5ibwL5Kwtjg51IeLqMA67L3mL2TQlyfAR++TzbUbkUdjIoQQgM9tXNr+eQFhTKr+qTQ6HFTZnm' +
'0s7WABEr9n2VGcNU+ky9shzkVaV3K7enh40ot6feXKZ3l2mwgjRCsoOdLayJBnlIxZz9jPTUKC+leF3UoGHs9dRzppFXs5/TadWE' +
'fwXS/FX4eDrFgjOUC/vgKtw+7LUY3Xx9FV5gQlk1WtY2nlTUAzH0GGOPUJ9G9hjrHuMkfR1jj+3il238rQq6sGpSywNadkvLs0Fe' +
'rekkKnqZbtSR3qYh2hiMVa/sHH/goOuGbChLP3DMFk4OwhTYeghgg3PTxHqNuj7uqKJFNZxtwaBhwThP55/VBIiSypWQM2T3csmg' +
'MywKypk5Zc20q/qtPY/oTccljK55qrqDSlkfK+e0SBto3Vbp/1okHBUDBSJCdrq6T5ZGi8kl9Lu7xJrJKWIcKJG0EkXTT4muNdPz' +
'GWDEGR2n1g4GO0KeR3ziyieYURzD6lHnRcPj6RxxcXo+c9I7qZxufRw5s9vIHDRUeVIkSpJjoL8lKncvKibB5I5+70nFoOqoiUZ5' +
'OteAKPMkK1SqPsBmGpHuEyKtYdG/O01Ua/t6ponizKCJs40kkbHiFaSJs4Ikzj6YIlZxBi6NRBk8nddpxAF67ouC9CIXXX52CyK6' +
'4wtSzb5M+UgXL90Zp6h3T9A+ipXqU54mUA35qyVU1YTCpMuU28p1NKqScS/laZivFftrkmdsVGuTgSdkkzH64r5fspYkQM2S8PHu' +
'QVJ20Eig5yTc2a06aEB/pYjlBAOTe3sQ+jowI5YTvuW1tgBRmPdkY8OBqJDSewOHJaT+VrMYsbLwuMliAm8U5recp9ktpkIrVhr7' +
'UoHRSEVk9WMzvbmqhIxJslUp5A15zsmwLY3aGebee2sbtcksm72FHQabUJJKvO6r68aj3WCybyQwNw20d9hnCzN1YY3+12Gi/XAD' +
'LGgL+/0fxAKrzimyt3fnhaBFx2jvD2WkFXKH17WUuikPfhtzPbqdgcO68Lc7ME7z92PDN/X822KlO3v9f1keOkuipAq6d/HM8Nad' +
'gGupo1RV4grPhzmcupjDqePuHdhud/Wthx627nsHt8NJl8pPdKFawmYiOb1jLe5gxe+xFA82U6DbqcuttGUzZUEIrqUsVcKi6EqR' +
'HsOkKb5foScbOI0PoyV1dKSS12nO8zS8Fhnrr/rgzhUtY96e8zdQ3EdVU8eC5a3b62PP+8+B3w/zddNItoZF85wugIerLuiS0QMX' +
'q0cYvbxYRlBS0iqgDJt5lKZ83ZTmn8KfM4nAoTOJID1iEkHVqyJ7TPIW0sckbx/34V87AcoSZKxuifm4POweXD7uH1xCP9Bk+5Dx' +
'15db/e00eXuxNX7tJ9FWf/tSHn1f/oaHcIyW8xIF9+1Ky/1TkWaL5iS5WjscSq7nTix46kx4Uf0IsoK4Owg/OY+x7Q5kBIvpQRNe' +
'aMMLZrnuyY7sTi/2pFjs5oSn2/BaayueOG2X7npbE55uwW24270ojfRVyuNMlwLBWOhDc4cP2Py1610crvCid3G4xov+xeH1gRrW' +
'vLSzZ0n+syaX3flFLVjecrKiCCxvHdRBj+9kdNHOHP8W8DlL8t//sI9Ab+3MglH4dcdH/uBDP5JR13L49zgIyMNXqrGsiiVZF/1c' +
'l/vZ2YLa1qi9ypM0xsjT5RyEhZu/Y01Mz+awPFnIvC8L3ul0WqXzfAqSRRPlC4elCRVIQ/033iuKlye5AYx0ghUEYUusp4wXrrrw' +
'Lsz6jPROCt9RL7b1m239alu/29LVwg/L/7EAvJpRSzfmmCziG5bdfMtifiWmkPCt5hWZm44vQumL+fTk5afPPxvJvzDSzwD/fiYS' +
'R2mltKfoqPRbtzCY7lHlTqmV1QCezeu6Jsf7+YLnN38LVcvRQS84TZOJ5bMKHq4pjy/Bs2lrB/KUqZydyQQ6XkaCAuB1NT8MjKcn' +
'HbECD9WsVfoNmfwWodXVWwgVf0tsg9GVLCCRTFiQ+Ms5uIGWmhQ1AqmLzr/5N+Pgp2EOeoHeM/Ul3JOfyh1JFiIeUb5PyLs1GQHD' +
'seZvR6wNvDhbhLk/G7GO67ArWLiuw4KUT6dhPFWvPWAs4ln+M3wIV7+vr56lfHoMVFX+fgVX6C8wQu9lB2wpU3UdJb6+DbRV/UBL' +
'0Yi9ew+v+jy+4vrRLIxzdQ2ZwNR1zscjzE6cNjCbaTTm/qUcsJ1gLhXB0hfBiwT5YTyL8sQ9fNiUyzjnuT97IcDL/8c/fiB9n+wH' +
'zUZzkYqJSLO27LE9xy5H8gutRouai6xlEQURNcOgwERqbztTkR9HAi4/WT8PoA0WfELUmAHY6JZ+KnguZONmI8vXEVYC8bOsk4tV' +
'/jSJc4QWSM73aBxc9abRu0WShTg+Ps6SaJmLgzDORD7qHmD9vJHb7f7oYCbC6Syn6yDMFhFfj8ZR4l8eNNg29JYnS3/W5jiTUZzE' +
'4mE4x1RtcX7gL9MsSUfTlI8PrtthHIjVyHsvX5TDGMGrV+Kd0XYcxlOrFexxzXAjMclHg+6PDsZJnifz0f5idZADjpsk6XyEVxBf' +
'9rNme9D9UUsN+O0szEU7gzDZUZy8TfniYJLEeTsLr8XI7S5W9PMtTXyv2z2IRJ6LFF8BoO+4fTFXvaH4Pno0mYh9vncAMDZNk2Uc' +
'jNLpmDfB6cMBP51dr3UwTtJApCN3sWJZEoUBwybeYOB4bs/Z7VOwtuyXGrdTHoTLbLS/D3Nb8CCAAQwWK+Z6cAOqdoq0La5EnGe4' +
'+nqde+8bBw+aGkJmggeAP/QNdSGBptXhi4WIg6ezMAqafgYg+uD/q+1qltvGkfA9T4HMRaQtM5JsZ2uiUaaUyE5c67+SHM+kXC4X' +
'REISJxSpISnaTuKqPe0T7HFPe9g3mCfYN5kn2foaPwQpRfHMZn2xiD8CTaC70f2hIQ+kceYs55wV4qPLErX62Jtjts2C0MdZNRnl' +
'LGELHvn0IxA5j2aiIvVEnC1TMcr5VDhGJ8vwyHpYAY1xgGphRGnljvopPRuRSOvX5F16sjt6y62fN6wNWUDblnQFwo+yhpySjVpe' +
'JvJ+nqfheJkLp8HTkO9ECPwBa8uJPMSxOyCtIA4Sj/TpLJd35yEx9cq3YSZv6FwQFtWyVr/w2KjkVVY2a/z+93+w/nDYH10csPNh' +
'n705GvaH7Pe//Yt+KRPXmWpiHMYBeLNjSFgbNA+CA0yr4zDLRSxSp3ErxtPIx/vu8ijJcvBVbUUQxoggvEVK83EgJnwZ5SXu99Kb' +
'wkgJ9txll7hccmo/KmsXPasa+MaXHgSUy7JZcnuo2LizNjiN6fqCpyLOT5NACmM1gehfZZZXhi5bILo+vj6K2/sF4A5IfyqNhJrO' +
'fiFPvBRrKKvWcZDcxuuIeulpgct68hXs0oOWYvZZlx7JX6wkz49CEec/d1XieyvxvYUdKTCtz+WLX/NFvsRFinl6zz6xdXmO8FQv' +
'j0gMMR+SjDkihb1LmmjXf3r5kTaNe54UYt241RLXg7fvP9a30NojZjuaDriM1h62yXn/Z8h16d3zW2xYgzu2hbDz7ZL+ZZIqStqS' +
'vu92zgl5sq/MFvMwdnCriCm2jX6ifuu5Ph6wiYZXmmDLRaOpf/s89sGK9HMkeCEaawx9olBkXfcpRGHR36xluSZK+n+qTkXJixXh' +
'lKKHY1gihQBGv7w4uXXcrjLhP5ixyB3Gr0vEc4X53dw4CkgE3avMCqm0VmTILSnxh0kKvd3xZ2bfJHcTHrQ9qehLvRgC0ajEhrNs' +
'qJCF05hjupParlS812/7w5H1PPrpbDgY2b4ZbG7swh6J4LMJumgFhGAve6y10tBVeG26WM+oWT1UdiaiEQWm//xZDcrmOLS/OUxS' +
'B9ow6cGluIXJO+djc3NHCoNklaqohbC8mlpkvRH3quI2a7xo4I7PXMwhm/QzfMw/yqtTYXHbseQ3uKw/E1cfxP01Bn82/kX4ufdB' +
'3GeOynOVXZi9ZJ09l6lU7E8e1jbjGlFlGl4zrtqxQ0kObOJW94xy1BYjt9uukjeMw/zNMaEOrDtstdahRQoMhvQ4NVPu6TTSc4bY' +
'rAnJAcedFFxTIeX5Xa6kbaPJPikzJPh+k/E4D3kU8oye2QOuybVdsmsaEncLkYbQL3i088hW9VV4mslj6VvCu4xWRYOqq2aSJkU2' +
'SmFibHCtO7FC+LuMnydZl9UTT5N0NfF1Eil9GH+NZRyCscCwuseWJ5fnXVZPsosXPL0Ho6K2CrTFqkn0zmoS+mY3kYQB7jgGT6Qm' +
'ely2c5qkvTnPd53lyaW7Rb23qqGxPTYvesuTyy38djBowEjcLr2jNy+8u/uPlTrT6OZcbXFQ73yl4kOjJO5EE1deM0/rXgThcr5g' +
'kyjh+TemgyYztc2WfcydkvgqFV6ELxMPzcY9eUN1+FE4eKtbJ9oui+wiwt+VN+wh5MRzHKGzy8vXBuFk0oOgDZLciZuR22yBWisN' +
'F1bDOxgfPgUyZlZGtF2sewdMwD3cVly+Zybf09x97rXcLW9vf021NJxTrbbX2ilrFqpmx3uOy9/2V7sK0zu+0xbd/Yh7sDBIdxvd' +
'2CKiyEDzIIy7nYZzKxGUKreRslG0h7N0dLcLNYwDiduSvHQbFH07tz4dD1M+JVd1j6YiqstPb01GwxcJ95uSAavJstSvAAwyqETT' +
'SG13RmVRKzKRJ1sYJcvUF042k610qVoyX4SRrpfNTC3FeaYROJ7MPucpn4ucyoELe6/PTs6Pjg9uRhf9i3cjlyLQW/JN4wsky4Kz' +
'Qb5lGnmXB8OLg59vRm/7g4NhUzI03P1VLXU47L85OTi9MOVobdqXnRYZJPXTSfYlVqm2QoZA52kyTfncMfh2j+c592eKACiO7kji' +
'rMmaqKwojD/otpBjd0rSTOWWRJMNTCPv+Oj0r5pm6/qtdnNTey+Hf0bDTnxz/J6xRZK9UJ9JbqWPE5/LC4TwwgbYXAPOGBzT31Tu' +
'FIdMtIHbT6LNpV8nEVqdFwtd7p3kWbWC4Ldls/Piq6XRqnIPbixJy6VsWQfm31CDfLFSwXmwsMJ5imioiNi8nMDGyBYwO6gQEnFS' +
'JMyJwrEgEwSKQaRPzYEGqchLnUXvtVd3CAu1Zq8WcOc3F3DHNxdAqKzZToyXE/eT2jBOIy9ASErxijpHed2q+vBgaf/M2u7LrlSv' +
'lOJprnpiYW0mTsBzXuEq44m9aNS7bY6CzbdKnkYebCPvb169OzzEKh1PKiWp1IDnfLUkfKSHYOi7HekqpY7QIsH6OHp9Mxj2f6rz' +
'pPHE5i7mkgbpYsYQPfw0s4hS6DfrSTULUAFmZ1QnEaUTiuXzZxjXFVqNkum33h2U4DXKUwi2z59Zu1xGy1hXnYrEwnywZ8x42GkJ' +
'4zvY5fSSraTHdB0ELc5KOm5JUpN6s9EkSPntm2MnTm6Nhm3U6eaqsq23KcEiNTvvMHY6Tb1hCkQR+uI8vBPREIuNRm8gP7f2dl1j' +
'18iI6yh1WpoDfoJVnG3hNW4JE35k5bdkTrZrkxVGFiF7O9ma6GuqVGl6p+QZFPBK4R677dYK9thMqubTyCtCcQsrvEPeSwZQqTqm' +
'6fmR4CmJdXVmu1XJcUhkHp8N1fy/eXV0wT4je3BwfvHWStXVRMzHkXBMiYuD0Zq8V8cHpwOdPI5EHBwuYx85o+Hrm/7x+ds+Lamz' +
'04Obk6PTd6Mbk65rLTMjGaXIMV9BOVxwc03VmaML5GUWQXCAwImTW/aMtVutli41TsaVci32ogSc4OO1vb+4ZLDZ65Z7LoQgxgGy' +
'VMXaMXDzMfjSrPpmIH9sZEulVXmjMOn3EV9UKkqIUaVax9ulau2OvOOza8I+lIFPbvn9V0dEF7iqYe13mYW1p6g/VqxqvhCjR7S4' +
'JxvbN5i6NPmF9QxKgwCiIP2sSV7FvZb5TJi2VNL2dGOO7jxHCA3JinQuoR6UKQ1CXiIUyFrnlguUouvrJtF+6QlvNXfa8tptWyit' +
'kYulQKLDXonPI2rSQm2UZ/m1VLM5raXqhYXOl1z6R3ZVPhHq28P3dKzE9vWO13G3ZlnTqnjVub6uqLGEBs+IXbR1DMuyq1WCqtsu' +
'dbIERLSbs6zZdiv0oYKupTcayaUxbcE9+aVr6dNSi1ntRbUv42SsOiO7IVdNs92UP1y3KRvQBlKNfK+9EfjwNR3RGO+vUUT1ogZv' +
'16UMYKOpMSpYWWXXvtI3CufybXvws6NX46N7IcNp/NFufJkE4FFupcMrCBWFT1HoFMKm6L4+orPDb9jZnf9rbyVi8JG91ZzKYu7P' +
'2QsG3imNHJtfBZDnmolucJxf68UXefdW2/vepfCgbN08lDSlw+/7FF5bk3ZDe7tob+/r5JPI7fIYM8kuMNI22yGpDLHyvLsyMtMn' +
'CR6/LrlIljXbzSyrRl0itF1haALRUGUuUDLktuwE4M27vUnh0FbWmxdNjZGZF48ovSiL07sgA6nqSt32RFWSSr6l8H+5qETwmi2A' +
'BnlfyVzavJGgSLLrpkqkvRwS4yQ1iTDpUCL2eNcaSrtGAIapFXLoKzsrlMaRr65dQSqClyLNxZ3cq8u9FBVu1QoXVjHlhtQFm2yX' +
'1MTD47P+haExtNyVcNfYlab8lt6ToZsXw6P+6ZvjgxFVUONeKg+uckuV9qw8WQxFDKMKDV36oY3Xy2yqUz5xmXTC9RFvEZUPYU1R' +
'eVKzSPlEemsJQIgAjoT8fcECUeDcFgNoIhM4W94ZsCQNp2HMI2ApeBAkcRO3t3E/rx5AqbrEZSc10kl7inHMwhpJt+Yrdy2UA0BD' +
'nsL4MO0902oUxdmyYRo2joK2Mh2X+R3VShFm4TiMcJSpp0IOlv71EqxB3vaV924GOfzz3+zy6GJ4dHoASp0eAO3QP+8PD44VtuHB' +
'hlYhUHKSis7AMb7CPzR0u9df6u+3pJM9AzHfdgc1Nx7Z7ujGS5gUK6Aa2z9+6VGZHjnqYKEj7xha6VYniZnN0svdI9Bf13Jke20b' +
'bbDi7KWkFZ+wIkZSeYO0FVGacqKtcVXW7UZ2G+U1RMkHZNUgIXr4VOzL37YhR7th7v3P8Jr/dSLMwiAQcYM2dJ0BA+YmjJdcsQgy' +
'8Yk5YXCbEoGLbScHbMVXQSMNt9JM4M8wK/WxLzTOxMzMCVXR5hn1rYvaeBu2tVn1B3M2KfAvKTw/4lkGBIKHAfIwzhw9crdUBSrc' +
'y17P3QocpBTwQU6mIdnzHy3kRWu/ydBpgwa5cNX+Hy5hRAa20SEYdZzcdtcjUWyEhAmYTsvEZS8B6GjtSbiEgo5Qll5IWz3mfb/X' +
'NWH0jFqkUAl8mSfDJOe5gL/8ac2kgTR7FHotvmSdTqtV3l5QwlZIs8Sq1tj1LPmIcDdNSB8+5SkeqjcRybVq2eF0b+2l+QcAXRvX' +
'ajnnUvHrUmR5bW7SdDNQr8eVfXjCF6FeBJKTdinJjxIyCFhol01z7EHCIKNwSgEFNLIxwHUXv/AXMkw/S0qRjbjNi5Q/Ow/vtNDO' +
'XCYwTCzVQCySEPFpf4PM3x1QtHA/nPMSQGmL+FmSfBjQcipBk3hVCTjB2EazZCFL6aWuYOJUlADpukXaOiCZkOHFrnHt2DV6lRrG' +
'TpoC/BbYtKvKJmWLA8HxAr5YRPdOPgsznG+fEuBRwwyVLKhLuDrzl8Xqc6cs05GeBdvETpcGkpFZ9VcN1OKFaykHisoKa0zTMjaR' +
'9S0kByDLYhqKTHNISgjnAjTIRH4EzbXgkVOHVpGtxmoOH2V7Wzb1knVaLiNbrKlPbcoV0GT7rZaBUGVw/3wHpWh38J08kxIkGRxA' +
'Pk/z//wmMj1VmcPpsl9MQgrw+oynfsLyMJ7xObmJLA405sFUZOA0alqcLHNaZGfjTKSFSOunHEp6oGpNFTCzmQfBK2rZpoOqsIru' +
'm6YEfoVMyWbJAo8VmYKEaq3y3fpTV7E20oiZBvheqO0h1M79SETCz5O0H0VOw8OrUKa8pqUWLpYa0AdZq5FjpUk/DbKr8LrattOQ' +
'NMW5bFcLdFFuejTlxOPAwXqwQgrRUz4XBBNWr6gXWqND7w6sUqbPNrqVqtZCvlZdejWam+/98MQmu/6UFDHkSx9TFnDJ11afa46Z' +
'Nq6XyDRVXhspPuHCkCiALvGCSUhTthznqRDqwIfZE1ozUB7xrYzn4cmDSwFff3iW+Wm4yF8++eEZTJz4P8vn0csn/wVt+9s2DGIT' +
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
