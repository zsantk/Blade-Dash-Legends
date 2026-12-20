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
'ZRXMSal3V2v08aXmZHuDm4nqaOfK6MpqctMuqQEnkGAwCXY4GfEuD4ZO5ZtOPclPXQsKokw/TrbiIycFa2rOoeW0RmHJvTTb0gfq' +
'tncL3kTZSbi4lQ0C7JHWZ6JWRqwG9W3CXKEI9BrL4VZa38u8g6odGGp2oLgcwpGyqwLYiB7EsYlN6KmbUNwigVrLcUbJMLSCch86' +
'fbh9OPtdrgH7k+mR/XnkkP3JvK1PGHUm4QBe63yI9KvDWQntcmg3UHi5B4tErksm4RK67Rd622qlnH5a4cJkU1ojFo52nTxvlAzF' +
'r9cuidCc7E8jXAjFd3APTh7784h66tORC08ZG9xd5qmhlaEbS4cMuXSykJW+fCV9ryXvxFXT7gO9HVuBMutUO+tuOelueBGlVHAL' +
'muBIHetlelZtCWABPG2Qr85G0DLjnKOXL7dUXQIuelzqEOa410R+ti6LMsfVzna9yxTKFdELWA/1AdYB5pFwX2Zdnb6YJ/0NWx+h' +
'q914ye/ZSzoxCypc2gWbcyBp+5LnbNAzI8q260mJ8PhFwxsTbJ4Cm0XoRg4xBtrHySE1bpHuQYR9mucYJB1tDdSjL9PsEA9KP+pK' +
'jCp53C9qsdWSg1WyjX9IH4a+YCKGFDAMGOtStvZT3pIPp/5k3OH8AqvhSNIT6LnLuq7lTxyLDYbY6UsCWbAnT/yakBh6v9bESWj4' +
'upSaum9/ePvpv3/zw7ev3qKy7ss3b9++fltTzeFqLlIjS0HiBo5d6PBK/ZwRbT79Fe3gXG8nBGAD/Gi+4IDbaTQBSAUAOc4BvnAd' +
'gcEcPBkOn/4FQltzQPNJOPrxTijlwDsCVG/QxjICi1alaENI7xx1PxEa4WNsuUSZJCB1J9Hh0z8XGsJZlM0QMgXV+p/+sjpGxEi2' +
'+ziLFmlmfEiTBTaOaEO7eJWlllUq0mBm/uuPr7959d23r1CNdvPj62+Nr1/98NOrt9+/Mn54/eaHm8mv82gfT3gArcduCAxycpMl' +
'u9UNwdGVSqCigW9+ePP9G+OPr4yvv3vz4+u3P72qGrEXzoK5RSPR7rCJs7KZTRwtRTPfvfnyjfHqu69fGW9f/Ze//1FqwY2o7dhF' +
'CwhSUdTfg2ZCNPDNt9+8+uEn0NYaf3z99vWPP72Rm2CuHRZN5Mdd2UIe7RZFA2++e/298cfXxlc/fvv2p1ffGW///k8/vv5eagby' +
'sLvlhOTrKFtUDeFfvKU/vv7+0//44ds30Jd/+Pvvvvr036RGnIUdVX1ZbqJtNZ54O4uF0uzm+1ffvDG++qcvX//Y7Ai0weKijXW6' +
'ScsmhNIPV+bVtz/83atqdf/4xvjm9Xdv2hY4mVcdyXfpQ7Ewr//h21c/ffpvUP3Vl9++VSbEd2xnUY4lqeaVC2jSFvnjG+OrV29/' +
'ev3dG+Ptm++//PFbuR9zO6qamUUH3T779vs/vf7x1R/f/Gj8w5tv/1hVZq7tVZVh+2vX5O3rH199/e33xlevPv136Mvr716//enb' +
'V9/Jm8Txba/aqat4U7a0jKPDGpZG0eAVlv8yrQho6NKlsYq28ffpAr31jrtFvEx28eIG/CaLN5wbzNc3wDkrGkGgkRAGqigDs3g1' +
'lY/uu9gCcvZDtAXXoGoa5YOiOa+FbiCfxjz13vAtqWsOl0sW+87N3Rdt/sSxdSJxAUSO+fvyYWyB9ZnkpfYhf4jO08bdx6zy9hsL' +
'8zkm6tlHRvbpr5BvOd0tjhweWuQMK4lxqSmcr6ZZvLJgzIWKSecHM++CY3KBY3BKw2lDX1h8AAbZovBjkLPNLpxjxO0k2cE0Or8v' +
'jFoCMyaeNR19IUc7OJk5/gimUmBHaUuGvASUZqK0016culiSQufbCwHon0+UPra6IFwguHhebwp4DTcPQJJwFT6Xr7xyW+QGaJKL' +
'GNNkeQtrBjsfcYnx8H78KD8DsqI+AXolu69uon1zzzoWK/ZsUKKBQMLjXlTEajM0uybrrSD1pCd20kQTkljv8svSc3pso8OVrGNh' +
'4MNOADhorOQU062RVinQdI3q9W9ZDCFSqjNPJKAn2uBGacIsk3wx9CEpko1/9lUMYWdjSUibBOD3jIf8dVZzIKunDcVhw7s9pSHY' +
'izIoPSYm63W90av5muusaPo0EVFjm1BwmbOJ5XsdeSWlYFuQt5YgUi5V9JvWeFt1qW6pO1omw2AAS2Yuk6FTK6qbnVsHK4UDIAhi' +
'JQKYrFvPhhdu2Zpba60+SxV8zKOEm6nh7RuX4tdZujtccyv+VtdgkZH4zXI5/ZWbRwOfoPnTC4VvMbVd4VY8ZsKh2PdJaUQM3cJV' +
'2HXRSThwS/dglxE05GITaKkNmXADpjQkws4dMu4GDT6CaKMeM8k5OLQ/875en6emGCP4TJjUH2kooTsYitRyYCQE0ee5Mc8ScGo4' +
'xNtPf0GjB3e9jcpczLcRF5wwE1SyO1Y+D3UbiNJtRtZcS1E7V7ieKh1H/ld9hGygVqvTKPUS+Hqb0fBmIou1PYL30zxBmXrAm30J' +
'Jk5r7j4FspESyIdpQja4VpVbbebkOem/EtrzjCr98MiY96Lk8arfWmDSH3WdwzWUOqd6drZEivZ1LkAOzSFmuYWlX1uCfwy9xUTR' +
'xcsdB2Gy3Gi6hA0XYtI/bUP5HVoYmAJ6KTDFs+UyjOzLcaGL6yiD6ygDy0xWdwHMommWPA+HvsVCZ1TMu3WhkrPEt8gAoE2AQQE5' +
'4n839ftKBWarFZjdqfHUrqxyg3dEPv7tVtetrYblX0AaaEB8YrFWuqAdK8j+KgXlsnONYUZlhQq/lk/r7bx8Vzpbk9JT8f2k2TgU' +
'nIdFQRHV937yrjw7CHzrBYzdvNeRZfj6O/r+N5lqqm7rJJma7C5JXkzh39rGTtZTGpi4v6JZfpskA0QcbFyY3ihJhhSsiYqra1eE' +
'BsilZrLuiM8Qgx7caaIq8J39XgvXllyYZD5JhiEClCnO6vB0dNvcCy8bgw5GMB/Mcif2QBmK2lb1hR7f9pajiWrElrPpx27E2MUw' +
'IxcJc3rTVb4YBkpGaq1oAVG7wCwzENHdq2xjUN0hpmIag5ZAAHKubikgJm005YGY1NKUfJ+xeBx7s5vemxfa5CgkHgIh54thu991' +
'TzuQ9NrFTNvM8rElr9XUoxckeBiJVj2fcpOAoqUvtUy7N9nsaaQkQBe6T/+K38nB4S3eYmLP4+aQLMqYuYLSpHCBpskL+OBdWpEa' +
'fBdNi2N1Sy3qjdJkaNn+YJQmz6G8uFoLlZqUIEB438N1mEYDkL2N9Dw1GauoFDxnvpw8c53sFlP5/QvTYp4OXYyXfWk53sQaewq3' +
'ifOLplfUzfMLpHyICv/as0K3KrOmGoEgPZFUgR5KoyHT7lVNN17CTTKO5+7NpNmflzfP/PHSjuKbCdrenLl7cxGD6eG2tPVuNzX8' +
'F4WOld/nF+ETRk6VXBRNH6Ie8SXsIxcQ4CpTCoDlcpUgm+pJDwhnD+qAfmKE/aBFXKm0J6Wf0bhDe6JP6ACz2u+z0GkIDxUdm/Yj' +
'JrUYSQHTziG0HSdOPwtozNGqFK9f5wt3Vm3oHFYK1hoHAmk3mJDqqtfwBsswBHINr1x8zAYBqhlioAGMGGB+IgbY5iYYA5jsIIqp' +
'imPQZn5TZo5b0l6Wco167NG89bI0tEuCf4PHrD5w8RGqdpf6UTA1vqTWeMK6L8R2+FGNaKqBfygxHHbphzSfGFEGYRzE2KbZPF6l' +
'ZaBBTCCEAKIB/3xERZUIFQCDd7z99G+7BCKhkjRTwCBAH/dD/PAagoIUdZykTvsMbVTzxAm3QXHUOgiywwjXiFXq/upvVNzdvKTe' +
'pHoGOrybl44tPUIlHj5jjPhtHtgw3Id0Joe4AfaduI/QNaTKKAB6v4pVrabCJg/pbEgtKY1FaOwjYBpKoGxM7GRs41O8a8ueBSZ2' +
'NqN1FB7X0nK8rVr+ErAa+JENOPRs6nLP5jQFvKlNMgyJsV83Rk+tAF7C1TT0+y6YzUm9TzYnk3qE2qP9emjV3wDSBby5iuNtfmFE' +
'HTI2NR8Y0TFxbFP7gTI0MJotPv3bNt4ZWbxIdwuebwQjBY1dnO7k2P28NZoBbGohAQgfRlhxheeajDA09uYOZnzJNRlfbJd69lyH' +
'KZj3ZXwxA/g06gmAvbsOuJSxMQH3XjQ5dSMFalRith17ka1RmjReIPHzLgAHHCs8iU+oigII8I7Kk7Eo0cGztMSiF/psTEWaiSQs' +
'Hz79JUvAFolhthqQYXQacWnQlbgVYQV5ksknLkZzLdzmWshhnNQD666PChbGXPeGQM6PVjRB1oPTCMdHnmbm1Oad+sTvn/dWZEZF' +
'aAUyoXyN2n2qhJK7Uu+HChLnQxoZEcZhLgSyCffwgsA9lfTK9Ntk9qhxBYAjnScDHilmZVHKAc90qkNJecYi6nr2TQeMYmiTIOAM' +
'qO+1wiherdbQ2HXdChq11cxql9ZZENBdoG+XWHUdn9iyTdehJOipwiASmNtqaZ+1mQKBxRGE1xtzZSj1mQQ31XQkoRCDQ4tPzDRA' +
'U8+cBV36MRDymQYT6pm9sD3m6ij57AIUKJuAJ4d/XeoueQO1ITU0oATSLN6sReLm4yJqIXa1zdtCuMel9kpGcK3hvDoEI9afRjMa' +
'X2h+4ML2VZOOv4zivtGBJ4Gvjg5SgplMHbIH37fcp46w8RXdRy78hnwz2MQMSKBcDHKeNX7xLWLjQ7TdK5hKrWgRrRPlEhW2A6RH' +
'aiuPuObvqXOEikO5Pb/WfoDtX7AGdYYbz2zdOnM9kjXgRCp3G+DXOVegFtfra6trbj8hAUo3IPeyy+MVRCtCwGjTFa+y6YtFl1B0' +
'grs8+QOC6JhmDUSHTc0cAn14jiXZs6CUGzwoAR5LVbolnl99Sh2sXOohG7kWa/x1mf4IdhcpsxxlUvqkZv7FHOIUbp7ZsTf35qAE' +
'tENn4fpt6RZthnCoev3bql+xXXUKM8Jk7dS7i/ND8q2JR3E6RJjSkc5YpFkebbSnt/6NQNwRTZa9CcLpFuZdyV2JgrvS1FP9lfAd' +
'bI1lMqSMGMszm4banbGs74y2s7A8waIvz8qJX54YPDJVdnR5YiOvLNqLrnSBRLD59C+71TEyZsnymM2VLKMyx6gZ4KD0meKA9U5P' +
'GlHmlmD1jkZsZIEdRByL3tHJjYyxmR6L3rkAjikkIiZO4zQKNyxhxAzaAWwZR+gsoOl176lHfFKa63UfYgTsQmVPLqfb9Y3tXyTC' +
'KmITOMai503pAUCY5bS6VHAfsotBrnly993qGMtnoTABUVpYephdgo+1HQbmqkkSmDviLZMG4JTySqoxLh67Eo74pXUo1fr+PIFN' +
'AG5fObyou1AFQssnlF0tAoLbXZdizq34nm20O6RGFuWrGkrjtlM8cICyO0U7W514wGIaeXCZNF/jgQ1sh0a6A7vViwe1AwtpIJy2' +
'ExvAiQVuvOu8gXyHTsWdpahPAGgbP9YOx818Qtv748P7osdf9CLf9crGA30GioZowxPr7lKxylqOtgBUaQLR11+o92CLZxYAFHfl' +
'jNJUAuUW5GqmV9XygaB2VtJebSJrFrcMfPrrIZmnUqZGSDnzs3QQNsl2djsnIS4eeFKHSKIZWu5vni3GC3fu3fxtk8IwmzgKbw8A' +
'wY7dkhcmzWZ/aovQDC+I0IzHC++K7UDtjiViIIWYjk+CYdGtS532pK9pUNO7vkVp9bFi4G7128i9HKRzHn3AxGsY0Rjtj78IHUHL' +
'SYrDmC3sPmBd8CAZw4antEu5UdkgET2fUSjvW/o0BnZk+zTs+zI25NjEIY4Vdn27reec7gNr73QnVddvZCDKikw35iOTH7mQMIDR' +
'p/A/FJzMmFux9arsoDDvB7AFHSDW4IC8e4cqfnRIMKmnyWyrpvwoX1GvzhMI/lpmsYrp95B0iA1OgE/WZqaY20uXXQIkisvSdvMg' +
'0DgBgG2/g3nFuLEqr1DzDmTiaPEsQR0XKqB9Sx36nEvuEjuMhvdBQ6+e+SkdGx/S2UByNAH1T5yJuON9vMgimRFa5Q91LbeoJ24H' +
'MwT+YJU/DKHr+AsF5gjm6+YZm7OlE96oVcZQwyyrmPU6DvPZ8mZQu7UAXnCT5jlE7KOx5rgTGKhZCqjmcqejbDuNrehw/9MfbIih' +
't9Uuo8ecj6TIZCP4POajItTDPyB9J2h4Hcd3lrW+Y0CRD2ZL+AgxXZNXZ2P+gPIHogl1+OoedxYuded9ZAu7NS66ZRPIE9KVLLKl' +
'mbJ7oak0ZXa11ZpRsD2kqZWSOE45u6pykBLGpOeX6ceYo862ogD2+DtGzbZmAeQrzfK02jwCqV3ZRVmrQ6/JOPcM+dgKuSvTGHvd' +
'yF1yISDTodE9Y7HDnIXuPZwD6tGAahPMZasLKCP2kdW0kCYbN9TnqqgHLqgNbHA6VgXCcU1Ug9DS2hNmE//J7L4voiCZPp9mG8Nf' +
'AWRXPkWjEhOkxc1CGyHBdBEAQWQ/yZjNVOV3UDdvU4ewa1LaeXW+Acwidt2WeoGYziNZOizYaE3uADsZD4a0SwipaQX8+bj3cwy5' +
's2uEmkJft4//fIx3kREtj7sFz2ahRhM3KDAn8P3pFwNiurDB4d5yr9/B7tV2fPAccIUdH+NOCAUUOr3VYm4vKGuoo56Sf9NkoVUz' +
'PknPGueNxwgmucD+zQ8t5kNNlkCt7lmfyNArZO537/il7WN+T0zq8g61HGOM8TVdT5fZfN/r7b+HNOYu2WNucQWs6h17T/bvnPfq' +
'Q/s9II5B6V4277E79VSNd0NXtsp0U2LKcC7u07/Pk0VqLDfHA6L9E1D7ZwW2AiBPl4ySgGqGpdE7OFBXo5MPB0Nfm3TaCvVho7Le' +
'soAa0x4GJYNIg5x7F2cHjOLYb26QoI8EO8R0uxTPwA0yjceHPxh6wPMT7csRxfm6KhNpRzewF2JZwL9f7YXDgFPVvGzvRZNWImu8' +
'7gLQcEIZQGO1bkPcRe9sR3ho+2VKmEaFCnQXwSPZ/0feuy05jlxbgu/1FVCXVQVJOJFwxz2iWGml2yl1T6tkVerJlqWljYEkGAEV' +
'SVAAI0hKmWYz3zDzA+p5OKYxO096m9f8k/mSsb3dAbgDjguZqXkZdZ/KIOBwOPy6L2uv7bWyyDw+dSWRsZE+gSeFr8srTrmnMXIQ' +
'DYjT63eARMFkXiaK7VHvXJuUiWs7R5GCn11+ZZWw8gRa9+MJIJiPp6bP7PHMIPhsAnfAdxTK8ZSttzyeGWggUWtaOubjScSmAW77' +
'EVxnAAasWvPhNoGszhukh+SHemwJoueAcG0VGy/xX1Md2Lthy/GZ76xH+yWHAicBDBIB1SvxrrLZVEYfhhUwTPfo3lBBSOYeBiN4' +
'lq+LJGzKUVdIPn1EiQ0sdH2mbLMlaj1/eY6BUBphycTYZCuA4pMKDQTJZpZAnLd9Vv0iqzx7Rs7x1VOcPyY/QXTBYrGgr737qlny' +
'ScPLm5XtoWlKmGqy2UrpSVesme3Jvx6MgcJCzwbg2tr9HxxFYBdwHaK9CTuvXmcdSJHsdSfE7FKeQ3S/SiqD62oFfAyKO6I0BhR0' +
'9diVu9AJceAnBIKfWkjw0/a8mMBN9npOg3vqTU34+RVrADhObZS4KPhakCbf2/zRbxgwjUt5XIQZ5bQ9kwj+a54OT7MQiA/KH9SB' +
'0w7shLzGuy9pzFwnBAAHtWnIgruOUEY7tjd0NRzjVb/JdIjj9MR7SXsmfvey7/BkiNsrZ/NpqTEIOI5LPQQNtm5zi4D4VF0BdBuG' +
'9ppq7Umn5SBAHMyYSJ4ABBO2fxW0UJ6/7jiMONoVt5kR53lySMGtNKAmgOFv40aNwIUTMuOcNuk3Pvy3OWM3Zwx/PAGNzRCS5LQ5' +
'g4wlL6TTBigt58yZN+fzaQPxzs2yQQVAHJO7q9RMk3KH7fhu33HcZMgSiFGzDoH/T4Gbwxt3GKnSEJKEKVuJ2zRHuB4yJcnefzK/' +
'3XOr7HyjUKkNVwBf8gOytd80iSD43m2A10sPzA2YQxDPVWsaZPp0VMujWwWCf17sKRidmasC79Hhp3pG6ZgPlM0MqHN4AhZawl70' +
'8QK2Zwf2etDJhmEwPGTQH3LwaeEisKj/HJ9aEgaDoC9h0PfuqTVgd4MTU4HMujZxzD9DrrvGeN0MQuXqnPQGhKU23+HaOFBDb0GZ' +
'rSFT9QbJYqyq45DI1gjkIiXmmJTsfg/xupSVmBEHAV62Nqq2O7hRY+UAYi1JIoXfmQGJr2CDvDdWT/Hh4z+eK2ezYOslHORIjH2c' +
'p3+FcPvEiNfxo2Kxf8pESIZG1OR5ZKYzTyemzp+qXJrC6cU0YXB+w/PlgqIHZWe+cH2xWYQCheUSvq3XeFLxkIcBWvVD8+ZTdMl8' +
'6updRiymvj3o6eY1gmgDJkTnBq1lProKDj7N00fMKpxKOBvsx/3jEOqxBKE/7h91ICo/EXjdvU4a4gGSOsvA/nEwxgKtudS7MsbC' +
'9jA2HUxa2mC54fMsthObg8ylSGsH/IXMJ16vpb4VvE1hmw0A0VCPRxHzDMS7LIF4jiGhC1hVKBt0Q1KPeATxYn0ew08gynL7MFIc' +
'0uZcB6yCEBrCtNF3A/go5Nlubi7gVGSSV9ny7mnDrQ3zYoblQKdg4k8glJDmsq6r7JUd8a7SgXvqipyxnY/hfZvRNvYOXFsDHFq2' +
'Y87UQFvHL294KjZVXGaWPyJxsHY8YM+HUdmvILNilu+Sq9FHGsAIdbrBzoAZITToMwRSShx0/OpuhwBvoBKRqd6WKJAiw8oE+DWz' +
'4gjnXXX06YNzxCTq9a9Rj0SWfxP4iTI0ovVYwRoeLBoCZAvB65wrnlphh6mnHL6uxN6jjT0gAlN1dgYIXnI7XFgNaeOY5eoR9nTs' +
'JZyGM6z2lz8dNYcYwMVddPK3bsMh5id2TBMtdP84yrzN+hG8YNt2GU5ruxcE5UTA+ej0WMrQ8RwQbhTtRxa7pGrYDdZmj1Mn08Ae' +
'iYT61LOnF9aLXdeB6x3p2UP2CUnmFRkoVulqmx0SDrHcxi/xvbFN9kDYIfa6xEiKXfyIGSC6A08kUJerSrHOAHYLYBsouDqzCMQP' +
'/Isy4kAsNscvuS34FpyrXHAVT81bj1EKeQz08g+z13Q1QoaFGk2XOD6JiHujEDuyjvrk36YveVICzbYNIDRCakAUQRp3E+uHvyBU' +
'l/8S3+/GDgf/a77fW7lxMIiThUqZXVVqk4hYzighHJPd5HXbcSak3cQVYFooKVHcShpPNRuZn3hxiDFIrdsI6nTWbOMx7X2EMwXU' +
'ZnppPR2W1iE8yAODxdUh0bRKWTfVgnwGjfdSfrvW+TTgeY66ZQ2UAZjdQfjXEV8QkoDYFvVmwsxObCusfnQA3eL9I2aDXmXPORdt' +
'N+kLZLBcJ5jjuQMbI+D7A64Vu8HZAEhtp4FEagSAU7e8MtpIJokH2m6hkXDPDaxuCHUtt9kXQFdAdEj8kgISMAOSpAPmi0KiCAUJ' +
'GKdFAjRI23hXu7zmzL+f1PoAu7fVfZJxIgHYLEK+Gbkm1gR0h05IXH7R4xf5zuG5ru137Jxi/Q25PEMSqBUD0JxjPXsUKB2pU6sq' +
'mVKs1RtWdA8acX3+rLa9UAMYr4rvYbXVbjhI+Alv3Wo2FAixsrXOkNV2jOTUCKUDKJEwqGqx3Vw8stU4/PBWuzja72yeJkDrUQmG' +
'ZJxVtGLLUnF/+3aOsKh35C0IadE78hZm36cgohwtIsp+h5dVFkHERCnlR2GiGlSKbSgfgby6gCIwio//hLON0xRoN6z+cxX1aLDX' +
'g8nEvf0IuWWgOtK+VVQMXRbZziXuI1AHPKR+PyhBbQV/WXf/8BgiIAIMxppMGqKdD6RIQxtUgEoE+C+ca1o/IqSUYaCK6szCIBum' +
'ohrrUrdQkGCNKooatE5H1Tqp3Jghw7+ykw6a/SmitDCvTJOqYjRseQzT/twlrk08+zMY/TF1hqQA4W/jMdnGx3SfFRnkVeSYRpBP' +
'2kkcZQ62vzzHxZMc4CczNFlUor59yg6szx9ApxWuoe0OqM03nM+QzfmbCf9HOueKba90DZhhkK3rgOFi24GrQ8Qw5g6yeaKfrgcs' +
'j7TYwiRQXbHtTGdPIfADSjMtpK4YdXIydwBSB4BpAanrD0EG3cntL4UBn2TglRBCC73c2yzKKQbUqq71ZytDNEqj6KWaDbzpsO3d' +
'xpgjH4Fk827znZT/FEB3iOTSW0vBOuyPJuwLBqKeYTd3+1KisoEwgYGDRZOptuo1AIUDvRBx3pG34EYBMA+IQTxc+Ur5B7PPljJO' +
'+4tcE24iZo0gOLyXtLwRAAntCQkmV1wz9LR7XYh+XmI8wYT2O0JCUSuS1cU+bVGzbSfF6nmdpHkmbd2/+elX/+3Xv/ndjz9gVlFI' +
'm/oSb6EM5jjNdxiAYxySAiDpJcVQAoIc1oYm1jwp00ZVlrBsh/H6ZYJUyKtqxMYG86hyDveP/zCedzGQvifrxDJ+MOIcHF1YPivr' +
'q7S3CfDZIpnt1NhlxRGA8sYWUEjLbfaX5yReZw+ieUCcu8PaCLykqgtswpmxyeNVZumtb5xPgkpnQdIZLqmEWVb9BDyjChy2NDV5' +
'sC8mxWmGbnf4g9vXAKtBV4y2rHI+bqTVE3P1EeaxpRt0BCJGLvU2Q7sQrw9cwtzjeJNJ7opK5Bi9wzZe1XsZ9nMvEE9h70u0gXme' +
'GyDMLtEH5sVs43q6+2jJcmno2LrOTEZZ7N0KSqS1nUdoXmWsFYQHZ2XXY2hqooS6n3SwMbsTqBV8orFsyFTGShha+2xHpIVT3h8X' +
'bQGHptNVX4guvA6PEKQtFfvWRGwZL8/bfZJ//PtLsjU2kAztJS0+/sdLsp32xTshg6MTcjFhxLSgFchLI1G5mLYTxmcAR+70CUAO' +
'ZgmNynnU73asjWbbeP/x32NiJPnjc7qOjQPk7IN/Ygw1Osa5sjbzJEaMeOUpd1uecjCM0WjGi6KviPnVL1/4DcXG1Gujkh9TzVPi' +
'7ZDF7H7eedbqaUpu4fwDuk7FFFr+7rMNJOHG7bANNDxY3dGm6jxy3UYzvKZb3m4V8G5xz+vsN8l2lxmbBMJwualZpBEsT/UEVk6W' +
'tzW7W04k4GMAMKyFRp1rgTzyduf/612M3igWNszL2+Gf9XzcBN2eBQ63MStRWc+VdNi9vCo18kjwYTgSg5ji+keqD2BZ4WQfZdYv' +
'CEt6UMTIH4w//vDjj7+ppMB9KfHdgyAGQt9fnhMhsKWxcWwEoyy32ernf+MJPvHv327j4ulbKdqteDovaECMAhJhtnkIUS/x5eLd' +
'tF/F03nuk+LpAiay4ulsUvxluqUqCQ83JY2qha+r+Od7MFX6y7DyhLWfs7zGg9h/980Nsf0gbQmHim7/VFOLjdls6jYwdh8Nz1/o' +
'IVf0UPccxa7zeDFX6sg59ZsCD97EGk3G+msMxVhAhXPKf/Q/MuePOPwR/iPUtGAeYOuY218bL+V4RNsLV69DecNqTCLMbKKMWRv4' +
'q6NCqzZh0JGSPYR/rbNSKevkRqgww2NxOWM2w2DUZDJ5N6rsCdV1k4a6Ccj4XGLNZ6jNK9O9R9xrPSQqY41jZJwxvOy6bgW9/kTa' +
'zFfUsBBXM2AYEu51BWkOJ36t2gOeS9fvMPv2mnlFYmTJXFAloTEen5M8R0MBCAZJcUCBYL9J8vz5z1w4aE7Gtq7tyHbXQWoiVBsK' +
'zjPk4h8g97ta/roan+2QefXMvPmQ8LpJ+kJWHJOtbGkbAW1zbqNnUJnBK9+7OjYVezPmcC1yCPUrWllci/yymFNqFnk6nNTFJkV+' +
'6YZMFvnFZDzPen4xg6uyufRUXdXcU/EHHUrepa7jN9DSCMoERGJbv2luguXsCbgFGwA/HoYBe2hPa04cITh0cwXxFPSgkFZbVqGJ' +
'rEexgHP8Fk+P2oPd01sdilFx8BjsYzdZe1qXGIn6NMgILQ3MJ9FNFGeK1H2LM/WzEnbi54xH9jW0YrGFyb6ptubbBIlzpgEazAqh' +
'tQaEOdUPKnYZsWn0a77SYx2ar3cPMS//Un7Ouadqk84IpXcVrf2EjQenjwhrBEy63wxaxBxcSriX3SiCiGS58TdC1fVYBs6f+Yls' +
'mZDsHCI96LCzvGTMBE7GqHzGl77oFtZMHxmAgPQSVkp0E3MmusxDjAoENgTnBvZMSEXY9LFH4kv9Zm6MaExuiU/j0CyQRLNAFs1i' +
'mEazQLLMkAOnFRbN+k4rcb2WRrMcD89CZxKnxQAiTa9hhvnLc7LM4y6iDSdymbsZiBaAFQJzSLiMZtSymfQjUONhx6EqrjfFeCM8' +
'VetkV4udOsFROvcF4C820v1LUhzTdXxvHPME4dbcMGWANYI7al7Q9FnZN7VxmsoLgUqZ5zyBKBnCf4LDENogNULkWxHJG0sTiOLk' +
'WGtzTEG1s8hstYO9pu69rY8bTOyAunf9aDQI9QuJFXQoDp8j71QgxUp0JpACyg13vi4zT3nIG8t/DzwKIbnU50VF+ing9nBHpLqi' +
'mFUKEMZDCah8sE8X61lE3NszUOHx8LwWWefQmL5OhJm9S5Fw1nbcSgfpXX9gh/1pGICnK0QcmMyJovXp+yMoBhsIt37o2xgjKQDU' +
'htulmnEE++i1TwHJyvinrotsE77g3XOxet5mherdXA9qtmh+XRcnCMBw8Q+KwboRqVa7+kSAem31xFx9RMytpus1Be18r8YSrB+H' +
'EiNU02utxfRShlpM6y7XcWyXMp2Osx7lWfW7XWg2MrlhIKnT8qw6PZ5VxreH2z2rsLlGkNGN6QGk4XWe1XYYg8VGMOCJZBs67yqH' +
'DlB6pXu1s0Lkyqafe3MIByMbXR3HVjCdXc0oWhNO7yDsFwhleUCWukpVbQ8IKlonclsB5IMR8hg531yX5NMzXh0J8JKHiP3mwiwD' +
'sFysgfnlM/NwzutxaHnJm5fVhIh3sBM5G2HTyrsO1skVeKNSCF6v0sWcPqxX6TcL/EcyMvULA62GmutVOnOkgqVKFpUFI7lgJc8Z' +
'3Vmx5DxOq6d0kyeFsXrOX7roYD0eoDSAIIeg+2scjcrqH+lnbPCg8U2xcfDf4qIOuh2MGKvkifg2/5pcdWBE6nRbOlgpMNN01Pm5' +
'pQWZMcB3BA3NeNIA3tL+x9pbhqyheRhloFLqSBmHkAtx9QTuzHV/QAP1bcdejUHTc7yEcyPjTrWYUaNdH8FevD6OX8pAQroGJbZN' +
'H+xWN5yGkm656jMDgrS0sG9iyhG6TdhagI60i4w/g/ph8yGAbFy3z39idIPnvzAMgC7+12xfHJP818kxTreTFYHYK0xovH3eJcQ4' +
'Jucj4AcBT5nswHdSIn8PWW5UGY8x+SPOLpyivz3zmr5oWazSzeT5YHz9tfF8sB6TbfatXerSx7OW1SsiDEA7Xp0z/HjWwL2O50ZH' +
'Hc81otA6k8S6mA6b/USYPftplnCsPfFnPym9V7VB6P9fVDGvuIpeAJO0zgpjB50GdN+bLAddepIZy6wooIuMWJR/BI0cw/yO2SET' +
'AC6cVMk2PSbQB79IrLT4JTz49ddGYj0dvkmsXXz+vgQOI/bgxBZeWLdZyix8AZaQy7xlnXhNaXjfTNUBUoMaJv46DO8DNq2rnlmh' +
'1J3tjI4oFvqsHITKEphY5/nyxF4xsrwwsjyxmpBfqScBItHT+/dyZjttPSaFmkxKJssTm7PpbLWNd4cJ9NAr0UMAvJwKzfjDFx++' +
'KM0ERgXH/WW2vuAs/FvZ77t0n5a9DV2RbfgKEJehZ8pqSguPfB8qq+ogYlKRsu9+IokFyR3KHEiV7mYTRbHClmw4fkTeTrjhvfot' +
'U66iqLlL9xPL9Yh4eFan1e3ddPuAtvwL5tSVVoQj/3DlH71JRhtWaWkH3eTZX5P96G/l0ob8OSFdu5v4is9h8ueE8ueEn/Q5eXJ8' +
'zvflvlBZBX8B/mjcYu/4Mi4vbuLi2Li0zJ+PEJ6E8+r3CZ+oYtMV1Zebzk+QUCAm4l/jf0622V+NxPhl/nyMdxlY8O75tlsYf/jx' +
'4//+hx9/98NPxoSb9rLCOOYf/6+Cf0+SxzsjM3ZJsStT1KGkmuXGMc8g1+jUKl+zKCndMyPZYzKuCvMONsSPfy9WMaDuP/59m6In' +
'nVuX1omxed7FH/89fhAtXYgzYRc/5qDfr7bpvqqKZ/paPSWrbGus0nifGS8ZgtMTAeR7kD/UWBi7uChi3oT/Gw0ZdUXQcPB/oJUz' +
'KQ7A7laQUuKpzyuetCODDRmpCwTUHm3si2oV8yNL5wYT84sfshipVczEki/ESdexZYoYkp6j3GGk3p35JHnNgnsakU5RC0+AbLnQ' +
'QM0Yf5tsm15my5mApkr+u20S79+/t6v6ihNtmYOIoeGoM6vYDvFkyx8ptFGOnkv3Py8m7XykllPDib+1rSj0pq+BdIA/qgI++AKT' +
'0k035h0M6/b5EcRLSDKPRi8i5aDuhk9D6k+OnmZj4dPU7cc+A1VJMICeJpLDVJujFj3GPTzxHhSJaqr+KnaozpcQ4Hv6iHYw3o1y' +
'LoVho1OVyDSB9buLoat5TlPVrNhruWNy9JyOi2/JqI+GOz1xsUeZ42huI1GfZ/v2Wkv9MS5eoj+sL8J8p4ifH0h4GpEhuiSwq5CB' +
'N0I2dsgj2EEWANGKDlcD+lpN0Q5LPykY0eMBnV0xG3owICT83GPWd5gqoCfg7CHGDhKGABYGDrh4meScIAO35e6VGgqnaeiNWqfA' +
'GNRlgkBbJAfb9IwQmtCCgUIM0V826Uvp4AKWxe5uj4dYl0iuY0zERGFss/1jVh58/NiWTInSiozpYm55TVzydGY5HjFitphbUeuu' +
'yfC+alSMcCbNqV1vPDGgm/1ZCRGRAjT5nXZpFnSVZoHActtre8n8Vj4/5JWTKqPTGa0rkz6B32mWZVFXWRZhFiTK7ETGPmm0fODS' +
'CO3+DBW9xkw0ZaIhs52cY9HVYOMRYHStRg+h3h7P5PFiprMGkeLj2fQtD2450s1O86ack9VsS4EQ1YjmJr15iXfpWIa5TrOhjfRy' +
'sNzC/kjvCHNsep1YP3TPMM7j3beHB0Ru0afsmOPCPng68K4If8YTBAHfIVLjVTnBNUSAbgIKIKYEb5+RURxu1rY+I/hwlhMWkBAw' +
'BvZ4IyAAgJitsbaGsbe6PtUK0s4IgI8/Q+HydqxQBD06XMkQcp6PuW8DjwWFgP1Qhy7pp/lG9kivlRStvDaAS0Fls4KlCAnfQmcj' +
'YodBF6u0MAyoKwNgimR3yBMQ6dZpcYhzCWoIeVzS/RNXrV6SbbZK1zGAVXjUoh4/MCoPyQifDyYQ2QLsqZU+ZHtZzJltblPIrNHW' +
'K1y4U+pBQ6F024uCk3Ls+aSqKeLvCKZfUXdaluzYJYWfHU5k3l+YGUXiUyxPUMysALTXIJiJv3yeHQTWCnVZM+Kao8tPtHqClk+g' +
'685O6Kor9ytlTuwNki7zGoG/0EULP7spcTX/kpG1VK5/biCIkzxbp/uP/2MHmeIlwWUzPv56o9kK6cqJfST23uiYBKlNY65MbPTa' +
'RKxPgrJ5HCWAUr8byw7Bc74Sfa2LxeM5zHtLgTiGEijtTSrGeDzubXhFeTX7o+X/TZyeY2HfaYv3DSqKZtqtoXxcOu9KDxRp3oW7' +
'YGQueJS98SnrS/kb9lG+F4LYvYXpC5sA5AMFS1xZTJ7PMV1oBXGPGJuYLSymFcMbUrhIKx3UwuIGZW3EpdUVVBebBcH72CrIABQe' +
'tjYUCU/uk1CuCERstxKolerwVqs0czpLM77/UYf5bqzfy9aQwmQ81bgneUrOi86mGEsQrNvN6Z9RyzNZXpr05MuzSR2yvJhUvQqX' +
'SkTxlQF6KH7rDKXqEYzGu5WE5apOsNIUFE5nrlY4s5fOOhojnTPSG5soUlWbxeqERp45xb8lquCuh6jLH3KJHJo5mrOzHP0RiL5+' +
'mZ+T/zu8MSj9+yO+APVbp/4C1/JGKvEKbISHr2PYejeYX6yOISg9wuMo0sfbNyff8m9IOXHlJh6M4s6cO1F3qDrwFc/dqM/0Ann1' +
'EGfaTfqBFHT4nlsiMpQecKlNBwkFQtTlQEZCmH1vii3dVP+U/pWbgTyMFJvhQuJnoQj1N0hLQ/43fio+g0KRKb6bWpUQEvJjDpTX' +
'RVMsDsEYylPUMI9LxYgapVyMozaLWtYgfIKWT9DqCZTtMDrP6eQGj4e5wXmVpgfcRiHSSN4sFo+tRcEEIjd4ymWLwzO4tRRSArTp' +
'uTqbHuQwApteqDfpNWCCfvl/9RG5RMEhUM/p1sWqJNOVBCsFsueuaOyyJrKQSzA0kGsCoSHUSQjiVru4ZM9rFuchJUgX7jPbs/UT' +
'wfUc2x9kEr3yvRAuhGvLcq5nrhrduREJSS/R8hXA3uGNuLML5r62E+Zt7HNXDaa+BrODN6ki6ypdwZVnV14c/Tz0LvpV54y45dG+' +
'1MbJuizAJJr6HJrVxDKWWvIuJKnVTLvlKGdURET+RD1JE0b6ejwRX5811CEIVu8phbUhsVd/NhrGkxzT4KZUG2A29z8TQT67gSHf' +
'H2DIp8FYhvw6TL4ZJc86mL4wXVkHM35v9KZgHm/k8ArRYx2QoJfDvg/ETj0LUezjxA4xk/tQsGAS9gi1rsucxQYfg+TeOnxH2V0j' +
'gsVgO8g6rUgQjMXR1hBzJasghpH15qbIdEzxisyh9mP2OEyMsZ4JwD6liMsv1uih60Eq6VKow1ru4RH39TDRJuX7OqwwV1Us6gFj' +
'UQ8Yi3qQrbJCBT2cF8V6NgF96JDOfACPHC6LuUPxN7Pch6q8FusrR/EdznOHFIeLSgxfHM4mjBncUVNVwx1ghBKPSDX2bFWlAfdD' +
'JzW8AQw2kMACJyIgiwTEX4IY7bJ0Bbp5V0BdzGLP+xwBdZ1aDGITICkqkkj416DqWXetsOO7PqLqvVExeALU2YY4qzd6/TwVqt7z' +
'hQn5OlT90GNtFQ4pvCVCrqbEwFBFdMD3iMdpmYSrTcOF+4MbosygJc1ShWElCdcjG8rLzF+Pmybtd79de/6OoqHjg6j4aHawH+wA' +
'yL8bj+Of++YunXmcYU52vViuuOGxuSYYcpdOpfhqOX7SCtUax6TMLjLM9pdAFPYyj19iw8QMEJ38OuUp+Mn8OrRacKL9mN/ZumrR' +
'Os06MFtAZy2fEPwyZETwBAkfrDqIZ4k+xSUbiqqohR7eWxyzVegLKM18gwYrPUYqdIW/jEkmgXwIEAAT3hwA05lDGl3RbotewrFV' +
'+zKm4q7K3ZRSwm+/iFKgvFDzzVDYQUe86sogEk3wyP9fYkbQOKbYxBT3Pcf89oSBnBaey9HJ/dEZ2uCM0yuG0HgfPubUEZ3RF5Vx' +
'wpiMsgoIzDiNC8v4AhgoRPwQRMgQJCKPgRTjJc5TJOOMt0l8/PjPPIUJ0pMkqx3iUYV3IAQ53T/+Ktsuypia1xBps8/jx2T9utrc' +
'II9WIwhlOr2XYkNe8/v3iSXah7tjOQ3FOyqchRzJoJ4XomR5Sw5xqBpoeZ5pObP2UTe9t3xPx3NY1qrufBNYP2lSWNtk/3h8+pa5' +
'799P8ufi6bfnyfTrrxt3qT2dvrbhm0UzKL1XKQn4Kqnuu/eSel0kR9Cgfh0XT3UNbykj4bv7tz4J3ik1QbEfNpsiOS7m5dfVj7n+' +
'vQRJ1dhCWotRXoeTxMpN6s9+mkpVUouG93Qq37Qcebf+QhfJ29hvqvAOJV2O8f69kVgwictLd3D/TZxX0UKcmmshngQx8rl4/54G' +
'3uwnCeN1yLPHBZ3zxdNKb8Z///FeetUfp68s38Ol9aCdeLoUFmEAtvA7c2LZoWnRcAavnZp30wF2lp6kP24X9aYu8U85/17b9+EQ' +
'478YXhrOfiJFTop8ZvlMe8SOMhMp/JShN5YhvqM52HGiTfzvnnjLrpnUTnShxP/VcQ1yrgljwVnhgZu44g4sSYofjJhDp2F3LfNL' +
'rLJdqfcWyTE2XpJ8hxLu4XlbwGbLE09AXCIGbR4TVG9lKhhpYiFwOF/9uMDFFFTHj9LlKiPyax1DqDe9u5euA6i6AeMewxLcs6Mx' +
'saEpLaH+fajZ1rzZTyMldv0mNIfzH3oF/zOzIpioifX4HOfr7/aPc2qFnvTbhN+d245eF13Gq5+/2z8upFpEvI20iTxvi2Rh+XCC' +
'eDMNGUX/8nB9EkXkzsRq5E1BWe/1iN/YL+JL5mAvF3+bNYGYDgAbnw+LxDrLrgJ8bDqbQL0mdWY/TYkRXw4L8VLZcSAXhSbw4n3b' +
'ZGdH6ELA4vOBxJeDTIJYfpUcENUjgIPsqCi90Gvwn9bF8lqvmN+IU+zafcQmg4IT/PXLePVzLaVjIor84z8euQAGGlOZTqeM7C55' +
'03GbaEfYPjQjbOv9bJ/tEsNsi8NQUkiEAoAqUl2kipNztzwtQpBajd3ywqOdA7cUAabSjqSeh9n+uLiLbNu4M0GXgfPXvDucjR/j' +
'P6+f4n1KinhfzIskT2vdDJSU77bp435xB6zVSY4bEFz9ZVwkMDSLu2V2PGa7jm3Lxv/dfQ7hzNNkfJHkVr49ljG2v+ipzp9ORS1/' +
'TM4gywPGdxtffh/vEgxh3i0v8wCn2quZ8eNz8YScEdk9Tz8iYtmJUcSpkfHBrI+KEcm0SrVE2usVxWK3BN0EGgFzfrc88Xk/9ut1' +
'tZm0rA/0lN2yX1OR3jZu7fwWUpLUi+cp3iIzwse/HwG5mkDaqOPH/1g9A1Nzli/TYx1+iPUJtaIV/v+L3vOtQ+NQJ3o1zX+A9+bZ' +
'/tZpvkvX622ineaqXtRl0pUHTikv3RcTUtz+3SrblzH1MqPBKdtu7l674b3vSkwFPbGVwJXmjBvTOpg0y7NKRTU22+fjM44a2AgT' +
'I65cAtLG9JTE6x82m8XfHp+y4ngf+ARaeu+F5BFWyT21XYI0C/cRI5iF8t73Sclbfh+CnyJdJ/m965JlfLwPXFIk+SHZH+9dRnbx' +
'o6gCuBvuQ0aQ2eGeUsgfAP0N1wDzD/9y3E3EPrzl/fbu/ftQEidWxeKnWcUhAFlMKr4Hn3VoFK2w57n4YJUtoj0OgHOcyauKh0qv' +
'CrIqrklvotPdu1j+b9pio3E0b77Kouq3eKwBM6i6gTUJJpqF2vVUr/qETCoj7R29KRZ7MwS01pPEu1EgAel++jecc+cairqfURZY' +
'1HQo5GWZuU7ghZbnek5JeWCcubV/s82yfHJGOtpXM2Ne/c84wOrjQRXJ/uPf8xTS7iVFsn/CyGMwEsX7l1gk2Eth9eymcgWy9Wh5' +
'+EO6TyZnsoyLhDyRlbDnqNawFbfdKJaw8/xpZtkOPgh/UpfABZ/g39gldYyf/QBe0torwo14T7OJ5bN5Cvljp8S4LMq67HCezp5m' +
'Fgt6jJNiXnKD3mVa2zXhIrlAPZwgS7psymXVySW+TTOYy8Mf4u2u7qN1mlf9BB9yPC/O5jrNscWMGMfyQ8o+k7WOFRqsRJNknath' +
'luVbVHyeONitQk3o7QhsX1Ws5b+s2mh71aB5HjmeyfGiMd12NIdhcxymGWC/McDxYm4xD4bXZcRIzoujpMnE0xkO0Ax600gui+NF' +
'CufEm46JU2l4CohPqMq1Pr39Ygffq3knn34kOZPk0mHQ7lwbrfbBLnKExDTHiwkQE0+1lNfzredp04OnfeLqn1Xm6a+TeP3HPKnW' +
'c6Gs51HTsDXywawYO/O65p07K/iMc8JZQc5zp/wdsFkxOPVc3gC0BeSLt2/nmEyPvSNvxQkEeWcBthX578hbIDIO7XfkLdyi7N27' +
'9jxd5uL0k+Zr/w5TNdj3Z0XfRDuby/xt+u6t/Q7WlnjKnPCL9B0kVIIeqEuJEmUBbXc0NqMfYaAaoxzvs8OFHPPn/c/a4cY7o/ad' +
'8MrhrjZc7B9v1IBa3tiXzF27qrB805y56nBoXzdUr9uq12ReNS/tznqlhY+d3rt6xctCmPaOPyuuXv7nOQurj4W/8NuvrsWsa4FP' +
'I/ilw9vJd6t4lcafsJk0Bt7/9K2kWokOfMc1sw7ioxsbieuSeeDjRgJ5q2EfgR0lhEt4z/0s24dopH3F1iFP8Ou3i2uOqNJwWU5V' +
'mF8ezBbq4By5Zq5Vdc2daokG8AU4WNHt9Zm4eHh9wYj6lFn8K/C772vx7QTzmCyhw/ajZd3TzAqYGEiCUVCuyN8JicLqutpfUl1U' +
'5FVeU3Nnq+48te7MIAyF35tHUq21ZDuzyoc5SLAp9oqH/c57nlRtn2yMIS6Kz7zspOot5ESelPr0Xfk0D8rODJS524l2djQIBsp9' +
'cQNKwsyioZjjus4Nm303+kAxe6o2B6pWJ2p+KY7xtr3f8lxXcb4uYNeiPvEAhPeOvLVJ6BLctjziARAa9jJ0dc5L0Uc7udUNjVfd' +
'3tTwtaDb8ALVFmQUT4v6EsVLQJ4mXWR48bSI+JbLm6EwG4K3n7JZ+jBq0RTn+UkjdRRnE17M+7d4at081SrR4LTWtDH0Hjpmo+LS' +
'005JNqy2DLUebkJCDX4S9O71crNpY1r99JRn2U4WFg+abU98lwuRDUAdbdcUcJrBUZZWKVt0ntrzavfGc+E8j8rfbigORWXRNG53' +
'nZeNWs26HV8MjnZrrFn40JLvDmNPTReaAqIqod7QKae8NWKjX4EypCQCCh8b96Bd+bHlxNb5AJVcluXmc8iOuPdAhLLPQJMFnYvM' +
'A0Y8/jfcsHEvQjIxiOzTKl9Y1UgBisuu+IQq/1SXcPOpfuGu09H1Y1bKH7PdUtl9ySovTePafTTdTOoSrYMOfMZFrW4AWhKmiavI' +
'gVJ56igTmvn4THdxWkmJUJpBaVG2cUT3iyPVa5vHIlWEbelRSbVBSQwLSvOxLZw03zG4Dw9suSzsFAOGBIGg/Cjmt1VA3c0GTGFc' +
'5TRsV+5qbvbo+f8TOJlzEFwvDd1L3bjYw5UWKagQUiGO36U8jUTsoZZywU/GqUhdaS9Xl5l2s8G8bzSsNpqhYyYqX9c29VKNNt8s' +
'PrA/Sl8GX3TBqQD1EkcsQVVW22bPa+xJrk7E8KXaAcI7DzdpZBdyAioUkCH9m1Ux0AtccgFJ1HagLvwPZTfrYlChJypkWCH+lzrj' +
'z732xntK8nLnPXE3BMmzbENO6f5XnS6Jfv2jgqlm2aaxQQtUapZtRvkXZpYf6vWyUo05zQDY1Zb9peduVK2U+dI8TF08QTXdYKaz' +
'0yunlB2f5iE5vfKsMsls20LAu/n9+zYwTVqc8tFWeRB8ICKl9rS3kFuWUUb9l8/pdp3uH5sDD55rUqSP+3HD3hxy9PJm20L2WUgu' +
'tdMrGkynxMizUyF7WaQiT6+YO1UcHOBhzL+BRx5y6PHy+mphP6y+gbc9rCpZJt1MuP8PPsTMZ9SxAnM1Cyw6/RZcUlVgkPJlyiOO' +
'Rc3V9FsrYK9L9ZexqMZwNhCEnGWvgpU0R8L0zdVscoJU66+graU+Gpn5bPIEHtpX8GkYA+tX/C4fapBANRijBGcorZNYzBNQfYl3' +
'hxDVWfnhuSsqcKddqljkPWhqs63SJmJSSIDVrm/ud9RINSfub5P9KpmcbXKm5DLO2qlEXPduIzacU03jC5UvjrY4QFWupiZ32Gat' +
'6v/nxdl+OH+zONOHs7lgrl6OhfC6C4T7QMpmxx4lCMHeA8+0z2rHae6TjbLj3bK/K4DOXD6FV4DiAX73ym5yuSwu5jJbPoy1in6h' +
'sdZdLt26LZ6oFzwOHZecxZ8e63PENp4xy3eM01uVeK3EX7re3RhhgksTg2d1iQhAwQGaNeeHPJIrrp11yUPcipfxEn8V3rWX6cyi' +
'UAu3YMJ/A/yvq60l9p21yAY2aHSz/aperdnNE7eZr7ntUOnhcf0ubwJ8pj20Nyrfa24OTq+jVQ4heRuQ6J3UVl3AiOuP6hvHFfPL' +
'1vVNdddnHVuG0qyyTX0i3H9OttvLkK4SeLcKwqivCJfEp1g+ojGWj/Ik7XHLcd0HFW9rwLE3eHawWdHjPlMNN6pBZc6AOpuNdUSZ' +
'6QztCQRJ+fpcUaKgBtFmptOZx6vgvilRdK4vyt/WsB9ca8H8VZbrzOLXYBpqpx9YqhzOCjf3GBrR0REIeSHB8QeuQMfHbLwemrMi' +
'XhaecwFYQDnXKtYTXuMgrMd8gqgYbypbx0fAeoY9hy3/YOU8ZI2bzrseA4dG8egx0HW/gOvO3SY5VR1I8pYqwLfZfi/d0OGtM23h' +
'AVxqJwHT3LYVza3laWPV02GXP+2G47y9FQXeOOPIVR808Dma75UgY76vc5+59f3Pepx6bSufP8rZ1/W5c262KFvrdJx/fdvRHy55' +
'vEvXjbk6fpKOmqJdg6WWvnJqlU5UNr0biZMZaoDS3HGN6jDtCnuDqzPs+p+pGzscr7+Mjw3JBcmJt/GhzSFLqXlGqWomAeOG1cOu' +
'I37E0qZc1oDm9OgUwmrpICrm0qd8SAVNXd1dnZTm69G9FGAn+dOZgvW6XRIa0032qG7iAgkb7iapoKmrW+6mVzPjt88QI4EUZpDk' +
'RyCz742kOObPGJZ6yD/+8wBx/UD3gOlDJ3sI5v/4D6P4+E8IrMjyqQWH7a8Fmjsz2BlLY/MgUUEGETXxdhufjTw5JMc0R5B3sksg' +
'tdD/87/+HyCK7GLMdVeku8M2AUamvzzHRYIFa8g88oDg+w9JEecIG0+2z9s4t1r0AhAht86zw6RYkZcTeXmqRv/psnh5Qn3CgIW2' +
'eLqYL4gP9ohxXIjZQIyUGGeUk8pan9LttpjEu0NtPEezX4eRqc+G3r8x2KRsUolGAVmNy2mLsDafiv0ifRXOXk7k6TJ/eZrFu8Ns' +
'Yjkmt8yls8BE69zhCbaZmRVN254ufLZ63/WQA1qKxPXCg3fXnXSxyYXe3EuVWm5DRS8ncqHzi63X7hrt2GzjHVfFCgkesllQSUcA' +
'ZtfzFMSJLkoNHhs/TDgC7+EOJlh6s023uUL3FkwAPe4tJsO3MHTN4hv7XlaaQ1dVRFacJ/v4rss2agct2+jKErLO4NR9AUnFrbTc' +
'aoaVkl77uutf5WPte3Hk614cdLzYc696ca9zsFhZhzw7aCYtdkggFqfFCPwOfYI/HE87G4qVtcyOzYUfKLmmzguoiFLPTGf8r0A2' +
'o+vIu4aw0KKJVHmCK0v4EQ6ripDyQtN/3hDCsZg/vp8/6HujU9AOvfE97nTtGHInO+1OnljMNVNukNP6QFIk/ajC4O4bq2XUgEA+' +
'u7LBTeF11C2qHYDqLmuhNpVHx45MhUt9qdUrPpVdYF8Vq4Bs4m2l/CuPRKMe4bu2eEX56b4H3CnSvah5T5/hV9r2NhnEvpX7Hj/N' +
'LVo1AZwvTuu8jZQZobOcilvCBD1JTcubvorgRC6/dWJRrzqQveostqNp+XJl9DQztOz+Ooyi3lIJBdd2qStBxrLA5jo4ZiOy17Si' +
'MK4/y+NShGg0TnM7xGnOpuakbGsk2joHs4805qbLP4vR6rNc8UF3X9qMMnt5N+1jugK/IHAZQgzdXbNtIiSr/xjEJlNThOFhoxhk' +
'bQ07DsKuDNDS/Cjin5/zuDE/7ECaICTs2rBx92/vQ45frTIHNyIW4uSnvtchCHgBdVmXINDEQb1wIEP1Cs0hVy0S2r7ph/KjbbEQ' +
'OXzKEk1/Bb47bN++6gTXflBUtdn2+r7I19z1qfKw7pu86mygkaYG12nfvg6BGz1oxDuZ8qA5S9yg+ig79IhYaHzj7j61mu8IN9Rn' +
'ftc7gnomRvgGGpBwqpmyQVg1hrq8MZS1COfq4pFUL5/crDptlJKhVLFSVLu3icABQqErJG4ryHQMJheP72/UtX17c9dRiUCyEMiJ' +
'VFfhOoRGPkKgNTWUCLZ6gwXwuhURjF0P3DWyxSvFysiAVrnBLQdCoPPqSEK1qdpt3HpSuGLbxR+sdw8aoVy2qxqvXlq2xBiQzqgV' +
'lMcZv6ldc+obP9Mu0SHVSztuoNkeem+GVyPvZeNQn6DqeB0Mll2i57DMiAeg44ICYNmUTcWXTSzqgJ/GBlhK4wshcB2dODYkQ9SU' +
'l96iy5HYsREhpiheHdPFW9gqLEzE/m6EaI0PvU3ftd+rSgvUtUloV0RwI+JBu0TvkRGhymna4llXwwPHv6rc4LthGTRQChL1Si3F' +
'65o05t1+d1yC8mqfqBeo9r0fOgU85kIaKhDzPIUlrssd9yK5cwLIFzRoN6lOFcbmvoCrQ06FoEOsYrG9tr1x7ZgDfwaPjAJHeX9j' +
'euoxx9bTd0KseHzVnRYMCtmq5DRIvdt+yzSiuSJOG+VYCB/Sb2EFz+e6YwG3ENut9ABKK/2G0unYvbQUtv1a2PaJ1yVgUf8WC5Wk' +
'OVi1GnNCogd+NoVDFruuzQ+Am2+r5F7k7kt3s3I2Afy1dMKQX/OjjR0n8Jco906vlFX6ZBlax1UdhrpOxHUdMqGyTulL9l0wTkNg' +
'yYi59ZJtIR680xLoeQ+fJmW0z9han3C16sTnMgX6rKMBoVsbRVrT/3Z74Gi5patdtdrBND1T6yy6u9fJLdwBlq5+BvuZbAj3Yc16' +
'XfZpL2BMg+7BmkavuuojuJLji5VH3WtWXpn+7Or3gQ7+xO3T16zztlwiEeY2SSI6XYHDc9attGnVMtw6rcWmpVoWVDv6+Pgf7Cjn' +
'ijd7tcbH1UNv4M3tJL9DzalbM9iYejXztrDuttQbrfvQzEd+eF5MJkfYltAIBvnCO21yljOb0PnhedrW88N1uI6iuxGW31JMUFag' +
'BSY4SNHHzMPzjFXaCgvmh+eZGOwI7tFA5cM2emzpmp2qV+K4LJNc4cNOH/d4vgH9WOyjWZFnqySV4wpOOtdd82u2vdmsQn638cS7' +
'frcGIt5Oi5fTq4AYy6cFV1Bq6cKphYtgWlteq6CMdLY8mXwKkOVp7pHlUyVRQBp4/jjGaUhn5Ier9TkIBGcyae9MJBIePd31+1Sg' +
'7FMO60tToAuRvSVPgq4FaIZCmei6Fgw6VGCRTVwfpjmbCt+VE0y/mrycTOra0+k8sB+kyfByWZR6KgpAdkU93B6w9Cv2uppo99Xk' +
'e+iG9MowDrdn5x7C8TCfvLTI3F4uPdpaf6jhl3XGkd6QyJdLv2IxbPNOV0nTIcJkgzellWGMx7vV0nNpRRQHLALtYw+F3pCu3U18' +
'p3nU8aVnuYkzQDeFY7uRJDlrHhV+RPnRqOfRlqbEW9dvpFds9B3u2TJHG6i4AHis4810pt3a6GkHwrTLV3fVs13HkvA+creM7U/N' +
'Sfotfc2F23t72vA7nWvPGu9Rn4XO+q7DZ9kD2hyYcrVNIACg7NDcu2ZTddsYuvCzWMmoj4e6K/xEYDJzNMYxx9UVu80m1rfmslUS' +
'7xWbLwyXY7vrO7CW1POlw+jb059jNzQ1RNDB+MBOH6fDzBxcVgNSjWREpr6syRqq2YD6sjnZ9cx8Jk47UzlPYb+nlmPmIBE5lvsp' +
'5slltvzTQsb8WADz69goYhqz5AoPHPXlr4FX6dAvrSI63xSr9Dybso6qaNQuc5vFuv7WFu2YO05SZ87wpzPJoSYX6UPwS2ZEz1aY' +
'PUZq2U6tGITdDavXmtdZKGqXGd/bLfqAICTwWuYyeccd9Ums/qSgq7FsxBfR8DN9kTp7VF9ffU4w4c/kAiXrqCrxnMjxuk5RqTrq' +
'eUqFtjsdfqg6erseGv6iIHKkb3JEfYFaHW41Sbz7Tt5rgDLZ8rpMmY5W+ItW7hVTI2SSrZ7RDr93yIJ5nZMDWskxHY6rPCwl4xBl' +
'ULueC4jsv6Jus133p8HxBvpQUcCbnddIqtx4dRnX9VJHa5iYCUfnow6nd5rHxESCxwKiZm2iNpWf6tXS4+K4bcrudqjI7u44T7Ey' +
'z2llH7U5TiBgpHI+NYQxyjRUDrwSodrZEoDEDmXxt5JoZBFf+IC4iM9lfFYDtO6+hDDbQKtXBOGtT8rKTESEDlw/6MYOi/w2gEqP' +
'FEQdlYVTWYXdVCosRwqC0/beYqE3JcYpfpG3Cp+bf9xOhyjguXwa3umkvVG+wA2EQDY11c2l4gDU6aqdbpZxWFOpdp3f0YEClJqn' +
'+IWcTebCTw9+KbXpnmT4JMGPcm6Fl959aXu2Y6+u2G7dTueCW0/32lChWPuk22I1hH0kVNw4O94tIrFpi/OJ418iD1TCwHZrpEtT' +
'7ayNafGR60N8Mk8VA2WEQnkwrY2TiI+tog0ABRhMa+LyI4rw6XQWSJskkigxrjePclOl63Kja6EE1QVYAgIfuOGyNh7VQMWwNiH6' +
'yrdRoXFE01kgr9+iWEwkX5s7nTG7e33UW+s44G9RkKJpOpoXBWgMxQX/CFrB8Pxqed/x9OBrrBnLuroKWHk31L3dL+827G29s+9a' +
'G6pO3x9pMZPWcz0lmGZKpK+twL9vordHqdCOuqkq7AKUkrCT9WA2YbCTU3cK75/T+x5fQj9UpQ76qNymAHJ1BfK+9hpMUa7vsdSO' +
'ZEgApNK1DaIeYQGZ39aizmHVIDhidz1GopMQoqTca3vdfWNnbHCNeV0+MCqtvheh62sOlFAC8Hq3meArqHcfnsAKazABqCsoMlE3' +
'sEfJosk2KY5pjVJRQP/UlUD/AL0kknbv2IRGAO0Kp3fdcQOh/8lVOIp9lHq6GvzpHaQj0D4fXP+8zm1cZkpSs1UMOI1HO7/bYoZf' +
'Wumb/CMDnqSotTm7/1+8l3ahDzb+Krq7rgVz0YIeba4beoNMiZqFMmcaccifzgS630Wf58ZZ+3fEctwOraEWtSA8mdue8SXhtO0N' +
'thgIHLWwxQGfjjclVNIemesTBtrjOJFqmcSrp4YJmsU09tgdQJgrUH8VGKqA6ZuTOkrczd2AtVmc0H7L3Vuc2aICjzkSnvhEjOLC' +
'FmVbahnTcgTaOPI6j1XmmZYrHLTxspionloctXDaAelkJQ/2EBM2mwekuLAmBzYz5ctXWKp7iAYExTW3GeqJ3CSrPgOzPvuGPeRs' +
'2Ftyrd1eTIjQzNmsiQg/zrgMzeAmTFzLH2W2V9jBVvZSiWMY0sd8KXiiL8jFDjusV74nbRtMF1Si3r/d/otjWVKVh1fZf/0auKYR' +
'FOq7dhhqbssRJuHYLxA5xLjDtT6AA9h5vqSBHVIpbqIqGlElyG/eWzjwlXMVCzPbjll817nhiMpudlp0hg4wT7Iz0zFuii83G3/j' +
'07uRMAvHkV8gTMjCJI1J269gCeuZYHAWwGYRTT+lYcINfkPDmuedetKhM5Y66lEXCOCTZFXgeA9nijE1/OMcEhKH8pUz4pQrMIlA' +
'00YaKRGfjE7lKIYDAp1qAFMNaoKR5vBd5q/8dSxBeoeAvCKZARcnuIki8qZlfJMGxgvgXkh5IGGUmoYPbeU279vAK13YxFIMF5Yj' +
'qp2kJpt+5b3rD9KE7rEhSNP9fEGaLnHsTwnSzON0f1mlx0sLocaGIWoyMA3XbQO2Nh6ixiqMGhMgtaDuaNnC1AFSYzVKjSFMjUk4' +
'NebIODVWTwJDQ1qL9x+0IPkxijxvzPLEBBWR6UGTEF/q98FkO4WYMWYv/lJpz8GYA0XcKJtVRneokQmGviylUmEW6qoMGyXG2raG' +
'Z2b8nGet8GFKFY9McHV8+bjwckcXXh5OO3BAI0xpuvjwQMSHKyHgNFJDwAMRAu7Wx/2nBcp9NhBQyeLAm+93gYCYrthtyJPOZDUV' +
'poGNCo0S5o95NBgaNVgFc0nQh9q6iv1G64v2Ta98lSZSwTdL1j3GLH2B8nFquZ8ETPDHde2clYzzzIfT+OYONlkZ7jVUUa/Mcop3' +
'h6bI4iubSIn5LqFjAXNoDNAxSVuXoWNef4oSxxUnfaglsgNteIxqH7VOyZyT1ARMIpSoqSSoQ4z8UpFvcZcxNt7t1upNy9Er9RRN' +
'zqMCIvPzPCJ5w+eSn03p4hVrfAC9ya1HzJPkgGa+W4hw10RyObCPupTZ8d20P0A2spFLAyJkPU8/gJKqDyOzW9gPu2/ch53UYD5m' +
'uzNbnM3Jbk5hnGpSof4u3Z2ZDAydqk+1fLe7s2wyMHdgPpPVD6U6229U1/QifOiBmwp/I7NRkI16DChjpjjVA3TxYLGDK6JxTW/I' +
'ua1MbRdJiaUu8YiuRNCIMr7O7oI95UvB1m2Z3xsv8/vCnsk/1yEVrqZH7O/FGvSd/g0JwrT8jj2CokHVqfcJleFpYAg5ibZbpm+g' +
'hFlsSEDuYB8eW8nNGOPi50uKiQYKWU/Kl4u3Kk4pCjgHD2mTmlKvukxtboJEVBNog+V1AMFTASCH8u90UV9R/07ZXLP5skEJ0GPs' +
'r085jPADDDeSGbBwWposZhRgUfWPqM8wW6VnENb8CnBJuOGoPIaryUnU+TWd1XwmUk0Bq714RIQc9FZlRSabznxdXU0fC2NDrXJM' +
'dzpzr3F5cOCHmKEtlwTiP4TDwyd3X66jZAUatOWMsv+4wh6gDXwLa/sPj3tgkv2H2uD89kZj5A7xY7buJ3SqIgwxCJALLB4xDif8' +
'i3XsgJKQs33ZLlJibE+LwwnCArcvW0zPQIztZYEdCFf4rs1Go0YqNN3hPN9ykqdtibMmW27v5b/YYIQHDR0SBLKy0X6HW1XvMEHN' +
'YzO3q2qVpGqMBiY+wwvrz+g/AQ/nqmTIyOFs9j4uhDhRzGXS16hinmhHo8R1NoDRbt3KL9MnEBzKTNvlHKmBtmrDtcVCb6SVukE/' +
'pd1SO94REbffg8otcOtkMacP8O83C/6vuWCdm7wmFZTXSaI9do6Z8NbZoSZukhHnnRONPyV2M4n+hci3XL2Aq5NH+W5BwZ+mHnQl' +
'+2z6yiPG9rwo659gi00R1j3HX9PZRhJ7caO5sEX9UfXmuZmJs004RT3P3IiAmrqCmq9qCwuLmRGBQ4lHTG42Yex7PGIS54lWtK5N' +
'QYoziGHgn+0xu4uEKyoxiDqItDuehMsTMMZOFq6uciOI/17i/b51UHiqoyCoWvfdKl6lcRlMIZQ4gISA73Jtu3e6kp5XIm2gIHMp' +
'tT1twbCq0mnV+GpmPKZ5vIkN4MVOt0/PyTEG6utyljyWOjcxHvn50+lF4xUPQE/qtegN72WPZ6BAe7zMnYZlB26E5PFyNTnB4xns' +
'RdoaTXzVCNIB6oxqObPhPa7dfk+IN9iIVwXjvshXKqzf5OCnhmPeNGo0mhXWb3I9uBFEtwyIw7DS9oA42IMRu6nSoKtSf6DSq9gl' +
'YJyZ0vutA+HxPOcfwkICxXH0tenu+k41GkSQtMLXWhvclmEh1BoWHF3E+2e1LPhgN5D9MA4juiKyE8YbNi10KhkNwFMFFRdaAL6r' +
'ikBBvbxS5NM5A/8C2BRqOseQUIe4ox3Cj/E2Pl+6uLQQAJWMsRrXQTKMlZxZ4yGmZShgRCjkbKqCr29kj2g3piJvYGRuOawPhDuE' +
'p+fgN2nI4ZCJa1y9ZLqUgPVeA1hPBeBq5ivVFGwhea5c2d7YGhuX2m5wdw2yPi4YiVvQ+rhg6AaPL/zPViYkvBpU9109uJ5Xzgu7' +
'nrYO6lUlQk/bDL8u8a9D2bdl6uBWWgo5HY87hi2AfyarOpMSceE2q1k9duJPXh0dZCG4FgwdeAoa2kWJLbY3XjJml8mf033RQzNO' +
'KtaeawLzWEklyCFvYSchol+R0QpSqXCqUNV9v3hrMQLlQMkBK5dFg0EuugoJXWJVp/VrnmZQ7dv0HaFgD3IcjzrrOwLhbuz9e/jH' +
'7QRzicKtWUqvJdIq9+aKs1eKPqYVfqm2A3reFUc6uFhC4UAYdaJrd1PGreLX0Hbyz0CDuhJj1QCvDp3zrOlBiMi5G1cxBqVZjtt4' +
'1zOHLhKJuWqY3TP051QG5TkewIeG2VkUg7U30sk+lxlPI+Lf7gmOZE8MGfjgIn5RZt8xj/fFNj4mcvTEvOQrzrMj3KqhRW0pxvUd' +
'txnCjtkjQ+KHRHkQEiJkeTLpUN3tUIof5BIXLgKPrwPCPe10VJDINl3mcd4hfA3kT6np6XhMcsStn07lV+UcH9nPvyqZOGOWOAjq' +
'YomXBAj+CmIvpgjgczb+0sFrXuLE/G4YuwA6xY3eX/pLGQaGBq6nZLtZ2A/47zcO/7cJZb84i4px0DOxSBOpLtnGm9YhrrrbZUoX' +
'm9XJJbAzz99yC5Hx9dfG+Ru0KYRTY5Xtj+n+OVGtRcsnZyEENCbngsImOXQqBWC3R6PsybdSevmagY3XQYPprCwnModO36kVqnFu' +
'YfttPNkyKS6OKbDV8+UTdyzYNCLLJ6dhiRoV+k8DoITSm7pFeiLpjXw+sYps9kNHwnhXxzGABqYrAocFj7smzsv1ZGby7rhh4YmC' +
'kLahsGHPu5nP1IrYZw6HVhNetD/L/5eEQ4/i8izny6dyVTJdbN/NlJxy32kqljJvDOh1A0QFgqKALTTR3OEUPS2qKOGhD51Kupx0' +
'iDUOMAjNZ+rB1RZLsOe+6N2H0hl7p13PIB3MqQ1CQWdQNmZ5X61b1G9zygiwjVNScRFX96h0R6q0cVx2+YPcmG2o32aH/QRu2LCT' +
'zzhsMQNfN9FCv2tTipg3ou7Wiunzlm4YeD8erkNuhsy0bH+2KT3SE/7fumlTuKdR0/nTvnft43pkgOxrKKUy6vZnBhEpJdrlBsWl' +
'Xfa8P8bpvpuc+5O5uWu/dxL/XCzevgV5z4Ls4qgUOvAH8FQxvORDCl74I4BCkGQcxDCLRe9auiPW104n3hwbLMZzgIt5Vl2h77rG' +
'U3rIxIRTFRqitSg/B6/3MG9iHcU1ogNw+5U+gW+/h2r7lTrgquxxDjlcBI1SyxoFt1qJ4xoP6ExcXl3EaeXmZvXNlm0rkB68xbmu' +
'IHkTZjvhSBmri3Se9qZ9cdwmfbqaAKtj361J7Tpo5K9hY48fS83FZbG38TBExduIv5KN53g2Bhz5y6Ufi6CWxAtlwJXGEQFYczfk' +
'89Tr869fR3OoCnN6evKwAVMKJT6+lqmlLbVQ2j47nEX6itrE2JTGad+0fHe2cRp0S5USRn2JcWzjNBzlgTffOCKCVS85lOPyNv3K' +
'04XYRGz8It2ALNQIONhgBsfNxTFZ64aH1+lN6JRemLLfCfviTLM0EOekowF+eRXwCzhmk3DjcuBXjVSrQAJyekg0C9ohDdnqrl0y' +
'6i/Zd0ru08eno5pEqyc1X5N+5l+eK8vz1GRZrpIsy/lcubI04708/OGSx7t0LW9xZZ4AEZmr5p5UnwgkJjbBV+whwMGmzHHutM9E' +
'EpOawJAhQfPKTtRw3uZ5GnLrKsasOt7ooFXKSnRxGUgb9EWsSVHHdiTNuAjDmW0IKg41EcpUZv7weISyWngwbdXIrFXC+SVAiCOm' +
'51AGKzoGSDAmalq2FQc96as8uRxRL1Dbu1o/kd/r9XDIeQ1svHKhAyPXn5YvORRJPNJWea1IYre0Ku0RakeN3BbUuTo/Xf+ZrhVt' +
'msmGtW2LqEqZHgZXCz2nM+PHuJoBA0izMFrYONXkH0wFIQcKd7OK/tfY6ezYib3VmF3ldGbkdGFqEobBrFB9nXw6s7nYq05NMby6' +
'F8A9fRxsVcb3oJCIlbqdKLXq/j8n2+1FCJ1tWF5UQfyBlTQKCaOhfFUBL0Ta8IGwDgfopBr8z9CIiRSCAeiOirIvaLq8zAasvWTr' +
'Q/9E9UG6mPl2CPfmzDAZBcLRmcMzUISQgMK1VXHSrcEOdayrN8UtyWzyykxnTh8eu4P/eWBabs5AdekC+YHlDgdlDwmiQFuzubhN' +
'kZPNkYvTnXfeMd1rpVGZ95b6ZeBwV05XCcUjPxi6FWFupCXM1T/mVRwIgWYu1xEE+uPb55xeiEzWonMG+fX5zAu7czo0hPvPD+xq' +
'pnRsljDpdEZtWWAY9gP3HZtP8fP+mKx7Ay4cegP2wXEbKaccQUoceqNyjDBfYvS1V3bI7HoncwmEwAJdijyP9HlH7KhEPXfVJ2+B' +
'0bQzGQl/5op0t/WB25sT29UxIEXys59CXl931bjAdclt5fW5wfsyc23To8QPZkouSZQEpt9azNNvudv0+FozKGx6dy/2AzCPEF9m' +
'ymlPvonF4zv9KsUurBMC598wrfDmGu9g0OVGC1pGzj7SPdsZdqHdSihccjkKuLvKKNwoK2TCUrtSCv422a+S0huLAqU4HEJScVxr' +
'gwFcyfCOQPo4SYCgoGV59/yugmPZj11hDdEQ/kXTGZNQqg1BxWvwHzOOoK1QqyGBaHs+E8eAVrfxKq0zspWAsjoYEfBpjlN11y+T' +
'/FGJTZB0+EBK01ShBttPerL2H5a0m3WupZ5HQ2m3LBMpuT1v/WQs42BsqUYcKg2IrmA00fKWc5mjaTnnrPb8ZqS7KThoTO9W1pAB' +
'1y3nz0IUNu6PT9lhoYt2dgSdNfi3umRSgO/4FVHGIOUvX1B0/pQdkEWE0mFhVPHDsk24WV31tghf5lpAW+Jf+bZNFNr2NZDhkpGI' +
'4lubgytAXTSwfN3tCndoufz252MW2sYv/3pbhN+TtIj5+oPkExL2XmuN0DQvGGqe6rwZJe/UIqdMIg0HTyM3NoomjwusOE/iYwK8' +
'2nH+b3m8TpP9UepYQDtLxpHtoxWv17/Ktln+0zE7TGxSZdedPrTuWj6pSHg0tylpBu01RKDHrrx0nidHDdQ20doxzqYjeAZp2CKy' +
'7Mp/V77H6XtPi8qBKlk2venDdRRFXZm/HTl7oc38GzICXxdgq2kDU1NtUq+vEZ0CiwpkL6NqqlyBHuQK1BHNCJZvGtpuHV+42ca7' +
'RNbW56gqP0g3xAEvbozgBt8lx6TGfWopjZzgBqXQDiSeYmyyJ8QNbzpe6rZrHUWDs6IyLk+jWkkUEXQ8q6pMji45FygcqHdf0phR' +
'1+uhMqfRuIf0OpzP7RpR0EdA24h2kshjPdIT6QSb4jHbLYvFW1DRET3iMQIbsRWwoRiDP2a7JbwQa4BoghJ7rGFH4iEZDlsBY3X6' +
'FYPMOh1qSBVOi6HKftNzo4hD/O7IZRy6snsj9AgI9nPLuRU37ilZ0xwrvN3szIFdTImCbyEYAjmtWuTpyNjkqPdo/ASX1Du+0UYi' +
'lyVP2GonzB2FgUr3SVewnh3bXv9QVVKP3RIq2ldKF5M0Q8OH9FuYpvO5zsXbjH6jtCZejKZju0ofau7KnLSPya7EhiRxaG9WEvFs' +
'ffrX6W8JD+gP7UFa2vbJwaa9lGQhEY2pTezNYSmhj0o6vIJHHAFY6t0IHQcfaXAA1XDxeXloqow6NCDtXOjKE9ID1CaVtUz7CFfz' +
'QoCW9j5V2xzOEkKbGxxUrF8XVjRcR8uldxt3iGTsNHWnl7AozZ2bgKHC7qmtWViQemoehYh12oFTbQPgxl2kr5AskBNgmNSeb9wZ' +
'ZcTIT6UiD1cAAjDKoo5fMM9PJL/oQNumcmdMMBRb0ZVzTSRA0Ayobm+9uojrZiH5ALKp5luCoFlitIxSbw5WSJVYMdyjqt2ok4Jz' +
'aH8uz71AKB7O7RFXjjeiil7PRbLd9vOEu85Vgjhn4lYkcd+XJHHWEsTZ0vZt/65TFzItymaKfcfVKkM0cN3xiojixa8E6Ou0IU2y' +
'HTlfDyiKmE7Iju24R6z13XEPaWJIeamWddC7NYbUa+TApO6IPDZqm5JwvVq1EzVegbes09Ir9g0tHqOyVjhc3nLqC0En2vK6rBPD' +
'jQgajfCDkY3QIFdt4X4Nh3KetLKaeUShtR/fy4qAq/3AxnKRMnJE/d/XyLrWwdGFNqDrTAiuZNy32dCy/WSLhWo16Tf/1hYDp6av' +
'5jCu+pZY89WtxpOlt8cnPAtifad074g7mg3+1czIARj6Et/XTEmPyf7jP/J0FRuT/cf/MzPWyUtixBBCmawSiI7fGVlhOMw4Jru4' +
'mHJmpdLjUjt9rZCAiP7hi1cz41cf//FsxMf8498LY50Zq2T/8e95mt0bnA+eGPtk+bzNipgYeZxmhbFOjO3zX4mRFMc82cbGKl4n' +
'+2MC79o871fHNNsb6zw+/fTz5Zfx6udJscKDCXXrxTHdJb/PTsRIH1qHWLpK7oz37402J33jasOjhMyg6XKRPxdPvz1Ppq/ZvYbX' +
'/rV770wJRNkWx4XmNrW8e807Xlued08VAoIKcmQTxiLkLtYRjdYkoxFhlCFrenUttIHTEKyQbTUnT5e9BKMrrsGYE8uZ4edMzTvV' +
'/1vvMxPqzYEBnhfsOU960ysh28l5YT/E528WlD3E544sS/H5FWWzN+T7WoRw5Qys8Rlzg5g1Y+b3sPBpLyFdupmUQyuFC8MC+fG5' +
'eLo3imRnxEaRPD7v17FxiIsiXsfGNs4fY2Mdi3lckoz1dSf1h/uT+XOkeuH9ObbrGPYdE53HOnuPSd0XeLr+Y1d34Ic+KqHGypJT' +
'1ULL98ly8fatwUk23GpCu+XkhRxxdxhUxYhV5nODYy/EKQ+HLt4GIxpzJYiJ7xJYFxab3rXjr6rhfk3vnWlLodqfF/tkyQOQZm9U' +
'9CUVPKwuMfaXshh9N/ueGPt88QagODI6bi97QH6M12m8rTwg+zPZX4hP+L/7vOrifcsDIt7DICPpvu3ikHhn7Oldh8Nv/9iI4dyf' +
'5/uc7C/433zG8D+9Y1rCfhuDWqe3bNzgRC+NixqeA1lc1rzutUWde8uOOkzgreJ3Xy5ZstwwztiYRHF41z0D2L071THzv6n932qE' +
'r8iOF0xn9IrwlvzcNKrlZ/MNmtdtXXgZv0sd8j24KLRPsvLeZwiAGbt+5XiSgaW9uqwWx68CAn/8fiHDkl6V0m66mawuq2/Azi73' +
'/mGxuqxegZHIKM4OH4nS3AaVzQLofQjYMg+zN+hkQGqJ72WLIxZ0AIkCOELzAPsYdR6G6VbF/92ZEysCwuLDtGe77mfGH8qP6Mzf' +
'oJumuDjz7xFK3UyVCEmunVGp57VfAK1vNl6r1Ik3EWb5/VxRH4RQt013MUhqKzgKa5lu9fT8giLdS0KMw8d/HONtXBDjJX6Mt8+7' +
'pCDGMo+LuLAsC6r8Nbi+dun+438Ux3SVGZxFwzCNPNl+/Odjmk0Jnr6Pz3G+hpkR58eP/7F63sbFvbFNXhILjl2YM29+890fv//N' +
'j//Lb//7AqYSZMG6hzb/bX/vuqQ43PuuTdZpfk+JUZziy71NDJC1BNIN4OMVUbs3vftAvjCMYp+dykqcECrxGDHkSphPpEow122V' +
'ukZUckiO8ba4x0oYtsR11UocV6kEkLsu5PD160qKQ5YnohLHhkrgzVDJnBJeiS1XIuUmC8uv2aR5stmmSXEPLWFQic3rsPVdEvFa' +
'KBXQT6wl2S2TXGlJ4KotYXbrczybuHIly+flcgvfAy3xsWNDtRKqdCw2xbVrKkCsJQbZrBwe3rN2o2fVptiQG8YTyZDLno3362qM' +
'8Xuor1ai9grvVwBXC/ZKrGWbxC/l+DCsxQkbTQlbvSJox6sBWj8Xx7IpfKYwu9G1rFkJgxgDm7MNiZkS5z9vxSBj17LG+FC1JYDx' +
'ZI05u0ni41OS4/hQrMRpzFm3Ncg48V2B2uOdwi3/2BSK3+M0voe6XZ2CU+WLDw+qxveGt0vW+DbnRb303xYra3N+V2t+u7Q4iqOl' +
'Su0CAsCuJQPumiLA7oLniWPuBJqMGLvz4s0rOTML1zUBCwClkPQDDu3u/DwQ8Ij1sbZlcr1Joo03Dvy1O5PdhbxBxvfvOSupfVOS' +
'jK7Mx42zvSJbaFyXsmg076iU0WXvr6D3V63eXzV7f4XRJ+IkT2cUcxq/McsenwTmCrSk6VeTNybzISqFOvZDI2h3dWZC04HSfBDf' +
'4JiuuO2ZVEpSqwPev9d8DHKBL50wBsmyCu7VyMy/2JynkrlFMU3AhbI7uDC6OVv7h9SU7Qt0+rda/1zhYXsAW8guOcbrRCa0LpJk' +
'vUhnlFlRGHFP5MwpYZ/oYDwLeDiUnM4mb8zIns5djxjLi3THdG2Qqr6vHywOUPXmbBWH2cTyS8EKC0cw161AcsOeyaUS6jZna53m' +
'i8XC5p9RHf/3xmb7fHyOd0ZiHNJiFe9qtfm8WJ5VslvBpONMZ/XYwqqE9ba8YOIsCUdshR4XzCnkA5eVsOU23f/MU14HXdmx+Lvc' +
'aSfbJ1YCkN3myt2crVW2lWwJv6iMCX/rIeskFxJ05EDrJPPCNgzzgJILYX0oC6PBifahxqbk8UuyXUyWF/M4w/GffjX53nTLuKbL' +
'gg/tt/ZrXnTO2P33JmNz/rMM0F2e25xI1IqAtf9swdZfTRXcsfka26/vpsZ5MZksz+ZxNolsecKx6QyCz77i0xfmb7uKXKKDaYv4' +
'Ypw0DA+3CvBn0mLPhbxFF5PqI2o/JNsiUVrMhcNy7+TXuCyhXhMHcuPjOiilLiqhlMj9hrO7g8ZBmcE9umx5/MBZ02rb6+De01xl' +
'ln/vWPL51GhD+QlN7qhWZwmp8foR9kYuGVeecMDk0EwEea0GVucI6yUBppZLLnNqQVZE2nOMt3qklLDqLpHxFhfElbVwFq1auEh/' +
'150xzPVMy9NvnD5OrGDa0SXpV47In2HbUv6MUeNBraAxHrQP8dWdubX1waWMrK4xrmP1dINjWoG2ExhGEoD4d9MCa3y13/rq4Nav' +
'xsOX6+KrdP/XmBhxnqQxMQ5ZkjZN1jfsB2Wj6z7cZyfwdISNb2AWu68Teddf5vZsCopMpfnKD1+AIWIB/zN+9d1//e7X3/1k/Po3' +
'xh9+9/s//rcfvzN+/cNPxq9+8/uP/9uPv/vhJ14MavxDBkIo2C7AuVUk+6esMmOAT8tI9sc83hmreBevY3RGHfJs87xfp+t4ndxD' +
'HaW3rDCWyc5Yp8UR1hyULbbpX+P9OjN2cQq/QfDJjb88J0bt+IIaJoc4j7fb+Az1vyQ5VA2+ozzdPmXGPjOesjz9K3jdjH1srLIc' +
'mgvNEz4yqIO7yeBGkW1fbZ9jIzGed7Gx//iPlwxtM/FxlxWbJOcfBW2A78iMxIiN7fMxRhPMD8YxPWAfVE7AeJXtDvH+KTYyY/v8' +
'GOf3xi7bH+EKTCRoLDF2cY7i8yp+SfI93Pj4j2fLsjpsOg1Dzj5ex5bi0TvE6f74X1KYHrI/T0jhQqU7orn5skzyu/fvj2q6c3Eh' +
'zhNQO4T0bdzhPfnxbJXE+7J0aTMWP7nsXz8Mt5RXcwhLWRzxl+JvjEERfyNaprwuzN3i50u2XcX7TG5g/JIoL5GUKvFQbWAXF4Rx' +
'tqozXVdNqmjx6o/4We2AVVwct1W7y5jk6lUCji5+ixRx4lcR//ycV78Ej3v1oiOEBBf4rvISuobvYLEqivwfYLCbztuf0/16oUwD' +
'0nLovpqVi2QtLZL7amr/pzwpDmke/ydp3ZQLj293GBKGWoTrl7rZ01CcyvczlKefLub3VdL6p3acisYP0ywFjqwqhM+8Y76+mN6p' +
'o27TT02HTt1U8PBZLm8n+Pklv7pRxCn01DozYpBnlB6aFNnWyJ6N7XM8rbsL7B7AsDlfxbv/jrnXCDePWBSv/QkTSpYNrOm6Na6d' +
'4nn/2qL2vWX77Q8qVtaK6xB6ikz0zECYI3hlHFdRFhmnSrWdccgWNKC0QYO7c61R5jFYc5CKYXep31VfHnrcBBODvgr51jjIYXkI' +
'KlLyq5mxfo4LY5Nu4Twv5F28qA8mYlTHDZ5L22R/zPipxI/davwPebpfpYd4a0zg9nMRG5bDpveGRW2B4SCGRSNYXZu8RGWIkclO' +
'xeItVvi3Q5zfW4I54R5QKvHucA+4mBgmwr3lEZAB7h2LfiDyE5F4wrPFE075BCwbeCSwAugKtPHBG61Nlv8mXj1Nyv1lkmcnkqfS' +
'lMk2m8VkgnM3z07WIc6nX70x30y/etPNMS9PW3gIW6HzP+aQvcF+jbbG9X0rIKfWy+bZZkNW23h3mPA1g/mL8hR5zggsW0rsaSNr' +
'YJ4cwLMP/3zD8J8mbEOrA0LB2RvJsYhWkLhI/rT4HvugznuGxwLuvLD5w1kpEa530g1WdZ4Wb15RSozlk+p9S2eO5ZjwKm51wj7c' +
'HXimF6kSZf9KZ8uTySMq/jRfPpHlae6R5RPsuUx5CoT5MqDcovVrvgWfIKwKmPZ4AOxgy0tBlKlk3a4XLzn3W/l27pDzQC3kJla5' +
'4aWBptItqh6Ew1zqplczgDHF23h1TEFETIw4X/G9+JCs8xhkPX5ygRuNi1JyU7vSx9d2UmcxSU3Lm76KZm+IsYIBiWYTqw6596xI' +
'GgjLV3oS6+BjR2tea2YFmrGjkgGhRzFo7LSrszNfnV4x0qTNWZ3RuW375uqpdcesHmnUOpD5px6anva1Qn7/1JxiLQ7DRiukUJc3' +
'Ysa0FUM0edX9CEiaehk0miMqfKM0Z8wHt2agRMsmJmC6fYph5mX7tXwq6KeZq51m6RlnGatR2a6yvGH+ubM3zZmVnrjzvs7N4svL' +
'FcnMiJFq9g7d/LM874b5l57nKcwl7NhWoRaMNT2L8UyfZoykZ7Pn4SvnovZMmVmNvA89XA8S7EA3VZ3W0PX0UHnCnBA6dkLoGP6r' +
'TnajwbX2itqzepJWKfgcmenrhBiy0KwSyk85Fr/RsKYxbVR3dU/7ny+Nab9/fkn2MO/5/AdVfZvtHxMifBC46QoNXbsUPO1SKM5u' +
'5ZlKZ6GyDN6A3dqFQ90RrikXXVO1O6LOhOLyTdeXVpSyTztKh5UureIMyTlcdGMxecNWViPQA5ZQXHmmtdePvpPHyzgtEQLG4euv' +
'8Qn69dc88NRWOrF3WhoqQMatADKu2cLGuKZys2vWii6DPdWuQpQHl648GztPe6HwaiWmQDt7jufyuA7guD7CcR0Ajrs5QY5iU/Sl' +
'TTHSbYpRj0B1PM+P1fY1Pz6R44kcNfJUyyL5amYck+1TvM6MQ7Y/Pq8zVX6SBgnfUfHhwlvUcTqeqxsoUrnt9lYlTX1No/fZ2uiJ' +
'dofabAXbwC4+xtXpJ3/O55ETqK0d8MOZISt3+3A8iHC9P80ntaimLGNIzOB4ktygTHH+v7kibsjH5vcyb7dYpbiQp2redMb576WC' +
'OM07koGz+ZtXzIZHcDRZSNo1fPg8og0HZuNOwt3Iq+zAddyPf89fspzbRnMYUZCeZX1Uo8Cw1vCUCaFZRZ8WWa68mz+0C1djVsty' +
'gCfQKz2Wp9mVtJb/xzMk3WXkTcm10Wnu79iZxuRgUW580FpoqN5S99s82x9LUx2oVy3DcmVBKG3L96UdegU2rXQdG8s4PceGyVsq' +
'HBDCJFUfyBM8ptFjUXz8p/EorHBJIZmjFCQFwt97zXffIz0i/hvwYyIeZblrloIgR8lyR119sTGWu7htueOt5HY7LiupGBGnYQfb' +
'cHiSy0nY6BRZ/1V0EuBd0S/FOCwplBIq9MDSkYifuIT/+0aCGG9a/Sb3B0S6top0gdMbDqfHliWmYdHAxpRe2FW8TSaUVPuIZGTZ' +
'nMl8cxmKiZU+rT8gTF0yfPI/5jwwqvS+oNeoeF6mLYGyZd0Uwrw0uH9e2A9//ob6D39WRvcAaj3fVP48o6AOCYoBNRrBM//MUWc0' +
'lOxZ/HBxFt/PJ1UdAQChv0dYhVlec/BJlFS/h2RGnTRD1ITIFT1uxscmuNOhLj+cIaOKQ2ov4J/huOt16nY7/ppxYJPKiVCsFsUq' +
'2Sfl3tC7NcD/+x5fpZvZR+Qwa+4CLu4Cu3Tdvoc5bJfZUbPi2wvehsVeWnFFqFuBFqvKWAv7IEB1Nlm+g3119fF/7GDTjTEMKdmC' +
'm/EgzEXqblEc41yTXwc76LjAuxV/BFdqQKc5WufZG2Hkp65qJOVKy6I4WheQLPzK8C/hcC7fzN1mvkWdD+AY56C+dKIKBMgP0kEU' +
'R+t4mnYQbX2ZxBt/sxkKWC4ggyIpjlZ+5UQzmmGGKBh3hC1q4xVxcItsS8CjAo6Vwzbeg4tVcroQ4y/PcZEYm/SMrl/wo17reyHG' +
'Ll849uyn2YQ7UX58/56HbGEdPbs9R5LucmDUqf52hJC70y0LcOHIgF0bCWIhe46M1nYEpNgtOYN3HSeDXFp/Wu7E4tEOrtzmruHt' +
'y3H/alaNCay9eJ9sYRDQ7Q1SJYybEClHpKn3NZHY3uynEUHE1XdQiHuB8XBD4ErqRSDhTt87uHOsiewu5R85shhIb6sojw8a3r01' +
'XblJBAf7QSMN3X0ZJF6wYrr7wLnlULqMmP7IP4wZ1IG8wL3xO5C8UcenMn40sMsYwz4LmVgjcwhztolj0SuyCSrVmlCRg9UFvFYa' +
'jKpWxwIQYZwIcxxO0dxMqPiJUw+mimPpGB24pq2PxwMf7qeMLUBo+T6juLpaTG0QBi1Y6HGbGcRXieXgeNXg8u4Pr0kYINVWjqQY' +
'Ut531BkKoDLaEAg8WDSeW8Ms4Q6m6sQvz5ZK7yoFUYFBqgTRCmk0NRJwJybHBIE4yS4BKaI6Zw5xXjpJweMrnf0cMPHDZrOQvZfg' +
'3QULALB3TvWuf0ksP8Q5wTqm5akKX77Os8OkWFWCkPpQ6b/sK63I52119aGhrDbUTq68lpgo0Fp5fzRCTbAWjsFXju3aB76WkFWC' +
'6CCu6sN4uV8nqyyPP/47qg6ZsXqCPw5ZjoN2DzLT6imGGg95DAC97ce/H9J1gvJAskuPQMqQoat8m77kGZRcpsttmh2TVQyoq6Q4' +
'xGCwkwXDdH9M0jyzWswJ/4YYZ2gTdChYM8m6qEToNSzidbLK3r+/y5/3yV1NpiAMnw63x+Tx6ileP+cxn6QwYyGeZ/cM4fLHbJ0V' +
'XUdnH4m12wbwhuNAHXPHnq0L4s7WhWqDnFMGN+ZO6w5e9/ByE8xBfXymXZuDD0l1jacNk14n1xjCZer21djgV21xNYmRoVNJRZ5T' +
'QksBiBvnZRqnTvCyzaW6mvO/cwu0CX4Qhb5oEQAN0gl3sNpQm0TNpGAVVn+2LuRQ7jkD0yvrpTRXzbis1flgdvVwqKPZujArfSQF' +
'2GrnmHzo7UOIeIyaXai3bDCcs0H9HgHbrxz1XQ4pqSy1mBdMR0WO2WSO85phXxL8z6jQMdUUUnpC1hzr//9y9669jWTpmeD3+hWR' +
'blSTIQZDEUEGRYWSKTAlZqXslJQtKjPLLuQWjhiHVHQGI1gRpJKqylzY8M7aPRgDC7jX7fV6MNP2rI020F+mBwOsP1r/pH7B/ITd' +
'9z3XuJBSVrcN7NaHSjEuJ871vb/Pm7HMMPw1y0ieq58ZVQVPyquuPX9YkxgpNYo9lqMIHF8rClTJxIbNcV/JmXYHdkznwTsm2sG9' +
'sa9IxCbH8c4ebiI8y9GOi8vaduGnig3otLXtZe50y63W7TExy/pEVlXhXtideKTx0D3gdQUNs/oP2ALF9casFbXCpeSUYs+0Fw5r' +
'Epz3lNooELNhpVXiRLkuZ03wk3ZFHSstQKjTAuJotqE4ZxfH3dR8auw6nsJiKXN2tJRrxgU3dqne+ZYpdvBMQ0Gqe+Z3o9W+OOlX' +
'aRHrta6aLcMG8jxRdbmsDmBffmCR9bYrCUaRfnI+2dvGvSo0stJVqc/SJIRS2223b0GBbSiR6Dpvra9YIXv4o2+1O283VE7bknEH' +
'DXNMlzC3xC8Xf3XFKm1MxtvYLI7edbWT9DCAMc7wADS19xBei2eVURXP9u79Um0b+w9to7j1ZnSuTnt+TbJQ+7kk8uQriEeHf8Xu' +
'4VfKNU2kPKK9vA1Gn+Pc7ZeUvHqGiiSX0WHzAfhJdVXIuFtpAPFdPdvrA7hqNmhGn3uHHbsb9IFiCEGkJDXK+F9i7mSZpYCV4KeK' +
'2noAZMvDyAImb6nl2FwJo/Ejd+L0nM4DQVjbTC7Zr8rSfSkrFW8wMuB264Xp/Q3CtOeWPvNpYqMsblDVI/p+FRPRk8t27/hxIHW6' +
'BF5vV+VIv6QViJF3NdWjioG4KX9LrK++oFvkTSyiYT+0XqLDCRaTAnqfLgCswjCm2xQJDk2pDHGfPaBTSOKYDsfIh/NwA+A2jbJX' +
'3Qkb90GhS1xUxg75QnUr9+o+oNPp1KOk95AZYHqUlDc3yA736YaV1cKkPEkhJhBHtkVWYyl8gk07CtCmr+Rxz/MVHovvP3B5cWBe' +
'Tw7P+UQOJleFzZOrlqX/2zTnckboPqhnhUndmIlcBWas12f7GhvZJnxxGcvtbJK+Nloj7mmX2UVcp0qXne1S3T12DmdTu/yLvW16' +
'dXH7RhM6ycjk3TZyA3Zg3JQw094nkRt2ur1PJDfKXiHPwT0LfD/D7QtiUzZeORs4TrfemsSouvNgWGO9FxuaZF1wvR9i89rcf65S' +
'6LJExccgtwHYT2NN0sQytlLO3MMF5EYw77CmnG1R0awrqbtR/vS4k+F+IZ2JOX3JVT/BJlai2UtQ95QRZaWQLWpoNt4+bPyo0/Hd' +
'TgiJ9rzyS73xiau2crZstx+0bbeu0lfbY+cVdVmmPJclvOqxYIEVdne7BW/7nunKz5b3TLdkL/tE62tNm94PbpFv4L0NZHlrmyXR' +
'Xpp5VmUQkwqx0zCANe67ZVuKI9jXxL1Pd3i52lbwtzZSJeL5dZamc3V8x/i72dY0Uq4rNn7kONPpRCtvyp/lXB/Zvt312bPTaW9K' +
'aKPmBHFsjE3KkDfBelB1W74jVRU2V27JP6Ce3JcSA1M6tZOhgDgczrexCHsRjaNs4UkLTK7myLaVAao8oD3i0c60UYozanPFi01b' +
'h7EYrzoeKaz6dBLu1U4L3+t9JXa5GheXz7kbntpCL/Yda8+xfIZiVyUZnZLRv5rrsp2U4OQ32xAp2bV75gaNru6BTxF5uvd8ZXM3' +
'NjkWSgRC7SjG4D3G+LZuqXB1r9GQV37GOu5+bSGB7kPs6vcvShUTl4s8TUBP4ROyzcLuWM32nnjU2vrufTIlVFBTxAjrqgmd2O5z' +
'0iKKpwk2eY+UgOquo5uuNxNSpbR0Nhset7fhObotr/9gW15GonjjjthSbOlhbJsp7+2qAFm98QkCZKfsIis0upXJPrDK0m/rV4TK' +
'6xvMYuIW7q4tJ14ZT7nI1WWMjm1GvZaQynIB73xgIOKJQTkyi4HwKD/I8d7bkGZ4r6eD22z2PtlaYT/0C4y/1lqFtnkbthfLvs+5' +
'7Qgv6afV+vlYzqFg4Rb1McoQfxjlGBQCMRsBlIc0FtndbxY8qkdG+LQwGwLgiKAWQbKMMgMhjOJ0QuaI6CCDzouwVd2D6qwgEveH' +
'D40fOZ7TdRj+TIGNQySQBZE+1uuT0Zuv37B/nm/KGvm0neZWmXxXBmznAxcCWmdrRwcNh/7sznJzZ5Zbxuy2fO8P1b013Bc9KjEg' +
'ON2z9WC2dg5m68cDaLTFxncwW7cGs5w7kPixnq1xCooHml9siQnB84sN3w5mt87B7BYbFg8czG6rDePszkrogVpv2L2Pnz3IWAwo' +
'IFp40ZZIIKMJSTUEYbSpcRPld7++obFx9ysOhUVCHfZlkg88H3CYa1ZikpsA7F5dhkkuw44na1e/rY/PFA1UnpDzKlqSyLE0jv9w' +
'MLl1DvCvx4PJrcv+bLXMwlNfDiZr9tSXjweTNXvqy2IQPCCb4uWdDmTNYTs7PviKGYKq27GVIV6DT30MBSlKIe4YM7UeNNlnbLcA' +
'fgYwqb2uuTPJLSO8ZQ/9YUuWNxPYlnbPg2eUKrh+7PU+fAhv2T/rJ2/etNmFJ2+et71eXR9QUNGmU/tCx9yBTPswHzSLqHpdRHHV' +
'w0TrnWrh2gpFWs3mCLItiTObdi5J7n4VicJAHI4It2wzTULILAO/9wQC3vIJ1TfnevDmzS7gYd8O3jzHPy4IH/48SpoiSjCaNtNk' +
'PMkoTZqTtTW5teA5swRLnHkD9yDzHg/8g8xrDbyNht1CEk8dB2AdIGtAHYbyJO3Mg6h9HftCAY8+HHGTdT3zdqD3WGxT+xuQEerx' +
'NTepFjUOJ5zULbHkrAeuY6lZ1BAZJttSwzxQ0CuPuPojWL29hoFPyokzk3VbfNqa3Gp/wx8Anyn+0FO2rtIMoS8Ej52nMYYtJjRN' +
'WMpNmkO0LUkRIgDAWHIgkjQUMBmfwt361bgLCXaVQ071e5yEchvs1tN4lUEu8WcbJBM8d0zRxtgBoAuOBTQBxLAakajUtFPTYa9f' +
'o/Q9oAdeF4oQvnnT7vahB92+5XU39KDwvf2DbalxGI2c5svxki4GHYDAh9wxyGgT7ACy41znYLHuPB68edNmf7YG4iV+ePWTDy24' +
'UIRgKyYzf6q3HZa53O6b5+2HNc0e3Nq6ECUgfQ+GdQsjfN5mf24doetget093eBPfcIIcX4f0rR68N4R3p91fEqT1TNkYiLleE6T' +
'FcD83UT5isQIdEbni4xaRgKgl0tIvALhRjIIIWRbyCo4p4CCOX1dqsiA7j8e9A4yRfXvoflbKH7Xsr12BhlZXbMuRtG17ytvWaL3' +
'OwV+tmN7nbprPI+1QP8rzpS6g+gebB+srC8G1cUghZ6oWcLryWxAdkXZ1ZcnO57RMmRVBMd7mOdroqHmkWQGaO/WRIPLw2turxpU' +
'UnmxODNQ0L7STmnyet4nzJcrJduH88nS93yWgf67Ypf3MEs9y/RTOJjvb2EID2Nhew/gH32rb71puz3rOfwP6qf+AO5VRALW/zNG' +
'z0YnlwL8t3BnZxfe+GZFYmYzgVQFOqXRMs0DY0IiI08ZalzOwA3iVQyhifkyuqGZkaeQ9xEyJN9rkC2AHvUdowXKF51EJIZsm5s0' +
'XhL4SIIYvVcZMaZ3/y2ms1QULZqufwJdWN4OXMjff5aROR3NycDtaYVPrlZZvkSYZYRSsBILgfmtOJpSK4++pZCpn1+TBcWTOV0P' +
'AIs5WcXxoRtM15i9cnZ+cTp88fWzLyGhhCwJgDtiooZljF+Ojk7kPdF/DdZxlV8frZYDWbHjxz+eQpFG89DueIEryyRitnKgGmhO' +
'109cEzRPMhG2iUQRS5edjAmN4mayY/s70/WOnI4d/lGT5d4A4oZe/gJSbSckliquADDmA1MsAObpdBUPpuvH7qHd8wLo06FrO/1A' +
'nmWYRvXMXu0zMMt17bgee6aYfJ2UMq45iwClK503TYgo3LeMmwHTwqCPWM+ZlVvYEZ3WMjxj9ij0FCrNwr/mDu83z90k2TK3F6v8' +
'uvndOlhbt8GtdbMO9GDEG+vmNtDDEW/aXUd+DRsNFrE1J+sAP8TbZ5suYFsP5iFg3Y6+xb7Av+YOnx9rlpGboNN12HYM8P8fPsBW' +
'tLJ0yd5ELtU3rXwRJexKe9/aNz9KqosElixqNpzbddgImD3N6zot13fUthEKH5sNlv3+ZEIWJp+ffBFHE7An6g+04YGCADKNU7Kk' +
'GR65JV0vLTV4VXYIeijrtewFbvcAC5/Aq/LTU/w2vyY/XnimPWWfN8Rjcg1bbG76Vt9ky3kbtPe8neGzpskWC5I1oXuB6qO+TPC/' +
'Dx/cvY/FwWVRMnu21sjJnKwvrOm6nnZoNOAiSmaD0pKw/DpImQ7p9pMPny1vUL3LWdDHrYe9YcPz4cIL/mcJ+YiBwopuHdrdoMnO' +
'JtTSNa1ZnL7nZ7QXNOVjTtA3rffAz9jNPe1eJ+jyPcirwcJV48c/5j3nK+p6Jr8gl1O/33Y90QSbA4B2mDCs5YTGAa8hy36BSJtm' +
'CEwlMXl59iA33t8/aV05aZhMzCau11cz1+tbFdAogcHrs3lyPT4nXdsvbRYShuNr8o42E/M7I4e/lIHF9S280kpQslcv5dfp+6ck' +
'SWjWXEbLmFr56srKo1AdnqtBmE5WYLO2Z3Q5iiEXdfn09iRsNq7wRSbc3PMQNt4wbdj+R4ACngAw0DKmD3g3X12V3sxXVx8+NNAO' +
'fmVPYpLnLyIAn0hns5g2G++j5fWEZGHesB49wsGUnyRh2GzA2LlkFlOSXUZzmq6WTfbRS/YO+3uQ06W4LaGLze8KTWYUJGTZau09' +
'1TFYBgiAc0ThbfYlxHmeRpN0hScUuZCWpYomvognplJjSnK6OyHZkuSs1AHYi8ESMqFCkkmNn6azlEs3xMhSwPNXZQwKyabTeJVf' +
'v6RJGCUzvidwFwCR1q/CQcshwgGji2NyGyUz4aXU9lPhHZvtruI12GtTEudUgBrod5GwHagili+H4/H5Kyga8Ww4HgU6jNVP735p' +
'LLMUZk2VLr+5+9XKMlJjjmd4AmCSMUEhcLUIwUpqGlg0HaaECVNLQNBroEl5tWggHh1It1AGM81zS5a5NCiWUkjnVynCv8xNBNJC' +
'rXaSzukcCkwTXB0jSW8YVsVqblylS/jgDFYVPUPQDFawgNLKMbGNofYSDGqaRkZOYtYEJCLTybtFGiVLA6ozkCj5ctE0ixnD6YIm' +
'L2EIrxZy9R7xieXXZQ0AnHtpxRkUnzr4TC4IvzJAQ9eC/Thf0GSwzJhJm+0GOXX42JKvoHG1mk5pRsMXlCz4JYazsiToEwvTACtM' +
'YGWPNFvS3cUqTnnxCcA0zAjfv0hpYTfG5JZm5ncG+8OerJZLYHhsPOJqlNysYk2ILVwGzz/32Ww6+59A/H4bOqAsIOOj0dlo/FVz' +
'0XbNz9kPzqreiqfSm80dErOPTaY3dg6ao53T5cssXdBsedtstNv4UJupgY1Sqs99LdfR8Mbr86O7fy8O58uLIZ5Oo9FatBqPGg9p' +
'Fe0+Zfo+sRMyl1sTjh/NB/DPEVTMeJZmuCWbiwf1O0qmaekDSG4aZ8yj1miBNhS3Gsb3f/x3RqPVZN974nJmfGg0G9//9X82Gi12' +
'4/99kP1hLCkn03MjAfqBx/dRQ2DyBkazcY7PIuQhHG2cGPUeEyfAJpEsqd0wHzQecPqEpQEtHivigHPzGet54/u//UvjmfoyoyYw' +
'znyFX08z1jHuoQLC1WjVtRVsbOvnxjzNMroCyKScRCuLH1c4uDQmD9oFV8ukvLO+/6v/bpxcGC+HF0NDbauHNHYdJcvy/DBK9gIW' +
'On/iiNn5fWCOC7LKgdDASEjKKTIMYnL3T6C8pvE1GDCRuURXqyXy3gT3jt0Qc1NpKc0lAwHewp29nKVj23aDn9QqgbiOwpAm7Cjn' +
'07WNG1TiIwn6x0JR0OLAidva4n/cqrNtdT2rg2m6vtWVgKibXmNF2H3SsDyw8sBrVkcioHOFZNvX3D1nZ8wfZ5z2+SrkMLXPXx0j' +
'X5un+VLxyAIkZZLepHmJjTPC/1FVqmF8B8UCAqQtXZV2SgAbsSQx2cYY2DSA/zFmw5YQRC7orBAgWJ+g7AriskC1qWzJKzSx5bdg' +
'VxvkKqMGmQGvb4KM9Zmq1EjkRiDLu1+JLZSZBxAKcvf3qSXlsZ+mM6yvBNVxSiWWAKskO6PvGaVTrFyxXyyIBpz30UDxXr2Sqc6q' +
'Ja+/n3+U5WR9Myq2joEMIatMssSpS1Ih4qBgdQPgLcjQYYAaByerMEphR8DOvlrdqn1dPKQmCjP469WiCWvOdtGUJFOSZUxE4p8u' +
'ysb4GRZ4JUQTLqYe1Eq5B0LIhL0zNk6HJ2PjxfnZF8NxwIqN4Z5AL6TPtk2UG00G+oPUHyRvzxKbx8O9cE1n5IYYGYLDAM0AWm/a' +
'jIK6xkA25LZ9i79oDIweeGZAoMzzaG7ckAhFe0BaRV6haAqg0SxSkAQLZd0NUd4MdzST9qFxWXz9xej16MX465eji69fPgeqOjB8' +
'zYKJ2+BZmuG8N2PzO3Ho9NiPuO2au+WGzJYLEylbQqKl8WrZEko4O+XX2dtQrv7VxeshCPpfvoT///75F+fG0fnZ69HZ0cn52fCF' +
'hbNB19GMYjmpnERYOoqfZxeKdeCR9h3jy5eWEdJFCtMMaHyQy2509nzL8F3fMnp7DuLxoK5PjUlGQRwBhCDYt6gtiFYd4/uf/bnh' +
'2l1YHn7R5xe7tg+Ny0fZ5c6+vecyawi/0+F33H3fmEex/ga/Ybke3AHEIdM2RnlOcKB3/5RMItQXzu7+9NyYr0KCGlA6p3f/mCq6' +
'E0bTu19Pohi95zSfp8ZPwU7Oa8ehcplGRkavSEySCQUSdfcrgxgXo6Pz05ejs/HQaK4XF/Q9ycDQaAaMgqVqwKizxAReo2uyxGA2' +
'IKtAH3Hj8Qn7nxxrH/kg1JabRClYmNIJCVPzQCwIs8n7Dra3IDBWwpcgQ52JrhcpNu9aML0MeVHWu0PVGLsjJ8houlbXN21jiF0h' +
'RkbhaZrkBLRqOI4glDDmwusIsu5+hupnGBF28YZ+y0WzK4KD+v5nf97p+PznLp+NJIUVdfhMT9I5tHKZwjSH1DiNIDAhSY353S/X' +
'0Ty1YIV991pMKbwKXUUWkspPLdJM2zHQ6znzmk4RkhlEiV/CHeySD+2rzYgtw1c6om8WV1UrvWE6K5jmQxFxRtCZAhPEPhVSw3W+' +
'/+O/9Jxrgx0otCWENIxgIQP4kuvtw34VnedD82BWKN7vu+y+GrNglLiArFsq0K1wkjuOYwlDBo2pEUdXtMwm14uNtAqUPt+xNCO0' +
'7zCX4iJ939ScG7FpuQBKt+ubOz4yA6CTX778+mL0Znhx/PXLk9fnlwPf4QhlcGK+WUXF7YXHiCTLaEZY8cQpmURxtASlTZ4BveOT' +
'NEq+IFFyuopVsOli0ATky3TKyPBgMPi9ZAWgAb/34x/jlSeOeYh/MF8GMM3HA19q9MzIK8hCyK0/BeMuvPJk4DvyHQiB2d0x2p7z' +
'uVRT4FBCsUyFvi8+0La9nWZz0YYaMn7RAAkjusB5vjG/Y4Z3PcLtxjyoLI9rTVvNgsPl8U17eugGUFzL+PgZVEFk8/EeEJvfPxoM' +
'fm+VhHQaJTT8PZNftb/++io8UvM50Ob2QN8qkrCpGY91LxdyLCGNxI8HpS1gFvoPmyi2HJs58ct3Sq/ic2rzxbvl+67dYdNZ7x09' +
'OTs5Pflii3tUygUheD2RM+ZceFnNmU4jyEhOjWa6QqqQciEC7FFw+kKCuivlgHCM+iAhRIaY6wDHUnaXdjFyQ5K7f2Rl4mFuT8/P' +
'xpeji6/Phqej8eA75hoOGuN0fpWRhjUl+VL8Ml7TOP22AY6mkGZBY5hhSdMzmiYN64osg8Zpmk3AG/uazBdRljaAsuU0W9AEGmF/' +
'ILjfayiwac3JjAaNUzJLjVH+zYrGdJk2rKtstaRB42m2WhIoN0HzhjVLYzoPGl/APzARL6HUV8MK6TxNgsbx6PTu52cn5yAUnl/g' +
'V2fXKXT8GUmWJJ+LTr5P42nQeJFepQYOKUob1ixJ5zRofJGA9W4M/k4SplnDmsHBChpfnHwxPLscGWej8zM2njiC58fwj3F095t8' +
'Hk3ShpW/w+4nQUMOxfhiRbOM4kTQfLIK4U+4z/9knfp4AFsDTY9gg4jADgeztMhIUWjchcW0UJaMJjFTYGmJFeIOEEv79Hw8/vri' +
'HJYXywh+B8c0aODUNCzgXwRGcjE6MZ4Nzy6H49MhHyYzjaAzo/EjQilgQlsGYuAFnr2HJQZFazB9pda+ODs/PTeOh8azF+cXo/Hl' +
'EO7z1hyH+sSRrYmChbw1WCD2edbai/On58bwxbOhMR7+wauLoeiaaI1nK6q+9Qp9gyXU+ibW8vjcOB6NRxeX57w92RpCn6jWOn6h' +
'Odh9enPnL0anIP0eXZyML4cvjPGrlxej0/OGxdvbC6f7MHOiuUJruHe11uQmPj43Xr96cXT3p+elhZhO/T3P07rXLTQIp0mfu9Mh' +
'yOR/+HR0oTpWbA5hNFRz/cJgy7tkeHL2fKg2yvG58cXohRpr3w27U7KpNU4EGpZY19Hrk+Hl3Z9CM8OnJ+PT8lhhmxQ23f62hYVN' +
'd3xuHA3Hl6MX58b4/PTpxQk0KTpH/Emhta0Td3L6cnQxPD6/MF6fnxzLLSf7dtXthpv7Vl7X8ehi+Ozk1Dga3v0F9HH0YjS+PBm+' +
'kDPHS7jre/izt3q4SprndRqadry5PVq7Io3STF2DOzBDJ2d3f3HECOXYeHYxPDovaw+egyHiec75EXCg/9lHseMzFt9994/EaN5E' +
'IbGMkIBTBkBbv1kx6X4XRMGligFiESQ5EqsbilJzviDvk1FC57fIma7idKIFm6BBCb5vQlH1DOT0RClRNEYZF+y4N2hOuGEqBpQU' +
'n2U0z9GGdCx0F21QRHQdjRzQCCT/rEjMlSOwamVzElvMKMBadR3nc0167zm2cV4ySaGUbOAMMkutKOACxkj+KFXTS+eo4QlrBRsq' +
'l/8pdA8NnGhWALMNpJUsUUh8CkuCYUFLMr+6+9Wch+ywtWL/lIxTJItv4TWQpeA27iApVNHpFEVyJVuhZPXhAxex5JaTrwICvhC8' +
'xNuPB54mpfqlu08GPUeTe5UIZkOpgh35XNtzzN2uw82FZ3d/8Xr0AhXuFridcpysnC1QlHPLFWUWHS5TGQv6zYomURJB/fmEopon' +
'mCo8hxvw7p9QeugYxOjimRiNdUdryOq9AzdtMg9gLnSzFLQ/fRlMyyAxLEOoG5FFF1k4GFP4sSuYbZGEqW0M4yXWJF1wq37AtsLd' +
'r+cLkhld7rbgxia41EHLANOWNQsKqG/SpuCygYo2jSZC7xsZDVfCE62d3lBpO+XDbxZ3+IbtDW190g4vbG+aoAHymxVbpbLcCxbD' +
'pDDOFihx9Ao+MstWCzDu4tvGJFt9S1jNZZwPUJ1plEoVaYYCapoLXxBdL6GoM7flGs1luni1gCV9Q26oKa1vp69eXJ58jdQUDWAD' +
'aLxEkctOLm77nZE5PU1DyoAn8mtVzB1+PRUvMi31ihjgs4IPBajJGwRIFaziFVlCzpkKvXvwcV3UHtPykGpPZXPxuWcedoMOP4jn' +
'Z8dD4+j56GRYPYWBthd9R1dFc7QugxHj10k0F/ajq2hyDWczN24i8B7AIKF+KqxlaVerplQrRh9tEk21lniY+RGM8hxMcUPAY0+F' +
'gZntK1b9CgrBrCAGw2B7DsOFYtC7p7ARQhYZYBkTmk1UTAYoAhYK4tBT0GRYnih6HaAZQTjAloDMKNOCW9HBZDD6Tfmo8SDJZFQ+' +
'NmZ9JGiiEnYdrCWuEX04FGS2onAam54jJqFVmFoTKcWZ/h4ekznWt5HEIqeMu+n7r8g65lFyCiSNZrm03IgdHjPCDislN1HfOSjc' +
'9LV7vqPtMKdgjEBJAI6e+FgzkewJciSZ5+pQeLICkZ9WvnMbQMKajK0jIc+izL/Jlk2WH7nD/uG5kDsiJdJ7QLBpMnMGhUBLI8vg' +
'SuiwiEIfIatkyp8Sb5oYp/ndOmAw/5O1U4iudwDAEtCjIeeo1XNMq6YaoWEYt+L9W6cQeq+//xzeFxGf+gxPrmm4iilsiObCCmlM' +
'bsVCwhb6yYquqB0lIV2fT5sL88nA0Z1T6hGMmWOu/Pw2mQwnELiNrQpS84jIaxB8pF5lkigvOgiXIZAjG2BfPnzoH+C1NyRLaCii' +
'Q7inJ2X+PbHZOVUPBLcjNSzRUvydHVHB0DfSmKZIfDG6QG90Br+a80aYHk6SpcymtKTZhjM4Ljsg2wFHRcQtHVJXx0OezoG1X4Fn' +
'LGdUIWRVFJJlyiy/URJhtibawMHAA2QNJgJFZ9FwE2jIOhIfhDpI7EJRaMRxoKikrAPFk467VXDA5sKaAHfCHYJ/8QoV+DewGte6' +
'eDV+zvjI6fBLFRmzSJc53wjsRUTOx8uDr77jR/c2aO87HzFQRkBoiIe94sNQcRcf9z9a/EK/yy/Uvt95+PuW6s6b563+hga7n9Zg' +
'u+9jexA1yp9o6ZfkN2SRJLq++1U2iRh34Du86aMEYAZMXoSiIoxVEbDghWnGzcXImAS1qGFjlDEyFHaZlTDNjZho9SN+OIn9AUS2' +
'5UIlLcsgRUIq6CXOsgY/zRIEBs5BHj3G5TjIddgQSZSJ08qjXXyCgQrzCG/b6Vm209MI9Q7esPc9C9IQZEIvflqGA2+n0vs+UOl9' +
'v5ZK30ei4eXn8PLHUt2a3R1GAlDkQzmZRLr9Fikgc7cZTaEbGAOjDwo55MDEKe8P6iiMkB2AEDkwPO9zJFLgIGQNSReSDIGgOQER' +
'bE5y1ooKCgBixhJ2jSiZRkm0JMZ8FS8jCNMmvMueowTU6wWz6q+S5eOBe+jyKenYHlsiCyrb8CAVFkxHYlp6pcn/7h7a+16g8gAB' +
'z9trs7ttyLB3eG3FG4zMmNMxpcngu49w6T1hTIjipjIUV6JilxX5PdthRZ5/tRgsWhHwkumgYH65WvAFhHLo6ZzuYqbMDckiMmep' +
'M4zec3gInFmDGM/OL+7+bIimeixyw1x3ROwkXJzmgilji1bHMqIZ5GQSRc3NAF12//LPbJvgOiGNMPpr0YxmAWbio/sv/4y6LywV' +
'CK+pcffP8RKYBLDSKCY6NaADTXIJ6RTLu1nfSe0/uFpY+ANKdLMri5bmOop2umyh5QmBp5/Drghwb1jrAA/cV9FbG0Lv5Y9bK0lf' +
'wxQmywAiSCzcZ7BkATb4xBXHhtrQ5jhOl4OIXRGL/xX0GH68HTSr1z58cCDwQeTiVh94Igoi4+phVadopWRyWKDAmJNsAuGwa5Ld' +
'/VKVRWadOiNzOhDttRoQoljTN4TSPDlpBLX3OnDvpBE0Tl43JJGidhjlQIXxC+pjpYoWfKYklWQPDpfvLgdNKBEaqURNCDLr2T5f' +
'LXO3yZ49XcVY45A5ULktDlBMgFxkwDwCtu8wLHhuYBHzRMQwREm5DjhlRXN2BuKkHxjUznYGTXu/2266bXGZlXXmKclppjuwuL7P' +
'KaDFfSKAxpTwWG7+NTYN6ugzog6xSPr5l1f1ODlGpqi9tlAQb4MgLq7dQs2ZN8/xGhrMvW63YYm5PnT3nMDdB9F/Rw5Gj9x7aNOw' +
'B8AYzKSvJ/1DzwnkR7pO4HumJX52ek7Q2Xfkb3vPD+y+/Nm1u0GXV7r5yCX4pyQbR7NBo3FQK7tDYoNUzrGsNJoeAqZAz42frkDu' +
'ZQYlprET1N9XkzQ3mkBGTOm1rpg/MOFnlV+fRkmUJmj7eOKw2Ft1GfUELRHGcazSzVapDaF0VM0t5QwHHhWM89NSsulhA9XeRtAQ' +
'dsDjkfHqdGi8Hv3Ro4YkYQ00nIPMi/G4aBBpYGfGSzKjrWZlbIcsQrnVKHe51TCenhw9Pzl7fg6fbZg8lnl8/vRi9Prk9fBRw5pc' +
'p9GEQiygWZFJn7jbx1Y7EKuhQr3xa9y22miVDUKtRos9MDzGuK7x3V8y3/DFufFy9JNXo7OTM+h7fS839KzkukBCZ7E5Pdai0Jvq' +
'4H7lvBXE6LG95/PZPFOei9GLkXF59yeaB+MRLCI8Bbcw9OpoeGI8u/uTo5MXsJSl7soULHHYXF8dNrcT7ENUw3W0zJfpQhnb+AV1' +
'7Jx+ADKmCP69AkBVES7JjpYBiMOy5T0n6HvqFHtBRx1au+8HgDuZk/fLNF1eN9Qdtx/YPFMfGddNNCPLNLNvoquMLKlpVC7JL361' +
'jxCg7P9ux3kbfLUHsBrWvvMWG9Qjf5WJprAWIvFJ0QfduNTULUhVpUVXTDB6F0Nyq5oMZHaDMU8a37iRGIiPRmoWPDcIBZdmiUCY' +
'yBt8R7fhI7NiZjk61wxzFf33Qrb1/wsLVEWa+93YoX6QNarKCn1khX6BFfaRFcI1iowQcPSmU5/skYbVZyCgXSic2jW1ZDMw/qcr' +
'o+wRmRfcPmB2ZSI3GI5AEV6howadfNwzw5wBC+bsXMQU48Fyo9PuCpMTixZjqQEZehuZ9QXD1dHCzQxSGJCegGPims7SldFcgi+D' +
'ydqmxYyxGc3T+IYyUzAuEt4AC6/yJ8pBQag9hKRjbB0YgSeYvKG6wAxAN+zYobRUNPAUXBzNe90UWwx8BUmKGfUeDQYuRLhrgpe6' +
'oTeJ5wl5b43vBN2SuvHocfVlQCwYVNkE90tiEwVb1O/SbKNOp7tZX4QOblcZH6pk/QA1CX5u1pGqqgCA9JfF/s8KMru973Fx3d7v' +
'HvxbStd6bsoPFKO7jtXpYWVDqEP2KbKwFA7czjYpQBiRtnL+PcfqeJjRozF22+1/EjOvMPEq59bM/ez6U2F6b4bMlHvvgYYz/Khs' +
'sS+mrvDcDLjIed714nHVW4C2/fYgXB4oJwNeewyYx6ANPFLmfpEdpez/IllVRNrKPn3lvLWMST39EIZEJX5WyJvkaJgn+DcoNaM+' +
'UNAGwNf5xfDsmImUXJxW10xTNhMY8OoT91BrrOaNAG8Xmm6Y1qbeQd/+9fWNlxejl8OLUXs80pMgcTSFWfpUxUGpHZYxfHH3s1Pj' +
'+HwsVIix+hZLuSy1Xq8qVGR3g50sKFvaRXj1wtFy9k3NxPOAw9VzTK3gr7ZVnRJtlycjv46my6apefoka+XmseLevFqYushyw8g3' +
'BOHHlCzvfpNFJA8QNumbFc1UMEsKqW8EkyxURCiPTng9vDgZnl2OWUxnFAaN6SqL0jyFoLOYXNE4aDx7dXFyPsagumgCQamPGlBI' +
'GpAuFKU13gcdh4WuQStXMYgvITTDW3n64uTseHgMzbBWvv/F/1pohweuvQ+8rmqHrhdxmkc3acPi7Yy+fPnifHzy+rxh8Xb+9v8u' +
'tMPDLt8HntafWTSDudJGxeM31ai+/6v/qrUj4/LeB25PtQMuNR7Ex9s5PTk74Vd4O3/8d1o7ImwT2tHGFaarjE2PaOf4/NUFmx7R' +
'zl//u8K4WJKm8T7Yw5A+GTZuQA84uQiMjpGD0RbdMzzm13XAtILxFlRzSRoymhzDVE7O+EE8Hj3TtgPGqbbnKQ1J3rB4rKqInD7l' +
'l0FekYGUosfdnt/p0UpkIgtMdO09Cw25gWt3rHA+Y3+6HGiJ/fLVfMXpVdomMQSF8qBPiLsexlMVMp7LkF/RA/fKm0KNgFIYqOhB' +
'1+ddALYquqB/39E6kBFAHGsTDFMXnbjAi8aQX2R9YBHtqhfexCXdPdmLSb93pffCF71wRR+gEonqherCJJ2t5jRO2xmNRA+O+DXj' +
'Aq7xDkA0ufo+7YeTSUdbB9+DSZHfl+vg+KoH+jS42jRMeQx8ewIoa6IXMjL+iF3l+4FF/Yp+dIhH9ryN+0Euxn79PBS6sUxXWdrG' +
'6ou8C5dwBfbkC7zIesDDZ+VKUHfPdbQe9EIgFaIHPTUVntqSnt6HjtYHHoZM2wsYfZKKnuipCS/v/o7f40sjQpflFqXdsENkl3r7' +
'UwdC0KuTUrtDNbrEkiXaNyJZgodtl3MoWDeuiNYFr+t2O/qsuHtA0Ctd6G/vwQSOxmxFf5q2lzSH1ZB7VN4xLsUd3g/IztAmI+zS' +
'3tXGHdJTy+NrJEP1xtPmg8zS9iwFNpRGodyomB7yhXaZ9YMFbcuNOoVqPT+cbLhIn4GoArcAgnuJmMF6RBRePqbTZsQE16LRpkiM' +
'uQiNaiLIFsW7oM1FUDwkClW6UvkJPWGpeI+Z5SpdY4lTzYUVY/cWetLUgnl2iolUQu3jX2Eiz3qh/K4dPS+vkMS3YztO3+SWIsjk' +
'ynUcOddpLXZcu8fv55M0owWcOQce6KAf4GM1IuyUD6hgsZAyPWgjLFQbnQv6ZW7JAGWG6SibtBXDEcYCEkc3lIHm0ITOI5rb0zQb' +
'kcm1ApGi5ncYS2mLmUY1htohJaHJWmi1DoyPwpuCfBvYOvhd0dAE7l2MydlncYCmrZg6eOe1oHkeVm4YmnmUYROgPxJcY9FsJUoT' +
'NB0MGLFYmKHn8OaVV/49SZaDisJxyNRnbUmE8iAjVM0PHwDsFMN9YP/JkJ+gc6BhClabrrwR7EtPvfLxQL8sudEca0IWbZxJGbqa' +
'1K7XIk3jQems5QgcZ7Lcknonv25SRYSGNI35GTW3tcnckuBXx0TbgElqEYOmSG9S3YEOlh9slyPZab5xbrzVv2paroknWYf+1Y28' +
'rWinCX/sJmYh7EbNYbGOCEDvMnNwz7Fcf4s5GOwkQEQt4SsWlmFh5i6BAGckBJMKwJIr4/Bt8Z0yKjC8o6y6/B1xfgLoQRSW7FnC' +
'gIWryIxJwjletCmBJQgsP9Le43plk1HlEa9nQaay3ZPwKh/lCcmSLwfFCbCwsgZAYY7Zn292J2T+R2jpaeNlhTBJsyY2IXFW2q7b' +
'3xlb3DKQtBpK2oegADAajKRGrmwFluKenrut+X1vZ2yxSeIgit1D9jPnCIod0/5pGiVNrlsLzZ8DI/LIBAmx2DED9rvwDnYH/mtY' +
'LqtJwFTv/Z7lex3L7tap3p+oePPDnQALuCeLGLaqlkh8WuB5gyILPCg+Oy7zlEGFyxzUt35Mp3mJMFS5FTtTU5Dawkuw5qaLZY79' +
'hT8G8L8PH1hoEmy35YDGZJHTkDMLRlBA5U9CCvqlSCDSskrA7s/y6jEIA3FGonyJ6qgi9UjGvvqqwVJ4G5bXeWt9JSR6t/P2LV+h' +
'5ZMO8kVMVXcZ+WPH7SuRzem6b035tL/xaaE2uZ72eH/j45BL3LDcrvaw66mnIQZUf5wphoW23e7mx1FAdh396f7mp7nCVXjeczY/' +
'L/N3G1b/LWMLeIk5lzIOcnL3GwbPQGNIOEhzSDhgoDtFGGi2CtrEQvxqoXs8m7hh7Wsd7PpbBiTUFP0Fr7f5E1yQ16IuLL+13LGd' +
'rqm1sLelk9x40LV9ffmdzS8wmX1PXyJXf7xbap/l2+qtu77+vF98nquOns23DB63dEliQDnHByuiHaRT4iOtweIr960Q4pDVpnFc' +
'wpnGJy0D6NRAHfgPH8SRE5Hw6p6qo7QAQWQRPdZkgIMFCiX4pTaKDl8torfYDYDMTeMYLZHse/K28/bAuMooeXdgfBQxpAoyxOgY' +
'cqvmmjM8EMGciCsMG5cHEbJSVWQapRb8vbz7VRgpFAr89GCgbX+QfaWkHEEum5rNVCWnpnb9q49SFJthogX3GnSYaRhfUDtfQYWH' +
'dFCVpbqmaRkAujwf+D0+8fjoAOdsLWSpN2/MA+N20J4zJEkRUsMfdfHRN29ac3hIvCJqkJUe9mraffO8pbcMD7Rr24ISIItlbq8f' +
'ITaXaawH7PeBdvNW3LxlN28PCsG1bmu52/dbzGMK8Ey2JwVjptUOXP2us99SQX++tdz1PUcL2Uck96bbagIENr7g++ZO09Ve6viW' +
'3l5HRd3SgURQxrxndGROyYQGrvWexO8kNrlpQV2soHCSrGlM8uvAscjy3WUA6OYRjcOjMHCsyWqJ/6oYhHfrwLHe3QaOFVOSBI41' +
'zdJvKfwhAdBd8AiSfHnJLoAFyLM9PZBhck2yGZX3e1DiE9wLcHUMTi74NP46jrIv9R9/CF9P0sm7C5pH+TJwLBpHSxpgqor2hTwm' +
'c9ES/H3J/z0K9U51TbwIJS5WeeD2/J2xBaaNd7xrHkqoPb3r8SqZUdGK3bdc6Dn3JAQY2sF/YAWJwpUTtEo3LJCPgkePcE/B31rr' +
'COE6TGaBY0Em9jucfPzrGV+jq1WWXPJ/jxc5zPt1miWlVYpylOzZrCh/tmOJeFXoB3qmcY4aE7itXbnkj4KbGnLgLe6bDlztI9gu' +
'WUICbVBPEmiSkRkNeT+kwiFHDr84gD78FNPq2eAq9k1Li7UNCtAoX8EGf/vhA/zz8aBIHRkj5OolBY32+WJA7evFwO86O3h2wZmO' +
'9iZGGDqe1fUwbhRPIbraB11nZ3wgXPADF6o6UTuczwadrvDOLyNA3fxRJ0QrOdwH7WYgfR9wZb0A0xW2k2Z00OnjDzDSPIUgCg9/' +
'ajta+PpxW0sPrCxyW6XjpsxhGY2PXh2PTi7OITqdy0NLwBmFrP5vVqAoX746ZqBmEKISClkJQ7wQd1Cu7jSmk2tiGRkBVkRWGQHU' +
'tzGmeEOLENkTkvx6l8EVvhy9GI6No/Px5XBsNAGIQAuDTzPTkOg5szReUGPEy3LYxiimxgxSHGSXBZIlZZiflmoJLt6QGckCwFnO' +
'qUQKTADHLaM8uTplY3kkzAGFPbDfr90Cva7Vr2wBzy1uAacv9oDbK+0Bj3hTqLeu9gBXH/ke6Kot4HaLW2CvsgOgPk15B8C3BHUQ' +
'4W546MiSJJ5U/Nu3QjVdt9dm4NRuHsnV6w7Jvlc7QXt9a79XniB3vzRBvpygveoEdTt9fYK4WbhmglgzcoJ6lQnq+PXjQjWi/uTX' +
'r3rf6lcG5RUPvhyRVxqR0+uEHimPiDhiRJ4akV9c8U5t75m2V9d7b6+2927Hs9yeU1mUrt5/u+/JETjlEYTelVsYAXefVEfQc0pL' +
'UjcC1BHrBtCtP3RQlN2tUt7SAkChLTECvzQCt7KruJu3ZgR+aQ3Km8qtXxXU2GsHVX9Q+iAAVRelX7+pOqUB7YVX/XBfHxAHfKrZ' +
'VPcNyKk/JUwxqx1Rp54/+p4FNV6LI+r0iqvk+xsZpEedPbdbXCUMehAMUhtVt3RWPL8yrv5DGCRTV+tG2XE2SAFY5bA8ym5xlF01' +
'Sqcyyo7XCYujvOo4kh701SC90nFyu9VB9h8wSGY1qBskmEVrB9m1uhWK1ykdODlGr7KS4OrslFaS9jpijD2NipcWcr8yxL0HjBCN' +
'FHUD3NtA0T2r79xLUBSbqm5Vl/iTzbKczqZc5x425fkPGKEwFdWyrXq6CZmzbv8eZrxRVHH6nbDb28yJO2qIe8URVnepW09iwPpX' +
'y8j6WxhZdUAFCsPl4lpW7BG36zubV+1TWTE3pX4C1XcdDwJCfyjZr3LijbJE94fxMTT31q7JhgG5fcv1kTc3wdLR9RyzODS/sDp7' +
'/Y1ihuu4pEg0eEyXIP+aelSii3IodXS8ngL4fWtfdbvTL3d7/2HSneu7XrHTHLau2mnPr+n0ZwZvWXPr4oUdZhsydUsTKL9ybUTM' +
'N2OoEPPdw+W/hnGz8UtXbd/il3agcLuMGseiewPX7lQ7W+gOXtqBoOziACTVkhj4utGsiF6GqicGyirsroDl0Z++Ork8ZxqgVUKh' +
'VuBXQr2j36yiBYJjp0Yzfxclxt0vDJLNCf7LCwnkLLMoYSBaWUaXkH0KKR4MShptH0vwyNz9ehlNUg6KBxrvPM0Q1g5gh7M5QWj6' +
'mCYhoHmCoounR6GGYyUxg84Xqyy7+/t0d0bjdFf6DRQ+ng71yrH3EEnW1p3RV4tBcebuy0xY6C/IFO8PH64WDM+fTZ6WvM6z1kGF' +
'YHGtlnwI0ZcgCjQUBea5zRAmXCvv27VyGo/fp1mI27SZ0/jommTwA2JT+KTAsbLd/k6zuVr8+MerhQ0TDOEJJhor7Z66QxbphGC9' +
'X+3+nq8e+Okq+lZ/19FeDleLmN9jDp7fX939+tvUeBYlMP+IJoXZ9KpuZiDXE0F6DYYqzjcJpgThYgmjgbQOMGMZ49A8PQOnewCz' +
'TdUaDBbydyG//KCUFS6vi9PBIGkUzJuG4ihWqYz8xgte4FmRR4QF2ohne47R1FEFzUAA2OCenxDKQBCk/UThRbBImCg9MG5onE5Y' +
'rAtFYw/0c7GKc94ATPFKHi3M/bN4mRqFqZcZ0XyRJmhKgtQssoT6SZDchzlWS5ZLZShcRQa9B8G123EqVznYhTClvX4UyWbESlst' +
'MDdeDgoYjItFMcsGlw3/YoyiqNUe+l5QltgOu/2g25WRHeCEnIsUeQgywmWHjYhQRCJICACCEbOMAYYYzT5DtcQXxSgBNqndtTAH' +
'X2ayrTj2gSHomOcUM0DBjCdw/JjFDJ7GzSLRHwStMGutY3rY2L7vwKlsLrD2BKC974ALomX3/B2kHeYO/5BiC/gJ5jY5LF4MmtU8' +
'kA8fGPcTmVPmod0PXNPckUtWZGmlNWHmX2U6Oez3gqIRWHsC1cFD3wmYnFnwq3TBr8JG6Xh9UwgMO02737K9mt6U+Lqkoc2uJ+bL' +
'Nzmjt5rF5FSc7QBNBBCoUdM6yhsiVoZz8Gpkl+e0FoudbtDpwr+actnpOXir75SEqT5e9qUNpWh17peVFWhQOkcGTc/11ZT1fWux' +
'2NkzcSrtPb9le37NSGSmm2vv7crbBfmUuUFk7BHzSgqZqPhLBPsV0e9tz1NyCGZprFSWhgoRIzLdAyJvVnAKMME0zZZc6NBY480y' +
'XYKbWiR3VF3ViNe/TJetwY39Xjiq+cs1vmp41BI9GIhmZcSZcEvfgFv6Jnosv8td0zfMNX3DfNPy9ZvoLXw8mjZvlH+68pGbqOyj' +
'RlGOP8dCX2V6B8xvc/shUr+5JcmsftN9e1D/HZG2Ad+p8WXUTpEM70CY9ulqBrFBynWOCEkhL6G0RBJMgKVK+ibaVD05UFdZoXdx' +
'CyOYtbvgslPvTdJEUgCN34v7mIeCYDOF+xtmQqQJmd8VJHapRlX0Biy4UVQEdoTetVG2d22fu7yVA73YD5lohB3R2/Zs90D1jX9J' +
'JxqKgu53rWbhHmL8iA5v6d1eQfVogYlhW2dVNlOltzYjYHImdaNi7ae790yMOBJsgZhS5nJdLNsRZrLihHW2rB6fCz6bzIj5abNp' +
'MmbQ0k00NUMDZ3txVsuWtq3jxgwtfdBqzHavX9mAfnHalYFUcsWuVZkNe8+8Z/YFoaiu895BRcVl42bTIvldU/0N+svOfsvtiwn0' +
'DiTom66DoxAimYkMFOWC9cBwfZTZBYyyADZuMv0DpTbnc+mwJD9d5SyL5QVNDXd/F7Ykh5W9+002X7HqtzUKsCnB3LV6OeVCIhq/' +
'moM2qSdFFEdkGfPFQGbl81f+P6T+CTmVj2cwZxHLZb1rritkVe+pYAOsGF+JAZQuIt1n5bKVgjAvaQjgAdlpqqu74ARRvS1J1ZjC' +
'UaitJCXseY2EPecidkFnmS/MHdv1d/CbaPwyy0Yf1h2eS3OfvOr2xMc929sqqHb8mq7gt5iUuwPpZUxRx50rrT1GCw6N5MUo2851' +
'4RbtbXhFMt+il6CvbdrsfSm6uDlfaDWIjIqnZZ69Z38VSANcxTwZOXlK0MUoIM3k9UgYCDQpkybXq7nMD2bIfxIkEDFNAigMQJJr' +
'qFzJlHJN0+YIhdoB/mkEYTQDDoxpuTYgHhTtgewRTogVnA27LB/WKaUGs+l65X3Cb3YVBudHLetGA4/AXBs8TTzRhs0G/6HL5ZUK' +
'5xidyOKrn3iMgogoehbhv7b2MJNhT2JI3Fqui4kKewg/ox1vqI5sFU/thw+UpxzIgPcNcY7yJ6D8bexroUps4RWNkIgRVCq6ikyD' +
'//Gf/s9fqlicR8a5kFNlFE417qYYQJOujBXgCMswmUI+grtfyL7f71mdfc+C4MDGEuZmFlNAtpBrymNAaaFUlnGypEluZAQCU9FQ' +
'lqULMg+wNNWvv1lFDBEZ1z23DM6NwcQpUE/13OeL4cXo64vRi5MjLfF5kmZkQlQS4/nF8O7PABCMVTXiOdr/8b+ovEEOMqSSEJPV' +
'JKayhbO7vzl6MTpX9XNE+vo/6E3gJOl5nXri9Xh4BNWGjNPz0fFwDP2WzfzL3+mtYBCBlv0eE7D7VsfyxYvhEZaPEcP5X1QrvAiP' +
'los/0zIp7372xcnxyHh5cTI+Hcr3IaW/lPlerD8D63RBMnpB42jSXFu3EiErgysDbSm+qgblaXdl6hOqaml2pbB3MZC07XatmzUL' +
'yGt30Tdu3dzy367vWO2+Y7Jo0wZ+umHhPwH+37ohECy4DJyPheyZtXXb3mMJOX/7D8bJ5egUF4FvcJahzzc4zy+CqGJskvEHq9/j' +
'+T4st6h82/NYDeaerMHMjonT7Vmu3+tbttevHBQti4QsFvGtmmBsGqc4jqZ0Gc2pnZGMPgM+2mqJ8Nt5PuPSAoSKY2+YFCvOgIZg' +
'cU1JrDNjndvu2MKJI/MklVqgP2jJ+y1oj7+E3Wg18BJkGf3H/9Io2Fr0nvGjxTvG/RpHGGYL1QS0BgURMl5enJ9dnj/a3CY/a9pg' +
'ZyRK9ME295wWCqI7rt/ie9IH+a9Q25EPBzl0awBtHBjZKjnSfuMDGwsz45uleuYavxfzBC1BQhgSg83DEodfMIZ7MlNlLiq1WWy0' +
'kv/EFcjmFIz00O76AeAbfdRX8fIc8FqOzs++GL0YHgNiC0c5ma7taUbpt5ThnjDnKFpIgLgImYJvjyi5WcXa9wuXrZ7+wROsFsxg' +
'ZV6eXxi9nC/0Z9tYHma/4VFutNiUIahk4UA6BQJQbaPX2xlb83ym57jt6RSgWjtdbx/RzDWCUMOXu8UO9SyvDxTClySiUFb7G8CW' +
'GWO2c5FlDi8vTp6+ujw3Rl8evXgFCCqAmzm8OB0ao5+8OnkJWJ24G6I0Qc9NQmSNSNYETPdxlC8I+DBBSIZK7FAeKFvSXRZyC1Vm' +
'4RZUh7V0nQ+clrwqMdMNoXoOekimWJbRaNxAGcddANpIG7vcVELgTwjfbUjHKbQRsk4ACLVwrcokWlYeG+QUATVexLB7T8kiTc5o' +
'NLu+SrO8Sa0MJWc8HkLY2JyTwnJHeV7Ko8GAaoko8GcY5UuvmdprK7VvLZ46aj6WhUDZx3bGFk8cLZJv1rlhRsnzaCm7BigDFgAn' +
'TCjjrhawOtbhYhYruyu/cXZ+cTp88fWzL7UNVnzUc1gqK2ymXun5jTNVpR2pRjRDTbyvnw3zwweFn82GYqT2u3VrAI+2qb02d8Md' +
'uLHTdNvNtGxLMg/g8Vt8/LYNLd73ODPVhATisViOZapPqvZZS2tzywotl9l5wtZItSPgBe4BDBAJRvgOQA1MVksU4NUVdpgKQIrs' +
'w8/WNuDGKd4dhQNp+IhCi2MQgCb1xNGgBfg3GUd4B0HXpKFS2Attf+46kPcEL7MkepHZLWggX8Z2j1HPv/m58ewEcH0vno1OLpks' +
'JFCPXFUfobj7Gj+iRDxidTyByVneguVVw9kGY6TFyIXlWG0pdHzUOSAbKckmqTZONsEDNcFqkA9md04vsDt986D6sSuSL0m6eVo9' +
'lk62dTb/x3/6q//NeDl8wYpingID5cLl1V43lKwFIRRLtALCkSer5TFOVxMTsCxGO7X3RdJW7WzlaUwyrf84MzUuq46PZk3M5WFW' +
'S57Oo88dvwSTV+iVx49j6du4nOrTZSfZvdP2v//GeDYChDsos4lTFu5fdXCD9TZO2X6v2LeepfiOpTDAAA936xYLMzIjD9xoP3zm' +
'OvUzl4Zkch3VLZu0fHz4IONETLPmQEECvjpPnc2be5mlN1u2eL9IOIz83e3TNIaZLgxk32JcXilNdV+ckomSxmu2hF8o4pJQkg2q' +
'HKvjOKYNTlTFq4h1ZX7HOTjjT8ReW0TjT212+cpeW1fa5YOPCmSDwRNQkslOQEJZLCvALJZ5AKixFGFXKYpxO2NEhYWt24JXgd9A' +
'4SBAHmUXbs1drw0CIT7InrFu2R+8hbcWaHKA423NyfqF+FvC1nn0auo1rOk6kJT0o9z/RWIKzZb2v6SrTfZxxhQBM7nJO4Gc0XMc' +
'2ebHTQcjJsmEaPldC5pNVxkJmNyIkTHcAonY3iJvKjVIfJMC/ooRI7qahu2tA6SsB9Ret6W4bIS3A5hmKWQbYUEQWe+E61Z4uxPe' +
'KukDY9vodZSEaEC3+I8xi4+mMqhyk8aUysUHL8wAhMEPH4yU60+KdYtvpesBFzQsI70dcEFDf4LEaTIbNFPsbYq93Q3DgyJq9u4O' +
'w/iBlDPAhC7OnKqZUUx4Jld5Exu+bUPDIOuE5oFoMKT5Dat1KSedpbrJ1pCwpMnsictPeJrMHnuwWVF0iUL6uNdlP/BeCy9pM6qf' +
'FG2e1cMHYjHS0t5SSJzsAdkSkynYRTis7A+QLkSRZpfbUxji9z3SBXufUcQ9cRLC9W4YWuEtTtemvT6HwjrxZsLY2876e0yQ+itj' +
'PDq7HJ3d/dmwaDJVUpQg7w+XVwD0v+/LBiQosYcOWQ10eJNY4ZbY0F6RSYpOdr17mOSExjRfapaITXyyLG1U6LxXR+i9f2VC7yl2' +
'hj8rkoNiaTghmydjmUUhTVTmS5W3uf175Z3/8O+N0+HF3c8MUf28KHeXZR59qtw9x9xGzD5djUOIsYoC5/ecTQqZ/lZJj3vYW+W9' +
'n2p7P1Wyej/AIA5BTuRfJbVZgfwhYHgNmShrL93ppDPdA9GQaS8+WmMqL9as/iKL8jkRtgltDzziB1vnG0jCl3QxkOSEvT5e0kWr' +
'9XlXEkZ8iKFVCPHSs3ufKpqDC7Q80um0j4C6rmN5Xi0lLQVC8K642JUH0qgAXc+Vb3MXxCd/G8A1NsieoBRVhE+9lYqOUDrp/gYd' +
'QeA/F1cbPtX+lq7yjazBfxBr+KXx7O5vLk6wms4fjV6Nix4HxR8QSu8azNZf0bf2JE0mZNmsoZZdR0Fo/w7JpkQN89Rxxe7U0hsW' +
'QMnFJbFeaYXb1CzXdk7TTueKy+zuGM+Qt6BHcJQvMxqDECrkUV7fec5KwRAICqcTNGLepKy2Hb4tiQ/5ZhWxAGlu/8QKZsaU3P06' +
'nxAW14ffgMKZJMvojIED6JBN9byvJNaILeACRVKLvQ/q6BaBZsPLzDLtQ8Y1Olu9WlsLuBTGrKfNol2FA4yRd6uMWEaOruAMqz1O' +
'AK8I8jUiqKo2uSbvMjLPLWOR5jQK08QySIbZJWSRinB+bsCdS1ux0dQNa38QxTHEgK0hAudqlQGQwywhWfoOPLjRzLgiyYy1BHBm' +
'Syj4kxp0SqECqqyIDbHnGF7PfcHoYUl32fdkrgVahzcY+KAfTfpvYd2rmvIKFjs272KH6KvUsf06sMK263CrT+gDTJrlgs9gr2bP' +
'VGxAbGXFt6pWpv5WesgT/6yeV0sP+XYptl4QTvztwkmqjCdplbelm3lb2RLJpZl2nx8Qf8/zSgWCquy8HjtSvc5QHrdOMJ4TMf6H' +
'+0k1rN2N3lfHleFmVZmy45t10927b7ofJmm5gb1hgjUe2bfcfTG53obJLc2WICebZeWienCVJqtcd9n2uMPWE/7avuJMhagBzVLj' +
'bIkc6DoWBvewyAHwyjYwWAA/rAIG6ni5z+Nr/un/YD5b4+ndz8/KrNy/X29oC8oqJqVGmp14zLbu10izG2XZHsgFG2XZms3T97du' +
'nk9XI6pKRM+5Tx2oqhAPeefhCoRfaysoiSkdaWvf5kvasMlpviAh1BageZEwPlvb70k2XpLJu1wvaWlVb7fcwjKxW5cDpSFUX3ky' +
'8IEvVW9wmbS0jaue6X6Xbeif/1/GeHQ8Atn0i1eji4shVJCp+eBO32w1PjeOh2fnbM/vOd2O9GlsFOQU86wKS79jAur0JAXVmaxX' +
'ODk1LvpeSURz5TnytnMDHCUKRv+mw+zXD7MkS2wZKLP59CF8gQ20PEwIPVBRX2WPg3C8hlG2hv/dCuGKVoWph0GDybI3zGzJQMLQ' +
'kinCFdl2ZtEKVg1CmMXSjPO7v09t2zYZXNiC5DlhEQt6jCNri8U/zo2ru/+WrHL8iTUEiyBhrCLfNyt6lUHsZEinFJqkMbUlNCbd' +
'hHCpx6sW4jsLCoTQLrCilroMCGdKq9jd0fUQ3h85nVgm00gRFY0nsfKcdcCenafx3W9m0STNFX5e85iu0Op8DK8gyPAkThMs9Gzk' +
'6fwqIya0Qm4ozCHLuMW68iKpO8qXUZ4XbczU5siBj4Uxg/0cgDWjVjsujfcQjGP/wYDglvFzCHoZvh6Nx0PjnO0iVkjrb/9BLo/x' +
'k1ejpxf6/ZJmLazQCsdBYqxfpi9xTQZ1UGbAXCWYGTAEzaAoLfIkmR1H02lTa8xSSGmm+dgF462yzAFYwYvzn7wanb8KpM6ZiFW0' +
'jElMkhkklN/9Mo4mkILBo71xC8uJNsTEIi7jwPYOCra/K3SuKOR2rUc7TWpnLdfbGZuWccV8LqBkKsj2+ofVB7jRfm1d3VbV2o5X' +
'ISX1b0l9ds+xbIiJqtVna7aUVo9U21z+gXa93giDgdFi8h8ZL0u4zPXBzj1Tb5jFcvo9x9oHc5brWY38mxWBkjlY/9dI0iinT3Go' +
'ttOH0oBWp68524RLRAUhFV0lBkC3Yp7XAXO5qT4C6Vyk4DWaZmSCifIqK/FhJ9A/2Gif+nmBPFZiQHQvoSj4kEVLY1A09huPDS2N' +
'zLcc23WMluHYzv7OamHDK7Cp4Yrrw5UQPApJKgt+ZtHSZFPgtRy7pz2C83EeX+PAj9m1wJhkDGjDIAsaA1HCidjdKeBpYJY65lGx' +
'YHeG3pDRcPVtBGdOg9VQ0JGLKAGfpdGsZTCmKEmM8OuYJQ8EWAcG0XhDIYGjnvDzUdsyPVoYROWjaEX78EFdQHFVv4D+Lv2C1OsL' +
'F5HSyA929Q+ySyzlhVuMLkZfXGAsizgfAXKCOJovSAGXfoHQI6xqPBR3thAxk88mArQkq2RCOICnwHCAWVumgCzAKNyC5gh7b0yj' +
'CWEFe4FDKyAJNtkuor1EUH8eWsppZkwBmSP6FlNxOQSnXII6TgvJIWJlDJUwGCVNkG+0aiQg0rRdUxR0AUgKSPrNId8GMrkDLi9M' +
'0jnQ6SifZHSpb6sZHI+7v08P2BBZpo5E6meoGs+j5UD1EkxO+ppxYVK/VNkOldVHbqoAnrEvxc/IyZDI0tHy2Xqgnj3ka/71sy8D' +
'2c9DSaYD1PtwfgbhfAbeCsRy1luwPU97FRUyBgkG30P1btCUVjP8jdmSoP7RWvWP2u/WRmtgNEH2hKs7nuvs4JP89q24fVu9DZHK' +
'3JAIGxUBfsLUOIf9jBsH9vUEomL5CkN2l8UEn5RjfPAlM2u2l7QVihHxjyFoBBBeIc5t0uH3Lc/dbL+qxOC5U39KkY368BYAWVde' +
'enBg3F4AYAYs3z0ByGsAOQlA+o4I1NGOknxJEnGsPlZJ1PbRZ9Moo5vGLwxw+5bX2RRMWPNFzetc99E4ml0vN39y2pvs4ye9TVP+' +
'6Z/MlyTb/EUulTqaD6B37yoLYanHhKVuVVn7tKUIyftEx20WVnrjSHj4AyNefYsBKZBESKHyKOz7KJnQBEOzVewPlzy2DbXzOxyq' +
'VDKf/Jau0koY48PmTvgxtPk7ZSZxmK4LvHv3398FBgB2ARuD0KgwNabRHP6ZrxLGnxBUqBiiU54LIX/tf+JmYQdpjxvCH7aptw0Z' +
'1cdcG/CLu7+bRwkTq6KZ8ZQkM/DHzTJywxJMF6u1vkWAQyOW9qaRCvuycBM/bKRifsRe8es3S0Hr5mlBVaNmNcmjzryJLy9WcTzo' +
'dJ0tPIoD3IAptKBB7s7CHXxfe+hWPcRtjcWHPpayYITk3gFrtGYiCuczs4US9GHjEVaUstgPcRYDdbxYfhPcbWqs2utrnNrdD7yu' +
'GRTuO/r9TuD2zJq8BLmFWIICfsXtBnucDuB+RDlDCFQsuwUMNdEN4dmgmntRMGSBq65SPzfwXu7ek39xYiGFbw4sIBxz81VGInwR' +
'tQ/N2nKEnzsSKgadG3d/klECipjUOziyHdxExLRqFF+Nr8mjEMqNyUv3R6qIx11etGxjnH29u+Lo4u4vLk+Ozo3RqXH3JxcjEZmG' +
'qa66fiuiJHmxu+0BRhAv+QOSZ3DInllQ4jGw8lODlWpyQbQgaGXCT3UbfhrW6OF6KELN/mDhOo0NQfRqr1xQibD2El8JQGJiiHYU' +
'uWlOYHssMp0u3v0Gy/QUIj4xEJqFs8KfxwM5e17PkXlHD4xrfUhkK/fzhIP6iS+YYsLwMXbK/I53DoJbscfpQWVKf2iMtbbKlXDr' +
'Fnfj9WDrVmOvvV61gR8Shi14y4PDsHEDyiDCQvS12tk4ZaDeFKOxax6oic6u2ZwIgBWltbuT6bca6WMk7ZqAVn6STGmWkAiNSnI7' +
'QqQLyito7Y7mBGuWdnK1P3+LnJHt0S3c++5o3vtebTBezSy8T+MbmkUJbdSPeUayjAUPkbt/TNGmgCQcqTu5yqgxpRmAZADnyUky' +
'Q4PC3GAZipWxe3b3E0e/KYlKhi4gGD2ELricQ3oPHXs0X2AhwKzgJhhHyWwVk4xJY6/TKFQDrpHNFhgGJQqeFKnR4rcRlZik5Pwg' +
'SWkBGYH3CEqFZ4SctDXBD5VbmXJK15N4BXBe0hTAQJBCohnv0J9VKPL7Lopj4QsT7eoRSDX3v2N4zJSEEsoDnoI8QLAtXKXyD6bM' +
'6An/WGjuD/jT3E4KTz65ovnyCP4yDfnnAG8VHpMNac9Xr6kXEVFgFS8HHKOSITjg7V0X0HjQYoioNq1Ccj0HvfnwwfPNHWhBSHhz' +
'3HkhlbuOmcrAqFc0qTCrH5hcDqT5zGIoIGwfMPwPifyKwMt0niLdY3Y2WraswcwNmv8atjWzDpEGOyvtW1Ecg0GtanGrWtagn2XT' +
'WlEWZGgzHz6o7AhpvHFdJ+DfPuz2As9Tt7o9J+iA6N23unbXYl2qkdsVIdLJ8ObnS3K+SNRgVhTtLUaz2KMLuiRxbm4NdesxW9Y+' +
'xrBo7ZTk6NLnpZX90OupqXC9frCHqPhNbZJt3w/qlgTq0geuqX9UZluome7K1vdsX187t7bRjt2FCmYlLCMTTK35MtXAufgFPaq6' +
'G9iOvw0Fyaz6cyCkowRcZByPLi7OL4foG62HMIJNVYpG3t1BIz/9FmNiwaLPXE7cqD0noOzQb2lCiqUlgXWK/H4eLKqeytOEcWKM' +
'4ZR2kKJlsRB9WXCNa/mQ5YwL38RcGFi7pnmwsRWzEDAh59r3AwUmddhXG6gfaAtQ8OMwIKJjOqVkSTkYS5lqP8VnxL38NpkMJ8vo' +
'hsL1pobZ+p7c0KOYQlFOhnnP88BPEixRTORLslCzNG9UkHmlIKAQY1b59VMqIR7Julm5ZRVHU0lX4h0ZFBywEJAACM9RsoSIU6h2' +
'uwqEVsOxohU+vYU7Y5lOgDITTURncII5iW9wh81TtJDBsQKQbg5QnqdX1OjiozmKpdC63khTAqCBQ3ZJmUST0/kio6ZlLDGWhHfK' +
'BX+v5wgsKc2rri+EwtxCNX6VX4+XZEbFaqKTEHHacRJJThG1vdWUTwKwXVc9nE9oQgfjo9HZaPyVLKT5ObvAl/Wt/vg1DVcx2yv4' +
'tKxWrikGwpQHQ/kJIIcIXKXvcHSX0ZxmgL95hcWts0RsMKGtFdBGNpgrmCscLF7jjUZH9syeY3WB1exDAcX+PTbeTo+l3uz5Vlc7' +
'C6zby5gVjhyvrh6w1eU7A20B5UweGk24XDg/g8Gge9j4/q//s/GTV8OLy9HluU4lA7xzDunojeKCthrGi5PTl8NHDZV/ERj4OPo4' +
'tUYOtM6NV1ebutbY9hlWf71VojUN/NZobJydGxevxs/xKd6M2qcN4/Xo1Bje/UWhq01VQQAqzg9PXuHbz4YvLoenRqOlHXfkHEaj' +
'VZm8VsM4G1Y+KDQVsSUrrz1xC2oZItWHsuiA6zhOKzDITZQTnh+bG1MwmswNKuU8gT7K/M/y5KoNUCJXh01cm/pB8FmUazZ+1DCD' +
'B61l6SuF9Xw2HMOs4ZEtrOMZgzdqtBAxEhCy/vjvjBejs+O7P7k4OX/0r7RMenf0JaqenQeNvNAv1iVsXytcoWus+XX6/ilJEpo1' +
'KwfbmlxDLP35giamrGEwgcIoQODhocDo+FidAKV+qFdgGW7vc44RhE7JUCP43//xz2WtCr1ageewSuwZMbqf45vAjDBYg1dDYKEJ' +
'IQUkTb1wCpQP2AaYVrfJDxmUpN3r7lbuWrbTtWy3ZwZgP/xksDXRH/M+LMg9zDJtNeQbHI+NRe0S0m9YMt1XF4hksiXIUlxmaipf' +
'SkJuohlZppl9E11lBOTYyqXmVz2IuQc4k7f8zdUiJEv6fBU2TS2yBMtlQjRhGN1EzIQeplFugBjWxpssqAbDSJTgeUMWaRZ9i+Ej' +
'bLWZ/JFqa4rSKltTplEqalEI1mQVOzUs0YpGVydCflcAzc9jQM3P4+ixB/8HpHzNBAKNDvIFeZ8wiwD/pMXMnq1mHkeHXi9oe1AV' +
'j1lBuYmzb7ldkxVrBknEkjUK8KcyRsIT9rv1AJtyAxA6WAWtnsOSGvkTvAp5G663e07BrlRxHeD2OTfGL05OR8Z4ZByfvD45PnmF' +
'vgNepFOkOvDVVOUNOEY6kb4RkrKgnywwchLhiUST0yMoGCQXliv4MVYMIQsywxQ9hBYLeathlOGOwOXMxDpjgZGM5osoS01tkQXg' +
'cgG3ffua1gg/eyx51utvEX6Y9bKDsX4Wr9m9XVBy+wwETok+WiK/0jp9dfTus70pJ4vrci8L3yDXq2zJIlObOvqzSKxxocB40dj/' +
'Ca6gH+gIcp1u2RP0g/xARS9Q19Nz2e73AunwFHwb03xKubWYJjSbRcRofvnSBPspanTGJEMmwapJc9FFIZzwGHVh5wopk1bQ9XND' +
'Yij9ASmOqBV9+RJw1oH2QTkoMDinqwnhAdqiH7LcWJSsklBuepuV3cEmsbwPWUZEGMBEUTPeO7JcQURHz/ncKDDSrvO55KIgb0Ep' +
'C0jEFFWE+FhUfZ90VZDVAHiaKWSmLeMuv3wp4OnZF5V8l9Z8Nikyb+Ta7LM1rLsvWDf8KCieMA2ZqNSk7H/Qiy8XzzIyGdQV/6mT' +
'Tz9jQhzj4K7d29XSMSrPmxjfa3dNIzBsGdOG2+RLwMFmXIQ3qR299eJZmr0AGbDJsMN3VE9ZDwINbv4zIVmWkMeZSsgasNeLz4Tk' +
'WJ9AAjRogZF16wVrgEGdmqLbaXZ1Nii/i9lKpfoJrJnCi69JPODD3oV2EHCTs0dgjtFjvAq88bO6vL2yU08xQX5JpvPtOdZeIZ3P' +
'day2J9P51guWzMf6pLL5omlztQAytlwlhOHqFe1Hju12dtQjv/Nueo7V7tzbTTSVA4at0bxMWfk44zSC36rsmLFchalpG6ejk/P2' +
'5eji9ByYZNSekmwefMbrBmIrsk4EHCANyROPDidjmAEji4UB02VNuLvf//nfJNDCDYlFuTajmRgDYTQRdbwsiIQGApUal+eXwxfi' +
'BmtHo5bQYCCNQmmGX2OUEIZKMLI3Y1HDSPGSu1/wkF94ptkVX/7+Z39ueHe/kATFc/BS1/LvfqGisD3n7hembbwGCrnIRBiypGUw' +
'H9Fsld39EmgTPpIzspfz6meQScPtTZKI8clB6teMEuY9ooJ6pqL6WjpfxHRJmH2ToTJNserijSjuuEwXrxZP0SZzQwNDkRaWD0+B' +
'uXAEfxbYLOfb1kbCCrglA9eUHhGcVdYZfeWkKcxW5BFyX4+uSTKhxsCQBs+gEMBv97yW7fT1o8HPU/H8qLY0INHJjWcMJIjdYaEg' +
'St9seVqrQbNULuWJe1i6ElRAdrqHHSjX1ip1rmishV7salLFVoIukJ9vPMRrvkCSN7nxoEyGa2PGwhzOYz1g9IZ05L6iCz7CTWt0' +
'oeNYbb8mG3ly4ymywEUTLCwKiPkB5+K4oAw5/4A5ySCDgUHlM0yFCVveciYC2M+LArJeF6s0zV2TP76lBprji4d0H8WWFyB0jEG6' +
'FvDkdTFU+i+RXOOfHNmUb7HCdAvBmBPkDsDiAo2WGrGPSeEOzD0khVcmXC63X1pbPSf8HhTpxtH56dNzY91oMZ9uo5CL5rn6ah7R' +
'aIqYeCE1hjEQvSbPYTEDDk+CPpKQ3kB8AzNTiIWEXBr+PpsePdLtE20Krt3d0doTjOiGzBcRRDKl+lfhqoyugB9H6SpZCpM4VlHi' +
'154MXEfThPnVgaPHByAWPX4dHhB3fhD2/La1YYFwRWB6zRCiQbJuTJt1eMxcnyAkHfBzgPivAqzcE8zI1rQYwVgbr4jwn6XYxkJu' +
'qMgv3hTYmKVJlNSdZ68Qt/by7ldLAklmEOyI2nZgLMS1m5TMGWfsqDwf5MYidE2PDdqMuf3b4G1D+AgGvRkftyMeGT8I8qjYKgc/' +
'6twT/fjJYWwqkC3Vo9i8ruV1ZRRbyuFDa19OsfG0HL7mqeg1Tysfsk8nV5uD1zYhqHAHvMNQPvxNAEW/s6DNMgzNJwRv3hu0CeW2' +
'RZpXmfd4+gE4S28IhGzyF0DRZ4dUi+xlyRDAIcnWuF5u2+n4Wr7sJgsQcKgetxZ5G2N4e7LAwdn56yFUazk9vziuZKkqClbFg/y3' +
'iOvFIdcH9nq/y03Sr9skXmGXePfE+H78rGbDQIpDNEnvDR+HbBkODnZEQlbhlTBu3WfbJrfQHiMgxED1SlS0nfKGiyxJWTEDOQa1' +
'IX1Ii/ViDKJ878lA4UtWbhZZLFy+hKoqvPDcJ4YOa3sgTcaTjNJErp/rORgB1XykPsKijK8XT9Ql+3phmno/0oO6OGH1QMkmmK8H' +
'WmNry8hv9Qu3B1tji/N129130LSe37Y7nsBmztdtdRlRn/hlfsVDIqvtSkZvO4redsrlmoDeuranU1pOI/K1lRcohNuvyagvP9Xp' +
'cnsyONO7Wx7nRUt6wqTc0aCcFEnB59t7LN/7r/+dMRpfXoxeDI2j4TGA1m4CJNxgmdb780kUprytijQBO1mwZferhEWQls5G0sKa' +
'KROWbaTFtd2K7ThH8tJh5CVH6tIpcMGPFYZklBLlwaIscsY1rDyRPQwWjwPwXvA8AcwPlqo8N2ia3KyTpWs0KUA8r8UMKeTbVQyX' +
'LjmyFLTxUsL2YSx3QowRwhOhopGJcBc9Kg8WtwheA+KmpsjDA0dpPNic1XooMauCbcmfh9JbEmxMTNQSlrYm4B3KKP1AZpDVhrDw' +
'3luu4++Md6Q8c09+mXhLA9Xq1ohDtYfDlf6fB0KP/5BUml6dA+W38594TqsYuF4jlNWBYtV7UhDNUYv2A3saBFnnMuZhOLaEKwB2' +
'e05Xv1Va19ZE12KqK7BtkeKKncOwgxXzwWBUymwFMA4FbA2cYPI+UREBYEfytuH5aTCqD1drxTfuV0uLsFWb0Zz0nM8HJLWyjCaV' +
'yyonCbJHkFjlWpmmpIAC8UmK4W+jF3a5XvjxXwUI98FK4SbcWx2nmNMpHfh223LwhNt6s5m2Qir5VizQAhSWjOQzLK0FsHSQ8YJZ' +
'LlEG2xtjHK5WCCCT0Jm+u69iMnn3PI1pPaTizthaBp7dBQEI/11Gk3eBY+WUhgGHZuwBSmdBqtMa5T62jql/Kb+OpsvmZvWnK4vD' +
'sGrYry6ggubZ6Ates/Fqb3+iVWyr1ctkdrFXBw1elzZShI39tJwRiKb5ctF02GuTawr4TswDegOJ89kVY8Favgh/JZGlNOECDQcJ' +
'mJ0dvaY1Mz7zmli7O0bRSxSA91UA4SzJ/OruV7zKL9QcZ41iJcMvtZ/MZ8t82zP0NyQ0X8rKcczbuiBQ6G2e5kuZEoX5PRm9QT/m' +
'AN2QwiOIP1Qk84Rk4UgPPYXZvo5i2lwvngzWizO6FjL/etHmFw5YK5AWI5pT8biQdF/j/oKJmJAMsZJoPknjaxR65NIBcgtJxcke' +
'v3o5uhheGCl3R/FFAv8LiSckuftHDiUDONNRbDQhVQZHa7REG+xrBolAGEsIQlCD0wkygTOcOeb+T5YR5tZlvOhuuuIRMbL4OlRa' +
'j6P5FXr48SV4DqOeVZiBXBUeHz1XsHgYdEBhvSY0QVxkg8cegHN8bmp+NUx5w55DwT1ikOXdr0QjCJeXAf+Dyu9ZSG3jDJLJYCct' +
'aKbPJkwUbhjbOBdPi2Zwpm9wDoVzjPBP3v2Krw0Mozm5TtOcHpEsNANjChbNzJAr9FOQX8F1SORykissPYPjyNLVFZHtQvlA3lNb' +
'A+nGzfNELl1rQZMwSmb4Ize/Mwq/MQlL7VbccFy0ATAuEdhO19GMI0stUMlfZTcExPYbyoovxkbTdyzD7fiW4XV9y+js+QBJGHym' +
'oL/SOcTBs9gNESGyoCEsN8RQQFJUTPnKcyglxWZFO5BaDP5CftYRyXwO7y+ydJFmrDO4S/gm5xPDztigEoig1R3npw6Y0Ka4a2BB' +
'wqEaGPnqKkJvBt+tsAfCu1/y5ZF+2TldUzwqMGoAFyQqjj+hcy5joINLRM80v1nJGxAbxpDeAW4DSg+W0Gh4vzXtJaHvMSx1gBET' +
'NSPmecrsqScsUFaaV/BNcfNAMV9inA5Pzi948sLdb/CsQv1qiASCDa+WFk+/Jc8WxibyQpgckh5d4Slyi3eLNEr+H+LevbdxLMsT' +
'/L8+xY0sZEqyKJqkSEmWrQgoHI5IV/kRbTkiqyoQKFAibTNDIlUk5UdkxGJmpzGNGVRht7q3geneHlRnNbYa2dgCBigsFugF+h9/' +
'k/oE/RF2z7lvPmw5sro3gQxLFHl5n+eeex6/X77NpYBcK5LSPolFrubST5OV3MNlAbTFQkkt/GCo0cAEUD/CWR4GSjeJn/zL8IW/' +
'COUe/aA0hookBodtjTSMO4nPEVCBBipchDwkAPPkqecaoMRw6szZeRah11RTLFvEWP1XS9YAeAfNWsJ5FmcRTc/HvQxQuz57fbx7' +
'+1/Jy/FkcvyKvDxhodI/efQZaZNpgkENCFMW50oisHKyh1B1PLb7yzQByYAvGGIzIFYqIY5nkeaCQkVkcAHozAz40PdY0HhTANnj' +
'DRBbQO+wPcsCtFMFuxOLhBuIKJ6Xgi1EdB6MmKSvgpJgLfGNEOtLEVF9mHQpIvvEPOaM7WYUSdRPyDyahkjSmtHA3DwK0wxJWjMD' +
'EPzjENc7D82n3Su8Wlw32IF2fPEF3cYfj9g3LlMeCZnyA2UkacT46JscwsWHFKGYRc97lvWoYWSr6bAxfnF8MiYT5HQ/Joe3vzra' +
'PzwmngW0i5PTk+MJMglDmsKjxsftYrUOf3r65f7uz78anxz9/GAPipaVLP12V+3++Ld/L0P7S0+iExirK2L3m+ymV0cHx7s/prd1' +
'qDiCkH0oan8CdNcTwfk7geYBjMekoiUHey+AOfHkp9WNqfp57fZUPVzVJHnfg1olsh/ubpdaZmXL1Bs45HLNVPr1r6tapxYg2+dU' +
'VpUc7D/dO4F8EUyA6JIxcXkuCcw4FCPwy6B+KhZCgJpUJoroTIp8yLbJJ7ACkxWer1FELoh/DrkwdOcrdtvu8eSwbmKXflt7IpSe' +
'rJoF7KYHTQF45vjg9q9e1Mzu05PxEWwuYKWublTNHWs3reb5qgZqtz6omeqTe1XtrOi78sBp8/zOaf7LX5bGrnqOd+vGQpnmR4AM' +
'Oz5BZNh7Rqim/rX33DlKf/MvNaN0f1P0/r6rLepOvgA8d9JkKqxnWZuwIYPuDovxIgEQWDxlxixiGRRz0PF+IDNZ8zSZJSvy9SpG' +
'FNB5iCkOkLrGeB79Sr1EbJxqV6BZPvdz1L3B7hfF5zRfRdd5mMxTsq20YkzsUEO/lq2mBhxxeBaSNgTcWVg+DTySJyT6VSRx1VZW' +
'g2CDzJ/VNFqpRwU0JooDaZOdp6FXstUyTBGUnR0x5SGKZgqyYZGB8lytma7OcYR8eXCj74AwOvZiSgClJHzF4XUOp1Fq1ag5Nrbt' +
'e9OvwNLE07DpAtBK7thKxmDjj//nfyZHrwt5gS9Pbv/qJ6DP0AUwpHOW/PHvftfQEk+rnqW3PtsTywH0I7xLqwWvYQXtIDOildNN' +
'JNPeFk8H/qjNW9pFqmVeyfJjmWC7eOXL0A/YvseDXvVj/hDPVWF8Fs0xzL/pawuGHQ8h7YtcJKvLMDWobcNncIsAnY0qbYsPsaSZ' +
'K8xS1RtTWFkkWYYx+8KqCyp0suIVGJKX41eTMcxEuq7Z0Q3m8rawT1yGC6iYD5lPaJ1lJwxpJoe6wbuwB8W7aItEz4TsZRxKEow3' +
'7MdQP6PwturNqVyjxTYC9wOPZVP/I5PxwekxaZPd45PTPQDeJ5O9F6/2AKx/79lxxQMbm9LMCVbl09SP5s1r40bYOud+lo9yuPwG' +
'/2UnyI79lu0zj+AOiCugtvpr48aAK+Y1/XPTemw7dovQh7nlGuzWNxziq482a9Puf8SmgVk2QUGQAE+C6r2IwQl1TtGBl2E6S9IU' +
'cnOagN2WwKELoaRymmYmGjZb5RP6VHN5bSxvjPjaiG8K3BgI8zCarfKvoiC/aAJzNGCASJNoraswlEuJQghRJIzZKt8NHls6mht6' +
'FM6fRYojU6kS4LNftUNTArKxYkZmdxtro2Ie6KQfinPDQJ+c0j7Fks5Ddy8ASlF6RM0tyEP0b6bh0wi2mHOY3R9VJwYsGwYsqoBV' +
'JQjzDYdQ3Ahwe8BJztw6F1HOhpTON4QyyghDdQQYYx96LMlYTC0FXMWMQYG+FwDc1y9WzKIn5i0M2OHx673J6M0PCPkm9hfhsLE/' +
'3kcJOxn/2au9hgF5GUPbIO+iOBgCF0wDI/fYzT/em9DE72f74xfHR+MD/gAQB7Bngsg/1x568dPxj2mu98ne672TybF4yHHVhxzt' +
'qdPJqx/Tmu1NTo93x8/G4rHugD+WX6SrLNefG59OXh2O2bMv9k/k6zyPPwebgfbUj179iD6we/LqZ2R372Bvcip6wxyIB2dpkmWN' +
'jz94u429+fLV0e6X0J+NH42fkmf7J3unwCMEhYyfwacX46PdL+HDq5cv9052X53Ctf2TYzK5/RVosPDTy1dHXx4DHv2PXt3+6mfH' +
'jbfbciEukssQMtORRhTnOJsmwsvGE3/fxavZu3mYNcgTXq038NBbSKCCQaffTGivhu2Vp9H5eZjiPAPSD857gySZp5RxAYO/geF1' +
'1LG3GZunRQ3J8qem+Ni2W5/jOxVoF3wIzdFYLoLOcWiuyxGtoSgAJSV+O1zNR4tLc7Gag+tIZnJ4BpYDHmmWdc429Owqis9HNleD' +
'05mCs+pjql4gE1Fo1Mo2dY/MQkaXwMy6q8BnzqYMIODDcmi+Eo1vgNfSj8+5hB4wCT0wroZSREIbRCM3TGurpURv4AxbXJrw14DB' +
'GopbKwJf7wANlGppJVBgnt7+U0bSKAP7G8Rxz8M5sOuo8oRtuw9oeMfsuhoCJf7VGm9uOcXmooS5q7EiJC0cnLlnZw3ui31Azdr/' +
'njVjqiMbRvR9o8jAUPfims1yH5zod+unRfRhWWvb3KoN/tHrgPKu9eCOw+X2cl+NzIY/WtcBxNiD+4721R00bhAGImSfKAPQoGHV' +
'P7afNAgmpcA3CgzN73kMKDjleCuA8dNvsntDm4bWIgeOB6FCYmlC2MmWpV0ZMHqcHFKMzudIkEN99CpFjm2YNqCbq492PYuPiYyO' +
'yC9WcUA5W/k6ZpdaIjuIVrXb4jL6AMD/wSfYbGk6wunxyQly3Z3C1tIcnwA4MhmfHI4neGY6Odk73JtMjlv0fpgHu+CETGfAkuvP' +
'KF0QJ7bk7n/QJIG9Mpwl5AhM0lTHpAojOIR+wBxcyxVQCy/ILFowvCtUPocoXAJmMfDzKPU3gX14AeRb8GyWvI/QPa8qrM1FRLEP' +
'40RPzKD0vSjLQKiz26g4kHUC1pUQks/nCMQBcwgU4FWk/NZMw2WSRehLRAwvLCJHpSykR3doadqiTgPEfdvMqAecQmL7/HbaQsxg' +
'pJEL6e23S1Cwb7+DbqFHutU5RUmmXEeAFxYkJhlnjPEtIxhLOaX1kAHVNNdGKI4AR5YslmEMLjfAAOFvZ4ogLYxQ3yPFHsNkettw' +
'rzkXDd8Jt6FvsmQKTWDPNSkNjeqPhdezKoLbJSPhdQ7byVkyo7k/aNxtUs+NNlYtfDWbIpbRc65p1AVlyFM5hVJuIWZTAQLWomzm' +
'p6Z2IJkmV3swK5dh0JSJMY8e8eWkIf1z8TpNrhqgpKAesKAOIzb/kk04e93+FhXkprIQJF10a4gQCDByX99+l0dzQgfoMnxPfUR4' +
'6uXIHyJpeIWuqMO9yeGYNResYhB1B2dbmLkM04cOnqgRTl7WDQaf0CnRpmqOU+z2O5xSOOnGGH3IqoP/LjEwAf82KYunQeYYt8AI' +
'sanpD+nukPBJ7+jUj8/D4N6+blZ2duUm9y6OLsOaDRAMbxllu1eH+gQqoby7DxlT7HTFVbWAzaYhXYoYOJDE54AzyBFWZmE689Nw' +
'UZxJ+3EeppcAAyTeINzKoCuY3qAjG+inaXKVffigSO40ucLcvw8fnNaGaXX5ye81HrNNz8mIaZpkDCSaxOz2Kb4frsltJm9Nd0uZ' +
'a8R0KSg1Y0RE/sMgIXuCDi3M8ttv8eAYJChMGDzHE9LkCz9krJIwQSgJpR/4+rle0Ks9BQK1MGAncdYJD6B8JF98gdpEiTVwLdrB' +
'Mp8g285Us0VxoA3cWlQpQ13qcAVHni8s2WlByPuSddwlAm9wYxpGXUDcrCaWwLIdRLf/iHLUZ5JU8BmSMKZIbmjdU1BRLsOUMoWA' +
'WXxGTWJNGkgBBQHcZQq7ksHmaww7FIX3ACHPWfyYDRhKiVKNLa9VnMY0XSRrCmNM6ozk4tmQH7eVIa6JXA2VhR4WIlaF2aWoprV2' +
'UkekG1ZFqqrA2f6oNPn81hM73BpaBllOy79O2a8iCpJWr6nHvZYr1V76rU5TD4Otumuq8B/j5Bujo0ST2S25K/jxxe3/ReXKcu5n' +
'C7SKgvgNIM76NILNhIaoRTREPKOAFagahDMawngUJvGQ7yghBCCEc1BOUNnS1KByTqoY+uwiSfIxSiU59rBAr0ZF6U1DRpiYTJF8' +
'0+c7htgKSRPbuCk2PhkOGWVfYRDpCIvn5kt+FWUDV15Zp6iXAnrEpFszXrkIU4iMbmTLKAhvGtzSR6xtgeAAKdX8BU+alUK3JJqd' +
'lpYTI/4bNvXa4aNK1eBJ/uYoxtVCW0qeaAuMI9jUL55PWDsi7tsbfI+473LBnfum/vZH0eictnD0hpumsfXSfoARX3R7Qf0T9Ew2' +
'RSvFMUaEgosAdVcRO4mKZrgoKo4M3K6sPEKEJOqrmE6kerPOktkqU/L+OCbPGYDynEU7bBS53ekMAHqwXfT6m7PorcA8ZoUpP22T' +
'aRr677ZlFu4jvKdVuNV6++FDuQ451CGPdnAOwxQoVCYXaEGEdzw9hefFepMn5JtwyN+WR28Naod0P5Ih/IK1wWtmz1H42+m48UHl' +
'ZfJwf6xXy1z4y0q5/004DGmZA+/jtpL5wutaMuPnRqQEJYaj3Awl6G2AhL0dMf1IcDNq8lTyVkdqB5APx2/7erVY/kxBztWSf643' +
'gut2cLMR3EDGj0Gy5YjO1ye27VnDrQHCoo+f88A+Kh3uMnSU380diJfXw+B6M9jIlgCvEdzQj2gHYa80u2D1NmjnDEMDovpuhtEG' +
'q5Jpud4QDAS8xGwJaQXZErgbDlfzYQ42Tf4jWk2qpJ6uQz+BD2dhAwwsaXLVqBR7RaH3pEH/ojFEEX5PGvRvY9i4CqcNWdHcT4eq' +
'iBe1Ufjhk4U/bxgY9Ci0T5YhPFQYtllgqwxrjMJ0Fh6EZ/l6b3jignZwEeUHUZYP34j0VWp609v5xRdiY1IS6fQ26/coRiKxO43k' +
'7lS8GZNShwVznBjdKK7IGRGmWr6GBJR1Fa2yC7TKjJEZ6Ao8oCywtoxGBlZdA5HzcUWyFasXyrQYztE089HkASf+2+9WeLDm2mpT' +
'gHkECTm9SFIE2SGUPN0np+FiCQkTQairnDwtSKUfoUZQ7jJ4FFJHXpGTCZbytTWSgGPuwHAHLYMsYe8B56bFsnIwB+rjWxVu7euR' +
'vf31Tm/7a4FDigJ/9PVmj4V55HKRX1tt2HM711Zr44xjUgD5Q0t9QZvmWlFRtHEmRZ1aVAH8gvJFFPKxl3nGjaOuglvhMtvwjBIS' +
'3EW+pKdolh6wXYUirUiEWsgLKj3slenYILnzvb+kIlJ3hyqDSvvNdAEJ0OiYHteQBU1iSE5gjm3S2bNJvwUh+Vm4yoYcHgZsZ0gR' +
'lhJmLoEJqc6oslnzG4HLA5OY0dSslmYu5iSnrikZUlXNU1hS9TnId8a1FbntOw43f0J17AdaWp7dZs1vI4CfbHq7bD6WGi1v8hNn' +
'aEkow4soH8c30iVfu5crLvn1NVena+kpu+x1qs8dD39sma+1BX8UofYScNHejnZ62yoSMZcCEZcCRUkg4LOaqhoipYLdhxS7Yk3a' +
'qKKIphbuLubE3y8wqkAcpNCwFfAFu1uDbqOvUsdq2/YGnyBrTYiuNbSkptDWptRGs1fIkHa8Fk/ztIyOQGkohkKMIfZCkSYoH6h9' +
'kkUNDalfIIggNUiFDGkmnJ8roU8ImGt+EIBf9b0n95cHob9s5tdGfsOlBEb9PFIj8z58II+YgerDB5mfDE5sRRRg9J+/3A1OH1vK' +
'fXANOXinq7OzMA0DeOPom+thDuOa33zcZr+cYnAJK0+kTqSzhGLqKjbaTcV8S2NwIH4P+4VBvobgD0hWBse3/YekwpOCcWJol/jF' +
'CjIUhOnaEPlv4N+VUNFFOwAk9eZ+mss+NOD80tJbgcAIwKpCuRrho8LVaHseU68NhxsW5mHKbOh8LBkXPJsDBrNw0ZS32e1vFxA1' +
'Sq11WNf1Q4T0qCB6ONAlFZ0bEl56BxsA44kNCbZp41gCnJjMj+AqZ8DBO/fjsyiO8pt7AA9CNcQurCSirKpmxQ4gi7mn0iogAeQi' +
'Q82VkYXvsM/Anxv8Q/nlIW6uevzVQBCY/8+iNMRv/rwZXBvBJ601+H7HAlP6SFZKiOvgegPu41ZMs+cY/PkbOP2Vfiw3pNjUXILw' +
'sJNpXjiY5lLm852z7ujJZk2wM2h9A0Wx5878WbgNRVnbJBjZckHhUhwpteYFPMZfWt+QXBQCrd8MNvCHbZLfjJSGK9cV8COqtcru' +
'Pb0eUaTn/BpwPr76CmD4twv33PB7boy+a3z1Zcd1SvfQd9BXiS6JstwqISqXeRRpRQztlRXTvlV86bNVOlK+slriWzebTg8gjVD+' +
'tIBvAnTiYgETOGOP6AN6ucqNwfUIenlbfL8ZQe8qd8BYjoLrHetJx6asdeXYInYlii9X81j2iXbZYDBobC3gJNhNknmQXMVNjkq5' +
'O0/ikOxxOH8QpEdR/LU/pDwPMXcbg92ZpUqDeTpPYp+mDwbhElLZFAwcJSgohqJoxDpD1ZrB+3aDHQE6WvhhZJsOw4yFC3cHikBP' +
'DZVeM678+Tt+AT4b+dD0vI8aHk0F6geCIog4bCDes2p4Qz/WbXDcZAn78Cb1seHeiAePBcYpQF+u5skQdmeIw0bHPAbUQyevMh/C' +
'relGy9Wlgrufh+Y3wTo8sujorLJEhGNPk6vD5BJmCdeBVcOcGmmnOMqCGyO4bsmda7U0g9VynoCsXDdcp1TcPUE7XTVoh9quTMur' +
'VEE1f8N2HeAcRrMu/FiJPruMMhbVPgPgZkiHj67DDFxli3B+gUmYGUnwEzg/nPsgORnCan760HPcAw3yvaJB/t/j/KecADnin9LW' +
'u9SPKpQ4saMoq3NjgPBwYtkBLqd+9JLwcIDuKcpAmCQHUD3FhhRWslOXT0H3wHpSes7qg08dKwnn5ayljWckt6jLC47jhzIcc1ub' +
'mHdlIKr6uaRCUtUGnavs2toZdfMiMPRz6OZFoHgrWRvV2cHsisx46FqA1g/xaq7RyPyrPEnyC2ZAZOsXjm5A+UpXdHV8mVCoFL4V' +
'sBKdpcniJ/jvT7l6qO17FUqfcmG2yvMoPr/ngAYsInF4qqiLIFGew1gjdc/ReEgihKegeU/CLe9jzngUJILAQ1o7w7Mwxo9D8PNf' +
'Rrjbas5ZIiIGKr271ZvsBaSLd/wUoAy0vTYL46xyr2U/jHoaXRZTJsz+elxYgKE62fvJ6TGZ7B2d7j87fkSe7U1e7x+/YsiHDEVx' +
'a73dV9w/kKiLayRPnZ05oRs0DAjZbPE8YJiEEDBp92Gh2j0tatLmhYrx/ljfq0HYOQtTFojCu+9rP/3/9paqjuW/jGyrsmu31uva' +
'f/3N//4t2ZvsvnrGOvdo72D8SAG+kr16R9eIe50iz2TtIPBHHJcySXoq9iX2a69nGTb+5jjCM2Db6/IcaYfWT9odEVp0HZy+9cSj' +
'IEvXRWCw4Tn3sawLDnVdVq736B1i2TUa/ir1S2K5JJWr0QLvndlTPwdFSZMUi+SdJimA8z4E1EyWf3eURADNO00WUxrqtQJwDghf' +
'TRaQtzADnBFElQkzGmu0VDNBC+8ZbVWtDnvdxfG7vyCTV4f7rzDzeHJ8+PQEUo+Nxg+DrXBw5qwvc7xpb9qn0NEOQFL2S0RjtY/a' +
'rt2zZ0D6Z2Bo9sDw7l+RW2dTdwZ84LZckaonznEwxnvLsv4d19NWaT2F5lmavA9jVVGhV0BPUei0vSGmoUH+X3gO2RwwW9jUUEmA' +
'i6oU74eBYfcFw3lZkdJnNZoHy8u83M+qfiCXOr+PHeulfV6EBuJzrc1psMFkjGrAEAXc6AXctGUoAX2lLECzbqw9GWEDtCiOeeV6' +
'Dhbno2pKqmBxviHG1RwMjNXS9JkS0VJ/ceCXPMr9OErUH/oe/ABh0XEE0YT0ZLBRkB/wYOOJORjarY26U9gTs+dV/J500K1u9uFH' +
'DrkX5bf/MCQdx/qc5sxBaGYEGtFuOA8zEDsdIC1FSl5y6M8NwhtFZngHosx3HO9zOueEWtcZBYvz7eIePPDEJVAs0Zr+A0rq9xxO' +
'uyPT8xToWZjgmA0BpjX8cEoBwWuGk+kkvS7KBjwpeJyU8A62E5gvjU6jDQouZcaAucAoRUFbhvoJ691atKGMkhI4KVbzLCF789vv' +
'8jSiGWm70TRJz1fhENLpIfXajyGminGjIDoY2tOrVc7ZDTzdqKDY4JJ+uZpX657sh5Fjemspd34PiDElAcAdWTu4jv74t9+Sl68O' +
'Jsdk7+D2v5ye7O8eP+LkJDNHQeLWfNH/TqpLCdT/rrOz5hzsFTgsKg7I3Fc4gDZWnpbdciE152WaqXbAPysnZhyQOiKMfxNNrDv4' +
'ZE1snUd1Taxb8Ed2vZpD8pra2EftgEqPmkLFOgljP5tF1DUX+OT57T/F0fWQ2JjlsURKNwYaSi2BiMAQxe/9TEFk1JfmWRhH1wzR' +
'hC+5iwQuvsoEip+yHOVvmt+8AK5cBcbsFZGYmYSFla2IUxFBrWCpUACyk72j8WR37xV5Bggy+0c/o2rc89v/erT/E/br/jOa8X24' +
'dzp+tkeejclruPRsj7w+PjgdN8qU1/dIlAHSz2LowHoPMIYBzypxkNz1AqBsBuzoAaCcD9Z6kJEUMHj0vqfxmEgodAjSqiCT/j50' +
'0g+SfkX5J2gs+DK3e1aZt+TTpUL9Ca13/+KuP6Ot9XD9Kc02dWrctYVDmUSlROet63z8AbkirW1E+zu+DFNuEa/DF/HI3uTl3u7+' +
'eH9C9g4JcNDf/gUkUzZfHRKkqoB/Tl6MW+WH4a0ney9OcLWdHj87ngzBVTED0szUUBnED/YPX47JmJwC/QUFcVLQQDCtUMCZh79Y' +
'YaYfKBeQVfQPicB5iRlG6yJBiSig7OFcgYkMgGdPUfBJkxrzDQqebpDzcJ7wMqP5BT2cLsI8TFLEeoNcUkTpplmjANSdrRBXtAVw' +
'uwA2x/LuMdBhmcrmDQlgy/IcxmWY+RjYCAWxyoSSYgJh5poIwwrnZBtzcyjAsDqbKMEvLAw6PAcMFCMKhg3A5GgYUE3EhkCeIgkJ' +
'IWRpmtPf8Fo0S+IhmOQaBpGbNZUoJD0H5D3PMxy7a/RdeCDw03fDxg/tvm1ZDgBNwIt/2PUd3/IaBslA1Az7FKICfsJehgcZysXe' +
'4cu9CZXIe+RkDHCDBqsT+ybq9LffKnXiBiZaJ9vxDMfdMhwPXsrqZDm2CydrVier53reTNSpJ+sEQ670E2ABkhcHY+jNYj+92Ds4' +
'Vvvpv/+5UqeBHbhnvqzTluGAjd+zlDq5tmOfyTr5XQ9/pnXyZJ2AIUSp0+6Xr17j8nl+/OKYV4rVSVxidfpvf66NXd9yu+rY2bZj' +
'9Prq2M2svjJ2rm+rY6f0E+BgL7OwYbA6HR+MX04Q8eP1+Gf7tA6sTuy3hkHr9K+/+eWvlUpx3HfWUQPL6PfZ2ImOCizHHohKOb7l' +
'4xSklRoI5BK2tPbjILweWQaCFk3otclFchWPOhhhjxeeX4/evOWLOcPP/BdQME7OpyM6u10kWmvQN7BWP79mkQrg607m/jLD489r' +
'/30EWE+ISPENQCDloPAi+P5HLhkQychPZ5geRbMjKTxFoAoHHiTFJBt/AiOs5tFiGb4HWO556KcvKXBUiwpEzPnzETGNuoGZgIHU' +
'bRBmNCHap9IDJRuksSOQWx4uGF95yBKlF5hNC6nQAgsP3fIBymt4GmTYAv3O7D1TgNSClqAM09NwWeO+jCDcGm58tjiX8ESIsiDj' +
'WRbnI3YLD2lSEzbBsy/bPhqNxMMFUwacfEPkz+QnMv1JFUCvHDrc4AOiwygVSAHYFGPMAN8jho/Gqp0laThi7wUV/BzVZ+2C5Cax' +
'LcvQfmozOoIu0uBmq2UaLpIWvTZglyhCU7UdJrtIzldx4wlAYAztlmSgTEMIaPxHn+wvlmEKGzQ7LNSYY2zTFc9T068/DYMkpXF1' +
'aHOpK4HzvD2xzR6YdLY5L0wcpueRT3Zv/wA3YEHjSx+CsV/489tvZwDgLIwLtCd3bIpkrHUSsJ5aSuB9thzxHfONKkTe3ms8Bu9z' +
'tjRBsrUbpNHOlghG1G4AsOjRKVgJsiVLq2C/CRp7hOtwrPssvOJ5NPAarKLSpIkelAE4pjx0TA10x5StgKevo8h3PaH9sWS5IATs' +
'gnNfz6MYgiCjJDMzHwAz0miBCcqxopBR8Acm7HTZxbQwQIFE9gRUw6gEg7MIpNfFmN187qN1AV8SLnR/ABdMIOkw/46yfYOWx9Pt' +
'mGqlCqI5dwlP8jR6F7KFG4/iDx+6fB0yPL6HhWOUxBJTcZTsxBQjHz+90Eei0OpjEsCyyDBQ1gqeggfnd6iAcK1L2cPv1INCRH00' +
'hpuO6bF3YGEPewQzYi+SLIxH4p0sRCQWjNL4O6vlTtziD7DrsySe+XmTvpw/29Eeoieu0o6u6obFG+SmoV41zC5zRsz9FOOS6QFC' +
'LAoUN+zdtQfcUrKQ5xme1zLIjTWa+YufAtc1ubbhBoPcwF9qOpNOCi2r6MbiCQV6QlFfSSiSKUX97YrAfkgqurb1nCLkuYUD7BnY' +
'YfA97eaN3bmxREKRODeqRdlwqy0C4mpTA7qK/a8r7X9KIpEUbry0zQ2S+osI4gYZnijl4TNQ62AMfUoo1SIKRss8e9N9a5BpEKWj' +
'AjeTJ+IfK+ykiyjglsxvroeLKDCv21DIBnZQ1zV6yAMMP9zQTusOjL7V+njHU97A2OoVnhoAN/WgJakrWTyR0j+O7J/p1lmP9Y/9' +
'sZIFT/GxO5SNErwDylZhNCB76V2j5mkRJmEpUUhO/fMl8iaRnTWo2qE0xY99UYyhpdQsg0k4Jd1Q2tWl0aqLliyeIMiO5bBJ7V6s' +
'6EH5OcSSUobgiMEvzS4YnKvED6EMwof4fHNBwUNoAxfmtbFgPUSPTgsz3bDNfrGNFffTYzK93y7eTwdAvZ2Ggbmu4fao41fr/XAx' +
'DdNGzaP0TRBd0RM8pHVjV36ajbzDA2RqH608HrED5Lqy1KG2RzGEHnjGC2zIXP0vTxRXBWC916h4l0OFdYDiRlmYKUCuAsO14ku5' +
'28jIS1FNixCbVTizUcQrPj+XSJ7CD2qCdnQb9RdpJaywDoU0ehqCpm+/k55wbXXBqQXNhgvFYrhAY6FB7QiF3CdcPtGCk5+CE69w' +
'oB0KKxczcYXxeTIPSUHNg+NtkGTbnCVGbQDLgGI2rox4/KQbZZQ06TK6DLVFiTUKwj163m7KZFx+AC+em2bXI/EbbKKzG+U7JkAU' +
'zu5rzlicnyU1QloplNU/uzZmKpMdlnhxs0zy5uv9va9+/pWBf76ktIPVEoSXwdel41bo/HQRF1/Xcww8AGx5BeFRWv7Fl3Qdw7VR' +
'6rhFqX/hp0H1o064BVKnR6VOvyg4lmHuzxv6aoezCKRTZnmylP3NLhimVZYFa3sfPMtAdMO3mksca9vZYhE+v/w1YdYpsnf04vhg' +
'/xU5fQURhtQi1fhhuBVgrL5Dz0wPkTRVqVJ4uXgg4HYzGehc2IsFD2LP6Ho0YqN+I757bzUswzLkGwuclqo9pfIcsaYUxE7WZGBo' +
'ggQY5+9Otahkdg3CfWwImKT8XFL2AMRC5quYz37uU+bEeVgj74qbBCQBUAE4k/JvRsVfsSNUCchpcIVcQqntgwU+nFFMeMjwo/md' +
'4QKA6BjBqvAH6MmdyzSZhVk24dbGZkCTtaoshswyONRMg2G2jFJ/7i/QbTBDSxx1XtB+AGcuylWGzigEL+jFwL9G0faQ4ozx5cKJ' +
'KcryUOZUSnFKx1qKzLwzCnLl+JEm5yxGye4od23Kz2DptAxbCaxarubzUbM/gPRez9qAMlr8TPO9MxA1ed8JWdKbIvMRou0utBUt' +
'tP7edQrTGhyGmM0GLetg/hp8Anne2uDdRW8F96C4oS0eKt5auRqDHQ/EfiEYdYrdaYOPudrJuKERymNt8b34YLl6WLvibx+LAfkQ' +
'K8BD8Xcc1yrT3Qb5htsr4qKpsCEAk0kv2CCmu5aYBAgYqWabyxGlOL2zJGsu/dbGMoV4Ejm29NcMyJnx1w1zIENQLq+HHe1pt2t1' +
'tAfAqH95M9Qvdl1Lf6m9ZclC6QnNo5lHHjubFc+W3hMhv4fN0sFT7JpDsdW05Auy6H1I0VaAtteFo9B56l8Cd++FvwyHTPB/LBDi' +
'CndGeSWdARwUW8hEGl+ClTAvw1MFE9SZsN+cmfnOyGJWG+k1WfPRx/zJYBVWVo1PsDMJ6AwRMa2Sde7M5EEYfK3IR9iUeJoki0ar' +
'pDTWPQU+vsmFn+dwplKYmo/BDfJi7lMXDHd2oB/2PJyje1rxNe9NTvcPvhzf/sX4kMQKTSQ6jcEgCUI4y6IF87NQ4yck3oHJkrla' +
'kFIlWaArmaHZypLYe2kkD4X8DdEXbECRzECa4AtNnf88o60LAxko89BgDI3EomCARCdpUSoT+dZ2e7s2TNcPQ7RmOD0DUnpoeHSd' +
'0lmXNMUOra7hbKGKBDgyWhExIEnJEkoGC+6exejvksHifqNFn+pWtCO2S7EX4ATinaF0qxqW3fUM0zE8R+IjOdZW1+ja3Z5hdiU+' +
'kirThSbtKnFSlWZO6W6uvu0OY6c6CRgl1P1pO//9z5X1cDI+fETDNmgMB3rGGz8MzqgdSwTSi+2mvEThqPo8iuEIoSxQzbAz5K6A' +
'mb/EWFNy+20a+njAFDEaeNo+o4ykcmHd/vM8BzSKeUiLm4LiSSk1OTuxOL3TjGXmZ9AWGaTZ/VutMHpUL60w+sq7lhe3JMHysiuX' +
'l2JLqiuCRae5Rte+/wRSsbq4tazf+7TV1XXp8lINFoXlRXtC6VDl4KjYl+5aJQX71b/9Ivlvf66sikcEgzOgs6YeHKXXWRbgt0X5' +
'oS0L2Bhg66LTGfJqLv0hNy0hvmuyAipeOFTk8JHaQhVkVklv9RDPVJ33qQ7x8y7XkHDkbN2zcOrnK7d9owXUuXvK3rGpOIbT51lq' +
'vftKqZj6tDI9t27qfywexAuKCW5dyujG4WXIke+4HIriHLnWRIaoOpg8AI5qBnJsua/oPHJG1vZ55Ow4PfgjETyL+vjMX/ykzVR5' +
'asICRwY4rLSrX6K76PJ6yIDwIBK0BQo2fofcvr7VUkPEUZnGH82+YZvdFqrVttmt1qt7T8TmoURWFRXmHlOYnZ7QmKErjTTJOYph' +
't/WxBP3EIoDKk27BBmGhnoWBggT04oV55s/nsAgWoOuWT0XmQD8SwfnZ7izMfJM+Wn0AWpjXnabdoSdlTKLi8fe2YdvoRTJv5B1d' +
'q3SHegpiw+EYriOHo2P30I1FDzQuI49xe/LJyjFw6fkFN5fib/0nIkRZiRCU49M1PDE6PXGeoftQeUBwa02SxUiMTEEWLYQcWahH' +
'FB7KtdZj4ngCbxJjr7mCWlWMUjzW508R6nNn1AmUrYas7MiIlXv2mUI4Cgbh4RcctbN5kqR60a1243MlTEWyS2oZYmAk46G59CDD' +
'IzFuv1VJFTkgViyCxJrgAFj65PY7OsUWfpSk1L6GT7WG2rkKbYGVQSMsPGTxA0YnP+dxZprtq9JzoofSCizw/FNAN+4KusBxXfjz' +
'OYfzEOCEd5VMTT/b6vzPsvVLKBQAfpIiNutaSbCTvUOyf7R/uP/ieKIGLtn9yhmhh6RZipmARmA21W9An8ZnOwd3JcgMoTL8pUnO' +
'3PxwMPYpSSwF15Y0nJqKBrNdqEaNJ6Y3NF2n7LLJlmZ6PsWUvHr/g6eqjrh0/Hdha21kJLuGsu2e5LLq8DH8DNfr48d6T5zu0Onz' +
'fDzg+IkWS8zKOw/j2+8gK2/IgjMzOEvBUQeXHaZRr1h8KGTQgK1CRG3S5YUINwDMxBd9VXC8Hg2vegmZjfn+qLYqRen+p0QAZMmz' +
'5lR7yyoyZHu082mB4MhiCbL1uuOdRekqpCNSkOvc6Vq2jfr1x1EcNHFeP8wHBlEbnvCB1bjRxd6iLhuZPMbQjOiBIcnAGMetTCsg' +
'N4IAPx0zf8glN9cf+MGZ+bgTWqZR9grrbm3OzqcIz8qDQDHIjrZgW6jV0j5JlaocCQsphZs8Pt1xd7f+buhTGnJUFM7szP//E7QS' +
'z+iqR8I1wkj1q2iNMCMQ0MdnzbD1WCQSfk+Y27ugrvXotJ56nHoI2K2AwF4L7Jbe/bEiY2o9wNu74tpcBQjKVZGgqCJcGdcm3197' +
'nGUG0t7groCe+46yWwJwpc49f+cxdmBVH2NLQSdor6HCZJvvRuFiuUohaBJCSFAKwPYDhrc4IfPVuS+psKXDSRMATH3hB9jajRRR' +
'wRWliT34BPGEVEvkf/jfyOT2r3hu1vP9XbDD/N3vGsPCnfSqIfD0eYa3OLQLAcpC1YQE5YGhmYCphxhqP09vv0Uk+mSVpz6NT6Ye' +
'ZMjI5Q8JdpHVWTSLQiT9EiQlxbgiGjqdsthpaNpFkmJoKi9mYDFVPVyQ/8k2+ujNkEDJJhnLONYz1BDQXkqVafPTRTKLetZQNpZh' +
'Sh06Un3q0m18FkbzqmHftLs8cbLoExKFtfQw2HRkb6c7dnc7BY6UsnBPNwCTmvElYwJ2PBRl1e8Jdrfiue7HmhlBnQJiQjAvDstc' +
'BF12nswQQRDNM6EBDvooBqrHPGReJ4NlONJzDjsYySTEhTjwUD8QcwJpPiIxemfX5lkahu+FQ+yOZdTjxvzd46MXewfjZ8eTR9x8' +
'Lxw31h07LesjYci6Y591vQfcvPWAe/tawczP9/HeLbKAxMAYdUpzG0dXRrowUBuBX2OZ/aHLTjYVI8SCNYaEhmIwNnNhoqt1lg1o' +
'MFC/wrSpubpqt4IetWr2Kqyaurut1lVWtxWowQvoywjnUR5KkyKfbqxEDMfaCM1s5s/DDbPvFCZcjacIJKtg+1Tcok2pVlJ9srUt' +
'BCWcdSCRJITwwlSqGT5mvcnlxE2lbK5Q+FQqZqXhINaCkEq5YuASVNLFLMPSwA3LUoL6NoSUsHvyKMXZYrWUGmhnmBEuIUppNorq' +
'nW0rrjE4BnDXmOoNo94CKvU/WdBjI3Q5n12szs7mYTDSSuM+sYflitAS/WgxUvd2lv7BX1TYAhYja3uxY/e2F4VUiHzkR4s3i8/9' +
'aME2GKGtcpOhsHtTKGlJ7dIz3F4LIgy/+qrT1W3Z8r8b8RwL8+90XaPrtoyBhZBNdc+lQxsgRw0wCw9N18iHiw3Tttumi5mjFRQ8' +
'XHksCz/H5NuU9KDWzcBCiNPmBjk6fn08hO1Ii/f1pymEwjH4fnEONDBuTUvI17argNkEcSJiLBsJeYgGqj8AsyQ2Mhaaxku5/XuS' +
'rWbUFBRWpsorkYPId0zPm+mnz2XeHXI6y4jhmgPQFgxbPrQBZZh6MCyvYsyqcOnqbEgQH8aICOAMvUIGXQytRkUQLTdDbC90Skr7' +
'JGZWHNb2+zZ4DIWd7B0BEOSrF3STL8XAFvIS1eBqJRBLDVjdqtwg7n2ehxIjomRNeiOiv9o2jW7W0F977LiB6X5yzoBaG8aB0ILU' +
'yIuBhwxU3h2KDA4kXUdqiJFE39HANepwMsanJ/tPX50eT8ju8eTw+OD2r17s7x5PSJucnoyPJrt7R8/2jk73JtUoGUcUBNaxLIs0' +
'1QJaQ/I0OidP/fgc2swIjAzGdZWQZ352QQB+/fa7dMbseUFIJskC4hxMXnAXC9Zq0hpigmdCXjKScxFwsYesy7jIdxk8WgSb0fME' +
'SKifAbCtb5JTlAXLMMW1TMHJw/QsmsN6RyclnH6orPDzNJquMOYWbZSUuJnEAEbkp7kPWeoIVJRCm2KGiHsdnUcBjXaCPv/X3/zy' +
'l+Tp/gvydHz0AnB8Dm7/50PE0cUTEyWQppG8mBG/BNnDEoJSPJiJdGhODu4vfTgCKf5UIchIEEbXfkk+ysR+pMAWAN9wsPPn56s4' +
'Yx76Aufpwr+Zhk+jcxhImeGwWoIWtVqa0+h86sfnjHtiSu/bDSju8PegidH22seWaXlty7SQlom9UoMnHnwOw3h0aRM/v/2OAKAe' +
'fvfo0hL1GjlmDx9IUdpTJu5Q9i89yCIayiXizmOfQhDbzCeIDsj04HrpZds8kr9y0B9p8sttrZviMfCqcjwALtHuWcUkjyqUpTUS' +
'PnrO2jZuqbTfUZ67rplbTRCxQOYZ5pbhrf+wyBHpGa7DckTc9R/niYFdi+aJDIzSwzI9pHt3eki/CqPqEzNEuHVcRV9q9traKvge' +
'2WYlF2Fv7XSKhwCvU4yKB+NFSV/7dO7P3n2ZzMN7KEUt1HO6bcvsKT2EOk/pYh7N3kHUcrXqCqFb8qXMldVtqTXJLqIzhkp5Hy7j' +
'v/7mr/9Anr46Ge8ek6O9FycUlXHa35qJ46Piw6eb9lPxJp6TgYRJxUqpUlP5sTQBpty7Or3gsdbwKZq90zMoTkZNt2u1XWuj2Vwt' +
'v/hCmWgfPtitP2VixPRCyYiYXjwsFSLYOVHs9KBagZZ/To+kEHOJ8UaS0wxP5Cw7Ba+e4aYLtCTXkNeoHnlQ0w/JOTiV8pDr/BAg' +
'DbAx+QpUDo58M0sWqwW5TCirWIBvUOF/eYLJZDlqdi2rzbDXgs0T6Mu6DImtYoaEzOeYLGVGx2S5AVQ8d+V0TJZt5dHi7aU8CjYn' +
'dhQHC7s0Mh3v+4WQluNEv/dE4FMB81XuQKxrAtJM2zLtQc20NhqXSRQ0jA50loE9XAroFMzUpcQSx10vsaRvYRBGXV4J9ENFQgn0' +
'SDmTpOdUpJKIzJGepeeWQErL5c1Qv9Yr5Jtsed8jkURuohhR5Zg9lhjy8Q5xPlJFViFwBCQWp9uFOfjY2maJcEKlfrb3agJYXs/G' +
'ky+HABB6gUfOc8goS2GWIg4PINJhhlmcKKo2NUGzU0eQtAx6RoUT64plQ+fJDAlUIUMtRVM4GqVmFNcnYV4i6ncuJ+yfJwEccZ5f' +
'NwFiC3bPsvIchKsMqs205zU047MoDU9TP5qPZ7M28m2x7Ur94bHriLws9ToPAodJCgM8sk0EYdpQqrKtPyXhMwA9g3oS4R+cGPih' +
'1vijVopvoX2rpZSdLZlruHhfp2+pCLKleddS8CG49csGtIqWcdMZGBWBmQCBTAP/uJ7p0JO661TQ+36iPgWCzs8udgOQ4owtV1eb' +
'rg01m7/X25hUpPPzUkZm19leSxuDYtcjvmlaZr9tmY6njnnLaMAfpppJnaxCGSvpKc/50KlqSnE8K2dwXSoYzCo1G0w8MFIeLSd1' +
'EZHVBQVwaVG/4NQ6fd8c6tCEqu0G8jxgQQ/SizAZOkHeUtKt6Q86IaNKumttRzvFPtQ4eGlYgrjlTfRW1Y20uXFmXhtnGoiEO+DT' +
'zi2RH9BmUFj4NeaSA5uqU5hLdCsFCttuXf5GZ8BCkXBVGh7siwYkG3UruBAImaah/66gtIgJKbaDvZ/c/peT3f3TY0CdZNwYQ8al' +
'h9xCYCaZr4CTDhKl/SCR3NjcjIIYEcn7KAZmtGaXPW1Qq4LHbAotQyFAQgMTbDvTOaDGA1UdT87RYAUv/CC5QsrB3WQV5005Y7lG' +
'klHTF0yLJ6SrBsI25a8du7XptMiQwARXir+JZxP5iqwpMArjUfnV0JVXF9E8bCq/ZRLJipHPKT/p564n/KQz/OorZCfTL98Mv/py' +
'06EUhTbXKZCfkO8TLQMjD4eWMWObh2kbEJ5ffx6rqOnjuEUqLo/iCjmldY4iqiqev4dfVUoTNiQVQdNx6Kd3hetqSMefRpXX51R5' +
'TIeviubSX/P9g7qU44LWbyV5mc0MHsmVzcxZQOV5NmMBp4qY5Nc6kKAtGGhk1PMIupIPzBPs2DfR5yKwUvnVqBjKttN6S4aEQ6nQ' +
'gs+vjXMI0hQCmbPUkvNrFipnXm+T8xv+5QYMbyPbEzSonJ9OEkwyHyCwT0aL8Ci52rBNtx1tNGESdzcV0pKKWkrg7XOFkFYo63BK' +
'2bAdZ2OClRLUBkJ5xxuABYzW05b1VA4u7LB1ft3JZuysdX4Dn9c5aiFrrm1p+0+Wh0sJ8RkY2XJD7HI47DyzH27Ewefp/OICyIT2' +
'CL5umNbAU/YwSqo5zZrBdeux24Kby9ywypmMjhRCB7JBEytqB0ICEFwTZqJ6tMULlPNETE17W7yLT4UdaIvy0hq7nGW67IwpRYPs' +
'jgKZKI7BzRC7v0AiyicdHRteCRy1VvGAZrPEGLuns4yaA4VjtIhhfBfnI38df6/mOuO4azWcRbhoy0pquUhsPLSuVmmlt1LLIVNN' +
'9Y7YzAND7ym4tD6mf6JbKJJHo5EyhZKCPE7MayNRBkM0RVXm3SLBCe2RpNwj9cUV4f/VPkloAIcneiQxrzu8iNZmEsCVm44oazO5' +
'C3m/3prRa1VaJ3BB60ctnL4dnrXmtjYmMr2Oxb1KGwVP7HJ7RgdIWiotDI0f9v3uTLEiuNSK0OkyO4JU+f74N/9CBMb43uTlGJk0' +
'ECseIP+H4M7HbFJmx8OowvnqPYVoBYVt6ac+xttoSabSOih8aoaKzhcusJQ4Ac++P8v1U/8MwLzf3UyukjTQlDBb1eeAaYrWbtOh' +
'nuGjSxu4T+hVA5TMIelCjcH7ByA6D0kGImtkA7mQ0M+CtO9XHZrNKQ8ds0PbGU5p+NQTO9waWq321LxYtjrNpq/d5Os3+XCTqkJU' +
'ZACJQ5w/zxBQWj8TxcohiAbLsOffRJ/rJb01SLBKR6Y7aEcQFclc6HxkxKyW0TNOz3AQAVMGxtiuYbstIx8GqxTnKfyt0VBhPdEg' +
'AI9TwCrwCH2GQ4uNo1wzZQ1VTBtVPRU1Lp+k5W9l/euKa19XhbxQuMCcs1dmkMShfgZlFxU+HOYBzK5AZl+ViWFqYyn0J6h/bqtX' +
'oOOsKrbrspByxIi843bBmoo5MRphJ583S5g4y2jHhn9lCnFBtF2JWTAwkD8KXiEEm6UJNpY3XCHYHMvoOPAbE21ctnlKrP1ZF8j/' +
'ULh1qWjzHGEi1YEzCiBzfzKaLtGHKj1Xt84mcLfhSZal71x3GA0c00KQd2GIZ5KQG+ILjkJ4gzBI4Zvq2KZa2poYKaujICFhcQgR' +
'ySb8dmFnAZaPY/JyfDJ+djzk8egQBbLgnzjCGg+cRu4XtokYLA4SZ0mSTkOA/I4W0TnGkSQxbEuw+2DsiZ9us/Q3mbyUQRIpJNRz' +
'+4S6x7Ak39NoEU7yZEl3mZx9Ox05aJVBAx/WcIlRMtuFcL7NDeJAqL0aNeGKCyxsgheqWra2DHurY1NnqlI+wt9jXMXMT1OI4MTY' +
'liL+2/3BE5TJ7n/5gzYEj7TQbu++0AQeDPwgbMv68AD+Ytel0A0V4QFa/HoR2eNBrIVyDuqU25RdW7olQ5WEm2ZqIDxMSPxVevtd' +
'MmeA9OjxCOMkRbJadHL402yVQqhekpLL229TyO+ojP1hMw0Dpxi8KWMHH7mcqQEv+Nuk5r/NDeIaA32eDfRZRotU5xiiW3Qc05Uv' +
'uMfRTsPyGsVu43TcKHUZnekn46ki0YqD7GGNe2NjONyx9YC8UTUQvhZQ9a7XeT0GzIzMa58QPmOpBGy1ITCD7xXiolGw1QUl7o5P' +
'TscTcnL84tXewf6P9ypuYSRSu+OTZ8ggJciaONsPCzkE6X2Cl8U27M1cMDtD+OWwMfHnNL5vxpT+KKOymSY+YbRdHsXnkLjMhbgI' +
'nzM5X9Ch3SUOOXCJ7ZKLHpl3HDIgB45FtshFp0feNwB9HasYrJZzUcddXJ7P6CVeP8uadmE4aP0Q7w2CkZGVdMhWNArVuZ8CdDhp' +
'w7KWVXGJY5HdLWI7xPZIjzg26ZLDLnzZHZABsbvEJfaAOLJSZ6s08nmlnt/+MxCgvA7nyXul15ixntbqECMrmYs1YJ1nkAw6k1UO' +
'NkZwn4Y0dUvZBnxZ1y4ZkAvbxup1yYXt4acBudgih3af9MjcJT3ScUlPVvbSXyx5XV/7i2WURtlCHV9GQktrehLOILqPsQmxfcm2' +
'5GAGwHIPHmJ1NB3SJTN4dZ9smR7pQ+38PukTi9jEJh3bJRaZWZ2u6ZFup0/6HburjjL4GwIxzHv4jbyIUj+//UMaaYMder7o1leA' +
'98XmbZJOo9yfY1QLeCwgfy4FchqpFjD6o1kCHm+t9rZDFp0BsYgPIw6VtiB7Q/vewQvs7gvTssmhvUU8Mnc6ytSAbhO9DRVCfmS1' +
'tylhL21A2/EE79vi9ttriMcPyQwYi12L+OdJ6mv1hJnqwczsEhum6YD4HvGIhVXc6nS1rzAmFul2HNLv4PRWOjxaiFre/mpx+w8Y' +
'D0znZ6NkAqN1HeepH5EwOwtTH80DfD6D9hUG9NpiFWkzWta+R7rkckD8HulhBS2okUVedwn+dOGSS4982SPvyaHtigsXHVet9iyN' +
'gA9Ilwe76e3v6VXZyTTBk3Xy1udUIvjxDOJ9edLRNPUZZhaVZXpPk7ljuqRnOuTAgc6cdzzimi45sPumBwNxADOhZ/bIQY9dAFkB' +
'd3Th9p7Z65gDTZT5saj5M6jC03QFGbvq3ECcN1Zte/C5qC3mBtCkDC55Qyo+soIkO7A9AtKgS7pkDrO348IK9DoedC2KtXlPlQ+M' +
'T6ogziZ41VcrN+1KgXacaYyRTItdEODf1jTYkEx9CAdz+Q80lCxm+ah6l1+6dH0N8BNdaHBpwD/B7J5Dyw7tHixQ9hmXYQc/D/Ay' +
'/SyXqmxtGp6HMW/rCXwJUwpPIpva2zqz/LBGImIQ+GoGxxZ+qIGR0VrikUsbawuvt10iRMwWiJQtssVFzED/3oELsq6cvZxXd8zZ' +
'zI/CJJbV3bJm/tmWUl0gX7KdzxkxHJ3toZw//NxVkN/zPqzQHsgM1/Q6XdI3vU6fbJFZx+3Y8Lnj4r9b5DUuU5Qpcxg3t+MqtVZr' +
'vEoFtqO2NyKUIK3w7oUPdAGayKbBQguFDVRE4AtbZHH7saEapAfT3SK+a8Jy9Zio2aLbj9OxYQvqOB2PzDpml9im27GJYzodhzhm' +
'j+ziAsY93zNdggUrK5gSSSpNY8Cysmn8LEWbdlrscoTFWJA+WwtzSHcsjsOlPYCp0yNzG2sA07tHDjyYLWykOg7so/yb/OLY9LeO' +
'/IrfFM0lSfNVLHUX/rWIb6CoLUy4Y+YDrGWiilK6HcCnn7wk4XVe2K8etq/2yaUNnzyyZTowQP2O3bHhX9PtdOFfMuvY5oBYnS4x' +
'Ybtz4D6LdEmP2CboPy58tU24GX/l9+DDFvYNdIjpwIxWZGBE2elYt+wzW/Xk9vfsutgSZ77vu0IKgiigqO9UlYMsCDRCCw4QhowV' +
'KsJP6yGXXPapfICx65GB+GKjGKefQZUC8W6TC5uKbn4OgMkuc5LGL/cObv96b0IhgubRNGRmk1jkBxFxHmDLdZnMfMb7ubjJL6LZ' +
'EMyZ6j41xltuf78s7rLdQO4I+Or/dDwk7Z51574FE4lWB/h0z6IFEUlx4YLqm0ieWdyOuwR6AbYy4hEbtUzcggemRw482IIdctCH' +
'/c2BTpn3O7au8YAaOK9q5G7CtgCyz2+qVo5lG23PKilusmFch3MsrsSRP8NwaEkcrLfOJrsusbERMN4OyF4yhu+eyfU5nCx+4ZpF' +
'QKXedehjFi2DlvgeZ88A5xf0kQ19dtGXPZJHuR+Dcl3ukZeQGB2E5DTKb38bqwr41JqGM6/UIYzyD1QWZdeRPWLgDrSCNK/DVerP' +
'LxC1zS+O8QCb89rGVQ3r1CUD0+0MoKGzjmv2wJbWGXS8zqBjW+Q1tPY9a55DJSH8f2D3yJaiNYbRmR8kaeXYs9+gfuP5ws9q1V/e' +
'VJyhVBIG4WUyv6TTAIdYhNEDrzWLnYdEddlOB6TVru0S0NJsC2Z0nxziv6C1ePwzzARQhF0y6xKbeCjjemQGcrDjdbqdXgc3YY8K' +
'BWX/lVggVe2VZI9kPz6L4ij36/RmObiUFQMXZxj54oDf7iobtDLUgqcRys0yf772uR/a4+JlF/c92N0IalKOhZfpdmhvwfWupsPS' +
'jLSqJk/4j2QPU9LqdFrRXkkYIvTa9sD6XOiy7S1LU2YViVba/Lqw2YE2Sje7nv61w7c+Bw47+FAfP1HN1cNTPfvENZo5HqJNT+rA' +
'4vsWuwXm/0DqwvR32Vvz1fuqfgILxgyPq5iCulKsGTxavSgGHe9zcikeM0gbUgn9+YyrB7grGqTtQu+x42JVb4FsvwBdp0tV5j5+' +
'gmsWNtOFBTEA0T9QzlOQshpXyq/j+QXuys/4LdX6jSrP6RmRHSV1WZ7I67jslUNuYUPHYdsF5W2LuFRiZ326Hw1g7ZJep09QdA3I' +
'BDU6fOI9ecB8UWZ9UrmdTZI52Y/zMI1A5FUr3aLlPtPQMVifW8spQU+ahjkV2qCcU8W8XvumUw+OCKTH/to26OEDAv8zPdzsMU0c' +
'FG/T6bj4yTOhd0DhRgmPujj8gKKya/ZgE6A6eY/p5IQedrk2hN2xiAIQ3xUyL6ENIof0jnvEHWzun3O1N6T6zE9eanrLc0C3AyxG' +
'gmgkIeQ0xYVDINV9cav24Q/9iBpwv3ytgxfhObAmXIKNz/ZMB49f5qBjm6AJoyuJaa+wFzigCZsOsfFf6DBQhs0u6WFfbuFf12RK' +
'sYtKMPS3uBu0YFSL+x0s2AN1W9cvHUW9PNg7enb7H0/2j2sVTNuyLEMAS2RkQddNVtQ6v15F75OGMYcDeOCnN+pw/Wh1+/v3CaFA' +
'F2KwQsu1zqZ8sERN+HBxhTNWDSRt28LUZpUDSh3GozC+gMxvSGHzz1dhnGu2VjCswqELzb8HYG2bgygCAyYILDhqdlAHe8+PW7qt' +
'ATOgmf2vsqVS8QzY5lSyFqriSm20Z5UUUIN0HE/2BKpk1ASTMjsHsQ3nc3gXPLaZVYriHpuWuy7+6aKOCZM5swnfaVDntG2mbXbx' +
'RjSL4YOOhX8d7BoHFdesgw935MNd9rCN9/KXvtfnXrcObqFu+jmF6TcP44C57AoTkCW0QVfDEU8dlQoghjqlUK3UUB5wArAzq4gE' +
'k1cv906Ojl+PFTiCNREIKq01KFvgYGsR38HF7DA5Aqu9dLFDr7Ind23YS+0tMsDRscX1LdAXPPgH3Qvi9h4cquDfLbjsyAcGBArx' +
'qC0aVFuXGcapcNYWA095qOpxFeWizoWid3VN+tqn5aVxBEOWmKZpq/+WhiVC/TlU3euCQsyEjmqZoKGxVb0mwEAUJJBGKTSwcqLS' +
'LA9Q0PAxmecBJrjqXA+R6GESNAtxZR/VIJ42QnTXGihAZg9mI+47bDbCDLHg0DaAWYJeIRc7DPY72Nzgb4b7mgkHQofAhcMe0wMK' +
'c5uVBmU4TLXoY2muaWNp8PfQ7tOjZM3TjmX25OMd9niHPV4vlHTMlzusLha1FtPU6q9hAhbkkRIc0jDy1I9pAEOcFw9vHMil1uao' +
'VqkuGEdGi+AeIMIZ1LAcOO5QfDIOzsb4uZPZ7T/R+VGWSesYuMmhTXcItHy58iNaPx0qXbbIpaP6BzHqqb5niqA2CqJN3W5a6Cge' +
'ADuTUDgiFhaDYDn0p1CBayNhKyJgZU/BGW2AlivHJge2i18PwRx6MWAWm9cudpGLLg8UFnOwAYCAhc8d/OKhmaDboQc/Zj/oqMc8' +
'GgpS32cqzk/dmbjQSXTseXDN7d9r4SM4e1ifqTlfaA7jJoG7omkKgsMjiw6VtCh00fCLs2irfAknHk4cC2cT9ApTQmY26ssD4qEe' +
'PUCv9GEfxIuDeg5IH1z/8Bv+7RHXxHMcCJ4+gXsHoIubMEI9c0CfnDlY4BbsuR0X//Y6AxPOLFv4pE0fteF4s2UOGh9/8HYbozDS' +
'ME+TXT8NMjKC1DRAFKX4SAHA9819eoefR0D6g6pckgYhAugDeCEguMPCjGlKnUHtiv6lHwPyYQDutUs9Cs7P8xRfeHwVBs+TtDmd' +
'G3gxE1HXeZL785EFfKRLmvuMwSLlwMmZElM8W6WjJpbzxRf4583MjIK3rQ8frG1aYns0W6UynWgVz5PZu9HMVGflE3Wa/fzV0cHx' +
'7o9/frD3eu9gODPpxvcEdrD93eKPQq1+crD3Yu/o2fjkp8Vb6HnwyeFPT78sPm9JKIf54xGtWgva31aTrrzObJUqUZMqviG9Q+T1' +
'NJXUpem81bFbHewEY+YvW3pCsDYiSn5jeaTCLD8IYa9dLTGXChJ4bpZhckauQMJcPRqNPlvFQXgWxWHwWYtdNX/+82kwVgsjo1Lh' +
'28Ww6t2LJJqFX4Z+wALYktkKQDnN8zDfm4fw8enNftBsxOHVHCrVaJl5eJ3vAqlunMtuwx8NUXdKG1lXGN6craaFwpYUxg8LyB7b' +
'OFZPSLOxN9k9PvgS5M1vSbvRbmr3dexWu0GOxuT5/sG4QUOYh0R75kfHL2DzezUBaFJGFoyneFg5KLEggJB0SbK8/Uck26IAiFEc' +
'xRfgqqQcFgvKp0CJHOmuDm/DXdW//X1FjKtB0nB++4fziNKXLKYS+JTG+iHgaZYgcFmYzZL5BWJBc1y1bX5xZZDLZJ7DISJNAtBv' +
'r/0c0VNDCstG9y1VAiTLMMYeerVsZhF4HnGAZzjgx8swFlHsiEM2aswukiQDGDKUT3R6NFtU1MBLQTBRtw1lrpLBvRinuMxTSspO' +
'pquzMyBNPAj9JbuEHQ71TxBPYkhiP5CBUZvL1Rzie/004BiJtLWc4pizs7GgvNkqB4v0SORBYC4AbSOG3uH8atLckUvclSFXBQRQ' +
'xKEFyZmfhQbxyZkfnwHPMqPxnCUrMr/9lgGj1cYEQlwSBr1aNLx+YLj3RS/yRzAvYH1GEgjaxwFZCFQ26KBkfgEplZmcs6Cn+Es/' +
'vuCQ7AAnSdd31vQ8SxdH6o8gBg/pxlCWCoyZBL0geRSmEuivDucPzhR8WQl7UJyAWswSA6RdCa5TG5IOrxgnFDQxLMIs0nI4X6MP' +
'mLrzCxqL5F9GGehfUz+6hhFX++b2D3IVM8ijKMsY30WTWxM8yyB9+AfSVEgIF6yWTC6iawcX1R2CDyk4ins69hyyHal7O1rOb//R' +
'DxQ6I7p94QJV3vd4VLGf8XxqsSmWn6reJfmDdKstP1Wx9/JH1G28/GDtvi5Sv0EHnb9MkvmIaRuF9IOZkn3A93LMOlT2fvad1p59' +
'UeuFaCOrJVVNEG3EU8mTaaFYB9nZT+6tjlqbitKHb96WxgPfoY3OOq/R2nn3m2gX4GvkWK7zDtl3d79A7VZ8TXH813nZGmOjvHIZ' +
'zd5lI/pdxtr778LnabJoLpNkLuFG4JvI/cIHadoSXmcAOkpmoZbNuaE+bNitNwxWkBGlJXTN4jEPYz3oOT/AIDDGfHHup36cR5TU' +
'cRFmkAuJVA54vqHChd556UfAHyiJsrBwn4kqAUsOql6hx0XzRBcU76AiB6uHHNQgH4fayIVKTfl75NTh+AFffMG6kDPFK++Ud/Nw' +
'dm2Sr1OE9gAvRa7F+iK+YaD/rBz5iMJwX/dS9WbUQm7/wPckPmZD4shtSvRTZhQUKzoxKC6I9rouVFnKtfJ4yd8UaJFyEaWuaNW2' +
'ua6IqjG5cwTqCipNjvqpUFfEp8xj0ImwoCLEPKnDmGdifXNDVQWSTEUmFp6go9v/dMwC8pguQNHJZFDnkC5Z1HUQWPj2DyRbpefU' +
'nkH1CyBnQ6cpUyN8JhiYYknVH1zdNJmLSzBQsp6uptN52IwCA7Rz48pPqYqOX0/D6xwvwQflyD0d1Z2jIp7rNzVncz/LDqIsN/Pk' +
'/HweNhsXURBA5CvqJzviVXc8Afc0jEdQFzqZcEtf50l6kg6DBjZE3Kie7eCHJ7yZQ95MLm+VzmnQuQ5XuG8X9hmD6T9fjU+OqEpB' +
'dUnk/CkHxJGD/ad7J4z7BFiA2M1/+/fk+fjgdHxIGu1mhUrVwVbjifL2V6/39icgtbPqoDtyePurU9RWuQLZaFcU2W60HlFqDrWV' +
'Yi3ShmpKgiG1tlJz//U3v/51jY9WbTPcVt3oao2wpt01L5LtrS6tuslUcND2Sm3FYMpmRUt/+ct6j6De2F/+srqxFYpsTUvrXyQb' +
'W1FadUtVyUbbW1SbDE1TLk/qv/mXO/wO2uT+m3+pbnqtKr5GBxReJ3ugtlDZD3AWV3eD1jecCQGDQqVgBhYsdGRzcwAca7kRxGAG' +
'loLZg2HHagagkbWtWjWEUYAQcSiTpzVpXJuz01rmX4Yv/EXIzAX8eObPkgUepilRAx5zaQ0BEv3cTw1aaeQ9XHI1i9XvbsPXatlo' +
'KULUDwIhre9ld+pjIqccqaNjcnj7H3+yf3j8SGM621J0I9pZLy/8LHy1bH2DliH2DRrNceI/4jilaAFh9hHy9SoGqgrdeHIJhgaI' +
'cuXN5RzKQEgirEgtblfi6Pa8aavsgvF1PPXjOEyblcS0lEH3unbva8zArMkoPZNrM4Kivjw9PBg1GlKPKNuy/TSo3ltnaejnIXtF' +
'szFd5XkiBoRtekf+AgxlwLXUxqJ0q3ZDU3oaQ3oLs2c3mFLFL0tLdkPqbfxHZsNuMKWwMWw0Wq2WAv8Fdng4RcHN9CDFK6p0xE4Q' +
'XRKs+OgzuDOaJZ+RLL+Zh6PPOh1IOWIVnCdpu/HZ453s8pxcRuHV0+R69Bm4ux2XOO5nj3eWfn5BgtFn7AnKdfvZ5uOdzezy/PHO' +
'ZhBdPm60Ge4Avvdx8eXgg/rsMSsACXKrenAnW/oxf0z9KQv9+WePEXxAFU47m/DA42Jfa8XQi7QA3FRU+V4oQBkVrQxxnRfz61/L' +
'DbFQBh88rQB6kbXi737HdQfCotBEEXSgZVdqlbicQw82Z6v0SbNxdEka7dkqbTfIH//zXxJ6vW23WsMGcAA9arTaDVZs1QCpYwO+' +
'PzE28AWexEGkD/K55QfB3mUY5yC3IAKj2ZjNI9jeVFUdJUAIXge62iQXD6xTfwnyaPcimgfNqeJkQTCoy9H9khNuTi6L8pPpny2N' +
'vQJcZ0jblmNAoL/Kk8Xtt3j2oyzKC7TCQXj0pQ9M5zNf0M1or4B8uctQl9JIPAQoE8kqp0bAV8tXqAefUn1AuzTKwpzfrHZW5Wtk' +
'Yz4a1Db74UPJgFvsZo6JI7dCgLGR5PZCMCPYW5F6pKUC3SiCZdTUpUyrbbNNXvo0GVIr+9bpsDGQxs+SO/OSOjR5vAR2OFJbie25' +
'3ZZeUrblQna3NJ8K141wg+JehTnWlwmZg+7AzCvC4kGbAbsUZu2yfYDtrQv/+stle8Rx3AWupQTxU280xO9tV0NjVl7CM1Aq32N7' +
'1kNf5Fh1b1ICDytf5lkPfllPeRkSYGaLBF1ZsyTb1GxLGV1ElPoHVAOqJcTciQNmL1TlKsaBRztxPKYSTut9+tCWJMOqBrhttKuA' +
'Lxtk9+D4aG9Sppqo6l4RyiY8UOH1hb/K8jDQfFDqIzTKoiXhO6jbn4dS+FkWLTAWTdVzU13R1YtUI4ZaZfCZKG7Kax8+dI1uq1wt' +
'HlfTIhmg/6gPswsfPpg9gyGNFlRjrrqDlnPpU6PnRZL6Q5rhtNrM/Gi1eRbOLpKVgfSMkhT8Ho22ShUo7fWPSHGbL+3m8hZlI9c3' +
'a3kL36fRgkC3YfiR7cBST2kQ3GoVQQhb7n/4LZmMD2CfVRkBK9rBEVYKdf9hsDWDaVeu7w/PurOe/IVXk4czyfSMVktjIyx34ocP' +
'yitbT5xu6WWOo7/FsYf2FtM0+dRRS2QLdQ2QFqcEf7YOJIw98O4ATat+ciucTYF6rvLJNWBdXMaKBLAuvYeVICDZODFSmVfp7gJo' +
'3R2XepEBWab8fAlM5iPfLvkIsQG+d2z6voeSzuk+ZGyE47r3wB7msdMcsg572HtICSr1VJf1sPMpPSRm/P2dxBMPHBv99GvNWuHS' +
'v6sxvGBozIBPl9b2OhPMMrqcuMtZu810SYPxfI0W9Glj16hLj6Eg0boU6iFrgfh8q5smp4xIz29G9M+hf91U4x8qNtP1IiMofpge' +
'DdRhkkuPJbJa32gRDy5o07rlQ3jmmFrJIvOGkj146a+QthQjd0S0DrVs4SZXZYX6fqYgGVSDrPQyxD1Zwe5L1WPBx8fAj+JS+Mz3' +
'sABR5DQR5jEFCsZsqNmD0BZkED8CKCbeSTQCpWABgvJ5RNOw2sKHTjdIXVEcb9U2ozpwrFcvn41PayCxCtFvHEs0nPvLLAzaDAoU' +
'ECpBlzKh4nBq4z9Aeyb+ZXjKLzDLF1577MEk499A3/vFKlyF8A0XBm187ue3v8/yaOZneFShoSulkG0+dKxmj0WV4IQEVWqR0qWR' +
'4ulmz1HFbRHOL5KU+bkCyaetMpeLcPclqKaXMMYMmgoCw8OzMMopLWh0+4egkOHFngEy3iQuEH0UfuJUH/wyeNNqnmA/FZ/Iwrju' +
'CfZT8Ymv/fQyyqof4b+V3rJI3tW9hf7En4jOmlehv0zi59fmlZ+eoqzRrlB4/+J9yIugXpnkPgQ+WGyqTEJ6yn0BsJdwXj4DmB4M' +
'8sKkVD5DsnC+e+GnTMG/gvz0FHB10ZHOj3OPrdYDz3/q5Q3TchyEr4eKPQfAOqjZ7gp0f0dJMVOTC2oqiJnbCz8u1U8QWGfJUsYW' +
'glGdgZJtZUN+1SDhYrnCbiELf3axmvmcLT0Hmnjmm+XeAj5w8OpTDe9X/0lFv9d/GW2pMO5nafI+HMc3jupseDjx2ycRW3S7VhlJ' +
'PTSxSspOya98+GAZIcedNrtDW2AAV/DOKGCetkvR7HsV/E8q+G32qSSYtNrvgL1PZ7zMAiBoq+b+axWevsGnVXrMtZ+ux+AFDHmK' +
'aVSqmVF6m1amnBcSILoKXZ6yf/GblZG8w86BrLl//O9/TibHL0+Oye7x0Yu9gzGcijXwV1up0BoQsHQ2VZIKaYogFwfA/LCBz4ia' +
'4bfGD4OzM1qDHlVVe4ZbWa4GBVvmLKoSGcsULGkB4C79aYWaLWTaEaBFvBTvGSoZtJ9vZjWiTAHeqBVmDF0NVMTd2+9WGQXX4Ll1' +
'XLQ51BvKWDMpLydXR4tCLE/SRY0Qw58qhRj+MtL40ug1xiKzms8NeuXZSIgaT+PQWYvV9H5Cy2B0n5TQ6SuDHVot1K2wfkGwrVU+' +
'3K5eYMo9LUC+fprMc/WivugHBkNHldaV7bunJSOVrx/7PXoDOYWMkKHA1nRFgl0Zok3wlBdGnb2retz5j1Ujz38b2W7VDla9gT1g' +
'4yoxJwCF5yftTY43tDVKtPLmpFKtgIzxaqhWVFn8EFH8AElMLc67B/svJ3vk9Ph0fIByONii2LTryuE1WMe9P5UYTTqLCgkqZuvE' +
'nwLiBworckwOYcrOeJZlmOVpOMc4f5zEiFGd6ZIq45VrDuT9WSh0MjhJJmSczhKyl8EkT2nga/iLVbQEjPTipF/489NRU/uGkuqJ' +
'O1QvAn1gaU3AD1XrAUsZ6HLQT0/vZw35XmRkDhOkH1tiAKtYRf5kTGTaexiLaBbOEfGfzQY/nSWdBGbEk8HQ0+Wm6BARwrO+hvJ3' +
'v1N5Z05P9g7GyEJ7TA7ZGuExKo613hoRJqqt9XSVkmoiXshVE69WqVXbXpaCgrWN3Vzt0lWjYbjlQ666wvrD7AW+YfJNqqCPbnly' +
'b2JtQddwtLGlduHHGkEA3juWro8ghdFlguALR1H8NSzuPIml23tWQ1k3m4Nnf87Z0aXPHig4qG9txJ8tpgLMlVyAuZnvjAT76OxB' +
'D0rWUvnS6pqqJt7Z3Lw2ZnPdkm0NKqYSnUbi/g4lWxAPgRGWHonABr3mwwKynp2nYOr1Sg/zVSUf77Nd5i//D+qpJHs/eXlw/Gz/' +
'1SNFQzHsnmIMZmQoEoi++6dlRhGVU5lRsCMfQIkiC1mXEgWnf4H2BEoRtCdY2p20J8K2JYMPCyGekGvWKiebASm91VItXdMILJDn' +
'umVIXFRsQqsl9KBC/QpREjUGb6igColC4lU8g502zpgmSM2VTwUfeJO9qIJlWF4uknoqv6hkSsUKMx8xlU1lVYH5iQu0SXgNTVrc' +
'sVzg+noi+gvcQADyatrIksIJboam6ynud8HYIl4srmivLhG0DapZjMRJlpFXdS3DptxFnJ9VchrZDic1siqYjOye0elxGqM+ZTHq' +
'CzgFfhJnDG2OxvP+kftnRGcrTv26Dpdefa3h8jJ2e4n2RulLxkoiSmTf7+5Hp7dWR4Lv063uxp5ODeW4huNWUUPBWACnOevSHmOG' +
'6nnyXtq7lczl3CfOJS3r+AGjxuvVdj0N0ajrdR63oXUSv6j2OKd/UYJlsqV/FZMmKLwINXYZXSaGdsybJYtVnJHL239aUCU6CC/9' +
'cz9tmbTJRwmBUxE5WYE0ACcLJJ0BNRLLNBqS2+8wPYVimeXp7bfoSECQdVrGLurbKk8QC1lGsIgYIlFIDKWyMmgYFa8AdYJ5ltXe' +
'hPzc9pC+fXYBgKCY6e7HOdA4Yxj372MwVXjW5sAi02h2gcBBtCRoPCbCLxMOjxKC12O2Qo9Ss8fPFJZhbWUtOBufIR0PgLCwGUAh' +
'WLLMx/xi/jqIxsa+WYYZppYClstq7qemMNic+4vwMAkw1C1dZReoiAlBIg8IOGLKgoBN7Mq/DJ+DM2W0iOJDGLkwzZ4n6QFLLueT' +
'Qtz32FL3UVqkegZhLLjz6DKcLPz5fGTJ/Y8zsl0BI9tVtMP3bMZufqWws4l9mt7y5ip6yw7RVJlULlO1Ur6x3daMK/KHHdEIXcPF' +
'NoxMa2u7ePUr/zLkndIUdjdRTEeWbfRUyytdh7xgx8PNT04tCqkEcyBMQ4FsEvi/WEWQYw5A/PyYKHb6Is8wwBOkl74S9W92XcM2' +
'La/D3GIbpmX1vdZG05/B2ZSSMpqeN7S1gxAfQehXfUB2eq7SUaw1/L26xWvq57MLneCS1WLTtVrtguA1u0/soarV6xSPWBjSPNKX' +
'UoWpXvEXaxHWjZQoGKwXI84nZzeg4ZPU3YvjwVLjKYZVKPlgcD3j2nMsDhjVJp6y7pnAgiCxNFy0SotxpC5G+HAYxVES/xl4S6k4' +
'rlih8j5931KuV4/UljSwK/eOTN0gtoiPpPW4UCdDHo8Lv3RGi/hIkBjDgJyIG7LmIj4q2xC1pnG9LskyLI+rY+ApvkSuAOLPQ0aK' +
'kw0BZTqaX/gGmeLoAd9ZnCxAvPoZDaVEj7xpmpCzA0GYCQ54i7tpZ+9E79VJR7yJdWXFOODPI9y4nZ7hWlIOPpKLqWIYXAcvMne2' +
'3dPIspfo+XzzBtyXZw049/yv/0wOx6f7gODybI8cHD89njxqvDXeNKDBId7yl/+DPB0fPcNwzxdHx4f0jh+UONbeNM4vkizHZ379' +
'/5DxhMaG3v4FxPthmdkyCsIUb/jr/5sc7R99iYWOT8ZHX45rS536tMzf/QU5evV67xAeOTw+2d17weuazSNW19/8luwfvR5PIAMV' +
'olMP9g8h+PTt2+1CL4ywK94owoIpU3hdMKKXnjsaue3yQ10peQXl5zvk/HwX7eBj8KkgTeA6z4W/2+Rj23BKxfvtt9WWHSR9BWNt' +
'D06/XcdoZP5VniT5hSR+1STW4f7RPnl6PJkAvF6XgJUs9DGjV1BTCfS6JkSoQHiCkGxS2KhTt1rDW0RxBA/q8kRcxSkvbxrZ1jbt' +
'pUN26Sse2KFgBsSMFomykYHQlYSEAVO0msz6D7fGuoLWEsAts3ewld7FXVs4IxV5atP2KLuCwKww2FCaB4yeF1Fe3SPMIHpVPr6X' +
'7XIKt2kVMX12FQAfadraASOculfi+wtW+YtVmr/EkoHDFnjNZfEVexsNThadNFL76w42U6jPTnYFGsFJG6gHlexxSuehOOE2WTAV' +
'TLaI5olj/BUO0Dz0l7vBqWoDYJe4BeDcj+IJi4oL8g3bpJrFMk1mYZaxX55fK+dvoL1GryPlH4aTsYjqh/Gts9vXYAoPq0GANfIK' +
'HqmhJ2I8xKHatMw+cqniy3T/qmVatrOhtaO1wdpbfeS0Ta9VdDxrXNNC8vSMQv9oR0HO52RDsKLZNxwWz/6RWzpM8O+Lfs6SuehQ' +
'+EEXCHhFVePxgqJb2gMDWGYstGZkApWCafur1D8ZNQeDto39BN/brsdvhTkIvhcFwZ1BtHO5IZTdOgt5Z2DwNjwRaI4K/jvWoPXv' +
'EaOCb9qg7/umECfyfcJEdNvgoN0XHUkbvtF0rbZmMrRbNSEcpQgONYCj6Bvkgh1s74XVzi7x1Y7QbocJhP0pN8mr/L5pcqXdAd8V' +
'm+Hswo9iGkBGP4rIMfqVbkn4GZOeofxJHi5HHZt9O1zNRzYEkLEN6WwezigkBgGHD51NfpomVxVbiy93Ft8Mwrl/g1Vhn2ldRKgo' +
'XS0mmGzkchFvVHyGZLb6OiGYlDXzo9WQB4ASBQyHo2DKfGLfRJhnAAt65JuUvR6WK//MjrZffEF8cxmFKSBQneXFnWxpKdPONy+v' +
'N+Cftm9e3sCnG5hpBiadHYXXPAwCvk5mSRqO7NB27vWNJ/qCSeh6gdQ7H3Y6iOul1WRfzCgOwuvjs2bSejyyWtVhEsn1KDGvO+AD' +
'JMnNqJkwj0KrAy5BkqjLKbneSK7byc1GcqOvHKhN8NgdwAZcHYyR5CN4HDslYV2y2UyCjWxpFeIwknzH7FYXk2FnJUEnSPINB3yd' +
'2qP4847o1dY3Sg/jb9tyBJKqWA4+5iN+m1yebK6w+QHmD32CqLPBD65H4lfWt35wMxLPq32syXC1t/3gesMPrtt+cLPhB2wG+dly' +
'5FNl68OHLejwjfHzZkt3M4dhKvdT2wjyjS2liZcQCecH15t+sOFnyw5caW3gU8pNN3jTjXLTTeEm6I9gRzQpbds9Tf+CulxE+Z7o' +
'iqIblfudfZoX/uGDcBzjdxF84RrdCjcYH3P+zFmUhnT6v4ti5nhOk6tGq/A22K8GiP4O7NYuesrcutJlYVfhtNHC9pSiTJSLEGiC' +
'X3msidUbQqgJhruDPfM8XQUQS3qWhpEvt9zCy4IomyXZJ73PHWKuBATxYyHImpykQYI8AFGc5fpmT1ikPIDaBxAvMVsFCLkZYCUR' +
'fsiHIPkKeZv7i+ntd4uhemadzuE8QtPyfPoowObTF1BTgQ8GmzDLoNAgPAszv6XWh4dKPKXJySMpoENeOfYT9kSr2rUHP2nePdhp' +
'FueHq/mHD+bAaxkN2p6GAfN/08+W8OEGPhSnAH/9I6VWd+wHrE/Hpyfj13uTyfGrIaq/oY7KxrV/tiEZMDpoH9MNABT7O/VngjF5' +
'tSBNzAtxhTEeio0W0DFaRxK5FYzEpw8f3rzdVvYIdLYU+pFoTYM0a953I6UXbdOFaDZHfw62aTlV6Xee5Vm9/BUsEddwIF3JrfZd' +
'1z1MvTF9CNswzK5nOHfHES/tdbbqOLzO99g+DZ/L+/Tae3Vpv67boUt73p90k753o15ns7ZbpQILGzbHvuNR8rffQpoQneNgy2VC' +
'RZun9+/u2g4vxqP1jTI2bIenA6ds7/oWr23zeC+tcbggcRSfr9DRxBOyLhPEVoVzK2VWUWpN3Qtswltl2wG85ro9wgkG+qxv3uC3' +
'm41aX6hpu62CDxSG/GYIo4w+4subocWcl7ZLnZe2yzzCddsouilts6v7h/Ffqp+PuJpesGj4Ik6MtvKxtS2sGFDL29/PVhipt5j+' +
'v9S9bY/kRpYu9l2/gq3FKJOZTFaS+VJZWcUqV3eXpF60uoWqljS7grCITEZmUc0kKZJZlanuBta4xt4P9vV47YV3cT3ArGbtu3cu' +
'MB+M8TXuLgx/2Pon+gM7P8E+J14YwZesrB6NAQ92W5VkMBgRPHHivD4nYOn5UMggZBVyjDmNEIR/akT0BqxSyd1vchKSTHW3QUo+' +
'YfUgEFAPsLJXFocApisA/jWyNaabSXtbRZkf2CMFaIesZt6bLIpvQTMdLQjwhoTmJMxQVZ0s5sOWRVczmvILKAvMEE8LrswoRX4i' +
'RKHsetr6k7k/H8yw1hKcXKyWweHQb1kLSvJryqobLMii37IyEvn4c+5PXNkNSCeLMOBvWCzGtGVlSZzihX5/sZhPWhYmoaSR0v+7' +
'ryEdmtqLzTdv37I/yXxOI8V5uCBhCBDVoiGmvkTxbUs8wC6xJShdBKSBt2+FV0G5weZZas3nWrqakiDisC066c7J6uddbh5moaam' +
'tZ3y4Z7NyerPemNo9GddFoHaHYvFko58ZwyBR0D14jG8Phhah67J24yHVm/Ql95+3Bx4x4GUEhM3yUBskdWMbQfeYAhnhck2hnjD' +
'eNpzxCZhBMdQxougBv5bs92oSOQM0hCNdLpJGC6q9h102oWe+mwtpnlOEvjVnkFI0yyUpsp3+tuZo6f6PJ9JQ6Zr39JuyPQ0bnlb' +
'p/mrmsZ4vdQ2uwU6rLbF6z0/7wy5HNAErs6voxNFLi9CuqXMRZsHaTw1VnRDFTtpGzDVMywpZAKifQo1l6DMFcVQgCyYB3HEnYyU' +
'QXOSPEjJMXuchcQcAGh8zLAkEtiHIKSLfFFsnspUCgmgPYtvP4Z6pekV6GPsEIDI4JzFXuapveJOyEUchvEter1CkuWf5+mTzSP8' +
'OmjvykWCSanHinE8T+35xsL/bC3Zk/xra5oHcNYAg96wbM+wPlUuyVPzTTEWj/V8LK9s2ZUtWHjwoFMbM6osmrLf75jZ6bP4Bj5q' +
'SqIl9S8g4jqBKhQoQD/avTT67E9Ho2MVlB+3j2qPZpURWZK0FKitor4UFuqCWA2yKr6boW5GPcmhuP6q0PIrV3V1X7298eYhWSXV' +
'juwNRAR/9VXPLeRgtdG28cGtdTi0vvq0N3S1LY/Q3/7G094ujY+WEfpb7V5hhzxWnlfIK/Q3ndDfdEN/2wn9rQL/lsi3bCwjkd1u' +
'5bKF/qmj28LATijND6FvKSO54l6i8jJsul7obw5CH0wMybG4vIXLW3lZf8bf8Gdkc3/Lm5daQi4ZtD3pn/WcqVO6e0vC110PXtCx' +
'+5OR7C3wQ0WwAwt1maZNY77Or+gScfySjZXU2JgtOVr511bq51ACew6hKFiW4u43xmK9JBaDgWQJ9pC0rsShLGMfwjZr49dhBmYl' +
'wnPKitLJGpbYH1fcRb8FUSVpvOTE6PSqnBw+oXmg/Hi6Tq2+JZQCfuPb9Sr5c05c4NBJ42UHf33+zOwMJ0Ks3w95wRnqnZcOGfWq' +
'ZY9E/ATIICxOtcaXPOxc9dShmmUWwA4gLalDveHZkoTwQjViUQlRtID4pgohWkBvU4X2hDw/5vL82MJRTdUhviuf+BWzV0mTcM3G' +
'XIWJNnnFHjawjpjyPazJddIZpLo2cNjE6yzmVSoh7u7uh5QSLOvNlQFh7ZCErPQFDgaNcorfBSeUksz+lOO6ulkUXLdowpBrh5cg' +
'HGvqmJ1yyiWULz9z7Mm0Iav8zLHHEMXFEslR5iAHK5LmWHqDzK/JSpR9PIboyCC/+wdjQb43cih/vIpzvPwJlKIJwCrGyspRXEtQ' +
'ehKaZnf/RxSoYWiNuSsllW++zr8K/Py6bYKnsyOm3mk7XdtlLsEAa1SaHfmda0wmKp1hH+Y+cEzKy127P3roS5vIdlyeZOkzupOp' +
'My5fHAz7U7TxNpqUavl6EUMQkuya7t7gJFqyeGGSk0gGMPgK5zerW/x2qixTsRyLzVT+KGwWDLAQPHoM2g232xpNh+slQdBclJAB' +
'HS/jMisifhgsBhdEQAGhImlJJm+U19F2p2DaEy+P4iCjj/Gj2I5rwf8fAmIfC7hxRn1rNAI2bbUyAIOwbGdQS0D5NVQSS8H+JXYU' +
'vyQDnJ8Hy+scrDC6QyMkkU/9T4NczyEFnDjwNKJNGYU+ON5wbTBsGIxQcbHbgA2xTYgOQWhWmIS07ebXbUue70dYcE1E57Ep8XpW' +
'WLxditdNZKVOXWEy1cuSx5jvny5LQb3C+PGHZRAqZGkfTUqsw1V3cZfaaQdU6HIWLr7YswfHypfTo3BkhvZP5arXDP0V/g6soZHB' +
'j3Yw+AE7GZyuPdAYmNWar/Oqy7/q89/l9GfSs1gh01iR7Yw+Zgk+HAeRETMiys4BDkkKblAIGoGYUka6uMlV4quZq/KVmrg4uvB4' +
'Ihrpl1j5eCfbvq+EGXTnuiwtctTkcSsSyhQG9K7Y7x8H4TV6pl76QTQV2xh3NsAOwZmLDhJEPhBVVXcsy3WctkoeS7imYRXABQWq' +
'YDjUoQr23Jw74QrEdnAfgFjAMQvcExyf+YaP0/fdY3UOVLWDv9M9W0WzIiG0uFZKjWsCLdDC5SQq3G49v5K0Wuj0hS0HPu8SEIm4' +
'MWeJCKZospEaPpY5E+r9j3/5Nx/IJJ4Vng3MnoO1VTRjUCXWri1ULpKKPihDQGKmHxL5aF86BnNRvGbWorUlT96SpYiTHNKTtArk' +
'qWoHsIx8q9ypKPpo2vU3Xq7q9Qt/6+V1yvxCZaULf9NZ+Jvuwt92FlKZB/QB/9TVVHWox1rOFASZiUcVTNk3Q6VdP5IXupK/8KEM' +
'qarXYyPNdrCoGA9U7X/hbw4WfmdRVv8X/ra4XtH/2VOq/s/a18WJLvyNeToyNZvAYrdNYLGHUaDOzoXPHfj5qdsXS2kqpjE8C5HY' +
'EceO05awY7GqlQrtaTJF+Wtpr0NoRfa6gvOUjK36QcxiFJXE0Te6c7MMpYjWhYsvMM/+6fnVp1MofniNo10S9JNj64BY1cxSxW1W' +
'cpXzZ1gXaK4sbCNQb/XVxfPzqTG/+/UKgkxDCGrmUh/2jj7y9O6HJFAlMGUGiiGDXemxJWtP7JFYMEVs4BNGH7dZZrnspp5spSxz' +
'kXBblnh2hbePMYX76uIz4+LFxeUnz845fMGRj3Eqh9og3n1Q/WtPW4qrHwCq8QRduJqNRRG37jOn1HZbtaLUWVL6I3Vuf0x7Sv9d' +
'jTD2BxtTFPuJu8t+0qhrlmSEIpSTx2AWAZ/2EM52pio9gcvte9ROU3eCK8bKRbKxFvubK/UhgibKBoc6qT0aHYN1Jc7P0Y8sISjn' +
'JLrGmqg++lSyFTlgMUkHC6jNDvCQ1FcUKsEJeT28jK6SVAsUKCazyw66aDKEgmTBA5vAJNqVJlFWtEEPxsIgeRLEMna7wODiMfI8' +
'MpethIjcdWxndFAoDMVD5nGdllsoBWUhSgPXZ8cRurpdpe4Ej8Y/MJZBtCRYB6Lk5IDjSiCIvlPxCV69vLy8gAShV88uX05RWDpY' +
'kDnJDubX5HVKVswpj5+FeciwxneAm+KAgE4NEVxwbmGHbBpXWLkaQ4CFGGe04zUH5FHcbYZPkxiTkVWxLBVeXJDaVgELHavHKoti' +
'VtJ2DpEFzObBLB4yQZnn8+LFCC0g6EJEk8GKzcM2znGcUMtyjTb4tcVC1qAhnr68+C8czcwtmIpU0SL1t04E2IHLItFYdHsqepuk' +
'kKBWDopvMYQLNhsDjFFSgvnNMnwOPoePwN2v+1oW1y2J8nNhRGfcoz0rYlLbBWufdK5Ma5arWq4008W358HqPFp2PRItnwYLSE/G' +
'fi15y+zoUagAIoIosQGmHbDE0GxNbqgSyobx26rMA+8/Ee/vIVS2JsT1HM1Oxp84lbJl9QmnKkniQOdx1i4Gr4qV0pmh3C4Zo0Ew' +
'rBy8fkgte8CtxIyAfEl+ljRdpRXjkeSxhXoNvHYW3z7jub9thS3v4xvhaw81TQjbMahkiX2TkYAn5kIqGc1yTZTS2XtzUrSSdsAW' +
'65Vl93lZ8SK8Su5dSB0iSyqFt+/WSBKYNJxSzT/FuZcQFbkWSKdcaBQqocWwhKFumkFiNs9Uy6hSpGguEyt7LaWLIAw9UMk++qhG' +
'e4UqBqMhmoT63By2WKcBKfBvCnkziNqK6Mwlzy57g5adVCfTs9anntvfVQlELAqLro3TWZCTUGT2BTT0cX9i5MVQgq/YrLkU9kW+' +
'5szrH89O5P3jWber8xPiFZ3OOu2x7U4GB7K9pvrNCs2vW2wtYnbGYGAyZoUq2IPMzm6xv4jZGQ6LyL/3snyyYTYYP2cba6bB3PY7' +
'V8yUOaqaMkVPKOT80RKN3HGXA9TAQlot9t+fJqUIYxvhTENZYSqy6xnrwaopUGwjxW0fr+GP9jIlGOSdEEgdLBJd9Txr6fVH5xpN' +
'ntAw9FCRgV+fpIHvvXmnw0LthoOqt45B76/pVkMctzcH/IVmtzVtaYAH9lbeE120+Xi+fk2333jqDwiGNpm2QcW6mT/NmJebpiFb' +
'xrI0neqQxZ6MN3C8xZsTD/6F9Gl5Z4t3tnhnq2xVbtmBryGm2l5uuvGGrVV7ue3G2yKtm5fygpcLfwatYkLMIZV7HpxAO4EUMg+0' +
't/JIZQ+afD0PvikpDbHneRRE6ZgvWfVlAud54wHdx2A0yvytBzQfFzYjiaMQRE8BkzntxnZqduxDt9qT62X+ppP5m27mbzuZvy0N' +
'KvPdU0geRYnNd0+gzw78U1LuK/jTme+aFqrFHuRxP+1lPgBoluSdQ7MaXH1NyQ3MiSds9G1nNKW2SP4+69vDaSlmm4J9LPM3gDgN' +
'b+xgF8cGBftY5m9L11VLgRCIYG4eTLQ0L+yaYyZZLuaIYq/apZ2mB/Ffags7JzBBd4hWTig5Qu2tvLG1xmjkHIy1zcbZlMT9YEXa' +
'7tt/1F6Ac1Yz7rBLPXm4Cl+U1gYvqW0kk9eaiatqS5K/fqW3gitqixmkh+hdteVVgAavNP64PIu2eqP8SDkXCJvLXCCtKVjmKiNh' +
'F/WmtRho+ElUxICp1MQEqgDTwlJ0tnJ0pBTt9FywJTmZEwXQAi9CoMSKHDPvbIa4H2nGgHQA5xVMACvME2DBJMLFmho3JNSlZMB0' +
'7xSOGbvfdyYWwmwDXnvtHRFGoXDrdzK7HZxHmfEM8IAiBMqKjad0BT7h2HhB42jKx45KC8JEKdZZPAtm6xSSalWkzTdysHizCDiE' +
'S9dJz2M3niZZp7hTF+R+ZBYgxVqqeucKZA6GhIYwKRwNcnTouopNqh6/GId9zcJ5jNdBGAqRpHUTB1gXUk/DLSLFiujDTQ+2vOEr' +
'Mh1VfROanLTp+Juuv+34SnIKDoLRsE5+BaElEMf6Eqzln4QolUyFISECbSWMWdAcJ8AgRbgxpL9U4V8xL+bA6JBk3IoMpTChvAN6' +
'cip2ZOSRSGt+3rGdCWeRSGP8SiNB9vtOE0WKW8WHYNHzHMTGHfarhkjAyrNHRXSKHm+vEMbEciZm56pD7WxOQmptp5JEnIk1ctV7' +
'6qEp4+4ZCILAzXMm1lDiEI44aN5opFWja4LN42j906ISgBqAP1YC8N2xlF1VlZLaORzzWFehq+4eVOUrDhwK9pSIHzn+9sC3eo7l' +
'QKa+22HPqFLaeuP5mwPfMtZbDxsbycb1eustxLq63nrDIzVTygsQYSUh4sep0QVqw3pHkAWjuGlYkplHOSRK2z9xQMf46KNH1KZh' +
'kFOISHBZYEFPCgz20AWYGlADgJ6VGKRy4EJ2HS/XrKqJf+KCy8c4M+yJa0wNbmggcxpiYSOIP4MK4qxKybFxDngPfAcZ1Pg8pRnF' +
'iqbPVlBvh4QsL3VVTAasNSSBvFUIVJiyrC5E9FtzR0x7BhYFZJfQ0mT2DGThqOXf/WPhUzXARYorecwLp/hyQS3jhobxHFE2OPQg' +
'MxHrVmDwep+OITmM6Xo3JA1IlAOwlB+vWclKBS6toyjjQuYaTiGf2Om2/R52ZB4U9waD/nQ4UCp4oKh5s/HWG8tY3Wy99Vbjnewx' +
'RaySFlZAFgJ16wZQyX1iGSn5FtKaUgJ1Hyy4E8+5BZeC8TFjweoQMKjaVLlh5bN1CAHCBERy+GIS44eSNNzCID5bh+bU6Fsj4Unk' +
'UCtuXwOVuuGmH4MYDryQtxr3beMiZGof9A9ncU6+W9PMaAu4OS03FRAqfeCU4K/D4XnGioKpGwPTUvrdmld9imIjiO5+Ow9iE8wz' +
'/vp7tR+CVp+cfXefghWDZgdydf4zwi6RFXr6iLHAKhd2OV8Y3g9HKVuGMjYBbLwoJUtuWoEDj4rSHMNRBx4u6f28ecWJRyH7lZFU' +
'Gq8jv40XWIQQ64ftQDbMKcaF8RxeFGfaKwpSjrIiJYclTuG8EDORbsU1iJw5wLdo9Qe4W5FbH3oOGDwFe+/Yh1brx7/7eyRH4+LF' +
'x19cXjx59vQldzC67nBYqiFQLYYgmg2HrJog1OPTE3p5PFH1EV7sT2nKogadvjXikUAqTBc4KIsgoMOy4ykiN8ESstntm2CWkpya' +
'RuVSe9KvdfMxSzoAIvmMVvgnPoNvN5ywj6eqXujA8jkJ+8V2mAoqLz6ixb83J1OfwZZiRTuV0ldrrGzGkQwZuqFI6UZZhVEK34Fg' +
'ywQmioiVwp3B/uf2i0p8qbFeYZ49VbaPQQvGk8ExsKLZKuZl2Upbh+SvnwY33gyD/PRlORSrYnbYeTo8kNqEYxUgfNImZKKo6egu' +
'T0a/V8Ihwsob69if3gTKWnYKOZG55Ivv1WnbhyMMI66QPzBnas+vwTXyNEh/foxsWrnyZ8dCWFCblcSG+nzcoTsyS9uB2sswvrUG' +
'lgN1RoduZS8o09XE/epqcNehuj4twNChrWOVETBRyQLUUPOAfS0tqEso+aV1ZlP9iqRRebU7nu24xz/hwpXMCJoRAZIs1XDi91mi' +
'ks1CWS4kpmOtQ88eucdCV4e/tafVaObB0LJd4EMq0xk2xVo0LHMWklXdIquQuz/ljBsJBHipazsKjYg1GOpLoGDYKaoD0xG64PKz' +
'0qkLZnpAr5tSG2Z4SfxgnZXBKVHAnY7wvGnbk67tsu1p+SseEq8ekgCLa/JEXL6LroN8is6MdyVLmX6gsFHxZ9QBlZ7SdiqLZeUP' +
'DV12dI0hOGNSekx+e6fPq8zyAgdl9IG9zp/D/i4KKu/EgsVVSCLfJkhh4CnAIPHiEoMZrUJM+CfuaAQgPLi5e6C+wJ7urbd6JEjh' +
'KvVPBnhEv2EHZJanROB3ZCh7AFbeuAsVL6nfwa0CXScbt8Mbs1ckW+UCsphJCYGh2D9iFgjBWpoYYq7WWF9n3wdLfVgje6gMq2OP' +
'9M/FZPYuDvT7YHnMhfcuDhQu1H4jvopjBpBR7DEGSXbQ4ToPYEizaDRLgJqDPUvYv0oyHUy8IthhdapCsBvWCHaSMUCTRnBRdZUS' +
'kiOAgPc1Z/8tCNvFenZWK1uvVnEEf4Rk1frmuOlpT/TyNXv75+znz8RlftZ/c1zDpHhbFf1bWjdY5xhhjwNByLWST6ldI1ScOmfO' +
'ZOqOMX+iguxsmnLcYqrM28zwiAV4PftKx5CTtkzXCaLSY9nhTNfEGCY4IFNj6jQKZDfkex2rqTolvtqlT1Jl3eJErhxZoEK0nR7S' +
'QEf46slNkPHAF6C7WBE5p4Z/90NRZ9en2U2gGiGUbAx5cqM5Qz3fFWW2UZnoD8vKxL//e0AYvrh69ezpOcSBgmahqRNOmcEaRa7Q' +
'kCdjaeC8R6X2klcoK8y/bcMKq+fgGM5B9/5zkDus0tmLYkuOLeXYajsc6RgdOmDtRxKPb2n69i3/Aaex2VXk5vG0D8GkVQjyt29r' +
'ads8Y6K1a08m90vXA8sG5AvHVJVNQdPSxABKZsr0cmBNss5BzGl/nlIoyVAhFr4eV4k36NfJ4+oZ37CWLxcLTxTlsN0qIUj35Qw8' +
'ivEsOIEPAH+UnIlKrzPisZ678Sw4gPYdjD04rjSnV9dxXiPW9Nwhqw8iYxFiCDTAuYKVUx4syuUqEDfDFgFDekm+kZ/NHXbbjVQC' +
'KTRWqS7oaMS/pCYXvass27vSbzga2Fw5HblDqCrELmUJL8SmNelBEw5Ex4D2maoY6XUgG6QptoJC+elbgz7P4ymJ9nvykF/+k3F5' +
'/qfnT8+1Om3OYT3jgKShIxDfBjLJsD/Zg2fwg+ZengFpqpZrH+7JMli3n8dx6H3dyrD0UcuS0O8CNl5CvXOkeQHRnr2mIVRCgz/R' +
'gAwPoYxntWbpOqflo1l9qcKqXI1VFYQHtHbqDbG4g8qYXGRMnG007MpsBbsyWwUn/HXwd+PGzFavQGwrlqMGTL64WUWUL/fmKdDw' +
'rG8LYISEV1k4N5y+5Th9E6jwq69U6J99/reV/W15f5O+ddQ3rcM+pt/0zermE1shWwFS+KowAgBe3ZCXWpvcu2f32BZ/9/cGO0/h' +
'hH355Nz47OWLq1eXL8X5ekTns+Zt4hyNrcGRC4CZrRys4ssQ83HrdspOQUXqtBUxZfJQOaXKVvaTMD7/4vnVS+PFS+PJp1A8AX5f' +
'GC+/MJ68vOSFqBeLQ1KTHVGshiu41D3Cxu74hqraIlEoW7rZ/+LqyRdPL1g4NatwxLAyMTaPpst1gCD9vByKrKN0E8/v/pNlgO9Z' +
's6/zB1l+GYQf0wz8nWhZDFnyp/H04svzT84vbVbLTbguwWqI3WvmeiyAyr3qBNHaIOgdrs7jKAuWkBTHLIqPyibCmoBhf2v5G1NH' +
'5yXR8iJNK+HA1F5CNrUaM8tT49ZpdAkEJ3O0WA/mqWNPRmcDezh1bVa2JwEwyhlds9XiqzfF1QTxJ7n7tQ6UAAQt3trlzkDWudUT' +
'r+34uaX8rWZ0MquXFBaUGVSsXzARms2vahXniaahKgKLop3KhzUVtbiqYSOfOH3Q71HDdiDDGkNi5+s0JWG8LggPSIBmKyj0xYPv' +
'OTkVFY2qhF2xKiDI9jpfoxF6HbLYXCOLV/QgpQRsznNa8eOViWcJpiZ9YQaaRUEP3VJWBp/UVoVdUb7TLAyi1yWLGlOb8YYIAD11' +
'hyMNm7jq5JB17ftNPJ3FwDJoKynfWsYMYj+57jHqW64zKgVNFaFRdSGxECWPXVgDDJoalE2lJXCorRorWzw8Ydmjw52OnPvnWHHk' +
'iEdGk5IfRywxm/lAqVykeHkm3M3juoXgNqoLWm0wDum0OKcpwuAmKc0Ang00YNDrdTRRaofraKnV05NUwVRfYbtlNZxEc0ErJ4MB' +
'dy77p1BpuAxuoHThFOr0K88ejI4/eB/FW5m8Pj6nxm4/+Wnt9nzwtSZpfk84KdSxufrEh4XADH9riCETRAw5QsSQd/fP2S2b0Q8H' +
'NZroH8f/897L0T8uyMhTIlsOq3Mux8ve1llc3ZJpc+iWJ8w55G1WPTnEtX02WcXcyhJEUoxHILyI4vfBck173xMM7PODBch1GJrB' +
'MCk0ho9Eejjp2iMeCwunujY3lfOX5IFlxcY7sV11IRy733BSlC28S8XCWzdvCBkpzXsZhwktIjDQCAhy7VR4YEWpJbri6f4oUmmc' +
'BwTnWsYDN5q2ddlTBG3rSRDv1PmHiu6RFNkwhG47tgZIiX+IO2i4vztoiCXoaz1AiLsuytcK+f1BPqDisYe5gVp/MhsOfaytPbQG' +
'I15be9zkCDr6CfxAo9H9nkT2oeTJ4zrV86b4tI74tK88ezzaGQHSx3xy0KM+efbJ+YtXF8aX58+Mi6vPQFvQtadxfXSGwGHXVKfJ' +
'fkc3s3Tou0sIplgGch2KKG+Fawy6ju12ZIhkPfcYFJzxyDTBJ17iIVlYFTfdshw+rGUi7FGNjfBLO6YqjDn1sxXanmAZlhDDozoc' +
'dBz/6/oDwdUPhEn9DF7XnAfyYkmRwMg3rki47q45MkOWPkPlUJB6J2bXkuialCdV4euH2mwmo9rZlHn6bpYONRL1IQJ4u6q3rEAH' +
'D69RYWSG8qyy+rdxnHj2oduFYmNK5HxJrzsS43eG6iEGi4ld6DR5G8/csu9S/56j+hWAB/WzHS7s+FLcnqivg0+zMPge1Hu8S0VB' +
'z/XKYLHVqcj8Kq9GGADetz70YUl3Oxo1bCZ8trSb2LXmCaAZVB+9KP6sIILw3Gxuv07jDRQsRcPGQbIOWeipcIjFayOlEIWXlvL7' +
'/ROuE+50lStuct6aIdzWKfuHtV7yspNc85EfjrSX2VDJvk6bxevymBjJsj+7PML8qcJgjBEiXCZwrYHtQKo3WIt7EB5dsotJeb6S' +
'9phdx/lV4rmTUan2UL0Dpusy8x5CdTBnzGDCnDHrTYd1Bi6Y9Vb8aLLmcu+LW5YtHOY8LabimIWUwY/9d/V6sTY4ObRCWABT8yGv' +
'QDSsHpSDIfdLOGNFv91TwfXpqnJuyKC9KcqeYMajK4ppzRwwQZwsHPsaapwHwHFTmhNdFq3VZZq14EK9YUSGOGdMC2ZHxb5q8Og9' +
'1eCqGHM0FlKM9DfrfubDGtll3LeGrGhUbf3XByvc470Ubm3Ge8YaPkDDHioRbfC3FsVmgZI97mtRbIP31bbHsqLYH2va5RBLszHe' +
'mOcuWUPbNR+sjou1U5Sgsb4opQxG7FXkYdalcMEc4X6tgiceFBUxrkmPyUI8wEm9P4+X6xUN415Kg1a5bBQLRoH6M9dxDtHG2A10' +
'mBkHEBscp7I0uuZbkcNQFIrRWORJ6CWyD92KCsme9MblOKrC94jOvl0zPROi4pSrACX4K+5kXKHrfzULTlz4t8a9yFrp/kA5hDqf' +
'4GHfOtztEaz6/UZ9a6z6/SyY2BQC/q0o/pJlleDPqkOQEexqBv5A+Hcvh+C7D3Z5wY5YsOKuxcWS4efG5fmzF5+eCwehrBw+bf3+' +
'V//uvzEurj5/efnyyvjy2ZfSa8hgmZ1RaUCsYPYYImAH6FpXfIb9w/uVV3WsQrbsJQBxEsUVsp7HWUKNGxrRCIVPFkd3PwErp9CI' +
'/9kcAiep2LUnxw0ijMjPCnIZ5lIWYvYUYxAIlIsx2J0QY9iPD/aTXgrxbKjIMI49KYeKDMyOmurD2iqSDi9F/K7JGFKRdXD8Sgnj' +
'RllHSDtHrnU4GZaknYfRyRyoebmm38a9nGbxOq1SCuHWtpBIJLDiKXSY0hRzhTTiQZCClMyuAr+iOzuN2qamsojHNZ1FXtx9bvAs' +
'NE/NQtMkO/CQ4XXAHqPcJ8eXYGokGDVaeGUzyOkAaMiURhVtehFS+lXFyHG4U6Hs8TmKZ6Wyg5OUV8se0NXNpnKI1yUnD+1yngTi' +
'NCmhPa41YXyxAuuLzD5UcoRXN5vO6mbTXd1sO6sbrYgdJhpAg4NV2MmSLmTcmh01KXSL97fF/a1+X0Up6B2NrK++6h6NKjAFeOdT' +
'vPMHJ5vTAr1Nkf4XJMtbEB+m2i/U3+j/OkNwiJIhRm3FDPhnzqHSbBmHdKW1YqqG9hwawM8O7dH0SLGhoaYLkBqc96RQ31EH2qkB' +
'LdPRlBQWzXAnywZryZfVfQj1pD7Hp9rV7Lqq3Coi60pZRbyWg2lxKqz4b1M6j4PQc8d9SL5tU/t1FM9fX9IMK2P2zZIO/HrTw/zg' +
'DnuOfeweZgqLSw184Z2ssacD8DCQPkDcoQXgBSuLGsUa3kKBuyPBGbC+lxCjAtfrHwfuiS7aHQeuFKhEy2+9wO06x9+Wm35bAng6' +
'93iDrwP3G8t4LH9+q8HH+f7Ge2xveueY9e9vvcf2tncOdSh93/Mhwx9S/CHH399aANPitc/ttPsYUVqOVFLzJfiK7wP2CkCvIEW1' +
'zws8AHbhcXGhhHTjq7zD91VYlp4fmgd+2LEHrpbXh1GxuOaAeubHRrjGJOmUKBgXq/WKReX4oHezpD0toAYxBFIMpoQAf0QW4NgV' +
'2DddJUF4jQl68G1rTWzkFhaHJRF/9NGjxyKf+O3b89JeVe6e9csBKLNbr/246Oa86OZxtZvz2m6g0u1td3ZbEqrObdgC/oYhzLgd' +
'cnvA2pnHxrkNe8Hf1txTengMPFvpYab08Bj4tdLDrKaHmn1VwMN4EiamVLuSytqVXI0rSlcys6EfG58RVhiJ5QZMhc3QUo2GAlfu' +
'QDhEI6gHwSFqmJRYQajJrovy9trefcMTE9RtbiBuG2VQXAAnsE4LZJU2hDgIMBQINAqpkjCcXWNZTlUbza4RLOhaFB3NrhEk6Fot' +
'O1qnhQ8OR+XKo9CVtYX/YO1Rnt4HCk4BDCF+M2SIAQOGEMUWs2tRkLQwqCH2A9TnVWuRqrAiWRVVDQeCw2gAHy5gbDJfAEWmXWfQ' +
'rC4U55g4tN6+NeqqzCnLrLppeTyoHFjdVJ2x5Y4F9oqqDArVTz7OYqtblxePz19dfIFKGz3yR6wT5cElCaKrhAJ4Axp4wEP5PUkU' +
'QEYZA106f2EdqpSIdKeB+bB8EgaKQubX6znRQSArC6Ec29k1HNYwoU0PCZDNDWmvrlYAXmNbyBM7qbSJYSNxABrxcoauAy857R3K' +
'v0+++qorf22VO9uTrz7tHvaPi7MY8ZTl0Yq/EPSI3eCJXvIOnrj4J1iVYNzrxCc5/XjT5iJeBRfvxHOHQE7tR5D28fGmbX70UbnF' +
'qI/JTO1u93rtvwrmr3/WFo3PBlPXBLOsafJ3fbpG8P13H4h10cYAdMo2boUPJZyIk4JNGAnwh0SwhwS4Q8KZgwF/wE/Ym5JbYFtF' +
'vHVcIdyyJcV3e3wEpe+XSCac6AWEcQvUjHhhvjEWymgXWAJAjA//8OwjV3xO1o0neiu9fSHfvtDfngOSefXlufkmL96tNPX4A6X+' +
'c9l/rvfPQcwrL1iab5blF7C2nnik9IqlfMVSf8UsDuveMDPfzMpvwKYef6DU/0z2P9P7h9iLmv6hZmiqfB/gs14bbRS9FOQ7APl1' +
'xOfBTjzeVenNqXxzqr9ZVNyqnqrmG2Txtk9Dsj3tm/wvNhLkfJkyNK03T/Za5jByGFmlxDWTE9oRRNLOoTw1Q4VOg9kaKoJjJWvG' +
'PFG+QxlyakSEBwuRgMPexGuDbhKEaqARYp0A9kpCsyyGlvPAF4c6qsJkGdHcazuHo+6kD3BAwYqY3EpVhgIKALYHgm5brGwXC8e/' +
'AqDdkKQMUuXLOPCnxt1vV3f/YCyDJZFBB7CYoD49wvzFOM6wEgtMe0c9+9jOu1LeKOOAxRwHTEGQHgOidPwgOLCDjvHzz9F771MB' +
'XLSKqU8OUhre/fa7NbiAM5g4jwafrbM5CEs8Ihm/BhidGByRUoslWYfhpRdLkXiTtM6k/Y0tvCUT/r6yPgU7nDMyp+xWIWXUYXv7' +
'J9g7JrX6J+wJBneZn/btI1MvkZr43mDY747cvhpl4PT8A/akXrkwp8ILXwMtGds3YBRBNTVL/B78Njv4jNIE7CKotvImW62JFprI' +
'WsPQYB/FZf5fQi2L7e0pGNDH5hsjtrce/o2PbTteD71VKnRcDOdPLM6fGPh7rAqnzcs7GDN5DhYUgGKK4S5jvb4Yjkr5xuYbFJ1+' +
'nrRj+4aEXHKK0xl4uZoKOyiVsDD+GXKOLHswQsCywo8kJK7ihSkNgzm8kyRJuL0kKb2EK+3YxjulZwsxcx4HUYarQcJjI11HT7QL' +
'MGRoAmP+bk3X9Irc0HaNWFmdysiFqXRbXeyq22K7qdVly3HqnLWy1rTVMtVMPNWu68fzNVSNsJc0vwjBIZ0/3j7z2y0ccsu0c7rJ' +
'n8RRTqPcw2tN4t4OluMxvlPiz3GhxuF35gRwUlnvs+FoCnEX7D0gllZwNeVFKEXucJE8Y/J0pbF6nbVnOy4D92oJyY9j/MHk4O4J' +
'WMXxL5CU333wgYAEU/9nXF68eHpxWXOjc1AIeoALT9M20vo839iZ/ObiZWAggTt5SqIshLhDppjhTQv/Na3qJezDT8nt1ettW4rG' +
'vMAOAeMkgSAEBumG6JxQhItGcA5SmTIKaFZrBF78Po5XyiEGP705Wf25jJ/E0UOGVxvuWdheXC/G3puT1c8t+PfPNHrB2CAarVsm' +
'DvozGq0/xixDk5/8cPUTZjMUsxHVPsCKviJTYxFEoO2D/Q3qdg37PwPN/ybI1gxojlnfpc0NRb4S0jUMNgwi+oQkXgvf1jqWF/80' +
'DiJ5VbO/BZ5zHJyoPR6rXk8AKIujq3lKacTe+3Xwjb2x5J9ba8LNYOVmPUdpCD+waRVbGU1NnuwQJJ0D+WtFNqIdfqU8jV/Tq3wb' +
'Uk+vuKq2WobxjITnYXJNPNKx3Yl6E5YD6wZ6ENBaSSMnXUd7IWbQPoE3lF+o3H8crlNPKkn96cAeq53M6DKIPidQqpA9BaCer+Lm' +
'hTKLL1c005edN2EL0tYrxvKBgN5YXQ0oiLNjKVN6XFomWCXS/f9+RtrRXJ6IU1n+voLWXCqmM7/7HZbGZKi5RdUdBTNXRNbjFoNK' +
'S6/q9bCFtciDwoImlhorneXBzwaPQDnWMHy1HbSwN9bC3kJSr94KfWeEe3mYSniwAOpXKpgz/5rnFElWYDZ5Ed92nHF3IQKPOzJg' +
'VmHKJVbGh2Ee167tAqiEPQLlIBiJSNTe48q+kAHbu7aEowyqQj00DIMkA1QAAOHoXHUWoQVxXfBfuDa23SOzGJFSYmYXscM8Dmsm' +
'wo1gdRMRt/YZag8MY+6EjRIMes2jbSDiBalbZRRy6lfZHw3JzlWe7Dfyw86VHPHhvcsMv1MoupJyRvNOno57bEmprOLW2q3AaXsF' +
'FLYYYNnr9gpAktK6rXDUje2NWSAfV+VtlbvX7g7+Yn49jeGQl/0X0QflL8el8bovV3Or/OUO1eMwhVCnzlUHZ7kP3+1bvVRnsSlk' +
'q/f1a32r1KintZqHcUbVzlUiqN1t6vQpwVCe4/pxknSOuxuk/R07pIbYFMtxVY8pgIAL9TslKZkaYZwRyPZn2MDGLAV3V8SyG+ZQ' +
'xDE2gpwqYML30kOV1saM1gYNJMGVqqq4wMii8TaShuNqBJF6zoMJokwR8LEnNTRRIQq94T1kUbfn68S1VrqckbYLQID8/+0js1UW' +
'NhwIjqoTbCq7jfTHzoQ/v4ij3Gsd9ftGq9tGt0u3lWyMS/Ktf02iwMpIlPUymgaLltofqIbnYbCMvNYcAsRS3h1cf0wyCsPyWqvA' +
'90PaKg/kFd3kQm+2g3kcKSd1Mxm/aZhODW8v2P5scM/heriTJGDvCWY6EUTUzO6bP2mJAxx0EMVsylT2AsxsfvfbdL4OZVQRg78n' +
'EQ0R+f5ffl3adCqR/AmZjKmcrSKE7j3DkT2sn+N9FHVIRq58s0ZRR4KgXkIRqzSO/ngE1fqXX7cswXAg+KUuZANyPjMl6VPmhbaF' +
'DZWi19gU1bZkEmXVcH1bd/Rmt+D9uwXn4S0IoZfd2kM4uxUSq9PLbu30gLdWdoJuGKgKDbY76trjUSe7JcoDqmpy28Q/6+6UN8bR' +
'8Qc1ep8jMBB2yknaIqT4T8ceu2VJSSermkNSp28e8Vqm74E9/KMMSpE8a0Q4sKuEcQSYzJskjDMM3PZj40UQfUssIwmyOQOEQfMD' +
'QvnlUAqT0RV7tEpT87COpuahvbHmob21HLeOmBCx4Yk3D+38xHZdWWCCITZJTWdi/swFD2QzeanrzTo9k8s+ZadQ33LdI3YGTUxF' +
'2t9PanP6Fe4ktOOd306uQBdgAyzEDmiDEb8HkzatI5SNdhBXzaECtqWvSJoGcdqe59g9X+Uri7tjLKHdw3UMsJ2HrBZx3+LrYx+N' +
'pvbY6luY66wTyMXm7jfpPGCobFfxapYSyGjjZJPN1xDyz4Slu3+eBwBGjunpUM0hjTek6s/hxjK+2A1ElM1rGdMcyH8ORDQoE1Ed' +
'LSj8nYkffWsIUPEAV72Pliffxz4ZIg9Pqp+prC1V5R5AGzk8RJJrdds2gwuvCJSH3WyOerxpdlvNhFmjwDYS5vAhs2SBsQNQbIfu' +
'T0CNxee66thH4ypFZnNGkdmcUSRMn1UEHbn15CjjEqnE9IlTn0YECA9QJZM0XqwjPyjCsCHI8e53EEFFIRsNq4TQLL/7AXSBb0Eu' +
'IQportGGhquERtcYdqJUGFGMyBlkdPp7RHhJ0hUpRK6DngAbeigeIFbh7ib2tjezt9xdgG7JlN6ySJaivCYLKo9v/Vdx4rHhCJPw' +
'YCyr/Mr9hv4B1qqxapkMzkF7bvFS/CnexTLytqey0uMb/Ow80MY8VgeLji9+BEEjli4DlKF+1abXFqMS765T3u9XNwYDzNWq0TYG' +
'BRhSndxdscSIXbZLFhWbquLq6g5csblwm/XvF0/LGoRcSLnahc1ztk7JHEIAl6xe5uNgaTwm0XJqRHf/PA+puAXMGSudM5QUUTxI' +
'oAEghc9CMn/9aRzWMebZdR1jnkG82AzCzQbD2tN9wSXF2bWdH8yua0ybs9RrD8cAiVHDF2fXnC/Cmdm3R6NuH6ujLMz7bJ1yZCrb' +
'YjadAqyK996RySXCPZJCOlganAyOU9UtUqa2NACZ5KzC6wFUpDVt423nrCJ8HJpCItH0YnjIbCJM0ZcQT6Y7zoNhveOjfdhLA/Qy' +
'FvSPXpi+J1YcshK7aWCKhd+L5IGiZynINEfwAnvgmvi7bx+6eMExrb5F4P+6iM1aQ/jvGs68QzKY183RHSsUtPTQYJFSktNLxGT+' +
'BKCZaZTj2ByLjZC/ara0ie/jCyD2sN1Hlzr8D2rLle/ahy7cH/Wd/qLV0IN95FqcBlzXGvelmaOmP6fasi8/uy67zJY7DnFhWZul' +
'D7bgQmHBOCRJhgzjS/I9QHeX+Qjl3maINw/iFFOABINhRAFcxuK4zaxCNg8kytZLrNXE49YzOGULOF8ITpwj4Xy8Qde5PCnFVTgx' +
'5d9bSJ02lbK+NEnjpdQ/i4b5QfF3lcvQ1GuP3O7hpIPPd486NSbkogPBdO7jMg1jLnETiuyEIj+hOxkKbeQoR8BQqMZR4PpwbDmj' +
'oWUfjup5ytEOliJ7g+xmekR28pQGZ2r7qEfTAMBgSkyFqlxlCNgiyHuGZmmV9+YwNO0gKDK+zx4MTbxiH07YBQeZDCX4/13EUfoJ' +
'2IyA5cEZ7cVmqGAzdCeboRU2U+EytJnLqHSBh0alsVNt2sRm6D5shj6IzdQlNVxk360RmMjAWhUcFl6UjNs7eUFRCmWoe7OryK11' +
'mzpdeBZcpopR6/pJHHo1QfP3sQA5DLNeb8OOG6VJBJPfi7AKR4BAHohrKIwbPMzjyl17aOFQam4JYunji5roJN6HTpRRPlRXBoHd' +
'dQaNPgJ3j9dPCiuwa0kxsviri7gN+2i18qhchBTqGwGlknQO1Lsgc6hglgIOSpYVmE0kTePbGvIlBfUSESkMYZgFKRN7YxERKFOK' +
'IiD26yDyeexhtmLgDcXFWzrTHGJ5wCIgWGOjTbMFTRnqc0TTZUBMCP6dxSFey6laRaSZyPkAtRBQMo9DjxT75dBfHC10w7i6D6B5' +
'ZRtMtA6Xg702gqPAvpLlYNcmqNy2RxYMpO5W0y4o7wOyHNzrlRDj3OVu0b6t9hnf34um5K/uHNu4PLSyGrrbzdjD53X/Ib+kPV94' +
'JSHmuuSALC6VX77DKVxXKFtbSNRxM21LMLWXZc3lVKi8UyNcEyG+5linkNz9I1OUsXwsJLnlFA4puUGInSWQO8r+i9V/bc0Jd8/u' +
'UbVQ1ofZbIg4WsyG82FVJhk3ebLcgXvoSiFGcz/QCaWLwxqCGe8KFqwSgXJZkvmgc8Ui1D9/Brqf/NuxxxPtie/WxE9JHsyfrFOk' +
'C2ZrxIgUiT6t9GQqt+D8Vm9pHTe5qvfy/wl7z31bmm0Z13Z37+r3odnXUbBQMObqqKwAT3hPMlOiXe0JMza8Z8AjAJnUrqUeTng/' +
'BXHu4BwqzKSWRnoj+AcM8D10mJllXQRYEtzmd5t7go7E+/YgoP1CUCubym2mvKaQCZUiHeK4/XGrGMklnedtFv3fc2GK6IwY2pPS' +
'UuxBd7wmglo2gdg3W4tAhoZlhDTy3OH9em89qclqCnsEmj6I4Ia1/lwRM1IOf/7g3uMrpFH5+App1AFfWKN0WEvnMgJ51+ua3jYc' +
'IWXX3ylu7CTOh04TrrGdVDmR4VZ3WD3Y5SPj/YaErC3LSaqewUkc5YhySrM8pUz4HLKrmRKlpRWsz28bgl45T4OQV8vIUvTsd/Lb' +
'Zg6v+N73i6082p994Qc7dLtZ2szEeBsrSzu2O7SKn7vPR9Gupz/XY696jyfh934P6s91K2/cg2O+zyErXt+3BvsctFVuel/cA6hw' +
'LIYGi85wt/UszoyMrNYpCXjszI6MT5kTVq/LZWAOgEAN+7ZbG+9NPJbXeZAVaQ5ogVhsXC+zFxvPi9ZheOZM4QcvHJmuSGjYQ0va' +
'ZQ3HHontssM4wQbDMAk0Zp3ZOrvW0wXaMJgT58wejaa2hBxiALyEm0qE5tfEDrUDgD9Vw/tr7nALSQcGcdyY5SKHdOll9m2B+ovw' +
'xtdBTr/yBsVEhqMp/AmFO+0BAPJwE61IawLqS9FJ4VjhLcBFNBpp53H49q0+7uJUCm/3Ug75q3YYKZHCCq2GLDF/L523L62eY48w' +
'7w/nPeqQrotrBVotNOjYE2gzgFLSbCU0pZj1L6Jr9Ze4ylvgDfCmXW+xXQte9IC35NfpWi3poy8fvmswlC/bJ+i1d9mxh+VT67ID' +
'Q+/vUAL2CtBiE9t3FO7DRsGX8dDq2YeWfWgN+foqVFBdvxTzE3es3p6Lp9rWYZjuyLrsgI15Dwf1T7V0O8bQw2ol7o4NUl2aeRpn' +
'iuqvbhZOxcNhhYytnq2Qudbg/WYMCdqDfSnmyMJ/y1RjH1nK5bpPsLvThj57jZ0qS6pwGQdWxmnkAFbPPrLso+bdv3cKicjfCgA2' +
'fRFEQXQdZwg4lBMW6goHoGUs4QtjFBCXGSFAMSq8lTyOoRGJQnDWmZ3IIqR6FiPe+boPOWryz601qI9dXGy8mXpgw4/9AmB5VAQT' +
'BNozkASeBwv69q3tTEz0XXbas8UGTq7x1GkKcyyMr435Q1obJux+UCM+TeTrhtPZYoPH5ER7ccVEtL/uxZzmuORVQBgrYCAa6Pg0' +
'FUpOIIgGdUwkS4WWizvvCp0DR11NB+sg2Gppox51ZosNBNCWw2Yf/plUUlfjet1iQUdyRUcoeDQomHuxGMceyI6LfscN3YplARJX' +
'SR4XCqOASQpRQDHkysS4/wzAGNP1sFniemwvqH30HA2Bb7Z0m433s8SF/ZS4EMFpqb8GqjlntnQrxvwaw7caJlN5xB5a1W3R3Nyp' +
'eUPZ9P/AfdtkHpst789mKC9NswJ0r6IT3f0mQE2HxXjLLNdmGJ2qixXi2FJ7awGmzuE+gbfVpWJQOgepWCm+RkeddmoTbCeYJ//d' +
'sCPSpnyAtCkdAOGvee+TKftZZ0dK7Vv8L2s5nPLfewTQKstjITDp4f1pAm3e/du3Q/N0xOH3eKQeIAyvv8foUxpgsA1mz/jl821P' +
'D9FEBjuXp6zU3xhb6ojQtr6XyPbgud9HsCua05hHCz25Xt+giejjeBlPDRLeQEBuOueQcCzrBYB4fFZrdX5NABVzTgJpRGLd1RD6' +
'qo7QETW9MYpxQcIwiJbeys5PvJUNP5U4AwhH4i3ORFjSys4PWEOk92lD3gLs0/AGZsgLl/KMC4xW9qGqzAKcz4CdsIjTFfBovkzG' +
'/JouiWYAqCUGx3Gt8SEEn4sh2kOshAfDnkK1UD3ivKAR0R4K3o7rbWeVxHDceOJBpz8d7bGJxNKv7BT+//5cmx2U7wysw6E22cGo' +
'a8vJNs7Vtd2HjRSQeqFTwFUwxbD1i/fOoZKkMBpZk0MoBqdOwHG7tssn0B+XZvCHLGrJZMtfqEFCLTbeyt70+LTMjnMEAczGYuut' +
'7G1xGRHrjwtb75ysGd4YojDswbHYrFlyRlneGXWudkiaxgPo0tkLymKxsRYl2IrFpjcGY+Ri2zuaNDqtd+zBQ1j6Oof9ZHcgej26' +
'wn7KZf08hhM2j8Nm5zvElINuFRskNlIKmRbgC0dWq4mFix1hS/h2y7XYf4eqkLdY7i3jVdqCe7my3bUYx8oT44lVS2g1vTuVls1B' +
'IIvlvbIcm/tgvNuMjYXE8RiDnCpZng+rDBgpmV8TQN/NWPWBm72CddRPz6297RUGW6IvGVmUWr/mAVvIbTLwDybOsE9qYw8Wiwmp' +
'S+0VbtIHxh7Iki1YsSU4mRyv9HotDLHQWwUHkw7Uwx5YxioF7O2fuWfOEMDYj7Rq2MGivWLKp7p/ZEACIB2u0qLaHvutVmYvaaf7' +
'PvnuD4lg2Cv1XndvqZF093HU3S6vHoY2VX2XPeCSTvkquNt7Za+96Kn2CZfnytQ9UfSmPgGYTlb5HfdHfiwGEGBz30buDTDyAOML' +
'Hh79cZ/cS7MEQwjnAOKdByQQciyXe2WNDpAEWdXI8O7XqyAiEjqT6w3Mc/V6i96Y90j6HtbH0arh9tmtnfN073uyve+T0FAyG6Ng' +
'w4SaamZ0Ux5kk9PW6T8ok9rBwnqT8T4Jj7s1LZyOlKprp+M+fGiFODk2cZjahZ1DRkfdFlLlt73xsHNVyGpDSGhFnyLhPnmfSHpK' +
'4nVG0OoKhKfoFlrqPny4Ic70ePeWesCXG+tiMQa8wHLgrsu2PeewzwIQLPyLYcouaLCRxE/y9O4HVJ3YhmoavlO8SXGT4so3RXDv' +
'GPekWO9QFYeeBxElqRSH0P8KG2aohB6FteHbCPphHlfu2iPNvh5WZZfi4RoVI1zuMM1qoZrjCnPtOYwBTio3RsX1D8rxWHhvVHlm' +
'1+X6nipvvzcgpmJJnVCnOfZxp2ZWNZoXAVmYFt4bw78IZ3qEI1TrRi3XJNVJsQ55pKbroY0LcsS7xQx0pW9UsmZxU8c1AS+a+LbD' +
'M91zQJnjye41eE0YyrOKC/eLOoYGww7UxS3aY601NV2MpIDbVwIMKGPtJnnK/2OvYp+VK4rDML5tKTiYOxFHDu8NTauHG3nP2LTh' +
'PUsNM9lY8O/Wajv9mjinPkA9jwXM9gOsCfL77z+CnWLNDhZal/YDuPt3v52vQwSMIIwjM+slIG8RI1sTkOJXxPjxL//GWJC732Zz' +
'YhAov0d8wovUgSwUXmNEtlSJAIOCSHgSC+CFWT5zhACqyd1vciLSDO+pP6CJQNyfZNUa/xJhyWb1Ag6SGuFHXZ2E1H2URI2OwW4z' +
'L7Gh9IhQRSAdHihL1NUi6euWZo25IWrUJhRGsBIWtXkTeknWaQ9st5uQEi6ZSutJfcBqYQ22kgyNVw+yuCT34/GM99ctEnvTkxrU' +
'DTE7NyF8m57cH+xaXQhw4RZ8iNZ0D76dtpd27SZOQ7iCu7DuioIoyte+JqlffO0E1Havjf9BlR3aYig4WOj7uiGr3gagrwW3AmCH' +
'5v7fom/1kozBTGvrnEEsAd5xSwKBfmv/eMHdH6FqHzosuTbeex7DEX6xYc08XHFnHz19HxxD5YPT1Yym+vZehMH8tWePQbiuHAau' +
'203sTXk0OtvpYA9/wC49egiR48t+AjS591XK1f02HO0Yzq5tFxXyw97cEo729zCfCLNVFoHdKosgFzyLqparLCJeFgUdnuxyMOgW' +
'fKA2uUpjmFlEzA7S+kjnmsqNUjcF8+w2ddPd2c27RpNL3ZonNCfhPqxugKzO/aOwukrwmZhrBtDBuzwl+0E83kOxu736D4XZje7+' +
'eUXBcboI1/lagYzfUdGoGaLacer8/FW/PgerhlwiXRbSIBQXTMRBjPV7oBTfE0hR35xDXie+3mbDMjuVw4M5uVxPB/Q/W9iinDes' +
'CuD/d9FMhH99dSCLCPQmY6mwqmwNAsLZzE89l5uV2WgQ7HGB87EWG7eExq24F1TeI1Eiax7cEVBXIdSDjnETRNc0J0bXWED8MmL7' +
'kaioPaZyZpQ5d/h4vjpwrU8P3FJ1GnvoWvodsuF3DhnPuGlwACl5t5U2em4ud+B8UF61m2UpZwoaw7vZIQC6pVJCQxbUq5M2Wl21' +
'6eVy1m2BmU+92LFHJXds9b1cKwoWbVnpQ74W1vf64es7aFxeTknXOxxsAyhKr7i1rne4wFjbVrcYOuoGMOVamr1uXP1CN1SrTGIp' +
'jzVYtEUtD6w3Sb5fY+k/tQxgpeosL7mnQws2f81DyDLlsDzO4N5PxtOP3uPbNNO+EIfzhq9z1LecCh5Q3vB5lMaAhFL/PfI9vsfH' +
'Ly8/OzeePvvy2YvzqfD7Co9DBKlZkAldIPgURhsE/QmUb+MHNyBJ7PgyCGn3Hos6bFxUIQ77u3zK/T4ALRWL6u+ged4YDPrOuGv3' +
'D6ui+MRs3gL+7iVXyiWqaG5vOO9liHHq4QtGbgIpcqzmrwEVpdmC76jnVwvJuLTh/7e99tL+dr1K/hxkrTqs0CUDZlwyXEbHarMi' +
'fwdLWHbE17f61qNHvBflCJJYroanl9pmBLFXie5ay18dGuxYQYNFoRnymg3PKFXmMc6MK9BEJ8bUuDKNjtF2RBVxHP7BoN/Hy5J2' +
'P/pIp9wzxx7KGnYfo83qKbQlU71uHToAKIlgDFrN1rdv9WmaxpnBzUnsur+1eg6GRLqTDr8Gn8CYGpL0xHr6Ie24IBYPGgoR8Yas' +
'uDvUsR53uIGyKMCKM5flgwAkE8FdGfMtguvERqchxbp3JL/7DTBsXou63vKsnNGtrtysUJ/THo562tK74/6+wUw1kIpYg8PlLjG1' +
'W+eob1pYRaFZiheyAC9biJC1u06TXa5NtZNq+DjE2rlVFjJuggqqdKalpJY9pO+zdNpq9SbWEKz9w8mDQV9rzw+S8UAVxR8XG8s1' +
'TVM83xtLPbLdCiX1xEasLn9Z69s9MyWu/GvYX9/UuMOhyOWbknp+C9r5LSjnt7puXh4Jg1KAPhT4fw1msmePercIVdatQba8DWAj' +
'H5YeLfbSrQoEh0fTcGA5R2PLPnIBCu62jAQnoqFKSHA8+GykBs0/yMU5vAcSRpDaaNi56t4GHQavYLXHfZg9YE1abQdXwrVH8Avz' +
'Cnco2A1YBtyMs4sg8QyKb1/FtzT1ag+TlERL6l98tw6ShPqsgFPN0TSLbz+Lb4JoyVmn6LRgmkkI5zJEaOcCTgZitb+HxCWUluI0' +
'BV9XBl6JzFLKjyCIVDVxd2/nVJm/OJMHMZhdzqzx+0QtNHBnZCwcAukexqJn64xGf8CRALR3WMf992BnuP3BuWh4RkWOaEHzFj48' +
'NfSj1JVnPC/TDs1JkIrWgnhkL9xJBtSzEq6tFc1WDHtIukfncZaTAhOheC0XJd6+BRfeRx/V+UTlkEBmOPHsAQ4qXUctY8pHIWQn' +
'EqzOo6VXw4zLm8XEcZyVJBzjzFDdUlKqEX9tTLYG5/ge+AF5FqLWoyqj7mbpFnLcqsSqyEyWIv+IvxmuOEqmZ5j4bYGcZunCkIXf' +
'3WJLIWwlpbNtnd79BlDTuJXNj40snqXUIOCKp3f/SN7vWLsvxIhzfdBIJrXCxGQ3aPyOkJuK7ezqnhiRPaUKCJKuHnkjszMQW3RS' +
'2qIf1NuPm6QO3YoAJaB+twwK8UJgWvv0hiyBwmUcsyqMNH8txcrwh4ohzlCLaKkpEHA4tNxBvwTppn/CieMPFw15m45bFQsfCIoj' +
'sRPvAYUTIlIOIlIenDjuca7KSHiPeHlw4Lgs8HZ/D530POTE7EBwehE1K67UeXy1xyaVxybjnRGhdYmbQ3t0P7BOX8Zw1Y0FEs4P' +
'u4LsoSx0BwLgi6E1NGg8qX6SYRyanfF4xyj4/Z8wvgSrOvKN/kDkWIiFBwZLoWQs2J2SNI5yLmMZ8wBM1nRl3MQhC2A8T1cYJm+8' +
'CvK7X0fBrt2tV6u/jld01fNpb0HTNGahRiTLghtqf0vSmyB74p94D2Pbjgts+6go+jHq2oM6GW0n3xZomj9VFZr7GBVWAEFYsfH7' +
'KoOoSGtpP7UfYI21JNrrBPVcBp+zTuwsDk81oG+4e+m1J5OuM+rw1t0h/pnFYR049965cBCt69S42Q/vO0sP+8NB9Zsc7qy/ktEc' +
'wkGh8mz760Pr6Bsl1gAuvlwsMpp7PTGIwfinUOxx9di/rKzf+3xRvg9jcNqJ5NMd33Sd2OwJ/eCs8cNBKQSwYNuDupwvlaC11RtZ' +
'h9+YPwGxQ7gbcsPhcK/ob3UM35SOw5nXP56dyKkfz0pH4ox42XVAQ/88WnZnnTaejAeyvQapO9t4YuiFM35GOOs2ZluveUKFxAUP' +
'DIel1LL6Ihkba1ZynM9IV4QeuPJ0ONpZ/ZT0G6ufkn7dbtmvkKVTyS/hp0kZSLbasKe3fCBYGZY0Hd9b0tQevlcuCLgBPjjoGF75' +
'f8anXzytudo5+ADR50PvzbvjD75ubRJ4TctqbZKQzCj8dS0uXSfgIG5ZrddBGPI/M8Bc5H/D9+R/IupZtF6JP3kP+HfLaiFY9JZf' +
'5F7PWR4VP5J5XvwI5nHxIyIrqrQLkqxltZJrkslXXxPw+OHfAP5+m5KE/8mfhT9nJM1aNWa7wDffGDT8OvC/8fx4vl7RKLeXNL8I' +
'Kfz5ePvMhzYMG0T6W9aJT3L66dpn7hYa2mwd7Qw+OkcAYIb5TXKwSV7QTd5x+ghw2wdL9c/wVMDncNnRFf8kjnIK4Q4v7v7dlxfP' +
'jVY3pDc07LYM48e//LVhcCM4815sEtPO4+cxqLFXOcAwtFtJ3nt82TK7rYNWl720uYnx88/FGK6bxs65wnVywP9akc2nSf1EGLFo' +
'82A8hwZh0REbm9obf1yQmNYBXMy6LYMAikgm3iRJUGubCZhYWExOmFqDxSp/Faxom0KtEuqbvK2gXP0LbFpdvMEbSXrTWi3Jin7G' +
'TSUQ6dASFo3Wj3/398bjl1dXxuUXV5/ix3v54um50epCs6ucLGm3hZfZlcdxlj2J11HebWs/mU0We2pN2X8vrloma/VZEAVxhO1O' +
'+2cto8s7U653W8bvf/U//N+taQseakPd43hhiEbqa1rRGmMIP/qocve0b5Z6L4YL/f/1P2H/pjArtT4+v7owWl1cMzlNcPBSGzZk' +
't41Ufep99sXzV8/+Aib1F88vvrx4fsbawtoNekMxW+xbfCux1bXPgFdP+2ft1o///m+MVhd4/guy4pWZwGXUt/BjXuU0AZHMgK8L' +
'D5nTVkslA3sekix7HmSwb5bLkLZb13HeYk+fek5fI5qGTYP3Xh249rhmo2TbaH4+z4MbCovYFpXLoK4qXKAqihSR7QpD8QzTG0As' +
'vgl8MjUc0GVYzYssDmPLWK8IFrDDSxFUrl4niP0R3f32hobCKO70+/2ugekT361JmkMhDajGA09BOV6jXRTTWMVpzqMpvqcpRuCL' +
'blIInve5O49gSVmDzMmMpKYwNNLQFlxZWd6Uwldqt64D36eRrFFS21Z8itsgv56T1M9a1vw6Dub0ZUKjvZ7kU2xZlXU+dfbqYEWi' +
'bd3TQ/hOlcsn3mSvXkm6qu11v6dplJIl9VtWQSc0s7N4RTWMMu7/N2Y2fwCOMv0FsCv3YGwFa2tkZtpQ2GyQ4Vfm2BXczPjy2Zcv' +
'r1omf8PUqPlE0pMj3l/LYf7gdzPuBf2rneEKATvhL+LvLjX4HIaipksGS0958YokDR8FHr4K47zbmra6M+Vl/xX8ZCek8c60v42D' +
'qN162yriA7Ng+cjz4IHHJL0KCqyN4pKXBctj8fvzee59/Y38+TGcrXDhA5F3bgs5yQ6iiKafvvrs+a45yFXjc2md+MGNgXTqfQhd' +
'pfFtq1tlbfxQy4JoGVJ2NLU+PG11Pyhy3Zoeak31lwDhfnjKvpi6dicHfnBz2jLVPivDm5H0w9PyReDpH56y59V/ZTy2/BQtswyE' +
'DuVaPHUZ59dB6Ke0KL6iLj2f2CPPwzIv7Ff5G5Y/ktQSAxf0xMA9UR6G392uqT1rJ+vsug2Nvp4F7jf2d2uabq9oSOd5nLZbtphz' +
'y9Smo6x/FfcQIPbU6HvoPPhGj/LlsIh/8Rczkj6lxH/keY8ezWyfEpC3lRvy8rHBO6phdXC/ZSlPKSkSqM1EKfbDORxzurJeK6O5' +
'iNJHnkejtBjHRZTChV0jkMwWHtRfnsy5pIum8TYTAhTRYwZi78GsIjur2SrqJ/s6+AYB9uSu/Tr45pHnJfMcRqxehWv6fobBqxJJ' +
'Ms9R8tDc3Up8ef0JQ3xfP5nfMamn0OJqxB5284D95zOyaZv1ekKlkxmZv17i2glzBN1ck3WWU/+sFWLmc28pgvqO+j5dWhzMxuI5' +
'yhCh0NCw358NFguL2z9NqUJIFZQPIqP552mc0DTftlu93vyapEvashR9iz/yBO9IiVTpqEo0KSX+tmVpT4IU2S89ncxLqkzlgbPW' +
'1cvnr84ftaaNIxJLHCzaIcnyK3bz6jq+jR55ostnkU83fPeWW2ltlJMs8a4+v3jy7Pz51ddqi2+kCHHfYmYJrAELEjAf8JQPOYvw' +
'JPzxkAdXgY/PrQK/8lgwj0trbQfzOCo3q4hEGSSdxGleOwyan+d5GszWOUp1AekJW8qFyFUtor1x9boO6CE+NVpdsbpSOpmCupSg' +
'rqRIFGD58BSaCZLyASMOhwQ8aklwgk340ZCAaw37+DoRDA7OSi+BwB91ZGetOGpxvajZuPTx8y9+/rLevHTQMV5AoApNF0FmsKiV' +
'VQzQ+Kq/FNUJupqRYBMz3HzI8/3PNDvGQOHsdRBlmLvL4Hgxc5dGeQqgdXmcwI/NGqv/QfZveE1seLc00CRxFsAfn9FoXR8YC36C' +
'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' +
'eWJwh4hu4XvspouF8CqF9lqSH5t5cvY+uVCxdhup4V6azBuuW6w7htGYBH0oCmUTgTtKkwkGeoYsIvENMmHJfJD6LWjgL6V6OjYQ' +
'ASfJinOU30i8nfOGhGIco4zcNs6cjqXUfOaNBCcVIjmmXZUGeRQC5cX5yxknlLl/Ip1J5g3O7MxA1aRjfznEZBHlV2UuyBZFJd9J' +
'0JKRpKTikioO1Z/bTGUeS0zmYE8bgHcLJE3ju41yMRZmGqx3nXuwKc5H5d6QiQUOCvfry6gUGYy9qL08egPOXmIWBHyFnlYbtN9h' +
'1Ea4zevyY1heVxElprmK+G5TRVyUvOJ+VWsl8tjNDThevudaC1hzJrHd27ScY/QWydSvs+V8IuZsZlxxKlTkvHCNMdWCsDFONYKZ' +
'7oHon52dXIBXXWXJ84TEnh3un5wdHMIWwu5VpTlhRh6xvUt8oERHtKq7QJLlniMtSKDx5xJ6EvK+n0q/+5s/rw1r/Ce0keC1Vk06' +
'PXl7cZIOOJfJ+lDgmGAIJ+dx6u1tbzEV95fqSecWtXCP2bxjwKMdCkxa1X6lvBzGa+B3qtQC6c3h8euTM+ALT0+EkZbhw4xZEpv8' +
'/smbL07ARKleGgZ3PcdBp9TxWHKmMqzwu7/4rylKAGQAGw4JUv7ivzIPuTPp4c8ye7m2t7IjZ8ZnLbCnEF0pOFt6L/2Ae6NztAjq' +
'TA/SQM7h7hDj+cCmLhLXcOmirTQTK3t+YmDJZAPVZhdMKhKxMMAofYpljVtLbEqcAR8r5ip3F0TJI+l1c95dkQ9BZxILwGwmT2BN' +
'SmRFuITUWQ451UvU6qAohw9E5CscL6ImiJH/2LxCkcYzA4JY7Fmk+ImMXZSs/1EJPb+k4O5URe6PNyXOF0vYFMEBJPb3YsF5hnHc' +
'KghZw/fj3/HWI6pvE6XtBk3tVvrZrW80f7BrTLlBDIJbrG8ZZqUGLGMDsN6wYc4Uo4j9AztBDNjo/CtccDr/KfzdQlP/PYbRYsyk' +
't0S2ce6HgBj9JPRXYqOTGn1Uaf4rY119Pob8QykBvosg/o+pQCioTcoIwucS1WxAsp2mdIpaP5Z8CATqE8dNEvdEjh0MJQrpKMBK' +
'iDnviRK8hR9GPsrHMekOZK92VjSU6l+Mzg+J9ObhP10c7Z+cE+n48O3Bw8/PjuB5/+GX52/Y64uz0dvz/VgkxpSTF77pLyUP/A2x' +
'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' +
'Oo9x6nCK6AV7HVMRG0v343CZHqFLyISl2Slod/ijP2f+FyQ8cORHDrykWZZ8jDMa6QaWguP2bvKZ+Zn1hV2leny5ZAHoF1Mjt76E' +
'erUyqO5TChlwcuv5Rlt/+NV/+C/ae8hjHGktkyJB9j6JwYHuLa6h2dJ8EAQBPkaU+/ZCiupA9AGTQiiS8upUZmcYJmKOlvZPf/0b' +
'7cXx6YnWMitlsICpl7bFYaXMk5ams9SPo3kYcD+Sz/GMJiOtZZbqAWk/arUM0WYJrE9aqHdL2Rq9BSA5eZw+bI1aD4EPUelYxAX5' +
'he6vk4yOQR+bsQQsHZM9yOmXEJ4POrf/lWmh23sPdl63h3upn4Sr7OjBofyx19b+8sOzGNJkxon2F/SCnuIXTQ/oRRik83DxOTWI' +
'9ubVRy0KfbZMGa4JW0zWWRjw/NVR/Jlq78ONNmMJTbS//ACBVkFgkOek5n2MHyqpcHNygerU+Ipp5xcxKsTevHt+8sPw6auPPzz9' +
'xccTgp8gk7tH+e8VTVIWPIc3Z+djqUWeQLLmwLMJ8/IaMisOOwrGAWiWUU+mfIe0qTCy40wPjPH0aNDvdwdP9MmZfe65Pftad4bd' +
'vm0PH0+No6MjZ0gmZ86557jDa93tD+2e/OCSyZkrPvTsrstfD8jkrMvfDrqPp8ZoeuTavaFs3+1d6wOn17OVRpzGRtxyI44r23AO' +
'3GvdORj2irKOWhYLTWtgqzxbfrz0aaZPjJvqFw7AhzWQPn6sV4uul9wM2zlwDLL143B/+0e3e2AYN0WuRJ2Sidga4PHwdr2YsETu' +
'ApYkcfIsThLmC6Q7IXIXrSOWYmZj9c0zcGX27GI/PaP+nCnF4B3wTd7ZeTGIkA8inOoXcRhotudJEBjZPIkvtSW71E5gLLr8YD7a' +
'e2ROjHxn+hDc77CAHLRx5p+PDd80x9jzcr0A1K8dJwm9ytvp+GorgWePg8PiG25oWfssOPfoWWD6ysg/q+ADVMQBQBUA4ItJUeWL' +
'LspP1tMpS+BE4SPv07OLkgvd+Mp5okfrZcCm4ZIFjx56sEzxVHuG6eI/4E0VLmciJ7z7vKgPGIBnh3vokIm3pBfhjGZxYq1TlhzP' +
'2DIb8+b36DJI4jDYC60MnLEmxuPHOvUe2oS+oZkHYTxOM+hEF2ygLmto+pndOTj/Kwv/MfZCA6s8fgx/z5xzbAd34YsoppkuXhuG' +
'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' +
'FDTo/uoXeZo0mHTDA3/6ftni8pqRUNTHKVGqk/V2KXuVScVhW7hREvBI/dVXE6Qh1S32poUb1S/GIpkzp9BDAuiWSoV2HMvQT89r' +
'zBqhT51vtVgxhqiBwIEdZFmaARobpjAK0oZ1hQ2uD1FXIruo6ldvxxRg5deH4ctU4h5TI+ngRC24T2VwbDBHQAtEGl/tWJEe09Yc' +
'EdPkO1EyUir5fY/RHQtP6C+VLzSVKbgkkIClPv1l0utqOIF89xwBBQQfYCnplx2AAXxD/zLt6BsBa6kfHlNSCL0wv0A0kLIQ1lA/' +
'TIuOWJzaEpwpU6K6fUs0LiVfUf+tP5roVirpy6orxGhFCiZ7JwPi6cHJZ4f7Ryd9hNgKVvDJ4ObrieqW4khBZ8JRfSvNk0ClHEKu' +
'VDeCiStgSTLGTSN2J0JD/pq2LEtKXdCdGD3vza8pJqDabV+kg7yGnunsOlWypufX3az2VmUl0kfsnsX7pfjPfHH4rrOkJleO6laZ' +
'xGhjSXS1B5uF/Deyljl7JWrK47gJQy8TD1IQlzeBqq2O/Y5WNPgozTXLcVlX71vcNWrHVodphuAmEBwvUrAB3/y1vAdvfpcEEdei' +
'hZpE+TvEK1Hq6zxUkjFBO6is2FML+67qK1a5T2iFPo7Ch5RyIUhD8eLkEJj1NIG4DRb/9iGu9aKCWKDV0rtkOfo+r3ho7UUij0Dt' +
'W+y1kzV4Dr3UdFKuqaaWNk1S7yzK5GYktumUKmyolUul1PtaWnUrxdIb2RpXLa0qzYc1trpzVtOpVvkUaXlLnkL9t700lXOwLG1V' +
'ubBf1Wvuji6TnFAf1l2leVISCypuIwFYxI7JGF6WGmrL9JnJivf2AIoSjgAmdiGK4sMP6/AGcx5rGAKSW3QQfEhfA4+hskD6MSEH' +
'jK8G61tPyCtD85tuJ6UDDBBm+Esrq+WUo7K65ebN1Kt3925NT5oVxxHL16PkTXIYvmqVDoP7f323ORpJuT3L6wQaVNKG9g6JODtg' +
'FHh3LhjIZ0caA2QDMNA4zX+iED0aMD3NoiSIpjwmAE9WRvCABVfEgiQQMBYRZB9RP02NIVJW8SJLA6hUxhIxpcpqVaSXFwkEk8Qz' +
'QoCg2pPybrt6qs7Qt9nYGvcsGwN4Av3p4IOsU2S/Njw4esGx6j5rmL2EuhRrKzQsE4Pbc2j65bm4ftVqMf03mDIt+6B+XjkLH8FR' +
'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'
, 'base64');
const VS_GZ = Buffer.from(
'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' +
'zOsiOYIF9V1c3NU9vKOMhO9v3vkkeK/1BM1ebzZFclzMy6erL+P+jQJJNfhCWh+j+h1eJ3Y+o/707UTpkto0vKET9aTtqtL6C1Mm' +
'b0PeVOkdWrkc68MHK7FhEZeHruD8/xrnVbaQoOZayCtBjbwvPnyggTd9q2C8Dnl2u6Bz8fG0ypuJ37/cKLf6ZfLM9j38tJ4bF56p' +
'hEUYgC/8anZtO+HMpuEUbjuZXU0G2Fl6iv7wLupNU+Gfcv29cG7CIcZ/+XppOH1LipwU+dT2mXGLHeUm0vgpQ28sQ3zHcHDi5JjE' +
'3z35ll0rqV3oQsv/q/Ma1FoT1kKwwgM3ccUdWJIUP7diAZ0G6VrWl1hlu9LuLZJjbD0k+Q413MP9tgBhKwpPQF4iJm0eEzRvVSoY' +
'ZWEhcDhfvVngxxRU24825Toj8gsTQ6g3ubpRjgOougHjHsMS3CPRmBRo2kiofxMaxJo3fTtSYzcLoTns/zAr+M/UjmChJvbtfZyv' +
'X+5v59QOPeX3DH53ih2zLbqMV7++3N8ulF5kvo0iRO63RbKwfdhBvKmBjKL/8+A+iSJyNcNuVKGgfe/1G3/ivMgnmYO/XP49qwnE' +
'TADY+HRYJPZJDRXgZZPpNfQ7o+707YRY8fmwkDdVAwdqUxiCaN4nJjsnwpQCFp8OJD4fVBLE8qnUhKgeBRx0R83ohVmDf1oHy2O9' +
'an4jT7FL+kghg4oT/PVNvPq11tKxEEX+8W+3QgEDi6ksp1Nmdpe86Sgm2hm2z5sZtrU822e7xJq11WFoKTVCCUCVpS5SLci5Wz4u' +
'QtBard3yLLKdA16qABNFIun7YbY/Lq4ix7GuZmDLwP47uzqcrDfxn9Z38T4lRbwv5kWSp7VtBkbKy216u19cAWt1kqMAgqPfxEUC' +
'r2ZxtcyOx2zXIbYc/N/V51DOPEPFF0VvFeKxzLH9h57u/MlE9vJLcgJdHjC+2/j8c7xLMIV5tzzPA1xqz6bWm/viDjkjshtRfkTm' +
'shOriFMrEy+z3ipGFNMqzRJF1muGxW4JtgkMAtb8bvko1v3Ypzf1NqNlf2Cn7Jb9lopyt3HfzvdQkqT+eO7iLTIjfPzrEZCrCZSN' +
'On7819U9MDVn+TI91umH2J80K1rp///Qu791WBz6Qq+W+Wu4b57tn7rMd+l6vU2My1y3i7pcuuqL09or5+WClKd/WGX7MqdeZTR4' +
'zLabqxc8vPG5wlTQk1sJXGnuuHdaJ5NmeVaZqNZme3+8x7cGPsLEiquQgCKY7pJ4/XqzWfzl9i4rjjeBT2CkN15IbuEruaEOJ0iz' +
'cBMxglUob3yflLzlNyHEKdJ1kt9wTpbx8SbgpEjyQ7I/3nBGdvGt7AK4G25CRpDZ4YZSqB8A8w3HAPMP/xW4m4j99k7M2/sPH0JF' +
'nVgVi7fTikMAqphUfA8+67AoWmnPc/nAOltE+z0AznGqflUiVXpVkFVxSXkTk+3exfL/JBEbjaN583UWVb/FYw2YQT0MbCgw0WzU' +
'7qe61SdUUhnp7+gtsdhbIaD1PSm8GwUSkO4nf8E1d6qhqPspZYFNZy6FuixT7gZeaHvcc0vKA+skvP2bbZbl1yeko302tebV/6wD' +
'fH0iqSLZf/xrnkLZvaRI9neYeQxOonj/EMsCeyl8PbuJ2oHqPVoe/pjuk+sTWcZFQu7ISvpzdG/YSvhuNE/YaX43tR0XL4Q/KSdw' +
'wCf4N05JnePnPIcoaR0VEU68u+m17bN5CvVjJ8Q6L8q+nHCeTu+mNgt6nJNyXQqH3nlS+zXhIDlDP4IgSzk8U9vqi0s+m+FlLg9/' +
'jLe7eo7WaV7NEzzI8bQ4zdZpjiNmxDqWD1LOmWp1rNBhJYek2lwNt6wQUfHp2sVplWZC70Tg+KpmrfhlNUbHq16a55HjiRzPBtdt' +
'x3AYDsdlhhfsN15wvJjbzIPXyxmxktPiqFgy8WSKL2gKs2kl58XxrKRz4kl3hktpeAnIR6jatR69fWMX72u4p1h+JDmR5Nzh0O78' +
'NlrjAylyhMI0x/MMICae7imv11vP1TMPrvYJN1+rrdPvknj9S55U33Ohfc+jlmHrzQfTYuzK61p3fFqIFeeG04Kc5m75O2DTYnDp' +
'cTEA9AXki3fv5lhMj70n7+QOBHVnAbYV+e/JOyAyDp335B2couz9+/Y6XeZy91PWa7+EqQbs+9Oib6GdZsv8Xfr+nfMevi151exa' +
'HKTvoaASzEDdSrYoGxinoyGM3sCLarzleJ8dzuSY3+9/Nb5uPDNK7oQXvu5K4OL8eKNeqO2NvcmcO1WH5Z3mjOuvw3i7oX55q98Z' +
'86p16XT2q3z4OOm9X6+8WQjL3vWnxcWf/2nOwuph4S989ot7mdW9wKMRfNJhcfJyFa/S+BOESePF+58uSqov0YXnuGTVQX50Q5Bw' +
'TuaBj4IE6laDHAGJEsIhPMc/i/iQg3QuEB3qAr9cXFyyRZWOy3KpwvryYLVQF9fIJWut6mvuVp9oAE+ALyt6en8z/HhEf8GI/rRV' +
'/C3E3fe1+vYI65gsYcL2o3Xdx6kdMPkiCWZBcVm/EwqF1X21n6Q6qOmroqemZKvO3LXOTCENRZybR0qvtWY7tcuLBUiwqfbKi/3O' +
'c57SbZ9ujCkuWsy8nKTqLuSR3Gn9mafybh6Ukxloa7cT7ewaEAxUxOIGjISpTUO5xk2TGzbnbvSGMuvpejbQtb5Q83NxjLdteStq' +
'XcX5ugCpRX3iAQjvPXnnkJATFFse8QAIDbIMQ53zUvUxLm5doImu20INbwu2jWhQiSCruFvUhygeAvI05SDDg4+LSIhcMQyN2RCi' +
'/ZRN0+ejPpriNH80aB3FaQY3FvNb3LVOPtYm0eCyNowx9J53rEYtpGdckmzYbBkaPZyEghpiJ+iV9eqwaWNZvb3Ls2ynKosHg9iT' +
'z8UhswGoo52aAs7wcrRPq9QtOnfteSW9cV84zaPyNw/lpqh9NI3TXftlo9dZPY4vBt92612z8HlLvzuM3TU5DAVUVUK9oV1Ou2vE' +
'Rt8CdUhFBZQxNhFBu/Bhy4VtigFqtSxL4XPIjih7IEPZZ2DJgs1F5gEjnvgbTjgoi5BMDDL7jMYXdjVSgRK6K16h6z/VIRQ+1S+U' +
'Oh1TP+ZL+SXbLTXpS1Z56Ro3ytF0c123aG10EDMuanMD0JKwTLimByrtqastaObjNd3NaaUlQmsGrWXbxhbdr45Ut21ui1RTtpVL' +
'FdMGNTFsqKzHtnLSvMegHB4QuSzsVAOGFIGgfCjmt01A08kGTGFc5zRsd84NJ3vs/B8hyJyD4npu2F664GLPL/RIQYdQCnG8lPIM' +
'GrGHVsoZHxmXIuWKLNc/M6OwwbpvNKwEzdA2E5W3a7t6qcGabzYfkI/Kk8ETnXEpQL/ElZ+grqtts/s1zqQwJ2J4UuMLwjPPn2SR' +
'nckjUKGADuk/2RQDu4CTM2iijgt94T+UPdkWgw492SHDDvFf6o7f99qC9zHJS8n7KMIQJM+yDXlM9992hiT67Y8Kppplm4aAlqjU' +
'LNuMii9MbT8022WlGfM4BWBXW/dXrnuiaaWtl+ZmynEHNUzDLJ0+PnNL3fFuHpLHZ55dFpltewjENH/40AamKR+nurVVEQQfiEip' +
'M+ltxMs22lv/5j7drtP9bfPFQ+SaFOntftxrb75yjPJm20KNWSghtcdnNJhMiJVnj4UaZVGa3D1jfKIFOCDCmH8FlzzPYcbL46uF' +
'83z1Fdzt+arSZdLNtYj/wYPM8il17WC2mgY2nXwNIakqMUh7Mu0S16az1eRrO2AvSvOXsajGcDYQhIJlr4KVNN/EzJ+tptePUGr9' +
'GYy1tEejWT69voMI7TN4NMyB9St+l99qkED1MkYpztDapLHMHoHqS947hKzOKg4vQlEBn3SZYpH33NCbY5c+kRmFAljt/uZ+R4/U' +
'sON+n+xXyfXJISdKzuO8nVrGda8YcWCfajpfqHpwtMcBuuKGnviwz1q3/0+Lk/P89NXiRJ+fZgvGzXospNedId0HSja7zihFCGQP' +
'XNPeq123KScbbceHZX8ogM5c3YVXgOIBfvfKb3I+L86zZbZ8PtYr+oXBW3c+d9u2uKOecTt0OTnJPz3WF4htXDMr7zHObtXytRJ/' +
'yb2rMcqE0CYG9+oSEYCKAwxrLjZ5JFdcu+uSh7iVL+Ml/iq8an+mU5tCL8KDCf8G+C839hL77lpWAxt0ujl+1a/R7ebJ08w3nHap' +
'cvG4eVeFgFhpz9uCyveawsHtDbSqKSTvAhK9V8ZqShjh/qi5cblcX45pbqqzPusQGdqwyjH1qXD/Ptluz0O2SuA9VRFGe0WGJD7F' +
'8xGN8XyUO2lPWE7YPmh42wOBvcG9g02LnvCZ7rjRHSpzBtTZbGwgapZO0Z9AkJSvLxQlGxoQbbN0MvVEFyI2JZvOzU3F3Rr+g0s9' +
'mN9mucktfgmmoQ76gafKFaxwc4+hEx0DgVAXEgJ/EAp0fazG66E7KxJt4ToOwAIquFaxn/CSAGH9zq8RFeNNVO/4CFjPcOSwFR+s' +
'goescdJ93+PgMBgePQ667hsI27nbJaebA0neMgWEmO2P0g1t3ibXFm7ApXUSMMNpR7PcWpE2Vl0ddsXTnrCdt0VR4I1zjlz0QAOP' +
'Y3heBTLm+6bwGa/Pf9bt1Gt7+fxRwb6ux50Lt0U5Wrdj/+sTR3885/EuXTfW6vhFOmqJdr0svfWFS6sMorLJ1UiczNAAtOGOG1SH' +
'a1f6G7jJset/pmnsCLx+Ex8bmguSE2/jQ5tDltLZCbWqqQKMGzYPu7b4EZ82FboGDKfHppBeSxdRMec+40NpODP13TVJab4ePUsB' +
'TpI/mWpYr6drQmOmyRk1TUIhYcPTpDScmfpWp+nZ1Pr+HnIkkMIMivxIZPaNlRTH/B7TUg/5x387QF4/0D1g+dDrPSTzf/ybVXz8' +
'N0isyPKJDZvtdxLNnVnshK1xeFCoIIOMmni7jU9WnhySY5ojyDvZJVBa6H/8b/8FVJFdjLXuinR32CbAyPTn+7hIsGENmUceELz/' +
'ISniHGHjyfZ+G+d2i14AMuTWeXa4Llbk4ZE83FVv/+68eLhDe8KCD21xd549ID7YI9ZxIVcDsVJinVBPKnu9S7fb4jreHWrnObr9' +
'OpxMfT70fsHgkHJIJRoFdDWhpy3C2n0q5UX6LJw+PJK78/zhbhrvDtNr250Jz1w6DWbonTvcgZiZ2tGkHenCa6v7XQ45oKVKXH94' +
'cO96ks4OOdMnz1JlljvQ0cMjOdP52TFbd41xbLbxTphihQIP2SyoYiMAs+tpAupEF6WGyI0fJhyB+4gAE3x60023u8J0FywAPe4u' +
'M4Z3YRiaxTv23ax0h66qjKw4T/bxVZdv1AlavtGVLXWdwaX7AJoKr6zcaoWVml77OPcvirH23TjyTTcOOm7s8Ytu3BscLFb2Ic8O' +
'hkWLExLIj9NmBH6HPsEfrmdcDcXKXmbH5ocfaLWmTgvoiFJvlk7FX4HqRjeRdw1hoeUQqXaFMJbwIVxWNSHlgWb8vKGEYzN//Dz/' +
'Zp6NTkU79MbPuNslMdRJdtuTfG0zPkuFQ84YA0mR9KNKg7tpfC2jXgjUsysH3FReR52ixhdQnWUt1KZ26dg3U+FSH2rzSixlDuyr' +
'8isgm3hbGf/aJdGoS4TUlrcoH933gDtFORc1z5kr/Cpib5NB7lsp98RubtNqCBB8cVv7baStCJPnVJ6SLujrdGZ7k2cR7Mjls17b' +
'1Ks2ZK/ai51oUt5ce3uGFVpOf51GUYtUQiG0XdpKULEscIQNjtWInDWtKIzrx/KEFiEHjcvcCXGZs8nsuhxrJMc6B7eP8s5nXDwW' +
'o9VjcflAV186jDJneTXpY7qCuCBwGUIO3VVzbDIlq38bxCHTmUzDw0ExqNoadmyEXRWglfVRxL/e53FjfTiBskBI2CWwUfq35ZDr' +
'V1+Zi4KIhbj4qe91KAJeQDnrUgSaOKgHAWSobmHY5KqPhLZP+qF6aVstRA6fskUzXoH3DtunL9rBjQ8UVWN2vL4n8g1nfapdbHom' +
'r9obaGTogbvt05chcKPnBvVOpTxorhIeVA/lhB6RH5oQ3N27VvMe4Yb6zO+6R1CvxAjvQAMSTgxLNgirwVAuBkNZi3Cubh4p/YrF' +
'zardRmsZKh1rTY2yTSYOEApToXBbQaVjcLl4Qr5R7vjO5qqjE4lkIVATqe6Cu4RGPkKgDT2UCLZawAJ43Y4I5q4HfI1s8VqzMjOg' +
'1W5Q5EAKdF5tSWg2VdKG14uCS7GLP1ivDBphXLa7Gm9e2o7CGJBOqR2U25k4afzm9Dt+JinRodUrEjcwiIfek+HFyHvVOdSnqLpe' +
'B4Nll+o5rDPiBuhyMABsh7KJfLJrm7oQp3EAltJ4QkhcxyCOA8UQDe2Vu5hqJHYIIsQUxatjungHosLGQuzvR6jWeNG79H37vrq2' +
'QLlDQqcighuRD9qleo/MCNV20xbPup4eOP5WpYDvhmXQQGtI9CO1Fm8a0ph7+915CdqtfaIfoMb7/tap4DEOZahAzfM0lriucNyD' +
'Es4JoF7QoN+k2lUYm/sSrg41FYIOtYrFztrxxo1jDvwZIjMKAuX9g+npZza2n74dYiXyq66MYFCoVqWWQeoV+y3XiOGI3G20bSF8' +
'nn4NX/B8btoWUIQ4vLIDKK3sG0onY2VpqWz7tbLtE69LwaL+UzxUiuVg12bMIxI9iL0pHPLYdQk/AG6+q4p7kasv+WblbgL4a+mG' +
'oTjmRxsnTuAv2e692Sir7MkytU6YOgxtnUjYOuSaqjalr/h3wTkNiSUj1tZDtoV88E5PoOc9/zQto73H1vYEN5oTn8sV6LOOAYS8' +
'doq0lv/T/YGj9ZaucdVmBzPMTG2zmM5epreIAFi6+hX8Z6oj3Idv1uvyT3sBYwZ0D/Y0+qurHkIYOb788ii/5Msry59dfD+wwe+E' +
'f/qS77ytlyiEuU2SiM5Q4PCa5ZU1rXuGW7u1FFq6Z0H3o4/P/8GJci+4s1dbfMI89Abu3C7yOzScejSDg6m/ZjEW1j2WWtDy5816' +
'5If7xfX1EcQSOsGgXninT852p9d0friftO38cB2uo+hqhOe3VBO0L9AGFxyU6GOzw/2UVdYKC+aH+6l82RGco4HOh231+NINkqpX' +
'4zgvk1zjw05v97i/Af1Y7KNbUVSrJFXgCnY6ztfimONsNqtQnG1c8b4/rIGIt8fFw+OzgFjLu4UwUGrtwq2Vi2BSe16rpIx0unyc' +
'iSVAlo9zjyzvKo0CysCLyzFPQ9kjf7vYnoNEcKaS9k5lIeHRy90spwJNTrmsr0yBKUX2KXUSTCNANxTqRJeNYDCgAh/ZNfdhmbOJ' +
'jF25weR31w+PM8qdyWQeOM+VxfBwXpR2KipATkU93H5h6e/Yi2qh3VSL73k3pFeFcfAeyT2E42E+eWiRuT2ce6y1/lTDL+uKI70p' +
'kQ/nfsNi2OedrpJmQISpDm9KK8eYyHertefSiyg3WATaxx4qvSFd8018ZbjU9ZVrhYszwDCF6/BI0ZwNl8o4onpp1HNpy1ISo+t3' +
'0ms++o7wbFmjDUxcADzW+WYm127t9HQC6doVX3c1s13bkow+irCM409m1+nX9IVQbm+cSSPudKoja2JGfRa666uOmGUPaHNgydU+' +
'gQCAskNr7xKhytsYuvCzeMmoj5s6l3EicJm5BueYy03NnuYT6/vmslUS7zWfL7wu1+HrK/CW1Oulw+nbM59jBZqeIuhifmBnjNNl' +
'sxxCVgNajeJEpr5qyVq624D6qjuZe7N8Kne7mbafgryntjvLQSNybf4p7slltvwPCxXzYwPMr0NQxDRmyQUROOqrTwO3MqFfWk1M' +
'sSlW2XkOZR1d0ajd5mke6/pZW7RjfJymztzhR2dKQE1t0ofgV9yInqMxe4y0st3aMAi7B1Z/a15no6jdZvxst+gDgpDAbRlnqsQd' +
'9UisfqSga7BsxBPR8DM9kb569FhfvU8wGc8UCiXr6Crx3Mj1unZRpTvqeVqHDp8MX1RtvV0XDT9RELnKM7myv0DvDkVNEu9eqrIG' +
'KJNtr8uV6RqVv2jFL1gaIVN89Yx2xL1DFszrmhwwSoHpcLl2sVKMQ7ZB63ouIbJ/j75n7b4/DY43MIeaAd6cvEZR5caty7yuhzpb' +
'Y4aVcEwx6nByZbhMLiS4LCB61SbqUPWqXis9Lo7bpu7uhJruzsdFirV1Tiv/qCNwAgEjVfCpoYxRZqByEJ1I085RACROqKq/lUaj' +
'qvgyBiRUfKHjsxqgdfUlpNkGRrsiCJ96pWrMRETawPWFPHZZ5LcBVGakINqoLJyoJuymMmEFUhCCtjc2C70JsR7jB1VU+ML9wzsD' +
'ooDn8ml4ZdL2RsUCN5AC2bRUN+eKA9Bkq3aGWcZhTZXeTXFHFxpQOnuMH8hpxjj89OCX1pvpSoZXEnwo96nw0qsvHc9xndUF4pZ3' +
'Bhd4vdxrR4Xm7VNOy68h7COhEs7Z8WERhU1b7k8C/xJ5YBIGDq+RLk2zs3amxUdhD4nFPNEclBEq5cGkdk4iPrbKNgAUYDCpicuP' +
'qMKnk2mgCEkkUWLCbh4VpkrXpaBroQT1D7AEBD4XjsvaeVQDFcPahehrz0alxRFNpoH6/RbF4lqJtfHJlDnd30ctWscBf4uCFE3X' +
'0bwowGIozvhH0EqGF0fL865nBl9jz9iWmzpg5dnQdHe/PNvwt/Wuvkt9qCZ7f6THTPme6yXBDEsifWEH/k0TvT3KhHZ1oaqxC1BK' +
'wk7Wg+k1A0lO+QTuP6c3PbGEfqhKnfRRhU0B5Mol8r6OGkxQr+/x1I5kSACk0qUDoh5hAZk/bUSdr9WA4Ij5eoxGpyBESSlre8N9' +
'Y1dscIl7Xd0wKqu+F6HrGzaUUAHwek9zwVdQ7z48gR3WYAIwV1BlojxwRumiyTYpjmmNUtFA/5QroH+AXhLFuncdQiOAdoWTq+68' +
'gdD/5C5czT9KPVMP/uQKyhEYrw8uv94UNi4rJenVKgaCxqOD3201wy+99E3+kYFIUtQSzvx/xn1pF/pg46+iq8tGMJcj6LHmuqE3' +
'yJRo+FDmzKAO+ZOpRPdzjHlu3LV/RWyXd1gNtaoF6cnC94w3CSftaLDNQOGolS0B+HS9CaGK9ci4TxhYj+NUqmUSr+4aLmgW09hj' +
'VwBhrkD9VWKoBqZvLuoo4ZurAW+z3KH9Vri3OLFFBR5zFTzxI7GKM1uUY6l1TNuVaOPI69xWmTezuQzQxsviWo/U4lsLJx2QTlby' +
'YA8xYbN5QIoza3Jgs5l6+AJPdQ/RgKS4Fj5DM5Gb4tVn4NZnX7HnORuOllzqt5cLIpzlbNpEhB+nQodmcBIWru2Pcttr7GArZ6nl' +
'MQzZY76SPNGX5OKEHd4r31PEBjMllejnn+7/xXdZUpWHF/l//Rq4ZlAU6rNOGBpOqxkm4dgnkDXERMC13oADkDxf0sAJqZI3UTWN' +
'qJbkN+9tHPjavoqNmePELL7qFDiysycHLTpTB5in+JnpmDDFl5uNv/Hp1UiYheuqN5AuZOmSxqLtF7CE9Sww2AtAWESTTxmYDIM/' +
'YWDN/U7f6TAYS119qwsk8EnxKgi8hzvBnBrxcC4JiUvFlzNilyuwiEDTRxppGZ+MTtQshgMCnWoAUw1qgjct4LvMX/nrWIH0DgF5' +
'ZTEDoU4IF0XkTcr8JgOMF8C9UPJAwSg1HR/Gzh0xt4FXhrCJrTkubFd2e53O2OR33vv+JE2YHgeSNPnnS9LkxHU+JUkzj9P9eZUe' +
'zy2EGhuGqKnANPxuG7C18RA1VmHUmASpBfVEqx6mDpAaq1FqDGFqTMGpMVfFqbF6EVgG0lo8/9wIkh9jyIvBLB+ZpCKaeTAkxJf6' +
'fTDZTiVmjNtL3FSROZhzoKkb5bDK7A49M8Eyt6VUacxCU5dho8VY39bwyozv86yVPkypFpEJLs4vH5de7prSy8NJBw5ohCvNlB8e' +
'yPxwLQWcRnoKeCBTwHm93X9aotxnAwGVLA5i+H4XCIiZmj0NedJZrKbCNLBRqVHS/TGPBlOjBrtgnAR9qK2L2G+MsWh/5pW3MmQq' +
'+LOSdY8x29ygvJza/JOACf64qZ2zknGe+bAbP3mCZ6xM9xrqqFdneYx3h6bK4mtCpMR8l9CxgLk0BuiYYq2r0DGvv0SJy+VOHxqJ' +
'7MAaHmPaR61dMhckNQFTCCVqKgnqEis/V+RbImSMg+fdVv3Mds1GPUWX86iEyPw0j0jeiLnkp5ly8IJvfAC9KbxHzFP0gGa9W8hw' +
'N2RyuSBHOWVOfDXpT5CNHOTSgAxZzzO/QMXUhzezWzjPd1/x5ztlwOKd7U5scZpd7+YU3lNNKtQ/pbsTU4GhE/2qVux2d1JdBrMd' +
'uM9U80PrzvEb3TWjCL/1wE1lvJE5qMhGPQ6UMUucmgG6uLE4wQXZuDNvKLitLW2OpMTKlHjE1CJoZBlf5nfBmfKVZOu2zu+N1/l9' +
'6c8Uj+uSClfTo/b3Yg36dv+GBjGz/Q4ZQdGh6tZyQmd4GniFgkSbl+UbKGE2G1KQO9iHx3byZIxx8es5xUIDhWon5cvFOx2nFAWC' +
'g4e0SU2pVx2mjnBBIqoJrMHyOIDgqQSQQ/v3pqyvqF9SNr/ZfNmgBOhx9te7HGb4AYYbyQxYOCldFlMKsKj6R9TnmK3KM0hvfgW4' +
'JMJxVG7D1eIk+vqaTGs+E6WngNVRPCJTDnq7sqMZm0x9U1/NGAtjQ6NyZ3wy5ZeEPATwQ67QVkgC8R8y4OGTqy/XUbICC9p2R/l/' +
'uPQHGBPfwtr/I/IemOL/oQ4Ev73RGLlDfJut+wmdqgxDTAIUCotHrMMj/sU6JKCi5GwftouUWNvHxeER0gK3D1ssz0Cs7XmBEwhH' +
'hNRmo1EjFZrucJpvBcnTtsRZk63w94pfbDDDg4YuCQLV2Gjfg1fdu0xS8ziMd3Wtk1SNscDkY3hh/Rj9O+DhVLUMGTmcZr2XSyVO' +
'NuNMeRpdzZPjaLS4zAcwOqxbxWX6FIJDWWm7XCM10FYfuLFZ6I30Ujfop4witeMeEeH9EVThgVsnizl9Dv/9aiH+O1uwTiFvKAXl' +
'dZJoj11jM7jr9FATN6mI886FJq6S0kyhfyHqKW5WcE36qJAWFOJp+kZXss+mzzxibU+Lsv9rHPFMpnXP8ddkulHUXhQ0Z7aoH6oW' +
'npup3NtkUNTzZhuZUFN3UPNVbeHDYrOIwKYkMiY3mzD2PZExievEqFrXriAtGMQw8c/xmNNFwhWVGEQTRJqPJ+HyJIyxk4Wrq90I' +
'4r+HeL9vbRSeHigIqtG9XMWrNC6TKaQRB5AQiF2uHX5laul5JdIGGjJOqeMZG4ZVl26rx2dT6zbN401sAS92ur27T44xUF+Xq+S2' +
'tLmJdSv2n84omuh4AHpSf4vesCy7PQEF2u157jY8O3AiJLfni8kJbk/gLzL2OMNbjSAdoO6okTMH7sOd9n1CPMFG3CoY90S+1mF9' +
'JxcfNRxzp1Fvo9lhfSfuwYkgesoLcRl22n4hLs5gxJ7UadDVqT/Q6UXsEvCemTb7rQ3h9jQXD8JCAs3x7RvL3fXtajSIoGiFb/Q2' +
'8JZjITQ6FlxTxvtn9Sz44DdQ4zAuI6YmahDGG3YtdBoZDcBTBRWXVgDeq8pAQbu8MuTTOYP4AvgUajrHkFCX8NEB4dt4G5/OXVxa' +
'CIBKxniN6yQZxkrOrPEQ0zIVMCIUajZVyddPZI9oD6Yib2BkbrusD4Q7hKcX4DfllcMmE9e4esV1qQDrvQawnkrA1dTXuinYQolc' +
'cdXf2Ho3nDo8uLoEWR8XjMQtaH1cMAyDx2fxZ6sSEh4NqvPcDK4XnYvG3DP2Qb2qRegZh+HXLf5+KPu2Th08lZZCLcfDx7AFiMdk' +
'1WRSIg88zWtWvzv5p+iODrIQXAqGDjwNDc1RY4udjZeMkTL5fbovemjGScXac0liHiupBAXkLewkRPQrMlpJKhVONKq6f1y8sxmB' +
'dmDkgJfLpsEgF12FhC6xqpP6NndT6PZd+p5Q8Ae5rkfd9RWBdDf24QP8h3eCuWTj1iqllxJplbK54uxVso9phV+q/YCed8GWDiGW' +
'UAYQRu3oRmnKhFf8EtpO8RjoUNdyrBrg1aF9njUjCBE5deMqxqA0y/c2PvQsoItEYa4aZvcM/TlVQXmuB/ChYXYWzWHtjQyyz1XG' +
'04j4T48ER2okhgw8cBE/aKvvmMf7YhsfEzV7Yl7yFefZEU7V0KK2FsN9lzdT2LF6ZEj8kGgXQkGELE+uO0x3J1TyB4XGhR+BJ74D' +
'IiLtdFSSyDZd5nHeoXwN1E+p6elETnIkvJ9uFVcVHB/Zr9+WTJwxS1wEdbHESwIEfwWxF1ME8Lkbf+niMS9xY3E2jDmATlHQ+0t/' +
'qcLA0MF1l2w3C+c5/vcrV/y3CWU/u4uKcdCbYZMmUl3xjTe9Q8J0d8qSLg6ri0vgZJ6+Fh4i6/e/t05foU8hnFirbH9M9/eJ7i1a' +
'3rkLqaAxtRYUDsmlEyUBu/02ypl8p5SXrxnYRB80mEzLdrJy6OS93qGe5xa27yaKLZPi7M4ktnq+vBOBBYdGZHnnNjxRo1L/aQCU' +
'UGZXtyxPpNxRrCdWkc3+1lEwnps4BtDBdEHisORxN+R5cU9lJu/OG5aRKEhpG0ob9rwn85naEfvM6dB6wYv2Y/l/l3ToUVye5Xr5' +
'VK5KZsrtezIlpzp3ho6VyhsDdt0AUYGkKGALQzZ3OMFIi65KeBhDp4otp2xijQ0MUvOZvnG11RKcuS965VA6Ze+N3zNoB3PqgFLQ' +
'mZSNVd5X6xb125wyAmzjlFRcxNU5qpxROm1sl13xIB6zDfXb7LCfwA0bdvIZhy1m4MsWWuh3CaWIeSP6bn0xfdHSDYPox/PLkJsh' +
'm9mOP92UEelr8W89tAmcM5jp4mrfu/RyMzJAjTWUWhnl/ZVBZEmJdrtBdWmX3e+PcbrvJuf+ZG7uOu6dxL8Wi3fvQN+zobo4GoUu' +
'/AE8VQwP+VCCF/4IoBEUGQc1zGbR+5btiP21y4k33w02EzXA5TqrjtD3Xe9TuWiGBacqNETro/wcvN7DvIl1FteICUDxqzyCEL+H' +
'SvwqE3BR9TiXHM6SRqnljYJTrcJxjQtMLi6vbuK2anOz+mTLtxUoFz4luK4heRPmuOFIHauLdJ72ln1xeZM+XS+A1SF3a1K7Dhr5' +
'S9jY49vScuEs9jYepqh4G/lXsvFcz8GEI3+59GOZ1JJ4oQq4MgQiAGvOQ7FOvb74+mU0h7oyZ6YnDxswpVDh42u5WtpaC6XtvcNd' +
'pM+oQ6xN6Zz2Z7bPpxu3QbdUGWHUVxjHNm4jUB54840rM1jNmkP5Xt6lv/NMKTYRG/+RbkAXaiQcbLCC4+bszljrhIfH6ZPQKb0w' +
'Zb8T9iWYZmkg90nXAPzyKuAXcMwm4YYL4FeNVKtAAmp5SHQLOiEN2eqq3TLqb9m3S+7T27ujXkSrpzRfk37m714ry/P0YllcK5bl' +
'fq5aWYb3vTz88ZzHu3StiriyToDMzNVrT+pXBAoTm+Qr9hDg4FDmulfGayKFSU1iyJCgeeUkejpvcz8NhXcVc1Zdb3TSKmUlurhM' +
'pA36MtaUrGMnUlZchOnMDiQVh4YMZaoyf3giQ1lvPFi2amTVKhn8kiDEEctzqIIVHQMkGJM1rfqKg57yVZ7ajugHqONdbJ+o9/V6' +
'OOS8BjZeO9CBkesvy5cciiQe6au8VCVxWlaVcQt1okZtC+peXJ+uf083qjbNYsPGsUVUp0wPg4uVnscTE9u4XgEDSLMwW9h6rMk/' +
'mA5CDjTuZh39b/DTObEbe6sxUuXxxMjjmelFGAarQvVN8uOJzaWsemyq4dW5AM6Z82CrNr4HjWSu1NOJUqvp/1Oy3Z6l0tmG5UUV' +
'xB9YSaOQMBqqRzXwQmRMHwjrdIBOqsF/D4O4VlIwAN1RUfYFzZDXrAFrL9n6MD5RPZApZ76dwr05MSxGgXB05ooKFCEUoOCOrk7y' +
'GuxQ57p6ExRJsyavzGTq9uGxO/ifB5bl5gRUlxzID2w+nJQ9pIgCbc3mzJsqJ5sjFyefd56Z8Uu1UZX3lvpl4nBXTVcFxaNeGPKK' +
'MDcyEuaaL/MqDoTAsJbrDALz9u0LTi9EJhvROYP8+mLlhd01HRrK/ecHdjVLOjZbzOhkSh1VYRiOA/dtm3fx/f6YrHsTLlz6BOyD' +
'yxslp1xJShx6o2qMMF9h9HVWTsicWpJxAimwQJeiriNz3REnKlHPXf2pIjCadBYjEddcUO623nB7a2JzEwNSpF77KeT19VSNS1xX' +
'wlZeXxi8rzLXNj0q/GAzJSSJmsDka5t5ZpG7TY8vDC+FTa5upDwA9wjxVaac9uK7tkV+p1+V2IXvhMD+N0wrvLkkOhh0hdGClpOz' +
'j3TPcYdDaE8lFC65HCXcXWcUbrSVOmFpXWkNv0/2q6SMxqJCKTeHkFQc18ZkAK443hFIHycJEBS0PO+e39VwLPsxl94QA+FfNJky' +
'BaXaUFS8Bv8xEwjaCrUaEsi2FytxDGh1G6/SuiJbCSirkxEBn+a61XR9k+S3Wm6CYsMHSpmmCjXYvtJTrf+wpN2say31XBoq0rIs' +
'pMR77vrJWMbB3FKDOlQ6EP8/9t6t120kWxN8z18ReQynRCnEzZvupg2X05lOdGVmte1zduUYRiFEUhJtiVSS1N5Spt2Y8zLofuqH' +
'GUy/NDDI08AUcjD1MoV5mdf9T+qXDNaKCDJ4k7SdddBA42ShvCkyGIx7rFjrW99yBKNJI285lzmqmnPOas8fTpseCg6a/vBTWUPO' +
'mG45fxaisHF9XMc7t8nb2RZ01mDfapNJAb4zyokyzlL+8gllDtbxDllETPO8MFqyw1rLydK719em+DFHB9qS0T2/tpxODOM+kGHJ' +
'SGTiV6udK0Bd5lgfNT3OcYe6wx///ZiFNuzmX18XMToRtMgaNW8kvyFg7321EQ3FG58rXtl4c5G8U4icKok0bDyV2NgomqxczDgJ' +
'WBYArzZLvk6YHwZRpjQsoJ0V5chmpTPffxZv4uRVFu+6Bs2j62rz2lN9RHMSnobHJq067VVEoFVbXLrhUPUaKHSihWHc0i7gGTQn' +
'NSLLtvh38jv2qe/UqBzMUpTNoTa/H0VRW+RvW41eaFijT4gIfD8H24YyWOVQm+bwVCFaBZYykF161eSxAocQK7CJaEawfJsTwyn8' +
'C5cbtg3U0/oAj8pz5YHY4MWDC7jBt0EWFLjPRkoje/wJh0JjrPAUY5GHQtwYapdL3UZxRmnAWZkqLq/haKVQRJiXs6qq5OiKccGE' +
'DbXzwGSW6QxPUJmb08teaj7DjbheYzo+RUBb8XZSyGOH9ISnEyyKWbxdpO4bOKIjemRoUViI9bF1zsfgdbxdwAcxB/AmkNjjBnYk' +
'7pJhWx4wVocPLYis03IMyd1p0VV5VLXclMQh/vTCaTxxVPPGZEhBsB/o9qfixoelqGm2Pvl0tTMHdlklL/gagmGshlWbDpvI2FSv' +
'9+nlA1w53vGFdipiWfKArUZgORdhoMIoaHPWM5gxPN1VudRj1ISK+h1pYlJG6GQePoZhOhg0mXir3m+mWRAvTrVLm6rZ1dxROWlX' +
'wVZiQwI2MZaeQjxb7P5F+FvKHfonxlla2vrOYWknKckmVBSmULFXu0VCH0vh8FLucQRgqbcXnHHwlQoHUAEXH8hNs8yoY45pPRZ6' +
'6Q3lBdOgubas8RV+zJsAtPTkW4XO4aAgtLnCoYz1a8OKTvzpYjH8NO4QRdnZb9q9hEZpYH8SMFToPRtzFhqkEzlfhIi1645TdQXg' +
'0nHDKyQL5AQYfdMYLJ2eaVGS3MqDPNwBCMBFGnWswSC5pcmxCbTdLz25xBnK8kzPvo8nwLjqUF1feps8rquJ1A3IMBvqMh5XU1ws' +
'oxSLgz4xS75iuEblq1ErBee59Vnue2Nx8LA/3ePKHl6QxUnLRbDZnOYJd+x7CeKcibskiY9GiiRu1QRxa2GMjFGn9SzU102rV9Lv' +
'OI2HIXPsOJcfREpW/FyAvt9pqCHYjhqvBw6KGE7IYAY7IdaOnMteavAh5alq2sHhp/qQDisxME3ngjg25TIFE9/z6oEa74G3LMLS' +
'l/QbjXiMXFthc3nLLm6MW9GW94s6cb4Q40ohRuMLC9GAXDWE+XVyLuZJLarZkJZo7S9v5ZKA21jBynRRInJMT9evEnWthaMLdUD3' +
'UyE4inLfsM5N29+ssShrTU6rfwuNgV3QV3MYV/FIzPn8UeVNae0ZUR4FsXgizTviScMCf9UjCQBDb9isYEpaBdHdr0noMdKN7v5b' +
'TPzgJiAMXCgDLwDv+C2JU2JbJAu2LNU4s5K0uBRGX31CQUT/+NlVjzy7+3VPWJbc/ZISPyZeEN39koTxjHA+eEqiYLHfxCmjJGFh' +
'nBI/IJv9T5QEaZYEG0Y85gdRFsC3lvvIy8I4In7Cbl+9P/6Oee+7qYcbE56t3SzcBt/Ft5SE89omFnpBh3z4QOqc9JW7FYsSMoOG' +
'CzfZp+uvDl3tiTVr4LV/4sxsjYKXbZq5DY9NfThr+MYTfTicmSUCghxyZFDLmiJ3cRPRaEEyOqWWaSFren5vYgCnIWgh68ecJFyc' +
'JBj1+Amm39XtHlZH63fK9t9inemawwEwwPOEJ/aTk+GVkO3k4BpzdnjkmtacHVqiLLHDlWn1rumLQoRw1Ais7ICxQfoFY+YLmPjm' +
'SUK6cNmVXau4C8MEeblP1zOSBlvCSBqs9pHPyI6lKfMZ2bBkxYjPxDiWJGOnmtMcnW9PazRAqhfenpc2nYVtZ4nGs1pbz1Kabzxs' +
'aj/r3g348RSVUGVmqaFqoeRRsHDfvCGcZMPJB7QjBy/EiOugU5VFdRnPDba9CQ552HTxMSjRLEeBmIwcCvNCt7RO3f8q7+4n5szW' +
'ageq6OBGwYI7IPWuy+hLU/CwOpRER5nMfNt7QUmUuNcAxVHRcZFqAXnJ/JBtcgtIdKDRkY4o/xsleRNHNQuI+I4FEUmjuolD4Z0x' +
'tE6LwS9aVXw4o8MgSmh0xH+TnoX/nOxTCfutdGoR3rLygBO9VG428Byo4nLD557opj3TjWmLCryWvPNgYQWLpcUZG4Mpm3TaR4A1' +
'c7QmZv7rwv5d9vAV0fHGWs+8h3tLcqgq1ZJD/xrV60aTexl/atr0BZgoGt+05LO/gwPMpfNX9Sc5M7W9o+dmD8cULr5zVVjSlZR2' +
'w2XXO3qPQM+utv7O9Y7eFSiJSHqweU9IdRtk1htD64PDVn/Xu0YjA1JLvFA1jpjQBiQK4Aj7O1jHTHt+nm5V/L/T7+pTICzeaSeW' +
'69PM+OfiI9qDazTTpEd78AKh1NVQiRDk2r4o9HxjDaD01cI3HurEl6ilj05zRX0UQt0m3DKQ1DzYCguZzlvvb1Ckuwko2d39mrEN' +
'Sym5YSu22W+DlJJFwlKW6roOWX4Jpq9tGN39Jc1CLyacRYP0SRJs7v66CmON4u672rPEh5HBkuzuL95+w9IZ2QQ3gQ7bLoyZ6+dP' +
'X794/vJPX/3RhaEEUbBmUOafo5nj0HQ3GzkG9cNkZlKS3rLjzKAEZC2BdAP4eE7UPtQ6H+lnhKRRfCszsSeQydCiRM3EGlElE4x1' +
'm4euEZnsgoxt0hlmYmFJHKecie2UMgHkrgMxfEdFJukuTgKRiW1AJvBlyGRgUp6JoWaixCabyNoswyRYbsIgnUFJLMjE4HkYzU0y' +
'5bmYpoB+Yi7BdhEkpZKMnXJJLKNWnaFBHTWTxX6x2EB9oCQjbNhJOROz1LBYFMcoqAAxFwaymewe3rJGpWXLRTEgNsxQBEOWLcsi' +
'P+9jrI85KmdSbhXergCuFuyVmMsmYDeyfyzMxZ5UijKptYqgHc87yN+nmSwKHymWUWlaq5qJBT4GBmcbEiOFJe83opOxaa1K/5jl' +
'kgDG06qM2WXAsnWQYP+YmIldGbNOrZNx4DsCtccbhWv+sSgm1seu1Md02hoFh8pnH+flE981L5d64lse3GLqv0k9fXl4W5z8tmGa' +
'ia0lD+0CAsC2JgNuqyLA9oj7id3fCjQZJduDe32lRmbhZ03AAkAqJP2ATbs9Pg84PGJ+Vl0z6S+D6XJ4Gfhre6DbI71GxvcXnJXU' +
'+KQgGW2Rjyt7e062ULmvRNGoPilTRsvW96D1vVrre9XW99D7ROzkYc/EmMbXfdni3XHfg1OS9rB73bdG4JVi2sa84rTrHSxx0oHU' +
'vBOvsU89rnum+SGp1gAfPjRUBrnAF/aEgWSZO/c2yMyfLw+aom4pqSbghmwOLowuD3o0D/uqfsHUfi7Onx5utjvQhWyDjPmBSmid' +
'BoHvhj3T0qeTKbdE9mwJ+0QD40HAwyGl1ute96eGNnCGlCyOypO+Y4BU9aJ4Md1B1suDnu56XX0kBStMPIWxro8VM+yBHnOhbnnQ' +
'/TBxXdfg1ci3/xlZbvbZnm1JQHZh6rFtcWw+uItDmexWMOnYWq/oW5iVMN8WRwycpeCI9cmQC+YmxANXD2GLTRi95yGvx23Rsfi3' +
'HK2V7RMzAchudeYuD7oXbxRdwue5MuHnE2Sd9EjHLTHQWsm8sAzneUDpkVqnUBakwon2scCmJOwm2LjdxbGf9bD/tYfdF31H+jUd' +
'Xd61j40nPOnAsmYv+pY14D+lg+7iUOdEMvUpsPYfdFj686GCKzafY5Hf0cjB7XYXh37W604NdcBZWg+czx7y4Qvjt55FotDB1EV8' +
'0U8NDA+fKsAfaI09F+IWHftms0ftx2CTBqUSc+FQrp38HpclyvfEhlypXAul1LFMKCViv+HobqFxKI3gE2dZuf3AXlMr25PxbNhw' +
'19JHM1tX96dKGWQVqtxRtcYSUuP9e3h44ZRx1AEHTA7VQJD3PYEVMcJOkgCbukOPA1OHqIjmiW281iJSwiqaRMVbHBFXVsNZ1HLh' +
'In2nPWKYM+zrw+aFc4QDa6y1NEn40BbxMwxDiZ9xUX+Y+rjSH+YpxFd75NZahaWMXJ5j/Ix1ohnsvj5ubAQLPQlA/PukCVap9ahW' +
'6/Gn1ho3X34W98LoJ0YJS4KQUbKLg7Cqsv6E9UAWumjDKL4FS8ekUgdLt2ZFIO+iZs6JRaEkUzXU8uNnoIhw4T/y7Om3T798+op8' +
'+Zz84ZvvXv/jy6fky+9fkWfPv7v755fffP+KJ4Mc/xCDEAq6CzBupUG0jnM1Bti0SBBlCdsSj22Zz9AYtUvi5T7yQ5/5wQzykNay' +
'lCyCLfHDNIM5B2nTTfgTi/yYbFkIv0HwSciP+4AUhi/IobtjCdts2AHyvwkSyBpsR0m4Wcckisk6TsKfwOpGIka8OIHiQvGEjQzy' +
'4GYyeJDGm6vNnpGA7LeMRHe/3sSom2HZNk6XQcIrBWWAesQkIIxs9hlDFcz3JAt32Aa5EZB58XbHojUjMdnsVyyZkW0cZXAHBhIU' +
'lpItS1B89thNkETw4O7Xva7rLTqdiiInYj7TSxa9HQuj7N+FMDxUe56QwsWRLkN183ERJJ0PH7JyuHNxgyUBHDuE9E06+Ex9PfYC' +
'FsnUUmcsfnLZv3gZHpU+zSEsMjniL8U1+qCIa0TLyPtC3S1+3sQbj0WxWkB2E5Q+ohyqxEuFgl3cEMrZPM/Qz4uU0+IVlXhfbgCP' +
'pdkmL7f0Sc4/JeDo4rcIESd+pez9Psl/CR73/EMZuASn+C15C03DHZispYP8H6Czq8bb92Hku6VhQGsG3auenCS+Mklm+dD+hyRI' +
'd2HC/kGZN3Li8eUOXcLwFOGM5Nlsfc5P5UUP5en1sf8iD1q/rvupNNhhqqnAkJW78PU71qg5WbNRp7xMr6sGnaKoYOHTHV5OsPMr' +
'dnWSshBayo8JA3mm1ELdNN6QeE82e6YVzQV6D2DYHHhs+0eMvUa5ekQ38d4PGFBSFrCg624w7aT76IluGjPdGNUrlHq6x88QzRSZ' +
'aJkBN0ewythO6bBocapUw74M2YIKlDpocHsoTpQJA20OUjFsj8W3itvnXu+DiqE5C/XRZZBDuQmWpOSrHvH3LCXLcAP7eaqu4mmx' +
'MVGSbze4L22CKIv5rsS33bz/d0kYeeGObUgXHu9TRnTb0mZENw2B4aBEN6cwu5aJRGWInolvU/cNZvjzjiUzXTAnzAClwra7GeBi' +
'GAyEmT6kIAPMbN38SNU3puKNoSHesOUbMG3glbE+hqZAHR98UV/GyXPmrbtyfekm8S1NQmXIxMul2+3i2E3iW33HEu3hdf9ae3jd' +
'zjGvDlt4CUvRZH9MIHqD8QR1jf6s5pBTnMsG8XJJvQ3b7rp8zmD8oiREnjMK09akhlaJGpgEO7Dsw59HFv6pwjYaz4CQsHetGBZR' +
'C8LS4Af3BbZBEfcMtwVceWHxh71SIVxvpRvM87x1r69Mk5LFumx9C3u2bvfhU1zrhG243fFIL0ompfUr7C1u+9yj4ofBYk0Xt4Mh' +
'XaxhzbVKb4EwLx3KdbP4zGOwCcKsgGGPG8AWlrwQRJlc1m378IJzv8mvc4PcEI6FXMWqFlwqaPKzRd6CsJkrzXTVAxgT2zAvC0FE' +
'DAhLPL4W7wI/YSDr8Z0LzGhclFKL2hY+vtCT2m437OtD7Wrau6bEgw6Z9rp64XI/1KdKR+ijUktiHrzvzILX2tLHDX1nKgqEEweD' +
'ykrrHeyBd3tl0SptjndA47Yx6nvr2pN+/kol1zORf4quOVG+msvvD9UhVuMwrJRCcXW5FiOmfjBElVfRjoCkKaZBpTgiw+tScS6p' +
'cG0EKrRsYgCGmzWDkRdHvrorNA8zp3GYhQccZVaBynZK0xvGn9O7ro6s8JYb74vYLCN1uiKZGSVhw9rRNP704fATxl94GIQwlrBh' +
'a4lqMNbwIPozXPcsGh76J16+51hs3FN6eiXuwwmuBwV20DRU7VrXnWghucPcInTsFqFj+Lc82EmFa+3KNHrFIM1D8Nkq09ctYsgm' +
'/TygvMax+JWCVZVpFzVX+7B/f6wM+2h/E0Qw7vn4h6P6Jo5WARU2CFx0xQm9cSoMG6dCenByy1TYm5SmwTXorR3Y1G1hmnLQNFWY' +
'I4pIKA5fdEfKjCqt03apwaRJKz1AcA4HzViWumCXZiPQA0oorjrS6vOnuZEvl3FqIgT0wxdf4BvmF19wx1Oj1IgnhyUpA2ScHCDj' +
'9GvYGKdfetg2akWTwZpq5C7KZ6euOhpbd3tx4G2UmMaNoyc7yO16DNt1Btv1GHDc1QGSiUVxpCyK06ZFcXpCoMoOgyxfvgbZmma3' +
'NGuQp2oayaseyYLNmvkx2cVRtvfjsvykdBJ+I+fDha+U+yk75A9QpHLq5c1T9ptzunidLZSeqHco1FawDGxZxvLdT63O30dOMI3G' +
'Dt8dLGTlrm+OO+Gu98OgW4hqpWkMgRnsoSI3lIY4/29QEjfUbfOFytstZilOZK0cN93i/PdKQhzmLcHArcH1lWXAK9ib1oTWc/j4' +
'9xFtODAbVxJuRvbiHT/j3v2S3MQJ140m0KMgPavn0YYDjFXrHhkQ2srp06a6o67m83rivM8KWQ7wBM2HHn3YsCo1av5XBwi6a9Fr' +
'ybXRqu5vWZkuicFSevCxUUNjNmvqvkriKJOqOjhe1RTLuQZB6pZnUg/tgU4r9BlZsPDASJ+XVBgghEqq2JC7uE2jxSK9+ytZCS1c' +
'kCrqqBKSAuHvJ9V3L5AeEf+O+TbBLtLcVVOBk6OiuTOd5mSXaO5YXXPHS8n1dlxWKmNE7IoebMnhSQ4nYTM1ZP0vo5MA74p2KYvD' +
'kiZKQIUTsHQk4qcO5X+vFYjxstZuanuAp2stSRs4vWJwWtU0MRWNBhZGWmE9tgm6Js3XEUXJsjzQwfJ4zidWqdpph7DylOGDf5Vw' +
'xyhpfUGrUbpfhDWBsqbdFMK80rnvXGP+7pE5mr8r9e4OjvV8UXnXM+E4JCgGyt4Iw/47jjozJ4o+i28utvti0M3zGAMQ+gXCKvry' +
'no1voqT6AoIZtdIMmX3wXGnGzYywCI52rsl3B4ioYtPCCvgOtruTRt12w1/VD6ybGxFSz029IArk2nByaYD/vcBPNY3sDDnMqquA' +
'g6vANvTrzzCG7SLOGmZ8fcIbMNmlFle4uqWoscqVtbAOAlRnGSdbWFe9u3/ZwqLL0A0p2ICZcSfUReXVIs1Y0hBfBxsoc/Fpzh/B' +
'DzVwpsn0Q+9aKPlNp6wk5YcWN830I0gWo1zxr+Bwjo8GTjXeYpMNIGMJHF9aUQUC5AfhINJMz261FqKtBwFbjpbLcw7LKURQpGmm' +
'J/ccaKTqZoiCcYvbYqO/InZuGm8oWFTAsLLbsAhMrIrRhZIf9ywNyDI8oOkX7Kj3tb1Qsk1c2+i96nW5EeXlhw/cZQvzOLHacyTp' +
'NgFGnfzaFkLutmlagAlHBewaSBAL0XNUtLYtIMWO5AzetuwMaurm3XIrJk9j56plbuveUzHur3p5n8DcY1GwgU5AszdIldBvQqS8' +
'IEz9qMETe9h7dYETcV4PE/xeoD+cCXAlnUQg4Up/snMHmBPdHuVFgiwGytdyyuNdA++eb3pOMIWNfdcgDXUejIPh2LOangPnlm2a' +
'i6nVvOXvLunUM3GBT/rvQPDGJj6Vy3sDm8yysM0mlpgjA3BzNqitm/eIJljKtg8Z2ZjdmOdqji/KtokFYIp+IpZtc4rmakDF3zj0' +
'YKjYehOjAz9pN/vjgQ33t/QtQGj5OlMyddWY2sANWrDQ4zJzFl8lpoM9zDuXN//kPgEDlNxkT4ou5W1n2uccqEgdAoEbS4PllvQl' +
'3KFfNuLLvSU/d0lBVGCQckE0RxppJABzYpAFCMQJtgFIEfk+s2OJNJKCxVfZ+zlg4vvl0lWtl2DdBQ0AsHdqzaZ/RSzfsYRiHprc' +
'VaHmfhLvuqmXC0Lll6T98lTqknxeP67OK4fVyrGTH14lJgpOrbw9Kq4mmAvH4Je27cIG7ivIKkF0wPL80F/uy8CLE3b3Zzw6xMRb' +
'w8UuTrDTZiAzeWsGOe4SBgC9zd0vu9APUB4ItmEGpAwxmso34U0SQ8pFuNiEcRZ4DFBXQbpjoLBTBcMwyoIwifUac8LXiHGGMkGD' +
'gjaT+mkuQvswif3Aiz986CT7KOgUZApC8WlzfUzCvDXz9wnjgxRGLPjzbPfgLp/Ffpy2bZ2nSKydOoB3chmoY2AbPT+lTs9PyzrI' +
'gWnBg4Fde4L3h3i7CuYwR/hOPTcbX1Lyupw2TPmcmuMEbpvOqRwr/Ko1ribRM6amHJEHJjWlAMSV8yqNUyt42eBSXcH537oEGhQr' +
'ZEJb1AiAztIJt7DamAadVoOC5Vj9np+qrtwDC1Sv1klK87Ia16o1Pqhdh9jV056f9vPzSAiw1dY++XiyDcHjcVptwmbNhoVjdlx8' +
'R8D2c0N9m0FKSWvq1nCsXeQ5ZtABjmsL25LiPxe5jpVVIdIS4nOsf8I9w/DXKmFpWvxMgiLgSbXXlfRPGhwj8xPFmPsowo6vBAWq' +
'eWLD4DgXcmZgw4ixLx4xYQ/HxrRYItoMx70xDiKcy2HPxG4dmPCzwAbYA2V4aT2nmmvTGJOtrDZk/Sg88h3PYp1Lx4DlyDWMTi4Y' +
'AuX+Rq+VoocrzinlkikvPGlwcB4Xx0bJmA09XThOVONyNoCflDvFtFIAQnYfFkdtAME5Hax3V7Gp8fs4C8uhzPnUKkwzJpixK/HO' +
'TzSxgXMaAlKdad9WrX250Rdxmeu1KZot5wayLBl1uXocwLJ8YpD1gZkvGOX1U+yTo1O7V22NrBU1P88GkQ+htgfmhEKAbQiRaBpv' +
'6RseyB4uJnRgv22JnHbC4w4yFpwufkrlLxN/ObKXWp3xWrPF2pumMpMuIxgTGx6Qpo4u2WtxrvJVxdKts19qzGN6aR7lobcKtsVs' +
'T9cs8ZWfGctnfkHxaIiv6CP8SjWmSS6PKC+fotEXPHfTyiGveUPFJZevw9oF/ElNUciEWckFfNdItyZArpq43fCh9cTWndkEVgwp' +
'iFSkxhz/y7RektCCWAl+FqitCyhbLlsW0Hmr6I72SBidB6ZnjAz7QhLWAZdLpnVZepLLSuUHfBkwnWZhetoiTFtm5TP3Exvz4Ab1' +
'c8RkWOdEtPJuO1t/rEjTWQLvD+py5LByKpA1d5SjR50Dsc1/S/av2qEn5E0MoqFfGi/REAsWlwJG9xcA9r6/CU4dJAQ1ZaGI++yC' +
'QuESx89wfPkwLlcAnjpRjuojoXUclIokRGUs0FAe3aqlOkd0ulxaARtd0gL8HJXLmy2yw7mzYa230CkvXyE8wJGdkNW4C5/cpo2C' +
'0GZSyOOWNSz4WIbDC7sXK2aN8uoZ99zB8l7h7WQW3TL5LdmZYiM0LypZqVFbPZHrxIzN59mJso2cEr6EjGXabdJXqzbiTL5cL2Ia' +
'9XXZOC3VndFzGG35ii+OTp2ry8M39AIvYd77U8sN6IFxUEJLW/dabvjstu653BT6inwenOng8xvuRC42VeWV0bLjOM3aJL6qGxfT' +
'GqulaMmSF8G0PkXn1V5+caRQZYmajSEfBqA/3SiSJoaxzeXMMXagUIJZTxrC2ZYPmk0hdVvlT0sYGc4L6VzMmeS76j10YpU1O4Pj' +
'XqFE2RfMFg1rNj5+0nlg20PT9sHRXkR+aVY+iaNt3lq6OZkNdLMp0tfA4vMVz7L88FyV8OrTggMrdOe0Bu/0mHHyz1bHjFPRl91T' +
'+9qQp/XJOYoBPG5Zlk/mWRHtczXPvkpiUlvsFA5gZfc9MSzlFJwo4t79DV6mMhSGJzOpL+LpOonjbTF9X+Hv7kA5kYqzYueBYSyX' +
'nhLeVKQVuz5u+7oz5GmXy9GSBZ2GGSS4MdoOQ5aH8aCahrydH1V4W5kV+0CRcppLDPzQqcyMgojDEPs2BmEvs3FUNTxxaZNrmLKD' +
'QgFVrdCYWYG97FRwRgNx8OLNZvMtxqrXJxdWh4HnjxubRYz1SSF2mcounqczW1KdWC+mBh0bdMhZ7OpLhl1R+td9XU4vJdj43QEg' +
'JR19pLWc6JoS3Efkcc58pb0YbYaFygJRjCi+wVt84zs5pPz9WaWhiPyMcdyHjYEEnEv06uc7pc6JK0SeLrCniAY5pWE3aHcwlknp' +
'yXfPyZQQQa1YjDCumjwT6xOxtMjgaXKbPCMl4HHXUFXX7QtpcWix2xWPp/OwDFWXN7lYl5ewcNM6Ik4EW7ps2+aH90FdgKw/uIcA' +
'aVdNZKVMT26yF0ZZ+q12RYi83qIWk49wdJ2Y8YXyVIhcDt/o+GBUYwkVXi5gnZ8RZDwhgWBmIUiP8kmG91GLm+FZS4fQ2Yzvra3Q' +
'L/0C318btUKnrA2ng2WfM24b0kp6v1g/H6s+FBxu0YxRBvxhmCIoBDAbMwgPSXbJ3V93AtWTI3z66A0BdEQQiyDKwoQghdEm9tgW' +
'GR1y0HmZtsqZ11sFmbg/fOg8MCzDMTj/TGkbByQQBaQP/advnl//6Zr/edHmNXK/kWbWN3knB2ynrgmA1tXBUEnDoTxXq1TrrVJK' +
'Vsfqsx+KZwd4LktU2YBgdq8O7upgzFeHRy5k2uf1m68OfXeVCgOSmNarAzZBeUKLm33ZIDh/MeOjuzoa89URM5YJ5qtjPWNs3VWF' +
'PVApDX/28bOLlMXAAqLAi04ggUgXnGoY0mgH5CZM7/5yE2zI3a+CCov5Ku2Ll7rWEHiYG3rCSzUgdq93g5fmsGPvYKqP1fppMoNa' +
'irxdZU45c2yw2fzgekdjjlePXO9o8st+Xyul+qPrHXiqPz5yvQNP9ccyCB6YTfF2zwavOcynNwRbMWdQNW29UMQr9KmPICBFBeKO' +
'mKmD2+Wf0c0S+RnQpI4creellPhHnuiHfh7eTHJb6iML0hRHwcMja/Thg3/kfw6Pr68H/Mbj6xcDa9RUBhRUlOZUvmBrPfC091O3' +
'W2bVc5DFVYWJNhvV/AP1pVtNO4LshONM28hl0d2voQwMJOiIcMh248gHzzKwe3sAeEu9QB2cB/f6+gr4sI/u9Qu8eMlE9bdh1JUo' +
'wXDZjaNXXhIEUdc7UO9IIZ1WoSVOLNecJ9YjdzhPrL5rtSp2S048TTsALwA7AOswhCcZJBag9lXui4J49HLGTV70xOpB6THYpnIN' +
'zAjN/JptR4sGgxM26gksOS+BadCiFRVGBu+Ua5gFB/RaElNNgtHbGzZwr+o44x0G8tPUOyrXcAH0mfJCddlaxAlSX8g9dhtvELYY' +
'BXHEXW7iFNC2LEaKACBjSWGRDHxJk3Gf3W1Sx13kZFcp+FTfYiNU8+CPfrfZJ+BL/FmLZILzjh+0ETsA64JBYU0AMaxBJKpkbTQU' +
'2Jo0HPouKIHlQBDC6+uBM4ESOBNqOS0lKH1vOj/lGodo5DjNXmXBzrWBAh98x8CjTW4H4B1nGvPdwX7kXl8P+GXflS+JyavOfMjB' +
'hCAEJzmZRarRaVrmar7XLwaXZc0TnsxdihLgvgfVOkINXwz45ckamga6150phkh1jxpi+16SdZHwbA3PkHm+fP7V9y+/fUq+fnn3' +
'z1998+wp+dv//L8pVJ5A8PkU2D375Pl3r18+/fIp6ZrTK9PSFJbPwA85x93vg3hG/sFjuyREhLUK4M4ACx6kaUBYugu8DL0638Ur' +
'ZEXz47u/+PHVlm3IMgiz+B908hQg+TMJ9U69fVJI5biU3LCfQv4NwHcjvebTFcQGQ3rR/Zb4PHieLEIKohdwdkrS0iAnHkWi0QF3' +
'BoMVKveEJknoxVRy9wGwDiY3FXQnV9zres7fbvIoCLbEKgjjBEMWVBwXScVfQORR8zDoqoB8EifhKozYhpIgSsIf94EX+rEGbbAN' +
'wljkEWwCPKGkkMPdL0ALmkKNIlhfS2ynXeHanwKQPGFhKij6uZt/mFKSxQk+3iV3v/phDJFk8qIiqh6q9Pr5H7E95ecYJh8kQeQH' +
'SfgT9EYX6Uih77QZ5+ISnxIUuZw2F+AXlNz9stozCqmBgTW7+2Wxh6g2yT7CSDakrwrgPBc/iFLWJIuLst6E0RodAYUrguKmwKJw' +
'iyXkPgeyhdFdAKhrNRE6Jw22O+CvzUekaIAUfQvK9Y2x4+PlMsVpDYMOMrkJfuLZ5gSQHvPWAZTKAocROC548Qbfh3aFrv9my1bg' +
'SZFABqiki3GGrnH8eOsgZFI4ZWQTpkwnLwMA+cIphHkZhO6BfAX7LlbmVQA5bX7cY4zJMGVkCe2WUHITbzLovYKtV7YHujUUtH/a' +
'z5919mlA0iwJvawz/wzoTo+7IF6SW3DNvgXt1z7yg2UYBRzAxu/rf/rTwn8F53F0HiniNiB3YBKuvuROoK7MTjiFIvRVfL2jPRF3' +
'Z9F+sym/y2Xl0uviVj0H/qAhk2+DaP8ViPWlfIq79azyZ5XcvgEx+yuYY1meV6jcK+ekPBH5gHuW0izQkJ+Xq1o0ISzqg/w/JGRV' +
'fqpuKevg8HK16K5xa1u7r7IkjFbdNaoo8L+OpifBbsO8oNt50KGdjhTv18LPGf1SyNpdvzHe9sU/Zv6Pxf+RAkbk7liSBt9EWXdN' +
'BaGr4Kx9Ez1+bI6+AJ1u9PjxhF/Av29L5Bio+F1Tpv3MRWc3r8E8Z7/FNJ2+B4XpULgw5YXFLxhG5yJKvtvw0F2bdG3RZa4wYnnm' +
'pkYX+Q9LLTZ8rNvh7gtc38Tgs93FG+PtAC613lLDb5aSmJjEhCRmSxILk1iQxBJJtDKl7waiwgVRdw1llgXCiqB1Av7r0KVWqqfP' +
'kvdtr4ger76SRCt+Cs8VaS78fPz4sfHhg6m0hbIokNTtpj1zNHKG1rBvGqY9NRzLsjV4K++p9Mqxps50NLamozn5WKocHG6/X/4b' +
'K/X/AKzU8lsigGH+Oo/uI36qIQ6LXMCSVs4EognL3uUhfmUzyOjB+cuQVJ2qS1xPy3MIRnJ5mKXueF7ldeDjTmV2gEnQs82+fOSt' +
'WfIs9oOnWTdU14cUB7wQtJVFeBdGGZyFcx/Gbi4lUGIeSuKBVlm9oWCvr90xHNJev3CnI2POw0pnCcsgGmC8SIC4IgNaBFTxbPYb' +
'VL9tgS0h9DhTCs6pcBM8A9nD/VmN+rVl74NnLLphafeWrvOm8Vw/9vYgUwplxXMuYXY7HiZGfYN+i2fZW7hcB9Cr7jqf8V6p8ZF1' +
'/Jkcz90VTT36Mv/a9uC+BhIGuj26r4F5waTbxHWcRrKF1Sa+dVf3IlvgL8OL5+kWpgYFKLxjFXAmAKHZwundFmimema6QzF5ftam' +
'ujnRWhI30/asVEKTTXwLBCils+CqSsmgRDNZKYaTnJI83UOsG65iWeWqx1UzazjEgB3PS6UoM4YX82RUIT0Bcw9nDedKplq5G2jB' +
'V02s3kzrvb5GPZNK6J3fPflqXzdGza+rT/IsSlixVYWtZFXWsJ5iuFidI61A0MVK0f5MWxqpgTBgiqN5WGGqWDXzVKz+lVgqgpE/' +
'Xi7/PiwVqwpHxckR3jy6m5scOU5khFH0ZCm1+fgT27ygaKg2etlFWKh3T3dBwYwgyQzUPhBU9V5DDwgZr0HLK/iSvGDT+LKZL3F5' +
'lCAhGPKXKBAg1hYf79M6RiWWQJ/+hGUB0uaXeF5WdcSdbVBTrL6Fk0WZw0ul8BLNzdyXXQ0diCjxfPwBjTrKWRlXTWp/WZNi5fCY' +
'1vP80pIhbwGRkjHpQ9YQKK9qA1g1w/IEm2ISMxE+pqh6O0IoRxuWxq0tfzbigtAs5Rrz98C/+L7SPilz30M4evSwOtMk+fpctErK' +
'sDlNiBuvNo1yX8mgYUEWCbsmxJLAFrQsrSmrcgol0waYUU2q+Iolv2fHIOFCBVrKXnIqTAhxQL14Q5Nwy8McYPO07YM5/zFuc/RQ' +
'mxQ8ZFMLnX8rE6ag8X99fWVayOMvOC2HvMLFWDq4QJNfHlloBjg0cfaDnFRQGIfL7ssu0PNr5RernPu2Q21qF/121SPvgJIpRA5X' +
'5gUpU3jL1dpXZZvxsOTlh1TXyHRtPRrPb0ss17JwTrV0Y2yC7uJ2YE60vJB90xD31wPL0ahDhwrRZ0OPVABoTaEClN4RNLK1yAF5' +
'rYX1U9AIm0bvNef9hx40kPkfO24M9nXZm/yeso2em2hgZstJ+1cFMT9Frn7lRo2o/4TgIi2QbdKXJNlVx06Nib/4OHhnvj5Hvw/1' +
'tjSth1zJ+aDI85Dvy2+elLtOUO3X/ZBz4v1C9c7J/Tbbcuy1Mr8+9h2y6UO3htCtQBMuOtUccr58yTsrUl/Wp81M+KszHPi62cKC' +
'f7Kjq1sJxmVU941h677RPj7UcplqNIDGOvQn5dSwuISHvmVUbjuTBuGpWDWWrjFfPhrOlzX/4CVzBxApY6lu6aRUS0e93Vap5iIp' +
'LzZVzjKKjWzJIEJuLY9iH4MEljWYUJUNup5HvhK35WEbfdMoFa3aah/vvQwqxP01rocGGn9BFVxbEdMDylcwaVI8pXd1k08PG0LP' +
'iXkkJ5g5UcZObZNVYjLIUbBwjfni0XC+KI2CVTNveCG1p4d+dzGwtF56izRv6bFYqPD+YELx0RT/GOMGHAepTa2P7UVXNtw6935r' +
'cXO+/QGUwqbpsW+WFv700C89qQx2TAHPXiPJ/ulltKhB43goc+q38elXufRfczL915xNf0SBP58vkkJwm1a36FME+WXh5fSqKvnv' +
'HZW1ftXEfv+6Qn+/qhLfV7I4s7xWZJ88uCpV4zxI2cYuyzbZYWDrw/xz/WwNrG90TJXpffkU5rrRCqTKd425/8ie+0qvNc01OKP3' +
'fZSsz63/TfLBqVg9zZICHxbmBD5qjrQygb4DZbH40iGEBqvhGHEfsaGQehpna3Eg41phckVCL2gIXZAf0S5vHNS7ZKn7psaWUg1X' +
'wEmneaQCmEu7o4xNgLNHRiJg210l4IDWw2Ft5mC2XZbqu3267r7ZHeju+FYdiiL8wKoIPkB3xzwBDqtVU9CBwWsRdIDPIcuh6psf' +
'P/sNfaMMY9DSa3nIXEAcCthBy5GjyUe+cMaDdqjFptu1rsbKprF7Y7ylO7DMOdQa0YkKeK8tpOena+l0oWysPJpCEUKhtJ2uiu10' +
'JYcCnziWOBgOh+3zlYc0oKsjfY0RDfgabDpt9fhYQPVKYJQSNATLhxEhtmo8yEKnVaP3LoqNgYaLUWFIbrXkokgA9XT6pK5MH2kt' +
'ids48FdVUr/ymq7qIwVneKlCr68pv1KrVNMNc3vPPQA4FUpLrR6k9w9JvEvr6ozcXBLSA02logK0eW6h0sOQRLoFx5htiESTMpZQ' +
'8Y0wgij2kCddS/3Is3iTq7NVf0WDGb7pdOalg/uAb6SDNdCY0wnFv1qT0s6pKe2yW3cNcQF6XXPwDkKVUJLxCYDZDd711gC5bZp1' +
'7x5aT0RNodQgZM6UONqnxQghiGRHVXo40OwIny3JYiAsiJSfchLDochbFHSZ5VOZdW4LPleiFqWY0r141HudBHkfpxYF2/Pu2Gyv' +
'eGD4BjOtitrRtHup1XqEbC89fDGffrWd5tCf9FIuDQ6GFlwe+lZ+ZwqXDVUsqfGhWKfL0HfyHEcjzLG1OOD5Vvo6PQyc4nXTHLWV' +
'qO3bw/zl8Zlv923lQ4bBG8MZFfcsp/njeFzaxAtkcXPA+9maUMd5S9/A9dCiw9Fb+saxwC3aoM4ISd4ccFEeUQcI3ix4ZFrUnkiW' +
'N8yuvpsu6CIsa9xbDRyHPuBgeqkFrvCiCn3AveAtbFqnOB3nqUvpKIBgikZrsoRIIAwf0LSkLq5ZRkZy3LelMKlcTkR2zlBr3u9X' +
'J7fi09Vp3ZTFX/BQQzjfuqCfxtiqu0aLSXVfnDQuvNPSwruqeKwJEWN0gZ3k0AcJFTkczaJrB11TWEXArya1KD/3W7pz3kJS35ir' +
'S5jA26gLWL49oS4CKPI4ieGIDoEz3uLDf+JQZDAcY8gEy4KhbxvUduhAhxS2Se0J1R057nlG9YGfrpWmK6wFhbvOoZ+ulS7Hp5LQ' +
'EmBwpcDAazddiyFxKxbW5jlVEbAGt9Sgt0qU4fp8ULfDIQzeRvtgPmsgmX1qxvCWnp+YKZCFc79ZUt2KB1inYnsb3KKHCWx7Y0t9' +
'YNDBun42bEstc73HXt0Q1aBugTPb5ol6NhysywU3GnWeqxrfoLKmrzatiyufcxZOP4uWfo4dZZvZVMcH1o93O3RaLUW76KwiUVqM' +
'wfVyNC915bmNvEJNM7tVoV23fMrMFgmLvHV3caCLI2XRim6CiN5SP9hlxQwGbz+48cg1PnzYBNGjsUZ+ruj++DdL86SshWuoPv8q' +
'EAy0r/FlnICqW0Qq1oO7UAEs0UrrQQ1IcHQXKn5FPChPhWuJvmoblVjAUzr8po9D0CuHNn0dIBHBgQbHVgMtkR2CyaBDBrpjUXx3' +
'bFEeexL7YmC2vtLX7Yl4ZdTyiuzRx5bW8LohvjjCL47E21aZDIC/JYbhQNBIXVmUS398o3PqoxeVp/K1W3l8iuOlsjtlrQv6YQBi' +
'vEEPffwrSpSdXNVx2mY12E15TS/EoOzkwp2LN+qoz1aV051U2A7WUMWGN9QsraHWzBRcy7Mf9m6vnL7Me2Da9PbKGQypaTd8Axq1' +
'Sdj+rHKqgy4e5Vka5dOduA3KV6dqmTz0m149sXmsmsnLBHJjmrPileo9zE/Kown4vplDrSEVqv5lQseiE2paDemgxPZg0pqydgxV' +
'xMRhy1G0/ShTDIPyWVTer+1w5UgJEoT74UNZ/1c4w6LQ7apPn3QeGIHDhkFnpuLtBP74SefBJLDZyO7MxEKgpuEEWE86Dyw2DCCN' +
'+vCWbXfwzPSHgT0BAjfDHwUO69QGb9kMUrKAFJLw0CjbgbTaqfuH/gRQaEKVVz2IoCZW0cNAanPKYQ8Qn6HaJsxmQwtLPbInFuvU' +
'CJ9zv8J6i+R1aQ+8LXWRc5K6+kRCGeaNe2TnQTDxPc+uqoTGvVSoz+BcCyR2KYUrZSMUodLahJzBJM8CdAPUptK24xg9JMdTM9s2' +
'ouQmbAKOzk3B0B4sxqZneh2tuV7b1Znt/qBWz4ECquSDZ8TO1tVDip3TQrGtHOUAUPPOejScv7MqsXVXbQG+a6e2YdGsXYcrii1H' +
'g/bV+fB0TgkvH88bFBtRGqPmaTQqTaNRPo1UqfCHvgnrKZ86Ewqk4DkP3Yx38mjY0RossTKb/tCSOU2oPpKTsPPAGnkjP5/0H+Xx' +
'm21WgH7agCViwTYsuvszD5brQTz7DbiLYuggjuTXToH5BCUm8KXySBqn0HvCZuBU2kpORgRWr91xvi40yX+iD8/rFXmDlKyADUop' +
'c5InHLA1nrQOg9K90/C8UyAsXPTjTeq+6TwY+8spOC11HizsyYRfjaZLgwWdgo2poF57O/+U8TUsGCBKGoUf+qZVrM6TIUhx6Zvw' +
'IfwRrh9vTyys0renfWWV4LIclYRBpVI1dnZe5GHe14tbyzWhA9aWK3eDsdG2DFvMHBmT6jK8uLWuCrSgRRe3FuSn1ReXdA2rS7q2' +
'Hjnwb0No9VQaphZrq2+O+unaAlCedeVUVhy1WA6zPNNoLFZ/CBAGzAAUkotbC/31tWrg9sXBlW9M1We363ATdBeHR4BrtK6sgTlq' +
'iDe+uA19l8O5JuXo4GpB3+SEjrAsOENjzPAqGAUODsEJG/kmPh0GVjBmnbdvFOoXyH2ovW3KH2u8OKhVHXQtvgiZlkahfLT4Xc5i' +
'cei7kKBvXRKPvHnGNYNSFdjjLr77M0tJEiw3QYZRldG5Hh22N+xdwJ2OC64i2bI/8qXp69eU/HgUl61wCVi2cykFJBcjGMI0181R' +
'u11TWmh/PNAfj7KRHINORWudstQ2iL+tZXAuNsuUS2TyElkW5WvHuFygJjaYWggMwSvH0isvTLx9mMUVpNW+aOZ9vZlPyfi2de96' +
'7Q90f6TSgDyhJsc8Tk9V7Gx2JiBdzrTMeZBLbUX1mAeNFXA2AaXVSmtpsfyPDRRohSQxblEBPjCDMXNY405d1gMOe+ml22wZ3SVF' +
'x8kERNjG9lQ+Y178GZSTT+7naOBSherSnYnTWp7T37VHZ77bV74CiWnpzmjU+t0z2lm7pp0VTDpnLYLynFU+yzpFW1iNZWra/6Xv' +
'Kl9Mw+TuX7YQSpJJB8/SbN6trDZ1EGA3IJgp/B0rav7dyqqfbUaB7ZgG97Gyqtogi3YesMmQWUanPRd9aPPdjBleYz7orOWbzBh1' +
'GvX7u5V1mYIfKmRJoXGktjg8kbA4y540Ab9Q46e+ehb4VTn2Cm/jXDQojuZYLkdOUYNCWD9wX2NDZjpFncsvjCfqC8aQywbMLB0j' +
'LkPdDqvQdRANBSELsIswb12Kn3pugSvUEAgLkeKaYwxwNbcNBLibQy5KTo2mThW6vG3o04shmQLnHpaxFP2WmxgAODz2J6N6dx/g' +
'gWmWZ+UA3rHwFet+QE2pFFVhQ+c3LSgExcKb41MShqrjCY8DBxjVBQSaKgOwcNt/kouRM1A9jYJh0ClZBm9PgKvCI4V/+pYCGb1d' +
'NRp4VDUfqItvLwRIlRvvtqoHHmMXUNOhRRmkD1YFsiTpil6DhK642Huu4mD++pq+fqFRsnI9fRVkzwAPdci6HUtQa8MLL11JQsF9' +
'9TXKaRcLkggRLBcNqxxVhT7jQ+H3jIROQOE0I1sWpjiPftwD0WHO84OC7i5I/AAYXpEESCE+TN8f2zsF/ie+2jOl7jt9f2zDKcCw' +
'AECWMLrWUqJ5pEiLs9AatSUeTygweIiEquDntLxiyhcWcUYbwHQlX+/3x3kZDgdbE3SZaFrhKXBFomCx38QpI1dkycIDQ9hCwa+E' +
'TVmsetOKr3hUQB8jLt/KFoWVn0SJK86+ltR44FutisPoQKMjdSj/G8kgcFHzXAkf2sqZQDrBGsL/x8hBhtHq/pbSKMcUNmEGsHxc' +
'xMDowSb2WznNIDrQQXRsgxmBak9Ws2GdqtqXBeQzSLMk2EiBme+WEBnwsVE/Jg6NnnhaUrBUACQSozoeNi0kCIifDJ/wxp2BOmc5' +
'Wi476sqXJoWmeXoSXCPGSmmcTC2aJu0LtQTlT+0SHFipQs/VR/PaSUCWs2L+t8oq7PRgKa4wVmUEz+/hDWINwGPFKjuCWH1xs/EN' +
'eDQYV96Am/1xo0T98TzsppmbQ9LHIvOKOnLkNpdzsij3OGWLypQgqVpqGkAxmSxrisrSDq3HXsnvKWG+8nsTA2IYw6Gg0xaqtM1R' +
'DuKS9ju6bdTOEtYg7DkXO85VXJjYwTXm7PDINa05OzT6SbAD+GPjogp+5ciYYdgTTTG2H9CLtB/2LIH8t874Q/Ndj5MaKr6Q2GPt' +
'DtJiwHJos0WRdWVc34ocjS7ZJg2oiJZ9YYbOkOdoqzlyaLI50miW7AOMdyf37CoFYiPpIZWkh0AnIHTxuiADVBkTBdU2CtcxcGES' +
'PuxnJEtiD8hytrs4gQ8ynTdTlhxzwk+F/E3mWGZsU/GQScA2z7IDkPoqrMCugoMqh1BWl/pckECfC1ugzO1hi+OcPs2V2WrZgB26' +
'2KQbMUa8TKKoysjxWAbACe1nrH8pUf7Q0n7+mI8xJD+Ehmd+TNiChQfssYoHAUKZOP1eqxglXgEBgxecv1DdsIXsIrj061KMLWAP' +
'TW8Dd4cy+Mp56CdezBET9bfy76noKMyiIjiVJoPNO2ggbspBv0jCzbrSgKpKVpCcFo26bpWAwHun/E2I6UybbvPzNZZhffYwgZJo' +
'Ld157qL1qrk9eEMAbkE2wkm/iWIJq3tEVJabXERFdlYCY5MR4DsPcu7OzT6riaZORTRdHl0l465uWLhCg6v/8iA8XAV0VgHuLVs7' +
'ZnmgSxBN+V9UfuRwmdbWR4HUhKFWS3SJELo8KYRiScpCqDmqCqHLAx0sTwqhaoUuF0QlJytfQ1gxtG9OD20cMyP8Yzk0vzXkf8Z8' +
'H7k572pUS1NuTyT9qg3mm9WJU5FKdlbhfYOzreB94xNZ5X1Lgl2QBaSgyG0gfvv6tTs0rXnlpM0ZQE+es79+Tb9+fc9zds/um+bJ' +
'wzboltwTK6oj5+Cr599iYhLvmMdmSE/HmwLJmMkNnNBxtAEDPCx7qaCxE5u62NOFOlUnv8szQ8K7kBElaouMvAEnfN7ON2HCbkQm' +
'PPRLQDbM58stNjxQV3cX+xX8ihPczpA++PdBrAmR4KpHtgARZMVy5AcYO6b74z5YJGxLmMgMSYm16tJiVSnScquOtOnQxHWEad9W' +
'DronEDL0iOjfI02U1ceLN2740AYAhHKw7fJb5hPZY4hYhF6S/E/8Ro4G367asMOu6xabgqZ8A3OQn9aN4Uw3tcLrM3xof46gjJac' +
'+ffNtu9fstRtV63I5CNtPR8igSJOP/BAFaELIOgPbEU+y0M7vXlzGEB3vaVvDn15QY+Dr1/zi/7Xr9++PeWC2li03Pm0vYAf1TVz' +
'lcCYXoZRXB1hY0N1Ma5Ii4Y4oUu/4dr5fPgkZxWb5YSwNcihGKnijymwNJZuqdeKY2RTBJId87EO+Q4v6QgbDlnnYEW2wv4SR34o' +
'/Lc9tge2y4oh9bYwpN4ei8uNK1gqhs5lZlVh9UUP+vJ5kbfAZUrz28PgdnNl0duTkGyeakRvj4MxvT2cTd0XqfuQul//wGmTdNld' +
'OfLWskGlymjgx4NtMSUkOZKVt6Z3tE4gAeRIKwx5Bg/kh9goNVzw0KBTCZk66XnjHSzqCZ2J8LiB79sqG1l+IgeECwP8HLMqvCLi' +
'VdDhjk8B/YsYaYMRRCujo5Pe4q1+Hk02olMAWWUjUaEb2X7JncSQKp9cEbbaoyWpybkc+mdVDPxV6hY8Vc0jv4w75YqWqcJ+Cs4x' +
's7yxuJJtYj2pcYNpomvHBg/u7HBav0Z7t6VbvVV62RxCn3ds99pUWB0GNsQnWx0HU/wLkFT+2xz2Vuk9M8P3TJ5R35QZTe6fUb9S' +
'qv5EZuaUMzs9Uy1Lwe8EfiIn6nIDg6hici66f1cFkOREcUOt2Qem5l44bMCO7WBi7WBi7ZqAYzvm7qyrYZl48ALU6k7xR9kBX5Lu' +
'0J3iiSLv2bp1CWa1Ck1bLoPpkHXO4HyR+QKnevs0R0qRE9Be0Gia4yGPVzrUOhcsMPyzElZUYHNxcTu34tyD/85WgWAb5nHjDSJq' +
'qoRPdj6M0qNyfWu5gq1xPKIIIxT7qeM07QGgxEFZr13sKOwvqrW2afVPD0CRZKurf24Nv5inbZAiSLLsg5jeWghaGKRr66qskocn' +
'Nj7IVRdlaibMDh+btRctfFLOcSCy5Dl+Gs1A6eDaAIu5zP2wusoogyNh3ppBFC8OUyjUVaihLQ2VRBEIkgaBoEm4ysG0nEBfuSNo' +
'9JU7kj0fx84YSWxVkzcfOk4zmiq3Mp114kwOFk0UwwsXdWwX7hPvaLvJ0apKGOkKMLQrgNCusOE8CJTFh6SNMwLelHeGwPBWYne0' +
'qYej+eO9MNX/hvD8N4Tn/zgIT8cqnen2Gwjz9P8GyBqNsaLKjecri41/VK43Up2iAp3UxqyfRmRcdtvJTyPwewSRxvndZonVuc/B' +
'zz9YAx8OZv7xpPOFf8AkA9Pi8C2D+ger3/DmGUlxVLF+1gm1uInVsqS7+7k+L2sB+PgZCsoH+7SEci8KQvV0LzC+oJoDrUEFVblQ' +
'BsFCGQSLW8e1+SgYToBt2XEt/tP+DcLJ6DLhZHGw6KJ8NC2EE9s5P7dgQi1uHXDgWDtX91gLS8KAZf19hAFbUQ5s9+kKdKy7u1+B' +
'MrmFsA0bcfSkjkkTcwuOkoZBAZioO/ced45Yt+T4u2zcYfHT98dZQXTKRZm8DnXxRxlokTLQImWgRYnl2nxcTIwynYfVDlSyaHQE' +
'Bgd5FSUq2Y3VbMAoAaAtFb3nNSB4a6+0wf08Fc3bjFfCQpaNRY5VRyxZAFmyTrPVKTW+wF50r1WtOtxGw5IIl2bFbptmDdtt0zEj' +
'O9C0RAB2Cvdhg5bJfjSZM7vGYcyYy+yrCT8KU5IkLrMfWk8s3ZmNdKeB57UgZGBaL0logQzB3w2qpuZDQ4sOqmKzKogNwk2QfgVB' +
'rQuj0vvgWAnE9XkeRejN++D4VrFuvA+Oqfv94l3gZTpcd/OUCg9kcJTudY9dSyN+sAEtfCnP9I3x9u1ceHusAxJEh32WL/7lz7s/' +
'L5j3ftYIQKXcLj9rsJl9nJcbopxpgyVPBkaESE0iHmNXBm5MSAjhGrekL4GkdUPeTbiKgiyT4ZduZwZdzwzqYbw/NRiTTNjFhg2X' +
'3dKbuke++KKcmQ5BF6/rtyFW3wtNiVJSee7Nm+yG5tSieXhtcclj1JlTq/fiKn9m0mtN09osjMVyMbXK79Dandwe2W4BBmsvt/+W' +
'Yo/DjkrFs6FSbv7scptwQyqAoZZ2VLMtZdV+PLrMfixjpyNbSLw7DTcGozemzuLdqdro1gRt3LVk5/EaWbxrKqP8cG38XtP17AX1' +
'Zt7Hqg38qkd+F6cpeblP12QT3AQztHHvSm4NUbCVUACqBnYlPsZ25VZcBG8nbMN08kzaeiX2SEY/nZMlS4P06p9ekXC1Z2Gql8g0' +
'k326/jb2YTpxiJOc8BziBY+/OpTAXTCTPv+cP8CAygVGSkY+BDTcnHwsRVrkgToxumngd4v4cp6bQthTyldXV11jZff/mIcIXR7+' +
'/Z5twuz4eTmO6hdfkGoKjKK330I8RO1Jfndmyuh5PHkKEmg9M7yNMQODaC9lcIDiRBloBK7g9iyPWsfDzUY8xBz0VroJf0LneD+4' +
'YavCNISma//WVSciQo0o2fpr9wXENxopVu4dS9xuNwu3wXfxbc/RHm792/7Wv8WLIlJ9HhAXN5RUhxWfDuBtOuDgqq1/S7f+uthm' +
'8Clk9ehaO5MHpGrKR1HwXvXIH56+fP3Nl09lGOCn3z37/uXTL78n331Pvv3H7778nmMJ8ljYEPA6FR7fcn9fQojkLQA+VnvUx3jx' +
'NiZpQJYxhMfegjqfpPF2kbB/0EQgbHBZWC7TIJOZBBjoevtHUCqi0XP7A+xHaQBoihuGhAUbtt0RqBGAOYIog6nE8mLkPulQnhu2' +
'5bGHObvBNsggzrYfYAxkOHxjVMFdkMhCy1xisoijwIt1EXw7B26QJN5w3CUj3t2/bKHAUZySL7//5hUJwkOcEiYzmRoP4Rs3wSb2' +
'Qh+/nANlZIhssYL8FENk5CJLV+ZxffVP3zy//tP1HNBy//TqyosH8Y6g1iBCtMkSYWBEOuZhL0DmRV2gsMGGQZunRfPsWJqyLZhX' +
'Qo9tERyQJXe/YNDsbQE+kZn4AbkJEqiETkDKSDH+cpyi4wnGaNwSOYNgOfTu/roLGQiQEoEqVBu16TPRKPHXrn/be/3i6vV1MX+g' +
'TfKlg7dCfarz+48N7YlsqVkeSYPbaRIXMkJ5i0WwEPsxMWcmIm2hySgurBvwbVTQiPzt+OAOut0ujsgdS7SH/q3Whwks5y8mOspE' +
'P4hEa63vr+FvmbYyO7rxcZ4dH72YZ8e+66+1ipidHdz4MM8Oj67n2aHv+rcFvrp1kmdAp0v9WyrntQC110KBy9DfCrQ4x7yXo1KD' +
'oFkGBKtP5NJefu06YNk6SBpeE0/ka6i6VbfKPCZ8Gm9RawvDuIjz+e7uFxi0d7+QNAZeaV/ikMJl98fHrj4Z4o5WbIRiuYcGKwV5' +
'5GenJiJRs07hvDu43RRAUd13PdPWx/3dGuigeteFpU6u6/qw/w7o/kHz2L/WHl6rJ7Pd0X0x6OZZjfWp1nvRl692p335xMYMbE17' +
'2H0Bzh+aimwu417Mvm6Oe/VgRTJXgK1AiZxyHqUTK9woLIGmPswLMgSlPgQIzI+wsiXL59ZqscwGEOTdr2SxCSIfcWWw0uJWO4Op' +
't2ErkgY3AcDaNoykLCz16rjaqZUJUBwjaCFtomxWFrYkorscyZ7NYOVySBbu4rQcvB6QdVuoYLpLwiyA6LXdIm783a98LALE58qH' +
'cMLbMLr7CwBzYoh1D1ktE7YNIGV691eU9fAIBdHtBVcKTEbYOoEN94pbJWGeJoFA9QPyHApyE+vyeAWVaohsC7dfYTm7AjbcdLDt' +
'dz50+vBQzNo8M37AlWJf+bZIqx538wSaPOFajlYpmuJo0Hj2Mh3nBGqzxeNA8TdQNRjTEZ1IjWMR9/7LwItlawCCSyvyKPkHlKvr' +
'emrAS4K/LvceEG9hbPty+L6iXPcWnQEKI0ClElYmwKGwQL66+18J44HtmCo4dHO8LQn45IcbkDfuxVLmmZGYbGKQJKIsXMUkZKRv' +
'8mRsc/cryiI34GjD8wAJx4/DlEs4lPwHyyD5ZFRGPUgRWMSE/IeR4nB6MFyFWQa206uvX3N91bH66AfxCEN9Vte+kRqnd3V0j8Z8' +
'dXwEb/Vx938xXx377tevtdIyvzq4B2O+OkDCP/aFQLU6FAmb91euX6E8CgVHHDcVSoIA1ZWn6DE/iFLGsbdbtmNUCiEsF0B4CVDd' +
'gqJbFkDT3/3lJthQuQxVFjBlD1T24GICNLnz4HxMXRsCbXsNHeKlEO2voTu8VIXiHkw1QVdpUU1mUUshO0cr8pJd4wWbzQ+udzTm' +
'ePXI9Y4mvwR+TTXVH13vwFP98ZHrHXiqP1bjgQaB7+KDnm3q4z7m1BuOdZvv4LCZmwpQiO968Jb2qFtsN0/08WSGVOnyIB7MS/Y5' +
't8u/DsDJIo++CW4TE63npWC444l+6EOgICWRBYkcSKSSvR4e2caHD/6R/zk8vr4e8BuPr18MbKO5ILDIWWprK58B2zyI1qnb1SdD' +
'tQAOMoJpvVdKiEx+MCNb5oWAEhaeT6w0qHODSFm2KsM0CptHo9Ah7R7+gfrHvmn0/JTa+O8U/jHaxQ7RwbvErW97luoXm+6Siob6' +
'veunVwo8ojrd011C/cNgOuq9p/4ROGPegx4P/nWc3vs2UBRkIlXrcF1sTVg7Ba7VvD1Z1FfpHiGLml/bxwtFLhbd/RqiLRGk3ARl' +
'H1hvSDdiqReiBxLoKUDl5Ifgo5Gb7EUw0GvQNBLv6F6/wIuXzHdL6kipIC+mCQhpcfQKHT4wsOeRwmuauuKsYB9vVnvyN0yDFq8q' +
'3kPeed8trZHGvZLM0AoRoBL/Wd5BjSCEKxUloN5RuYYLCLcuLyorWGK55jyxHrnDeWL1XSsfezg8FAtm5QxS78/8YKwbI7BxDhIL' +
'1DZidJUAP21zTLktZxpv3MTq8RpZpnotnJsqAQ2Kkl8u8/NoS2LUQeixjb/nhzwu4iJFoHLcw6FXbaLSUsJp6itVt+UOXFtZcHph' +
'T07ohF5fQ+CE6xfwLyJKqnVq75261DEZVsvhcI95WDiDLcRY8OPb3232iSILdTdspRXVPFFe0wKwyfX1wHKgxJZDbaOtxPmXXKOh' +
'oHa1nBYv55kCWGNqjaEAQyzA0KHg6tRYgLK/7nB+6pyNB+A4zV5lwc61DYOS3cEGwK4tpbjdwQZX8t3BfuRCj+Fl35UvabnLcr7K' +
'QA4mcJhr2s+njrWYaqQPG/eTglSplC+Mlouy5glP5v5R1vDIa3iEGr4Y8MuTNTQtujva54ohUt2jhti+l2RdJDxbw4YFoXL4+TaI' +
'9l+BaHLi/AObj9h7XgCbPXlp1HcejpfBcNblRQWOQHAH4WhkFSZ11T0nKTuzEQ1eGuBnSydiO4KfQy5Y7M5uReBjVksGa2vN0UZr' +
'zLHZgFWeW7tVvgo0Ch1YbDltS2CGcrqBd6AD76i1LgwwCNQ2aB4DNXGlSSoEQjEHgtOAmaTT+sXyXgVftR3xh8fda5EK77OIj4f1' +
'xXH0Wxfx+xX85GretMAOW7Z+fDnIwJj6JYM4maZDTeOtIinA7e/RtOIOcsXg6B4d4NjiD3Lwn6uIWhZZjKYzMp+kcbIIM6HnzSd1' +
'3shNuwl/EEeZ25kaBun0Fcs9n7dDrd/ZHUjKonSQBkm4zEcbaFGebsJVBLxlURYkQqqA++B3C83ldrah72+Cjty3EgByup2//df/' +
'82//5X/52//+//ztv/znv/3XP//t//4/OqoGok7UjIAYN9cNW04/vBqpXiK1PnaGfd3p1bS44JYPsVHLsutr0Jdh2d6Eb6mnBjfR' +
'eqLbPDWwibybw/pbl204RCyCBBROM7IN0i0TnjdgwmZoBVOc2vNFPoTTxleYTi7xHs2oLyJsipVeqilePXv+3fNXZTPOF1/wu1DB' +
'LEiUEFXaz0KzluY4eeFQNv+ovTHeagChD6IgBxq02qCbrbYlo620FnW7WW8MFh7F0OO1GFgVG21hgTmRuF/YYov04RKsgY/82wEY' +
'c0++3LPqr+e0JaAF3ACaOGGkL50Z8DQoZxfqwkD52oLFeMHXLMFX0gIssSggrC1BN7CqxeKqJEMxvjFDueeZdEKHPLqIaD+FegRO' +
'aSpqA4uIPTjKO9crqtQMrIGY1DS/voaYKPxLrdgZydmkm2Ospte6X8uURkPpvYbS27z0Y9l33MvRZ0QETYWdKNys94Gk8vCaCGMh' +
'qK+J4TfwjNTkZ1xeoxyn5qvPNUIh2re03jUlIH51dWmTCntjMAXl510cPKnbNXUzT8GtVgD+fQVeU+zoFusY2qHCnLffU3YxCCgl' +
'/SG9+vnVK7h4UZ5pIv2FDPrwRXocmCPwNzxAWMbipqU4Ml6QYf6agXn1LSUr27lfVkO1bEOen6lmaA3VDKvxZQqOlz5JWCgjJtaY' +
'Xew6swv0nzMGQhdzyAldYDXrTvthb6j1w951D5SaD7vX2GnaAMhihyWWF+8SlpdrBeu9bJlDpohnbZlDqpsmzqI2rhc1bYHl9RoY' +
'X7xC9m1gfPEKuRcd2b1WxhevIgIpjC9YOUXcKQTeOuGLp5BfeTV2At0wJ8rGLie9V/LY9KbLZWDlM7aZtAe8z4CZZzjBvrUVNrWs' +
'p9soKkzAn+L8nAJXLyQU0uS6wW/2rzmpmXimzFn+HMaKiStX9U18MpaPxIslxK5XiZRXaUlQf4dboGost43YHUbUoZ2+H277Hb7Y' +
'1YGGnK+1DGkVYK8Zye7+ku03iEciuwRsrHd/hrnlsSTjTjhgcAHIaxnXKiyZio0l9vagSK2jUOQTsGo+53xPvzt+43c7WZhtgk5J' +
'IZqmbp6czzXxRreTQr3z4Z+mKKKilTTKJCKo8wDQawgLFvjfDW7jg5Wcq+bE8IMVFRvFiJojYPHViPGwdM/QiF2/NXTKt/SJRkzD' +
'eKh97PTzEmCtft6AAT4ZpDvmhdFqBqMn2M7zZIR0zhdS+KKQyUP6YOEv7eWS2HBtT7zJcklGcG0Yo1Ew4qUoZT+4DRbvw2xQfGbg' +
'bcLdDFpt3njTg6VnphDzlPLj8ucMMNYDfjTrGsTeHYhBxGbvcAqHqQbQFjWVQSxrd5DJkFAAXBnGw1pK09gdiDUqEqOuczTU6i1M' +
'0h2Lfr6sEReBQUYPqXAAJ46F1wvbMMjYweuRbxj/Oo1YL7i+CVZB5KeXFD5gy+XSwhEw9pdLzyFDC3udTUbWf69eN4jpFF2US4OT' +
'ci+l+wWfCvwLD/xJ4C2Xc/ioyGpmEBgX2OngbUUxa6X3gSlE8k7M4YA7uA2Azmg2MQzlU8AsuQw3gccS/2SjjpS571AbIBJIQ8lv' +
'jUAQBtckABh9Hm6RGqrSHqDID5KZqQ/hOB1vQp8Ir0HwqZvmpVVe568MoBD7dGZOdofWvA9Fw2AL2051Jmg0jNIgg3Yqpl7ZQcjS' +
'aG3KyXY0J60VE/4TA9Hji80+6dq7g9ql+jb2P7WRh7VG/m1t7Fh/hzaGJrKNShsPh+cbudSO6qD34jDahZvNpVvQcEIdSxzw8jYz' +
'RxTCUzn3biE1HuV4qF3SBhNYcK2GJsC5OJEPkKNnKrkG1LoLwJDctNcB83W22wWR/2wdbvyul6ZCtCkgQzVxJIxAy8VV1ku22UDr' +
'NTjSLFm4CXyXY/ALLctqzxK/u4wo0MaiNCHB+lJZUlgSeBY5rgvegOJujt1sHaaUJSushzyAqG4Dy6glpTQA5ogoUU6guZ1f8CVu' +
'MQA1k0CSurxGZb8CrN2X/JY2/6ywmiupS2iq/AV+V5t/BhYPcS83PWhlS4SSWdU6Qevv5ll+Uyi6NFXrJbKr68Fo9a35Z7eA3brV' +
'//Snhf8KFFeY0v35JkjSMI5mJpW6q5m8oJIfVPX+qvuD0YoTWNUpDJpeA2lbFgGRuSxJwjhxleu58vh5FGyPv4v9o1v6pSb5LuD3' +
'XfWHTBDAj68Orvgrb79yX8nLwtvDVF8Kg9QVf+VtoRUFNflVj7i/8T8Yy89ePH05+MPTb757TW5MhGe+fP7V9y+/fUq+fnn3z199' +
'8+wp+fL7V+R333/3/Nn3r4j1Jen+7vdPv3xOvnz66gX5/fOvn3/35StEjw1+43+Qx7d3f/XhjBJG7wL0//ny+R/Ao8CPSeol4S6D' +
'q3fxKiZd8F/YxYj1gDe3YRQOFuBikQ6gF/R3qaaTV/tFmoXZPiRK51JS6kgOEFR7Dg0fMBjxWFQAUlkKyBE4hgA2NU3DiGXImhJw' +
'gCtfKhFjMvsMm4R8vQ+SBFkrufvGer9lUTwjQfrjHnwiY8KSLPT2G+7stCXf/DuCDhKh8OSI0zROgYkSaS2v3sXBZh1fZXESxT8F' +
'm/hqd/crvgf+GPhlxL4wYFFZs4TnwVB34sfpnAC8Kb7y4iy+wbf3AL7dgtoUMsFEyEfMFgCTyZI48gQwD557HC9PyS4IM3ASz+KE' +
'Y6KimKzizS6AR6kX3/05piSJ0wzzFQDMGENxB5s1u4qhEhFLwp+uFrHH4J914K0ZhS9DwTy2Y1cbOKLGVyyVbi3LjXSpiZZxsgV3' +
'j218w1E9tIzdykmVsdxxlLEszsvBwce7u1918oc4RVjhX3fANgodD2hojHKRABqfJV4M7ElRBu4lu/1BQEFhBwOkB8vufiWMyAqQ' +
'rTC8gh9IuH0areZkG2wCcA5JMla0RsJA3zUnPAQpwKljD7zc4tAL0Ho7J2n84x612Cl/hAxOgXh/F6ygDglgx9P8s3PUlJEgWe1D' +
'P9Z1XdPJ9ymxTHTuiSO2Ar/47O7/kn0iVKxXzAvS9O6v6HrHG0MgwkOfdLd3v6Qeg35/zxZ7aGpvHS6TIKVyaCQxGEdSmCBZEDJK' +
'VixJ4Je3ZjsggQ3IgiULBMZ8T75lGywanyLfxhE0RYpgdHMk0Oi825JdUR5oUkl+372JN/ttIL6PeJqAQ29owcZbwqUj9pSBhRPU' +
'y5TEyAvw4z7I2WM9tqUERyNoR3CuBzBbUuE6Ag0C8NVbtnlPAdABK5AYDBkD/x98zLL3rzWd+0auYBJCYAUYO36Qsc06INu7Xw7h' +
'Fjy4AAfLM1izDbQqtCNvqoQJMtrcA3IrgMsxbxbunyQ+D4B6bU6CDWBkxUc9tsgXhD16+wQkuvv/vE0Qy4YPo5DwJVP5So6+F9VF' +
'+SCMQqzQjQORcrdEurvFN0GyYUfUHS03LF1frYINrBy5L9EORCUo9WIfbnzxZZ50mcQ/BZHyafye2CaVwAC+QPIxbo7jX8ZjLCwC' +
'HJQ5F43GdVj4F1vjapHsM7aN0eUgkCAJngUUFfhhN6GH1e2Cje8Gm0BCB/kIlEWRI/bLIA22O+4ofgWc7vyDQ2MwMXDh4T47MyIP' +
'AkExb70YJPoIR/Em9gCH+OzpsxfPn8Iuiy4YcQKuFnn9CMMCkijnOeahiSn5n56//F411wdbsuVzCcbGfltMhXzwiSzihPz++y+L' +
'ZTQXQGBJZ1sGNfMZrxn3Y2NQVmxpufyk0pkKEQK6stN1TelFqsG7uyTgW8ouCb21HHyvgtU+wbUPgjUcr1CkLp8KdknhcSK7YE7Y' +
'7u6vYvTZJEhgfqLXIvRgTLZCgMDJmW7CFayeP4GLCTbCTby5CYrRyzMFZ2JFIn22ZlwOJi5RRFKi6/pHLPxvFbvgjJNbd0mXq8s1' +
'AgeXzj4NSJoloZcJklz5vFK0L74gTfd1UV556pl/JmyDr5/+I3EJ2t/NydA2xtJoCG0g5CLiSvdjkbUiM0GlieI9/aQpzYy7fig5' +
'o3zVlG0hfZ3KuEhVz/q74LYx51yIO5Vxnkjmy+1NVZGU7LNwgy6raf0ZN0PJbkR33O4NJYyShUbyo+QNeUQYeUIYmZHuDXlMFuQJ' +
'WZAZuRGnwTyHTZDsuvA2JUslA1DRdxdkQIDBjSwrL6XbOM7W3T28sCeuKMaeEoMSYCgUmexJD//ftcmAWPCj+nVuyowgHzSLEpfk' +
'tpWI9IhpjXWT9IltAhqD9Ihjj4cTfegM7fwrB9hUChD+ofqNKL7tKjUr95042vBuEy7vRafJpzNiVDJdvWrP81U5t2LSvCKPiVHk' +
'/orMiAn5SqTGmvmcAwHWgI9U3Ij3uCigdaloOHjUXQcH3m1C+0C6n6+DA/nwgayDwxvjLfkcCvKgk6sjxNPOgwn+1ymsj++Ji0/7' +
'pPOhQ/pkSck6hO8WpXrz/u08/9A6zIpcw0yJo0ZcQHKkwTdRBgXU003oBV1wFzfVoBYw8bsRefwYbpMvCGiAyCq/OcnvLYhLIv6j' +
'+PySPHaJgV1A+i4B/REZkEQM1pVybyXuLZR7C2VQE4LsYZBRzyUw2DCD4nqhXH8s/I730DhgJetCc3UT8gHK0ycdir9Xld+L/Lf0' +
'0YBq9PtKHz8mUwOrVBkI8+pAEMUo9QxxoUglPzrxuzRuUdmGw4Z9wrCpKSqhakyt1KUjQGTMc8QGqowFpenKA0J5EFXvKEX5KBbX' +
'rwthCAl/QOaaETQf4uYN4r0iHP3++2dP+cmfUxAI97Dd3a+Y9OjaDj8t4vFpS45/+0//ceAYcOAhHnpaSslJEaZ4JjfhCjEm4HkW' +
'Cxk5dwbPuRRiFDdjEi/ewTk9DZIb9Ozjefy4Z5sf9wEiu3lciKsArO7sKkh3cEZHXcpP4NjrJaHwHFLEJSWAEvPlCIuCW/It23Fz' +
'cLHCJQzAZODLCvqH94EcL/g6cYsswO4K3EtaMa4/X8nUQprI06bhTwF5TEwLhnpx29sELFG444iL31TuFDnwr1GyKrlHiBG1Uj2h' +
'8bgGOhU4im1meGSDDg+3LD+4S3er8sZ687WoPkTXJBCrjEAUEnI0KDmasnJHQ25YHAx5BM+Bo1m5CTsi4sTYTcA9mG+CzYws4sXV' +
'AkzQaxJhCIY9BP2IBS+VcPeStRKl6dzAMM/iHelDoQBpFmekDwWRc+Bo0qIa3aIbZLe14s+wbrx6BS1ZBV0Cn+aUa9X40FCc+hMT' +
'm60IcKv0USUMheirIF3e/cqjq4rzNXTWABVXiYzoU6xmspcwCInoJwg/QsmBkiOFDYHX/1DukwO5Ig7KE3NyrHSX8igpP0rKi1fe' +
'KQm0OxYh7xYoBOmTQ9Et+VVyWf9UY7PA9kZ6BPDA5Ch/QMPjhZnXGKQmpHFt7UMsaVMvDtt7Eepzthvzai1i/yi7BtkvK/NGSqky' +
'DZdmeEoAN8m31PsDtBrhlHNRfCZPyMB2yEzkrdzmd82GcrHNplyuyjARBUsaC+ZYbQWDBzIndfOpSe9w/r3CVZxT0jRpo4GFLkiI' +
'BWNBnF5JdyXPuRR1J5TrGSgqoKlQBuyCH/dBxDQlE1iKYDaRLUSiYQnLYtLlqbd3v/phKTEsZoIOT6QZGX0S75WDOi6VGufcEsd8' +
'oSMNI3FmF+SXFClqcjBlX07wPteB6ZWZvDz8+3aBuvh+s5hePBcCtZIxVCToqntXAPKJeFMaOtTODyKFEiuIBN1C9dPFgxkXzcU6' +
'tt1vstC/+2/xTCEqAwWDZUitV58sQoyEAq0U71WyFakr5lwrpFvUzGPhXtPJd0D+RJJgFW4D8t033339j3f/6ds8IqVgrpC0AcX4' +
'AakAWNGgBFcwZmbItdHm4C6iXj5H7iWIfYMaQGANAbrcBFQBnI2KdItqiVEryqDEuaoRtvGPIkSM+8R6gZ+POZANgM0DB7iUnICG' +
'gQ9RIJKSTQyFgHx18pWgaRMMTQpZm7pbFK6zP0vj6//P3NvtOI5d6YL39RS72mhHKINiin8SFVHpQlV1u91nqsd1qnxgNwqFAUVR' +
'EispUSaljIi2czCXM/fzANPtC6MP0Fc+gwH6cvJNzpPMrLX2PzcpKrJ6MAXDqSA39+/aa6+9fr7VR3IE0Wbf5hG9zShxa1pn2W2h' +
'UbHAcrPZUN7Uj2ud3AWR/oJpYfDscxaEQNHpBIRv2iGfMYyHNKpD9VvR/KYsmltDSvs9e0OfeWwH1ztqRUlphV+2uDh//CMrIN4L' +
'1a1S6hfd/JwF7J6F6rvfUzfwwgDrlcpPCp+0wZ8bA/n5z7W6ZjCkidg1/DLJUL7vVILDNzZnOMhej025L0/lO8o5IbR4F3QoRVUB' +
'q+f8+wkyDIAV6SRmsuOtKsJ1Ol/AhJAM9Zsv/kv39AGwdq0lWH+nJyx/ryoyqznW1TNUczy1vV3k7qbHE8CdQkIwxn8GP6gAakYe' +
'6uwNMM2SfQZlOFN7YOACqxxN4etSVVRqFZnepooRopactWcQeuEGcqwxDedtfm5gfdC0SCgdpPJvMfVuO7FWh1RNWLs5ZnnTVJ2+' +
'6H6rJoTd4UAObMoC+HvCXrPQY7dymswCARVwzd2M5u7Ap8zAsaLuQbAQ7kX4fVuyO6D/v2aHH2TEd9eP/UhzDWncGP7B7tjv9X5S' +
'F39v9ex9/5Koo7asqr9dbwuYT/jtsWK9LTz2qKhJugEDAykBVyc30CCQeay3BZGwFiEBEsR6WzzoAQfsDXuEnQF5zvnz/1SXB9Se' +
'ULyE7obf5Zb0SlBAXldGV83G87rqtK1FaJhtXuiJIuW22NJ9Hc5xkmPuWbY5H0oA3PvxfDhhLox1fUBj/aasBbyaQAGiqyaeoRge' +
'S4IUHssf/pXViOO3/vDP7K/2H/69zc9V/VdwjpIl0N4QxRaZSODhVQ9yhzyHHnsMPPYY8vmBs1LfJ2u4/jyFbIqfoXL8Gf6CCtZS' +
'5/r75nS7fmKvoPgdlHrF1s949gQapB9UNV3DLWkN0eTsDRR/zdaKMo7PoOcE2qDCx6cHKjg9PgOyKQQTA/IZy4AnoN0aoYtKlfbF' +
'JEFY1cvhKqCiO0L3H3Fq4K9n/Ev3mH8KZSmcOFkqtL3ucbr0klNVUisVyFLU6lS1eskZn6kTgS8m76uziFjncOLajSgd0axLpmJu' +
'jR6sd3u7KBiMFBqDu2WkYg7MPSRbcoFguNZFXFn11aFn2neOlZLfaeslvrO2bP/QBYrxfNSg48no4U2N4aUmGdAz5/CmxvBSk8jE' +
'd53hvdfuGsQfNF+ettwfAR70lptk28k9QYcJFtZa3KQq96vQxU8AK+I58tijg6X0sSCPPUK3F6n+zYPxiV27KP8oltj8kA9UuSeR' +
'Z9K9NKpmxH7ZLXdREj5GE0RlzSpxGUILFQf3QzelvPDZsczfMnAcAgcJwZuBTa8kbqqKtH172z5BojKP7Z48tnv2WBV4rAo9rKbD' +
'bXegsIEvkNvuQGMD347htv5spjHcffYEH1WwZSogEF+8hX2/Zr/AEsBtd9Bui7UhR2av8NUDtP6Gtc/UjP5ijWpW+KUMGxmYYCqg' +
'2wrIuAJKrGDfwWdrEDZuQ/ylurgzBiU3E6iaZD0Ze8WyifbRvtvbzGP7blfB8Wv40MFbfQBl9k+Caew8VgRQcP8seAY8CnmpqSoV' +
'8lJ86+20iLymRosLLPBtETxhlXBLowfhE35tKgX/wIqne/7l59ire0Yln/XHz/gYiemeE9Q9rNN7XexwepbdhsIfyZPpvdHAofT8' +
'PINmzRrUIYKIIWwftr2DnEFsoZscy7+jeIwcd/azxzKIrXNZAVAJSi4hoOB8HFBwDmg46eYUePwK9ag0mF0VpsHR56GegcTWas5D' +
'qzhkXeotHpiF9dwmQutpqD3NKEQrDhEMhzhpmm4SrtL4TJRXQZKgxjTiKJlIem4LRNuBOEo+e9rt0RIouoGU6oYK8lh+UgtPV9FH' +
'zVpodkSfKzTJ6UP1Y7i/Z4bR07hsiwMjnDvCFCFZFxi0QJl0z9CJs/bYh39rytZjx/MRZW9SNnqQwqk6QtZ0druqysNbNvP9wKbq' +
'4rnQrt8eK7EqLA/AkNvmWSfu+oiKQg0WLOWFnUsiEzs5xtkItXwAnBMqdspw2OIvmB8muhSnNwI9flAiIRgTcP5Cqfr3k5Q3IV4G' +
'XYGx2/dZNsuC+MZV91zVHV2uqStk8iB5u95ZopkxwKhKrXVaeP/JgDA7A4yDYIbhP8NCXXNZkB28XPCeBka/b5FogNKThN0zGKpc' +
'3096LvZP6vPAjxJeXk1MTwvwGJvotOC4r+K+WRfCL++etklmA+3cgv8n8OMP/9bAnZMM1tWHf89LiXGqjoSqfvxbawOhrMb3j33l' +
'7GyfwNw91qXFoiNcXqyex5KbqjP2ioW+cVeSdOK8N5q7EUghDeWeTPv25GXSDgVbU+TNKVo30sWhXOWml90pGxVM0q83CBbqsZPH' +
'muxkaHWPQNy3J6AOeIUSIzlBwCfsFVv4ESqYTM3pEZSs/nKeAL0GUrMqdKk/RVQHY3/3X/7222//9u+//TX9+U1TH9FXHyIabs8H' +
'7tRGQgdwbeVVoXx3pd8rF2Nk1AGLZuz//r8YSfrsfw4W8BcPUWAx/MEjBdgU/6JwgWkw5+IQXpamwZLeUbwAm4b0pfT2Fc4d0yiE' +
'F6f6WLNpHHKTyFf87b441A34rWKsgh6mALJ6UeKvv9KjL/7KU4jQ+/MaJW3uTq9kOxL5MEXK66r+MdPclPOiOdXthPfjp/AGxXUv' +
'we2YjJHvyhaWAJW1wm9/fw+mwzYjn+QGHKMpVoKPRvPgB1s9zY4nvc4RK648wb2sPWWtz/7zudiTuwOlFRD+xSeoNGNgaapb8NTe' +
'IpwqxAl9x273Wfv29a6o9sXp9buyrZvXu7o5tK8p1EA6tUDp/+nrX//6fwC3Kaz35lAefsxu7nlo4h/Y6ly9BTYaemyXlc09BKYe' +
'1jceucOXzVd1dc9ufhbEQR7B43xXtKd7dtOemuwIxSAkYfObrKzaexay9zQNN222PzdZyRsSzQT+TLVDQQw3nt5MmM3WQag1cwRB' +
'sL3xWPu2bOABhNdUVdbcyKby51XdbMWQtKZkSzhD3SEtgnU419rK66bAUm2R7Vvwhz4XspWmPpQHx7zFspVjfXg+ZWVljihaB7No' +
'5pq4Y3m4RylpWeQrNZx2V2/Ph+5wAsfM6Q0lRRzNolFT57G84Z05H1TL62JfH8q6u2Zz2TJSGc6RPpH5LDYWTU4kTIc1j+X+WEAY' +
'RIPNOFerLtdgHTuYEzlbz5IwdrQCh/a3APlgNrQpDuWTY8HUYHASOmSx2aSQ71q1s6GMIWqeTuVJ7SBtCJGsuT2Wb4u2U/VsNcuM' +
'iWrq/K1WL0QztJATCGp37hkxL0a1i/VmCSmYZbWrujpp+6Nu92XuWFZHreZEAHaDQbkZ7SL48VV2LKwZPzZlu89syvWXiwsbcRYH' +
'mbGy22JPhdpd1qztnVjkaG20xuMvEweVGmQ6m8VBrjWzr2sadVUftr+iT4EDZdH6Rh/Uvm7gXm4tSqpW+3xw0Otms05iY/r0vbar' +
'98V+mjUQJHRzrwahk9C6eO4MIk+DWVjotUI5nTh3fGvZ7EP1F4t4zKq5SPPlXO8v4HLjLK6KrFlDkfVyFSeZPYh1Md1AAMjNvT49' +
'ajXKhqZZawuAQIKV1lbW5HzFHaz3ERSbTXkoLJYRKN4LRbpDCvJwEUUm7y2PuDHlmMIsyAPc7lX2aLe8yk77zMWLtcOSc5DOcTk3' +
'aE2WA1VGVR8d26c9H4tGNqc1Ntco7Vg0I87mXVlUGg3X0z2Rr7VjFEk8lv+UNY5TfxVm88LFAuT85cu8WC9vwNy/4iPyOgyCou11' +
'LXtdg0if73Q5/mv2Rkks3+c7v1xr/vVfS3eIrx9Enjgllal0Iig3AeI3aMHJjm5JT6YnqVAs8OnmYhyfmHzn78B3GN1eaphF9rmc' +
'LUbvgdnAU+I69BD5ATwkxiChIPjLoj3RSziAeDUozMFTfrrTY+SY8JRYp1kRSIHwDiU2Zoggn1gkSf55+c5HcY1CHiL87wYc9sDD' +
'0DhXSdWg34cwQheCqytwXwOZeF+v69cQnuuzv+HWB276LdiHfzls4QaNGeX3GRfS20c8p8EJDwJC8xI9lnjE8gxt63t227342LaH' +
'R4p0gi7d5jvA+vMgLhds9hgViu140MHC4/G/HpP+KwAtus62GVufj0AqEEP6Oq/3KxTZ1+es5UG+t+d9RuGu6B74JyHjM5YBZMsB' +
'LbUi5BrTGUDsG/hNYdYgeVdhN+1j3azl6oFxd1/kH/7lAH7xGDbX8BjHTISVokNh3TQFxUA3xb5oWyMbHLbzhrWPfrkmAsVRTdss' +
'b8pNmZc1EuvbQ/muQLq8bR8RuBRXn3oE/psVVVIVB3gRz5S6H6exPGyxAPz7C6a9PTa1fAMvP+dRT7dg3cCnYBuB1K4UBWV6OH0K' +
'izPBJUJdwvlwo+dcasHMQC9hZLRRwNtMNKcKZ2VjlM3KRquKO5RrYVQnrixBrYfW5vnwDbpHZNVb7fMaom34huV1gVIR9Lhlw723' +
'usnPsLIJNDENMV7LfAM9wPY1tMPz8R/ZG2hPcrfykFflQSUPo6v1PVBIA8G1QEYE0+kRCWLAOhMFdVqpiuzwGzUQfxbJAfjBnN3r' +
'qzgFZcgdLe8rrrP2tRyGp8cSV0f75HbqJ/wTWGbZylxMjpoT1MBqaUl35fF3qmMz2a3A6lSguhT54M4sE6jwWmD2InYH86hR8A4e' +
'T4OUXoCfMrSGjWqLgtMDXQu0Bfnld3BrZk/3+NEdA/h59nyPdd7xWQBKCtn7B1owUqgo8FRtAb40KpuyxKgMdoxVoaquoEyYem1g' +
'uTI7B3NyBztczhifLFi92QTbmkYBTQOGZ9kkHSVYkpi+2P/Zc9/OmUWq3DfYlwxY+xSd5je7e+ociGjQcsree2y1ozBP+PUFFKY/' +
'tk15DPkf8nzjjPJcVffAPbKmqR+FdIEwEMX6ntxJQdN6/J2o7NTglXMmhiGPjKzJfwWhlRkcBY3maor9/OV3/pMgCISvPmCUXIO9' +
'/+V3/rNOLeIlLBOejsTRxNw7XN6aeusxZNYUJ3rUEgSxW2LkwLpW9eON+pyxb/wMue/Un8UP7Bt/sxOrHkY0scGSLykypfdQaCUL' +
'wXIDqVPRUBR9/6A1AFMMXQQP1gRUoaKLwLtBi3rPdPs1UOrtEYzu8O41A/RPvTpcKFmfTAzznmIKzdG2xwL0OH/8I1PPTg3q35yz' +
'4M/CByORUvF0Ek2FKTAJ0Fzr/Q9T6L8a2xT4QJioUjQUKAalFxON/u5ZsABfx9AuzQceJ8bA1dIEwIWKp5OgfHt9kN6RKyXwJ1Is' +
'DuMXzI/gjMP+LtCKos7MvjnMn0+7wk00ob8ArlxA6I5PjWEvxVbAgh4LkslAt/zlYPvZU2Gt4C7b7yFNtrtHMe9Q5CejO7Q0+nOB' +
'pk7ZZtOzhxZwhLBXYAQ2NxPcsHAzRZ3Fks0uBpvNd1l5MJoFbyTU6iIGTIawOwVT2nSRGQQFPjouboXQ3NRrQmY7TVSWMzUSYMNB' +
'4CfWIAKdgYkywKg4q4gWkvsbHF0UC03GMJIAAJ2wtUeu5FVKTb3ngPBCWqkgMIfw/WsIYLDPOGPdAn+ZSKoJe4lmbmxHPGHo61B8' +
'LaQtUULM3JfA/KcsxWn6Epj9lMU9kzFMfafH8rCqQIFnTQheKmAWJKyTgML3WPXhX/blgd9GJF00H/75WK5r54yobQR4EmCzS3oI' +
'OjYJWqtK7q6Fb+z3YHCA/DLh3F8ftU7w7RS/DfXEeJ1l0kicf0xim1o7jbqNEi9a0LeHc/62skaMx/r5kBu3CmAs+Mc3f28eiOIA' +
'n9tLBNwIa3nFgoV2mouHUe/aqTkBHAlRnteB5E7HvL4PeAfkacM/UpPtHD9qkntYeSQXOx5a7CFW8gfYG0V7RGBshPjK9seqFlGu' +
'eMNBx3BP30HuLREq2ksu9EfS/ryP9j+xZoRgFv9wrdAGHBeE6AHZTQngcd8iB5r8xovj2nLRLfhJhaxp4McLrJ2kbDhvEFXTIF6i' +
'tSgG6IgKKTS2pJsAKznR7Q4lKSo4S5KXCjSBP4v5hOJ8XeolMYVpR+yaaz2L459OvAn4Hhvq05IvvRAvqBfR7KVCTeAD8Mu1qzW3' +
'1iox1up6SUeKMIBCe8Z0wlxjJuQfBCSsId4YwaYwxAFPf5kU3bGrIWy7I62Qx48fxO4jD9mfrqh5f6X4orZvmji3r2TWcV9L5vad' +
'BmK/h50PLEnlBcKF6m4SurvLt0Ewc7VuiAEvPPlDneMaU7S4coaSoQkK/SR52WG9qs+HvBCntaGoA5JK/BhVdaEfuk7uILQGx/dw' +
'CHdhXrV18eZTHsadEl+oSmVTcFhP3/CCD6Ru0P7+0vobAZ+1J5oe8+pTnO+wfqqJor4zShzhrotWPFjncpgQew/hrGwunMFKVRCn' +
'1pkbyk1rrVVoKknm1tnKu8FecLaq3sxtEorFTFhHUzzcnjwb9RUMEnflQeTQNwzUPnTWGXePzsWTT93Mam85PBhxqBkct4d3RaRr' +
'661Mnkp6R5PEPjwQMc2P7FZCeXRcaEUcFmplE7uuVHA+i8ymQYcCBS9YDq+LwfeNrdu38LGDtw+1oHi7GtiiZ2Dz/oHNzIFdGpfO' +
'rrV23cw2tZuNJYu1Oetgo4IVGhKUexqjsEMOxmdpDxkFNkebq+nX7z0kNK3Jlx88L6vyXVNIEQmth4g3cQRTo5KP6Pq5P+q3T7Kt' +
'PIzjjWHqXlq6fO6PqAu6Q9OX4s+cIc5+GoYYWD2INHnBaHYs83KzxmXibicIBxqKfxIuOetrOuhv+lqG6S9CdyNzq40xnNMpzyN8' +
'NEUkZ6ih81h9WJ+r7LAWuj1hjXTI76GfuEyfgR8TH7b3j6I/Nz28TJAPOzwlVg3NNcGz05AtpWI0Kn0X966mJs8HHyHPh93FDZ19' +
'/cmE+PTiLMXXzpL7O0OmX14v0msKls69Q/VZ3NIWIzqdqi4LLVrUv7DQ7BhxW+to3HNB6tBPz3EznhoQTUColEF/xret2Kbo/y02' +
'63vhaiA9TU4lhMeQKg7BCBDKG5DmwHO9oQhiEMX3pFh9rblh7L+u8wwOCYERzLjYDmXZpzwM7uc/J18NhNQEtw+1tFoV4M2DiKaA' +
'2UsV3Av9KgTPEqZ/9ztyQaF73ik7hOqmJwpNPM3MK55NPNiv4GgL/29EWnUPUxiCbJIPSw1CLJko8aAd23kmDm2jdY+1mX6ayxcP' +
'n3TNi9xUnUP8cCB8EriJuhUPFaHrZI43RzB1gNoYK6Cv+Y3yDhn2lGpJuBMCpVc4aKkVJKNHNx5l9e4qJHl7d294b/25vL3eveGd' +
'FXduNdldfmWet4LT//zn3PfpU7fvk2OVJPEppyLTWn/aNfXjFwfLr0lWM2Xo3ER+LugLgf4q8i03gRh3jkg4TCwfLAoRjQ2ssrLn' +
'8bJkyzBXXTVnFVJU0HePAV6h2+LEIX+EuGxCIWmznEJzmg9/edIQSUz7jTEJ0bChbaEb2qJBjUKn+jumaYHG24eii/YhvR8aQSJ8' +
'ATqYYRta5eAFgrVq1aFnyHvF+sTRrJHfp9DoxOg4rDt2fV02PgTh88+wdnz5zF8+q5e6n85q98umQGgiytMlNye1JT1cRTFUEWuU' +
'QdYN8xQnAedWOMB+DkLlPYsmhu5mribN1NKYdS21W7xdXOcf+jfiHNZc0QK7OQdtdb3NhHoi1mlDvo0c0sF7bf04AQomrygSF/vh' +
'E80T+ZC1yjeP4t9yyvN6xAxDtzz9jQcna1l7rNwfz1WrnEr5zY8Eax7Uh9Aba0jlARmGILsQSN56biH24f9gdFLzjanB+x1+Wden' +
'2+POZHKtgSp/3E0AAXVz0oNTZ9ohedxN7JB/tUXhVCFnuvZJHEjyJRgdIjxSsP5X4p8gUGVOdXHPT22qwY/hLAaHUQ8h7QI1VI/d' +
'BeZY6fRv7rFmsX0frP27KYqTLo40E3yElLO5NzRNoCbEHkGINFYcoOfavUnKYSqKxaqYaNhB2o7mFFlz60wETJ0qDXmlM+HBP/if' +
'6lynpin8ElV1+mcaNZEyjg15FloCz+cgWd8zh1wOr8CXNJBMuTNWqrQzyEAbpBoD78EdN3oaYwm7Y+FHht6moHra4li18UiwgW/+' +
'Hlm1KxQAxkmjBffoe7aqPCkOKK9UPCW399y7jwLq4P95L7OyEYt3Pv7jPbmfEuu85/965Jd7T/945AJ6T/9ID/7yyOdGKqnR2fW9' +
'x375HYgAHvvyO2B/HopWJMyJj7+5Z994cHLcw/95/AS45/96OG/3+P+ePGKVQGPFAHS87zNMuWwFcVC4hAiceHBNb9bsa4qtwF8i' +
'GAEiwPBBqN6F9DIMMYqnqmHuIIICfmmveMXtWwiphCCHt+WBXhfpKk4hECfLweGGasaf9H42KxKMncO4CPpYREh0iq4iKMobq4rt' +
'PVPBITxei3IGyIcipMd8rAKawEH/Z0EYZelGj+1QRTF4Ckulm2Aezm+Mtzw+iWqhkCNGh7Y1QxPR61Vdn67o9ucq5OxC93hIl/EW' +
'A83wbZSFcTBz1+GeDaOIjLz52SJLwtkMg10Ao2MdpHJBsmbvGpk2hOGuOztHQ+hfvVuD2jazfLbMbibOqsxZdQ1TX84wChfhRiyn' +
'tVHkcm7qphjf3d5FvmIUatp4gKPew9BBcduqfle8bGF4C85+6HM1W2HUuHhvj4fzAH08t3po1c+iZRzGONcyTKrLfQCFZtINizoV' +
'AA7CL04yV9k9IE1nBjQVJUaT2lMxP5Ctj1ABDpioD7EEUGhsynUNJ4QUCVHywTLnDvA/58mQhBVBQXce+9pjR/AvhPAmxM34ogtK' +
'sqnIW7tuC19EbYQQMoBPVCQG/qndiP0UsVfUFeQRUG2tUIFbvdoQgzYWfoimduNV4OPVwteT4VA0DJbCg/P0JP7clUf/SYlzwOuy' +
'Y2HKMfDkqxr93LKKGPqD2jEEVVtlz0VDFg36+RkL+U8dtpbHz2zgdgWT9YrdUnGaGD8F6fkR44beFZ23urOjiZ4iof5FedFnSYT0' +
'N0bnAZx+5ymg/2vSYef9Aro2BVE1io1u6IBcb9gXeqf95YJAdfTyDrRHDQloCleo0xNeBz3lfmgU7YD+QETOFC50r1i18TRH1TuY' +
'zFcoV5ODRRjyMvhBhH9gKa0BDA/1tchartqgLdcUmPMTcQwpc3VJqVJBKDH8jjTqaHMijTZnn0HiizY3iULdpWZo79G6CnehHCYV' +
'3cmDGT6EkIH4wfjcMS1Q2x0YP6IZjDZVoyV0JI9RiW7VHrQ+hXuFa4KY1Cs7tCzuBQoxRVnMJz+ES1ywUJV7aOecsmDJS0Shs8dG' +
'J5yEADMnKkGHmaVRh7/w2HTBZ4ToRavz/TCRzTzAhp4CXYoQMIMuB5BoBV3RzoD8Bx1A2Y8AlQ3Ae3EAQXZg4+lbb25uvbAzxJ55' +
'WShS8bg11N58wRLWP+Blgln/7mMOwNmLoLPRbHLtYJfGYB3r2TNYoCm+VWCS5CgTD1VSU7B0cfILRcDP2FG+/8T8l3MiHv5ukQ05' +
'O5+aoioPuwwjASCNtcGCeiG24pkXLGeev9TnTbErDrzeAvL6Av612ZWCqgZGSmkG2xL10wsCYAeOBcwFuTKcdcbo8ftn8p8FDqcq' +
'SDDAFeNZoxSzyuIxCevDz0Q98EJBgx2fALnUY/4SIxdL9tegXkT/HOdutOe6c5DZ2rt854PE0pqywabKjoOSSuSHKKnMu5JKhC9U' +
'4Jc2/xjGjCuwLkiUgF9dSaLdAgocliIZAXRdTZFhNAF/7C9UmgejmUdY5vAB/v0FtvZYTqc2Q3JKGSQdgDREV1oPzZhsClVhRO7E' +
'XQadhnmZcGJqo1zl56EsP0P5I557LLb2kUMAuXUiLfgLkjPDieqFfaRc4hsw4ehQQP72WEs8jnfQp7co0tB3GPcJiwUjk0OFwxjJ' +
'6hXQMS7hlNbQnjGqMI5FhZFeIQoR+Dh1VbjEoGe4hejdRt3zAeH2uZjTkrUOzHblYVNgSlhDyOkfaTR3dgy5JD5OXB2bk8joHGq4' +
'dNe4EDXGrhoJPTKdjF2gmWgkNBqZDS5QTAK6s9tB7K5RTkToqhFDqP1kZLdTreJUzpIMVMcycBJfoNoLMkwfGv5o8SVyii/BRfFl' +
'YG92dmficUeN3nG+YH/iYXTd/lQ7NPzpdmiffPT+5Sfb1z6gvHCRgtQBmEVj/+G/HUpNWYBZN8ib0HAfPD2G9hGY+EjpSV/KAI3Z' +
'o2oEmL1K/CAII74g1w6nDgBB3RbrnHcTOJRSLqV4FEp34lkKYOFnQoyj96FWmkp2EiP0wfeqw028F8mGvv++0w5KVmZDP3js+yld' +
'nlS52FHMNvN8P43mF7/6weq1CRGMpGFok4SW6vb3ADp5bjPDgUegoLE37Gtf/vHHPwK57fA5HM0SYgje6C84mNHn/CGpMtBqqpQ1' +
'slYwhHc0N4Oii/gU8iGCykX+ab/m6pJpHHssHZmzYoFXC/goGEF+qSw9F9yaHLnodgIX1igcUQ9doANFP3TqcJl5Tg+mSh730G9n' +
'qWgAil7o6ZQtVP2RuAvPR/Quop3EBxiJMUdx59vBE6jv9BlzcQ5dJ0944eSRwvKO34l2cCeK4F/7TjTi0hnTsk6hFpIi45m8Le9I' +
'QLh4AzUYEK8KGCjJLeKORFTEr6OyKDw1d76x6uMuppIhaNpkDKgllTLbVOcS0yu2iHZ1zFiBAFS7ovnwl1JyCX6p6qjyr8qxs+wu' +
'anjFmdFZGw+DAEYcGoG120JxQwWqlvotsRXT7lYjF7bBs+Pi6JPERdPRFWMdxVn03tuElnoYS6wRmpCVF47xRr3j1XxfPxVU4eTr' +
'KHEAQDCeLAovGE6QsHOVPlEs9uyBfn1Gn9Jf3ev06fGdpnvHL8CgkJBwx05QlXgKD8PgokKeF1cCD/YYDpYA4WQ6L4BR6Qd4fwVR' +
'jHg06pGjzFxo7eNrlPCKPuaSPWE/EFDhkjJ+bpELcvvHd4ItwSl0qiyKiXTxhMobzfC0TtNQfqxJSugUhEo59TWBzyeX+mrKfnQl' +
'm9sV4ekpz6wwuDQng0fYey3N1CfK20ulmcrA7+uJnL5EvjqPPLiKElLZ59mhwOwc9YnDe0PRtq6A0a7K35+h2AOrpZMXBP9AvkjI' +
'wkRuZE5z39eUREq39u3Ko8c2NaRmp7zftskvO7xFekefEijoP6FXCf5Ej0wV5QnlfwSwxre3aHbD6n3IfAOVwN/049njTqn0/yrZ' +
'TfGkIW0VTw8ySQxa6dBCh4nB9d1SFVtzr1SFhvYHMJ3IR/CHSsXH82mZ3fzRL57w/589lvhAJfCVxyJ/KX9r+bX0AJgneWXiNet1' +
'/ejv8DckvYr8VNYVAt11K9SVNUQK+olqaYg3WfmUCdxMCKYHdY75Vfek6Uyifknj00iPzLxr8gQG1+wX39uqojneivmBmfHRTzSA' +
'2RDvnsV8+dGkm/ytW0OaUBWhq4o0mfQfS0LWkfsPN1tTrCCFLk9D6cyqODSJiWsWhSYbOo6dTQSBgNcjEcXo5IQ9185uAiUVMmO1' +
'H8LRDu0DStnCI1WEK0GNXuFrVaGcOWBT4MFwgERCmDNijazJk7wK5MNaESSexDV6IAMXgZ+U+Zf7leJTfpvUEEQ3YI+g9d48i2LP' +
'OvhmffrKzSRWyOGmQGi0LvDAlaWE13E5o80GAyOAZDcwgUrN7ziFsGwMtIllKWwCRv2KKJbXFfP38rCR9L6B9VrIxvy5cF3mzren' +
'upiQuKmcZwM/HOzRHVvKCgM/dtdInbtjqex8pLdxqYUY2fszAljOeVWhc84GTtQxO8AwFqLQPIoT8YlPxbymempSPnC5KulVk846' +
'FdGw78CA1VNRbFVkVKGo7U73uLggjNicf5hVQBR397LxktuWRdJzx9SGnbfdC5LNehbJQ0e6Eji3xHqqrNnWnkwmsykPGUKA5ugK' +
'VR7Aob7Nylrgrdoy0m/qpq17faJs6ahPvOAgs5oTkmeAyypPJUKYxb9/STEJcx3mF1G2fwsLEcgzAmCrS3q60KSUXXmER0s/5o+6' +
'GLzYDP4hUYP5XIBLGU4Se43Q7LrE8bUPT0Yq3oDA0JuUXOBwAsWDTgnySkItUzQ2YSyKbKjrOP4WWBeX3oDDDl1yrc/QURyTHJjP' +
'Q49FwcV6PBYuoAL6+I4+xni4UZ+rLyIPkYispz1j+oiNbm7pxLX30xdNP8zXzI/HzNjcT3tmDCsYtf/Tji7hax/z1ZCCSWX7+eMf' +
'mdAyKMKVSoMjVxkcK9L1HR2qAvReoGW4Q2jcY4XIqHOPHR/p1W9JahXvtAjujoRWsb9mYY+0GPTI3Jfv8WIxjo/gGzF8FebLcHwm' +
'+Ge1FI6POZtWJUhG4F/Hfjq+KZRaVD9xxvoqGuFfNc6tCqUB3dPATzq2p+A6vwBzCHIA8SV1rjkXoT7txL1URddoZgn+/9iUh7w8' +
'Yu6APXtXV+d94b6srOr1s2DUktJQ/+OxQCVJ7Zd3CYecH0c8ASCcaCjO9ouB+mcehy/XCIIOMq58EYdif2068/HU5rS4OBlVxNvk' +
'QnWq5MJiTzy1tngda3J5L1/nJzN2yhiUx5HX1QwuQzEh8fD86R8txKzjFqa3ciUGe2gvYCy+SvzQY+OWd2CDDrrvxb2WGZPgVdLm' +
'tUgnLqB+7/Aivi64q8rBRs2/+pYQpmNvCQNzM3Tu2Z9BKjFa74VjA4TdDXBZjiH1vCDQqLsPokTbCP4oAYlTMFAIKXNtGtbHFEly' +
'fKmc4mDVDl4NmCwv1jfZeyiVCxFcWj9jvybiM02OkfudXGrdi2hzdVQJl6e6yUoI5tiUh3KtA9UOu8I6N9P8ZaQ8VzzIMFW5JkOO' +
'3p/rCS26jG2hVTrsO3F51QK5Z/y5foMU8+/bNOo8RgFjfLX+8N/2xWHkLIfzQcOblCSzFUmS2Yq8OLNVV5LErBgA66V1k93BJ6/Q' +
'A+ZqcU9tUciekY0T/LJnOiosyiXjh1WHPX8d4aOFy3Ur1KO3eQk5Nc8Fe80wyRu8wCRvE/Meiena3N7xl/lCOvk45cSlvbAQpBZ2' +
'Cc2Y8w7FXWI4i2Sg6jtrOfvq7lFbc/1/mW3rQ1aZ0409EGhgkEZ0SIFshD1dOXOpOAaCrvbLngwcYw+j7Pkk8jg22PAnxmGrWFAy' +
'/mi6kK86TF4qMvxHz1Ccoi34qilKJZs2WP/AFCkGAHo0vHNsyneapcmaQciZG8yyEfnhLa2CuJ5y++JICX7KHBqGvqqsPShKh9q1' +
'4qK8r90NOoqkvpoGReghX0Keg110OPATbdygQAOIhNBPrk/DvkjsNOzydJ2rNrBBUDxb1WPgHESooOGRq11vCaW/Nfg/xUZoCIWY' +
'Uw5UNdYLjojWd05k7wwh4tRkhxaSF3dk40STfinbfVOfoKA/D3t2fY81zyz8bZGfbiGHAKaqi4HEgsVll9Du10EC32IFeofANbJu' +
'urzezgpupRrXzWv5Ew7md4JS8mf8+x8pMZmWle8MirQ3LLBxqEAe5MDp7hMF8z6SV6f2FDKzdh5Cgl4LilkzYpvz1T338czkhJk/' +
'wVA8rvfGzusEqblEm4xog//ddCu67fb+c7Rx3Qskrk4jl5fZaiMcqKUzrdiFnvjBHoexKB50lwv0DCl235IexdP7vv6Za3nZAVp3' +
'gaZGUeUQg6tz/oS6SHCCeKa/8f2d9n4q3//g1AleZG5pokfAXehLAAcIPg1k+/qzH/rdfXSNtDZdPKv6NXLuwnX/Hfa3UIpt7sR6' +
'5E6sR8uJ9dINo3M/lFdlSiJ0LDlrGLxxaJfFufGZ464Yywb6qu8jzbEbkKwUITeoGvJMz6JRKms1b99/P0VHpRkQhfo1jT22gB8I' +
'q7j44Qd/Uzd/m+W7W+XRtO7fK6usqoRKFhIjr+cFJntHaLfvoQXcC+vvgx+4ocXQNqtB9pePXrhnJgan5PWTulpvI4IzzCESMOm3' +
'1TfDPA35JU/gYOYFMy+c9TjCdsj/sURcWwx5DNlnPPgxHNoDivYltUTD1I0TAvW/opM757o37XlCPAt8LAa5a0deJlAehVpXGecI' +
'iXlz12FkUzyIJP5ihP5NNeo2E17mOdWWw2JsCfug2jrCWAElrNpyI5iIY61AKKEpF+LHpqrr5rbastcUSjegH9FXDkKM16SNqp5H' +
'LB8WnsPqVeSRE/P1wxfoq1E9y/t6jzqkh7Yhd3uvBvpnm02xTLKbB3txl9CFhCs5Bu+lAr9m3E0Uz7AFp8cpG9by5eSoFIuNwKfF' +
'OAQNLTK/RWEZuHOL/aO/kh/Ozefox9LZcmaBvnbdq9rt+d01Q7+jIyp/Fs6IufRXwmcjeoDuXIohqMouzrr1JRLl6Ianjp73rvrQ' +
'Bb+PXe/KoloPUjVCL3Wj3nLyaImlsDWXwpb7qRpIJAQz/vdCimRmmb6wtm4vOXxUTy8TwTo1gdD1LJKth35qia1zW2zlpcb30ZrJ' +
'3N/UB3DduVnOZmzpJ8cn9m3243qXHUqvzQ7ttC2aEm82/ql4On1RlYgYcAOSUNHI519mLeBIYBv7cr2uihuzB78pnk63N9/daGeI' +
'JLtesjg15dGSbq0DjWDLugAIJw5/cCI5tT19nJwqdbdwj0W7RDJaRI1Rb0YfOQTUVGnJ3HX3qOTUh9H1fVpYPXKOlZJ4O2oeE57Q' +
'u6Tce8Z8ej50H+7r2vEUdTedpxvArywcNTd1/vYjdANB6lAOpFeoBroXVveUjCBORdxHTtyQmTnAHy54lTZDYVWg1L/GG1CrJQZl' +
'r3H5IcK2PXLRKUS0kURPPSaQpaDV3IC0bjOUoVoIe30+kqylqXnkazv8Hwbw5g2sgNpwT0esZPJAhKPIXr5woiwNk2IfEZ7NFCP2' +
'Akdu7U+vnmTIFy4dGx/a8Kt1A1frFP51LWoDAfhNyV4jFUK+3TtMwKwSQo9zNzIXsskmxAvMBeSPrRp0+cmqYSHvK1Ydi44j04An' +
'Us+qIT8YWrbYeXVx7kjQvVpX0JALSFxUiq+gp05CO+PkFyITeSJriichUMmTX4poXe0QiDPzHxzwy0JmiFXnVX36wx86M3J5YIKt' +
'6mOTBLsp0d34AX58hrnpNo6QZq5NN/To2LkNoT1hF3XdOT6HoHmdXvhlZob/C8ESIRSLXYCRjn7bQVwY2gRnwz07fPj3vCpq1mT5' +
'Lltb6Fc/3T6/JHGQ4CnIxLrJCM3IlJsZ9DdKRxD31tv39Z32ddjz9R0nVCTezveB4/rk3t6jVeYBRsP1cV/LVQC8uSACqGUYKo7g' +
'pmIJv0ezD0BRc/d3lwKt3XmsXD+Z4cEY3/MGntNBpSdNWWVtf3SWEQNEXMYB9Ekx5vDjFwLw08TN6lfkwUeiVegJ+vciYFz2DO3S' +
's3YHxsN2R4Y1D11qRPzXJ9aeainZwy0f0DTAWGWqUYqD3EIHEio9Dv2FzoxuUwouoU8wJS4FDdzO9Rdz9YI35wOG2dSPhpjTldAN' +
'HSlONIUIS4vJ9eCHvXu3qKry2Ba35nwDt09llISHOuqeYXtSFgP37lli/r0IL+wpjoDQHsu3RTsEvObCRgsMrqlJlwK8Tyj522PZ' +
'gzZ6JCsgGkUxOzEq2EGoPJI9ECdkIeQBSHULRaZEYIbhyDw2oeYpHckteZTDoQZPNUoFSRWhaI+anYXKoMJNfPlDB/+oe2j0oR+R' +
'olmEAvHMiDLSGpIlfvi3vDhiRqtT/a6ASGtIfc1LYgh2dqiPEG69l3ml7aCgL5q9HRIEfGmXHdZ63LTHINcKpogZFyLEg6UVeVKd' +
'6FkA/wK3pUiVyA6U9ljxrAdLP4ugMljEAlYHakUTbhiagdTnY0+UZNbszVDqrNlr4Zd1z2eAKm4wVnhghFnrA9QDo2MtsDrSQpmw' +
'hyIqelxU9UKLqoZ4vtquwRE7zVeevRZeVLVOG1dETyv8Qzlzxp3SFW1zFagJzP8eNnM38nkOW2z/rL1Tgc+Gm4Nbd76XqsZ9RwLZ' +
'S/3nXqoxrwrTEVIA7Cycl30G1qMCvF2LAyAXwK8DpKdZ1ey2PrPj+bCr2aZAWc/Am9r2UB8CxqObRiomHx85o3u1k3qLBKITkYrm' +
'UJHSBokNhqaC0Z5v/26Wt2HveCdwUZBcpIjtk54fTvAej22fdbg28bwj6Vy+IFwSimF+2B304xXdFwC9Y0vyx5wmDl4/q9e8sA2o' +
'wQnOUd+dqC901jcV9YUvsBm74At1Fz+NCsS1E7vAZYjAD3pc5DhT/lE/mwBc7cOfIVC++fAvAnZvnx3WH/5tdYbjp26Kapd5rKlb' +
'CKFHXx+48BSs5tj/edG2H/7SlBgWkQNEueb8A75AuUy4Zp9gvyqI6kdFte4Uej6m5PPY7tl4ogXdV3X9Vrzr5M/7nKdqMt6ip6KH' +
'wqYjU0CAEK4zzUVpVZUHaAL//fXm1o8W2Gvp2Inu9G1eiwNdhJBk2vRa6Bw7yfV2dHdP+DOKjENuh0cuqvFjPzCwd96WB2Q4wHln' +
'qhN8Ye/ZqWhPCN9CKRA9Y5kBEeGp7onS0viTammHC+BhCPCISC0cR8rHhpGuA26MUHbJxwwQO/jZE/kP0KNABum5v+eGHCqM2xQf' +
'Lvmj+aD7Jl5RZ75sjK8DBBmkfB2QVQigCTOnZF+NC7mICz6eO21hl7xCLgFYBNI3SdQ1JIyAT1Eiq0xFlVipvcJ9sx7yr2NJfe5V' +
'uzrqaj7zopkXADsLe9FYO5FXxH/chNklfnE7EW6pZOcTiwbjCMkhdTka0MHpARLOPBqOP+QB0pFusia/dfQJME44/xEOQY5YEYhp' +
'0FOY3rHmvKob1p5PZaXLhZf8xTXUejVP3MbJiZv8ejz6NXUqzfragbkJgpkHcNzOdhLZDrmY0gzMew4tlDGz9u3X5dsCLywKrFNL' +
'+6Q/ptQ71kNwf7CfQVKhG0lodMARqugB7lznNmP7D/8MEQgAQn0qtk1WGa7Dn4qOmXqgAg6qndSTFRiyzRWqoAqBs8m4x8JHZVO2' +
'KuWYlQjJxCs0UjCF2SJbL/X0QpD4B7ydP9dEfkw1FWZBHszUmjwXsCZ0acONkXjYDY8ONc88BnvAMGUtAk6lQKoGCAH0dB6qEPc3' +
'JogU8ZSSijHmctVkh1zf/n2IvgqtlXId0UA5Q+gwmuVHhOcUdEQvPbrbRoT7b8sLoA2bTYbcIwqhacdqEpzAO/KWL8i0H7gqJsDv' +
'2WQ4jO+QNeU/XQopC+KZl868WLjad6OYkpHYC3QyBpKhcRofDOskpJ9EMpyUf8R5xELyCJphqz7HmFd1nt2zot3UDUhch5pt6wpy' +
'H25KQKA71JjWsL44KwFOSXTRadk5J7A1zCX7+c+J6DFN5i8AfMR89BlEkGl3GzejnMuTS7jPXdSU42iWMy8Erm87HA+0EhDoVtRv' +
'yPqDIwSQiDeUFS0vBP9Rw6mUh6SApUTfa0L/VlmzytjtqanfffhTDSkhAbDw1+wfLIb9tb8qsmZtsutVFVoHy2P5TxnEgHwOuWPu' +
'WapSf6D+8jF7/vJCmjBQMoKM2Um+gTnHQs3sIRKYfWlnMEOkTy2DGQKzS6ihC3g3fKDki+Ax+af1dupH8BrEeJx2mIq70YDTO+nO' +
'RRKoEdPmFi9ThKUSAJxfas1SxOdOJHYXQJ5fgn4YJtzoYXyRtwSoW+6vgwcEW0J46qcXa15oZBvLe4FiV5f7Jlqjnfck/wovTp8S' +
'0RLedv8C/ISA1iL6OHxJEgWp2FlxC8GKGwhWL4CyplmANSQ7sGJdlyFPhLmBfxrrFGIRYmiazMUdXH6sobe6CTS8xnPB5GVT+K+j' +
'VUEtjR1ZRUU1beQul5zMFob0eCldLD6gAyVKDeXhx+xeibx3XP+ssjb2XTJ6YFz45VtQZ3gNWxEX9QsAAPzOOldqgdjWFIQjduRc' +
'1RDKu/lSKgDmI9jCkrMFDqlosAWMSRiugZdLJBN0T8AVkcL2onBwM8nrr1sPXfMRjxgKD3HV5/HO0If2zaNipamsQVN/zS6u5lTy' +
'V40aUtmHxctm02U9kWGTlr4KNU+QZD3yg/Fh3BxA42KlgVYpCg+PF2QRiBpMHQlLIZjwitFe3rJyvyQjNm0gCBzsvBuRy462rtRp' +
'4auuEz6VCiVVEGs2SvY0KvZj2GlUdCc09vpYr3TFUd9mq/OpFjy1zfbnJitft7t6ez7cs6LakzY4b8r2BAi02eqFfFUMfn7NNuaq' +
'1GcDQWlgvgKLLcrGLwtgM6V/jfg+1lqPRnERTvbDXR/cxYixkrUMPMgQ2EZz+Lltd+XbWoMDMRBUQgGhEpK4kq06EVv6WkG5ATC9' +
'F2Pp8aGnCM0SCmwlEZ1Ej6JLoY9UixKXAv1TMb+BrwTTWCsQj6h7YexEu2rteO3t8wjv8FFwLK4w1eRFYLFi6mNJsvNRJLtQ1B7L' +
'Qzzu0+oSI7hn1TljkH0IIyTYLWccE1afAaQaaBU4yKSPVfR6jDcX/Zd33COPFgiVMokjLPU618bQ6ascCmflUHgrh2535RD9lcOu' +
'w3LycO194U6hCJDLMbqXayS5RBAXzfVYFHB7MPdWuRyucDn6QjAK/WHSFRYkZyAAh4gCM+Mh/Y3bPqGRA4pjeMVULmZ4c1Z/huDj' +
'cNmD2uXzmEweRnQmkvsoxC2FZ8LMA7IY67ndhbqgGZNEENNkod0jHIpKUSf9u7KtG3HQC6yp18embPfZPXtXtogxfyjqw1Xne6if' +
'ms+WsmOEECbZ1eXTfaZZU8UpoA78dLSsTrcsKe6Lh8k4dqmuPM6+Xw2ONIfo7CD1/GU8FhjJMnPGI66M6m6o7ovp6EurZl/mjv6W' +
'iTgcddjcKaWZuuGEP9UNx2UclP68qKuPyc4zT0R4EGDHox0JDT4TTNA7fwmo1dJtO9RYARpIqBuos0bUwJ7mOM7bLmvWrdiweO6W' +
'LaMNS/lJSMvSm8naLW7Iwt9/T4npQo8tEYkhwNQ+eHHD8IqYkpLjXkl/cPuVh+ZxqJxbcfztLiTMA3X5gUfBD8LZVStlvp/ij5AX' +
'7EaEMONb4Qxrt/CDdYh10luPY52X8i9aT6Ud1LD+ghlUE2iMTJEcddhjezCVt6xg+/pduS+MROVCmf+rUcp8xxUa06+aSo0Bnfwu' +
'h7wxMejbjWdgXrd5/nzyoot3OILnq2tZoNxquCVuJN+fK0kjUq41suLFCB264Cap5H2Jpm4LhW/NpskOPxrm3x5uLBtP5VEm25iP' +
'0BlFnR5NmTzHRnyf6tcEeZ651uWiXt5J5ETe+a5mefXhn9u2zGtgWejTNRR8tMs7kvkFeMpRd9I76WY0NYwmQ/pRUX4plzzVligc' +
'UUdXwzpXOqdRnpa9jIhPcQMev6hwf5dVNcuqUy3zSvYeC659Hs5d+1xtdKmjvCZBnuHfRTf2Mfd+yOuDfE4smJD1FuIFuaN0NKQD' +
'dYZGnYTybGlpohH1dKlicIAXoPgvYy/tJPCD5lkY9iASEbEcy4NIalbVDRBHm73FjGa1OHCsxPR6J/B7Z8TMkYMNHAFsIIF/3eEy' +
'R4jdPZ4g7FpehXX4GdvdjVQw8nJ6xEhajcGTLkmed9r7EA3/CdxFrop9cUbpRZv0xpr3SJ/31OOJEl1SxIVdS1KCIcghtm+9rcG/' +
'dvPhvx7KJ31VNOdyroLYoAoiwR8uFcTmKSQnLq6gLrnOyg5w3+wwuU2ix7lA4SkBBQX+woYwVNWBDyuVeeidSyhJakWY1VU0m904' +
'YznGqUNgVPppv+woORwZs0KeiutO8gr9ezaFOeCg3VBYJB/ROY4oN6axO3Kv6tSfiOpDfyFf23mLLzCI98PBgbjJy1oiSDt3+Ij8' +
'uNHMmVkg+fhzV2dey3Hcv+sEnej7cEyEQo8Uv6ubQ9uVyzGs0CmYF+2xOEHwACCSlJumaFl+bt7VvQYQpwTtOljDzsEavkxrooMi' +
'6cGNoYxuBL4xp19dRLHVk+AahEeP5YFxJI64kpXEZpI2FjYFnAva85P+iJSV7m9lCrjvR9upo46FdmplihuyU8cdpU0w3lLtpiR9' +
'MvHyHDivyOsut14Jbs2h0lCPsnoOheNtajJutxOpZbHpGhLiC3iX43jw6inEvl3ihStkdnw4CQ1nSjEh2qu5eAFJay9qmD8C6PPa' +
'MUrsO192MbrspGMMWn6YmkMWi0tq21GDviQX9s2ox9yGkJF6jrypH7u+6O/qcu1+054P9MLFPcH5Z5VBDMcdJFqqM7iZnM4Z3E1A' +
'5fFjXWYjGameDi+6nA6vq594MXdNx2gowo/WS8cud554tD5A+OiJe/2T45ra62ImvwwdLDIdyyIpdezqK1s3FQqhMdJL5orXBQRu' +
'C9/a7Laqvy1VGPiLDaqhjvMkrx4edoIfKxSmFvuh8sF3eSz3oKuGXhg7/a9jnRH1tDyTsPN9Lb8f3iISDRN+FukqDuhnmiWbWXwj' +
'Wkvpx9X2mbn4LnJhVpqFphKwRn8d+6l4bRy5sozsopWdhhT5Fz4WJpy+9u/6x3BViiURSRV6aQjepakrkMoZ1z1stdA15mIUIUEg' +
'7jTkTOg9ASWKYkqDPrUK/fASC0aaTOwLsD71MnXMJQUgPxHGoq+PyVATjkcXi4TFPmKfsQX+cFvsI8Govvl7iEwrI/aazTXUOOsW' +
'jNKtDKi9ypyv2d0jZIWhItfANLzj+3TQkt+pjQOA9tUWBCNEjvdjhAMevtYHU2kBcRNIqBZ2G77MRBCNUGarO4J+AuuH6ng3eesM' +
'Hq9T19zF7owQXOkCP8JOofxGDT8XrPuyKKJCY2R0bao7SY2eSGp3aCGu8dbH9NJFSbHkwlv7ooYimnmpF8wvgJYbsOWRhC2PJGx5' +
'NOy0b+1Vw0FghIf+Hbb1SjM3C6UFPU+klXvZA/uhKybVUBpiY48N+fI9NleEHgi4pu6APAxFeGwE5jr5zeHfwkdF85qBvM7an2l4' +
'JRthIlyyZRgYWbds22SHddGy8pBX5SFb92tSFHLa+Ji+QHOImF9h00vUfudPrrAp3kkD2h1h5oz2HJcMR37fN4Dr5JR+KPrFZfmk' +
'M++mql5zqvB42mkgHPSM+piexd2e9ZxCGC097gwC7XOwMs4gwxF3nPA72jlJV4yF9jUwuiKUgE4s6ZU5zjuJnxGGeUuPS71M0VE3' +
'DMEIZBgT2KJBOcgDZH6tkxRCHfFjYl2fG4BouaQnMC5BmzAPgxx/ZukinqU3neCe4Bo60JyJZiNYQ+xC8lB3/MUoUULUID9XOBfz' +
'KwSJpcZcrgpKUc7XSylSqdNsjFSmbN2CnHrn8aMuYu5o8KDHf5kOpALjr4XdpPcMKrIeXgjLoCIwlINZRDHPgelgFur+ZYFLQ6dz' +
'2VC5YeD5TDWHlCXm2oqd1z491VVqZGPU3U2Vrp/7LSQUb528MCpzCUGZINDN3XmsPxkhofXS0BAZxoZo1iHja81IvdAcZph2Xj9W' +
'Vpw2fvm5OgcR5SJfZmG4uHm4eKBBhR9zlr3E0bZ7jl13inV9TZMRB6F0+rpjmu+NkrfC0SHLgXUSj5HMtOiQlzv6SiSglr2mcP9T' +
'duiPnIK17VOpmJlwLBdL5UiLR61UCKljN5z5iXwcGUdTTzY4y4cz1hc0lHqphWJTgWzB9Jtya6I6bv3WgNSVc6ENKNC6sdBGFOvB' +
'tPNxI5rrHjup7HqgybepMaRUBdaOy6Bnp+wYaSx3EdqleLNhd+6uqjR16PaH24i7loGXBEN1boNjr37msbuQh2OoHY5L8gUa8OsO' +
'0ovnbqxFW4qK6Ty/tl4O8PKag5gVT0dAa+odchcYbHYVc080PIf5yFAAnhaqgwcx5uYcWmK+dnmYjeCvURcDbn59uPPL4HBeDqVk' +
'XfEXRrB0H2SMHJe/kFcyBRqzGMAIso8BFDEsrbpII19UhQF30PXqQwAVB8CCvQlUREfM4d36Mk4MykgckYZ3EYFtAOgrO3741zOC' +
'M5wBJfifzhVagov21BSVPgDh6v7bMa7uvag18w5qzW9t1JrQBK2BIHOBu/tS555EWJ8jFKNeGO48H3HfTrVDXvOmBBfAV3y45Nf2' +
'W1FsOSaIWoOz6VSQSFWXDozzW+3YvEZAjKWaXPPzX4wMtdZgNnvnbUSsNauyZptd49EVgK+0vuJBbD1IlH/XrONSr9mBhVDhcTMO' +
'xidN/dmYlJNDaToWvbHCSjk80LqpBg5NNXDaFxks0L9JYXPn2NVXhONeAC7rbJvQ4WQ4SDwqAFDX3M0uMGT3bbfHshpFXjCHuD4D' +
'ywzT4GJcFfrrcNkZz+IpRTMH/pLy4YYqHstHW+8Uez0N8Unojsg6hY4kWU+R9Dc78YisSO3d9jkibwx6HfwwysqpuRtKb8NQ5uoK' +
'e5IpoOG1k64r7ObrCjFhlwQpOGEwGOTMAZwx+vOh63yOjnUwXCOBV0QZukKPHdHxBAZspPASBcwaKYtX2EnjdXyimjppvNSLXsfz' +
'Sx6/2m/EUNWj7A8ZARv1H/QqM6orbP7S8RDN0IPMmYvYLbJy/jfpaS4caiwgNNXkQvobGdUAsg+XMT51xcIUh01Rngq2LQ4f/rWB' +
'gKMenk4xDmZPrQiv0AEh+16DIc+aPWgP2+KwA2aHaI2boikOeZlVZOf8E/n2N4SPcAeOtuuyKT78+cOfBIKHDS/+2yI71gcBMN4+' +
'DoCLfyMEmW/gLiL+WFUK8DtHoP/20c9riANB0S9K8nizAZeguinE26agl8atC2OLgANCOgdEprxn+fmwyxgluPrw73m5zqChpgCH' +
'vozwUNcZqz78y748ZDqMYQdi8htIk1VWAvC/y1VJ/isKENL9FK51/BONPVPKLfm3SrzF8yAB4rr4+WxIgifItbwVlgOs9wadFCs9' +
'O4jtKw0f5QBQkZ2Kb7N1maFmriwOp1vK2AUnJf2a6xxg62fr9VewCN+d6iOUxSMCW9OQUTsFEbZAFfWjgbJBb6UcRH9r5xS3N8Vp' +
'O+7AnSmwdsZBD2jMqwrEwpnHvvGzwxbDrYriKP68YxjpPPZu18lthqz40S/XdL/I1tk2m7ZZ3pSbMi/rG6Kq1U5fNNinUI6tz8cq' +
'uwfU+jPQKhE2z1QjoXzzujmhb2oG7qkHeAhodqafgkFzJtVB60By+O9zL99U83xZJ2TMdWe2EdgCQ/Ko0S9w1v3ZXP15R4twXUxa' +
'Z+51bmzOgTn+DR//Ro1f5rtDKtCy52yrGnDAxM6nF3LvrSo4XKri4LFHD2MuLMhqYwNjab6Byde4GNzH+kb+ujwUWaNvZIiJhy2s' +
'b7buFoZGJg+dN34M6SXryvFKJj/APTr148S1TS/u05HbFERHwgsbEoer4oBlElF6Dif2LU44HAqzicdwFab6M5TCRlZLfbAqFS9D' +
'8f7jlD4uN8br0sAMz2UsZie6ai5j51wKRePgjF64eiBS27nKawZyYZNVQ95U2gkyd4VKROP5UWLzo8FJsAc4F+NfDI7+Enyy3NiQ' +
'26sqbp8Cj4HY/TiQBOFnYRzE0bxDGI8vAtqCFme6lzE0P3Nei6/K5keL5IxnccFT7Tg+7Y7j0+6cqXR3eCPCpFZipvwQjo0dZiAN' +
'08nDKOe4UHj9COI23axD4b6kvx2HISsX9Fjv90V1+zTGuwfn6gk5tYF+w2V6ehM5A6Wv9ITmxsMpmhL7UhXJMbS7bHNSNIkd/a6f' +
'MuEtF82zMAat7P9fKdSVmMPhAq+sJCmnhWhy2bIP/ZUs1uy1/vgCqjqiC++KChCHGQAmwi0NEqO9y1pmQw8/gijJSKSEBbixRJBt' +
'sf/idPvksWePQUpCONRH0OVWECZ8RsHSk66nP7xnU9aATgeUMo1AKXvGJ/D2Tryd6m9/eNmh6HKRobQSF7wB3UBHxt7A3oFG6ln8' +
'EcUef3pxt5yyRp/ldmCW4d2D+4hSmigZ91pKTZQr7LXNYocWqnRooUBb1cqY9kYqoLRs76RggwqttPExKZUiULDBayttvHhtAjjg' +
'EDpp42Osw5E2XrzohAoNIcHKVFtZc8J8jeuiPZWH+p5tsryAbGOQjmBfV2vAjWjqp8xjh6w8Fly7K29FciHXTfb4Vdasb0V64+yw' +
'Rfa381gGCQ0NFuhMlm1nyM6sFC5YjcoJ2EkGie+NGDPjkpBjhoSf4o4wBbPlFLTmkHN4+JqAWpX1Jr5x3RWSpPceoV0WKCtokL7o' +
'tpAPXxcwFAYFBOLb5eE2lIc4mjmeZrBRHmGLeOwZ/9jBHx0h+WkGLOsJSxk8HJ4/AmvQ3nXkRioF77FJ/ptq7AZ9GSV2VPeleqGk' +
'qFv1Bp721G+UcNet12v3plunPqL++ngf5Wy97GJk3DTDXozZn0BcTbqV+8uuLI9OhTgyNCk/y1+PIrn7zgIyZPwInqm4BKBP4Cl4' +
'Y4j4RbtXE2451mnC4Ux47T/LX4GYpY4+RP/oUTjGyrUe+vh9nzpLMuBt1vCk7tvsAGBZ65r9ptw2BfsSfWTuWcROWfXh/yxa9tV/' +
'+fY3v/4OPFcBEhphKEQn2wwBnyCTZZXlGWaiKhjigqzr1oP6q+L358ITeRHelQ2quo5NJuqgSO1ye84q6hZoxt4VzTpbF+y//y//' +
'OzuAohscZrl+tykIxaZoj9k680U9/5A1m3KPZv2qbE8N2lcRFA00bTg2kahBvDjU7Hiu2tp3HytV9tjeWr6VoNoO553zP6cQIPD9' +
'pRAg+uXAvYAcZzmG6Mwhi7D9H+boaWlwFVfx8+nU79qoTC6P/whC4DNpOtBX9sGsiow2sGYZTDmf61ta84ld4Vvz3Kqyx3Hn1jjt' +
'ViB01ca97+qja6yWKzLOLcfJZZq8zD389gpdaQAwCB3QBgebzVFzmqS8PLq55Jjk+viPo75EOAzhWxrwP6Jrkb96Mk7GMy+ceaCp' +
'GUpd85/q8qDdBp1XbYfO6LzPxKaUmxFQGoDF/KkDC+Zk+UB+3D54DWb50OWPpjVO+IKEZgQ3n/SIz/M4xQLtOuSF/y/3WjX14Z+K' +
'DlcEFtUUq/JU9Cc0MOKJ5us4C8MbXHTYQhdiSGABQJo9H9Zw+k2Y9sftFF1fpkuPsspBrJ0m3jfOIpaMd+kGyLMgOcMn/XBcKNg6' +
'iZUt+fspOouActxPXb4HzTMQmjgx0XGheVY54HintQ1PJzyMDrQ1Qhq2XUrEOcFznasDQ51ndWYgHrpM1VKStuFPaT0CtH1P0RFm' +
'7tkxwxdv2MlVeVU55U/R1jydmxRPT03QD/EB+YTYH+DTeU8sQ59MRy5x55PtYZcSjlP4MAQqLBhB6HSyFpMZ+THhCoNvC+LIVecT' +
'PVmgRi02nuFHI3y4eUnujD4NFuQ0g9BrsjIEHppbD2eULMDdhA6yBuYppOXeoRPeEid1zsIIkjA2id2U+MggmZ8bTKZCIsEt8GXM' +
'88EdByb3UsoCYW9fHOoG8iGLuSCRy4O4gqbccsnCY9tz1qyxpqzNWg92VyeAzhCt/ibbbovGkq3WKFtJDzIyxa0rjqpvOhA6XXCT' +
'mTf3otAD6nBwnvRFGk0Eqh52iVxX0vSADlbrCo93IsR0zN5AkbwmsbbNDtvzKJcbGvUCwtWjue3tJSgEOwN7N7KRJSCchadJCZwQ' +
'G+97uHOYzbIAQCuh18bSQ//3dZMXW40nqv0D6gvaOuiGFpD/GczTgjZsgo/JMY0wcdyhIkaVskatQlWfUZ27tov7jpwg1K4L+MEB' +
'29qx58TxIorhLdM4YbgFScjE+u2TPsVZ4KaE0PhYJXs+PR8L4X8Dv1XiukfprdDk9TQ7N3WTWUFix3NVfcHesG98+IXmMMh4//gr' +
'eEg2/nmoH4jliZaXapNYv6Dt5mfhbVO32Wt+Zr6GG1yhXTGGToOmXH1VV5DV+Xs4+9NZtqJw2k22imf4c77czLLi5gcX9orIl9iI' +
'hImNK2OiQ6rk7X7frMofPLIWN5i30HAsY11sJVnwclZHvaPtml8S4RddEuHX3RsW2i6LfeyIZBvEX8PVsvBntbaKLeMtFFtoLKaf' +
'Xe9ITVdEXnr4BcDBJF34e61pm58kGBfDP8aYmDs5Swt8s0Z/eQouleWSSaeRO96MLDOXVYHn/Susyhz4e2v2XOh273uF9kEtVuTA' +
'N0w/wqqPSzg1V89xqkxRuqByZNokwcZ0g+r5zPgKP7LbsycIc3ltQ10DwBnHT+bfEhHSRxRfVl0jC3Dd/6PU1r51isxTjXe4NQWS' +
'n4xVbZvkkW3DF/uNj119ErjN1Q8vrz5+dv3qc3uY1jmeFombCfT33dc9Qo0tN8RZmAexmbxxipFKU1SGxCTnhdpBCmR1qPO3v4Nj' +
'aQrpZOngesWC5YhLUpx6IST1Xn5U3nZjyRSzpH5Z9u5Rsw0T9Y2fNU39iEnOcUi/YP4slgDqkI2jgxIwUlQJQ01WEf56UnPgEFdc' +
'7gFN4SLxa3CZ1QQ6Z4o6lva5Bwzq/tPJi+L4X9YPTvu8HPGwxJLKXGIyZzGuiyQnaUS7gvwz6kGKTD+m4GD5FINnZyMjgDn3fEG7' +
'VzTbCcIjaRTDxutHh7DpkjXdoiYIrfdsfYZklHQZJfRr+Ac1Z3R5PSjJszfO55I1Kv6ouEzFF0ae4y86xjt8fICxOLx8urs4+UlH' +
'p86pFx1T14xuXBwUsq7ONViNxiMkhgGLm+zLQFH7Sqzc/C4dbRAwsj9CRAM6OUja1RTIeQ136uP5CfQn2enDv7LM8hm/BQ1Nne/g' +
'mJiY0au4e/XTcsxhCdp/OCzR0Sb8aQ7LzlnZd1Red1LKg1J3t+cHZnHIQXG7zu7ZLmtPwu7ID1KPHYuDGa1MXnO8d/yoTHn0/c3P' +
'kizKguymd91NUlNsVlU0DSmkTjwRUagz/SFGPo1i7rCf+9i6zdW1w2SuP1xS+5d0nYN1XlPlOJEl6YosKUX3z5SG2ZZbBg6hfJeV' +
'Njp43VBMFIRarMp2X0Oa6bqF5EVFQ6CAfLOt6kqYmMvDrm61e/CmLsFTSQ+Nq89g2CJKu317bjPQjaIGlLdj7dB893VxwLPPY4Dm' +
'AIqPpcces3fFF/ujUOnIsKXPMXjuHk1do+6ryZU4tr1WAoONS9VC1ZakWYAfn72hIeBfd3eTLvoHlHrNx/mKxu4pxQG8fYV+DDxx' +
'7a09+CDC/OugOhAz9IpplQ5wD9Vl4Z5XoXue6LHLQ6/aQNFbKHgHAQKiGdPtroKoOigqR1Q96/YM7fuXjG4T9ovBlXQKhFv5vb72' +
'Ir+sncXMBlyonqC/PO4awRRvVa0Q23PPpv4inExGGXhH2m4XLn8dA9ZY9g6iiRY4pfSDg5vNr+ynwzRrb2yHml2lyaB9iphOlCJD' +
'US2n5utW9ip9czifGFkXsA8eC9wK537rscEagnRiVBZ0/NfVy9QPr/X3StxhHhcNvvo5queSkalkKAl2eywdHrWY9gvK2CmwOysS' +
'Ihs1/CW0MxsjCZQT7TED4gvRV1ZmSdHdaK0CrlShjkqRH0Tu+sS7kVUBfxnun17AyEjaZ+kh44OigahjuaAsGzUaEjG/hjwI5Wmn' +
'heTuDe8OYfVYoMk9dgQeDakfouvOMIhYVFaUBeHIJ5gLG3F2E4+dmnMxeXjZNSrou0Z1mk4AImp009z8s8BPCa9dajvdgg6k6rXT' +
'oICRFwKk90Xbwh0CgrWUBwr6wcHFGYIUIMq6bKxkr2C4PhWNbaEP5hPyz3XdyFA+13ecvlOlmzbJdgGaSiFRGW9oSvbTANC0Isr+' +
'+jDwsfHtXf+376/iuB0RlCvN3CzX6hWV5X3yWAgnFtqAg577K1crTSPu/pHY9pT5RGSbDC1Vq5MQTo/lgQJSDWIQ9nweikybl4L3' +
'PLeSpdiz70y7HZ+6EZo5m+X6EbLcIO3gwo3b1j27Sw9FTvHkUcgJfUlMyJ9AfsOBZ3TDvgoPaPMMzbMUd+X6ciqwqTpBy4LL4UVJ' +
'3JYmD2NSF5DfMHe7MkKBuWgkXiBBzPth5aYXC+ouzlE/eUlLMjkMT9F1TyMwzU+2/9tVcdhmVTZ9V1S72qRO/gq4EL5l+2xb37N9' +
'ti5KzBy6rtvM4+4qh5qd6mPN/UuOxWFtQTSjVbw+/k7qFZO56Q7vpDEFfk82U4C/R5spZK977JhMseRTIGIbp9QS6LCgaY++fc0g' +
'huFRhUB2it1iuTsWTLCweb14fA503vtIdtDQD3gaTI89mgKpVpterv8WgeVFvsykiNZBRqiw3NfQPu/AuDtlvCN+mF5Wtj9CbN3j' +
'c6CrfB4xNvE5nIz2HD18+AsKEpwgBhLI6pGMnIuL5gh0suMPOHBx0WxI4cwDHxs/HkwG0cOo7B5gSk4N1Gqp/yW6d/kmo0lSC/Qr' +
'G4C+F9EIHZXAZR9B9GCyPAQBeV8v5iilFXKgdXHXszz7MVvXE+5bCa4kfHv3a/N7iTMea3xF5oAwkIPqaSxGKJF4Oou/0YsvCMZ8' +
'CnJDqn2Lt2xwGLz48ZTaDNDllT+hrwOHC1y/0Kqby1z3ssW1U3bBC44PFHWBatyIqTtqyhBnGdwzjRmbD4wY3M90T0N1IqxBwMG4' +
'FO6huMqq7PDhz6azrsB6/DtbzgWfeuSj8QW1eTRD/kDB227H+Qu7jA9WLHmi7yP1jiNY/R13g+xRlF/2HdWd2Fy1o+/qBa8293ch' +
't3EMOARwgVfsEFrfZVfujX2eETrmmh/7AtpkJaYcPn74V1hiIUP0ovrGWbgBv4OO86B2KE955jP5SKQQnRlPUaJyKrr5xU1+ztcU' +
'ZbC45xYnJaS8yt5l03rVlusyO2TWdQ5egtJKvr9nx2IN4lGxBVe8LIdkwRlaR98VIi0zfCSnhOwcvHeREJ0jSsUDsme4CvIgvOlI' +
'sXTCmHimOwT145bb+XUUqF+ydk+k3g/d2n1oqjZCksQE/HQuSXBpBFa9HHZJ0nWsgJ5zJfzOzc+CGeLuvySStt52CVct33ShLEno' +
'PTsnd1fNBCUgxenREh6lXRUTvQ58cEdVpcHdAeAitUY4o1JPornHFpp66aogEXe8UTI+3siVmRw3RDsiF/lshv5BYP4EtcE12SG6' +
'gWDmInRdTObIZrrP5SL1V9r3KS3m9d8l8rS59ktBEIOoOSPQHMLJTb/ldBQhz/vdwzWFv8kPIXinKwPAK4A1JFQzUwdDkoB24Rkw' +
'cWA9DgNM8BE+JtoJFTvWMVVAliZNgYLNsXqpro+yKbevsnlsiXDGZz1NLeaEIXuNyKrRSRB5i6UHjB7gCsAmhpPL7tjN6Hin/2/n' +
'cgRjWjUYJNGeVzJsGs/x3hAPK/ax6/te7LmRBH58Bj7exd6JxlTsv4GZQqKGCb3DL4CyFxP219ZNVp3PCFgsC6cdUU2+CrnAjPDC' +
'bErtvUKFLHh/ywfGMJgLh9bawxybSYgu4YAUtc/yXbaupznqqnJL1fQPX3z1qy/+5tdadDnXhjbFqWYF2zZ126KLDVc2eJhP/MOf' +
'M9Xfr7/49u++kFHtUPa8ZxXgkrQf/sJuNyUiOL4rnng92B+P0rCoWoo9xmED2Gq5aQqMwCr32cRDs+QWHX1q9CqoqfKC2ygPtaoE' +
'r8oQHt+W1e7MQ+JliyJmXjPPFNx1oUcmTDV96pxkQu6vO2a7CiVJ5DzO45e5H2hSjlCNmBtTf2NvP0uA1ZJDIPp6k334My0zBS0V' +
'p6yCOwVSRO9NIlrEi3jjSlu1EoF401jehVLDwmUVTcLesprWXpLabfbhz7XHgMKOH/65Ktf8j3dFs0fFKeS253RvuZsUhgxdPBV5' +
'eyqK6uYj5GZd/25Czrrc+Yu82GyCmz6x+eZny1kWozO+W3hO4nmxyF4kPBfba46GuWfkWTKILRbjhaPA/R9iNzQr1GbznaiTUkfx' +
'IW5QciZlG8uF+BXPyWVQZy1aneZ+4Gq3gf/gOklMB5hDuTduzS9BwJx5IUUfupPhzccL8jB7ZVtUrDyAOxZMYdmyos3PDRiam/Mh' +
'E9Tef9enBL6pl8y8ZE4622vWP9SvurZ8IJdkMM8Mr0myU0RtkAIDr6GvjUVkduAliWjSCJYkTN1RD+FVzLhHgkp06rw4FZKWk6Wk' +
'bzkpcXSNfCihwsda43sGIDdavLxmAHPZ7aWqIbkSPpXCe4uW3BHXyLk3Hbxn18rOIdI3jN0eupqycuxVNdVZWu/wF3LVEl1G4DPS' +
'jSrmHm8vuCBqA3SGMtttJ31tYyaL4XuhLmmhjFVjoix2J0UtkrDWl0SCRbqcLfObPh0NMAIBR8BnEe4TXLTRLrhLXu6HF/De+eg8' +
'pB0f5QU2G8qOBP4sNN2T0f/Oume72Xdb//5cnArISFA3IF7VQtACMqeJfAH6CRe65LKnNo7Q9SAo8rgnyAvuV7JACw25PWkWdQWM' +
'MvjZC/VfTl/7F2CkmJtkHici9MAd2+8oPrr0IuLh735PBrpjvccLUJ69M622nTS3eZGsU81iqynaMS4+vQyj+7MgC8Jg3pkIXZOP' +
'JvMpjS8aGJ+uvr/4jRbpoTWFJgIA1fG0RIeu2+qpKcFMVUyr4l2ZnSylv3iL/AkLfPjTPdq1Co6ycMAkGfusAUdWuDrm2R7AN/bF' +
'HvIc9ir/5cklwlJMcPhwMnR68VYgVUFVH7YO/jjsBDwWYrrNhfNnXpIjRps79Rpt/mS5WIRzXfSC71+zZHLRUt/mAro5MLNQJWYW' +
'qqTHRH9dtYFVb9BfcZ/tP/VYiuYbfefBvZ/faiFCCJDk1qj/PAywWwsDvOeowAurdmLFXL9naWRBbTsM2aGqM2vrVtZXF+RpF1Su' +
'uTaOHGM0ufZOAOz+spyYIseVsnE6v+BlIL/SPpqj4/WIxhbGDbzTxUvp507Nh/8qp4wwHUl/hBiKeH9t1FR+P+XAY868X2tbeXAq' +
'jxTg0hKrm4E3vD+bgycgWCw4cCFCPCz17U8pciIjR05dn3Y/KQxhB0NtCIYQLhsvR9Aln/uPwCE8baOr7U+pRzNLWB4X0vlyGgz5' +
'okzJYRCf0iqOgSe0KuH4qo7u3FnduRKr8FJCiWC0V9kma46oH6UzdsCrzAzx67KxVA76tl2zXxCxU6ABxMFONEE6dBWdU9E5Fv3E' +
'obH5XnGT7tcBphGFDAETw79/ULFupArnqkMhYshTw+X/O2TWjzvO03O+z/wxESs3PyvSzQpv9tyFVa8ExZTImQzWDbgncVvMygIh' +
'ty6Ef9qwZDmbh1k06/SJhFNy5wvd/DXPzqSAPxblU4HOKiAT9yZhr3qdUxA0RfdBmSNcVqI/irpFFnR0Oq8kLmmUkN2mbdE0JeLO' +
'ur3I4fKmhFAojVfldd20HccqSHkLqbPQffq3EPaf0v0cEkWdigJ37VJ3LGlXhqq6HQtAO4bv04G5+I9OrvSy3Ertanx2JZjYS+mV' +
'5ObhhWPkxxR/zZXJVamvmBS8T5jcBVfnAf/4BYZ6nnbldMqZ57u6OmVMUIphTedHOHpHwx0KOjIl2yDU9Zoq9tgJ0d2tErdQZEoO' +
'0dQBs9bnL4ExvWFTMQPwDeQM1qom66YrCf0t9OoOWp4Qpjyvb2pkHtc+OAEseqetTid5i9clQuhTCkSIw5vMhlQ647TpI5BDl72q' +
'h6tNdbGktOgasgzpLorepVPO3j8SGR5PIxc8THzZY33eRYaZQmD2NBgMLFEoiBBYetg2xSHbFnvgWQOaQ1PHlWbzdbCRCL9pN4R5' +
'2/AbMfzAcMht4wiHBIfAN1hGhkM+dPMIGhkwZMoenv9i22QTA8gCj98pxrNhQGDkDnx5bylTAh7+1h9+EnD/yGQ8PKJwB9CcoV3H' +
'WSdNo3GaGckZi/aUMYz6d2RPFcH977ISzjlI8yjXUwcyHYjLenso3xVWhN4GAaL1ZiSyB/i0yvSumxrcEOyG9XgkEEYS0njPO/M3' +
'p7ioxDN4nJjChXzW0+9z/raye4463rIBF1RAuW4tcGvMvs1Dq3E3FM22zMbsATw/yR90aYczEVwO90tIeuTAobjkyYtwqJ1hyW9L' +
'juH4tuQQjm+tbahEOIw6fVvi7WdOakhEKI305/DELIi6x1HxutfDgSVDUrmTDtpTBpdgOUBDmxgbF72Y+xIXQRat+3yJE8N/n/JQ' +
'QILUhlsJ6mZVjEV0mlyLUYaajBFqjJF37Tm/3IaXsP+V6QLLz5U7wWIuL8jDNrP3hg923azAZTHognCSw2IQXYc2EPdCxoUo/EB7' +
'VyIPYM1GXYaOytXYwo8dbfVvzk4tMlcgquEXTj2k7k8Wx0MssD0WWXMDNxctzJYU830bQlOvo2tPOLQhuArXlHWs1i2Zx3F+a7dS' +
'K1g15ixz5j6wmVSFtAxqasDhotcXsQd7SDmxgL5DM3NyM5mmAIkHTJzuKjs1dirsq4+v5x8GEA47Mf3RBd+IqxShvTzE5XVEDMAq' +
'1Kf5FUxEs0GCOwI+Wxh3GdZrqbhGxbWMhV5QNIF/GzZjrX0t1KD7IeoGL6uqroaP6nCvlKufogHgqI5z6aA8lD0VFivYZft90fRy' +
'AskIKCBOxqf2nYva0nVbtuX8zNCUYN9+Oh15SHJ3OLukI+/Tl7xMXXKlcjzbXq0bDylUdYQye86Dg7Q4i07Yw4AifBrqnxpu8ENf' +
'xhQjqhswf5L8PmaW2cGIm1EwDH0TvMTsGrGlUOkbLdz6A93lMQitL0cp8yHEQ0R4vBY3jkMmdZajswulQ1GyV3J0Z6DPnKJ1XDE1' +
'02iowt4vvY5pe8CA3D0Sx4tuwWLy8ALpeNohfTN+CQ1yjrim2AnSu7TsdraH5lxsNYfv5uxjdtFllKv4YYSbm1tmVTqO8TYwoldX' +
'R+Y/yUZOkOHN3FEv09TiSZ1P+75ML6Rbf/Fxv4hlHOf44z4clP3z59OuGCHmq2svYcD2Hu+hy8Gf0BC25TYzDJFoDTHR+HmHfjKD' +
'CLnRRbOXWUT+ow0i2/AaJ42Ee1leVj7DcSzOZvJ1DEd8lWJiLm3JE6OtlzjOO/K+f0TUTG88QzzKc4XQJVT4wdJjYejPB12zLzG2' +
'hBOYk7FdI3iv6upkKiGbrKy5zghwQ0ht60HStjbvhnf+iLLy999P53Rd9Nj3hMGNYOeURRXVcjwlGv7Gkwl+RYG4xzpA+cIFevlh' +
'uZQbYcOY0tTBT0wPRhVGnrgcBRGhCFA/oOgPhhE0p+D61yye92NTtQDtmF+XwshQBHJbeBiM0OroN0RxO/wx244gdidyXvri6O4x' +
'riEvyREptbsbzOM6e8AfmEtoY2dx5Qh5YGYBhdsS0PQwn6uRum6MsJjqgI4bhH9catC49GThyETk/pbg5qzPg2C8fNibNZgLjtxv' +
'HgwTr9nb7GQ4mSJs6mPH5M/1kWD0f7DMFx5bPQpmMYtNtTDZ00aZzop0FQeZNJ0tbONBIHI8LkYZDngoQhh6aQgO2q7b0lC84VIm' +
'/QodRiuDsNtHf1M2BQAnWleafIdetlW2X2GIiPMy0xdjH0QpdHxhxFBoFB4LCo8pYnhTxk4KVygft36EVB6jZhkwZDc7kE06ARhB' +
'IMuFHQwdU7e0weBi1A5NV48yGgIe3xH2i3gMiRR3oXoZ6S/Huz2ZE3+EgM/WmvrLU5ukXjiLyHbendujgJk+Isx0hD9cc3vMQs4+' +
'yC0OyiNumwMOWSA26Bv+mIU2t+CPFmRNj7iXEzy9Zn7o/zscAAx/xfZ8WCPaTPaaDKivpTUQQLJFRDSij7bstbDtHOzcBZyEYSG6' +
'ZlJTwyZtkOZjgXn685+zb3wwjf7BPifl30pNDiX9Jw+/8J+1ItzsDc+/OGx7dHA2zCoJ8WLMiRh1tioAFzdjx6w5lU0XA1ffiejj' +
'Pg0f8NdniNK+yQ0QdQ1lFPkKFHxF7pX0k0IVbPAq2IR5OeGMFRR5dDHWAQtMCEjEpdPzal2BAelAgbzaKG9Z03WCw688Nw2NNbmP' +
'tGVoOFD6NVhzSjdTNySpFP8UMtQn/Xvthcq5y54rFAjvALWY9zvWXHITcDkKXK9Esi3619j0hw0VmkU+lCb5UNrkO3y3Y5YP++zy' +
'YccwH/Za5sccOV2B6hPT/A1stWgyySqr8l0jlQEwxK8hxqWu3/56c5vvJirR59d+DttOQi+vdr9sisLJF61A2iLdhJvs5lqwGkxf' +
'gYcXtgfjYp/DLZ/d05OsbAD2F/42uBKlmo0QMr3jU5ELn4pc+FTYwT6XtFbE3MG8JBg8aEhKh1mdbw/1gX6u5nSIwt2oU4vOZ2U5' +
'8T64oLhWp+v7Tz6xkiH/FpIp1803WXk4AYE+eezZY5Anfgeech7iWUF6kOot/F0eth7LquMu81hVZAfwD/oOsAYePbav14XHsnL/' +
'hYLfBjr5NN9NWA4L/AdWru/ZzaE8/Agyc9bs6wZgX4NVmCWheBLCo9k6mEfRDSSZrk+7e0Ixy6P1jcfat+XhnsveaQ5f5YAygl/N' +
'imQDnmxtnjUberKKNpsb9l7R7aft44S1j9gfYNv37KZ9rBuouioO9yxGzVNFXYuSPMYaYf9jq9lmqVUIFATpAXFO2Js37ABZgj5n' +
'AbunZ6oY5Bw/1I9iXShYBXHON0//+XbCPgPKpS9DVQQIGyBz+TrVbXGrLw3IJgGtD89thovEf+tL4rGT1rK5qUFWq7RWsqo4nQq1' +
'3U3RRhdsgF5UIdIOgNAu+zbxWCsLbKt6lVVf0FyxL5R8V0NAFUKg7D78CTGY8zJDPePhlJ1qcPSiROEAu3h7AD61BdEPXMKBDie6' +
'YPepoEkzEVxWNr8SvENwCmAV8ojbIruhT/GUgKsbor3Dp4Zs9qmoxeAT0Nn8pCrAQpuiOPkbwR8igcttKqP7v1wNfanfK/CTb/xj' +
'BcrcteTK3/in8vg79ilR5qSnKSolhpt6GrSAlMpJUoXZRupS0nkGqcSyjnyd73x847zmOMzIZ57ulT4b1C5ryuVvs3WZVbZymY53' +
'+JUYCV87KmbS3YgmAYevvzgcx1b5IBwoH9jFZy51tEsbbe0TvAXjJQwTEJs+V5MetaiyUAutmzYjDk2Ec2/S4nO28GWWv0XZauex' +
'r5FlEPV47OSxLzxcZUUVR0hrxQqGQfh69jgNWgWSTx2benM+rEuIHZXbmLf4dbG1G/wDe+Kn/a48+k/oQh977Fl7CAdnwN4bu4iy' +
'Xhh9VPuYSy5//KPKZ965F3beCAdVPoG8x180e9cU+V9+J3faaqd3RnusLoC8st9AZEvvjGtDGT9ddwS4f2G6NnC4VG13vixBT03K' +
'p/p0ud78ZNOFbMwY9q8KLvNfmCVM77mXrGpdS9qUztC/P6MKv6gylhEWx7HJzGsf6hqLXXlYC+RmVIpQZzMQfT7DPGgwC58aKSnU' +
'NNL3EzGA3xbQmBgCHO0Di9w3Zb9UU7bZGesnn2eSwJD2X9QLCH82/dSPdUNoTiIc/5a8saVfrXE4dzK2uIhEuzv0XfCOWQUs612h' +
'jRo0LOqPZ1MPKrhgf+lIZK+7AkIjHgyV6b3GbJ/CHurx2NbMrtBZO0OfmvDLC/yi28umTK67vmgTwu6wZ6+wOrhYLNkU+8PhFbXp' +
'gqLPZlHxse2QzG89w+2I6sJLrUxFKyPvPJ0rMF6CXr8CPv5R/1FL//Dr//G733z76+8QDjGYQ5xs3eJ14VizY/PhL8emrBFlMdtn' +
'66z16bOvAE7t8OHPsJXK7TmrANWibspteciqe/xV7FEgRjR5DwRfzI7z/N//t/81irk9EFGCCIRgGs9YwaaLECS8Td3sC1ZjZ9jt' +
'Ci/6r3dZVb/O66aGgI9PBCFlKBGWh3O2Z1lVQuhH3U589l2xR1t6/fhldQYIT4n6kdf78/6eKlhBGF7N3jConNG14MO/5+W6fkDJ' +
'ruRB/lm+K6DiB3Yqnk4gFbYf/kJVHOoW+UvLgmnIChTpUUiFCdiUT4BT+vtzccj4zH3sshEzksJlU+7Vvbd58ljzzLVHxDrlJaLf' +
'6ke3uDdveGZAuFNIvyOTNTzilchfDvCHjpatqKry2NJNS/VwZgJ4gC+B/ve8q3Z7r4+aVqGAkb8tD2t7/G1RrD0GNl3O+7XrvBzt' +
'bMJlWHWrBIOqMRspuwdZvPTYEbjts+s6yXVyeg+w83lVHm+18+otHrnkHpMJvbz28Fif7Ger82plHijIOnkwG4SyHR6YHUEDmC5P' +
'GOoOp9ctzAWYO8C6VKIncTTBlGGghGmeaLq1VJJHyMX53Pk+WfDvI3+pff+M3ydJv562OxpIm9NV3iYTzKGjH07R3EAyuyIoEdBj' +
'aMU8rtOnwZTwqyjWE1JLmWA15p/LoUQ79rL1uA4QBfp6fAj1irCOrJQ6/al5VXObc9Ohm6JY3/SrK+2ScvYBMQ5zV+PsO6Y/DnUE' +
'SNu182JWqDFUOiUK9NNELhGnt4Wg14QSMnFKTbqUOiUqJAByo44o4nWk/kKj1ii5bBSgZRr2xD1C/xNcTky2jH/fOuYbs5kCRj0v' +
'u7gAAT+w/nmT5W8HVlsnO6eLY3rVwkVj2UsspjoIHPwl6l20JOXf8T+vSBkglkiT0KBfYkFS6w3uOHwTJJ2P/h/23nVHkuNKE/zP' +
'p7ASJUZEVWRUuIfHNVkUisWSWNtkVXVliWKjQBAWHhaZropwD7p75EVULXowQP+Z6enRtICe6e2Gltva7tFgtcCsZoCd/rF/8k34' +
'AqtHWJxzzMzN3M09PJMl7GKwAsTKcLeb2+XYuX4nkK98/7YLk+5jUTqZF1G2a7lUk14DKuetF2WiaPYc9n9pTbz6k4R2UWNRqmiS' +
'BW2ts481Hyw4OIPSMsglGNck6WmY+x2ocstXZ1JZD1TFNyyI41IaNeLy3vYIlWZ7Ys124bh2+AgUBHQaHKZXeob7uFdqK9bF6h/M' +
'SxEYXjPlaQgq06D2Eu7bSObT8xCSR29TxIoqTRXe0etNkqRdCNT3e8bU9fGKOBj8WyNXGQwmmEt+vCENs+TsNEPZlyzE14WRY79B' +
'K0clonQi+Q30MKNkGIqFrGMWrNzVsmsUSsFNDjuqyPhVdEsF9Ftppk0DMBBXXSDW7hasqVvz+DQral70WYyWqT7b7wphpDTiYD1Z' +
'K2x4rR5o4CDIyUryEBewDWgXqbTxXXgWOwD01qpCrFzRr8g7qk9M734HNtmNiNkCBt2jl+xeuU4tPlBlJ6Fvh54ODpYsnA2UveI6' +
'8czh/Ok30B1rzo66MdmucO4eMOOnOYfNXtByQojlb8xBd2lagVGDCN49sXShKBqZmKejXE6f2HJrsvqA8ifjzKkmA9uw7Cpc64Wt' +
'1gkcBpMY5EnE8lJKAlvI3j7KL2EJhS1OOqyi0iqip3jBoNoCay6UKnJBsrky222SiwUTg3OeRjzO0f4C6yVAP4gSd+fdZRCswIwr' +
'q+QR2IvFAP6lAjJ+QhUAmgMFkPaQLRVMrPCoMLXKsjzH5zx//RIVm4CMFqBhsa+dTqP49YL+ebbuWs3myL3oksnS8F3oGr31dJ4T' +
'PcYLzyhrFgXtrV/bzj0lpZEu/o3WicFyoDrr8Ysvnz988vQlmMjfkeEnK5jkwiT3qU1KwG380wEsFf4Bq4V/5C5nONBdDJbJkrCN' +
'ShTfp20+UGJ3r+TgYOKbrfdbAHgG5dSIba5/F59CSukkXu03tie+Pt0bSRI3krPYOFBsNkAWj4Cv3qDs02e7s3KSxrE1RlVU5r4N' +
'6nyIoPcHcMtpAd7ve5P+2CfQcS0/eqP+vD8K+oPZrHeD6KnNJbGFFj61k+JgSfK8Gvfhg++x3VmfjSYHq90jwFDAucVfru4aI1IM' +
'4KItj3NTNcpSnp3iH5hMMNnst6LWDTtZXRVu2P7S9ybDDgRWQFi+3xJk9Yi81keNSKlHHno/QlAtAv/An43kHMysIwlecbAw5Wn1' +
'Vb725qFQWeksh6WbkdiO/KICWH4Plqfv8ykrvGNEjSsrNalDmiuPttcMzjpxZp8ODDOSmxue9ScIwW/u+wNLOKft6E4ioBYMPBHH' +
'tBqNE+zJoFGEMDxcmiY26MvkvH5jtBPOJi03+LxODiyFLlx8YbtlMFS7JFTTkiDGMQSc9SXhql0YyhV2/U9JRjDbBKaU7USoL3bt' +
'wQFYe0c2Ef8U7xryuAPXGfSPHMwdZUBfIMupvjfRdulTEnncgRgIajE05PuG0b2BxbyoF5oQOWv605qa8AKxxsD3bLj0J53KxOjB' +
'4djGfST8RfuU93wKDhrADFAyMrMfWaAYoaO+Pz9Q359LQAfPH4rRsDpKzS/ftnXuoRSAbkAq2cO4780Uct+417Fv493+55i4Yo8G' +
'YMwuV7GaN9Nvj3tBAA6AR4iS4M1aE/A2NBZhl48AqBT+HR+g9nSmhzIf8dGo8VATsTga+QW5P0BjkTwSdXENvi2FHY1Uj4jlbp3k' +
'fplh2l5/Aw6RXGbvAvzMLVsmIe+zFFNF7cn/N0c4ulaBT6vVKljDio3weyweQDlZyzeUW3voTKcAeiga9KEgO9qJ82F/Oux7QW3y' +
'Vq89u4TTWEqWSkkER77tzo7o6v78QPz4G0MeeXyFBBjB8aCmL6McOu964yEfzfDYojxgggMYNb0hATnIqt74UF2HQkTtCiPtoUZi' +
'MwYGJ7o+K4U1kJqUGK6VmiCaqOcP6yKMx7cF+4QjZgFceMOB9dgVxykGYhPlguTCKPswybKepaTy6M5BZzI1cbm6K5XMS6R7zbP8' +
'jyELWdmcpLvlwBvXHxYMAwKTfUaJJTdJiG50LdI5YeLhubYcVl3x/bZRq4dEKilUXWG40VCJSl4ldxNeypsinWdjdgtN/0EOuXJH' +
'qR6NEDMXG0f2gzqmlKNgS9pctcx6obwZiSGi2cYMWitwfUq27GcJpkHU016wMSNiuz4dZBc+xShSlhbzGV40I7xJJGbbkHuBP2vg' +
'QIKiWU+FPhrNepVmibERXjhyNFtJauOPwB+/RM/NhlEOBFErIJw3hEtzEQejrn/TushchGcCICfCiMcJO09Qru8WHnw5uEiWck5m' +
'4UVZXp+b8joigQeF/buJM4H4gdW8I0W6o9aMCZLX4JB45iFlBR13eCGF1yNvRr9R72GRhGJfSzGlrqCjp6EU6HRf2NUN0v2VEo+t' +
'MAqi5WQgJ+Adkj3xkh0ZQ/RnOhl3+y/1ptbkqC8d3yQ/CQLKb/lpmjAu0mQVxRAAHSYtmdlwxCcTtWUsEfKwJOsdkgslxzmjbDcw' +
'S35zDXnRj5WUerACyf2FWHtoSPiRhaRaKt6GofVIRPc0BXPKpaZgS64BxApDTY/iTA9ItuW7kIpVkBhvlzB4ppUmh1aDpokEDa/O' +
'XGtI4YUwheEuFIyfoeMcxHqoYhYNXKNoXiuZQzgvSua2BaAklzvEcjxdmAXCxoAg6RtB1SwzRfGmkMtdVZEUOqvCm6Dp9tKDm8mx' +
'leApSOwOTMm31I8sUQzR1YI/OtQC7N0AoBc773ojfxLw6ljReRz0y4d6WCK/VNNNHVVerQ0roIWleYktHinolyWobumcL9Gjgx7K' +
'XyOKJT7I6NtCxqwpu1rdqaGByMF5hhuHfjeSg5LtO46JTJROjqNpBCKsYOdR1pT9zxZmPT4KJkEH95lU3ZYZGHojqaiPx9evJ2iu' +
'0i4pfVxzwUrC1O7eIHI9mh+g6lhqjP+QQrtZEYLZxPGuIcI2mh1oH7UmdHO4BnQj9mIYeENvXWZAZyi0jvATJoQvNcMkVy751ZCl' +
'UQEB9WYqFZ5eCClGl05pK4HRlzr1g+LiMt3n4o8iL1ppL0lAOU2TLOOZSxQBLUxQsOJzKYmMDe6crApBn+B9gZXxhv68WROq2vQk' +
'm2206VltziUeNVhaR22EkCH3wlohhDi8MQoSqM2Y0fK2EUJuUte4hyEoOMssnGqk51ILHtRpwftsKbXgsyYl+LHlmgFtetZNuazq' +
'cNdXXvWa0OXsBn27JLWoVd/rK9/Vknxf5QNIAz/p1zRJXLirMXizvvSxR9gTuM/80OOo/63bZ57iO5xT4s1qr2ZdAnr1cMYUUe68' +
'O5r4w7FDhQ7HaY9pJOBOia9/n8lEliuTzQJfGP0d5OaiOpgDrpoDpXvdawVe0Xk3GI+GeCOtXwHkx/qVh//1v8DtUsGzKJeSZSXI' +
'qTODbJPu9VDMk1OfNzugMLpRGotGDDPj8oMPZ/coe0UwIMjvgGaCHbGgBEhuCNHlivcIuh8r3ivhHtdjmb9pTnBHgiSktrz+5yzc' +
'b1rm49GLL+12o9YiJJmqvekhvUMg7Q9SAAGhcHzYbEG6JG/SqoLqA4FR24xqWBieXeXbGkZAmwTS4LTKb/mGG5YpTJJPuI6PBlrR' +
'wkzafER8l051cjvJUs64hWZcs0RTNXO6vBM+093RkHQKJg8uk5XWMN4R+G8AiVxH5xAy2ybrNqSjGGLWbSOFNVm6SSQeTcn+HtRy' +
'BmIm/NXQcM8Eko73eODMulHhLIIh94Nqzm4w0HgB/rcxUbd/sKDxaQOCVQ+QU/RtHF5AvaB8yWRhp9RFdubbVvli6mnJOAz4FARR' +
'zIJAOraAUhOULxFZgk53MNCwrMgc4Ut3fGytI7g/7HvzYa2NQZqADuFWd94N56EPidodmbp3KlP3Tlofsp07Uzd6+ONHdNH0ABUg' +
'FY4PznLoUI6ChX4Dh9WJ35TtCHPAo3qgy0Z4wAzjIGRCHp9eHinUVXqJ1K2odKucqUrY1ZmnYQ8l2YKFZ9E6FZCCPYlCHkPEaCos' +
'SaCKwzTiPh+PKwszPmD8qVeBtZATlTtVIIka0arx9EaUCm+uQz3J24Q68r3mfhqkb0Ue9FDhHM+b6IN3qGDzgfWn4LTjFzfuuCzJ' +
'GO98tK57TtlFXouu0rfXRujDt5VnbyvDE7a1qcgA2Jjdg4J3peU5wHTrDlDjI3JzNoqOAberEhSwjcgxdOpupdwI9tcmqVn1kKjb' +
'opKv53a3OVrTRzNb1YUHZyz3SutDMHK2NR80tmZ5J0yk0QkdSSDuwfeDoFOvGDEdFDxd12tVt3ILT6xbWO7sKflaIDDftE4m1xES' +
'sjSaN6UPXp9NCC+k6Lhk5QfioVQ67IfI/S9a2f2zXbQC5/O3r8mxvHVmbMcRzjPNo3C/QYdYsWU+AGpsRZwDvADf5KDvoaR1O55l' +
'B52dgyZnZ7wSydvZDAvG0JwzzzSmSqUFHD3tIQ3xzz28Tcflun6buoZHerkVrQDYXCIDhY7LSscPQ5Nehvgc9O8jj15ITw4wpftD' +
'z6FucrZ9D7VZU2zCN9q+hzKFbBvz4kzJUdBfeg4tv+E3wJer6/+yFTGyyVuehpzFIomZ0EAI7TTUYhyOoCcwwHhW3gB5cCTrj2dg' +
'aEgBA39cfzPUVGplgIOwbasFYC7JGe2A3FR/txhXhicNiphaHK9wNFLgcxAU8AcJirWxRC1C7kxHY33RSy9v+rJpjWeCWPNNkl//' +
'PuWXlG1XGyEk4wX511fRjm92SdZylYNg6MMqzyk5UfXiVy98w57r1n839TMU/toDHgPVaoFl79Ay1VTbgBtYC7OU+m8TY1Eo9Ebo' +
'xgqpDkBF4AfSzoAMSv3JKuoP8X7A3TAy9i95vEt3l5qjfx9YiGRjyVrGzSaN2VMNTHvDi5EUKiTRgv6tRfV6VZw5Lrrv6bKrG5eV' +
'UcUYFGGdj6nu6FBdg4B9tReb69+FIpVhGXJz76L4FK+fcxGLOKmX9wVfr9e+wybpy6XCk4wepPJUw55wGyCLyjTJgayAQLneSP7y' +
'+2zqrG7MMuKTlO/CVRoBI4c85qDwGEJ/sTrptORoyY6olbvMgihQbDtarTwwuctSc0V9B15DrEwre9SRPIoj09RYZ5Lib9OBkdz6' +
'qtc8aDuQAx9b9u/1BvnlavnRQPrwGweVZ6Qd2QpACI2JwCZZlpgqecGWCaRsSEWYpDk3kze01aHAwC7WgMUKo7sLr9n7GMw3mPkQ' +
'y1ernzCdf3Slzru+7w1Ha4zpQp3XeKLCk7zgBtnMUKEQWJ5nTmGXknjiYswgQHctVTYB7Io5PmnTALpQYGmZwpUe+zIkpkUTpDlC' +
'TQfqk+Z0T7WoiU48uiJdCN8lb5p9NCfO/Hq1ADVv0TAyOWgYOZytBacEb6VDeVppEUgssjaC5KfKW8HVSdCuE7SA680y1psFcdUP' +
'dOG16sKjmA2lmUQjctA+p4zFrxEgm9jsVy39+EYrbz0BLglzcXqVxPBDnaJaOb012CWskq04bEAqolAx7YjXKnYrScUGPMIpIkfe' +
'2lGcC8B4ZGmS8e+qYe6863MvGA87rjQGuFZzaYBA3edKewGgR6d+NpI6tZqUzFVQhsmai/o+cXuArSQoeh1K/YB+Qtogb+ZO22xO' +
'4zoJQR3fZzFPo5/jFZSkoTh1Klat7HGYgM7YPgO/4k3kaaEJWZeJ05fowASYqQyOPPKiRovEvNkbRkY43Za9ndy0bnXvDLlf+Qw0' +
'2waU3Q4FbL9J74OlkdHB+VP/IuapZcXnOYVHNCjBvXC4HM3emn4PAzdL2DwkDFCa+9bqPUc7Tc20DXJp5bKUiXSHkPq35xE1yZVa' +
'K0iWpyPz+4yv93FEUfo8v/4t4zKqv6rFykCLNTuGfz9AX4EsOjoqs24ZqrEyCaAFV9GV5T9TUj+N4RrE0hD8hKB+JdVVBrj86Cgk' +
'C1ogXPXCdaaAeEDKHofjkDjAIQ8m6GmSXcLY+tD+PSvpupK7iwJv12ljFLjTPDZF2QAKoDFgmV7awPgrIf6Na+JpmoWmcSmLsJ4I' +
'clDLwI5GvY/HUpvQIu8J+G3xdEmJ4lZJmvFNsbmawg4bBtpzpjRTGc1UQjN3PjNUs/qQTixSXlBXph+wa4d21wDIgw5Mrn1ageUB' +
'r+4rDbiDzkigLh3SpYsPJ/jwnqU0a5dIBn0MszABwGyRnu6jVYJ6L4j+tfzhzq4Ufob7wwg7sl30DR0htAiUkqU2h1Icyqx6hLHw' +
'oBHpw3iP2Kyp9EgWQnZ0KH8ciAtGSlseR0snFl/GQvjtVLGEhkoJjWiA3uyGalh7o48qymVkWs8k7Oas0LS5PQJKTtlbHq+uf7fc' +
'A6g6pCgD/2yJ1sKW0XqfhpbITmlTIYTLAtUZY14fz0ZByov0OFZ012DeRg/qedPhBLSMM7ULLM8I5XasXhafPaPcVt6sBds2Wg25' +
'x1uGSgWyrwPphD29GsAIkcKS6rF7OHeWd7Azxgcr3IMGqAqqY/ERTbFsZXo7F+6yvlke47nq1cqlrnTbg7EelF+MYKbEH+QOB15Q' +
'vBo2MomkI5TTOaHDKIE9bEax/jZAgKokPt3DN3VtIzT5+6pd5w977AO8yyQI39C+s6mVA/c1MNNiMnLc0/O3oEPw5no+zBW2It0J' +
'mYDK+K69ZLVYX7pokdz15WadvN0mSzsluHG2WTvgXnUsUXDIiLBei/mYN8o3Tuenvu/3/Zk7+P22noBoFachju0pIV8AeUkNvruE' +
'0EKHvOWnbzWqwQYBCyok3cdseT7lZ1xv9vneuDM0mhRBSFmoUi2VPf5oOtMIUpPWHrdjCm844PJEzqXotnQYPApAWG4IHnVwDHPC' +
'7KKw6wPewVQUg1sOlUU2ZardiEfBdwKLmt8ILMqb9GeAMUFH7AYxtuBP3YATo7GiDJVfLVYUWiEPlfQUgNj8MMZXQDGwwxZoXWMq' +
'ejS/GU5XDUCUhrDxx+0hopjI0ED42xzCozECj/8Mzx9L0qWwmbqQZ3mZq7OuSpQeLpXgjsXvElviSy+VI/V04g628d1YTRM6IiAX' +
'nF1ie5LGaWfiw2QdrTijVYWYBzfylizvyDMpt8En3rPPjyTtZyC2TanEkb3MZQoP85eky+cuJN0xBR9ZuIoDjJWRM2qgcDXJBha8' +
'Lo5tpseGjsXsLo7hRiyiar3anuXjWdvrFPOiterWge57RkCGE92ixKQI3KJNsgccNLn/wyT+GWU5KiGjHQ74CordPJjWAKDhpnXg' +
'n42q+F3VOGtHRd+vqej7Mjay8+5qvgrCcecGTgpN+2U6dii5nEOTASOuwQWSISt2q+dM2vvGFEApEIFokglR1g5RknuzcYCIZAh/' +
'FNwUkWx68N48QtssQpJNDkfuAjY3GDMC75BcdzSaFPzDpE1Yj4FFNr0NFtmsGYts3EpI1ISYgnxdkngR/usVgSn1oRfkL0NuM55H' +
'hpb6qJIhH068WdkuMZYThLdFUB9bKk1No5EUHEZO6lFKAw1AcJjA2xtqM9WYsKwCp4XKdN5VIHADI9LJa3RMKobomd6u3o1OuhNN' +
'aihxO6dOA7g/duhNc6k3zWXgRl7Rmx6WaMnNOyd0bAkfY4lFlQLedDC7sZTYGj8MlrGNI/FpshHbP4Yf8Whs6eAQDCHKWIxW4Cyv' +
'F4YqUA46xpUAdRAUYUoOmOrI+2jeRaQjvPnHzpDX7Mx3BwVkZz7EYB6RXgd+YeilR9E0+FI/PsI//PJ7DKQpVW5y8m/hDzoZ99wm' +
'5rYDouAfNaCZ8e6IWWOd3WiodQv0xoEBsELP05RjgujcloEt/sIzYv/BkWNUggPwKXAfVrzzrj/yZ664fcsl0zMi/2eU1ccCA9At' +
'yrhvPhpiTu9DsQJTL/QntVgAPiXloFj+OVqSW6AAtKvljP9HR0iKEF8JlibhWUl/faowAfwaUADw0DlVTGITBo8/c+ACWOzTqYz3' +
'n1VxASxeSpdz4QLM7BaJ7ZoUuAClluR7By7ATLGtziYJMcDVGLwp4uk9r92WU0yyc0YasHh1CQsWwGvelWbAP2BO2jH/gPHy3YL+' +
'R/PAD9buoH/TVGxY/YiuqJB/T/1AYykOryggHfqMUs7QKRkYr2pMK+3OdLv3zI6LKqM27Y6sao6hTivtHiaYDebvm8Sf3sTGXhV2' +
'/ij+f3JyivWz/ELk3Hr0tvLGBEVAQfd2HnQazYDonbpc2oU26L0tY/QNjH4j6AMw3LwJsRUS504HfRz5uKMJXR+ZZgVEgA7kVHxK' +
'DuTkaCeL+80BIjfdNBPXpikDEKgcCRUIgmYwV5rT7DB+q8WzeBP35m7tZKzm12KdgVJbgYWkRvNdDeilKAc12kaKcSnwvBhApbNZ' +
'yQ21RZw4Tkww6XvjWX/uydUDw8A+O03MKVVGbQl0CJfIWAboHznFtkLKIyTLPgGYoqDnBAB40xJlYnTYTF8WMTwreHFM+VXr5A3L' +
'FA8uVys4sMC9ZAm404fgKlrwiy3RSYL1uAhQtvzZjaM8R/FWSgwSQQx/jXT4L3uFq4xihAJSnxRBHLK6r8Xht3aEg8Mx4OAX6Hv+' +
'suNSLAQy7FbFy5k4M4bAHVB87WigImwP4Y7ZwrpvVG4BWlZFufDmfgXEd0LqhSl5WqKac9JkRJflJwQEEeCq4+Y3QmwxFdQxZBCy' +
'sgcNTs8SVPg75NwWUm45yGRSzRRkabS9oXQs6hX5iLMLflWGAh7ZtkVMbDrSue0Vry/zXQCzz61EBmbaizp0zUClvfCa1L/H7zRo' +
'VKZB3x8ZuWXLm3jaiJ/uIPgGsacgaP3cZQdzqJwJMcihch4rds9Zz6+r5yPYxgW/6tkToQasHUjNrOJIuzCfuXQmLfgPFLtOIf2e' +
'IlW4/zq42HR0io1o61ugVjgIU8Fz8UkUC57+WOYux50XBGSPK+jc6YCvVpho7CRPdlBIQZ4ArPpEJsoIjEQZpRroylhxg6wr7ZXL' +
'DmdFWZkx7VSeRXdGwtM2+4IAw4flZamF8Jg49MY1OubAyIfUUBTlOdAPTHAgR+ZAtObwQmoOL6TH5UUlseEF2hDBXaB7UaQ0nJlw' +
'pJWuLy7B4c6Vf/KC3H+rEOJImy8uUYXlGTOH6RNLCTkNUnlAtX4LCWN27Do9yzQCUHoM/YjBV1NFnK8Ei69/e57oo9No77OztCs3' +
'BiAiXjU02mR4MH1vAdFcSj6k7XCli6wwLa84W6cizkUxTCcrPDTScM+qlHJ2eOsTRRw17EvPkelnYmoXRo5MPzoXkau6f6i6P7H3' +
'f3mFdZ6f79a6ke8HeRkXISsy/ty/CxFEecLO+c+jhLYYGD8XMp46CQGdAlLLKFdP5xbDDAfhaNSx9tZI8RqY3wwYFPgIGPeWX3bJ' +
'JQl5n15l3yn+3COzCjWBnErrJgzmyxwIttjMe1moKMYAPISPaK6LQDrJHnfqYFrJhhjYzIonoUIh0arlRkEJJ4c1+Wxdkz2luCEZ' +
'R42JGGCucCw3pUm9Viy2U+JdJpDgAUJ0DI6rLphci74g4vnDUR8MHmUO90hGRJFXDLHPfoPhbmwWRwndkZH2BkYgX25et0yG2TZt' +
'Nvki2axvzSWTsnmzSXY1SCuTnpOdlnXuGpB0OueMfjcY6mQLcPD5shxAiYa8SrKNkmvsnNJtjF17s2R0H/nrYNpRGHXFdm7gWvzg' +
'EDcb6BD1/EIGqh5hNGyAjxpqgpWLCslUVk3d4EACOXZzRI13/QFzlN7eanMHxESN5agCadWm6JRS6xQAx7MFrHayE0aqGn3G9K7b' +
'iNMu+EZBHtAVT1/bHBXGV+lF3p1B9pxonauHQFyVDydcQruznh3yD9XRzSa7lO4rGP0yogArbOqu+sfCLX5t1wR+DDyiiOoFGBIA' +
'eOO9PnstI750c0HFXADfF/TZ60soDZp/GAZ9rgaCGuvfKEKvRkOK4PKEz2WcY4PYrasOhTfxJ7LqxB+OeJlOrQkSMJABOWCebhDI' +
'y8RT3/7YDEU/YjOgkvJ1yh/aUSO/7wd+3x8P+4N5D3BfLNIGS49aMJNsFKBMlqwPZcnI5yqKavqxVUGLcRxzJ0kRbieiPHHzBuXM' +
'riNeRAB5k1YkYWrgJTiP6lyq8SjDpF8AqzpKT1Tfc9PR04U3OJP6OZh+r6HckNjngESiJjlr0teR06irbCpM3UtCZXx+A/lRKFAe' +
'oYcgCMtsMK5XW1fj09H8PyHW/iD4E5qoNwnjaSp2EeyFqmdCRY3F/WA0K2dpt6LuJuWoO8OwiSIdhtzJM0JPvSIzCl9mEGcHRpIx' +
'YQqOXVnvfYrKoSbusREZ/3yMl5FPEe5Thu39QGYxK4oFRuVBvT7zzTtF9GIanXI46WkdG10IQN6474/GMszzHdtniiC65tL9qdQf' +
'Hf6JfaLtCBk887OGM+8NQCQ0qxRq50URSS+RCfrsZ/ulpbY5w7Xyp4WnL/j/ajbEU1islb1BNLm0NyxcynEZlxJLcNwEuAcQJHIw' +
'8atrfoZrblmxt7xH0CTkrqsvRHruwKKUjRTG56KVcU0rnu+CxpQNjduPZmYhXro2WaO9bhSMEb3gDEze6DCt0cjkzjLejIyMRgPP' +
'ryM07hr1yUsNNAu5W9oBVsAaC9xTNGvINWQryTXMDUnJAU9APGh1OwhsKhgEyk14Rti+9FyGJOGfErVOyGOv/YrnlFenHVTdu+v1' +
'XITL2oGgn5HsUPoiqJEULybFOPxi4OAIWL81irmXB5eSIAAKhpTsRQkBoyZgMxhMMGDTPz6821Zjfzak3QYU1VN7mrxKvcrGKxWa' +
'qL00xSylw9khTvvd4cobaeuI1a4/LFaMYCYwLah3C+Zdc++FpzmOfG6sBWF2HGwdYTO8SQv9PvWhqULh8upgGuR4RkXhWTEN6uF4' +
'4LdvATy7VEApvdN0bu6KK23kT7QVSvYSDMbFSKUSciTZZvP2cSdKlRHHtUh1gK8y98psuvrAgfEdM+M7xtJ4jOfRBcX4pqwjOivT' +
'hUCDtzTrihzYJUNv5s8c8YWz1sah8sYZzAz6Zlrk6bV+O3Em5GqlJZnJ4LJ6T1mHluQ0TrbibRkTtcPstKB2GQ8pV0ciwGPyEGdq' +
'E7AZn3BE7iRXiolhFdfeBuMiOZY3NEPoD579iRgH3rCkCZDmFLLaBNLnvM8cLF6dP1P1AKzGAXfgoc6K7I5u6bQoOiqgU91qt6Lo' +
'XKMItUA/aoncOidlHiaEduCWvnnH8JQlZCDM4xsry2JirLedxHdqu8p6yr9H5fWtJNv1RcARZNU6w1YG36ntLGu06ZXaRKil0Ww8' +
'9yugqBW8Ae5XNovZJGUfKNLvwkms06ebn9eqniG3CJZf/3MchbyVmC+mnPCN/aGBmdFsryQect4oQKtUphRONWkSt9HRxC9l5qy1' +
'CE1lyGRwaBD4PTohi1X2sGiuAjPHlNXGKVVbTkabJD/rlBDnDoGBtEvRovPB+vO+xVW4iYhVWXFoI2l3CAazm/Q9CNS3jGRcXslU' +
'CGeXr/ipJVVylPIGo1ovjfHxO3bU6dAypPGyD7ESTi20U1WsdLwxSgI94l2N0ktHM0MjQDUgAHN9NBrXbD0Mh3NuBTXqONeJy57D' +
'zwXtuuJilFXwqTQFcE7mc3enVr5RA9kXbwAUSeSlJ6OcZn02LJ56JD/5uKSOcKdWO4tcrGQOceT/C2uGyPIkNS3iVuTmkm94fP1P' +
'Zugm7pol7pp5k+fOuLTYR3q1j0rLvewRyG95teVz7TjjqEWu8o5q3kTnifenk+XId5nQAfqKoYsf5IpJ0q0AzISo9LFgAP6war6Z' +
'ucAXXItyXlBwbc3HSL5w7eOfXCxn4exm6tu5HXzfkARbAZDiZ5BSocmag3lDCZu2mbgHlGEUMqWq1lFJdEhhS+6h6vDPml1i5DdU' +
'vrbhUqhn5Jw+ZJB/aTTue5Oh24fMOxC5rjVqS6lRW8pYvWUpVu+gfzGQ4GWkoF9HzWDAR5TvXZUfEtOsngSDibkmEje80VP4jc37' +
'oQPDgjQa1/+Q9AsbdF96MYApOs2TVpy/JLzkDoua/5LHjC+T5SmfzrmDQ6+1c8MSeoAsXNLqEgAV+ZljaKo/qGXiCDFeFkYq6R/U' +
'N5RDc/kMwVFos5Kv/cTuZa4CMJE6zeE/3newd6prjHL++ihiu5KtCZXKxid4WUIDxfjt0BuasD1NCgLZCt0m/ow6G48PN+SCcFLo' +
'AjeA/KlN8UMRu36TDof8F0Y48TNV3u85XcIq2MA1RhfFTZQu9iMVtSyDMshlWyXjkHvSd2YPB4PAGd9d/3av4/DzJJXpA1OxRRFM' +
'sCyKKxfUx+ULakzmB8uD169RM1pSRjjzhj4iOo9xnlo5GEg5e+Q1m+pk6msUC6Qf4MeYBKxR5BiMzbJDeescBU2+aHI8M20bHDVe' +
'SkPpVl+oDKxPaSeDBEXSEWcic7c0oKCQi3kfjErUUX1AoPDa0JXyaDAcvzU1hpPXlUnKA4vbNYAPbRyBQLkVodg7GZhokSU2s4lv' +
'VWoKa4PMiIZ7t9KB0K2u2h0NPLNlTK7sfVd/pkkDYLBLTxfxOP9O7kzZhm8Bbk8M4K8TWBnM1+HROJdJlhUPO1DmpzyNOyXgvdoQ' +
'edMWnZKWbwtO5kkcJg7dD8pwk2qctKn88VWKcxm2GvpeMKzV/KDr7KQaJ22qfowWKSHOaOLPqqmqqzErXjCq0/0QsZlgxHNQgCr6' +
'B5U/rSs69e57VLNBmo7d9W/rffvKWT5bA0W4P1OlnVfwDxIg3a8DEC7xiFJG3ETnqVBx3xsr0kDGbk/HTbHbk4qgOFdOJ+WIZV+l' +
'KT/yAld49KwQFl01MfWHsyZCN8h8QW12UU0u6lt1OyrrwG/RBu62udu9rdA1okNRWqxR4zfx0WQ6NPJrt1I3gv7Na/QqmmglgAUZ' +
'VHcn+zJ9VlNBBcR3qPMheR2VB9nucpc4cu6U2S7Xn3Io47xFKOPBu8wriTgjQjMeKXuJ+QXm2jcGB6jELL23ZCMjNJSmUIGhzNE3' +
'k+WqfvuOiTDzx1jiz0ilRSt//X67jIqoVojO5vEpZeBO9mk5K3diJIgs092A+6G2FzSfALJajQ5wmxKVslpYhQGDq1mj/kVueMSW' +
'bDhwRVpf9LqblDuSGXuN89XeFVcnGbfCCxCpciYtvq4bsKLODrxgNCkt6hFiGk/qLqMizfi8qZgVKBNu+DlfsI0453HOIT1owuKE' +
'8fMIQvYTQBzaCfP+Aj97ZNGB2foh6Gs98KXtNujLR/BfO+zAIxePXlmRbpF57AplNMPBy+rEKFHmldwAH7qCA0/Eeqe14B5qBUZr' +
'fzUW1fuvpTacJg18iWjW0P14MO8ZMi6sA5w44ifxGOrE7uU46yZRdcxHHBMgAoGdtbmfpCK8QXAMVFrCUSCzXDaoQCXrD87zw+Zi' +
'kKZ3ZKnh6gDxVdSgOcwbRMK1yLU1bhF20iZsPLh5Iq9mXECfJEg38CxeFujFP6I1CpwNNNbX1e3ah6LcZ6sZ56NOAXED9tejOZlm' +
'iDPDvKsUkEFGnREyZBM33NeuBu1rR0gkoz7LdgRE0qU/KGHeCBz5Rz2Ey9ppOBNn0SNyLIOgeyfSjKofHOiqMR14yVGyJOS34i4N' +
'2lP2X5Mv5lJn59SWSdSGnfhqL2LeZ/staqdZdv37fpFidptEIY+TNmyvnVl+UnXo9LWmSHJdtY6c1ZJNbpz1GX9b5pI3NZBFXndM' +
'hjpxOsseBXax8bScQ34sM9KTx/fM1YaZQ173dcijtppdiiTyG4EG13KfvtQO2mmhpMNC4NUofWHXoCtGwk6jU25F1Lqhcc1dIbW8' +
'U7KJYXpsM6SSnP5rYirrV14xORPSWE9lzKfV9Kh1yyX0TtU4xTiOZIrq+c3NEfMKQy617aRaa6sCORcReJQltBT1ucj0AGbD/nzY' +
'H7hwfdpdNzhKuSFU1oSBgi2pFvcQw7GUZYFWZjLwa6+TNzVKqCH3A3sTmbAjUzIR+fXunrL0uPDr9eVOMQKLSqVHwyLHR+ByCG2H' +
'4DmStvXW+s5sE30Hv0TQQu43xCdmX+15dsbeY1meijw8syIkivhOiFdxBXpqNhR1qNQWKE2PsDJoowCYUjZNAOHyxcgNuEJvDVkX' +
'Ew11ZRN92Uc5zOtUbCDpXpKVgDtMo46F0oETeFOUjhd8FfGNRuk4mknfraBQ6kwa0DrKeb0aYTo0xu1s2AdT+mxWj+vhqeKjPgbd' +
'9QfziVG6DVZH1garA/U1kyZl1LiA6ECvBP+ANmpU3OaNhWXDSmfUJG+AdzaeXtBOzZrNZ74qW/602yNl9GrS6Ng0zNRrLffLpU6l' +
'hTgkcxu0oi6qLb7+53AjNB5CLuBUZ+hatBIxOB2pC7dqXDHQvCRbW4/nVaB6bJPNGV8ljXFhjYHE0mBJXrgkPCDBd3qLtTFDveN0' +
'BPbr7l7piAGSsQKPEC7giAqelsw00i9yy7fBZfCNujKzz4HaFQ4j8Ec6j5d2wwgwHepEe2DPKtAMPoYbtfBum6350tX8GANQEOn7' +
'tjbRKnBCUMVN8At/pBF5iTThnU/N0rUgC/fvstNE5mA9T/BAxAldeVYyRrhrZPqsdmkFZs5kjCspRqykrWjlTMa4AsdQjBBn96Do' +
'XZlGqkAsMPExlX1J6Z5WnFISVIwWKxm+h/sdAzpulGHxjZu/EFm4X4koTd567ENgCps7rnDOugnbAGU5329ikV5/cy42vbJLRtUj' +
'I3CgI7XwyJhyb+gPOxJhvJ0hZnoAREpGdhP2fwHJNDB9s9wADrKwSmk00b9Ho0a0NLok6DA0Xcra+Ff6hFvfcWMXGtTYKQUW2OA8' +
'3fIV4EBteRqemf6vhZ0yKIGDI0yDZ2QHKgDCKT6BSKoX+uNRveV7XAIIJ0ut2apntTpRoCBVNOaK0OEbaId1+OCBFj9GbczerWqZ' +
'wLi7DQ9r44VK6cYCBWsAlHZ4g3iH6UHIAOSGKaVEs7uqzMhO+ptDhScDHdl0aBTDwjBTHXNrmySFVvijFmEPOyBunaImRRUNbxj3' +
'IInRMZnTljw1+auGhRlLhIYDMz3RGFtmWSltkzKtebFQTRyUCrY2aZnal0KhhqRyDmpXyV1JZFZPYy/7xfMvmo1Q5E8vkwNboRj5' +
'WbpvzP1VmI4Q2YaK36V8oWQwmrutUgB+V3WvQTOtpyyDWt8qHTpHk2DSORhbqeKoypq7W8JuYqIvI052VN4BCHLje+bnT4uQ8joQ' +
'uHYRGdg2TmG1bd+nFccyiGHoKDOtqlmpAvgCu4c8NrSlN9+XNOJJTdN6vLXz5R6tVzPWYe1Y799lYrNN2BocxGWUIOVVYatknxr4' +
'o802gTGfDl2YyS0iIRrlfOV36pE8GQSNNNyX2mOJZD3ymwx2EtIb8x0jL9WsQUCuqzLiw9SeLoqRAQjheQdAIeQCOCfeaV4IpVwQ' +
'SkiQsAIJEhJczBR3c0iBBqM+C8/g8QxjDrT2LUS0GKI+0wpiKLLCYWRnoS42dijRG8YSzAu2ciiBGwL5DBLDnfnqzT1y2qfSB2Fj' +
'wOKfGoqIeywFA3SaZPVQjMN1oTq3/F5xZSh2YWIDXZuZqJQDut8K5toGuZ4YVQ+CXN9E2vWGfcDECez0oHpHnMsdcS4lxXPcEcbX' +
'E0z0OaWOmujgAo9CGya16ONtoBEPpPmV2OnNmds8me4KuZ1AyhM1Gvr7d9njk0c/+egZe/nsxYvH2goUlxFWMdhnk4Sv8arGv360' +
'AUWy88LOzj5XuTqpEibuPST0UdEfYtD8nC99wkgLJuMZ4s1Q/l2/BXmE7tGgfDRqQNuCUvcwBA8apl8ycsGfle9g+ZqYscmhRjEq' +
'Fyke/Z6oeO3mikqQ0jUlOfBupfQsplMa79iiTlVib0RVEczh/sBzC40k0AiWimWUC3DjZaiQ0Izx2/OumLazbBlTLQMfyssH/iie' +
'u6LMhHIkLds16zpVfjJ6O/gmoqOjTbDlH2iRZBLdYoA12rppNGHLMMnF+xNKnCBvYMnE+37xlP6WFldkeRwOHOm5pYKT+lwad3qO' +
'iYnSc8xM5NJHllLGbPY/B7l4maR2npiDKU1cDpvfwftGTrtMEthIVzWF8FGc1DUnhiMhq6ez6T4uOMM4YWGt+l9tZAnbF6AKUtFR' +
'r8kK0HzlzJwA4e9UV1N3rYBebgHlomymo5vZTF+LjciT+K2rNMeGCXSZxJYnZx+ffKRjDbjoOJRj6Clb4KQ6sECQVAdu3Vjg0o3h' +
'3sG+a7FAzDbLmrHApRlDUCpos9mVHzqtV4nhwEYSQpaYt1ZKsTb1lFI55dkpHIVqEg2nHrmqRa43QY0mfX/YH4ON1e91WnpI+sPG' +
'vAZSeeYPS3rjRhFsXOiNA6ly8BqUQXS3SFh8c0ANtz6a1zdAWwSiEomNqWcscQRJLKr+RsEt/I2GMjK9uGFlUEeFWGi+OpV8dSod' +
'udKKpJVekQMwbvFUu1elgB+HODNH9NQbeLU8tkquQCd64fzkUR2jXUnZnF70YVT3CNyoMVlyeqVgQGsq1VwLSx5GtX6/sSinWCAG' +
'dU5JetqFi+scvLMqZnQRXekTmF1Qd84DdE1vLmpZzJNYGOZyT4MaObSuGK+nUmLYVKt0o0wtqzjcjIv6GERLCVlmTwu6XeSlnEoD' +
'DJm+A2m/dBHoRgftcLKcEuIXsAZ+qxCi2WBsh4/oSAWv5rlfhL8cSMciNe4I4jscjG/vYO3Nh33fHxr5cB28+ltys/YbM9cdSrVO' +
'mAOeX0r6TM89W4AuwKGpkl3DUw+bPd2Mfap60QgMLXYnh1iAUsqiTKIU1QVdAD0s5XqYGQCmWnFuxUdktdhFlsU6c2MXKTOlq8lq' +
'rF5WRS7SHM9tAy0yXnGjOEJ0dtgxfzyNvc0rDC1vSPW7Wf8ezrnvT22MIhQPjwKNUTTXHpXIpp76pjccqKaXG74CqnrbdFVIjxuT' +
'Vb0rZmt/zTu9Y7fH27vz9TIIA8d7z6B9N3JrW576ZR0/IQWi8WmE9E+GF6BwP1SPUWil+8hhgLqRSnCCbrXB0E7zraQiuB3oSE8b' +
'cAv9kQrgcqCRvKmFngr5uYhSyr2IBoWv9mKZ1npwmeYDOkhSTe6IqlVv5E0xo6DxGqZBJjAkjSHBsgFCeBuvau0P7svo1dFg5IZ5' +
'KbLxqKKIbjpyyAnFbiC67E8o9ETmP/R9gg4bK2yRmWMPWLpo1aNn4ql6jRl7iipBfZUbYi8pbmzqvD9HN45yP5zCdaBj3eXali5F' +
'+71n+nXXgybVfd+88IZ1fV9LL3UJwjGa2Wq8I7mjg9LjwMYuaeePbnNthZo5GB9EgOFp2PW0olFGuRig98PS72nFqj8qo7N8R2as' +
'ZchbGwPrkUSaUeg9aHuaE7BPYZz6ouHAFsEodELRLXhIv6aqiep5deiDVmL7x1AGjS1NVnjG01NhwIn0rJq2Ec+TmEKG3x/qJ0Yy' +
'Q4Rxga/WG+5OvgRHEJwYUNJ1jABlITNv1/27jGekh9omaShOdcAOopSgcuoWUPgXkF6KhnkXcfDfL/hIr0blbB4bXQPimYdjT2bE' +
'Gc2Gcw99mMZ+EaN6UBW7Ist7gY/nVsNCsRGGXUHs1sUah3GXjdFg6OOjg/UDkvewsMzLSs8pGnN8eAC+Rk3C3zKx3MF6ng51xZ9o' +
'MjR7ayADh9S7k3E7v/amNPY3z5g8PZDD/tD1hNOAItakGfyPpp0M4da6K+Jvr7yzC79FF8rDs7I1PFKYNPYwa9EBOmtN1b6hzE43' +
'y2f+rpit5uHcmGUjnBbnBK+XEX4DBs7iw5m+U0svpNFzrl40xr+Wc0GEfC8zhwN8G4a4S3ev5lRw1eyFkyITXEWAWw0h6L28/caD' +
'2zpdHdnOlQ5MUI/wjGWCWjsh3C0uVWwGW6Fc54ECGy2eBRPzSa3XkTRJbPdZuN8kGeFUsZBnTpSqifLpUYp6AC71SxaJUYEnPpP4' +
'sWI49YJaf92p2aqHrd4zW/UqrRJWFS3jIY/dyXA0DCuuama79A0KYNB6c08CA4F3SuUlqGjp3axmgu3+/Nr+/Kb+/Pb9aS/hKF7D' +
'wm7aOAlPuTceTTpKhGqlYpSIQgcBAX3pTuq7AFqkjeuQi+/QABW0Srdz8Z0oryJ/0i7jmAk7JP2Qff+gj+8NMST8W1lKVLzTARAM' +
'fVIDo7SD0tR1QjJ+Ywc6ZNYVDV4x3eKdYOjax6hlC+ozcxj6TKJIp5CMPZMY05aBb5UKjqGmpiIPLckVRhix+yiHrWdw1tlFla/u' +
'VSDV5MzPJP7uEdw5UFUKwnAR3pWDQZKmX6M7dgPFKlyKA92FPzUaQ/Bp3RUIesbLMRIG3dOM0NwDPhR+heLqbI7NbWA+YdoECCs5' +
'XYlOuYUDH4yKmJmR6Bk8LsBRzvfJdFRFoMB75yxapyCF7NNzjNTDFG4rwdbJaVILwQWh4IHnOy70W2FvaaGyMQ0ixgB4akdMbnLA' +
'PK9FD2jjHXtEe+raPwR7oAaHKuF6BCi/oVAde+/OkTgu50i0siQS4vaa3F6DY7vIGVoXjsrZEnt2IkDF8c1Qz7SOZEw6/VPH466V' +
'IRfjH/kQJUtzvtrIFmvpUTtF/+dm1nxdpEg7CgJ2BF9HyO4ql+OseHO4KfCF8OymQOZcS6/dOelHbJGnUfZ70zI930R4PgZaSUTf' +
'0g2sEcT0S1feHgXmYpVS/22Ccykfc587j/nodpjXyI3buadmCshjfpPTHDhaknrlmqYsTfJEwl9IoglbVMzHvNMuDXxg1B61qN3I' +
'Huuc7QS/PVBwGEE9hoYsS0bKobR0o6t2FRjDoRr7upUyYl7RRYxKccISIpJi+4Oxk99p5RHoNkRP3N35eFUEbvZKBtq+Q+Tt5OOH' +
'Hz376Zc/ZQ/kNwNodXKxQATCNc/yBQaSLdN9LhaISJrtopVIF6ilWPJ8gS4PmUh3Is4XoLPCZrb8VCyQgp8mG7FdoC7p9CxRDULW' +
'9wUDFG/MbLZArAEET8aWaSgAjbFAXYUOA14gu6w86KgH1J/C4Kwvy3ZplItHPDyDKf36TV89SfaI0Iye3FpruE3iLBfpCRbpij7b' +
'8SjO1UbI0yu9JWDP5Fc7kazZKgn3WwGtARTzPl6JdRSLVQfYvDvqpbRUPt4AynveU9bCeL/ZmJm+dwkCEuJlst4kSdrtdruCdKm/' +
'+AXccD8Ad7PZqEfp/+AP+YTdB53s1IMHgZU9XFyhJzsMl91jnV8Azgh2pH50qxFpPfWygi3WNTjlzodwVykHyR+yzmPUinYaa5/z' +
'FFYYzanECsNBgr+MilAwj+JcPja/5yyChTMW9tVrcfWFqfA7i4oZPoty85W5+h8wb+4DOlF5kxxXNom2BKEq/hxUyc6F7XZCHp/z' +
'rBhxeD64UCd1ClfB+eBMRKdnuXxQNmmfD05F/iiJQebrdvxVx1Jl3jmt3Tphsrui0Zd5oNcsipnoYYlXr7+AzfDqtZ4weEob7AHt' +
'iru0j47pDaqtKG4Ifq43BKmjf6fJz0WsDpJuzwAt10UNzHLW6ciHFtUtihZBF0bLp4alYoYUfWj6WWfJdplyxrNMuh3TIi7YLknZ' +
'OuVbweLrf4AY5UzEZxD5HUGGQ9MpG1m9zdVJcV7wTC953qGdWjxDKqbVkqd4qZ8g1eye9jVBfUVVvoDawDNTHBF2AciZY8v4gAsM' +
'72Cp4pyHedEgAAOM+6zrbhi9ZMAAMRgVvB/Sru72UX4JDcC8gjysX5cPEG4+a+ffu1fybQjP5eXBQg4ASl2RpnB+zB1JNwuQ3/t3' +
'2TaKIwbrzsSWbfebPFrBCpyDE4BaHbUgCTsPGIeX5wkL91nOqfP/0RuMh0OW7AQI3Nf/VWS4oNh0sbLdrVhFq6THvv3zX6Gw5g/h' +
'ukg2Z9EqyailOGFIt17sszMWgY9zlvwck/uuRJqCLAeu6pv9hqcDFuBhKPqSoZRy80DaEO/yGM4YB5em4ttg5aJ4z/WngP8736VR' +
'eJYMaKcR1l8cmbcS/nbfSVEcyQspWvUZOUX9v3shvYXrKFpZV1GVvusJugl1L2bxAzZD4Dl7no9L8/xWyLofDG2y7vvDt0PWTzfJ' +
'km8Gq5RffBrFEWxeOMqwDSApEvMwUyMpRPoW8bZ/6b7sSZUnXk/JdzzvesfCeB/HYnv1YbK6eo5UCOzWpjUbKOzpiaEY1pRiYZID' +
'fZi2PF4hSEc3Ot3zDRyu5T7arHpmCJYYbOUssffeY/IwOOaQzoUabse2E2+zXQoTkyYXqy6o5IzzV3QA+kI6iQtrxXATZru0ZGgk' +
'hz/jSXGRicElNHbVsxUOW4o+RLQ5dped4HEajS3bGSLRbV8TIPWahxii4vX6bPva6gy+/Qmw4jg01FajB6Nv2+IqOVzeMLHJhPEl' +
'rv0IK2tNC31O3xw8/IDx9VmcXHR7xN0hY0FEhDwnhanaLHxvaGXXKgLz0MzSGB9udmdc0a1tFHdRJaGauWtA+h9EADUEK/VxoD0J' +
'cFXuqs/ENBulJ0HpiUPV4Z53+8uJw7rxp5MKvwR07K2CNW/+ML/yYbPKh82+24cR/TDdlcj7C9zjlQz2MhJpV5hojjIdDm4q3Ogw' +
'iOI9UF7cXsUj5IBgF5iONibnVIrIQm5Lk6ST5y+evHzMdun1b48gO7JIo5+Dr2JXsgZ9m+PssUxsd6kAp0bG1TRAkAoTcXgmFsCW' +
'7LcQb3wGoYB9RlKTYB8+OzmBxwUT0fWHqgGgiSIzuQmcJ5+JFPiVDT8Fh3/N1/QG7JN9rhGTVStdqtQrKKpmZBoYFS1CA1QYNPA+' +
'QGb+sFZMNmmhvUEbKJ6G1KzSscxQ0NyxqGrB7sOoz3DOpLfQ/TWg/2dbDlhr24UqtwXjDAQObXjKexWW/7tx/GELjr+B4S/z++Et' +
'+H0dZcMB1QrjTbPsPm0xGXeGyB0AT9pFttXccaCOwZqZ2jFZskzFjnK/o9iUCXYuxBamEJhzyKyx2YDPdgygTwC3gIGRxn1caApw' +
'JnEsPbyapb4e/r4jb9qSdzdoBGBJGpQF767XvpgUsO2YuNZCVd3CFwGLWY+pehBVVSW1ldFq+Kfp+lKDqyp1g6NJr77sYOLbpT2/' +
'obRnlR2aJW3XczP8uHwpmMobdH0bjOE6HngzBTpto9mV7+l5jaccPy27iJuT5fDusoflHVtXngqyRdxoHosN7GcIKs7YaZRKAMVy' +
'Kq0aNW29x5h/IPNrXUDfrBzQV6QTkZCKngrru89gXl8+/MlxueilYk4okwfMbUChdQ8oYZeRykP6T9o4ik5zkGEQSi8JFyK9MjX/' +
'6SXlWUuv6mrJ8D7fthjI53agX50L1xunHUdGtYjBRvCYNlRB3ZG4m5wqMaozAnEbapf6TJhqDeBc+khNjOwjPORLDkIbotEh0VkA' +
'rRK5kDHp1d1jhnkDTdKnpEysuuk+O/s0WYkuEjJFuw55wpOBedSf1jjD3yqsX2w20S5Dd19ysWq6LOa+BLgdmu7ag+HM+jn3D0dx' +
'Egu9EmwFKRfuAdZ1sgDaev1PcE0kaXQaxXzTx/tFwD2MV/86SbecihiTbgtpAoTGH13Wymd2MRIqlYRqiSqNMkOdhFASECa3EBCk' +
'Uw7e+7MarriG8rVj+sssvt+ex9dWIRBMbjY2l7lTeOvxWjg9hw733JSc2hU4pO4A2GsGx8fzNFru84SerxL2s+SUr5LUgmrdw4mS' +
'O2e/K0jOfgcneL8bYOVWqcTnfd/z+/64JpW4X7LDaanqHhv5JAf7Qyk52ZJMn0HSh5Mm7KIluRitBDsHXEEQMrZJys/5VqFra/ZO' +
'HUGbup3t2PsgqvPLj3cVInenkOF7pVNkMMVg/uuUeSfg08ZBIYsdSO826XXK5TAcSwzgwrpg98H7kETRiZy0iwJQ1n0YLTawrlVK' +
'pmO2TE+6F8qRI9zw7Y5m6r6aKYpE75mhhJLWGHdGeUqWOCcz51Lbap4lCR5XFN9aTDUaMztgjPOAS7PeoSm1Kp0Am4z5X2dQY4pf' +
'VO0eqPzMb7dSfuNSLeVaLa/6bNm4RA08e227tDbLK7lGyxsvUmHllraIo9L/WBRnOd/IOwlTBfLNZsnD19WiWm2f5TwHRcTX7AIy' +
'LybpArrGC4n+StMkzfBP1Rr9WkUZX27EakGeBxQABC2KGJ8D55juhaX5P93zdNV9HcWrPlvHfTzXfcbTU31GUYBULfziFzS8gerL' +
'PslQW2uZ4ceA73abqy6I7LLVkvpXWw5KpAiFVQbi/X1JqhlAKQOEmjbmLEBeFJe7TbKKUiDZWxElGo4SCm13gM7HMAs6VNSzn4pQ' +
'LOEJ6dxZhKKxlTwDgqFgxIjEtBI7JL/APgu+OeHnsOnos+DBCznGB4Z2omw5CQ2NMWkuapkQZvZCZY9L/egr7Likr7PCu0C+wbHf' +
'u3esplw1PQg53CG9Y/bGoVFzN3N0ZDUjh+No6U1JqT8knb41dco0ovvZxzso3rU3laoFLeCcFh+qXh1b4zZGdmwMAZxt3lhsgLlC' +
'sOTJHhNqx/W7Vo9QWzjhNLyC8/NFxbSR7HOnbaOurYuzaCNYl/aalAaMbym+3z31uhMfP1Sv1xtzqAOiHsVY6akmJMULFJmMKuyD' +
'B2zUKx1/RVLgyK5EtqEcwStxnmzO4XiV2QSLIw+TOEs2gt0pmRBB6KFXgwuexr1icxpPu51XYNc/QlHtCySKQAIkaeizPWUFUQNY' +
'dJBwQtsiTQdbkWX8VFhaMiJexRFUc91EzEqzXqVqJUG1ie69Kdu3fkrk/6lAbd1ln131WQZQqX2WgaoJrR1gz4DfUQx0G7jqPgPp' +
'F+wgpOrrs22yEn3Go+3DWH+h0ucg/e/Im6bTNztGsxpdCfKJIq6v3t54KIzjTa1tT369cI8bb0U5atscSOOGn30crqjp6Kmgit+t' +
'n6cCeY/aLg2rlpxKsANba3xsF9O9yILmhJSKqk+QJY0vQhc1WfLLL5erR2ecVlU74Z2LNIvAp82TnnBwvBf0j3wi8sex4iv0jQDg' +
'hQZfcefO+TEeInxeoRHIjxxbFEjaxtkb6iXKHJ0YJ0p1BXKE3fyxakJeAAunDlYdcDnfPfeKGCXKlAGmvle3QKpAudJTcdGrWSn5' +
'Wh7/vsbAvgR9OKiO7rNcZLm4f8bTWGRajfQlEryfKs6wclyNQo+JZXTsWSq0SRLgHB99/PDFl588e/Yn8rEyjl3tRLZgz5Y/E2E+' +
'eC2usq5lyuqRD+SbniLnF1G8Si4q1PyH6sVCzsTLswgu1HeMoT+gIuZqHFvDNgvoh8fmlJol1DPc/nIDfa02M5zyvM+ysM92Z5Kv' +
'RtcE2G1hDkrTEGAhtuIp2gfyY/kBA+tZFgqEPczCY7Y74+jBsjtDAegYG41ENtiI+BT5xqIX1ErqPWt8sEFc6M+T1/KPH6OqjirA' +
'Yp302clPn734CP599Pjp45O+NjI+ffgp/ARr35cvnsGjPtpMfpSkz2GQes1gAeA6zRUHbLilnIpc+qR8ePVk1e2c8i2Gv8jyNEVY' +
'y+FwshE5+ylxyh/TPyQZPgAZK1mvP6eHyXr9Z+SGpE9rKrLo50KeWeorLXracQBQluOCfj+ESYni00cbsKGgcIfklmqu0KCoFW9q' +
'c4jzKBTPo0uxecHzKMHlUjFwsiPlcpPKv+5CW8fqrXbASdWf9P4dpr9Td6pauM8evnj89OEAgOxULfXsrFc08NNqrx87e5LT2P0p' +
'O1JNs7vUfw8E22M1vd2PdYkzu8Q7b96Rc8JXq8fnIs4/ibJcxCLtdmghOn25Ir1jvTRqD3wf2o5WPfbgg9ptE0Ecm17c7Cy5wBpf' +
's1edrYj3nX7ngkd5FJ92+tDjfpN3CoyFS2j5+93L3iDc8CyDsQ3y5PR0I7qds2i1EnGnzy6R1kQryPmFUiq0f9vW+Wqlm4YG3xRj' +
'zxOe5V3Y5EgicAZgC3y/28FXgN6UD+A9ngW8XeEXPM1APzFIdjyM8ivUdwINehltRbLPu12cwWopUDUEYJJgb+SMr7fQajfGCk/3' +
'26VIu9LCMciTTxJY2ZM8jeLTbmeXH334As7iO5ZKAiKd19EGdHjbZJWwsyjLr3+fRhwcG7MtKPe217+Lo+T+Bpo7yZMUWGRm6yj0' +
'rGzEudgoutLdGXd1V2eWBR+xHjh89CTmqGdNLNLNHyXpJ9BUd2M0YfoCmq1tZGv3GdoU7eYud/VtQf2xsksgPe2Oh8oeuUsuSr0g' +
'RtFY9nOXje0NkQq+ep4mYPCR5KqQJCXh4nBN/A8nz54C4cpE15xSOClPcrHtdhCA7GjFs7OjHbWXHZ37nR7qsUDO6Bj2K2jzvffY' +
'wzTlV4Mow3/h4UBVNU1EOIpopU2A8GXq84E2gVWYXwx4mEfngvZRYZbBytAqUB+jg1fR6tJyk8Qy772HZVEm18qfr9mK53wB1cGZ' +
'8LKPZfqo0VkU5ZXC4I0xdxtxysOrG04fNHZ07tVMHTVZGRxJctHqEtVnMKgF+5rFHGJBOs/ptHidPouj8DWEHLA36gPkGHH0WgT8' +
'EuRug+O4fS/Eq2BPQHCimBR84ZkIX++SKM7x0C0wc7vYiDAXq+LJUmQ5ngL8xXMyYAAvh6EpYgNSwIJ14ij+GYRJZWJzcpGkqwXr' +
'vOY5j3kH2HK4IYqNEG2kYqXY98dAXbJNkgNBkaQFLAaPn7588ewnYJnL+IYvGAdlW7LdiTjj7JxHbJdy9viTx31GVOerPXAlTLfB' +
'c+koZK452+5XhQaQsx1PczBRdMXlYMF4vI7yNLr+hwRaAuDeGAwYlAOReuHAP2xAMSC2jC/ByhGtBeZkIIcS+tbtlfy+J3h05KcP' +
'otXlsS4B0wd8yRlP8aJThWC9BnJ6e0VxnFtgFOFfZwUsYdR4LtlJkyTpgzufz/smebQaK22QHunjjaZxX5hN21Rc9t2r70Fvrp4y' +
'NaimH+Y5SnVW8WL3QXGIG6Hi8PxlknMYi5QwzvlmL7KubKg3SMVqH4pul/fZEm89hKqUV9+yRzQLwSKNOynhq2Sff5qdSrqsjyId' +
'ru93O/BHp0e9DXKIzMSm1KiRMkGZ6kMIAQDi8uO9SFOIEOvQOYWN8GS1kDtjAJ7TuNb0DBcXH27oTMpF6NPtt1DrbZ9UNZ14DEuj' +
'NubYGm2ncwxFsdkn8W6fGxVkJ9UCW35Zfk1tP+LpqtMbRHEs0o9ffvoJe/AOY50//Prf/O/sROwRKzFMHLwE2Ak5e3/5waNnnz7/' +
'5PHLZ+/fX36weH+ZfkChWp0//PqXv4H34DMlpwyn9h7rQFH27Z//L+zpOYPX623eldOFQVv47kdwOIq3cqNDbbOPv/mGUQc0/6oH' +
'9n624zFDfuvB9yTDtRhMx9/7oIsRYd2fPn74/NnTLx++fPni5FWxfOjn8KrT+aL3avgFdtd7/z609YHR7bd/9x/Zc55l0TlfMGru' +
'+cOTkyefPYam5O6otoSfBcWLUwFPAf8noUSS0gadGX3RhyD/+uB7u+Tiex98FoHDJ3hMgL1iLTLeZ2F6/bs8CsH6IbKdCCO+AeoI' +
'jhKCZXvO1lF4xlGhPJDf01FnFCTcE6QW3+924AdPo+RE4MUq35nbg3XeT3Z4CnHTPfjekfe9D/7w63/zf7CTJM0FWFREfP1NGiXv' +
'36eC8lNIhh1s+a7bBak8wtNebg3mJ4J5+R7unC787eH0DXDustDYRqr93uBnSRR3Ow5mGLZtVuJtQXYF3STYJ8QF+8mLT04EpO58' +
'zlO+zZAJgXYHGT7tASPS7UCFTo9MOWGS7MBq+g5juvCO52cwskEUr8Tls3WXSvVAn45Yb1RpwTrnWceUmESOTkBbomRyXFvgOEDw' +
'4MvPso5LPEpANNrSeM5lNAlVeIT9HqhCg1OVonwjPsUPLMk3Zmn4iEfPjp49x6/47KQja59nz3Ad3OPUYtyWVEbGWKHVm1S1xkwe' +
'lh/msar6FLZFdcTLPD7SU48/sGLH0Uzzp//h17/5e/boxZOHL9jJw08eMpwK9vQh+/TJ048fsh89PKGIVaNIMUewrCf7ZWMneMvA' +
'HPM0Fad7wfZbxrfRaYKs1MlPHkL4tFiw8yS8/k8Z2+zBc/Zne6AefYM3QvuzNxz+AKj258/BTgO4V4lYcdDia56JihWlvPEPjJLw' +
'uGhzQINbsM5He3BxgbpZcT2oO6B6TywKogau3Ugz+5gxl4Gn70qkRJTMefo4Au+DFhMFolEGueERBzjNeYokNk+AP02vv9lFK5q7' +
'jG/gJXCJQPLSBMsZU4bT9fnz+/Lb4W0xUR6+OzBDWCfjm3N0I1c8bgL++iJNeaonUA0abFhyeCDZYNRtmqMx69BHJLskxixjUBAC' +
'AsB7/9u//YYJliUbbFvdAh3JWCg6ksThJsJ0ZKSTUNRHHkuLgNSWVedQk65kJaqUNxUr4SC8F5m2qG+vnqyMHycgZJDtPUm2j4gQ' +
'djr080+iGMrCOPtM3VLEvQ9JG5nJwF9qbsOz/IW44Okqs56d7Ldbjq6x9CwTGRhGjIFAeEZhzMCmQ9Q9nlDRPxFX2rANohHf8Hvo' +
'/wErAm6iwBmt+AIYxnPwE2Wb6DxNjkIeXfJCBKEwkOdJJqM26feniNsKDDT0i+JPuBFQ5tUXfZaBR6H+td4kPBep+pmkS13ujL8W' +
'NJU6yBpIRLR9WVLGhkkcg0o1iZ/tRExXEEjSF+jKdZENQBa8spAslKUUa5AutqkGegRcZA79Y7JD4k4N9dnXLIlDsUBDM7idq9Ae' +
'VBpoETWHvO3FpQsPwmRDxOEsz3fZAon1RZYt7t9HenyBf8EwaeuJC/ZTsTxJwtci71KL94oWITCjR4UHSQxDBCMODlE/lVZl9IE/' +
'x6MBWb83omtoMsT5ANQCvaItxKnRh6lwuil2d3HdvPeetYHRqw62ZVnzA5bqCHcr2qxl+W5lv4I/j97ov/iFPmDWOdGKIVKEdh4l' +
'sbjEC4VHewyGLiT8jGhdxr79u7+240/lkHqoCgZK8gLVst3OH379q3/NHj17+vjz63/5jD16+OQnnb76AGsc1kG1nXKVswK6VuMf' +
'A2mUgbnbbfgVqIJ7+gvM3tgffv3v/2ungEzGRUEjZbEoLNwInn64z64A+eb73Y5I08pV1Hkqg7MzcbqP4A8RSsqcifQ8WiXpgD3e' +
'0P3GRAbveAhxWkTcf8WgIQysiZPzBDQVHoSG7vNk0DkmWdBgD+NVN1n+DE7RgYN5kQ2wNO7CDJXE0foKK6NeExyuIetuyjioRliy' +
'ZxmPUjhV4O0Kt0wUh9GOb5STFYSjSxXMgoWpWEU5Z6h8gcvpZ9ffsFMenyV71t3xFK6b3oCdCHae4E0l9OUHTipJlPWZRQuhHdVo' +
'dv17xpWu5vqfOEaN1VoudvxUnEWY06E4TTc+S7ix3s65eSMtYst9dvVhHuu7BH6DESAtkd1M5LjJlnkMTS3FpgefUFRf5rEirMsc' +
'6DI8qbrj4EOe80zkA2yGqpob9rj8AOgnFJWEFTa8slPo4eIpMQdfMWa0PCrP9JGAg3D9DULrUNgN8DSQSjeBe491XYelN2AvzaOC' +
'xwM8n4cYx2EcE2MwXzd/FU4pzTNOK/3p8GIwCtpz3NOV7I91Fj4u7QmYdeTITMGjzGl9XR5nEeVaN9Gd4xLj4uCAjh0cEFo05W60' +
'R9VnnW//6vco8Tz96BkKNN/++T92lPEV2QbzLpMKwuy00PUBv38ad79m+YLJpjvkFgTLaGrxDCU+ScCFvAdNKirv1pVq1ZqhzZQK' +
'RKeirIeqQKVTMgOClNkvA69Q2YTSgVBV2hdZiGI9jU1xo9JL4I30QIhX3W12SvcNbFbkrkFP8f+JNZdGfmKyURZf2ZMklaaDPPnJ' +
'bifSR6A31gfoDhSH41M3tI+i0wgFkfD69ysQYVdkJ4ATbPJ1xtbTUyM3HhgYYOfVbDqcYNc+g3Y6ffq08i7r6YUAiaty+nh2FYfG' +
'ekgbsLhET4Dq3aIEUVQNfCa2bL9DOQ6FdoCI+eThR4/ZRw9PPr7DHqWRiNh+S/MgtQcQ1xQBgNBaaTsle/NDyd1AN2Qn0BpkVIaR' +
'3lFzreT+CC/uQw0mwC/SmH0orO4uJYh++7e/+r//z79iL0Foyfg6Ko2YfXZyhz1GLS//ah/Vd3ieNXantkzMz6NTnifpAKe+8HLl' +
'YMFnpdewlqCUWrBOMaROn9bijemQ+aV295Un2N1quIl2y4Snq8EFRJq/BFcWNPUfF8zi8ycPP3p2h/3h13/9rzrlLmQp9VX4+o3c' +
'S6nYQsGac007lfamLNnBTyhqOjUedAgywCpCD9dC7OehiHKewsFAdvH73c5G8POay0SvWSrgLHRJzIfp+QQqHRoytkwDrjABlaYB' +
'iX3YKw/Kd/ZRw6/1ajrH1a1+i+xKqjtoBhwMI9jKRLpKLoA0dIUcAlhWBJT8SKw5CCnQzyDLk93zNNnxU+wLMTDpbpNuYWUJZMOv' +
'RJoN1lG86u6g5d0gok8CDYe8Mqjye+9RK4PwLEmyKNZhFMfmZyvlDe10UK2UdCvhGc8VSWW4j0GIXacc8B1IacSzsksHfcSf/uTJ' +
'oz/58jNAzXnV+TDhqEe8w4gadPodIGMQZfnVPtokIDP9ptPv/OmeZwJOxr//z51+54U45wBD8UP2h1//6l90+p0f/xje/dVfdPqd' +
'HyUEpbVL9mFyp9PvnIgt20VixVfYwK/+104fuoW/f/lXnS+OrWE9evbsOQ7sU8FCVINyxq9/B4V/8/fQehTq1LeQ1CXawqv/6Rts' +
'M8vAcn4KpwVb/2+dfufRHnV48H3/M31f0Xe/8/L6vwDJxgrf/u7fdvodOm9M7EEfw7NQpFD43/25+ZFfSKXQGc9/EoMYVnFwA472' +
'T/dR+NrycttEWc09wn5ofv9Cr5HSUZ/xHJuzDXVoCWTYrHZ56n5V4ciWDVBUy32eQ0QKsUBLGQPG1PNjeGQRpa9UyUaaAQOWxHrB' +
'vuqzr/ZoltWaHekNUvo0vtuJePXoLNqsusuCb7Kdyx6d8fzDPO5K5iOkn5b5IBUQgV54eR3bK2K5+AAswhlH7gCYNWO11gRWKPv4' +
'kRCrjul3GDUhfK2icyq8is4t4wS29Wl2ijc98I4GnQBGgm1FgXqJBXDq8BX+Jd8WA2lcXfj28gpCo2hKJi5CjbI0+ZVnpT7g/nyK' +
'ut/sFDsgNhomza4WnZMGjGJe8H0Ib1IRK7fZD1jQo5q0clQTH6yjNMvxd08KKmUpFMZZdqvrQM7KSlkoKbcGBMnSPdVnY19iAgCR' +
'lqv9HIKErT2FcWpRnBW7Ckk5reAdRenVudOUAcKx5Drx1ako9tOH8FOfO/hRWqaijWP5vmGDY/QBSZX6PLz9S/ANcQ5FFy4RRipq' +
'Mcpaf62cz2LXgl41ikFSxJKNEw21yqUqFsI7skW9kuq3DvOwKECJdpdWpc5dVM6znoVHoNF1zEPtLiq1Zin5gAxZ10UE0lgxh1I4' +
'Oy6LJVjMFtmyTRQiloMXFFv7Djm2FlKlm15LwBejVXnR6O11IuKV9dFq9HpelBxZ3YKvxVV5+1HsMyI5wn34GLaoZAJpSg7vRjXR' +
'Lbe8ozmX9apQdYfJUbJjRx8os16Np6ylSgS14ZMVmHVIR6jl+zvyCagg9I/BJcXRq5/oC9irADnSwhPqZWe5Qrv2kVShEy8gTJvA' +
'K3TilPKQfnrI3fK1uCLvyldfVKSgN+ojbO9UpfPvVTpXDqrsAZNuyzQxpjIVOyts+/fvmkriBftqzwmAJQM9scgy0L6D7nmdREp/' +
'DFBq6CKIVglEbHlHAteiXhossabuuzdgj2o0z6igj/dxyNlqv9sAwykk5is+3Il0BYoNCENCk19mOioqTDSl8pboZ2jMS8X5I1hX' +
'ssbBz893GqIV4IFosgRL1kxbUQo7kTDiiqWCLEH1B6q4hWIlIsNIZHapNWf6oaUvE3LPmWg6rBikVfvzXanq5c6qZ6IaFGOyRvMk' +
'XkdxlF8dF10Uj1SUpKRz4CllfQV1a58VirexKxUjt2uo4RbFER2rNE/Dvtn1UTH8nlXPnh5V6fOdrPH5rqDAuhc46li15oRDapiz' +
'qiMuRczLfQvWJvTKRZTALZqdk73yx+2zp2D3ikvutuifQYBGel/mgJqdkykdOx6gH7eKMccnGJkuP4OegJK76qZevCu81dl77ykU' +
'8erbV6Yn7hfQ4MFC0gFdwhYbgzdLHWvXav0NdpO64hf644ottxTrJBUHnGhNVbTLK1c65VpHpca3lhZiI/szeu+zy90nYg33PO6X' +
'PgWqKqohuWpZ5oMHVmgE9fDee1Tl3j32vjScsK9Vq0eOGsc0DuBcUUGLXybPRrf8KSbNAMdGucGPVUX9qeY0HpgP6UFrnLJYXDzX' +
'oXdWKIkuiBpGVewD1m1YEBUi6CrxQPdVbKCB5XpfKvJGHkqeRttl4jKlAiMRn4lQpOCl+dtVlCdMXOYijcFbk+AQAR8xC4ELT+lc' +
'yskF4zmQrJcmCXQsQrVcw5qUiiP9OtTm5zurwc93jtYewi79CBRiGjq1CJexCYeRXOnw0QQOU55QTCJm8izZgQibPisZw40xmHj/' +
'4C61OQN/rhz018ATZGi90OwFXNAlYmpjHRSE6IFFcSj0pgA3ODh+FeJSGTvSPTdI2VtqVFvEC5+SCKXwTQ4IusA837kBHyKbVc3s' +
'9tlZ92uEHJexLsX9CoRuoa5O8JFfGFtJg1A6P/O1uKp8leqSJCFIS06DqY/hsYjuxvLcd1EK/QkFGezDyRB02Bb62Mmnn+8WkllA' +
'946SsKHBx3SaAUQmqxU7YDJOyNcQEYAPcQMU+Qfm9lNyN4QGyIuxtwDsr1Ts72c82t8HJjnZg6OGHtM6CskdoxBXOShpkkzED1Us' +
'Q1exnQcYmP+f4SgxHOXwmQesJqCmUvQVxBgYYciA2lgm43bpgoYT0/HfCwH/74n+1lEox3ICIcG7C2gGNwNImIil1AwohkRIFmwE' +
'bEpOiY93PEQ0ZhSTQygKlvL4FP1VdwnEPaYDdoKyMeKOK8Ky3yV7tuNg7+0W/m7vkLXhFErC5ZnowCGBkO6FgAzN8zSEuCoSUXIA' +
'HhxAAz+KII4QOzjHABJAi/7duYjQ1gOW83Px8778XvKO12DUyT5PCWocVSB5nv7pXuzFyVlyEUvv1zxPn0fha1I7or8EOB1/Ep0L' +
'FdJGQlihz5E1sq68DzhGrJlqzgRcTwkRHVVLjx6++OhE3Zche/DBOwViugQDzwSYe7p3wsH2Kj+LQgKuHmzEqYhX4KNBv8Mk2+qX' +
'iHoaggqToNHv3AlfQZtfaFrXxbG9ClXg0bAHOSpNHhowUzeYlynZdGkcxms5lgdSCAEMqCFErVBpetuBrk21TjFmo543NCrqEpW6' +
'8vuMir5ZkV5XapkTURpsUdcsVGlhBwtaUk/l5C3d3W0MneRuI+0TPapD7MtuM8h2yFQYpJaCzcGMCFGGd1lRFaAEIfxLmryQUBmj' +
'0z3ACKw3WqihiVCmEojBxsHI3+8DkCFWpnK6mp74wzV1UV2Zlrux5tdUl0pKC3dN+7rMm0JiLRUdQSe0Q+0poWemBclV0xpvqdfm' +
'muVpck5JQ31rdaor0VDzBttA3gDUSpakyqBlb7sjhulKLfgCvAaBuj06S2DPmrRrmVyScYHr951CVUUuDlJJi9bqO2bgG1Pe6NBM' +
'rYHDQYddXv1oGW3pSqErfQXNAg8GvlLdLQDkpSvsS5K/BalI8Gu+Us+NS0A5VNPLW33KG+tjoDE5qgcPyuWBjtvtVw1dpnGm0h22' +
'bJJeUqpsxWATnUtVFTg1Aia6+ptCaqGSfc+VvOYgZViV41RxdhisCq5YDgel/+0v2NPrv/zs8Sc6UHdjBvH+ij0+efTsk48fsp98' +
'yh6+fPHkw5+8fNYx2nVFxMk5/ACzg3TuoaWcHh3JQFCQatbRhst4Wmkux2uwY8Qsk78xsioICxrFeRJefwMzgrFrmg3JMNgOOKV4' +
'lVAkmoJMIj9KdUjgp7w0UY9c9cWw75gKA2EsQ3HUTOpwcBuaG44qas8PGNNbdf6Qj8m6nokcLGYiza+6naOjEDwswZsuhKQSKv0K' +
'zdoeU+8Un/oKCyrGxCyaCWRJ8L11tYO/w7f/4f9i4AEKccMfPX76EqMrZZ/IO0ChP/z6X0NQycmnzz65/usfP3n0rMMWKkIGihYs' +
'CpX+5S/ZJ4+ffnT9L148eabbk8wPdvp3/8g+vf7Ll08ePWMPnz/+5PpfPqMdpmbDjoSm8HZsREYl4yepGHfcvDAfP2QdGesOv/B0' +
'/MW/K15jiPOCdZ4+++zZHb2ZVfR30cdKZCE1rkK4a5xxzHgck+SZ2ZJYiSVWmMFq7rLBV3uRXp2g9jNJH242xZaxIZa+ZpfV0IQi' +
'cYhlaE6SDHdFB6BS5PxHK6M0hNSB6k3HDcQy2mYdpVsO8GkiQ5kBAwgwkibVoTRaJefwFKlMxtcumaDu0qpcpQRqyPyxTikhvZpo' +
'7tzOTKx0uqueHGV3pyKACv1hjYipVEVLZTJSCpcdnUqhvJtmYyPHrnJ0zPE4IxR6wFdiNuxIqxPG+TAIpf/o2ZMTUDdB7W2CQDcg' +
'gUUZ23B4fy5SsaWFkId8v4X7XXqg/+IXlkO6Vm4oFzkE2+tGYaICY/qMRKtUOlvDK4J4oMNHYS/3WDcltyY4xYjxkGo3p56RSVhG' +
'LBEExe/+LbtXZBaG+ytF4yCU+/w53i9/+PV/+g9YSL6WFg8oQQo0xGpQPtUda2rperOhNQA+QnZLLRo2SeqWfMNkNOwDypLVYV0M' +
'1dYGcNA/bpMiSJk+EUoNfyDfFbHJvU6BP1H6HtuGWnyVmhXXQBqioG8+LJoSDY1hDup1tNnIQfElB8YkE3sDG4PhdoHAwl/+stNn' +
'nYe65Q4eCorlLBUFN1IGoY00QFnydC+Kokp7DIxl5zMItkdXg1UCW86ALFFKZkN13NOkHyxB7uKKRdI0Hop31ybcidaYa39/SkYL' +
'3g0JxRnulVYYAzBlW4tDHiV4EYn4bL+14JoAeLTwregO5XxTp5jWWAagn/NUQgHgdn9hOMmAR0YOsQxbloECuxwfWvaTb/CxOuQY' +
'r06Z5fTd3J7pit5QEuELFZAgUuOCHMsYX+0mSvk5TwcyNy6EnYCPqGK/jOg4yl9Pwe5Q4yrZHxfx7hhCtEnyYzPsHR5CBMuxGfwO' +
'DwGCHJl7GVrBXMHpuqF7rHMEm8rW6jLbk7YIvaKIp0GU/Qg8Mci5U0U39XqlsHvzpRG9VdALAja3vJ0BZUBzJ7DMcqCVNTajR2RZ' +
'iFioEUQk2AbGqn308E6nVMu9iz6FPLBMZJnQcSu7lI6WjrTAWP50UW7QJbfUh2tQI9/++T+yRxIZh4JpCBDnlTGrXyAXqfkm3IwK' +
'37LqW9M81TKY4o802RS+9LbmW4tiNFVottobQVF0GlQkFDgu32pFSt3AiiSZggTJyBMM8ONCsUWvMxAbN4KCCtJBp3ld3rHXpiAM' +
'GGLupAt10XNQWWIMHMveEOxUmjBdnUDcbN4x3cW+41nGbkEhTsOsIbUuT+QGeltx23Vol2QbRbhVNVaC7nFE3HFvD7y3mo4YSFtd' +
'FQHXWLB5zo0cRgp+ZJud1hJt9fjtUtwiPNYGQfja3K+3XMq3s5gm7OdWXW9tdH3yC0WvYeBqHAiI0EFdFjh6ngppjTChVd3wADAa' +
'y0/XGC0JJEYJGm+KIoljvDp5vOiVonHhmSHkolcWBE0WohVKUV2UfgvlFI/SPiNDGprijXyzChRFnGNMv0OqQs7Xiv8t8l4Ad7yo' +
'/bJMXy0SN1GcIz8NPxDboMgtCrxzi4a8oiGsUm7pTZFWxSFs37+LlsGFsmECQypAHs4oXg3zuhTTJueoniqfRQW5VHA52pQOyUbp' +
'oYzCCdMIlFKQDWusrLXLfZrl+PayT2wd/SPLQn4qMR9zkIA0DSC6oaL7sNByufYDFJPeXQdTfznpWM2MAkjzq7LESgAg5UpzSU1D' +
'io6FGkKOELLL6LS22zc9m3isOKTJxNPS06BCzi4Kl8fxTH4z5NIKeqpbivgyp6zz6IVUpxVCOCI66o57IBhuIMlBzexhjkR72EVc' +
'73m0TGU0JjYp1hjpURxLVinbHQ8bqPouTUK9MxyzoedgauIsK3j2IwaPccbA9dOas8mkmLNRec7ghdR3yNnovDtdrefrNYioW77Z' +
'FPFztdvPqOJNmm4uuRWKz5QgUYPxsT4Nnn9c08l6JSYzgBQej4vwacAfe3zy/PGjJw8/udPEqgDZ/RJke9193UlaUnJhWP/VOJB7' +
'QeqlrBLTIVswX2WNQ196cAOQmXYh0W7XKO3BkYKUtJB5V9IcAM9qOlXnlwvWdRjcIL2nP+yz86sFO5oM2RErG4O9YFjQSrni6Kui' +
'zudmI1JyJ1uwiP2A+UR2+0yeCDlqSPc9Gkz0+t/moE5Km66jFUFYtVBBGZtQz7drE6qlpXzdcieglh0T0X/0+MWLZy8hqP7ghoAW' +
'9IYoGvpvsqGHNre3U5ze4YZLcrlu+jd/r1tTekLlNQd3i0JyILTFw91giJHdiSO+E0KJGamUAFTrDntBUcbxKoFoftjgWOTEFIqw' +
'5MEBAJQON8agypgsij6rf/cf5SgAqilp0TrGfMmWFeYI6flLFuR605WJtIecrPptWoRuAGhmtdG3mDhDyVHoz6kAzwBhD77rItqJ' +
'jl6UZyek2X708PovXzz8VC4FIH6ipPv46aPHL148/OiZiVlmdEk/MgOzzD2ZkGMlOReGPIiffYGwf1DuAtXFesm0QNWk1Ifa+B1/' +
'9Rfssycvr//6xZOHd4rNJE9hp6YtW/Ev27L5ktnUm3qd49tw8X22Tg6UvWNz0PXqc+gVHDYTGZCFouDzDQ8B5x7PKR1pAbOY4Ym+' +
'/htSqibGM/VAHXtToywFJiHyT0BhvLUgp40X60T0Cq1rx5xbp46zVlA+rOi8karTYfmydZoy8rl2g8qznImCkrisZNrbtewHTCSH' +
'GHbtjqj11lJnrbyWJZdeWNvZA+1CF6/QgY6FejvJlk0yDuZasqJC5R8allhAWpXdS+uHVMUjo4UuEkpRcPLwk8/UDcVc5r93mqSS' +
'XXr9+8toC27V6JUAEgkDl1MZylFDVCHiVk+wDUJQvzjJjnSKX27EOi/dNm5VSee5IUjuwQD+r/BMP1PKyeKxDiM3DJBqu+9Mz6HQ' +
'yoowIFz8Xh+zNxvZDwYSHd/0YVIW811x+AgLntQ1Bba3Nghd2I8Me8rOtqTQ+2///jfFe0zoa5q+/uab4mW4zz8i+UMX+PZvv3mO' +
'kMRFqV1ygbhxFZd9cN9JE4BmrULcyqjjqkdpnjwEWJGuqEl+9cdId6UjHICDhTBPbPhzdsTSAWwjmZiKHWG6KUiFg+mjkI0syv8Z' +
'ls+TnVX8z3RxmUiEPqMt9EDF2cxE9LxjK7MKzwUHFk8rXVIrEB7tTw0smSZgC+UDDaCe6FAkaZf8YHCOoS98xHf5PhVdMZCfLDsv' +
'tsTX6PdgvO8zVN4ukDiCv2McSlsNQOWdQ6rEIeFNLswNZFjNIYKreFOK7YcmIInWgu2kcLADgQaWwmDm4f+HVk+2VF499WmYRFx/' +
'Fa6f/AVku7KA1UGr0vjR7J7c52dXuwROIuTzViVgMuBjdijWWE+vrKbgEfg833pOihxW1OLjeKVO73f5eEJ1eVBdcuNzcFeAH62P' +
'1h17dt5n/sTeVwWYo/7M/U5pTcg3MQpfW+haOZcFDp/c/a7TN+agxW4J4aM25VolKqozfKucERkqQkc+5pwKBWQC2pCOLwJava1N' +
'U5YJsRKrblykbtM5sbIo7sYgifvTgcfusZHnDaZAx4LRdDwbjIPxSGe7vlQSPHl2/z+lXVuP48aVfp9fUXbgtNhDsUmK1IWaaWMc' +
'O+sJ4LHhmcQJjCAoiaUW0ZLIJaluycEAecrDvmwQLLBP+7JYINgfsL9g/kl+yeKcUzdeJPUkjp2WqLqcqjpVPJevzjmowLm9NEsv' +
'lk5+3JNx7e27b7//3UmiyfBBGXZRAHeZjMHdZ8PYkcWioThwNUjL4oDfv3sNpgmXgWk48tnzrl1iJgUbHWRcWxKQngdl61rm1QCs' +
'zuyBzBx6TtXDTbYSCfO9KO7pxvciPbYyYUFPkVAyaUP2gISYX/BSTg6kHS75Ure0plkAmxXl4gxxb9UHuHuxeQsaDcjP5d2CD3wX' +
'/ufFsXOlCi3EXbb7jtdrjAVTHyhTHL5sdX9rl0FKx1CWgHblm7jVC5JEhSpMfPwLqUp1fvhig9DIqbnYxpeQAFxmJL1MljbrrEHa' +
'urYM1jQ/YHLsp5vg1m1K/CbCYZXVOi6iy7b88ANNM17aMxE8KGyigbfXViAnBMXXB28reLUvZZhFRya7vJVtIhDNRKkZNgQVEnXt' +
'rtjnrGYJq0FOw5iHbT4BYO6gwFTVfLkUkKy55nf/jMjqsiX8FEzHasVB1+lff+KyyB27oe96k6lhM3Ar3wtVjkijVQE00g8yAWng' +
'RU/jyylQ5bJJ5LKgvbymO0MkTN6rTXYHSswVagxz/fwLXgkJtrvC7N0LUWfLq77x2XSvclJMZ77PglFxYBXfVcNKlNmqURfXXbHT' +
'oGibwQABZ9wBWhmo+R1O/BCs15D38zmbuSyc9E87egWaZE2ArOCJZC3PaRY2pl4pGj20RaMzLBHGsav+86Zw/DSIHQOxvhc/kVxS' +
'hHpoiGl+9IFJT8eRKjoFOWldsJtG8GSlHZktM3vyNMPqzzqEd3kO2hVld0hXf/+v/9GTbYdOATod0sduWFuPowEvH+Fwc9kk1OTK' +
'hOADp3MwfL1PB05Lz+hTJf6B+yd5vabA6OfqfdKtV/M7vGpGmNZ+eENheV81bp2QlAhgdLTJSXnH9SkIHDIFH00YpiMBQm7N7wYK' +
'x4CB0YBwqwZ+d5lxYAWzyD1BmfYGkFlwMQmmseyCmsVetOXiDCCpeaQ+6VDtOVINSvnUqXrxXG2Ne+rCof/EQ5adZvmefTQdixVf' +
'trbSFA6BsHsEtHcMmqKFxjIp3wC8Dhtr5wcu+BZPTOqJvRxMLxJgEh+0Ohv7VmfWTtShURa8xJgDJpFEuucV4HHXcBV5j958AQpA' +
'XfJN9hPHNFUg8cuUTqRof8QreDx2rAXAVfZdNp26Jj+3jIt37sS6xMA2PISCdntWZLcff+9cAIr0LQ56vPvetH1viV4W0V6ydvjw' +
'5y2QNf3ehVinFPaMW2yF523gxx/BVU9ka8TJSIHAuCKznbBR+Awx682fLbw6a10B68GsDzQePYEGAUkPUyEB7Ihnb+LSocGBeZBg' +
'fjAHjOfNOQnDjrEWPRTyjP3jx+3CJ63xv//5lI8DO8WnnaWLzp6yF+SUU0LVCTnFJOXE1RJtQysmKrN+JgurXMoP/4nLbTVAozrX' +
'BpWgZuzjCWEprfUK9MnUOa5urmE3Z1tecJbd7SlmYDuZXRwdZiHGZqGQCXzBswOGVfv611/2nlR0TGzBGGFIQyTIFvPExyF8BGUj' +
'juATvLtm4RP0jPDEKxFLBWHshtGMllSvaPP9GD5B69huD0gp0ojkoZx4XvUgSzVi26XeivgGdbm+R3+ed+jQ/MXLJVDBnrMI/DwH' +
'dqPmEUwHA5i6IZs6NJ+y0FEXWstCa1modMGWOvbC9iD09Xw6FxETLCDYgxWYcQuBGVu/I51pXg+2iF1B5IpCbIw8xG55U+tZE8si' +
'JSinFQGyMB1JwdLBPgpp83TZyGUdpUphf2yUTL+MDKwu8yCm1kW74S2DQE41eurQLFlj2m5AH5b88aud2B6NsYuEERNX/ptv3/zh' +
'N6/fSoghmRmSP9bZrk6ufhbEQTgaXbl3m/wxufrZlMdLQCmh6yAJ3DIJZu9dwHvXpoofcKuKAjZRFW8yhUoxplC/QySjqjdJF9N0' +
'putxIcatrqbvXXa3y7dC1/HTcBFwXWc8W/lc6L6mIdSKsK+qyFJRnqro+yLmfqezx3yzMuPiYTSa6irypa+qeD50FvrY2YKbYYU8' +
'iGJfV1tEUWpNxwxJHEPe901mD2w8SsNz9MmeRLXcpyBQWv2Fqyi2yESuNWTC/IeBKzZZLRIwmdP03IuNqPOd3Yw9WiDAWg3Pj9Xa' +
'V6IsxM6M15+O0mh8qqKsBXNU7msz3jAKIotpVqtQjEemO+ht5LeJvsu41fEoDVdxeGKiA2/mlknUaQJeTYYIEfB4ebIFHHPYpSLf' +
'iK3VxigcpdZAFiPfLJwX4UiidhuQXMuae+FPgsiejDCKrMnANsZ2G8904vZtvpO55RBJbMzsdV4e8SQYbF1pKU5rYyZEqIes++PW' +
'wyhFUvsWTdH5IcNoq3Rq/LhFoCreEJePpKXSBp3AGfqlWEEX6jxF+zp+0XE525IvRn1kiXaQsB4iLWA03IJPTAeyT7ocD8+BTjXy' +
'FYeElYHLHvnmPukYtseuvo0MXrzGzzIzJ/n2BN/hh1WZ/yToY91tLtBAwgdeIs/KLHPy6y8Istd49nqZ7xJMogrCTSLjHj1TyG2I' +
'+rW7I8TwJl/e/1LTtNiXu3f4ifiDffLJQ1Z5+EXVzypIugE/0XS5OFuQ6iDRa2VmUMEyrlT1NKvg9XahPLlQvG++ffP23Vff/+HN' +
'q2++arALfXRUo1AbF5bCmldgAtHP5IB2EKYrbU0GFPqO1xCYM2FngvtEuivcZsDHHnxyGe6znoHAc0YF4aNmCtyHPeXJoU4VyBev' +
'gPEJG5jiUSTLlORnGYcuWxfAousCrfdf4xf8oPvc8K2cHR/TyW7f6U/f8zTbV6DrhC6jGxSqqLnebqK24I0UcJcJ76D2OM4VX1SD' +
'9OCwW+ZFDhMebBKIQnEAVwfAb1nChgEaijzYNy1Pr2zSZUf8cKTB+RNwLqU1bAMvhJDwNdRLa2oHaYGnIFMf4cO6wGNiXcAXnAP8' +
'jp+ojgI9b731vgTMuReELGmEclaFhnDGqUEKGSgD73ap9+YVjFTtJ6KMXTNvajk2BPpZCe7HN/f28YqoEfBV/7KkPCEdv7B1BK+g' +
'zGCXP9J5Wop/hdsUr0B1gd+xiQEWssXx2saN+PASYtAGG5p+AcwRYGbFBi27/HEucwfrGUeZX9TvIGYHEAoWZR//lR9O2JL9iR/5' +
'qx7rjO+yH1z2tbHKQMsbAOsDKgWE+jb42if0NaLVXQSjXCqlG8dNNZAwF/wjL//a10CIA+jZkJYzCq0ZxRSBPdfG4EySj/3fq5jd' +
'0rvNXn/54d/e4G2IHuVy+eF/9xBVZQsmMFZku5psYas9mPxSGdG+FlvuwqVfTKG+XKuM76lY5iX/8DfKRf4fUOvD3z78n6iUyJ7h' +
'XX2MToyKKp2rlagHy/ogs0PDdPQbf1W2q97MdPY1tecscK0LcTpLllKZdAPqgfIeJpJriC7QON7eH429T+rULe4YRr7vDifItKbi' +
'v6AGq9VZW81/gglk0jGBTPtMIE/3d1Ta1TS4MLVkoztpxEM7V9uoEYF1x9Ze9a2O8xpl86JbWWC4VpmT/MdCxesZtJ+9JCiZBZyx' +
'greUgNN5Dv4NxOvAV6flp6YzfGpXOcoqR6pyvFQFg815EFcTIKk//3lLUnrBfG9qAn528Q0JEobkU+9g9u+94SGPj0je8Bj1ASli' +
'30AgRvriRNfb7ClHW5mw0Iv1rNHlSKOTgzUcglGleYmbNxU7DKwCWdV+556yTTWxtLAJIByPiXTYb91oZRMHt+frVGVJfyvqVgVv' +
'y4vBFsw4IDWbAKwWp2UpsJqMMHYvjtVAJ7Z3HJkGQXbjrXkFcYMB/gDQulowXRbjm6qnWlbHh++7nfZZZqybjh0Ohw62LQ43zySH' +
'b9UNoAaHWzy+vcDjUbPSUVY6z+V2Jb2KinMlwwIucJewrQtjMqS9t9jpkjWpr+XmRoduqHzCCuipU0J3bVqj6ITcZQs09nEc7MI7' +
'2jezJIcCVbqi0whZlcIqAleYE51UTnxRWSooFnRZ6tF+xr+kkFLORkjFIgzHGOBhKqfCJa6AivNGoeX6BGKkOodyti50wCbSYp51' +
'nLafAbOR9gjSxmMmtbFCH1KFXvSqEBIMiuXedTVE61TRpmeECzYk7JIO58fKKw4ucSZ9O7bqPoBYndZSbm/UA1kxrVWQRfgHH8MO' +
'K7zDnJqjb0erBA4B98FAt0sUquYc6gEL9u8Qv0Vlud/JXGK6g1sWTjH6TeGlkEHN3LouRLnjFXv15ktMap0KiFcFuSkTijaBvtWq' +
'yhl/4JgNCEQrSA9U1R/+e7fMuLklUohymZdllvLTh7KOn5Nill1wb5Z0Wzlt5Q+Qo3BgEEoroplB9Wcc2lfH800hGOTV3G+qnJyo' +
'OYZ1lpGZwZcq4Hp0Bd7WEtMUcfkbBX/XQ4DZgEtgHIYJ44Fc7FChghhswGdsk8HLCF2yBS/xWhxGen6wJgMEVmpsx1mRw0xCOGoO' +
'5mMdjNqKCo1T8WBfZofFQ7Y2Woa1HY/LDTlaHy3ta5E/YjDSxsP7XfYg4Crh56gTA0958UnJQXJI921RrCVDEU2fEQnmbFY/YU4S' +
'FDlGqNsO2aAA/J3vjUhznYT2LpGuQqu2396vGP9HMfXn7Krc79CmD2Ls1bzLMv0CUBxfloD6FCYSeIKxLR3hBddDwoYPBzhkgvB0' +
'xTAyl10ZykxB1Af5HFsyU2hum5IwHvhu6PvSH+lcEXDUG/eBWL2pdeJhvOS1x/clP7W2LdiJftbwock2SMK/2+QLvnkFGDn2knkw' +
'Gi9UBxPCYFE1vmbjdptNMKjdZgOEOes650bNljoOOrHZZEUlBvSGkCd4DMEIXTbylSpuubmaqJVeuIaRHQi2QTv1rMIKSSXIN/QD' +
'L8sMMqQo75De1uYVLsvQS9xQ7krT1XIN7zXwa634EtiaLrHI49DVW8bwFy0vGG5GcDk6cK1do3X4oReG1j19/IZs7Hu+70exg5GC' +
'XR0QHjEuFCzlmZmpS/77Rb5JP1JD7GcT8HQoOFODS+I2OR8HrRz8U1AzRy2YQRCCSqQYz3ec7ogMxNgIs4BPlFIEnABWa2PdWgRu' +
'e/CKnwUt4o+36gGcSqMOPk2soggcHmzS1hzpVOhbWXnT9TLYtQPM+OufVMpoeZm7O2ejqZmzqePMGxK7xisqMyuEJGAvKTKBzCiQ' +
'g1A9yJXtE076wBu33cc5iNZQrelwqTHRU+5R9AEMGKblefWUUoSY58BVlvoIPd8y3yPpqi7aCiTahGta4Bwl8iOmR6AxB5GDz0FC' +
'b0qkKRal9F/N12Gx30CEYFiCa+p/iP3rFc29B9LGUoAGoMiIda5BhoBfSe1Kj91fbY0DZnIMPAFd4JlMdzNwFEhyjqCj0+Eooh6V' +
'g/4fSbyG6BqzSJL0kv5c4zMwmY18i6acFEyqJ8dxlE+OVrk+EGXzODlPdM8xE4T9SKELDZ1GWgJ+w57EUwiMp+KTZs4TekM2K/FU' +
'wI5b3+nT9BIlHTQjnh5aljKXHkLfsWQsmR8ClLh22SGWpYTG8idMgayKyW1e1LjPi9oDGQmy9MFev5X2UVu1r2Gr6/pqOxY1MVBR' +
'Gw4qamIheHY0zzRnhnP1k/yqp6EpANn6mCLwmoVe5HQxr0VNYQUuLFhBd/lqtDjUkkOsS0yd5VH4rSZleHLIAEmgo8tQSXJOK5zS' +
'yj469TlizWiFxhKq2oNVblmfKyC8AvOGxE3VaJP2vQkYbz1QV23UZB9Sy2ZuvMkOKgRUvSH6KH6xacMWEytvkYGwM8bQMPG8V56Q' +
'QaX69vr0wsKQGKl6iSD6FUiXQ9+bgdTWES77d40KVAOxA1TMGrkoK1yUVfN9FsTtRVnBoqi69qr0sSb5bWAWVziLusHu8bLyrCta' +
'9tseF2LlYcQb0OrAZQlvr+fs6uNEvI8X8JqYSo+uYumRRePemFPweEURp6zIPyDV4tm3Qk4cRU7nPWELaWd2FV5WQ0+odVut76Ae' +
'ueHId0HQQXQmViEG7vP4aTi2AuvNdSQqey2NDxZPmhAFp/fPzjs+X9xUyzIr6ttnLzhbl2L18tObTxnGOnn5aZFXGVRJVtlBpPNF' +
'Xtf5NlnyzXIwLkAtFruHQcVXYshLwYfZrhL1kEq5fnFwnDlcp0pi/7N5rVygiT4WfjsYxv5nzvynYbZLxSGZzWaz+YIv7+/QLZUQ' +
'QtN3g8gdhYjknJP+K0Fu8wUY/csE1Yl8k6Wsi+mMYkcWG5bkt5/NZsVhvuWHIV62S0bRw+McQs2sAJZAMULmwE5D/ZDUyKyaFzyF' +
'mAMJIJChFdgLycS6n3SsarEd7jPX8D61RV5HnMtdvhPzx3VWi2FVADBmlz+WvPj09u9//gv7VSMp6osbfvvsxc0iT4/wd11vN7fP' +
'/h+U6W/m5V0JAA=='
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
