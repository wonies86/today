/* ============================================================================
   🇺🇸 us-premarket — 미국 프리장·애프터(시간외) 시세 Edge Function
   ----------------------------------------------------------------------------
   · Yahoo Finance chart v8 을 심볼별로 병렬 조회한다 (interval=1m&range=1d, includePrePost=true).
   · 외부 npm 패키지 없음 — Deno 의 fetch / Intl 만 쓴다.
   · 응답: { ok, fetchedAt, sessionLabel, quotes: { [sym]: { price, pct, prevClose, state } } }
   · 세션 판정
       1) meta.marketState 가 있으면 그 값을 먼저 믿는다 (PRE / POST·POSTPOST / REGULAR / CLOSED)
       2) 없으면 미국 동부 시각으로 계산한다 — 04:00~09:30 프리장, 09:30~16:00 정규장,
          16:00~20:00 애프터, 그 밖은 마감. 선물(FUTURE)은 일~금 거의 24시간, 환율은 주중 24시간.
   · 가격 선택
       PRE  → preMarketPrice → (45분 안에 찍힌 차트 마지막 체결가) → regularMarketPrice
       POST → postMarketPrice → (45분 안에 찍힌 차트 마지막 체결가) → regularMarketPrice
       그 밖 → regularMarketPrice → fulldayPrice → 차트 마지막 체결가
     등락률은 chartPreviousClose(없으면 previousClose) 대비 %.
   · 실패해도 200 + { ok:false } 로 답한다 — 화면은 조용히 data.json 마감값으로 폴백한다
     (4xx/5xx 는 브라우저 콘솔에 자원 오류로 남기 때문).
   · 배포: supabase functions deploy us-premarket --project-ref nggvnsmtfjllqqbmuwyl --no-verify-jwt
     (공개 시세만 돌려주므로 JWT 검증을 끄고 anon/publishable 키만 요구한다)
   ========================================================================== */

const SYMBOLS: string[] = [
  // 지수·매크로
  "NQ=F", "ES=F", "SOXX", "SOXL", "NVDA", "USDKRW=X",
  // 보안·양자
  "PANW", "CRWD", "FTNT", "IONQ", "QBTS",
  // 반도체·장비
  "AVGO", "TSM", "ASML", "MU",
  // 전력·냉각
  "GEV", "ETN", "VRT",
  // 헬스케어
  "LLY", "UNH",
  // 하이퍼스케일러
  "MSFT", "GOOGL", "AMZN",
  // 소비·2차전지
  "TSLA", "COST",
];

const CORS_HEADERS: Record<string, string> = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Headers": "authorization, x-client-info, apikey, content-type",
  "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
  "Access-Control-Max-Age": "86400",
};

const YAHOO_HOSTS = [
  "https://query1.finance.yahoo.com",
  "https://query2.finance.yahoo.com",
];
const UA =
  "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36";
const FETCH_TIMEOUT_MS = 8000;
const MEM_TTL_MS = 30000; // 같은 인스턴스가 30초 안에 다시 불리면 Yahoo 를 다시 두드리지 않는다

type Quote = {
  price: number | null;
  pct: number | null;
  prevClose: number | null;
  state: string;
};

type Memo = { at: number; body: string };
let MEMO: Memo | null = null;

/* ---------- 숫자 ---------- */
function numOf(v: unknown): number | null {
  if (v == null) return null;
  const n = typeof v === "number" ? v : parseFloat(String(v));
  return Number.isFinite(n) ? n : null;
}
function round2(n: number): number {
  return Math.round(n * 100) / 100;
}

/* ---------- 미국 동부 시각 ---------- */
const DOW: Record<string, number> = { Sun: 0, Mon: 1, Tue: 2, Wed: 3, Thu: 4, Fri: 5, Sat: 6 };

function etClock(now: Date): { dow: number; mins: number } {
  let dow = now.getUTCDay();
  let mins = now.getUTCHours() * 60 + now.getUTCMinutes();
  try {
    const parts = new Intl.DateTimeFormat("en-US", {
      timeZone: "America/New_York",
      hour12: false,
      weekday: "short",
      hour: "2-digit",
      minute: "2-digit",
    }).formatToParts(now);
    const pick = (t: string) => (parts.find((p) => p.type === t)?.value ?? "");
    const w = DOW[pick("weekday")];
    if (w != null) dow = w;
    let hh = parseInt(pick("hour"), 10);
    if (hh === 24) hh = 0;
    const mm = parseInt(pick("minute"), 10);
    if (Number.isFinite(hh) && Number.isFinite(mm)) mins = hh * 60 + mm;
  } catch (_e) { /* Intl 이 없으면 UTC 로 대충 — 시각 라벨만 달라진다 */ }
  return { dow, mins };
}

function sessionByClock(now: Date, instrument: string): string {
  const { dow, mins } = etClock(now);
  const kind = String(instrument || "").toUpperCase();
  if (kind === "CURRENCY" || kind === "CRYPTOCURRENCY") {
    // FX: 일 17:00 ET 열려 금 17:00 ET 닫힌다
    if (dow === 0) return mins >= 17 * 60 ? "REG" : "CLOSED";
    if (dow === 6) return "CLOSED";
    if (dow === 5 && mins >= 17 * 60) return "CLOSED";
    return "REG";
  }
  if (kind === "FUTURE") {
    // CME 선물: 일 18:00 ~ 금 17:00 (그 사이 거의 24시간)
    const open =
      (dow >= 1 && dow <= 4) ||
      (dow === 5 && mins < 17 * 60) ||
      (dow === 0 && mins >= 18 * 60);
    return open ? "REG" : "CLOSED";
  }
  if (dow === 0 || dow === 6) return "CLOSED";
  if (mins >= 4 * 60 && mins < 9 * 60 + 30) return "PRE";
  if (mins >= 9 * 60 + 30 && mins < 16 * 60) return "REG";
  if (mins >= 16 * 60 && mins < 20 * 60) return "POST";
  return "CLOSED";
}

function stateOf(meta: Record<string, unknown>, now: Date): string {
  const ms = String(meta?.marketState ?? "").toUpperCase();
  if (ms) {
    if (ms.startsWith("PRE")) return "PRE";
    if (ms.startsWith("POST")) return "POST";
    if (ms.startsWith("REGULAR") || ms === "REG") return "REG";
    if (ms.startsWith("CLOSED")) return "CLOSED";
  }
  return sessionByClock(now, String(meta?.instrumentType ?? ""));
}

/* ---------- 가격 · 등락률 ---------- */
function lastBar(result: Record<string, unknown>): { p: number; ts: number } | null {
  try {
    const q = ((result?.indicators as Record<string, unknown>)?.quote as unknown[])?.[0] as
      | Record<string, unknown>
      | undefined;
    const closes = (q?.close as unknown[]) ?? [];
    const stamps = (result?.timestamp as unknown[]) ?? [];
    for (let i = closes.length - 1; i >= 0; i--) {
      const v = numOf(closes[i]);
      if (v != null) return { p: v, ts: numOf(stamps[i]) ?? 0 };
    }
  } catch (_e) { /* 무시 */ }
  return null;
}

function quoteOf(result: Record<string, unknown>, now: Date): Quote {
  const meta = (result?.meta ?? {}) as Record<string, unknown>;
  const state = stateOf(meta, now);
  const rm = numOf(meta.regularMarketPrice);
  const pre = numOf(meta.preMarketPrice);
  const post = numOf(meta.postMarketPrice);
  const full = numOf(meta.fulldayPrice);
  const bar = lastBar(result);
  /* 45분 넘게 안 움직인 마지막 체결가는 '지금' 가격이 아니다 — 세션이 막 바뀌었을 때
     어제 시간외 종가가 오늘 프리장 값처럼 보이는 것을 막는다 */
  const fresh = bar && bar.ts && (now.getTime() / 1000 - bar.ts) <= 45 * 60 ? bar.p : null;
  const prevClose = numOf(meta.chartPreviousClose) ?? numOf(meta.previousClose);

  let price: number | null;
  if (state === "PRE") price = pre ?? fresh ?? rm ?? full;
  else if (state === "POST") price = post ?? fresh ?? rm ?? full;
  else price = rm ?? full ?? fresh;

  const pct = price != null && prevClose != null && prevClose !== 0
    ? round2((price / prevClose - 1) * 100)
    : null;

  return {
    price: price != null ? round2(price) : null,
    pct,
    prevClose: prevClose != null ? round2(prevClose) : null,
    state,
  };
}

/* ---------- Yahoo 한 심볼 ---------- */
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function tryHost(host: string, sym: string, now: Date): Promise<Quote | null> {
  const qs = "interval=1m&range=1d&includePrePost=true";
  try {
    const res = await fetch(`${host}/v8/finance/chart/${encodeURIComponent(sym)}?${qs}`, {
      headers: { "User-Agent": UA, "Accept": "application/json", "Accept-Language": "en-US,en;q=0.9" },
      signal: AbortSignal.timeout(FETCH_TIMEOUT_MS),
    });
    if (!res.ok) {
      try { await res.body?.cancel(); } catch (_e) { /* 무시 */ }
      return null;
    }
    const j = await res.json();
    const result = j?.chart?.result?.[0];
    if (!result) return null;
    const q = quoteOf(result, now);
    return q.price == null ? null : q;
  } catch (_e) {
    return null; // 429·타임아웃·DNS — 다음 시도로
  }
}

async function fetchSymbol(sym: string, now: Date, attempt = 0): Promise<Quote | null> {
  const host = YAHOO_HOSTS[attempt % YAHOO_HOSTS.length];
  const q = await tryHost(host, sym, now);
  if (q) return q;
  if (attempt >= 2) return null;
  await sleep(300 + attempt * 500); // 429 는 몰아치면 걸린다 — 한 박자 쉬고 다른 호스트로
  return fetchSymbol(sym, now, attempt + 1);
}

/* 25심볼을 한꺼번에 던지면 Yahoo 가 429 로 막는다 — 5개씩 나눠 보낸다 */
async function fetchAll(now: Date): Promise<(Quote | null)[]> {
  const out: (Quote | null)[] = new Array(SYMBOLS.length).fill(null);
  const POOL = 5;
  let cursor = 0;
  async function worker() {
    while (cursor < SYMBOLS.length) {
      const i = cursor++;
      out[i] = await fetchSymbol(SYMBOLS[i], now);
      await sleep(120);
    }
  }
  await Promise.all(Array.from({ length: POOL }, () => worker()));
  return out;
}

function sessionLabelOf(quotes: Record<string, Quote>): string {
  const count: Record<string, number> = {};
  Object.values(quotes).forEach((q) => { count[q.state] = (count[q.state] || 0) + 1; });
  const pick = (s: string) => count[s] || 0;
  if (pick("PRE") >= pick("REG") && pick("PRE") >= pick("POST") && pick("PRE") > 0) return "프리장";
  if (pick("POST") > pick("REG") && pick("POST") > 0) return "애프터";
  if (pick("REG") > 0) return "정규장";
  return "마감";
}

/* ---------- handler ---------- */
Deno.serve(async (req: Request) => {
  if (req.method === "OPTIONS") {
    return new Response("ok", { status: 200, headers: CORS_HEADERS });
  }
  if (req.method !== "GET" && req.method !== "POST") {
    return new Response(JSON.stringify({ ok: false, reason: "method_not_allowed" }), {
      status: 405,
      headers: { ...CORS_HEADERS, "Content-Type": "application/json", "Allow": "GET, POST, OPTIONS" },
    });
  }

  const headers = {
    ...CORS_HEADERS,
    "Content-Type": "application/json; charset=utf-8",
    "Cache-Control": "public, max-age=20",
  };

  if (MEMO && Date.now() - MEMO.at < MEM_TTL_MS) {
    return new Response(MEMO.body, { status: 200, headers });
  }

  const now = new Date();
  const rows = await fetchAll(now);

  const quotes: Record<string, Quote> = {};
  SYMBOLS.forEach((s, i) => { const q = rows[i]; if (q) quotes[s] = q; });

  if (!Object.keys(quotes).length) {
    // 전부 실패 — 화면은 마감값으로 폴백한다(콘솔 오류를 남기지 않도록 200 + ok:false)
    return new Response(
      JSON.stringify({ ok: false, fetchedAt: now.toISOString(), sessionLabel: "마감", quotes: {} }),
      { status: 200, headers },
    );
  }

  const body = JSON.stringify({
    ok: true,
    fetchedAt: now.toISOString(),
    sessionLabel: sessionLabelOf(quotes),
    quotes,
  });
  MEMO = { at: Date.now(), body };
  return new Response(body, { status: 200, headers });
});
