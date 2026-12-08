-- 오늘의 국장: 종목 팝업 `📝 글 요약` 4번 — 키움 세부 수급 5일 (v1.46)
-- -----------------------------------------------------------------------------
-- Supabase SQL Editor 에서 **1회** 실행한다. (먼저 `supabase/kiwoom_flow.sql` 이 실행돼 있어야 한다 —
--   이 RPC 는 그 표에 쌓인 스냅샷 payload 를 읽기만 한다)
--
-- 실행하면
--   · index.html 종목 팝업(`📝 글 요약` → 4번 `외인·기관 5일 수급`)이
--     `get_stock_flow_detail(code)` RPC 로 **그 종목의 최근 5거래일** 세부 수급을 받아
--     `일자 | 외인 | 기관 | 투신 | 사모 | 연기금 | 금투` 표로 보여 준다.
--   · 키움 수집분(관찰 · 특징 · 거래대금 상위 · 연속수급 · 장중 순매수 상위, 최대 50종목)에
--     없는 종목이면 `empty` 를 돌려주고, 화면은 기존 네이버 외국인·기관 5일 표를 그대로 둔다.
--
-- 공개 범위 (읽기 전용 · 개인 정보 없음)
--   · 돌려주는 값은 **종목코드 · 종목명 · 기준일 · 일자별 투자자별 순매수 6개 숫자**뿐이다.
--     (외국인 · 기관계 · 투신 · 사모펀드 · 연기금등 · 금융투자 / 단위 백만원, 키움 ka10059)
--   · 개인 계좌·PIN·관찰 5선 사유·실패 로그(payload.failed · error)는 절대 내보내지 않는다.
--   · kiwoom_flow 표는 RLS 로 잠겨 있고(anon 직접 SELECT 불가), 이 security definer 함수 하나만 열린다.
--   · admin_kiwoom_flow(관리자 암호)와 달리 암호가 필요 없다 — 노출되는 값이 시장 전체 공개 수급뿐이라서다.
--
-- 실행 전(또는 SQL 을 아직 안 돌렸을 때)에는 화면이 RPC 404 를 받고 네이버 표를 그대로 보여 준다 —
-- 오류 문구·빈 표가 뜨지 않는다.

-- 1) 공개 읽기 RPC ---------------------------------------------------------------
create or replace function public.get_stock_flow_detail(p_code text)
returns jsonb
language plpgsql
security definer
set search_path = public
as $$
declare
  v_code  text := upper(btrim(coalesce(p_code, '')));
  v_asof  timestamptz;
  v_trade date;
  v_name  text := '';
  v_days  jsonb;
  v_rows  jsonb := '[]'::jsonb;
begin
  -- 종목코드는 6자리(예: 005930 · 053300) — 그 밖의 입력은 빈 결과로 돌려준다.
  if v_code !~ '^[0-9A-Z]{6}$' then
    return jsonb_build_object('ok', true, 'empty', true, 'reason', 'invalid_code');
  end if;

  -- 이 종목이 들어 있는 **가장 최근 스냅샷** 하나 — 실패(스냅샷에 종목 없음) 실행은 건너뛴다.
  select f.as_of,
         f.trade_date,
         coalesce(s->>'name', ''),
         (s->'days')
    into v_asof, v_trade, v_name, v_days
    from public.kiwoom_flow f
    cross join lateral jsonb_array_elements(coalesce(f.payload->'stocks', '[]'::jsonb)) s
   where s->>'code' = v_code
     and jsonb_typeof(s->'days') = 'array'
     and jsonb_array_length(s->'days') > 0
   order by f.as_of desc
   limit 1;

  if v_days is null then
    return jsonb_build_object('ok', true, 'empty', true, 'code', v_code);
  end if;

  -- 최근 5거래일만, 오래된 날 → 최신 날 순서로. 숫자가 아닌 값은 null 로 둔다(0 으로 만들지 않는다).
  select coalesce(jsonb_agg(jsonb_build_object(
           'dt',     x->>'dt',
           'date',   x->>'date',
           'frgn',   case when (x->>'frgn')   ~ '^-?[0-9]+$' then (x->>'frgn')::bigint   end,
           'orgn',   case when (x->>'orgn')   ~ '^-?[0-9]+$' then (x->>'orgn')::bigint   end,
           'invtrt', case when (x->>'invtrt') ~ '^-?[0-9]+$' then (x->>'invtrt')::bigint end,
           'samo',   case when (x->>'samo')   ~ '^-?[0-9]+$' then (x->>'samo')::bigint   end,
           'penfnd', case when (x->>'penfnd') ~ '^-?[0-9]+$' then (x->>'penfnd')::bigint end,
           'fnnc',   case when (x->>'fnnc')   ~ '^-?[0-9]+$' then (x->>'fnnc')::bigint   end
         ) order by (x->>'dt')), '[]'::jsonb)
    into v_rows
    from (
      select d as x
        from jsonb_array_elements(v_days) d
       order by (d->>'dt') desc
       limit 5
    ) t;

  if jsonb_array_length(v_rows) = 0 then
    return jsonb_build_object('ok', true, 'empty', true, 'code', v_code);
  end if;

  return jsonb_build_object(
    'ok',        true,
    'empty',     false,
    'code',      v_code,
    'name',      v_name,
    'asOf',      v_asof,
    'tradeDate', v_trade,
    'unit',      '백만원',
    'days',      jsonb_array_length(v_rows),
    'rows',      v_rows
  );
end;
$$;

-- 함수는 기본적으로 PUBLIC 에 열려 있다 — 공개 범위를 anon·authenticated 로 좁힌다.
revoke all on function public.get_stock_flow_detail(text) from public;
grant execute on function public.get_stock_flow_detail(text) to anon, authenticated;

-- 확인용 — 한국정보인증(053300)의 최근 5거래일 세부 수급이 나오면 정상.
--   select public.get_stock_flow_detail('053300');
--   select jsonb_pretty(public.get_stock_flow_detail('005930'));
-- 수집 대상이 아닌 종목은 {"ok": true, "empty": true, "code": "…"} 를 돌려준다(화면은 네이버 표 유지).
