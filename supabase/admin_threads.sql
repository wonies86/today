-- 오늘의 국장: 관리자 전용 `🧵 스레드` 관점 (market_days) — v1.42
-- -----------------------------------------------------------------------------
-- Supabase SQL Editor 에서 **1회** 실행한다. 실행하면
--   · admin.html `🧵 스레드` 탭이 data.json 대신 admin_get_threads RPC 로
--     최근 14일 스레드(payload->'threads')를 읽는다.
--   · v1.38 부터 공개 data.json 에서 유료 6종(관찰 5선·수급 시나리오·세션 카드·
--     간밤 국내 관련주·조건식·**스레드**)을 뺐기 때문에, data.json 만 읽던 이 탭이
--     비어 보였다. 전체 사본은 Supabase market_days 에 그대로 있다.
--
-- 보안
--   · market_days 는 anon·authenticated 에 닫혀 있고(RLS, 정책 없음) 이 RPC 만 읽는다
--     (SECURITY DEFINER — 표를 직접 열 수 없게 그대로 둔다).
--   · 관리자 암호 검증은 app_secrets.admin_pin_hash 비교 — admin_usage_stats·
--     admin_kiwoom_flow·admin_coupon_usage 와 같은 방식이다.
--     admin.html 은 sha256(관리자 암호) hex 를 p_pin 으로 보낸다.
--     (원문 암호도 받는다 — SQL Editor 에서 바로 확인해 볼 때 편하도록)
--   · 응답은 { ok: true, days: [...] } 뿐 — 다른 날짜·다른 표는 건드리지 않는다.
--
-- 실행 전에는 admin.html 이 "SQL 준비 전" 안내를 띄우고, data.json 폴백으로 동작한다.

create or replace function public.admin_get_threads(p_pin text default '')
returns jsonb
language plpgsql
security definer
set search_path = public
as $$
declare
  v_saved text;
  v_pin   text := btrim(coalesce(p_pin, ''));
  v_hash  text := '';
  v_days  jsonb;
begin
  select value into v_saved from public.app_secrets where key = 'admin_pin_hash';

  -- 원문 암호로 들어온 경우를 위해 sha256 hex 도 만들어 둔다.
  -- (pgcrypto 설치 위치에 따라 sha256() 이 없을 수 있어 실패하면 해시 비교만 쓴다)
  begin
    v_hash := encode(sha256(convert_to(v_pin, 'UTF8')), 'hex');
  exception when others then
    v_hash := '';
  end;

  if v_saved is null or v_pin = '' or (v_pin <> v_saved and v_hash <> v_saved) then
    return jsonb_build_object('ok', false, 'error', 'invalid_pin');
  end if;

  -- 최근 14일 — threads 가 object 로 있는 행만, 날짜 내림차순
  select coalesce(jsonb_agg(
           jsonb_build_object(
             'date',       d.date::text,
             'label',      coalesce(d.payload ->> 'label', ''),
             'shortLabel', coalesce(d.payload ->> 'shortLabel', ''),
             'threads',    d.payload -> 'threads'
           ) order by d.date desc
         ), '[]'::jsonb)
    into v_days
    from (
      select date, payload
        from public.market_days
       where jsonb_typeof(payload -> 'threads') = 'object'
       order by date desc
       limit 14
    ) d;

  return jsonb_build_object('ok', true, 'count', jsonb_array_length(v_days), 'days', v_days);
end;
$$;

-- 함수 실행 권한은 anon·authenticated 만 (PUBLIC 전체 공개는 막는다)
revoke all on function public.admin_get_threads(text) from public;
grant execute on function public.admin_get_threads(text) to anon, authenticated;

-- 확인용 ---------------------------------------------------------------------
--   select public.admin_get_threads(encode(sha256(convert_to('관리자암호', 'UTF8')), 'hex'));
--   select public.admin_get_threads('관리자암호');           -- 원문도 된다
--   select public.admin_get_threads('틀린암호');             -- {"ok": false, "error": "invalid_pin"}
--   정상이면 {"ok": true, "count": N, "days": [{"date": "2026-12-08", "label": "...", "shortLabel": "12/8", "threads": {...}}, …]}
