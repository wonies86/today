-- ============================================================================
-- 오늘의 국장 v1.58 (2026-12-11) — 신규 기능 SQL 1장
-- ----------------------------------------------------------------------------
-- Supabase SQL Editor 에서 **1회** 실행한다. 실행 전에도 앱·웹은 그대로 동작한다
-- (index.html·admin.html 은 함수/컬럼이 없으면 안내만 하고 화면이 깨지지 않는다).
--
--  1) coupons.allow_admin            — 쿠폰 `👑 관리자 보기` 권한(숨긴 조건식 열람)
--  2) coupon_admin_view()            — 유저 화면이 그 쿠폰인지 확인 (앱·웹 공통)
--  3) admin_coupon_admin_perm()      — 관리자: 쿠폰 하나의 관리자 보기 켜기/끄기
--  4) admin_coupon_admin_flags()     — 관리자: 발급 목록에 👑 상태를 합쳐 보여 주기
--  5) admin_hourly_peak()            — 📊 추이: 시간대별(0~23시) 접속 피크
--  6) admin_top_searches()           — 📊 추이: 유저 검색 종목 TOP 10
--
-- 기존 함수(verify_coupon · admin_coupons · admin_usage_stats 등)는 건드리지 않는다.
-- 관리자 확인은 이미 있는 public.admin_secret_ok(text) 를 그대로 쓴다.
-- ============================================================================

-- 1) 쿠폰 관리자 보기 컬럼 -----------------------------------------------------
alter table public.coupons
  add column if not exists allow_admin boolean not null default false;

comment on column public.coupons.allow_admin is
  'v1.58 — 이 쿠폰을 쓰는 기기는 admin.html 에서 숨긴 조건식도 (🔒 숨김중) 배지와 함께 열람한다';

create index if not exists coupons_allow_admin_idx
  on public.coupons (code) where allow_admin is true;

-- 2) 유저 화면 — 이 쿠폰이 관리자 보기인가 --------------------------------------
--    · index.html 이 쿠폰 코드(앱: TodayApp, 웹: today_web_code)와 기기 id 로 묻는다
--    · 만료·정지·다른 기기면 false — 서버가 최종 판정한다
create or replace function public.coupon_admin_view(
  p_code text,
  p_device_id text default ''
) returns jsonb
language plpgsql
security definer
set search_path = public
as $$
declare
  v_code  text := upper(btrim(coalesce(p_code, '')));
  v_dev   text := btrim(coalesce(p_device_id, ''));
  v_row   public.coupons%rowtype;
begin
  if v_code = '' then
    return jsonb_build_object('ok', false, 'allow_admin', false, 'reason', 'no_code');
  end if;

  select * into v_row from public.coupons where code = v_code;
  if not found then
    return jsonb_build_object('ok', false, 'allow_admin', false, 'reason', 'not_found');
  end if;
  if v_row.is_active is false then
    return jsonb_build_object('ok', false, 'allow_admin', false, 'reason', 'inactive');
  end if;
  if v_row.expires_at is not null and v_row.expires_at <= now() then
    return jsonb_build_object('ok', false, 'allow_admin', false, 'reason', 'expired');
  end if;
  /* 기기 제한 — 아직 기기가 없거나(첫 사용 전) 이 기기가 목록에 있을 때만 */
  if v_dev <> '' and v_row.device_ids is not null and array_length(v_row.device_ids, 1) is not null
     and not (v_dev = any (v_row.device_ids)) then
    return jsonb_build_object('ok', false, 'allow_admin', false, 'reason', 'device');
  end if;

  return jsonb_build_object(
    'ok', true,
    'allow_admin', coalesce(v_row.allow_admin, false),
    'code', v_code,
    'expires_at', v_row.expires_at
  );
exception when others then
  /* 어떤 이유로든 판정하지 못하면 관리자 보기를 주지 않는다(안전한 쪽) */
  return jsonb_build_object('ok', false, 'allow_admin', false, 'reason', 'error');
end;
$$;

grant execute on function public.coupon_admin_view(text, text) to anon, authenticated;

-- 3) 관리자 — 쿠폰 하나의 👑 관리자 보기 켜기/끄기 --------------------------------
create or replace function public.admin_coupon_admin_perm(
  p_secret text,
  p_code text,
  p_allow boolean default true
) returns jsonb
language plpgsql
security definer
set search_path = public
as $$
declare
  v_code text := upper(btrim(coalesce(p_code, '')));
begin
  if not public.admin_secret_ok(p_secret) then
    return jsonb_build_object('ok', false, 'message', '관리자 암호가 맞지 않습니다.');
  end if;
  if v_code = '' then
    return jsonb_build_object('ok', false, 'message', '쿠폰 코드가 없습니다.');
  end if;

  update public.coupons
     set allow_admin = coalesce(p_allow, false)
   where code = v_code;

  if not found then
    return jsonb_build_object('ok', false, 'message', '그런 쿠폰이 없습니다.');
  end if;

  return jsonb_build_object('ok', true, 'code', v_code, 'allow_admin', coalesce(p_allow, false));
end;
$$;

grant execute on function public.admin_coupon_admin_perm(text, text, boolean) to anon, authenticated;

-- 4) 관리자 — 발급 목록의 👑 상태 한 번에 ----------------------------------------
--    · admin_coupons(list) 응답은 allow_admin 을 모른다 → 코드별 true 만 돌려준다
--    · 값이 없는 코드는 false 로 본다(화면이 기본 OFF 로 그린다)
create or replace function public.admin_coupon_admin_flags(
  p_secret text
) returns jsonb
language plpgsql
security definer
set search_path = public
as $$
declare
  v_flags jsonb;
begin
  if not public.admin_secret_ok(p_secret) then
    return jsonb_build_object('ok', false, 'message', '관리자 암호가 맞지 않습니다.');
  end if;

  select coalesce(jsonb_object_agg(code, true), '{}'::jsonb)
    into v_flags
    from public.coupons
   where allow_admin is true;

  return jsonb_build_object('ok', true, 'flags', v_flags);
end;
$$;

grant execute on function public.admin_coupon_admin_flags(text) to anon, authenticated;

-- 5) 📊 추이 — 시간대별(0~23시) 접속 피크 --------------------------------------
--    · usage_events 의 방문(visit)을 KST 시 단위로 접는다
--    · 표가 없거나 비어 있으면 hours: [] — 화면은 안내만 띄운다
create or replace function public.admin_hourly_peak(
  p_secret text,
  p_days int default 7
) returns jsonb
language plpgsql
security definer
set search_path = public
as $$
declare
  v_days int := greatest(1, least(90, coalesce(p_days, 7)));
  v_from timestamptz := now() - (v_days || ' days')::interval;
  v_hours jsonb;
  v_peak  jsonb;
begin
  if not public.admin_secret_ok(p_secret) then
    return jsonb_build_object('ok', false, 'message', '관리자 암호가 맞지 않습니다.');
  end if;
  if to_regclass('public.usage_events') is null then
    return jsonb_build_object('ok', true, 'hours', '[]'::jsonb, 'days', v_days);
  end if;

  select coalesce(jsonb_agg(jsonb_build_object('h', h, 'n', n, 'devices', d) order by h), '[]'::jsonb)
    into v_hours
    from (
      select extract(hour from (created_at at time zone 'Asia/Seoul'))::int as h,
             count(*)::int as n,
             count(distinct coalesce(device_hash, ''))::int as d
        from public.usage_events
       where created_at >= v_from
         and coalesce(event_type, '') in ('visit', 'tab_view')
       group by 1
    ) t;

  select e.v into v_peak
    from jsonb_array_elements(v_hours) as e(v)
   order by (e.v ->> 'n')::int desc
   limit 1;

  return jsonb_build_object('ok', true, 'days', v_days, 'hours', v_hours, 'peak', coalesce(v_peak, '{}'::jsonb));
exception when others then
  return jsonb_build_object('ok', true, 'hours', '[]'::jsonb, 'days', v_days);
end;
$$;

grant execute on function public.admin_hourly_peak(text, int) to anon, authenticated;

-- 6) 📊 추이 — 유저 검색 종목 TOP 10 -------------------------------------------
--    · index.html v1.58 이 진단·검색창에서 고른 종목을 log_usage_event('search', 종목명)으로 남긴다
--    · 종목명(target) 기준 건수 — 빈 값·코드만 있는 값은 뺀다
create or replace function public.admin_top_searches(
  p_secret text,
  p_days int default 7
) returns jsonb
language plpgsql
security definer
set search_path = public
as $$
declare
  v_days int := greatest(1, least(90, coalesce(p_days, 7)));
  v_from timestamptz := now() - (v_days || ' days')::interval;
  v_items jsonb;
begin
  if not public.admin_secret_ok(p_secret) then
    return jsonb_build_object('ok', false, 'message', '관리자 암호가 맞지 않습니다.');
  end if;
  if to_regclass('public.usage_events') is null then
    return jsonb_build_object('ok', true, 'items', '[]'::jsonb, 'days', v_days);
  end if;

  select coalesce(jsonb_agg(jsonb_build_object('name', name, 'cnt', n) order by n desc, name), '[]'::jsonb)
    into v_items
    from (
      select btrim(target) as name, count(*)::int as n
        from public.usage_events
       where created_at >= v_from
         and event_type = 'search'
         and target is not null
         and btrim(target) <> ''
         and btrim(target) !~ '^[0-9]{6}$'
       group by 1
       order by n desc
       limit 10
    ) t;

  return jsonb_build_object('ok', true, 'days', v_days, 'items', v_items);
exception when others then
  return jsonb_build_object('ok', true, 'items', '[]'::jsonb, 'days', v_days);
end;
$$;

grant execute on function public.admin_top_searches(text, int) to anon, authenticated;

-- ============================================================================
-- 확인용 (실행 뒤 눈으로 볼 때)
--   select code, allow_admin from public.coupons order by created_at desc limit 5;
--   select public.coupon_admin_view('TODAY-XXXXXX', '');
--   select public.admin_hourly_peak('<관리자 암호>', 7);
--   select public.admin_top_searches('<관리자 암호>', 7);
-- ============================================================================
