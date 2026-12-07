-- 오늘의 국장: 관리자 전용 `📊 세부 수급` (키움 REST) — v1.39
-- -----------------------------------------------------------------------------
-- Supabase SQL Editor 에서 **1회** 실행한다. 실행하면
--   · GitHub Actions(scripts/kiwoom_sync.py)가 키움 REST 로 받은
--     투신 · 사모펀드 · 연기금등 · 금융투자 · 외국인 순매수를 public.kiwoom_flow 에만 쌓고
--   · admin.html `📊 세부 수급` 탭이 admin_kiwoom_flow RPC 로 **마지막 스냅샷 하나**를 읽는다.
--
-- 보안
--   · kiwoom_flow 는 RLS 를 켜고 **정책을 만들지 않는다** → anon·authenticated 는 표를 직접 못 읽는다.
--     (쓰기는 GitHub Actions 의 service_role 키만 — RLS 우회)
--   · 읽기는 security definer RPC 하나뿐이고, app_secrets.admin_pin_hash 와
--     **sha256(관리자 암호) hex** 가 같을 때만 돌려준다(admin_usage_stats 와 같은 방식).
--   · 공개 data.json · market_days · app_settings 에는 아무것도 쓰지 않는다 → 유저 화면 미노출.
--
-- 실행 전에는 admin.html 이 "SQL 준비 전" 안내를 띄우고 나머지 화면은 그대로 동작한다.

-- 1) 표 ------------------------------------------------------------------------
create table if not exists public.kiwoom_flow (
  id         bigserial primary key,
  as_of      timestamptz not null default now(),   -- 동기화 실행 시각(UTC)
  trade_date date,                                 -- 실제 데이터 기준 거래일
  status     text not null default 'ok',           -- ok | partial | error
  error      text not null default '',             -- 실패 사유(IP 미등록·토큰 오류 등)
  payload    jsonb not null default '{}'::jsonb    -- 종목별 당일/5일 수급 + 랭킹
);

create index if not exists kiwoom_flow_as_of_idx on public.kiwoom_flow (as_of desc);

alter table public.kiwoom_flow enable row level security;
-- 정책을 만들지 않는다 = anon·authenticated 는 표를 직접 읽고 쓸 수 없다(RPC 만 가능).
revoke all on public.kiwoom_flow from anon, authenticated;
revoke all on sequence public.kiwoom_flow_id_seq from anon, authenticated;
-- GitHub Actions(scripts/kiwoom_sync.py)는 service_role 키로만 INSERT 한다.
-- (Supabase SQL Editor 에서 만든 표는 service_role 권한이 자동으로 붙지 않아 명시한다)
grant usage on schema public to service_role;
grant all on table public.kiwoom_flow to service_role;
grant all on sequence public.kiwoom_flow_id_seq to service_role;

-- 2) 관리자 읽기 RPC -------------------------------------------------------------
-- p_admin_pw_hash = sha256(관리자 암호)의 hex (admin.html 의 cpSha256Hex)
create or replace function public.admin_kiwoom_flow(p_admin_pw_hash text)
returns jsonb
language plpgsql
security definer
set search_path = public
as $$
declare
  v_saved text;
  v_row   public.kiwoom_flow;
begin
  select value into v_saved from public.app_secrets where key = 'admin_pin_hash';

  if v_saved is null or coalesce(p_admin_pw_hash, '') <> v_saved then
    return jsonb_build_object(
      'ok', false,
      'reason', 'unauthorized',
      'message', '관리자 암호가 올바르지 않습니다.'
    );
  end if;

  select * into v_row
    from public.kiwoom_flow
   order by as_of desc
   limit 1;

  if not found then
    return jsonb_build_object('ok', true, 'empty', true);
  end if;

  return jsonb_build_object(
    'ok', true,
    'asOf', v_row.as_of,
    'tradeDate', v_row.trade_date,
    'status', v_row.status,
    'error', coalesce(v_row.error, ''),
    'data', coalesce(v_row.payload, '{}'::jsonb)
  );
end;
$$;

grant execute on function public.admin_kiwoom_flow(text) to anon, authenticated;

-- 확인용 — 관리자 암호 해시를 넣으면 마지막 스냅샷이, 틀리면 unauthorized 가 나온다.
-- select public.admin_kiwoom_flow(encode(sha256(convert_to('관리자암호', 'UTF8')), 'hex'));
-- select count(*) from public.kiwoom_flow;
