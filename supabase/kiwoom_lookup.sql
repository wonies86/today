-- 오늘의 국장: 관리자 전용 `📊 세부 수급` — 실시간 종목 조회 큐 (v1.40)
-- -----------------------------------------------------------------------------
-- Supabase SQL Editor 에서 **1회** 실행한다. (kiwoom_flow.sql 을 이미 실행했다면 이 파일만 실행)
-- 실행하면
--   · admin.html `📊 세부 수급` 탭의 `🔍 아무 종목 실시간 조회`가 public.kiwoom_lookup 에
--     `pending` 행 하나를 넣고,
--   · 고정 IP 서버의 `kiwoom_sync.py --watch-lookup`(systemd 상시 실행)이 그 행을 1.5초 간격으로
--     집어 키움 ka10059 로 **최근 20거래일** 투자자별 순매수를 받아 `done` + result 로 채운다.
--   · admin.html 은 admin_get_kiwoom_lookup RPC 로 1초 간격 폴링해 표를 그린다.
--
-- 보안
--   · kiwoom_lookup 은 RLS 를 켜고 **정책을 만들지 않는다** → anon·authenticated 는 표를 직접 못 본다.
--     (쓰기는 서버의 service_role 키만 — RLS 우회)
--   · 요청·조회 RPC 두 개뿐이고, 둘 다 app_secrets.admin_pin_hash 와
--     sha256(관리자 암호) hex 가 같을 때만 동작한다(admin_kiwoom_flow 와 같은 방식).
--   · 공개 data.json · market_days · app_settings 에는 아무것도 쓰지 않는다 → 유저 화면 미노출.

-- 1) 표 ------------------------------------------------------------------------
create table if not exists public.kiwoom_lookup (
  id         bigserial primary key,
  code       text not null,                       -- 6자리 코드(모르면 입력한 종목명 그대로 — 워커가 해석)
  name       text,                                -- 화면에 보여 줄 이름(없으면 워커가 채운다)
  status     text not null default 'pending',     -- pending | done | error
  result     jsonb,                               -- 20거래일 일별 + 누적 합계
  error      text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create index if not exists kiwoom_lookup_status_idx on public.kiwoom_lookup (status, created_at desc);

alter table public.kiwoom_lookup enable row level security;
revoke all on public.kiwoom_lookup from anon, authenticated;
revoke all on sequence public.kiwoom_lookup_id_seq from anon, authenticated;
grant usage on schema public to service_role;
grant all on table public.kiwoom_lookup to service_role;
grant all on sequence public.kiwoom_lookup_id_seq to service_role;

-- 2) 요청 RPC ------------------------------------------------------------------
-- p_code = 6자리 종목코드 또는 종목명(예: '지니언스'). p_name 은 화면 표시용(선택).
create or replace function public.admin_request_kiwoom_lookup(
  p_pin_hash text,
  p_code     text,
  p_name     text default null
)
returns jsonb
language plpgsql
security definer
set search_path = public
as $$
declare
  v_saved text;
  v_code  text;
  v_name  text;
  v_id    bigint;
begin
  select value into v_saved from public.app_secrets where key = 'admin_pin_hash';

  if v_saved is null or coalesce(p_pin_hash, '') <> v_saved then
    return jsonb_build_object('ok', false, 'reason', 'unauthorized',
                              'message', '관리자 암호가 올바르지 않습니다.');
  end if;

  v_code := btrim(coalesce(p_code, ''));
  v_name := nullif(btrim(coalesce(p_name, '')), '');
  if v_code = '' then
    return jsonb_build_object('ok', false, 'reason', 'invalid',
                              'message', '종목코드(6자리)나 종목명을 넣어 주세요.');
  end if;

  -- 오래된 큐는 24시간 뒤 스스로 지운다(표가 계속 작게 유지된다).
  delete from public.kiwoom_lookup where created_at < now() - interval '1 day';

  insert into public.kiwoom_lookup (code, name, status)
  values (v_code, v_name, 'pending')
  returning id into v_id;

  return jsonb_build_object('ok', true, 'id', v_id, 'status', 'pending', 'code', v_code);
end;
$$;

-- 3) 조회 RPC ------------------------------------------------------------------
create or replace function public.admin_get_kiwoom_lookup(p_pin_hash text, p_id bigint)
returns jsonb
language plpgsql
security definer
set search_path = public
as $$
declare
  v_saved text;
  v_row   public.kiwoom_lookup;
begin
  select value into v_saved from public.app_secrets where key = 'admin_pin_hash';

  if v_saved is null or coalesce(p_pin_hash, '') <> v_saved then
    return jsonb_build_object('ok', false, 'reason', 'unauthorized',
                              'message', '관리자 암호가 올바르지 않습니다.');
  end if;

  select * into v_row from public.kiwoom_lookup where id = p_id;
  if not found then
    return jsonb_build_object('ok', true, 'missing', true);
  end if;

  return jsonb_build_object(
    'ok',        true,
    'id',        v_row.id,
    'status',    v_row.status,
    'code',      v_row.code,
    'name',      v_row.name,
    'result',    v_row.result,
    'error',     coalesce(v_row.error, ''),
    'requestedAt', v_row.created_at,
    'updatedAt', v_row.updated_at
  );
end;
$$;

grant execute on function public.admin_request_kiwoom_lookup(text, text, text) to anon, authenticated;
grant execute on function public.admin_get_kiwoom_lookup(text, bigint) to anon, authenticated;

-- 확인용 (관리자 암호를 넣어 실행)
-- select public.admin_request_kiwoom_lookup(encode(sha256(convert_to('관리자암호', 'UTF8')), 'hex'), '지니언스', null);
-- select public.admin_get_kiwoom_lookup(encode(sha256(convert_to('관리자암호', 'UTF8')), 'hex'), 1);
