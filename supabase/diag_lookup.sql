-- 오늘의 국장: `📈 진단` 탭 — 599종목 밖 종목 실시간 조회 큐 (v1.44)
-- -----------------------------------------------------------------------------
-- Supabase SQL Editor 에서 **1회** 실행한다.
--
-- 실행하면
--   · index.html `진단` 탭에서 `allStocks`(599종목) 에 없는 종목을 고르면
--     `request_diag_lookup` RPC 로 이 표에 pending 한 줄을 넣고,
--   · 오라클 VM 의 `kiwoom-lookup.service`(`kiwoom_sync.py --watch-lookup`)가 그 줄을 집어
--     키움 ka10001(현재가·등락률·시가총액) + ka10081(일봉) 만으로 값을 채워 done 으로 바꾼다.
--   · 화면은 `get_diag_lookup(id)` 를 1~2초마다 물어 결과를 받아 진단 카드를 그린다.
--
-- 공개 범위 (중요)
--   · 이 표에 들어가는 값은 **공개 시세뿐**이다 — 종목명·코드·현재가·등락률·거래대금·시가총액·
--     업종명·일봉(시가/고가/저가/종가). 개인 계좌·보유 수량·투자자별 순매수는 절대 넣지 않는다.
--     (관리자용 세부 수급은 기존 kiwoom_flow·kiwoom_lookup 이 따로 갖는다)
--   · 표는 RLS 를 켜고 정책을 만들지 않는다 → anon 은 표를 직접 읽지 못하고 RPC 로만 다룬다.
--   · 큐 폭주 방지 — 20초 안 같은 종목 요청은 한 줄을 재사용하고, pending 이 40줄을 넘으면 거절한다.
--    5분이 지난 pending 은 요청이 들어올 때 error 로 정리한다.
--
-- 실행 전에는 index.html 이 599종목 안에서만 진단한다(바깥 종목은 "지금은 불러올 수 없습니다").

-- 1) 표 ------------------------------------------------------------------------
create table if not exists public.diag_lookup (
  id         bigserial primary key,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  status     text not null default 'pending',   -- pending | done | error
  query      text not null default '',          -- 화면이 넣은 검색어(종목명 또는 코드)
  code       text not null default '',          -- 6자리 종목코드(있으면)
  name       text not null default '',
  sector     text not null default '',          -- 마스터의 업종명(있으면)
  result     jsonb,                             -- 시세·일봉만
  error      text not null default ''
);

create index if not exists diag_lookup_pending_idx on public.diag_lookup (status, created_at);
create index if not exists diag_lookup_created_idx on public.diag_lookup (created_at desc);

alter table public.diag_lookup enable row level security;
-- 정책을 만들지 않는다 = anon·authenticated 는 표를 직접 읽고 쓸 수 없다(RPC 만 가능).
revoke all on public.diag_lookup from anon, authenticated;
revoke all on sequence public.diag_lookup_id_seq from anon, authenticated;
grant usage on schema public to service_role;
grant all on table public.diag_lookup to service_role;
grant all on sequence public.diag_lookup_id_seq to service_role;

-- 2) 요청 RPC — pending 한 줄 ---------------------------------------------------
create or replace function public.request_diag_lookup(
  p_query text,
  p_code  text default '',
  p_name  text default '',
  p_sector text default ''
)
returns jsonb
language plpgsql
security definer
set search_path = public
as $$
declare
  v_query  text := btrim(coalesce(p_query, ''));
  v_code   text := upper(btrim(coalesce(p_code, '')));
  v_name   text := btrim(coalesce(p_name, ''));
  v_sector text := btrim(coalesce(p_sector, ''));
  v_row    public.diag_lookup;
  v_id     bigint;
  v_pending int;
begin
  if length(v_query) = 0 and length(v_code) = 0 then
    return jsonb_build_object('ok', false, 'error', 'empty');
  end if;
  if length(v_query) > 40 or length(v_name) > 60 or length(v_sector) > 60 then
    return jsonb_build_object('ok', false, 'error', 'too-long');
  end if;
  v_query  := left(v_query, 40);
  v_code   := left(v_code, 10);
  v_name   := left(v_name, 60);
  v_sector := left(v_sector, 60);

  -- 같은 종목을 20초 안에 다시 누르면 그 줄을 그대로 쓴다(연타·중복 요청 방지)
  select * into v_row
    from public.diag_lookup
   where status = 'pending'
     and created_at > now() - interval '20 seconds'
     and (
       (v_code <> '' and code = v_code)
       or (v_code = '' and v_query <> '' and query = v_query)
     )
   order by id desc
   limit 1;
  if found then
    return jsonb_build_object('ok', true, 'id', v_row.id, 'status', v_row.status, 'reused', true);
  end if;

  -- 오래된 pending 정리 + 보관 정리(1일)
  update public.diag_lookup
     set status = 'error', error = '시간 초과', updated_at = now()
   where status = 'pending' and created_at < now() - interval '5 minutes';
  delete from public.diag_lookup
   where status <> 'pending' and created_at < now() - interval '1 day';

  select count(*) into v_pending from public.diag_lookup where status = 'pending';
  if v_pending >= 40 then
    return jsonb_build_object('ok', false, 'error', 'busy');
  end if;

  insert into public.diag_lookup (query, code, name, sector)
  values (v_query, v_code, v_name, v_sector)
  returning id into v_id;

  return jsonb_build_object('ok', true, 'id', v_id, 'status', 'pending', 'reused', false);
end;
$$;

-- 3) 결과 RPC — id 한 줄만 ------------------------------------------------------
create or replace function public.get_diag_lookup(p_id bigint)
returns jsonb
language plpgsql
security definer
set search_path = public
as $$
declare
  v_row public.diag_lookup;
begin
  select * into v_row
    from public.diag_lookup
   where id = p_id
     and created_at > now() - interval '30 minutes';
  if not found then
    return jsonb_build_object('ok', false, 'error', 'not-found');
  end if;
  return jsonb_build_object(
    'ok', true,
    'id', v_row.id,
    'status', v_row.status,
    'createdAt', v_row.created_at,
    'updatedAt', v_row.updated_at,
    'error', coalesce(v_row.error, ''),
    'result', v_row.result
  );
end;
$$;

grant execute on function public.request_diag_lookup(text, text, text, text) to anon, authenticated;
grant execute on function public.get_diag_lookup(bigint) to anon, authenticated;

-- 확인용 — 실행 뒤에는 아래가 동작한다.
-- select public.request_diag_lookup('솔트룩스', '304100', '솔트룩스', 'IT서비스');
-- select status, code, name, error from public.diag_lookup order by id desc limit 5;
-- select public.get_diag_lookup((select max(id) from public.diag_lookup));
