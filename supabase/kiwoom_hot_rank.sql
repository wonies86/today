-- 오늘의 국장: `🏆 실시간 인기 종목 (키움 조회 순위)` — 심플 탭 공개 카드 (v1.41)
-- -----------------------------------------------------------------------------
-- Supabase SQL Editor 에서 **1회** 실행한다.
-- 실행하면
--   · 고정 IP 서버(또는 GitHub Actions)의 scripts/kiwoom_sync.py 가 5분마다
--     키움 ka00198(실시간종목조회순위, 30초 단위) 상위 20종목을 public.kiwoom_hot_rank 에 쌓고,
--   · index.html `✨ 심플` 탭의 `🏆 실시간 인기 종목 (키움 조회 순위)` 카드가
--     get_hot_rank RPC 로 **마지막 한 벌**을 읽어 그린다.
--
-- 공개 범위
--   · 이 표의 값은 시장 전체 조회 순위(종목명·현재가·등락률)뿐이다 — 개인 정보·순매수·관찰 5선은 없다.
--     그래서 다른 키움 표(kiwoom_flow·kiwoom_lookup)와 달리 **암호 없이** 읽히는 RPC 하나를 둔다.
--   · 표 자체는 RLS 를 켜고 정책을 만들지 않는다 → anon 은 표를 직접 못 읽고 RPC 로만 읽는다.
--     (쓰기는 서버의 service_role 키만 — RLS 우회)
--
-- 실행 전에는 index.html 이 카드를 통째로 숨긴다(빈 카드·오류 문구 없음) — 나머지 화면은 그대로 동작한다.

-- 1) 표 ------------------------------------------------------------------------
create table if not exists public.kiwoom_hot_rank (
  id         bigserial primary key,
  as_of      timestamptz not null default now(),  -- 수집 시각(UTC)
  qry_tp     text not null default '5',           -- 5=30초 단위, 1=1분(30초가 비었을 때 폴백)
  trade_date date,                                -- 키움이 준 기준일(dt)
  tm         text not null default '',           -- 키움이 준 기준 시각(HHmmss)
  status     text not null default 'ok',
  error      text not null default '',
  payload    jsonb not null default '{}'::jsonb   -- {items:[20], qryTp, dt, tm, count, syncedAt}
);

create index if not exists kiwoom_hot_rank_as_of_idx on public.kiwoom_hot_rank (as_of desc);

alter table public.kiwoom_hot_rank enable row level security;
-- 정책을 만들지 않는다 = anon·authenticated 는 표를 직접 읽고 쓸 수 없다(RPC 만 가능).
revoke all on public.kiwoom_hot_rank from anon, authenticated;
revoke all on sequence public.kiwoom_hot_rank_id_seq from anon, authenticated;
-- 수집기(scripts/kiwoom_sync.py)는 service_role 키로만 INSERT·DELETE 한다.
grant usage on schema public to service_role;
grant all on table public.kiwoom_hot_rank to service_role;
grant all on sequence public.kiwoom_hot_rank_id_seq to service_role;

-- 2) 공개 읽기 RPC — 마지막 한 벌 ------------------------------------------------
create or replace function public.get_hot_rank()
returns jsonb
language plpgsql
security definer
set search_path = public
as $$
declare
  v_row public.kiwoom_hot_rank;
begin
  select * into v_row
    from public.kiwoom_hot_rank
   order by as_of desc
   limit 1;

  if not found then
    return jsonb_build_object('ok', true, 'empty', true);
  end if;

  return jsonb_build_object(
    'ok', true,
    'asOf', v_row.as_of,
    'tradeDate', v_row.trade_date,
    'tm', v_row.tm,
    'status', v_row.status,
    'error', coalesce(v_row.error, ''),
    'data', coalesce(v_row.payload, '{}'::jsonb)
  );
end;
$$;

grant execute on function public.get_hot_rank() to anon, authenticated;

-- 3) 보관 정리(선택) — 수집기가 3일이 지난 줄을 스스로 지운다. 손으로 한 번 돌릴 때만.
-- delete from public.kiwoom_hot_rank where as_of < now() - interval '3 days';

-- 확인용 — 값이 쌓이면 아래 두 줄이 같은 목록을 돌려준다.
-- select public.get_hot_rank();
-- select as_of, qry_tp, trade_date, tm, payload->>'count' from public.kiwoom_hot_rank order by as_of desc limit 5;
