-- 오늘의 국장: 제보함(feedback_items) · 공지 배너(app_settings.notice) — v1.38
-- -----------------------------------------------------------------------------
-- Supabase SQL Editor 에서 **1회** 실행한다. 실행하면
--   · index.html 하단 `📮 개선·버그 제보` 가 submit_feedback RPC 로 접수되고
--   · admin.html `📬 제보·공지` 탭에서 목록·상태(대기/완료)·삭제, 한 줄 공지를 켜고 끌 수 있다.
--   · 표는 anon 에 닫혀 있다(정책 없음) — 두 RPC(security definer)만 읽고 쓴다.
--   · 관리자 암호는 admin.html 과 **같은 암호**다. admin_coupons(list)로 검증한다.
-- 실행 전 값이 없어도 앱은 그대로 동작한다 — 제보 전송만 '연결되지 않음'으로 안내한다.

-- 1) 제보 표 -------------------------------------------------------------------
create table if not exists public.feedback_items (
  id         bigserial primary key,
  created_at timestamptz not null default now(),
  kind       text not null default 'improve',      -- improve | bug | etc
  message    text not null,
  contact    text default '',
  device_id  text default '',                      -- 익명 기기 id(쿠폰 코드 아님) — 하루 한도용
  app        text default 'web',                   -- app | web
  version    text default '',
  page       text default '',                      -- 제보한 화면(탭)
  status     text not null default 'wait',         -- wait | done
  done_at    timestamptz
);
create index if not exists feedback_items_created_idx on public.feedback_items (created_at desc);
create index if not exists feedback_items_status_idx  on public.feedback_items (status);

alter table public.feedback_items enable row level security;
-- 정책을 만들지 않는다 = anon·authenticated 는 표를 직접 읽고 쓸 수 없다(RPC 만 가능).
revoke all on public.feedback_items from anon, authenticated;
revoke all on sequence public.feedback_items_id_seq from anon, authenticated;

-- 2) 접수 — 앱·웹 어디서나(로그인 없이) 호출 -------------------------------------
create or replace function public.submit_feedback(
  p_kind    text default 'improve',
  p_message text default '',
  p_contact text default '',
  p_device  text default '',
  p_app     text default 'web',
  p_version text default '',
  p_page    text default ''
) returns jsonb
language plpgsql
security definer
set search_path = public
as $$
declare
  v_kind   text := lower(btrim(coalesce(p_kind, 'improve')));
  v_msg    text := btrim(coalesce(p_message, ''));
  v_dev    text := left(btrim(coalesce(p_device, '')), 64);
  v_recent int;
  v_id     bigint;
begin
  if v_kind not in ('improve', 'bug', 'etc') then
    v_kind := 'etc';
  end if;
  if length(v_msg) < 4 then
    return jsonb_build_object('ok', false, 'message', '내용을 4자 이상 적어 주세요.');
  end if;
  v_msg := left(v_msg, 1000);

  -- 같은 기기에서 하루 10건까지 — 실수·장난으로 목록이 막히지 않게
  if v_dev <> '' then
    select count(*) into v_recent
      from public.feedback_items
     where device_id = v_dev
       and created_at > now() - interval '1 day';
    if v_recent >= 10 then
      return jsonb_build_object('ok', false,
        'message', '오늘 접수 한도(10건)를 넘었습니다 — 내일 다시 보내 주세요.');
    end if;
  end if;

  insert into public.feedback_items (kind, message, contact, device_id, app, version, page)
  values (v_kind, v_msg, left(btrim(coalesce(p_contact, '')), 80), v_dev,
          case when coalesce(p_app, '') = 'app' then 'app' else 'web' end,
          left(coalesce(p_version, ''), 16), left(coalesce(p_page, ''), 24))
  returning id into v_id;

  return jsonb_build_object('ok', true, 'id', v_id);
end;
$$;

grant execute on function public.submit_feedback(text, text, text, text, text, text, text)
  to anon, authenticated;

-- 3) 관리자 확인 — 쿠폰 관리자와 같은 암호인지 기존 RPC 로 확인 ----------------------
create or replace function public.admin_secret_ok(p_secret text)
returns boolean
language plpgsql
security definer
set search_path = public
as $$
declare
  v jsonb;
begin
  v := public.admin_coupons(coalesce(p_secret, ''), 'list', '{}'::jsonb);
  return coalesce((v ->> 'ok')::boolean, false);
exception when others then
  return false;
end;
$$;

-- 암호 확인용 함수 자체는 밖에서 못 부르게 막는다(맞다/아니다만 알려 주는 우회로 방지).
-- admin_feedback·admin_set_notice 는 이 함수의 소유자(postgres) 권한으로 부르므로 그대로 동작한다.
revoke all on function public.admin_secret_ok(text) from public;

-- 4) 제보함 — 목록 · 상태 변경(대기/완료) · 삭제 -----------------------------------
create or replace function public.admin_feedback(
  p_secret  text,
  p_action  text default 'list',
  p_payload jsonb default '{}'::jsonb
) returns jsonb
language plpgsql
security definer
set search_path = public
as $$
declare
  v_action text   := lower(btrim(coalesce(p_action, 'list')));
  v_status text   := lower(btrim(coalesce(p_payload ->> 'status', '')));
  v_id     bigint := nullif(btrim(coalesce(p_payload ->> 'id', '')), '')::bigint;
  v_items  jsonb;
  v_wait   int;
  v_done   int;
begin
  if not public.admin_secret_ok(p_secret) then
    return jsonb_build_object('ok', false, 'message', '관리자 암호가 맞지 않습니다.');
  end if;

  if v_action = 'list' then
    select coalesce(jsonb_agg(row_to_json(t) order by t.created_at desc), '[]'::jsonb)
      into v_items
      from (
        select id, created_at, kind, message, contact, app, version, page, status, done_at
          from public.feedback_items
         where (coalesce(v_status, '') in ('', 'all') or status = v_status)
         order by created_at desc
         limit 200
      ) t;
    select count(*) filter (where status = 'wait'),
           count(*) filter (where status = 'done')
      into v_wait, v_done
      from public.feedback_items;
    return jsonb_build_object('ok', true, 'items', v_items, 'wait', v_wait, 'done', v_done);

  elsif v_action = 'status' then
    if v_id is null then
      return jsonb_build_object('ok', false, 'message', 'id 가 없습니다.');
    end if;
    if v_status not in ('wait', 'done') then
      return jsonb_build_object('ok', false, 'message', 'status 는 wait·done 만 됩니다.');
    end if;
    update public.feedback_items
       set status  = v_status,
           done_at = case when v_status = 'done' then now() else null end
     where id = v_id;
    return jsonb_build_object('ok', true, 'id', v_id, 'status', v_status);

  elsif v_action = 'delete' then
    if v_id is null then
      return jsonb_build_object('ok', false, 'message', 'id 가 없습니다.');
    end if;
    delete from public.feedback_items where id = v_id;
    return jsonb_build_object('ok', true, 'id', v_id);
  end if;

  return jsonb_build_object('ok', false, 'message', '알 수 없는 action 입니다.');
end;
$$;

grant execute on function public.admin_feedback(text, text, jsonb) to anon, authenticated;

-- 5) 공지 배너 저장 — app_settings.notice 한 줄 ------------------------------------
create or replace function public.admin_set_notice(p_secret text, p_notice jsonb)
returns jsonb
language plpgsql
security definer
set search_path = public
as $$
declare
  v jsonb := coalesce(p_notice, '{}'::jsonb);
begin
  if not public.admin_secret_ok(p_secret) then
    return jsonb_build_object('ok', false, 'message', '관리자 암호가 맞지 않습니다.');
  end if;
  insert into public.app_settings (key, value) values ('notice', v)
  on conflict (key) do update set value = excluded.value;
  return jsonb_build_object('ok', true, 'notice', v);
end;
$$;

grant execute on function public.admin_set_notice(text, jsonb) to anon, authenticated;

-- 6) get_app_settings 확장 — 조건식 숨김·진단 노출에 공지를 더한다 ---------------------
create or replace function public.get_app_settings()
returns jsonb
language plpgsql
security definer
set search_path = public
as $$
declare
  v_hidden jsonb;
  v_diag   jsonb;
  v_notice jsonb;
begin
  select value into v_hidden from public.app_settings where key = 'hidden_scanners';
  select value into v_diag   from public.app_settings where key = 'diag_visible';
  select value into v_notice from public.app_settings where key = 'notice';
  return jsonb_build_object(
    'ok', true,
    'hidden_scanners', coalesce(v_hidden, '[]'::jsonb),
    'diag_visible',    coalesce(v_diag, 'true'::jsonb),
    'notice',          coalesce(v_notice, '{"on": false}'::jsonb)
  );
end;
$$;

grant execute on function public.get_app_settings() to anon, authenticated;

-- 확인용 — 세 값이 함께 나오면 정상
-- select public.get_app_settings();
-- select public.submit_feedback('improve', '설치 확인용 테스트 제보입니다', '', 'setuptest', 'web', 'v1.38', 'faq');
-- select public.admin_feedback('<관리자 암호>', 'list', '{}');
