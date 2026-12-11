-- 오늘의 국장: 운영 토탈 컨트롤 + 구독·결제 표 뼈대 — v1.56 (2026-12-11)
-- -----------------------------------------------------------------------------
-- Supabase SQL Editor 에서 **1회** 실행한다. 실행하면
--   · admin.html `🎛️ 운영·노출` 의 스위치·입력값이 유저 화면(index.html)에 반영된다
--       free_mode_all · trial_days · banner · notice_popup · maintenance ·
--       min_app_version · scan_notes
--   · 무료체험 일수(trial_days)가 서버 start_free_trial 에도 적용된다
--   · subscriptions · payment_logs 표(뼈대)와 admin_subscriptions RPC 가 생긴다
-- 실행 전에도 앱·웹은 그대로 동작한다 — 값이 없으면 예전과 같은 기본값을 쓴다.
-- 저장 함수는 기존 admin_set_app_setting(p_secret, p_key, p_value) 을 그대로 쓴다.
-- -----------------------------------------------------------------------------

-- 1) 기본값 등록 (없을 때만) ----------------------------------------------------
insert into public.app_settings (key, value) values ('free_mode_all',   'false'::jsonb) on conflict (key) do nothing;
insert into public.app_settings (key, value) values ('trial_days',      '3'::jsonb)     on conflict (key) do nothing;
insert into public.app_settings (key, value) values ('banner',          '{"on":false,"text":"","tone":"navy","until":""}'::jsonb) on conflict (key) do nothing;
insert into public.app_settings (key, value) values ('notice_popup',    '{"on":false,"id":"","version":"","title":"","body":"","mode":"day"}'::jsonb) on conflict (key) do nothing;
insert into public.app_settings (key, value) values ('maintenance',     '{"on":false,"msg":"","until":""}'::jsonb) on conflict (key) do nothing;
insert into public.app_settings (key, value) values ('min_app_version', '""'::jsonb)    on conflict (key) do nothing;
insert into public.app_settings (key, value) values ('scan_notes',      '{}'::jsonb)    on conflict (key) do nothing;

-- 2) get_app_settings 확장 — 유저 화면이 읽는 한 곳 --------------------------------
--    기존 응답(hidden_scanners · diag_visible · notice)은 그대로 두고 새 키를 더한다.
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
  v_free   jsonb;
  v_days   jsonb;
  v_banner jsonb;
  v_popup  jsonb;
  v_mtn    jsonb;
  v_minver jsonb;
  v_notes  jsonb;
begin
  select value into v_hidden from public.app_settings where key = 'hidden_scanners';
  select value into v_diag   from public.app_settings where key = 'diag_visible';
  select value into v_notice from public.app_settings where key = 'notice';
  select value into v_free   from public.app_settings where key = 'free_mode_all';
  select value into v_days   from public.app_settings where key = 'trial_days';
  select value into v_banner from public.app_settings where key = 'banner';
  select value into v_popup  from public.app_settings where key = 'notice_popup';
  select value into v_mtn    from public.app_settings where key = 'maintenance';
  select value into v_minver from public.app_settings where key = 'min_app_version';
  select value into v_notes  from public.app_settings where key = 'scan_notes';
  return jsonb_build_object(
    'ok', true,
    'hidden_scanners', coalesce(v_hidden, '[]'::jsonb),
    'diag_visible',    coalesce(v_diag,   'true'::jsonb),
    'notice',          coalesce(v_notice, '{"on": false}'::jsonb),
    'free_mode_all',   coalesce(v_free,   'false'::jsonb),
    'trial_days',      coalesce(v_days,   '3'::jsonb),
    'banner',          coalesce(v_banner, '{"on": false, "text": "", "tone": "navy", "until": ""}'::jsonb),
    'notice_popup',    coalesce(v_popup,  '{"on": false, "id": "", "version": "", "title": "", "body": "", "mode": "day"}'::jsonb),
    'maintenance',     coalesce(v_mtn,    '{"on": false, "msg": "", "until": ""}'::jsonb),
    'min_app_version', coalesce(v_minver, '""'::jsonb),
    'scan_notes',      coalesce(v_notes,  '{}'::jsonb)
  );
end;
$$;

grant execute on function public.get_app_settings() to anon, authenticated;

-- 3) 무료체험 일수 — start_free_trial 이 app_settings.trial_days 를 따른다 -----------
--    (APK·웹 모두 같은 RPC 를 부르므로 앱 재배포 없이 일수만 바꿀 수 있다)
create or replace function public.start_free_trial(p_device_id text)
returns jsonb
language plpgsql
security definer
set search_path = public
as $$
declare
  v_dev   text := trim(coalesce(p_device_id, ''));
  v_now   timestamptz := now();
  v_trial public.device_trials%rowtype;
  v_code  text;
  v_exp   timestamptz;
  v_days  int;
  v_set   jsonb;
begin
  if v_dev = '' then
    return jsonb_build_object('ok', false, 'reason', 'invalid_device', 'message', '기기 정보를 확인할 수 없습니다.');
  end if;

  select value into v_set from public.app_settings where key = 'trial_days';
  begin
    v_days := greatest(1, least(90, coalesce((v_set #>> '{}')::int, 3)));
  exception when others then
    v_days := 3;
  end;

  select * into v_trial from public.device_trials where device_id = v_dev for update;

  if found then
    if v_trial.expires_at > v_now then
      return jsonb_build_object(
        'ok', true,
        'is_trial', true,
        'already_started', true,
        'code', v_trial.trial_code,
        'expires_at', v_trial.expires_at,
        'allow_scanner', false,
        'allow_threads', false
      );
    else
      return jsonb_build_object(
        'ok', false,
        'reason', 'trial_used',
        'message', v_days || '일 무료체험을 이미 사용했습니다. 이용권을 입력해 주세요.',
        'expires_at', v_trial.expires_at
      );
    end if;
  end if;

  v_code := 'TRIAL-' || upper(substr(md5(v_dev || clock_timestamp()::text || random()::text), 1, 6));
  v_exp  := v_now + (v_days || ' days')::interval;

  insert into public.device_trials (device_id, trial_code, started_at, expires_at)
  values (v_dev, v_code, v_now, v_exp);

  insert into public.coupons (code, label, duration_days, activated_at, expires_at, max_devices, device_ids, is_active, allow_scanner, allow_threads)
  values (v_code, v_days || '일 무료체험', v_days, v_now, v_exp, 1, array[v_dev], true, false, false)
  on conflict (code) do nothing;

  return jsonb_build_object(
    'ok', true,
    'is_trial', true,
    'already_started', false,
    'code', v_code,
    'expires_at', v_exp,
    'allow_scanner', false,
    'allow_threads', false
  );
end;
$$;

grant execute on function public.start_free_trial(text) to anon, authenticated;

-- 4) 구독 · 결제 표 뼈대 ---------------------------------------------------------
--    지금은 무료 기간이라 비어 있는 것이 정상이다. anon 은 표를 직접 읽지 못하고
--    관리자 RPC(admin_subscriptions)만 읽는다.
create table if not exists public.subscriptions (
  id          bigserial primary key,
  created_at  timestamptz not null default now(),
  device_id   text default '',
  code        text default '',            -- 쿠폰·이용권 코드
  plan        text default 'monthly',     -- monthly | yearly | lifetime …
  status      text not null default 'active',  -- active | paused | canceled | expired
  amount      int  default 0,
  started_at  timestamptz not null default now(),
  expires_at  timestamptz,
  memo        text default ''
);
create index if not exists subscriptions_status_idx on public.subscriptions (status);
create index if not exists subscriptions_device_idx on public.subscriptions (device_id);

create table if not exists public.payment_logs (
  id            bigserial primary key,
  created_at    timestamptz not null default now(),
  subscription_id bigint references public.subscriptions(id) on delete set null,
  device_id     text default '',
  amount        int  default 0,
  method        text default '',          -- card | transfer | etc
  status        text not null default 'paid',  -- paid | refunded | failed
  note          text default ''
);
create index if not exists payment_logs_created_idx on public.payment_logs (created_at desc);

alter table public.subscriptions enable row level security;
alter table public.payment_logs  enable row level security;
revoke all on public.subscriptions from anon, authenticated;
revoke all on public.payment_logs  from anon, authenticated;
revoke all on sequence public.subscriptions_id_seq from anon, authenticated;
revoke all on sequence public.payment_logs_id_seq  from anon, authenticated;

-- 5) 관리자용 구독 현황 RPC — admin.html `🧾 구독·결제 현황` 카드가 읽는다 -----------
--    (관리자 암호 확인은 기존 admin_secret_ok(text) 를 쓴다 — feedback_notice.sql 에서 만들었다)
create or replace function public.admin_subscriptions(
  p_secret text,
  p_action text default 'list',
  p_payload jsonb default '{}'::jsonb
) returns jsonb
language plpgsql
security definer
set search_path = public
as $$
declare
  v_action text := lower(btrim(coalesce(p_action, 'list')));
  v_items  jsonb;
  v_subs   int;
  v_pays   int;
begin
  if not public.admin_secret_ok(p_secret) then
    return jsonb_build_object('ok', false, 'message', '관리자 암호가 맞지 않습니다.');
  end if;

  if v_action = 'list' then
    select coalesce(jsonb_agg(row_to_json(t) order by t.created_at desc), '[]'::jsonb)
      into v_items
      from (
        select id, created_at, device_id, code, plan, status, amount, started_at, expires_at, memo
          from public.subscriptions
         order by created_at desc
         limit 200
      ) t;
    select count(*) into v_subs from public.subscriptions;
    select count(*) into v_pays from public.payment_logs where status = 'paid';
    return jsonb_build_object('ok', true, 'items', v_items, 'subs', v_subs, 'payments', v_pays);
  end if;

  if v_action = 'add' then
    insert into public.subscriptions (device_id, code, plan, status, amount, started_at, expires_at, memo)
    values (left(coalesce(p_payload ->> 'device_id', ''), 64),
            left(coalesce(p_payload ->> 'code', ''), 32),
            left(coalesce(p_payload ->> 'plan', 'monthly'), 20),
            'active',
            coalesce((p_payload ->> 'amount')::int, 0),
            now(),
            nullif(p_payload ->> 'expires_at', '')::timestamptz,
            left(coalesce(p_payload ->> 'memo', ''), 200))
    returning id into v_subs;
    return jsonb_build_object('ok', true, 'id', v_subs);
  end if;

  return jsonb_build_object('ok', false, 'message', '알 수 없는 action 입니다.');
exception when others then
  return jsonb_build_object('ok', false, 'message', sqlerrm);
end;
$$;

grant execute on function public.admin_subscriptions(text, text, jsonb) to anon, authenticated;

-- 확인용 -----------------------------------------------------------------------
-- select public.get_app_settings();
-- select public.admin_subscriptions('<관리자 암호>', 'list', '{}');
