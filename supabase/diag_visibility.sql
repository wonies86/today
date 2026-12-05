-- 오늘의 국장: 진단 탭 노출/숨김 (app_settings.diag_visible) — v1.31
-- Supabase SQL Editor 에서 1회 실행하면 admin.html `🩺 진단 탭 노출` 스위치가 사용자 화면에 반영된다.
--   · 기본값 true = 전체 노출 (값이 없는 동안 index.html 은 노출로 동작한다)
--   · false = 일반 사용자 화면에서 상단 `진단` 탭 · 진단 화면 · 18~20시 바로가기 · ?tab=diagnosis 숨김
--   · 관리자 모드(kr_admin_mode_v1)에서는 false 여도 테스트용으로 계속 보인다

insert into public.app_settings (key, value)
values ('diag_visible', 'true'::jsonb)
on conflict (key) do nothing;

-- 기존 get_app_settings() 는 hidden_scanners 만 돌려줬다 — 같은 응답에 diag_visible 을 더한다
create or replace function public.get_app_settings()
returns jsonb
language plpgsql
security definer
set search_path = public
as $$
declare
  v_hidden jsonb;
  v_diag jsonb;
begin
  select value into v_hidden from public.app_settings where key = 'hidden_scanners';
  select value into v_diag from public.app_settings where key = 'diag_visible';
  return jsonb_build_object(
    'ok', true,
    'hidden_scanners', coalesce(v_hidden, '[]'::jsonb),
    'diag_visible', coalesce(v_diag, 'true'::jsonb)
  );
end;
$$;

grant execute on function public.get_app_settings() to anon, authenticated;

-- 확인용 — 두 값이 함께 나오면 정상
-- select public.get_app_settings();
