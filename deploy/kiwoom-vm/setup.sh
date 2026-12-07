#!/usr/bin/env bash
# 키움 REST 세부 수급 — 고정 IP 서버(Ubuntu 22.04/24.04) 1회 설치 스크립트
#
#   sudo bash setup.sh
#
# 하는 일
#   1) /opt/kiwoom-sync/kiwoom_sync.py 내려받기 (저장소의 최신본)
#   2) 키 3개를 화면에 안 보이게 입력받아 /etc/kiwoom-sync.env (root 600) 에 저장
#   3) 장중 매시 5분(09:05~15:05 KST, 월~금) cron 등록 + 로그 로테이션
#   4) 이 서버의 공인 IP를 보여 주고 1회 테스트 실행
#
# 키는 이 서버 밖으로 나가지 않는다. 저장소·GitHub Secrets 와 무관하게 동작한다.

set -euo pipefail

APP_DIR=/opt/kiwoom-sync
ENV_FILE=/etc/kiwoom-sync.env
CRON_FILE=/etc/cron.d/kiwoom-sync
LOG=/var/log/kiwoom-sync.log
RAW=https://raw.githubusercontent.com/wonies86/today/main/scripts/kiwoom_sync.py

if [ "$(id -u)" -ne 0 ]; then
  echo "sudo bash setup.sh 로 실행해 주세요."
  exit 1
fi

export DEBIAN_FRONTEND=noninteractive
apt-get update -y -qq
apt-get install -y -qq python3 ca-certificates curl

# 로그 시각을 KST 로 읽기 쉽게 (cron 도 이 시간대를 쓴다)
if ! timedatectl set-timezone Asia/Seoul 2>/dev/null; then
  echo "주의: 시간대를 Asia/Seoul 로 바꾸지 못했습니다. cron 시간(9~15시)을 확인하세요." >&2
fi

mkdir -p "$APP_DIR"
curl -fsSL "$RAW" -o "$APP_DIR/kiwoom_sync.py"
chmod 755 "$APP_DIR/kiwoom_sync.py"

if [ -f "$ENV_FILE" ]; then
  echo "$ENV_FILE 이 이미 있어 키 입력을 건너뜁니다."
else
  echo
  echo "키움 REST API 키를 입력하세요. 붙여넣어도 화면에 보이지 않습니다."
  printf "  App Key: "
  read -r -s K1; echo
  printf "  App Secret: "
  read -r -s K2; echo
  printf "  Supabase service key (sb_secret_...): "
  read -r -s K3; echo
  if [ -z "$K1" ] || [ -z "$K2" ] || [ -z "$K3" ]; then
    echo "빈 값이 있습니다. 다시 실행해 주세요."
    exit 1
  fi
  umask 077
  {
    printf "export KIWOOM_APP_KEY='%s'\n" "$K1"
    printf "export KIWOOM_APP_SECRET='%s'\n" "$K2"
    printf "export SUPABASE_SERVICE_KEY='%s'\n" "$K3"
    printf "export SUPABASE_URL='https://ngvvnsmtfjllqqbmuwyl.supabase.co'\n"
    printf "export TZ='Asia/Seoul'\n"
  } > "$ENV_FILE"
  chmod 600 "$ENV_FILE"
  echo "저장: $ENV_FILE (root 만 읽기)"
fi

cat > "$CRON_FILE" <<'CRON'
SHELL=/bin/bash
PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
MAILTO=""
# 장중 매시 5분 KST (09:05~15:05), 월~금 — 이 서버 시간대는 위에서 Asia/Seoul 로 맞춘다
5 9-15 * * 1-5 root . /etc/kiwoom-sync.env; /usr/bin/python3 /opt/kiwoom-sync/kiwoom_sync.py >> /var/log/kiwoom-sync.log 2>&1
CRON
chmod 644 "$CRON_FILE"

cat > /etc/logrotate.d/kiwoom-sync <<'ROT'
/var/log/kiwoom-sync.log {
  weekly
  rotate 8
  compress
  missingok
  notifempty
  copytruncate
}
ROT

IP=$(curl -4 -fsS --max-time 8 https://api.ipify.org || true)

echo
echo "=============================================================="
echo " 이 서버의 공인 IP: ${IP:-확인 실패}"
echo " → 키움 REST API 홈페이지 > API 사용신청 > 계좌 App Key 관리"
echo "   에서 위 IP를 등록해야 8050(IP 미등록)이 풀립니다."
echo "=============================================================="
echo
echo "설치 후 1회 테스트를 실행합니다 (IP 등록 전이면 8050 이 나옵니다)…"
echo

set +e
# shellcheck disable=SC1090
set -a; . "$ENV_FILE"; set +a
/usr/bin/python3 "$APP_DIR/kiwoom_sync.py" --test
RC=$?
set -e

echo
echo "--------------------------------------------------------------"
if [ "$RC" -eq 0 ]; then
  echo "테스트 성공 — 이제 매시 5분에 자동 수집됩니다."
else
  echo "테스트 실패 — 위 IP를 키움에 등록한 뒤 다시 실행해 보세요:"
  echo "  sudo bash -c 'set -a; . /etc/kiwoom-sync.env; set +a; python3 /opt/kiwoom-sync/kiwoom_sync.py --test'"
fi
echo "수동 1회 수집:"
echo "  sudo bash -c 'set -a; . /etc/kiwoom-sync.env; set +a; python3 /opt/kiwoom-sync/kiwoom_sync.py'"
echo "로그: tail -f $LOG"
echo "--------------------------------------------------------------"
