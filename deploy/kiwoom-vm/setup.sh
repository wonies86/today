#!/usr/bin/env bash
# 키움 REST 세부 수급 — 고정 IP 서버(Ubuntu 22.04/24.04) 설치·갱신 스크립트 (v1.44)
#
#   최초 설치:  sudo bash setup.sh
#   코드 갱신:  curl -fsSL https://raw.githubusercontent.com/wonies86/today/main/deploy/kiwoom-vm/setup.sh -o /tmp/setup.sh && sudo bash /tmp/setup.sh --update
#
# 하는 일
#   1) /opt/kiwoom-sync/kiwoom_sync.py 내려받기 (저장소의 최신본)
#   2) (최초) 키 3개를 화면에 안 보이게 입력받아 /etc/kiwoom-sync.env (root 600) 에 저장
#   3) cron — 평일 09:00~15:55 5분마다 + 08:05 · 18:05 · 20:05(NXT) 수집
#   4) systemd `kiwoom-lookup` — `--watch-lookup` 상시 실행(관리자 실시간 조회 + 진단 큐)
#      systemd `kiwoom-hot`    — `--watch-hot` 상시 실행(평일 08:00~20:00 60초마다 조회 순위)
#   5) (최초) 이 서버의 공인 IP를 보여 주고 1회 테스트 실행
#
# 키는 이 서버 밖으로 나가지 않는다. 저장소·GitHub Secrets 와 무관하게 동작한다.

set -euo pipefail

APP_DIR=/opt/kiwoom-sync
ENV_FILE=/etc/kiwoom-sync.env
CRON_FILE=/etc/cron.d/kiwoom-sync
SERVICE_NAME=kiwoom-lookup
SERVICE_FILE=/etc/systemd/system/${SERVICE_NAME}.service
HOT_SERVICE_NAME=kiwoom-hot
HOT_SERVICE_FILE=/etc/systemd/system/${HOT_SERVICE_NAME}.service
LOG=/var/log/kiwoom-sync.log
LOOKUP_LOG=/var/log/kiwoom-lookup.log
HOT_LOG=/var/log/kiwoom-hot.log
STATE_DIR=/var/lib/kiwoom-sync
RAW=https://raw.githubusercontent.com/wonies86/today/main/scripts/kiwoom_sync.py
MODE="install"
for arg in "$@"; do
  case "$arg" in
    --update) MODE="update" ;;
    -h|--help)
      echo "사용: sudo bash setup.sh [--update]"
      echo "  --update  코드·cron·서비스를 다시 반영한다(키 입력·apt 설치 생략)"
      exit 0 ;;
  esac
done

if [ "$(id -u)" -ne 0 ]; then
  echo "sudo bash setup.sh [--update] 로 실행해 주세요."
  exit 1
fi

if [ "$MODE" = "install" ]; then
  export DEBIAN_FRONTEND=noninteractive
  apt-get update -y -qq
  apt-get install -y -qq python3 ca-certificates curl
fi

# 로그 시각을 KST 로 읽기 쉽게 (cron 도 이 시간대를 쓴다)
if timedatectl set-timezone Asia/Seoul 2>/dev/null; then
  # 시간대를 바꿨으면 돌고 있는 cron 이 그 시간대를 다시 읽게 한다 (v1.44 — 기존 누락분)
  if systemctl is-active --quiet cron 2>/dev/null; then
    systemctl restart cron 2>/dev/null || systemctl restart crond 2>/dev/null || true
  fi
else
  echo "주의: 시간대를 Asia/Seoul 로 바꾸지 못했습니다. cron 시간(9~15시)을 확인하세요." >&2
fi

mkdir -p "$APP_DIR" "$STATE_DIR" "$(dirname "$LOOKUP_LOG")"
chmod 755 "$STATE_DIR"
curl -fsSL "$RAW" -o "$APP_DIR/kiwoom_sync.py"
chmod 755 "$APP_DIR/kiwoom_sync.py"

if [ -f "$ENV_FILE" ]; then
  echo "$ENV_FILE 이 이미 있어 키 입력을 건너뜁니다."
  # 예전 파일은 `export KEY='...'` 형식이라 systemd EnvironmentFile 이 읽지 못한다 — 접두어를 뗀다.
  if grep -q '^export ' "$ENV_FILE"; then
    sed -e 's/^export //' "$ENV_FILE" > "${ENV_FILE}.tmp"
    chmod 600 "${ENV_FILE}.tmp"
    mv "${ENV_FILE}.tmp" "$ENV_FILE"
    echo "  · 키 파일을 systemd 호환 형식으로 고쳤습니다(export 제거)."
  fi
else
  if [ "$MODE" = "update" ]; then
    echo "$ENV_FILE 이 없습니다 — 먼저 sudo bash setup.sh 로 최초 설치를 해 주세요." >&2
    exit 1
  fi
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
    printf "KIWOOM_APP_KEY='%s'\n" "$K1"
    printf "KIWOOM_APP_SECRET='%s'\n" "$K2"
    printf "SUPABASE_SERVICE_KEY='%s'\n" "$K3"
    printf "SUPABASE_URL='https://ngvvnsmtfjllqqbmuwyl.supabase.co'\n"
    printf "TZ='Asia/Seoul'\n"
  } > "$ENV_FILE"
  chmod 600 "$ENV_FILE"
  echo "저장: $ENV_FILE (root 만 읽기)"
fi

# cron — 평일 09:00~15:55 5분마다 + 프리장 08:05 · NXT 18:05/20:05
#   v1.44 — `set -a; . ${ENV_FILE}; set +a` 로 키를 export 한다. 예전 줄은 `. 파일` 만 해서
#   환경변수가 파이썬으로 넘어가지 않았다(자동 수집이 조용히 실패).
cat > "$CRON_FILE" <<CRON
SHELL=/bin/bash
PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
MAILTO=""
# 장중 5분마다 KST 09:00~15:55, 월~금 (이 서버 시간대는 위에서 Asia/Seoul 로 맞춘다)
*/5 9-15 * * 1-5 root set -a; . ${ENV_FILE}; set +a; /usr/bin/python3 ${APP_DIR}/kiwoom_sync.py >> ${LOG} 2>&1
# 프리장 08:05 · NXT 18:05 · NXT 마감 20:05
5 8,18,20 * * 1-5 root set -a; . ${ENV_FILE}; set +a; /usr/bin/python3 ${APP_DIR}/kiwoom_sync.py >> ${LOG} 2>&1
CRON
chmod 644 "$CRON_FILE"

# systemd — 실시간 조회 큐(--watch-lookup) 상시 실행. 죽으면 5초 뒤 자동 재시작.
cat > "$SERVICE_FILE" <<UNIT
[Unit]
Description=Kiwoom stock lookup queue watcher (today admin / 세부수급)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
EnvironmentFile=${ENV_FILE}
WorkingDirectory=${APP_DIR}
ExecStart=/usr/bin/python3 ${APP_DIR}/kiwoom_sync.py --watch-lookup
Restart=always
RestartSec=5
StateDirectory=kiwoom-sync
StandardOutput=append:${LOOKUP_LOG}
StandardError=append:${LOOKUP_LOG}

[Install]
WantedBy=multi-user.target
UNIT
chmod 644 "$SERVICE_FILE"

systemctl daemon-reload
systemctl enable --now "${SERVICE_NAME}" >/dev/null 2>&1 || true
systemctl restart "${SERVICE_NAME}"

# systemd — 실시간 인기(ka00198) 1분 수집 (v1.44). 08:00~20:00 밖·주말엔 앱이 스스로 쉰다.
cat > "$HOT_SERVICE_FILE" <<UNIT
[Unit]
Description=Kiwoom realtime inquiry rank (ka00198) 1-minute collector
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
EnvironmentFile=${ENV_FILE}
WorkingDirectory=${APP_DIR}
ExecStart=/usr/bin/python3 ${APP_DIR}/kiwoom_sync.py --watch-hot
Restart=always
RestartSec=5
StateDirectory=kiwoom-sync
StandardOutput=append:${HOT_LOG}
StandardError=append:${HOT_LOG}

[Install]
WantedBy=multi-user.target
UNIT
chmod 644 "$HOT_SERVICE_FILE"
systemctl enable --now "${HOT_SERVICE_NAME}" >/dev/null 2>&1 || true
systemctl restart "${HOT_SERVICE_NAME}"

cat > /etc/logrotate.d/kiwoom-sync <<ROT
${LOG} ${LOOKUP_LOG} ${HOT_LOG} {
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
if [ "$MODE" = "update" ]; then
  echo "==============================================================="
  echo " 업데이트 완료 — 코드·cron·systemd 을 지금 버전으로 맞췄습니다."
  echo "  · 자동 수집: 평일 09:00~15:55 5분마다 + 08:05 / 18:05 / 20:05"
  echo "  · 실시간 인기: ${HOT_SERVICE_NAME} (평일 08:00~20:00 60초)  로그 $HOT_LOG"
  echo "  · 실시간 조회·진단: systemctl status ${SERVICE_NAME}  (로그 $LOOKUP_LOG)"
  echo "==============================================================="
  systemctl --no-pager --lines=3 status "${SERVICE_NAME}" || true
  systemctl --no-pager --lines=3 status "${HOT_SERVICE_NAME}" || true
  exit 0
fi

echo "==============================================================="
echo " 이 서버의 공인 IP: ${IP:-확인 실패}"
echo " → 키움 REST API 홈페이지 > API 사용신청 > 계좌 App Key 관리"
echo "   에서 위 IP를 등록해야 8050(IP 미등록)이 풀립니다."
echo "==============================================================="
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
echo "---------------------------------------------------------------"
if [ "$RC" -eq 0 ]; then
  echo "테스트 성공 — 이제 평일 5분마다 자동 수집되고, 관리자 화면의 실시간 조회도 열립니다."
else
  echo "테스트 실패 — 위 IP를 키움에 등록한 뒤 다시 실행해 보세요:"
  echo "  sudo bash -c 'set -a; . /etc/kiwoom-sync.env; set +a; python3 /opt/kiwoom-sync/kiwoom_sync.py --test'"
fi
echo "실시간 조회 상태: systemctl status ${SERVICE_NAME}   (로그 tail -f ${LOOKUP_LOG})"
echo "실시간 인기(1분) 상태: systemctl status ${HOT_SERVICE_NAME}   (로그 tail -f ${HOT_LOG})"
echo "수동 1회 수집:"
echo "  sudo bash -c 'set -a; . /etc/kiwoom-sync.env; set +a; python3 /opt/kiwoom-sync/kiwoom_sync.py'"
echo "한 종목 20거래일 표:"
echo "  sudo bash -c 'set -a; . /etc/kiwoom-sync.env; set +a; python3 /opt/kiwoom-sync/kiwoom_sync.py --lookup 005930'"
echo "로그: tail -f ${LOG}"
echo "---------------------------------------------------------------"
