# 키움 세부 수급 — 고정 IP 서버에 붙이기

키움 REST API는 **등록한 IP에서만** 호출을 허용합니다. GitHub Actions는 실행마다 IP가 바뀌어
(실측 `135.119.210.242` → `172.193.10.131`) 매번 `8050 IP가 등록되지 않았습니다`로 막힙니다.
그래서 **공인 IP가 고정된 작은 서버**에서 `scripts/kiwoom_sync.py`를 돌립니다.
서버는 Supabase `kiwoom_flow`·`kiwoom_lookup` 에만 쓰고, `admin.html` `📊 세부 수급` 탭이 그 값을 읽습니다.

서버에서 도는 네 가지 일 (v1.44):

| 무엇 | 언제 | 명령 | 결과 |
| --- | --- | --- | --- |
| 자동 수집 | 평일 **09:00~15:55 5분마다** + 08:05·18:05·20:05 | `kiwoom_sync.py` (cron) | `kiwoom_flow` 에 50종목 × 5일 스냅샷 |
| 실시간 인기 | 평일 **08:00~20:00 60초마다** | `kiwoom_sync.py --watch-hot` (systemd `kiwoom-hot`) | `kiwoom_hot_rank` 에 **ka00198 조회 순위 20종목** → 웹 심플 탭 `🏆 실시간 인기 종목`(60초 자동 갱신) |
| 실시간 조회 | 관리자가 화면에서 조회를 누를 때 | `kiwoom_sync.py --watch-lookup` (systemd) | `kiwoom_lookup` 그 한 종목의 **20거래일** 표 |
| 진단 조회 | 웹 `진단` 탭에서 599종목 밖 종목을 고를 때 | 같은 `--watch-lookup` | `diag_lookup` 에 ka10001+ka10081 시세·일봉만 (계좌·수급 없음) |

> 비용: Oracle Cloud **Always Free**면 0원. (Google Cloud e2-micro 무료 티어도 같은 방식)

---

## 1. Supabase SQL (먼저, 1회)

Supabase SQL Editor에서 순서대로 실행합니다.

1. `supabase/kiwoom_flow.sql` — 표 + `admin_kiwoom_flow` RPC (5분 자동 수집의 요약 표)
2. `supabase/kiwoom_lookup.sql` — 표 + `admin_request_kiwoom_lookup` · `admin_get_kiwoom_lookup` RPC (실시간 조회)
3. `supabase/kiwoom_hot_rank.sql` — 표 + **공개** `get_hot_rank` RPC (웹 심플 탭 `🏆 실시간 인기 종목`)
4. `supabase/diag_lookup.sql` — 표 + **공개** `request_diag_lookup` · `get_diag_lookup` RPC (v1.44 · 진단 탭 599종목 밖 종목)
5. `supabase/stock_flow_detail.sql` — 표 없이 **공개 RPC `get_stock_flow_detail(code)`** 하나만 (v1.46 · 종목 팝업 4번
   `일자 | 외인 | 기관 | 투신 | 사모 | 연기금 | 금투` 5거래일 표 · `kiwoom_flow` 를 읽기만 한다)

확인:

```sql
select count(*) from public.kiwoom_flow;
select count(*) from public.kiwoom_lookup;
select public.get_hot_rank();   -- 웹 카드가 읽는 마지막 한 벌(처음에는 empty)
select public.get_stock_flow_detail('053300');  -- 종목 팝업 4번 표(최근 5거래일 외인·기관·투신·사모·연기금·금투)
```

둘 다 오류 없이 0을 돌려주면 됩니다. (표를 만든 직후라면 `kiwoom_flow.sql` 의 `grant` 3줄을 다시 실행해도 됩니다)

---

## 2. 고정 IP 서버 만들기 (Oracle Cloud Always Free)

1. https://cloud.oracle.com 가입 → 홈 리전을 **대한민국(서울)** 로 선택.
2. 좌측 메뉴 **Compute → Instances → Create instance**.
3. 이름 `kiwoom-sync` · Image **Ubuntu 22.04** · Shape **VM.Standard.E2.1.Micro**
   (Always Free 표시가 붙은 것. Arm `VM.Standard.A1.Flex` 1 OCPU도 무료지만 재고가 없을 때가 있음).
4. **Networking**: public subnet + **Assign a public IPv4 address** 체크.
5. SSH 키: `Generate a key pair`로 받아 두거나, 내 PC의 공개키를 붙여 넣습니다.
6. **Create** → 상태가 RUNNING이 될 때까지 기다립니다.
7. **IP를 고정으로**: 인스턴스 → **Networking** 탭 → Attached VNICs → VNIC 이름 →
   **IP administration** → IPv4 행의 ⋮ → **Edit** → Public IP type **Reserved public IP** →
   **Create new Reserved IP** → Update.
   (이렇게 해야 재부팅·재생성에도 IP가 유지됩니다. Always Free는 예약 IP 2개까지 무료)
8. 표시된 **Public IP**를 복사합니다.

> Oracle이 "Out of host capacity"를 내면 다른 Availability Domain을 고르거나 잠시 뒤 다시 시도하세요.
> 그래도 안 되면 Google Cloud 무료 `e2-micro`(us-central1, 30GB) + **고정 외부 IP** 예약으로 같은 방식이 가능합니다.

---

## 3. 키움에 서버 IP 등록

키움 REST API 홈페이지 → **API 사용신청 → 계좌 App Key 관리 → IP 등록 및 현황**에서
2번에서 복사한 **Public IP**를 추가합니다. (최대 10개)

등록 전에는 테스트가 `8050`으로 실패하는 것이 정상입니다.

---

## 4. 서버에 설치 (SSH 한 번)

```bash
ssh ubuntu@<서버 Public IP>

curl -fsSL https://raw.githubusercontent.com/wonies86/today/main/deploy/kiwoom-vm/setup.sh -o setup.sh
sudo bash setup.sh
```

실행 중에 세 가지를 물어봅니다. 붙여넣어도 화면에 보이지 않습니다.

| 입력 | 어디서 |
| --- | --- |
| `App Key` | 키움 REST API 홈페이지에서 다운로드한 값 |
| `App Secret` | 위와 같음 |
| `Supabase service key` | Supabase → Project Settings → API → `service_role` / `sb_secret_...` |

> `App Secret`은 발급 때 **한 번만** 보입니다. 저장해 둔 값이 없으면 키움 포털에서 `갱신`으로 재발급해야 합니다.
> (재발급하면 GitHub Secrets의 `KIWOOM_APP_SECRET`도 새 값으로 바꿔 두세요. 서버는 `/etc/kiwoom-sync.env`만 씁니다.)

설치 스크립트가 하는 일:

- `/opt/kiwoom-sync/kiwoom_sync.py` 내려받기
- `/etc/kiwoom-sync.env` (root 600) 에 키 저장 — 저장소·GitHub에는 남지 않음
- `/etc/cron.d/kiwoom-sync`: **평일 09:00~15:55 5분마다** + **08:05 · 18:05 · 20:05(NXT)** 수집 — `set -a; . /etc/kiwoom-sync.env; set +a` 로 키를 export (v1.44 보완)
- `/etc/systemd/system/kiwoom-lookup.service`: `--watch-lookup` 상시 실행(실시간 조회 + 진단 큐, 죽으면 5초 뒤 재시작)
- `/etc/systemd/system/kiwoom-hot.service`: `--watch-hot` 상시 실행(평일 08:00~20:00 60초마다 ka00198)
- `/var/log/kiwoom-sync.log` · `/var/log/kiwoom-lookup.log` · `/var/log/kiwoom-hot.log` + 주간 로그 로테이션
- 마지막에 이 서버의 공인 IP와 `--test` 결과 출력

테스트가 `8050`이면 3번(키움 IP 등록)을 먼저 하고 다시:

```bash
sudo bash -c 'set -a; . /etc/kiwoom-sync.env; set +a; python3 /opt/kiwoom-sync/kiwoom_sync.py --test'
```

성공하면 `au10001 토큰 발급 OK` · `ka10059 … 외국인/투신/사모` · `ka10065 …` 가 찍히고,
이후 평일 5분마다 자동으로 Supabase에 쌓입니다.

---

## 4-1. 이미 설치한 서버 — 코드·cron·서비스만 갱신 (1줄)

키를 다시 넣지 않고 스크립트·cron·systemd 만 최신으로 바꿉니다.

```bash
curl -fsSL https://raw.githubusercontent.com/wonies86/today/main/deploy/kiwoom-vm/setup.sh -o /tmp/setup.sh && sudo bash /tmp/setup.sh --update
```

끝나면 `systemctl status kiwoom-lookup` · `systemctl status kiwoom-hot` 이 `active (running)` 인지 확인합니다.
`--update` 는 `/etc/kiwoom-sync.env` 가 없으면 멈춥니다(먼저 최초 설치).

> v1.46 은 `kiwoom_sync.py` 만 바뀝습니다(키움 502·503·504 재시도 + 오류 문장 HTML 제거) — 설정·cron·서비스 변경 없이
> `--update` 한 번이면 새 스크립트로 갱신됩니다.

---

## 5. 확인

- 서버 수집 로그: `tail -f /var/log/kiwoom-sync.log`
- 실시간 조회 서비스: `systemctl status kiwoom-lookup` · `tail -f /var/log/kiwoom-lookup.log`
- 실시간 인기(1분): `systemctl status kiwoom-hot` · `tail -f /var/log/kiwoom-hot.log`
- 한 종목 20거래일 표를 터미널에서: `python3 /opt/kiwoom-sync/kiwoom_sync.py --lookup 005930`
- Supabase: `select as_of, trade_date, status, left(error, 80) from public.kiwoom_flow order by as_of desc limit 3;`
  · `select id, code, name, status, left(error,60), created_at from public.kiwoom_lookup order by id desc limit 5;`
- 화면: https://wonies86.github.io/today/admin.html → 관리자 암호 → **📊 세부수급**
  (`기준일 · 동기화 시각 · 종목 수` 배지가 초록이면 정상, 위쪽 `🔍 아무 종목 실시간 조회`가 20거래일 표를 그립니다)

---

## 참고 — 프록시로 Actions를 유지하는 방법

굳이 서버를 두지 않고 GitHub Actions를 그대로 쓰려면 **고정 IP 프록시**를 경유해야 합니다.
예: Fixie 무료(`500 requests/월`, 고정 IP 2개) → 두 IP를 키움에 등록하고, 워크플로 환경변수에
`HTTPS_PROXY`(Fixie URL)를 넣습니다.

- 장점: 서버 관리 없음, Actions 자동 유지.
- 한계: 월 500요청이라 **하루 1회(장 마감 뒤)** 정도만 가능하고, 첫 실행의 5일 백필까지 하면 한도를 빨리 씁니다.
  장중 매시간 갱신이 필요하면 Fixie 유료($5/월, 2,500요청) 또는 위 고정 IP 서버가 낫습니다.

---

## 파일

- `deploy/kiwoom-vm/setup.sh` — 설치·갱신 스크립트 (`--update`)
- `scripts/kiwoom_sync.py` — 수집·실시간 조회 본체 (표준 라이브러리만 사용)
- `supabase/kiwoom_flow.sql` — 5분 자동 수집 표 + `admin_kiwoom_flow` RPC + service_role 권한
- `supabase/kiwoom_lookup.sql` — 실시간 조회 큐 표 + 요청·조회 RPC + service_role 권한
- `supabase/kiwoom_hot_rank.sql` — 실시간 인기(ka00198) 표 + 공개 `get_hot_rank` RPC + service_role 권한
- `supabase/stock_flow_detail.sql` — 종목 팝업 4번 표용 공개 `get_stock_flow_detail(code)` RPC (v1.46)
- `_tests/test_kiwoom_sync.py` — 네트워크 없이 도는 단위 테스트 (`python3 _tests/test_kiwoom_sync.py`)
