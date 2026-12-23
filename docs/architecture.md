# 구조

## 배치

```text
일반 클라이언트 ──► 프록시(ruvent-proxy로 빌드) ──────┐  서버마다, 채널마다 상위 구독 하나
                                                     ├──► ruvent-server ──► Engine (단일 작성자)
워커 서버(ruvent-client: Worker) ────────────────────┘          │
내장 워커: ruvent::connect — 같은 메서드, 소켓 없음 ────────────┘
```

접속할 때 받은 토큰을 서비스 자격 이름에 매핑한다. 호출 권한은 서비스 자격의 메서드 목록(`Grant`)으로 검사한다(계획 9.15). SDK는 서버마다 필요한 역할의 연결을 연다. 같은 프로세스가 등록과 구독을 함께 맡으면 생산 연결과 관찰 연결을 따로 연다.

**채널과 타입(계획 9.14).** 채널은 이름 없는 UUIDv7(16 B)이다. 서버는 채널에서 아무것도 읽지 않는다. 버전 7·RFC
변형이 아니면 거절할 뿐이다. 보통 요청 하나가 채널 하나다. 타입은 u16이고 워커의 수신 조건에 쓴다(`Join`: 채널, 타입 집합, 또는 둘). 스냅샷도 타입으로 고른다. 0은 서버 것(삭제 결과)이다.

**서버가 하지 않는 일(계획 9.15).** 격리, 만료, 순서(그룹 직렬화), 생산자 정지, 휘발 설정, 권한의 범위, 대리
사용자. 서버는 실패 횟수를 세고 워커가 그 수에 따라 처리 방식을 정한다. 그런 정책은 앞뒤 처리기와 프록시가 갖는다.

## 엔진 ([crates/ruvent/src/engine](../crates/ruvent/src/engine/mod.rs))

개편 계획 [library-overhaul.md](proposals/library-overhaul.md) v5의 장부다. 큐 구조는 계획 2.2의 (가)다:
tokio 태스크 하나가 장부를 쥐고 `mpsc` + `recv_many`로 연산을 받는다.

```text
연결(역할: 생산·작업·관찰) ──Call──► inbox ──recv_many──► State(단일 작성자) ──Effects──┬─► 연결별 송신 대기열
                                                                                       └─► 스냅샷 수집기
                                                   기한 휠 ──(가장 이른 기한만)──► State
```

* `State`([state/mod.rs](../crates/ruvent/src/engine/state/mod.rs))는 순수 상태 기계다. 시각을 입력으로
  받고 태스크·소켓·시계가 없다. 부분은 폴더로 나뉜다: 생산(`produce`, `producers`), 소비(`consume`, `lanes`,
  `wheel`), 메모리(`memory`), 관찰(`observe`), 슬롯(`slots`).
* 대기열, 참여자별 작업 목록, 점유 바이트는 [Routing](../crates/ruvent/src/engine/state/lanes.rs)이 관리한다. 완료·반환·lease 만료 때 이 모듈이 자리를 돌려준다. 슬롯의 상태와 기한 휠은 상위 장부가 같은 단계에서 조정한다.
* **식별자.** 논리 id는 회수해도 바뀌지 않는다. 착수는 (이벤트 id, 워커 uuid) 쌍이 이름이고 시도 표지는 없다. `WorkKey`
  (세대, u64 도착 순번)가 대기 순서다. 재시작은 작업 키의 세대가 아닌 새 서버 ID로 구분한다. 대기 줄은 (채널, 타입)별이다.
* **생산.** 생산자 순번표에서 이미 처리한 재전송을 거른다. 장부가 한 묶음을 적용하고 나면 연결마다 누적 `Committed`를 한 번 낸다. 타이머는 없다.
* 작업 연결은 `Join`으로 워커 UUID와 lease, 수신할 채널이나 타입을 등록한다. 워커는 참여 직후 한 번 조회해 이미 대기 중인 일을 찾는다. 이후 일감이 생기면 서버가 해당 참여에 `Pending`을 보낸다. 워커가 `Candidates`로 읽는 것은 대기 중인 이벤트의 식별자, 작업 키, 본문 크기 등이다. 후보를 조회하는 동안 다른 워커도 같은 이벤트를 볼 수 있다.
* 착수하려는 워커는 `ClaimCandidate`에 참여 번호, 이벤트 ID와 조회한 작업 키를 넣는다. 장부가 해당 등록 건을 아직 착수할 수 있는지 확인한 뒤 워커 UUID와 lease를 기록한다. 성공 응답에 본문이 실린다. 다른 워커가 먼저 착수했거나 같은 ID로 새 이벤트가 등록됐다면 요청은 거절된다.
* TCP 연결은 서버의 송신 본문 상한(`max_body`)을 등록한다. 상한보다 큰 일감이 대기 중이어도 그 연결에서 조회하거나 착수해 슬롯을 점유하지 않는다. 처리하려면 해당 크기를 지원하는 연결이 필요하다. 내장 연결에는 TCP 상한을 적용하지 않는다.
* 워커가 여러 서버에서 신호를 받았을 때 어디서 몇 건을 가져올지는 SDK가 정한다. 소켓에서는 wire v7의 `WORK_PULL` 기능을 협상한다. 구판 워커가 명시적으로 `Window`를 열면 서버는 기존 `Assign`으로 응답한다. 배포할 때는 이벤트 서버를 먼저 교체한다.
* **착수 = 워커 uuid.** 착수는 엔벨롭의 워커 uuid가 있느냐 없느냐다(계획 9.16). 착수 요청(`Join`, `Claim`)은 워커 uuid를
  실어야 하고 nil이면 `Refused{malformed}`다. 완료·연장·반환에서 이벤트 ID와 워커 UUID가 현재 착수와 맞지 않으면 `stale`로 센다. 반환은 워커 uuid를 지우고 실패면 실패 횟수를 올려 다른 워커가 착수하게 한다. lease는 장부의 착수 기록(`Attempt`)에 있다.
* **수명.** 엔진은 빈 장부로 시작하고 내려갈 때 장부를 버린다. 서버 ID는 시작할 때마다 새로 만든다. 상대는 `Welcome`의 서버 ID가 바뀐 것을 보고 재시작을 안다.
* **자원.** 메모리를 바이트로 센다. 예산(한도 − 예약)을 넘으면 새 착수용 등록을 받지 않고 연결마다 한 번 `Fault{Overloaded}`로 알린다. 완료와 후속, 발송은 계속 처리한다. 작업이 빠져나가는 길이 막히지 않아야 메모리가 줄기 때문이다. 생산자의 읽기는 멈추지 않는다.
* **보내지 못한 배정.** 연결이 이미 닫혔거나 송신 버퍼가 가득 차서 착수 응답을 넘기지 못하면 그 작업을 같은 단계에서 대기로 돌린다. lease가 끝나기를 기다리지 않는다.
* **시각.** 엔진이 시작한 때부터 잰 가동 시각(ms)이다.
* **장부 시간 계측.** `EngineConfig::profile`(기본 끔)을 켜면 장부 태스크가 자기 시간을 나눠 센다
  ([engine/profile.rs](../crates/ruvent/src/engine/profile.rs)). 나누는 칸은 `select!` 대기(`idle`), 받은 묶음의 상태 적용(`state`),
  `State::take`(`take`), 그 묶음의 송신 분배(`route`), 기한(`due`),
  매 깨어남 뒤의 뒷정리(`upkeep`)다. 깨어남·묶음·연산·송신 수도 센다. 값은 늘기만 하는 원자 카운터이고,
  `Engine::ledger_profile()`로 두 번 읽어 차이를 본다. 타이머는 없다. 끄면 시계를 읽지 않는다.

## 엔벨롭 ([crates/ruvent-contract/src/envelope](../crates/ruvent-contract/src/envelope/mod.rs))

```text
 고정 머리 38   id 16 · channel 16 · type u16 · flags u16 · failures u16
 작업 키        generation 4 · arrival varint                       (착수용, 서버가 보내거나 스냅샷에 쓸 때)
 not_before     varint                                              (선택, 착수용)
 worker         16                                                  (배정에만: 착수한 워커 uuid)
 payload        길이 4 + 바이트(서버는 읽지 않는다)
```

* 등록 요청의 `not_before`는 적용 순간부터 기다릴 시간이다. 엔진이 보관하고 다시 보낼 때는 가동 시각의 절대값을 쓴다.
* 레코드 종류별로 실리는 필드는 `Layout`이 정한다(Request, Notice, Assigned, Delivery, Stored).
* `failures`는 이벤트 탓인 실패 횟수다(lease 만료 회수, `Release{실패 = 예}`). 65,535에서 멈춘다.
* `flags`: 비트 0 종류, 1 `not_before`, 2 워커 uuid(착수 중). 나머지는 예약이다. 이름은 없다.

## 이름표

엔벨롭에는 이름이 없다. 서버 안의 `Name`·`Names`는 연결의 자격 이름에만 쓴다. wire와 스냅샷 파일에는 이름 사전이 없다.

엔벨롭에는 서버가 그 값으로 행동하는 필드만 있다(계획 v4.8, v4.9). 요청–응답의 "어느 요청의 답인가"는 채널이 정한다: 묻는 쪽이 요청마다 채널(UUIDv7)을 정해 구독하고 그 채널에 요청을 등록한다. 워커는 타입으로 참여해 받고 같은 채널에 낸다. 서버는 발송을 채널로만 나눈다.

## 운영 스냅샷 ([crates/ruvent/src/snapshot](../crates/ruvent/src/snapshot/mod.rs))

고른 타입(타입 목록, 빈 목록 = 모든 타입)의 이벤트(착수용·발송용)를 등록되는 순간 수집기에 복사한다. 수집기는 개수나 나이 중 먼저
닿는 단위로 파일 하나(`snapshot-<ms>-<seq>.rvs`)를 쓴다. 장부를 되살리는 데 쓰지 않는다. 쓰기 실패는 세고
서버는 계속 돈다. 정상 종료 때 남은 단위를 쓴다.

## 와이어 ([crates/ruvent-protocol](../crates/ruvent-protocol/README.md))

wire v7. 레코드 `[tag][head_len][body_len][head][body]`의 연속이고 바깥 프레임은 없다. 핸드셰이크(Hello/Welcome/Bye),
호출·응답·알림·전달 레코드로 이뤄진다. 이름 사전은 없다. 채널은 16 B, 타입은 u16으로 실린다. 엔벨롭 머리는
`ruvent-contract`의 코덱으로 인코딩한다. 태그 표는 `crates/ruvent-protocol/src/lib.rs`의 모듈 문서에 있다.

## 메서드 계약 ([crates/ruvent-contract/src/methods](../crates/ruvent-contract/src/methods.rs))

* `ruvent-contract`가 호출·응답과 엔벨롭을 정의한다. 후속 본문은 메모리로 받아 `Complete` 호출 하나로 넘긴다.
* `Methods` 트레이트 하나에 구현은 `Client` 하나뿐이다. 링크(`Link`)가 둘이다. 인프로세스 링크는 엔진
  연산함으로 보내고(`ruvent::connect`), 소켓 링크는 쓰기 태스크로 보낸다(`ruvent_client::remote::connect`).
* 서버가 보낸 것은 도착 순서대로 `Demux::route`가 나눈다. 응답은 호출자에게, 알림·전달은 `Inbox`로 간다.
  구독 응답은 `Incoming::Subscribed` 표지를 inbox에 먼저 넣고 나서 호출자에게 간다. 그래서 프록시는 그 표지
  이전의 이벤트가 구독 전에 보내진 것임을 안다.

## 워커와 프록시

* 워커 프레임워크([crates/ruvent-client](../crates/ruvent-client/README.md)): 워커가 서비스마다
  서버별 대기 신호와 후보 목록을 관리한다. 서비스의 실행 자리는 착수 응답 대기와 실행 중인 핸들러가 함께 쓴다.
* 프록시([crates/ruvent-proxy](../crates/ruvent-proxy/README.md)): 발송 팬아웃 계층(개편 계획 4장)의 골조다. 서버 목록의
  모든 서버에 SDK 관찰자로 붙고(keepalive와 재접속은 SDK), 채널마다 서버마다 상향 구독 하나를 두고
  구성원에게 나눠 보낸다. 새 구성원이 붙으면 관찰자에 구독을 한 번 더 낸다. 새 구성원의 ticket 이상인 서버별 확인(`Observed::Subscribed`)이 돌아오면 그 확인 뒤의 발송을 전달한다. 엔벨롭은 허브가 `Arc`로 나눈다. 허브는 구독
  장부(`fanout/channels`, 순수 상태), 허브 태스크(`fanout/task.rs`), 핸들(`fanout/mod.rs`의 `Fanout`·`Member`)로
  나뉜다. 클라이언트 쪽 프로토콜, 인증, 등록(SDK 생산자), 요청–응답(요청별 응답 채널), 기한, 역압, 준비 상태의 노출은
  프로젝트 코드가 맡는다. 이벤트 서버의 TCP 연결은 wire v7을 쓴다.
