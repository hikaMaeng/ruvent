# 구조

## 배치

```text
일반 클라이언트 ──► 프록시(ruvent-proxy로 빌드) ──────┐  서버마다, 채널마다 상위 구독 하나
                                                     ├──► ruvent-server ──► Engine (단일 작성자)
워커 서버(ruvent-client: Worker) ────────────────────┘          │
내장 워커: ruvent::connect — 같은 메서드, 소켓 없음 ────────────┘
```

서버는 접속자가 워커인지 프록시인지 묻지 않는다. 모든 접속은 서비스 자격(토큰 → 이름)으로 열리고, 권한은
자격별 `Grant`(메서드)로 판정한다. 그보다 좁은 범위는 없다(계획 9.15). 연결 수는 "프록시 수 + 워커 서버 수"다.

**채널과 타입(계획 9.14).** 채널은 이름 없는 UUIDv7(16 B)이다. 서버는 채널에서 아무것도 읽지 않는다. 버전 7·RFC
변형이 아니면 거절할 뿐이다. 보통 요청 하나가 채널 하나다. 타입은 u16이고 서버가 착수용 이벤트를 워커에게 배정할
때 쓴다(`Join`: 채널, 타입 집합, 또는 둘). 스냅샷도 타입으로 고른다. 0은 서버 것(삭제 결과)이다.

**서버가 하지 않는 일(계획 9.15).** 격리, 만료, 순서(그룹 직렬화), 생산자 정지, 휘발 설정, 권한의 범위, 대리
사용자. 서버는 실패 횟수를 세기만 하고, 그 수로 무엇을 할지는 워커가 정한다. 그런 정책은 앞뒤 처리기와 프록시가 갖는다.

## 엔진 ([crates/ruvent/src/engine](../crates/ruvent/src/engine/mod.rs))

개편 계획 [library-overhaul.md](proposals/library-overhaul.md) v5의 장부다. 큐 구조는 계획 2.2의 (가)다:
tokio 태스크 하나가 장부를 쥐고 `mpsc` + `recv_many`로 연산을 받는다.

```text
연결(역할: 생산·작업·관찰) ──Call──► inbox ──recv_many──► State(단일 작성자) ──Effects──┬─► 연결별 송신 대기열
                                                                                       ├─► 로그 작성기(한 번에 한 비행)
                                                                                       ├─► 본문 읽기(콜드 송신, 미리 읽기)
                                                                                       ├─► 체크포인트 작성기(훑기 조각)
                                                                                       ├─► 잡일(이주, 세그먼트 삭제)
                                                                                       └─► 스냅샷 수집기
                                                   기한 휠 ──(가장 이른 기한만)──► State
```

* `State`([state/mod.rs](../crates/ruvent/src/engine/state/mod.rs))는 순수 상태 기계다. 시각을 입력으로
  받고 태스크·소켓·시계가 없다. 부분은 폴더로 나뉜다: 생산(`produce`, `producers`), 소비(`consume`, `lanes`,
  `wheel`), 메모리(`memory`), 디스크(`disk`, `checkpoint`), 복구(`recover`), 관찰(`observe`), 슬롯(`slots`).
* **식별자.** 논리 id는 회수해도 바뀌지 않는다. 착수는 (이벤트 id, 워커 uuid) 쌍이 이름이고 시도 표지는 없다. `WorkKey`
  (세대, u64 도착 순번)가 대기 순서다. 세대는 기동 때만 오른다. 대기 줄은 (채널, 타입)별이다.
* **생산.** 생산자 순번표가 재전송을 조용히 버리고, 연산별 기준(영속 레코드는 fsync, 그 밖은 적용)으로
  누적 `Committed`를 낸다. 계기는 로그 쓰기 완료와 장부 묶음 끝이다. 타이머는 없다.
* **소비.** 작업 연결이 `Join`(채널, 타입 집합, 또는 둘)하고 그 참여에 절댓값 창
  (`Window{join}`)을 연다. 참여의 이름은 그 `Join`의 `req`다. 같은 연결의 겹치는 참여는 거절한다(`Overlap`).
  장부는 자리가 남은 참여자를 등록순으로 돌아가며 배정한다(`Assign`). 채널 참여는 줄의 구성원으로 들고, 타입
  참여는 타입별 목록(`type_joins`)과 타입별 줄 목록(`typed_lanes`)으로 찾는다. 타입 참여만 받는 줄은 비면
  지우므로 요청마다 새 채널이어도 줄이 남지 않는다. lease는 배정한 순간부터 재고, 회수하면 그 참여의 창을
  닫는다. `Extend`, `Release{지연, 실패}`, `not_before`가 있다.
* **착수 = 워커 uuid.** 착수는 엔벨롭의 워커 uuid가 있느냐 없느냐다(계획 9.16). 착수 요청(`Join`, `Claim`)은 워커 uuid를
  실어야 하고 nil이면 `Refused{malformed}`다. 완료·연장·반환은 이벤트 id와 워커 uuid가 둘 다 맞아야 하고, 안 맞으면 `stale`로
  센다. 반환은 워커 uuid를 지우고 실패면 실패 횟수를 올려 다른 워커가 착수하게 한다. lease는 장부의 착수 기록(`Attempt`)에 있다.
  저널의 `Claim` 레코드(작업 키, lease, 워커 uuid)와 체크포인트가 재기동을 넘긴다.
* **커밋 가시성.** Strict에서 영속 이벤트는 등록이 커밋되기 전에는 배정·통지·backlog·명시 착수 어느 경로로도
  보이지 않는다. 같은 연결의 뒤 송신은 앞 송신의 커밋과 본문 읽기를 기다린다.
* **자원.** 관리 메모리와 디스크를 바이트로 회계한다. 고수위에서는 캐시된 본문만 내린다(페이징). 생산자를 멈추거나
  등록을 거절하지 않는다.
* **시각.** 누적 가동 시각(ms)이다. 로그의 마지막 묶음에서 이어 가고 정지 시간은 세지 않는다.
* **장애.** 로그 쓰기, 체크포인트 쓰기, 본문 읽기(CRC 불일치 포함)가 실패하면 엔진은 멈추고
  `Engine::stopped()`가 사유와 함께 끝난다.
* **장부 시간 계측.** `EngineConfig::profile`(기본 끔)을 켜면 장부 태스크가 자기 시간을 나눠 센다
  ([engine/profile.rs](../crates/ruvent/src/engine/profile.rs)). 나누는 칸은 `select!` 대기(`idle`), 받은 묶음의 상태 적용(`state`),
  `State::take`(`take`), 그 묶음의 송신 분배(`route`), 로그 착지(`landed`), 기한(`due`), 본문 읽기·체크포인트·잡일(`other`),
  매 깨어남 뒤의 뒷정리(`upkeep`)다. 깨어남·묶음·연산·송신·비행 수도 센다. 값은 늘기만 하는 원자 카운터이고,
  `Engine::ledger_profile()`로 두 번 읽어 차이를 본다. 타이머는 없다. 끄면 시계를 읽지 않는다.

## 엔벨롭 ([crates/ruvent/src/envelope](../crates/ruvent/src/envelope/mod.rs))

```text
 고정 머리 38   id 16 · channel 16 · type u16 · flags u16 · failures u16
 작업 키        generation 4 · arrival varint                       (착수용, 서버가 보내거나 기록할 때)
 not_before     varint                                              (선택, 착수용)
 worker         16                                                  (배정에만: 착수한 워커 uuid)
 payload        길이 4 + 바이트(서버는 읽지 않는다)
```

* `not_before`는 등록 요청에서는 적용 순간부터의 길이이고, 서버가 쥐거나 보낼 때는 누적 가동 시각의 절대값이다.
* 레코드 종류별로 실리는 필드는 `Layout`이 정한다(Request, Notice, Assigned, Delivery, Journal).
* `failures`는 이벤트 탓인 실패 횟수다(lease 만료 회수, `Release{실패 = 예}`). 65,535에서 멈춘다.
* `flags`: 비트 0 종류, 1 `not_before`, 2 워커 uuid(착수 중). 나머지는 예약이다. 이름은 없다.

## 이름표

엔벨롭에는 이름이 없다. 서버 안의 `Name`·`Names`는 연결의 자격 이름에만 쓴다. wire와 저널·스냅샷 파일에는 이름 사전이 없다.

엔벨롭에는 서버가 그 값으로 행동하는 필드만 있다(계획 v4.8, v4.9). 요청–응답의 "어느 요청의 답인가"는 채널이 정한다: 묻는 쪽이 요청마다 채널(UUIDv7)을 정해 구독하고 그 채널에 요청을 등록한다. 워커는 타입으로 참여해 받고 같은 채널에 낸다. 서버는 발송을 채널로만 나눈다.

## 저널 형식 7 ([crates/ruvent/src/journal](../crates/ruvent/src/journal/mod.rs))

레코드 집합(`Record`)과 세그먼트 컨테이너(`SegmentLog`)로 나뉜다. 바이트 배치와 태그 표는
`journal/codec.rs`(세그먼트)와 `journal/checkpoint/mod.rs`(체크포인트)의 doc comment에 있다.

```text
<dir>/lock               로그를 연 엔진 하나만
<dir>/0000000001.seg     세그먼트. 열(lane)은 셋이고 번호는 하나로 이어진다
<dir>/checkpoint.ckpt    마지막 완전한 체크포인트(rename으로 바뀐다)
세그먼트 머리: "rvseg\0" 0x06 lane · 번호 u32 · 첫 일련번호 u64
로그 프레임: [len u32][crc u32][kind][uptime u64][commit v][first v][next v][count v][item…]
```

| 열 | 담는 것 | 재생 |
| --- | --- | --- |
| 로그 | 레코드 프레임. 본문은 `Register` 안에 | 체크포인트 시작부터 |
| 오래 남는 열 | 이주한 본문(`[len][crc][본문]`) | 안 함 |
| 본문 열 | 작업 연결이 디스크로 흘려 읽은 후속 본문 | 안 함 |

* **본문은 세그먼트가 유일한 사본이다.** 본문 위치(`Location`: 세그먼트, 오프셋, 길이, CRC)는 등록이 디스크에
  닿을 때 장부에 들어간다. 본문 CRC는 한 번만 계산해 프레임 CRC에 합친다(`crc32fast::Hasher::combine`).
* **세그먼트 사전.** 세그먼트마다 쓰는 생산자 번호를 첫 사용 전에 스스로 정의한다. 이름은 없다. `Claim`은 워커 uuid
  16 B를 싣는다.
* **넘김과 fsync.** 다음 프레임이 크기 S(`StorageConfig::segment_bytes`)를 넘기면 새 세그먼트로 넘긴다. 새
  세그먼트와 체크포인트 rename 뒤에는 디렉터리를 fsync한다(Windows는 NTFS 메타 저널에 맡긴다).
* **삭제.** 살아 있는 본문 0(그 본문을 옮긴 레코드가 디스크에 닿은 뒤에 센다), 읽기 pin 없음, 봉인됨, 로그
  열은 마지막 체크포인트 시작보다 통째로 앞일 때. 장부가 후보를 내고 엔진이 pin을 보고 잡일 스레드가 지운다.
* **이주.** 봉인된 세그먼트의 붙잡힌 죽은 바이트가 디스크 예산의 비율(S3)을 넘으면 살아 있는 비율이 가장
  낮은 세그먼트의 본문을 오래 남는 열로 복사하고 장부가 `Relocate`를 쓴다.
* **퍼지 체크포인트.** 꼬리가 max(세그먼트 1개, 이전 체크포인트 × 8)(상한 max(8 GiB, 이전))를 넘으면 장부가
  연산 묶음 사이에 슬롯을 조각씩 훑어 작성기 스레드로 넘긴다. 시작은 그 순간 디스크에 없던 첫 레코드의
  일련번호다. 재생은 항목의 일련번호보다 뒤의 레코드만 적용한다. 정상 종료 때는 멈춘 장부에서 통째로 쓴다.
* **복구는 스트리밍이다.** 체크포인트를 읽고 시작 세그먼트부터 꼬리를 프레임 단위로 읽는다. 본문은 CRC만
  계산하고 건너뛰므로 복구 메모리는 메타 크기다. 마지막 세그먼트의 찢어진 꼬리만 열 때 잘라 내고, 중간
  손상과 일련번호 사슬 끊김은 멈추고 보고한다.
* **옛 형식은 옮기지 않는다.** 경로가 파일이면(형식 2 이하, 형식 3의 단일 파일) 거부하고 그대로 둔다. 형식 3~5의 세그먼트도 거부한다.
* **읽기 경로.** 캐시에 없는 본문은 blocking 읽기가 가져와 엔진 inbox로 돌려준다. 그동안 그 연결의 뒤 송신은
  기다리고 세그먼트는 pin된다. 콜드 머리를 보낸 줄은 다음 본문을 미리 읽는다(`read_ahead`).
* **흘려 읽기.** 작업 연결의 후속 본문은 `Engine::body_to_disk`가 예라고 하면 `Spool`로 본문 열에
  받고 `Call::Complete::spooled`로 넘긴다. `Register`가 그 위치를 가리킨다.

## 운영 스냅샷 ([crates/ruvent/src/snapshot](../crates/ruvent/src/snapshot/mod.rs))

고른 타입(타입 목록, 빈 목록 = 모든 타입)의 이벤트(착수용·발송용)를 등록되는 순간 수집기에 복사한다. 수집기는 개수나 나이 중 먼저
닿는 단위로 파일 하나(`snapshot-<ms>-<seq>.rvs`)를 쓴다. 재기동 때 재생하지 않는다. 쓰기 실패는 세고
서버는 계속 돈다. 정상 종료 때 남은 단위를 쓴다.

## 와이어 ([crates/ruvent-protocol](../crates/ruvent-protocol/README.md))

wire v6. 레코드 `[tag][head_len][body_len][head][body]`의 연속이고 바깥 프레임은 없다. 핸드셰이크(Hello/Welcome/Bye),
호출·응답·알림·전달 레코드로 이뤄진다. 이름 사전은 없다. 채널은 16 B, 타입은 u16으로 실린다. 엔벨롭 머리는
코어 코덱 하나로 인코딩한다. 태그 표는 `crates/ruvent-protocol/src/lib.rs`의 모듈 문서에 있다.

## 메서드 계약 ([crates/ruvent/src/methods](../crates/ruvent/src/methods/mod.rs))

* `Methods` 트레이트 하나에 구현은 `Client` 하나뿐이다. 링크(`Link`)가 둘이다. 인프로세스 링크는 엔진
  연산함으로 보내고(`ruvent::connect`), 소켓 링크는 쓰기 태스크로 보낸다(`ruvent_client::remote::connect`).
* 서버가 보낸 것은 도착 순서대로 `Demux::route`가 나눈다. 응답은 호출자에게, 알림·전달은 `Inbox`로 간다.
  구독 응답은 `Incoming::Subscribed` 표지를 inbox에 먼저 넣고 나서 호출자에게 간다. 그래서 프록시는 그 표지
  이전의 이벤트가 구독 전에 보내진 것임을 안다.

## 워커와 프록시

* 워커 프레임워크([crates/ruvent-client](../crates/ruvent-client/README.md)): 서비스마다 lane 태스크 하나가
  허가, 보관 알림, 재조회를 소유한다. 실행은 착수 → 핸들러 → 완료다. 허가는 핸들러가 끝나면 돌아온다.
* 프록시([crates/ruvent-proxy](../crates/ruvent-proxy/README.md)): 발송 팬아웃 계층(개편 계획 4장)의 골조다. 서버 목록의
  모든 서버에 SDK 관찰자로 붙고(keepalive와 재접속은 SDK), 채널마다 서버마다 상향 구독 하나를 두고
  구성원에게 나눠 보낸다. 구성원이 붙을 때마다 관찰자에 구독을 한 번 더 내고, 관찰자가 붙인 ticket 이상인 그 서버의
  확인(`Observed::Subscribed`) 이후의 발송만 그 구성원에게 보낸다. 엔벨롭은 허브가 `Arc`로 나눈다. 허브는 구독
  장부(`fanout/channels`, 순수 상태), 허브 태스크(`fanout/task.rs`), 핸들(`fanout/mod.rs`의 `Fanout`·`Member`)로
  나뉜다. 클라이언트 쪽 프로토콜, 인증, 등록(SDK 생산자), 요청–응답(요청별 응답 채널), 기한, 역압, 준비 상태의 노출은
  프로젝트의 것이고 이 크레이트에는 없다(`the_proxy_is_a_skeleton`이 막는다). 이벤트 서버는 TCP 위의 wire v6 하나만
  말하고, 프록시와 워커 서버만 그것으로 붙는다.
