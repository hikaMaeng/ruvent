# ruvent (코어)

이벤트 서버의 장부와 엔진이다. 소켓은 없다. 인프로세스에서 바로 쓰거나 [`ruvent-server`](../ruvent-server/README.md)
뒤에 둔다. 설계는 [개편 계획 v5](../../docs/proposals/library-overhaul.md)를 따른다(지금의 계약은 9.14 라우팅과 채널, 9.15 최소 서버).

공개 경로에서 [ruvent-contract](../ruvent-contract/README.md)의 엔벨롭·코덱·연산 타입·클라이언트 메서드를 재수출한다. 이름 사전, 본문 다이제스트, 장부와 내장 연결은 코어가 구현한다.

| 모듈 | 내용 |
| --- | --- |
| `names` | 공유 이름 핸들 `Name`, 서버 사전 `Names`(쓸어내기로 크기 상한). 연결의 자격 이름에만 쓴다. 엔벨롭에는 이름이 없다 |
| `envelope` | 단일 엔벨롭 `Envelope`(머리 38 B: id 16 · 채널 16 · 타입 u16 · flags u16 · 실패 u16, 선택 블록 `not_before`와 착수한 워커 uuid `worker`), 채널 `Channel`(UUIDv7만 받는다), `EventId`·`WorkKey`·`WorkerId`·`Digest`, 서버 타입 `SERVER_TYPE`(0). `envelope::codec`이 바이트 배치와 레코드 종류별 규칙(`Layout`)을 정한다 |
| `snapshot` | 운영 스냅샷 수집기와 파일 형식 2(`snapshot::read`). 타입 목록으로 고른다 |
| `engine` | 단일 작성자 엔진 태스크(`Engine`), 장부(`engine::state`), 설정(`EngineConfig`), 연산 값(`Call`, `Outbound`, `Hello`, `Assignment`, `Stats`, 코드 표 `ByeReason`·`FaultKind`·`Refusal`, 삭제 결과 `delete_outcome`) |
| `methods` | 연산 계약 `Methods`, 그 유일한 구현 `Client`, 응답 분배 `Demux`, 인프로세스 연결 `connect` |

## 채널과 타입

* **채널**은 이름 없는 UUIDv7(`Channel`, 16 B)이다. 보통 요청 하나가 채널 하나다. 서버는 채널에서 아무것도 읽지 않는다:
  계층도 접두사도 패턴도 없고, 버전 7·RFC 변형이 아니면 거절한다. 그래서 요청마다 새 채널이어도 사전 항목도 설정도 남지 않는다.
* **타입**은 u16이다. 워커가 수신 조건을 등록할 때 쓴다(`Join`). 스냅샷도 타입으로 고른다.
  0은 서버 것(삭제 결과)이라 생산자가 등록할 수 없다. 무엇을 뜻하는지는 프로젝트가 번호를 매긴다.
* **착수**는 엔벨롭의 워커 uuid(`worker`)가 있느냐 없느냐다. 다른 표지는 없다(계획 9.16). 착수 요청(`Join`, `Claim`)은
  워커 uuid를 실어야 하고(nil이면 거절), 완료·연장·반환은 이벤트 id와 워커 uuid가 둘 다 맞아야 처리한다. 실패 보고
  (`Release{실패}`)는 워커 uuid를 지우고 실패 횟수를 올려 다른 워커가 착수하게 한다. **실패 횟수**는 재시도 횟수이고 서버는 세기만 한다.
* **페이로드**는 임의 바이트다. 서버는 읽지 않는다. 서버가 하지 않는 일(격리, 만료, 순서, 정지, 위임)은 워커와 프록시가 한다.

## 연결 역할

연결은 열 때 역할이 정해진다(`Hello::producer`, `Hello::worker`, `Hello::observer`).

| 역할 | 보내는 것 | 받는 것 |
| --- | --- | --- |
| 생산 | `Register{seq}`, `Delete{seq}` | 누적 `Committed`, `Fault` |
| 작업 | `Join{워커 uuid}`(채널, 타입 집합, 또는 둘), `Candidates`, `ClaimCandidate`, 기존 `Window{join}`, `Complete{seq, id, 워커}`, `Extend{id, 워커}`, `Release{id, 워커}`, `Claim{id, 워커}`, 발송용 `Register` | `Pending{join}`, 후보 목록, 개별 착수 결과, 기존 `Assign`, `Committed`, 참여한 채널의 발송(발송 포함일 때) |
| 관찰 | `Subscribe{channel}`, `Unsubscribe`, `Stats`, `Drain` | `Notice`, `Delivery`, `StatsReply` |

## 최소 사용

```rust
use ruvent::{connect, Bytes, Channel, Engine, EngineConfig, Envelope, EventId, Hello, Incoming, Methods, WorkerId};
use std::time::Duration;

const CALL: u16 = 1;

# async fn demo() {
let engine = Engine::start(EngineConfig::default()).await;
let (producer, _) = connect(&engine, Hello::producer("svc"), 1024).await.unwrap();
let (worker, mut inbox) = connect(&engine, Hello::worker("svc"), 1024).await.unwrap();
// 타입 참여: 어느 채널이든 타입 CALL의 일을 이 워커 uuid로 받는다(nil이면 거절).
let me: WorkerId = EventId::new_v7().0;
let join = worker.join(me, None, vec![CALL], Duration::from_secs(30), false).await.unwrap();
let request = Channel::new(); // 요청 하나의 스트림
producer.register_committed(Envelope::claimable(request, CALL, Bytes::from_static(b"{}"))).await.unwrap();
if let Some(Incoming::Pending(join_id)) = inbox.recv().await {
    assert_eq!(join_id, join);
    let page = worker.candidates(join, None, 1).await.unwrap();
    if let Some(candidate) = page.events.first() {
        let event = &candidate.event;
        if let Ok(job) = worker.claim_candidate(join, event.id, event.key.unwrap()).await {
            // job.event.payload로 일을 마친 뒤 완료를 기록한다.
            let seq = worker.complete(job.event.id, me, Vec::new()).await.unwrap();
            worker.committed(seq).await.unwrap();
        }
    }
}
# }
```

예제는 참여가 끝난 뒤 새 이벤트를 등록한다. 운영 워커는 `join` 직후에도 첫 페이지를 조회해 연결 전부터 대기 중이던 일감을 찾는다. 이후에는 신호를 받거나 다음 페이지가 있을 때 조회한다.

장부는 메모리에만 있다. `Engine::start`는 빈 장부로 시작하고 `shutdown` 뒤에는 아무것도 남지 않는다.

## 설정 (`EngineConfig`, 계획 8장)

| 필드 | 기본값 | 뜻 |
| --- | --- | --- |
| `producers` | 1시간 · 7일 · 100만 · 64 B | B4·S15: 생산자 순번표 보존(`linger`), 요청 상한, 항목 상한, 항목당 회계 바이트 |
| `reconnect_grace` | 3초 | S20: 닫힌 연결의 다 쓴 배정의 기한 |
| `max_follow_ups` | 1,024 | S10 |
| `memory` | 물리 메모리 50%(읽을 수 없으면 8 GiB) · 예약 10% · 고수위 80% · 메타 180 B · 깊이 목표 1억 | S5·S22. 예산(한도 − 예약)을 넘으면 새 착수용 등록을 받지 않고 연결마다 한 번 `Fault{Overloaded}`로 알린다. 고수위 아래로 내려가면 다음 과부하를 다시 알린다. 완료와 후속은 항상 받는다 |
| `stats_top` | 16 | B24 |
| `batch_max`, `inbox`, `outbound`, `backlog_page` | 2048, 65,536, 65,536, 1024 | 엔진 묶음, 연산함, 연결 송신 버퍼(개수), backlog 한 쪽 |
| `grants` | `None`(모두 허용) | 서비스 자격별 메서드(`Operate` 포함). 그보다 좁은 범위는 없다 |
| `snapshot` | `None` | 운영 스냅샷(타입 목록, 빈 목록 = 모든 타입) |

## 실패 횟수

서버는 lease 만료와 `Release{실패 = 예}`를 엔벨롭의 실패 횟수로 셀 뿐, 그 수로 아무것도 하지 않는다(격리·만료·정지 없음).
몇 번에서 그만둘지, 그만둘 때 실패 이벤트를 낼지는 핸들러가 `failures`를 보고 정한다(요구 6). 그만두는 방법은 완료다.

시험 지도는 [docs/testing.md](../../docs/testing.md).
