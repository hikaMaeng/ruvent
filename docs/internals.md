# 내부 동작

## 한 태스크가 장부를 갱신한다

네트워크 수신부와 내장 연결이 같은 종류의 `Call`을 엔진에 넣는다. 장부 태스크는 호출을 묶음으로 꺼내 상태를 갱신하고 그 결과를 연결별 송신 대기열로 넘긴다. `State`에는 소켓이나 자체 시계가 없다. 엔진이 시각을 넘기므로 lease 만료도 상태 기계 단위에서 검사한다.

| 코드 위치 | 따라갈 동작 |
| --- | --- |
| [engine/mod.rs](../crates/ruvent/src/engine/mod.rs) | 서비스 연결에서 장부로 호출을 전달하고 나온 송신을 연결에 분배. 넘기지 못한 착수는 바로 장부에 되돌림 |
| [engine/state/mod.rs](../crates/ruvent/src/engine/state/mod.rs) | 역할 검사, 생산자 순번, 상태 전이에서 생긴 송신 |
| [engine/state/produce.rs](../crates/ruvent/src/engine/state/produce.rs) | 요청 엔벨롭 검사, 큐 삽입, 발송, 삭제 |
| [engine/state/consume.rs](../crates/ruvent/src/engine/state/consume.rs) | 참여 조건, 착수 경쟁, 연결 종료 후 회수, lease 연장 |
| [engine/state/memory.rs](../crates/ruvent/src/engine/state/memory.rs) | 메모리 예산 검사와 과부하 알림을 다시 허용하는 시점 |
| [engine/state/lifecycle.rs](../crates/ruvent/src/engine/state/lifecycle.rs) | 완료의 후속 검증과 등록, 반환, 기한 처리 |
| [connection/read.rs](../crates/ruvent-server/src/connection/read.rs) · [connection/write.rs](../crates/ruvent-server/src/connection/write.rs) | TCP 레코드 수신과 송신. 엔진이 쓰기 완료를 기다리지 않고 다른 호출을 계속 처리 |

## 후보 목록에서 본문을 받기까지

`Join`은 작업 연결의 참여 번호와 채널·타입 조건을 등록한다. 장부는 대기 작업을 채널과 타입으로 나눠 관리한다. [후보 조회](../crates/ruvent/src/engine/state/candidates.rs)는 조건에 맞는 대기열의 머리를 `WorkKey`로 비교해 한 페이지를 고른다. 워커의 TCP 본문 한도를 넘는 작업은 그 연결의 후보에서 빠진다. 같은 타입을 쓰는 채널이 많으면 페이지가 작아도 비교할 대기열 수는 줄지 않는다.

후보를 읽어도 장부에 착수 상태를 남기지 않는다. [착수 처리](../crates/ruvent/src/engine/state/consume.rs)는 다시 한 번 참여 조건, 작업 키, 대기 상태를 확인한다. 그 사이 이벤트 ID를 재사용하더라도 작업 키가 바뀌면 이전 페이지로는 착수하지 못한다. SDK는 [워커의 후보 조회 루프](../crates/ruvent-client/src/worker/pull.rs)에서 서버별 후보와 남은 실행 자리를 보고 착수 요청을 낸다. 착수 응답을 기다리는 동안에도 그 자리를 다른 작업에 주지 않는다.

본문은 등록 때 받은 버퍼를 공유하므로 착수 응답을 만들 때 복사하지 않는다. 서버가 착수 응답을 끝까지 쓰지 못하고 연결이 닫히면 그 작업을 실패 횟수 증가 없이 반환한다. 이미 전송한 착수의 lease는 연결 종료 시 재접속 유예만큼으로 줄어들 수 있다. 서버가 작업을 회수한 시점부터 이전 워커의 보고는 현재 착수와 다시 대조된다.

## 완료와 후속을 한 단계에서 적용

서버는 먼저 부모의 ID와 워커 UUID를 검사한다. 다음으로 후속 개수, 등록 권한, 각 엔벨롭의 형식과 착수용 후속 간 ID 충돌을 확인한다. 검증 단계에서 충돌이나 형식 오류가 나오면 부모도 큐에 남는다. 통과하면 장부는 부모를 제거하고 착수용 후속을 대기열에 넣으며 발송 후속을 현재 채널 구독 연결의 송신 대기열로 보낸다.

메모리 예산이 찬 서버도 완료의 후속은 받는다. 후속을 거절하면 부모가 큐에 남아 사용량이 줄지 않는다. `memory.reserve`로 남겨 둔 공간이 이때 쓰인다. 예산을 넘은 상태에서 후속이 부모보다 크면 사용량이 `limit`을 넘을 수도 있다. 본문 크기와 후속 수가 큰 앱은 그만큼 `reserve`를 늘려 둔다.

## 재시작

장부는 프로세스와 함께 사라진다. 새 엔진은 새 서버 ID와 빈 큐로 시작하고 디스크에서 읽는 상태가 없다.

1. 생산자 SDK는 `Welcome`의 서버 ID가 바뀐 것을 보고 확인받지 못한 호출에 새 번호를 매겨 다시 보낸다. 이미 확인받은 작업은 다시 보내지 않고 `Producer::losses()`로 재시작을 알린다.
2. 워커 SDK는 실행 중인 핸들러를 그대로 둔다. 나중에 보낸 완료는 새 서버에 대응하는 착수가 없어 `stale`로 집계되고, 함께 보낸 후속도 적용되지 않는다.
3. 관찰자 SDK는 다시 구독하고 `Observed::Gap`을 낸다.

[재시작 시험](../crates/ruvent/tests/runtime/lifetime.rs)과 [TCP 재시작 시험](../crates/ruvent-server/tests/remote.rs)이 이 동작을 확인한다. 엔벨롭 배치는 [구조 문서](architecture.md)에 있다.

## SDK에서 서버 하나가 멈췄을 때

생산자, 워커, 관찰자는 서버별 [Outbox](../crates/ruvent-client/src/link/outbox.rs)에 호출을 넣고 바로 다음 일을 한다. 실제 송신은 연결마다 따로 도는 태스크가 맡는다. 한 서버의 소켓이 막히면 그 서버의 `emit_now`만 기다리고 다른 서버의 실행은 이어진다. 접속은 받지만 응답하지 않는 서버는 `remote::Options::handshake`(기본 10초)에 끊고 백오프 뒤 다시 시도한다.

## 그래프에서 앱이 저장할 상태

`ruvent-graph`의 이벤트는 앱 저장소에 있는 run과 작업을 가리킨다. 앱은 입력, 계획, 실행 상태와 결과를 보관한다. 새 입력을 접수할 때는 run 갱신과 발행할 참조를 앱 저장소에 함께 확정한 뒤 서버에 보낸다. 작업 처리에서는 앱의 상태 전이와 후속 목록을 저장하고 원래 착수용 이벤트를 완료한다. 서버는 그 완료와 후속 등록을 같은 단계에서 적용한다.

앱 저장 직후 워커가 끊기면 다시 배달된 워커가 저장한 영수증에서 후속 참조를 찾아 이어간다. DB에 저장하기 전에 외부 일을 끝낸 경우는 외부 시스템이 같은 실행 ID로 중복을 판정해야 한다. [그래프의 계획, 실행, 저장 API](../crates/ruvent-graph/README.md)
