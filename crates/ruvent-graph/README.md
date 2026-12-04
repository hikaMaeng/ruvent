Ruvent 작업 이벤트에서 입력 합류, 본체, 출력 게이트를 실행하는 라이브러리.

| 목적 | 문서 |
| --- | --- |
| 역할과 변경 배경 | [그래프 구조](../../docs/graph-architecture.md) · [노드 일반화 계획](../../docs/proposals/workflow-node-generalization.md) |
| API와 실행 형식 | [노드 설정](#노드-설정) · [외부 호출](#외부-호출) |
| 저장과 호환 | [저장 계약](#저장-계약) |
| 시험 | [검증](#검증) |

## 노드 설정

`Plan`에 프로젝트, 계획 판본, 진입 노드, 노드가 보낼 수 있는 목적지와 run 기동 예산을 적는다. `Run::new`는 계획 사본을 고정한다. 진행 중인 run에 새 정의를 적용하려면 기존 구현 ID도 보존해야 한다.

- **입력.** 같은 `Run`에 동일한 노드·`group`으로 `register_input`을 호출한다. 입력마다 안정적인 생산자 ID를 사용한다. 동일한 ID와 자료를 다시 보내면 기존 이벤트를 돌려준다. 같은 ID에 다른 자료를 넣으면 `Conflict`다.
- **합류.** `Binding::all_of(InputPolicy)`에서 필수 종류별 수량, `max_pending`, `wait_ms`를 지정한다. 커스텀 게이트는 `with_input_policy`를 쓴다. 수신함 상한은 미소비 입력과 이미 등록된 미수락 입력을 센다. 아직 필요한 종류의 자리를 예약한다. `wait_ms`를 쓰면 첫 대기 전이가 절대 마감 시각과 예약 이벤트를 함께 기록한다. 마감 뒤에는 같은 수신함의 새 입력을 거절한다.
- **본체와 게이트.** `Registry`에 Rust 입력 게이트, 본체, 출력 게이트, 효과 처리기를 넣는다. 기존 `Executor` 구현도 지원한다. `output_with_inputs`는 본체가 선택한 인자와 결과를 모두 받는다. `GatePlan::handlers`는 같은 결과를 받는 이름 있는 출력 게이트를 등록한다.
- **출력.** `Output::Actions`는 `Deliver`, `TryDeliver`, `Effect`를 한 목록에 담는다. `Deliver`는 대상 노드 입력이다. 허용 목록에는 자기 노드도 넣을 수 있다. 필수 전달은 묶음 단위로 검증한다. `TryDeliver`가 한도 때문에 거절되면 아이디와 사유를 `Run::rejected_optional`에서 조회한다. `Effect`는 계획에 이름으로 등록한 실행기에서 별도 작업으로 실행한다. 기존 `Emit`과 `Stop`도 유효하다.

## 외부 호출

각 역할의 `Binding::with_execution`은 프로세스·HTTP·TCP 방식을 지정한다. JSON 요청에는 `version`, `role`, `event`, `config`, `data`가 있다. `event.id`는 재시도해도 동일하다. 역할별 `data`는 입력 게이트의 `inbox`, 본체의 `activation`과 `inputs`, 출력 게이트의 `activation`·`inputs`·`result`, 효과의 `context`와 `value`다.

| 방식 | 입출력 |
| --- | --- |
| 프로세스 | 프로그램과 인자를 직접 실행. stdin EOF까지 JSON 한 개를 읽고 stdout에 JSON 한 개를 쓴다. Python과 Node.js도 같은 계약을 쓴다. |
| HTTP | JSON POST. `Idempotency-Key`에 이벤트 ID를 보낸다. 2xx JSON을 읽고 204는 `null`로 바꾼다. |
| TCP | 요청과 응답 각각에서 4바이트 big-endian 길이 뒤에 JSON 본문을 보낸다. |

입력 게이트는 `{"decision":"wait","state":null}` 또는 `{"decision":"fire","key":"join","take":["입력 이벤트 ID"],"read":[],"state":null}`을 반환한다. 재검사가 필요하면 `fire_and_recheck`를 사용한다. 본체는 JSON 값을 그대로 반환한다. 효과의 정상 응답은 유효한 JSON 값이다.

게이트가 다음 노드에 값을 넘기면서 웹훅을 등록하는 응답은 다음과 같다.

```json
{
  "decision": "actions",
  "value": [
    {"action": "deliver", "delivery": {"to": "next", "kind": "answer", "group": "request-1", "value": {"ok": true}}},
    {"action": "effect", "name": "webhook", "value": {"ok": true}}
  ]
}
```

`Execution`에서 시간과 요청·응답 크기를 제한한다. 어댑터의 시간 제한은 워커 실행 한도보다 짧게 설정한다. 프로세스 취소 시 직접 실행한 자식을 종료한다. 외부 쓰기가 성공한 뒤 응답을 잃을 수 있으므로 쓰기를 받는 시스템에서 이벤트 ID로 중복을 제어한다.

## 실행 작업과 결과 이벤트

새 run에서는 그래프 전이 워커가 본체, 사용자 정의 입력·출력 게이트, 효과의 실행 요청을 후속 작업으로 남기고 슬롯을 반환한다. Ruvent 원장은 부모 작업을 완료할 때 실행 요청을 한 번에 등록한다. 라이브러리의 기본 all-of 입력 판정은 전이 워커에서 바로 계산한다.

TCP의 `Transport::services`가 그래프 전이용 3개 서비스와 실행용 4개 서비스를 설치한다. 본체, 입력 게이트, 출력 게이트, 효과에는 각각 별도 슬롯과 Rust 실행 스레드 풀이 있다. 느린 실행 동안 임대를 유지하는 작업은 실행 서비스의 요청이다. 실행 서비스는 결과를 저장하고 결과 이벤트를 등록한다. 전이 워커는 그 결과로 상태를 갱신하거나 다음 작업을 만든다. 실행 결과를 저장한 뒤 재배달되면 완료 기록에서 같은 후속 이벤트 ID를 복원한다. 이미 시작한 외부 쓰기의 중복 제거는 외부 시스템이 실행 ID로 처리한다.

수신함이 바뀌어 사용자 입력 게이트 결과가 오래되면 최신 상태에서 다시 실행할 작업을 낸다. 그 사이 도착한 입력은 한 번만 적재한다. 실행 중인 Rust 동기 함수는 취소 신호를 받아도 즉시 멈추지 않는다. 실행 스레드는 함수가 반환된 뒤 풀로 돌아온다.

## 저장 계약

1. 앱은 진입 이벤트와 `Run`을 함께 저장하고 `Transport::send_committed`로 발행한다. 같은 run에 인자를 더 보낼 때도 run 상태와 발행할 이벤트를 같은 저장 트랜잭션에 둔다.
2. 워커는 `accept_delivery`를 저장한 뒤 `prepare`한다. 실행 서비스에서 `Work::evaluate`로 사용자 코드를 부르는 동안에는 쓰기 잠금을 해제한다.
3. 최신 run을 쓰기 잠금으로 읽고 `commit` 또는 `commit_at`을 호출한다. `Transport::validate_followups`를 통과한 상태와 후속 목록을 함께 저장한다. `Stale`이면 최신 상태를 기준으로 다시 판정한다.
4. 영수증이 있는 작업은 확정하지 못한 후속만 다시 발행한다. ruvent의 `Complete`가 부모 완료와 자식 등록을 원장에서 묶는다. 앱의 복구 루프는 `Run::ready`를 읽어 아직 등록되지 않은 작업을 보낸다. 예약 이벤트의 남은 시간은 절대 시각에서 계산한다. 원장이나 워커가 중단됐다가 돌아오면 만료 처리가 실제 마감보다 늦어질 수 있다.

`Stop`으로 정상 종료한 다음에도 이미 시작한 다중 게이트와 확정된 효과를 처리한다. 앱은 `Run::drains_finalizers`가 참인 run의 claim·임대 갱신·복구를 계속 허용한다. 효과나 다중 게이트의 영구 실패는 `fail_finalizer`에 저장한다. `Run::finish`로 강제 마감한 run에는 이 배출 규칙을 적용하지 않는다.

새 v4 run은 본체 결과를 Result 작업 한 곳에 저장한다. 게이트마다 Result ID를 보존하고 실행할 때 같은 값을 읽는다. 직렬화한 run에서 노드의 확정 본체 결과를 읽는 앱은 `Run::snapshot_body_result`를 쓴다.

스냅샷 쓰기 판본은 `Run::snapshot_version`으로 고른다. v1·v2·v3에서 시작한 run은 원래 형식과 실행 경로를 유지한다. v4 입력을 접수하기 전에 채널의 워커를 새 버전으로 교체한다. 사용자 지정 이벤트 타입은 실행용 타입과 데드레터 타입까지 서로 달라야 한다.

## 검증

`cargo test --locked -p ruvent-graph`가 상태와 전송 계약을 검사한다. [기존 그래프 동작](tests/runtime.rs) · [전송과 영수증](tests/transport.rs) · [입력 대기·다중 게이트·외부 어댑터](tests/workflow.rs)
