# API 계약

같은 `Methods`를 프로세스 안에서는 `ruvent::connect`, TCP에서는 `ruvent_client::remote::connect`로 호출한다. 서비스 코드는 일반적으로 재접속과 미확인 작업을 관리하는 SDK의 `Producer`, `Worker`, `Observer`를 사용한다.

## 연결 역할과 권한

TCP 연결은 `Hello`에서 역할과 자격 토큰을 보낸다. 서버가 `Welcome`을 반환한 뒤 호출한다. 연결 역할이 허용하는 동작과 자격의 메서드 권한이 둘 다 맞아야 한다. 권한은 메서드 단위이며 채널과 타입에 붙지 않는다.

| 설정의 메서드 이름 | 역할 | 호출 |
| --- | --- | --- |
| `register_claimable` | 생산 | 착수용 `Register`. 작업 연결에서 이 권한을 쓰는 경우는 `Complete`에 착수용 후속을 실을 때 |
| `register_dispatch` | 생산 · 작업 | 발송 `Register` 또는 `Complete`의 발송 후속 |
| `claim` | 작업 | `Join`, `Candidates`, `ClaimCandidate`, 기존 `Window`와 `Claim` |
| `complete` | 작업 | `Complete`, `Extend`, `Release` |
| `delete` | 생산 | 대기 또는 지연 중인 등록 건에 `Delete` |
| `subscribe` | 관찰 | 채널을 구독하고 대기 목록 한 페이지를 받는 `Subscribe` |
| `unsubscribe` | 관찰 | `Unsubscribe` |
| `operate` | 관찰 | `Stats`, `Drain` |

`Complete`에 후속을 실으면 서버는 후속 종류마다 등록 권한도 검사한다. 예를 들어 결과 발송과 다음 작업을 함께 내는 워커에는 `claim`, `complete`, `register_dispatch`, `register_claimable`이 필요하다.

## 보내기와 응답

| 호출 또는 알림 | 해석 |
| --- | --- |
| `Producer::send`의 `Sent` | SDK가 서버를 골라 생산 순번을 부여하고 전송을 맡음 |
| `Producer::send_committed` | 지정한 순번까지 누적 확인을 기다림 |
| `Producer::flush` | 모든 생산 연결의 미확인 버퍼가 비기를 기다림 |
| `Committed { seq }` | 해당 순번까지의 생산 호출을 서버가 메모리의 장부에 반영했음. 재시작 뒤까지 남는다는 뜻은 없음 |
| `Refused` | 후보 조회·착수처럼 응답이 있는 호출의 거절 |
| `Producer::losses` | 서버별 재시작 횟수와 메모리 부족 알림 횟수. 앱이 무엇을 다시 보낼지 정할 때 사용 |
| `Fault` | 한 건씩 응답하지 않는 호출 등의 오류 알림. 서버는 같은 연결에서 종류별로 첫 알림만 보냄 |
| `Bye` | 연결 종료 사유. 연결 단절이나 재접속 시에는 구독 공백을 앱이 처리 |

서버가 등록을 적용하지 않아도 순번은 진행될 수 있다. 누적 확인에는 개별 호출의 오류나 워커 처리 결과가 실리지 않는다. 명시 ID로 착수용 이벤트를 다시 보낼 때는 채널, 타입, 본문을 그대로 유지한다. 활성 작업의 ID가 같을 때 서버가 대조하는 값은 본문 지문이다. 재시도 범위는 [생산자 SDK 문서](../crates/ruvent-client/README.md)에 있다.

삭제는 결과를 받을 채널을 먼저 구독한 뒤 요청한다. 결과 이벤트는 타입 0이고 본문에 삭제 대상 ID와 결과 코드가 들어 있다. 작업 키를 함께 보내면 ID가 재사용됐을 때 다른 등록 건을 지우는 일을 막는다. 이미 착수한 작업에는 삭제 실패가 돌아온다. [삭제 결과 형식](../crates/ruvent-contract/src/ops/mod.rs)

## 서버가 잃는 것과 받지 않는 것

장부에 적용한 변경은 바로 다른 연결에 보인다. 서버는 변경을 디스크에 쓰지 않는다. 다음 두 경우에는 `Committed`를 받은 작업도 서버에 없다.

| 경우 | 서버의 동작 | 앱이 아는 방법 |
| --- | --- | --- |
| 서버 재시작 | 대기 작업, 착수, 생산자 순번을 모두 잊고 새 서버 ID로 시작. 이전 착수의 완료 보고는 `stale`로 집계 | `Producer::losses()`의 `restarted`가 그 서버에서 증가. SDK는 확인받지 못한 호출만 새 번호로 다시 보냄 |
| 메모리 예산 초과 | 착수용 등록을 받지 않고 순번만 진행. 연결마다 `Fault{Overloaded}`를 한 번 보내고 나머지는 `Stats`의 `counters.overloaded`로 집계 | `Producer::losses()`의 `overloaded`가 증가. 등록 건마다 응답하지는 않음 |

메모리 예산은 `memory.limit`에서 `memory.reserve`를 뺀 값이다. 예산을 넘은 동안에도 착수, 완료와 그 후속, 발송은 계속 처리한다. 사용량이 `high_watermark` 아래로 내려간 뒤 다시 예산을 넘으면 새로 알린다.

잃으면 안 되는 작업은 등록하기 전에 앱 저장소에 기록하고 결과가 오면 지운다. `losses()`가 바뀌거나 앱이 정한 기한이 지나면 남은 기록을 같은 업무 키로 다시 등록한다. 이미 실행된 작업이 섞일 수 있으므로 워커는 업무 키로 중복을 거른다.

## 후보 조회와 착수의 응답

1. 워커는 `Join`에 워커 UUID, 채널·타입 조건과 lease를 싣는다. `Join` 응답의 요청 번호가 그 연결의 참여 번호다. 채널을 생략하면 착수용 타입을 하나 이상 적어야 한다.
2. 워커는 참여 직후 또는 `Pending` 신호를 받고 `Candidates`를 조회한다. 결과는 이벤트 식별자, 작업 키, 본문 크기 등의 메타데이터다. 다음 페이지는 마지막 `WorkKey`를 `after`에 넣어 읽는다.
3. `ClaimCandidate`에는 참여 번호, 이벤트 ID, 작업 키를 넣는다. 이미 착수한 후보는 `AlreadyClaimed`, 대상이 사라졌거나 현재 등록 건과 작업 키가 다르면 `Missing` 응답이 온다. 성공한 응답에만 본문과 lease 정보가 들어 있다.
4. `Complete`는 워커 UUID를 대조하고, 후속의 개수와 권한, 형식, ID 충돌을 확인한 뒤 부모를 제거하고 후속을 등록한다. 후속의 기본 상한은 1,024개다. 등록 요청에서 `failures`, 작업 키, 착수 워커는 서버가 채운다.

`Complete` 호출이 전달됐더라도 현재 착수가 바뀌었으면 서버는 그 보고를 무시한다. 응답 채널의 종료 이벤트는 앱 정책을 반영한다. 성공 결과와 영구 실패 결과를 나눠야 하는 앱은 타입 또는 본문에 구분을 둔다.

## 구독이 효력을 갖는 시점

직접 `Methods::subscribe(channel, after)`를 호출하면 구독을 올리고 대기 중인 착수용 이벤트의 머리와 작업 키를 페이지로 받는다. `more`가 참이면 `Backlog::last()`를 다음 호출의 `after`로 쓴다. 발송 본문은 페이지에 포함되지 않는다. 새 발송은 `Incoming::Delivery`에 들어온다.

`Observer::subscribe`는 그때 연결된 서버의 구독 응답을 기다리고 나중에 연결되는 서버에도 구독을 올린다. 특정 서버에서 결과 수신이 준비됐는지는 그 서버의 `Observed::Subscribed { server, channel, ticket }`으로 확인한다. 관찰자는 구독을 처리할 때마다 ticket을 하나씩 올린다. 서버별 확인 ticket이 요청 당시의 ticket 이상이면 확인 뒤의 발송부터 새 구독의 범위다. `Observer::subscribe`의 반환값에는 ticket이 없으므로, 같은 채널을 공유하는 구성원마다 이 경계를 추적하려면 `ruvent-proxy`의 `Fanout`을 쓴다.

요청별 채널을 한 서버에서 쓰는 경우에는 [실행 예제](usage.md#첫-요청을-끝까지-실행하기)처럼 새 채널의 확인을 기다리면 된다. 서버가 여러 대이면 등록 대상 서버의 확인을 기다리고 그 서버에 요청을 보낸다. 또는 후보 서버 전부의 확인을 받고 생산자가 고르게 한다. 확인 뒤 연결이 끊기면 발송 구간에 공백이 생길 수 있으므로 `Observed::Gap`을 결과 처리에 포함한다.

[공개 호출과 응답 타입](../crates/ruvent-contract/src/methods.rs) · [TCP 레코드와 기능 협상](../crates/ruvent-protocol/src/lib.rs)
