# ruvent

Rust로 만든 이벤트 서버와 워커 SDK. 처리할 작업은 워커 한 곳에 배정하고, 결과나 진행 상황은 구독 중인 연결에 보낸다.

## 요청 한 건이 처리되는 순서

1. 프록시가 요청용 채널(UUIDv7)을 만들고 구독한다. 서버가 구독을 확인하면 같은 채널에 착수용 이벤트를 등록한다.
2. 워커는 자신이 처리할 타입의 후보를 조회해 한 건씩 착수를 요청한다. 같은 후보에 여러 워커가 착수를 요청하면 서버가 한 워커의 착수만 기록하고 본문을 보낸다.
3. 워커는 처리 중인 조각을 같은 채널에 발송한다. 최종 결과와 다음 단계 작업을 낼 때는 완료 요청에 함께 싣는다. 서버가 완료를 적용할 때 원래 작업을 지우고 후속을 등록한다.
4. 프록시는 결과 타입이나 종료 표시를 보고 클라이언트 응답을 끝낸다. 채널과 타입 번호는 앱이 정한다. 서버는 본문을 바이트로 다룬다.

| | 착수용 이벤트 | 발송 이벤트 |
| --- | --- | --- |
| 전달 | 착수에 성공한 워커 한 곳 | 발송 시점의 채널 구독 연결 |
| 처리 후 | 완료가 적용되면 큐에서 제거 | 전달 처리 후 폐기 |
| 서버가 재시작하면 | 대기와 착수 기록이 모두 사라짐. 다시 보낼지는 앱의 기록으로 판단 | 연결이 끊긴 동안의 발송은 유실 |
| 용도 | API 호출, 계산, 다음 단계 작업 | 스트리밍 조각, 결과, 알림 |

서버 한 대에는 장부 하나가 메모리에 있다. 디스크에 기록하지 않으므로 서버가 내려가면 맡고 있던 작업을 잊는다. 잃으면 안 되는 작업의 기록과 중복 방지는 프록시와 워커가 맡는다.
 장부는 착수 상태와 실패 횟수를 관리하고, 워커는 재시도 횟수와 실패 처리 방식을 정한다.
HTTP나 WebSocket으로 요청을 받는 앱은 프록시에 인증, 요청 기한, 응답 규칙을 둔다.
[이벤트 수명과 앱의 책임](docs/overview.md)에서 lease 만료, 중복 실행, 결과 유실을 다룬다.

## 로컬에서 실행

Rust 1.89 이상이 필요하다. 저장소 루트에서 예제 설정으로 TCP 서버를 띄운다.

```sh
cargo run --locked --release -p ruvent-server -- crates/ruvent-server/server.example.json
```

서버는 `127.0.0.1:7400`에서 ruvent 바이너리 프로토콜을 받는다. 예제는 운영 스냅샷을 실행 디렉터리 아래 `data/snapshots`에 쓴다.
워커와 요청 코드를 함께 돌려 보려면 [실행 예제](docs/usage.md#첫-요청을-끝까지-실행하기)를 사용한다.

## 앱에서 릴리스 사용하기

이 문서는 저널을 제거한 현재 소스를 설명한다. 마지막 릴리스인 v0.2.1에는 저널이 있고 프로토콜도 wire v6이므로 현재 소스(wire v7)의 서버나 SDK와 섞어 쓸 수 없다. [바뀐 점과 업그레이드 절차](docs/proposals/remove-journal.md)

TCP로 서버에 접속하는 앱은 `Cargo.toml`의 `[dependencies]`에 클라이언트와 계약 타입을 추가한다. 다음 예제는 [v0.2.1](https://github.com/hikaMaeng/ruvent/releases/tag/v0.2.1)로 두 크레이트의 버전을 고정한다.

```toml
ruvent-client = { git = "https://github.com/hikaMaeng/ruvent.git", tag = "v0.2.1", version = "=0.2.1", default-features = false }
ruvent-contract = { git = "https://github.com/hikaMaeng/ruvent.git", tag = "v0.2.1", version = "=0.2.1" }
```

앱에서 `cargo build`를 실행한 뒤 `Cargo.lock`을 함께 커밋한다. 배포할 때는 `cargo build --locked`로 같은 커밋을 사용한다. 별도 서버가 필요하면 같은 태그에서 설치한다.

```sh
cargo install --git https://github.com/hikaMaeng/ruvent.git --tag v0.2.1 --locked ruvent-server
```

## 문서

| 읽으려는 내용 | 문서 |
| --- | --- |
| 작업과 발송의 차이, 요청·응답, 실패와 재실행 | [개요](docs/overview.md) |
| 첫 요청 실행, TCP 배치, 처리기와 프록시 작성 | [사용법](docs/usage.md) |
| 요청 한도, 중복 실행, 재시도 종료, 워커 증설 | [프록시와 워커 구현 지침](docs/proxy-worker.md) |
| 연결 역할과 메서드, 구독 확인, 커밋과 오류 | [API 계약](docs/api.md) |
| 엔진과 크레이트의 경계, 엔벨롭과 와이어 | [구조](docs/architecture.md) |
| 착수 경쟁, 완료, 메모리 한도를 코드에서 따라가는 법 | [내부 동작](docs/internals.md) |
| 단일 서버, 저장, 순서, 접근 권한의 제약 | [제약과 대가](docs/constraints.md) |
| 확인 명령과 요구사항별 테스트 | [테스트](docs/testing.md) |
| 설계 배경과 이전 결정 | [출발점](docs/origin.md) · [제안서](docs/proposals/) · [소개 덱](docs/intro/README.md) |

워크스페이스 검증 명령은 `cargo xtask verify`다. 단계별 명령은 [테스트 문서](docs/testing.md)에 있다.

## 크레이트

| 크레이트 | 맡은 일 |
| --- | --- |
| [ruvent-contract](crates/ruvent-contract/README.md) | 엔벨롭, 엔진 호출·응답 타입과 `Methods` |
| [ruvent](crates/ruvent/README.md) | 장부, 운영 스냅샷, 내장 연결 |
| [ruvent-protocol](crates/ruvent-protocol/README.md) | TCP wire v7의 레코드 형식과 코덱 |
| [ruvent-server](crates/ruvent-server/README.md) | TCP 서버, 자격 설정, 수신과 종료 |
| [ruvent-client](crates/ruvent-client/README.md) | 생산자, 관찰자, 워커 SDK와 연결 관리 |
| [ruvent-proxy](crates/ruvent-proxy/README.md) | 상위 구독을 여러 구성원에 나눠 주는 팬아웃 |
| [ruvent-graph](crates/ruvent-graph/README.md) | 입력 합류, 본체, 출력 게이트를 ruvent 작업으로 실행. 앱이 계획과 실행 상태 저장소를 제공 |
| [xtask](docs/testing.md#실행) | 워크스페이스 검증 명령 |

## 응용 사례

[apibondrust](https://github.com/hikaMaeng/apibondrust)는 LLM 요청을 받는 HTTP 게이트웨이와 추론 서버를 호출하는 워커를 분리한다.
[ruvent-chat](https://github.com/hikaMaeng/ruvent-chat)은 방 명령을 착수용 이벤트로 처리하고 메시지를 방 채널로 발송하는 터미널 채팅 앱이다.

Apibond는 Git 태그로 Ruvent를 가져온다. ruvent-chat은 두 저장소를 같은 디렉터리 아래에 두고 빌드한다. [응용 사례](docs/overview.md#응용-사례)에 앱별 의존성 설정과 당시 측정 결과를 정리했다.
