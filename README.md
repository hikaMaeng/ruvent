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
| 장애가 났을 때 | 저널을 쓴 서버는 디스크에 확정한 상태를 복구. 상황에 따라 같은 작업을 재실행 | 연결이 끊긴 동안의 발송은 유실 |
| 용도 | API 호출, 계산, 다음 단계 작업 | 스트리밍 조각, 결과, 알림 |

서버 한 대에는 장부 하나가 있다. 장부는 착수 상태와 실패 횟수를 관리하고, 워커는 재시도 횟수와 실패 처리 방식을 정한다.
HTTP나 WebSocket으로 요청을 받는 앱은 프록시에 인증, 요청 기한, 응답 규칙을 둔다.
[이벤트 수명과 앱의 책임](docs/overview.md)에서 lease 만료, 중복 실행, 결과 유실을 다룬다.

## 로컬에서 실행

Rust 1.89 이상이 필요하다. 저장소 루트에서 예제 설정으로 TCP 서버를 띄운다.

```sh
cargo run --locked --release -p ruvent-server -- crates/ruvent-server/server.example.json
```

서버는 `127.0.0.1:7400`에서 ruvent 바이너리 프로토콜을 받는다. 예제는 실행 디렉터리 아래 `data/journal`과 `data/snapshots`를 쓴다.
워커와 요청 코드를 함께 돌려 보려면 [실행 예제](docs/usage.md#첫-요청을-끝까지-실행하기)를 사용한다.

## 문서

| 읽으려는 내용 | 문서 |
| --- | --- |
| 작업과 발송의 차이, 요청·응답, 실패와 재실행 | [개요](docs/overview.md) |
| 첫 요청 실행, TCP 배치, 처리기와 프록시 작성 | [사용법](docs/usage.md) |
| 요청 한도, 중복 실행, 재시도 종료, 워커 증설 | [프록시와 워커 구현 지침](docs/proxy-worker.md) |
| 연결 역할과 메서드, 구독 확인, 커밋과 오류 | [API 계약](docs/api.md) |
| 엔진과 크레이트의 경계, 엔벨롭과 저널 형식 | [구조](docs/architecture.md) |
| 착수 경쟁, 본문 읽기, 파일 복구를 코드에서 따라가는 법 | [내부 동작](docs/internals.md) |
| 단일 서버, 저장, 순서, 접근 권한의 제약 | [제약과 대가](docs/constraints.md) |
| 확인 명령과 요구사항별 테스트 | [테스트](docs/testing.md) |
| 설계 배경과 이전 결정 | [출발점](docs/origin.md) · [제안서](docs/proposals/) · [소개 덱](docs/intro/README.md) |

워크스페이스 검증 명령은 `cargo xtask verify`다. 단계별 명령은 [테스트 문서](docs/testing.md)에 있다.

## 크레이트

| 크레이트 | 맡은 일 |
| --- | --- |
| [ruvent-contract](crates/ruvent-contract/README.md) | 엔벨롭, 엔진 호출·응답 타입과 `Methods` |
| [ruvent](crates/ruvent/README.md) | 장부, 저널, 운영 스냅샷, 내장 연결 |
| [ruvent-protocol](crates/ruvent-protocol/README.md) | TCP wire v6의 레코드 형식과 코덱 |
| [ruvent-server](crates/ruvent-server/README.md) | TCP 서버, 자격 설정, 수신과 종료 |
| [ruvent-client](crates/ruvent-client/README.md) | 생산자, 관찰자, 워커 SDK와 연결 관리 |
| [ruvent-proxy](crates/ruvent-proxy/README.md) | 상위 구독을 여러 구성원에 나눠 주는 팬아웃 |
| [ruvent-graph](crates/ruvent-graph/README.md) | 입력 합류, 본체, 출력 게이트를 ruvent 작업으로 실행. 앱이 계획과 실행 상태 저장소를 제공 |
| [xtask](docs/testing.md#실행) | 워크스페이스 검증 명령 |

## 응용 사례

[apibondrust](https://github.com/hikaMaeng/apibondrust)는 LLM 요청을 받는 HTTP 게이트웨이와 추론 서버를 호출하는 워커를 분리한다.
[ruvent-chat](https://github.com/hikaMaeng/ruvent-chat)은 방 명령을 착수용 이벤트로 처리하고 메시지를 방 채널로 발송하는 터미널 채팅 앱이다.
두 앱은 `../ruvent`를 의존성으로 참조한다. [프로세스 배치와 당시 측정 기록](docs/overview.md#응용-사례)은 개요에 있다.
