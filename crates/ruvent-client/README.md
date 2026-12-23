# ruvent-client

이벤트 서버의 클라이언트 SDK(계획 2.9). 서버가 부하를 클라이언트로 넘기는 설계이므로, 클라이언트가 지켜야 할
규칙(재접속, 미확인 버퍼, 서버 선택, 착수, lease, 종료)을 여기서 구현한다. 요청–응답 헬퍼는 없다(계획 v4.8, v4.9):
묻는 쪽이 요청마다 채널(`Channel::new()`, UUIDv7)을 정해 `Observer`(또는 프록시 골조)로 구독하고, 그 채널에 요청을 `Producer`로 등록한다.
워커는 `Service::typed().on(타입, …)`으로 어느 채널이든 그 타입의 요청을 받고, `Context::channel()`로 같은 채널에
`Context::emit_now`(조각)와 `Context::emit_dispatch`(완료와 한 스텝의 결과)를 낸다. 타입은 u16이고 번호는 프로젝트가 정한다.

| 모듈 | 하는 일 |
| --- | --- |
| `servers` | 서버 목록 공급자 `ServerList`(현재 목록 + 변경 알림). 정적·교체 가능한 구현 `Servers` |
| `link` | 연결 하나를 여는 `Connector`. `Tcp`(wire v7), `Local`(프로세스 안 엔진, 이름 → `Engine`, 재기동 때 교체) |
| `line` | 서버 하나 × 역할 하나: 지수 백오프 + full jitter(S20) 재접속, `Bye` 사유표, `Welcome`의 server_id 변화(재기동) 감지 |
| `buffer` | 번호 붙은 연결의 미확인 버퍼: 누적 `Committed`로 비우기, `resume` 재개, 기록을 잃은 서버의 다시 번호 매기기 |
| `producer` | `Producer`: 선택기(`Selector`, 기본 `LeastUnacked`. `Choice`에 채널과 타입), 바이트 상한(S8, 가득이면 `send`가 기다림), `draining`, 재시도 예산(S9). 서버의 재시작과 메모리 부족은 `losses()`로 알림 |
| `worker` | `Worker`: 서비스(`Service::new(채널)`, `Service::typed()`)별 슬롯 P, 서버별 대기 신호와 후보 조회, 이벤트별 착수, 자동 연장, 실행 한도, 핸들러의 세 끝(`Retry`), 실행 중 방출, 종료 절차 |
| `observer` | `Observer`: 서버마다 관찰 연결, 연결마다 구독(채널 하나 단위) 재발행, 원 엔벨롭 수신, `Stats`·`Drain` |
| `remote` | 전송층: `connect`/`open`(코어 `Client`), `open_raw`(SDK가 쓰는 날 연결). 모든 소켓에 keepalive(S13) |

## 시작

```rust,ignore
let tcp = Arc::new(ruvent_client::link::Tcp::new(token));
let servers = ruvent_client::servers::Servers::new(["10.0.0.1:7400", "10.0.0.2:7400"]);
let producer = Producer::start(tcp.clone(), &servers, ProducerConfig::default());
const CALL: u16 = 1;
let worker = Worker::builder(tcp.clone(), &servers).service(Service::typed().on(CALL, handler)).start();
let (observer, stream) = Observer::start(tcp, &servers, ObserverConfig::default());
```

TCP 워커는 `WORK_PULL`을 요구한다. 서버와 SDK의 와이어 버전이 다르면 연결이 거절되므로 함께 교체한다. 대기 신호와 후보 조회만으로는 lease가 시작되지 않는다. 슬롯이 있는 워커가 고른 이벤트에 착수가 성공해야 핸들러를 호출한다.

같은 코드를 `link::Local`로 바꾸면 프로세스 안 엔진에 붙는다(시험과 내장 사용).

`worker.admission()`으로 서비스·서버별 조회 여부, 후보 수, 착수 응답 대기 수, 실행 수와 예약 바이트를 읽는다. 서비스가 거절되면 같은 항목의 `refused`에서 권한이나 등록 조건 오류를 확인한다. 실행 자리 수는 서비스가 연결한 모든 서버에 걸쳐 적용한다. `Service::window_bytes`는 서버별 본문 바이트 한도이고, 실행 중인 작업이 없는 서버에서는 한도를 넘는 작업도 한 건 처리한다. 기존 `windows()`의 창 크기는 0이다.

준비된 서버가 여러 개면 기본 SDK는 차례로 후보를 고른다. 서버별로 정해 둔 자리 수는 없다. 앱에 별도의 선택 기준이 있으면 작업 연결에서 `candidates`로 목록을 읽고 고른 항목에만 `claim_candidate`를 호출한다. [작업 연결 예제](../ruvent/README.md#최소-사용)

## 서버가 잃은 작업

서버는 재시작하면 모든 작업을 잊고, 메모리가 부족하면 새 착수용 등록을 받지 않는다. 두 경우 모두 `send`는 실패하지 않는다. 앱은 `Producer::losses()`가 돌려주는 `watch::Receiver<Losses>`에서 서버별 횟수를 보고, 자기 기록에 남은 작업을 다시 등록한다. [기록과 재등록 순서](../../docs/proxy-worker.md#작업을-잃지-않으려면)

## 재시도 한도는 핸들러가 정한다

서버는 실패 횟수를 세기만 한다(계획 9.15). `Context::failures()`를 보고 그만둘 때는 `Ok(())`로 완료한다(필요하면 실패 후속을 함께 낸다).
그러지 않으면 이벤트는 `Retry`마다 다시 배정된다.

## 설정값(계획 8장, 모두 필드와 기본값)

| 값 | 기본 | 위치 |
| --- | --- | --- |
| 재접속 백오프 초기·상한(S20, `draining` 뒤에도 같다) | 50 ms · 1초 | `line::backoff::Reconnect` |
| 미확인 버퍼 상한(S8) | 연결당 64 MiB | `ProducerConfig::unacked_bytes`, `WorkerConfig::unacked_bytes` |
| 재시도 예산(S9) | 정상 요청의 10% | `ProducerConfig::retry_ratio` |
| lease · 실행 한도(B7) | 30초 · 30초(실행기 1시간) | `Service::lease`, `Service::run_limit`, `Service::executor` |
| 종료 유예 | 30초 | `WorkerConfig::shutdown_grace` |
| 핸드셰이크 기한 | 10초 | `remote::Options::handshake` |
| keepalive(S13) | 15초 · 5초 · 3회, `TCP_USER_TIMEOUT` 30초 | `remote::Keepalive` |

## 타이머

다섯 곳뿐이고 모두 일회성이다(가장 이른 기한에만 깬다): 핸드셰이크 기한(`remote`), 재접속 백오프(`line`), 자동 연장(`worker/extend.rs`),
종료 유예(`worker/shutdown.rs`), 실행 한도(`worker/run.rs`). 요청의 기다림은 묻는 쪽이 끊는다. 정적 시험
`nothing_polls_and_every_timer_is_declared`가 지킨다.

TCP만 쓰는 앱은 Cargo.toml에서 `ruvent-client` 의존성에 `default-features = false`를 지정하면 엔진을 빌드하지 않는다. 프로세스 안에서 `Local`로 엔진에 연결할 때는 기본 기능인 `local`을 켠다.
