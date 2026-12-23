# 사용법

운영에 넣을 때는 [프록시와 워커 구현 지침](proxy-worker.md)에서 요청 기한, 후속 크기, 재시도 종료 조건과 증설 기준을 확인한다.

## 첫 요청을 끝까지 실행하기

이 예제는 같은 프로세스에서 서버, 생산자, 워커, 관찰자를 실행한다. 요청 본문을 문자열로 받아 진행 조각과 최종 결과를 보낸다. TCP 포트와 데이터 디렉터리를 만들지 않는다.

이 예제는 로컬 소스에서 내장 엔진을 빌드하므로 `ruvent-client`의 기본 기능인 `local`을 켜 둔다. TCP로만 접속하는 앱은 [Git 의존성 설정](../README.md#앱에서-릴리스-사용하기)을 참고한다.

Rust 1.89 이상에서 `ruvent` 저장소와 나란히 `ruvent-demo` 디렉터리를 만들고 아래 두 파일을 둔다. 저장소의 `Cargo.lock`도 `ruvent-demo`에 복사하면 같은 의존성 판본에서 실행을 시작한다.

```toml
# ruvent-demo/Cargo.toml
[package]
name = "ruvent-demo"
version = "0.1.0"
edition = "2021"

[dependencies]
ruvent = { path = "../ruvent/crates/ruvent" }
ruvent-client = { path = "../ruvent/crates/ruvent-client" }
tokio = { version = "1", features = ["macros", "rt-multi-thread", "time"] }
```

```rust
// ruvent-demo/src/main.rs
use ruvent::{Channel, Engine, EngineConfig, Envelope};
use ruvent_client::link::Local;
use ruvent_client::observer::{Observed, Observer, ObserverConfig};
use ruvent_client::producer::{Producer, ProducerConfig};
use ruvent_client::servers::Servers;
use ruvent_client::worker::{Retry, Service, Worker};
use std::{sync::Arc, time::Duration};

const REQUEST: u16 = 10;
const CHUNK: u16 = 100;
const DONE: u16 = 101;

#[tokio::main]
async fn main() {
    let engine = Engine::start(EngineConfig::default()).await;
    let connector = Arc::new(Local::new());
    connector.insert("main", engine.clone());
    let servers = Servers::new(["main"]);

    let worker = Worker::builder(connector.clone(), &servers)
        .service(Service::typed().slots(1).on(REQUEST, |cx| async move {
            cx.emit_now(Envelope::dispatch(cx.channel(), CHUNK, "received"))
                .await
                .map_err(|_| Retry::later(Duration::from_secs(1)))?;
            cx.emit_dispatch(cx.channel(), DONE, cx.payload().clone());
            Ok(())
        }))
        .start();

    let producer = Producer::start(connector.clone(), &servers, ProducerConfig::default());
    let (observer, mut events) = Observer::start(connector, &servers, ObserverConfig::default());
    let channel = Channel::new();

    tokio::time::timeout(Duration::from_secs(5), async {
        observer.subscribe(channel).await.unwrap();
        // subscribe() can return before the initial connection is ready.
        loop {
            if matches!(events.recv().await.unwrap(),
                Observed::Subscribed { channel: ready, .. } if ready == channel)
            {
                break;
            }
        }

        producer
            .send_committed(Envelope::claimable(channel, REQUEST, "hello"))
            .await
            .unwrap();

        while let Some(observed) = events.recv().await {
            match observed {
                Observed::Delivery { event, .. } if event.channel == channel => {
                    println!("{} {}", event.event_type, String::from_utf8_lossy(&event.payload));
                    if event.event_type == DONE {
                        return;
                    }
                }
                Observed::Gap { .. } => panic!("observation connection lost"),
                _ => {}
            }
        }
        panic!("observation stream closed");
    })
    .await
    .expect("request timed out");

    observer.unsubscribe(channel).await.unwrap();
    worker.shutdown().await;
    engine.shutdown().await.unwrap();
}
```

`ruvent-demo`에서 `cargo run`을 실행하면 워커가 보낸 두 발송 이벤트를 순서대로 읽는다.

```text
100 received
101 hello
```

`Observed::Subscribed`를 기다리는 이유는 관찰자가 아직 연결되지 않은 상태에서도 `subscribe` 호출이 끝날 수 있기 때문이다. 연결이 선 뒤 같은 채널로 요청을 보내야 빠르게 끝난 작업의 결과도 받는다. 예제의 타임아웃은 요청 전체에 한 번 건다. 조각이 계속 들어와도 수신 기한은 늘어나지 않는다. 운영 코드에서는 종료 이벤트, 연결 단절, 기한 초과 각각을 앱의 응답으로 바꾼다.

엔진을 종료하면 처리하지 못한 이벤트도 사라진다. 재시작 뒤에도 필요한 작업은 [앱이 따로 기록한다](proxy-worker.md#작업을-잃지-않으려면).

## TCP 이벤트 서버

저장소 루트에서 서버를 실행한다.

```sh
cargo run --locked --release -p ruvent-server -- crates/ruvent-server/server.example.json
```

예제는 `127.0.0.1:7400`에 바인딩하고 운영 스냅샷을 상대 경로 `data/snapshots`에 쓴다. 예제로 접속할 때는 위 코드의 `Local` 초기화 대신 `Arc::new(Tcp::new("workers-secret-change-me"))`를 만들고 `Servers::new(["127.0.0.1:7400"])`을 넘긴다. import 경로는 `ruvent_client::link::Tcp`다. 내장 엔진을 만들고 종료하는 줄도 뺀다. 사용하지 않는 `Engine`, `EngineConfig` import를 지우고 다시 `cargo run`을 실행한다.

설정은 JSON 파일 하나다. `listen`과 비어 있지 않은 `credentials`가 필수다. 다음 표는 배포 전에 고르는 항목이다.

| 항목 | 설정할 때 확인할 내용 |
| --- | --- |
| `listen` | 수신 주소와 포트. 요청을 받는 HTTP 포트는 앱의 프록시가 따로 열어야 함 |
| `credentials` | 프로세스별 토큰과 메서드 목록. 예제 토큰은 배포용 값으로 교체하고 설정 파일의 읽기 권한을 제한 |
| `memory.limit` | 서버가 쓸 메모리 한도(바이트). 대기 작업의 본문까지 여기에 들어감. 생략하면 물리 메모리의 절반이며 이를 읽을 수 없는 OS에서는 8 GiB. 예산을 넘으면 새 착수용 등록을 받지 않음 |
| `connection.max_body` | TCP 본문 크기 상한. 이미 대기 중인 작업도 새 상한을 넘으면 해당 연결의 착수 대상에서 빠짐 |
| `snapshot` | 운영용 파일을 남길 타입과 경로. 서버는 이 파일을 다시 읽지 않음 |

[서버 설정 전체와 기본값](../crates/ruvent-server/README.md)

저널이 있던 버전의 설정 파일에서 `journal`, `durability`, `storage`, `server_id`를 지운다. 남아 있으면 서버가 오류를 내고 시작하지 않는다.

새 TCP 워커는 연결할 때 서버의 `Welcome`에서 `WORK_PULL` 지원을 확인한다. 서버와 SDK의 와이어 버전이 같아야 하므로 v0.2.1에서 0.3.0으로 올릴 때는 서버, 워커, 프록시를 함께 교체한다. 버전이 다른 상대에게 `Worker::refused()`가 `Version`을 돌려주면 서버를 교체한 뒤 워커를 다시 시작하거나 서버 목록에서 해당 주소를 뺐다가 넣는다.

Ctrl-C로 서버를 내리면 새 연결의 수신을 멈추고 기존 연결을 정리한다. 이때 남아 있던 작업은 사라진다. 운영 중 대기·착수 건수는 `Stats`로 조회하고 생산 연결을 먼저 정리할 때는 `Drain`을 호출한다. 워커의 `shutdown().await`는 새 착수를 멈추고 실행 중인 작업에 종료 유예를 준 뒤 남은 작업을 반환한다. [서버 문서의 종료 절차](../crates/ruvent-server/README.md)

## 처리기 작성

`Service::typed().on(TYPE, handler)`는 모든 채널에서 지정 타입을 처리한다. 특정 채널로 좁힐 때는 `Service::new(channel)`에 타입별 처리기를 붙인다. `Service::slots`는 서비스가 모든 서버에서 함께 쓰는 실행 자리 수다. SDK는 착수 응답을 기다리는 동안에도 자리를 예약한다. 여러 서버에 일이 몰리면 SDK가 남은 자리와 서버별 후보를 보고 다음 착수를 고른다.

| 처리기에서 할 일 | 호출과 결과 |
| --- | --- |
| 처리 중에 진행 조각을 보냄 | `cx.emit_now(Envelope::dispatch(...)).await`. 현재 작업 연결에서 바로 발송 |
| 최종 응답을 완료와 함께 보냄 | `cx.emit_dispatch(channel, kind, payload)`를 호출하고 `Ok(())` 반환 |
| 다음 단계 작업을 내놓음 | `cx.emit_claimable(channel, kind, payload)`를 호출하고 `Ok(())` 반환 |
| 하류 장애나 일시 중단 뒤 다시 시도 | `Err(Retry::later(delay))`로 반환. 실패 횟수 유지 |
| 이벤트 처리 실패 뒤 다시 시도 | `Err(Retry::failed(delay))`로 반환. 실패 횟수 증가 |
| 재시도 상한에 도달 | `cx.failures()`를 확인하고 앱의 실패 결과를 후속에 담은 뒤 `Ok(())`로 완료 |

기본 서비스의 lease와 최대 실행 시간은 각각 30초다. SDK는 lease의 절반마다 연장하되 최대 실행 시간을 넘으면 작업을 반환한다. 긴 작업은 `Service::executor(channel)`의 기본 실행 한도(1시간)를 쓰거나 `run_limit`을 정한다. 작업이 반환돼도 이미 끝난 외부 쓰기는 그대로 남는다. 외부 쓰기를 하는 처리기는 처음부터 업무 키나 멱등 키를 전달한다.

## 프록시에서 응답 받기

`ruvent-proxy`의 `Fanout`은 서버별 상위 관찰 연결을 열고, 같은 채널을 보는 구성원이 그 서버의 구독 하나를 공유하도록 중계한다. 새 구성원을 붙일 때는 상위 구독 확인 시점도 구성원별로 관리한다. 등록은 별도의 SDK `Producer`를 사용한다.

```rust,ignore
use ruvent_proxy::{Channel, Fanout, FanoutConfig, Upstream};

let fanout = Fanout::start(FanoutConfig::default(), Upstream::new(connector, servers));
let request = Channel::new();
let (member, mut events) = fanout.attach().await?;
member.subscribe(request).await?;
// With one upstream server, submit now and read the response from events.
// Keep member alive until the request ends.
```

`Member::subscribe`는 상위 서버 한 곳 이상에서 구독 확인을 받은 뒤 반환한다. 서버별 확인과 재접속은 팬아웃이 관리하며 새 구성원은 자기 확인 이후의 발송부터 받는다. 서버가 여러 대면 생산자의 서버 선택과 구독 확인 순서는 서로 독립적이다. 구독을 확인한 서버에만 바로 등록해야 하는 요청에는 [API의 구독 확인 절차](api.md#구독이-효력을-갖는-시점)를 사용한다.

HTTP·WebSocket 인증과 접근 권한, 요청 기한, 응답의 끝을 나타내는 타입, 느린 클라이언트를 끊는 기준은 프록시에 둔다. 기한이 지나면 구독을 해제하고 클라이언트 응답을 마친다. 대기 작업도 취소하려면 생산 연결로 `Delete`를 별도로 요청한다. 이미 착수한 작업에 중단 신호가 필요하면 앱에서 협력 취소 방식을 정한다. [팬아웃 API와 준비 상태](../crates/ruvent-proxy/README.md)

## 요청이 끝나지 않을 때

| 관찰한 상태 | 확인할 곳 |
| --- | --- |
| 구독 확인이 오지 않음 | 서버 주소와 관찰 자격의 `subscribe` 권한. 서버 여러 대를 쓴다면 요청이 등록될 주소에서 확인이 왔는지 점검 |
| 생산자의 `send`가 계속 기다림 | 서버 연결 상태와 `Producer::unacked()`. 미확인 버퍼가 가득 차면 자리가 날 때까지 대기 |
| 확인받은 요청의 결과가 오지 않음 | `Producer::losses()`의 재시작과 과부하 횟수, `Stats`의 `counters.overloaded`와 메모리 사용량 |
| 요청이 등록됐는데 워커가 시작하지 않음 | 처리기의 타입과 채널 조건, `Worker::refused()`, `Worker::admission()`의 후보·착수 대기·실행 건수, TCP 본문 상한 |
| 결과가 중간에 끊기고 `Observed::Gap`이 옴 | 관찰 연결의 재접속 여부. 끊긴 구간은 다시 오지 않으므로 결과를 저장하는 앱이라면 업무 키로 조회 |
| 실패 횟수가 계속 증가함 | lease와 처리기 실행 한도, `Retry::failed`를 반환하는 조건, 앱의 재시도 상한과 영구 실패 결과 |
