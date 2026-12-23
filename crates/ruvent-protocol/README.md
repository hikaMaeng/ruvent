# ruvent-protocol

이벤트 서버와 접속자 사이의 이진 와이어 형식, wire v7(계획 2.2, 2.11, 9.14, 9.15, 9.16)이다. v6와는 `StatsReply`에서 디스크와 저널 항목이 빠지고 메모리 부족으로 받지 않은 등록 수가 들어간 것, `Fault`에 `Overloaded`가 생긴 것이 다르다. v6는 v5와 착수 표지가 없고 착수를 (이벤트 id, 워커 uuid)로 이름 짓는 것이 다르다: `Join`·`Claim`이 워커 uuid를 싣고, `Complete`·`Extend`·`Release`가 이벤트 id와 워커 uuid를 싣고, 배정은 엔벨롭에 워커 uuid만 싣고 lease 길이를 머리에 싣는다. v5는 v4와 엔벨롭에 이름과 정책 필드(`principal`, `delegate`, `expires`, `group`, 격리 비트)가 없고 배정의 착수 마크(워커 uuid, 표지, lease)가 엔벨롭에 든 것, 그래서 이름 사전(`NameDef`, `DictReset`)이 없어진 것, `Paused`·`Resumed`와 `Hello`의 타입 선언과 `Join`의 격리 여부가 없어진 것이 다르다. v6 이하 상대는 `Hello`에서 거절한다. 서버([`ruvent-server`](../ruvent-server/README.md))와
원격 연결([`ruvent-client`](../ruvent-client/README.md)의 `remote`)이 함께 쓴다. 이벤트의 머리는
`ruvent_contract::envelope::codec`의 레이아웃에서 본문 블록을 뺀 것이다(`encode_head`).

양쪽이 `WORK_PULL`을 지원하면 워커는 `Pending`을 받은 뒤 `Candidates`로 후보 정보를 조회한다. `ClaimCandidate` 한 건에는 참여 번호와 이벤트 ID, 등록 당시의 작업 키가 들어간다. 성공 응답인 `Claimed`에만 본문이 실린다.

## 형식

* 레코드 = `[tag u8][head_len u16][body_len u32][head][body]`(리틀 엔디언). 바깥 프레임은 없다.
* 본문은 이벤트의 payload이고 레코드마다 많아야 하나다. 후속이 여럿인 완료는 `Complete` 뒤에 `FollowUp`을,
  구독 답은 `Subscribed` 뒤에 `Notice`를 그 수만큼 잇는다. 디코더가 모아 메시지 하나로 넘긴다.
* 머리 안의 수(순번, 키, 길이, 개수, 시각)는 부호 없는 LEB128 가변 길이 정수다. id·채널·nonce·group은 16바이트,
  타입은 u16, 참거짓은 1바이트(0/1), 문자열은 `[가변 길이][UTF-8]`.
* 사전 이름은 없다. 글은 `Hello`의 토큰, `Welcome`의 자격, 오류 설명뿐이다.
* 첫 레코드는 `Hello`다(버전 7, 기능 비트, 역할, 토큰, producer id, 인스턴스 nonce, 보존 기간, 확인 끔).
  서버는 `Welcome`(버전, 기능 비트, server id, 세대, 자격, `resume`, 밀어냄) 또는 `Bye(사유)`로 답한다.
* 태그 값 표와 기능 비트 표는 `src/lib.rs`의 모듈 문서에 있다.

다음은 레코드를 거절하고 연결을 닫는다: 모르는 태그, 반대 방향이나 제자리가 아닌 레코드, 금지된 필드 조합,
머리에 남는 바이트, 본문 상한(B13, 16 MiB) 초과,
본문이 없는 레코드의 본문. v1은 거절만 한다(B12).

## API

| 항목 | 내용 |
| --- | --- |
| `Encoder` | 메시지 → 레코드. 메시지를 통째로 먼저 검사하므로 거절돼도 아무것도 남기지 않는다. `set_now`(배정의 남은 lease), `with_inline`(S11), `with_max_body`, `with_features`, `take() -> Parts` |
| `Decoder` | 레코드 → 메시지. `admit`(본문 읽기 전에 머리 검사) → 본문 → `decode`. |
| `RecordReader` | 머리 먼저 읽기. `body`(작은 본문은 복사, `direct` 이상은 소켓에서 직접), `discard`(단계로 닫기), `peek` |
| `Parts` | 벡터 쓰기(`write_to`). 부분 쓰기를 남은 곳에서 잇고 쓴 바이트(`written`)를 센다 |
| `validate` | 인코더가 받을 메시지인지. 순번을 매기기 전에 거른다 |
| `Message`, `Body`, `Side`, `ProtocolError`, `features`, `sniff_v1`, `io::v1_bye` | |
