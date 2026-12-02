# ruvent-contract

생산자·워커·서버가 함께 쓰는 이벤트 타입과 메서드를 정의한다. `Envelope`와 채널 ID, `Call`·`Outbound`, 엔벨롭 코덱, `Link` 위에서 동작하는 `Client`가 이 패키지에 있다.

워커는 `Pending`을 받으면 `Methods::candidates`로 등록된 수신 조건에 맞는 후보를 읽는다. `claim_candidate`에 이벤트 ID와 작업 키를 보내면 장부가 해당 등록 건의 착수를 판정한다. 다른 워커가 먼저 착수한 건은 거절되고 나머지 후보는 계속 선택할 수 있다.

워커는 `Call::Complete`에 완료할 이벤트와 후속 이벤트 목록을 넣는다. 큰 본문을 디스크에 받을지는 수신 서버가 결정한다. TCP 앱은 이 패키지에서 타입을 가져올 수 있고, 엔진을 내장한 앱은 기존 `ruvent::Envelope` 경로도 쓸 수 있다.
