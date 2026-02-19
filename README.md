# Day30 Airflow Advanced Lab

Day30 실습용 Airflow 3 로컬 랩입니다.
`tutorial_beginner` 구성을 기반으로, DAG 심화/운영제어/communication 검증용 DAG를 추가했습니다.

## 폴더 구조

```text
Day30-airflow-advanced-lab/
├── compose.yml
├── .env.example
├── README.md
├── dags/
│   ├── beginner_hello.py
│   ├── day30_task_authoring_demo.py
│   ├── day30_communication_demo.py
│   └── day30_workloads_control_demo.py
├── logs/
├── config/
└── plugins/
```

## 빠른 시작

아래 명령은 현재 폴더에서 실행합니다.

```bash
cp .env.example .env
docker compose -f compose.yml up airflow-init
docker compose -f compose.yml up -d
```

접속 정보:
- URL: `http://localhost:8080`
- ID/PW: `airflow` / `airflow`

중지:

```bash
docker compose -f compose.yml down
```

완전 정리(볼륨 포함):

```bash
docker compose -f compose.yml down -v
```

## Day30 DAG별 실습 목표

### 1) `day30_task_authoring_demo`

검증 항목:
- Operator + Sensor + TaskFlow 혼합
- TaskFlow return 값을 BashOperator에서 XCom pull
- `execution_timeout`, `retries` 적용 예시

UI 체크:
1. Graph View에서 `wait_10_seconds -> operator_step -> build_payload` 흐름 확인
2. `print_payload_from_xcom` 로그에서 XCom 출력 확인
3. Sensor가 `reschedule` 모드로 동작하는지 확인

### 2) `day30_communication_demo`

검증 항목:
- XCom return/pull
- `Variable.get(..., default=...)` 기본값 사용
- Params JSON Schema validation

사전 설정(선택):

```bash
docker compose -f compose.yml exec -T airflow-scheduler \
  airflow variables set day30_env_name prod-lab
```

Trigger 예시:

```json
{"country":"US","limit":3,"channel":"audit"}
```

실패 예시(스키마 위반):

```json
{"country":"KOR","limit":3,"channel":"audit"}
```

UI 체크:
1. `read_runtime_config` 로그에서 Variable 값 확인
2. `explicit_pull_example` 로그에서 `ti.xcom_pull` 결과 확인
3. Task Instance -> XCom 탭에서 전달 데이터 확인

### 3) `day30_workloads_control_demo`

검증 항목:
- retries 재시도 동작
- `execution_timeout` 동작
- Sensor 대기 task 포함

기본 실행 후 확인:
1. `retry_demo`가 1회 실패 후 재시도 성공하는지 확인
2. `timeout_demo`가 기본 `sleep_seconds=5`에서 성공하는지 확인

타임아웃 실험:

```json
{"sleep_seconds":30}
```

UI 체크:
1. Grid View에서 상태 전이(`up_for_retry`, `failed`) 확인
2. Task Log에서 timeout 메시지 확인
3. 실패 Task를 Clear하여 재실행 범위 비교

## CLI 검증 명령

```bash
# DAG 인식 확인
docker compose -f compose.yml exec -T airflow-scheduler airflow dags list

# 태스크 목록 확인
docker compose -f compose.yml exec -T airflow-scheduler airflow tasks list day30_task_authoring_demo

docker compose -f compose.yml exec -T airflow-scheduler airflow tasks list day30_communication_demo

docker compose -f compose.yml exec -T airflow-scheduler airflow tasks list day30_workloads_control_demo

# 수동 트리거 예시
docker compose -f compose.yml exec -T airflow-scheduler \
  airflow dags trigger day30_communication_demo \
  --conf '{"country":"JP","limit":2,"channel":"console"}'
```

## 학습 체크리스트

- [ ] `beginner_hello`로 baseline DAG 실행 확인
- [ ] 혼합 작성 패턴 DAG(`day30_task_authoring_demo`) 실행/로그 확인
- [ ] communication DAG에서 XCom/Variable/Params 동작 확인
- [ ] 운영 제어 DAG에서 retry/timeout 동작 확인
