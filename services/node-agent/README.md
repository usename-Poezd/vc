# Node Agent

[Запуск всего стенда](../../README.md) · [Спецификация агента](../../node_agent.md) · [Схема снимка](../../contracts/schemas/node.schema.json) · [Go API](../api/README.md)

Один экземпляр наблюдает за одним LiveKit и публикует его состояние в NATS JetStream KV. Агент не принимает входящих HTTP-запросов, не выбирает маршрут, не выдаёт JWT и не имеет доступа к БД. Решение о новом подключении принимает Go API.

## Запуск

Выполните `make up` **из корня репозитория**. Локально запустятся три экземпляра одного Go-модуля:

| Контейнер Compose | Ключ в KV `nodes` | HTTP LiveKit с хоста | Метрики с хоста |
|---|---|---|---|
| `node-agent-mr1` | `nodes.mr-1` | Внутренний 7880 | Внутренний 6789/metrics |
| `node-agent-mr2` | `nodes.mr-2` | Внутренний 7980 | Внутренний 6790/metrics |
| `node-agent-mr3` | `nodes.mr-3` | Внутренний 8080 | Внутренний 6791/metrics |

Внутри локальной сети Docker агенты обращаются к `livekit-mr1`, `livekit-mr2` и `livekit-mr3`, а не к `127.0.0.1`. Для пересборки только агентов на работающем стенде используйте `docker compose up --build --wait node-agent-mr1 node-agent-mr2 node-agent-mr3`.

## Конфигурация

| Переменные контейнера | Что определяют |
|---|---|
| `NODE_ID` | Постоянный ID ресурса; роли и публичных адресов в телеметрии нет |
| `LIVEKIT_HEALTH_URL`, `LIVEKIT_METRICS_URL` | Внутренние адреса `/` и `/metrics` своего LiveKit |
| `UPLINK_CAP_MBPS`, `WINDOW_SECONDS` | Лимит в Мбит/с и окно измерения от 5 до 10 секунд, по умолчанию 6 |
| `NIC_SOURCE`, `NIC_INTERFACE` | Источник трафика и имя интерфейса для режима `host` |
| `NATS_URL`, `NATS_PASSWORD`, `NATS_CA_FILE` | Адрес брокера, пароль пользователя `node-<NODE_ID>` и файл CA для `tls://` |

**Три SFU на одном ПК:** [локальный Compose](../../compose.yaml) использует `NIC_SOURCE=livekit_metrics`. Считаются исходящие байты отдельного LiveKit, а не общий трафик машины. В `.env` меняйте `MR1_UPLINK_CAP_MBPS`, `MR2_UPLINK_CAP_MBPS` ; публичный origin задаётся только API_PUBLIC_URL.

**Выделенный Linux-хост:** [MR1](../../compose.mr1-host.yaml), [MR2](../../compose.mr2-host.yaml) или [MR3](../../compose.mr3-host.yaml) запускает агент в сети хоста с `NIC_SOURCE=host`. Укажите `NIC_INTERFACE` внешнего канала. Учитывается трафик всех процессов на этом интерфейсе. Настройте VPN, адрес брокера `AGENT_NATS_HOST`, отдельный пароль агента и CA по [инструкции развёртывания](../../infrastructure.md#4-развёртывание-на-разных-хостах).

## Диагностика

Из корня репозитория на локальном стенде:

```sh
docker compose ps node-agent-mr1 node-agent-mr2 node-agent-mr3
docker compose logs --tail 30 node-agent-mr1 node-agent-mr2 node-agent-mr3
docker compose exec -T livekit-mr1 wget -qO- http://127.0.0.1:7880/
docker compose exec -T livekit-mr1 wget -qO- http://127.0.0.1:6789/metrics | grep -E '^livekit_(room_total|participant_total|node_packet_total|packet_bytes)\b'
```

Это проверка процессов и источника данных. Чтобы проверить, что API получил снимок и может выдать JWT, выполните [пример входа во встречу](../../api.md#пример-на-локальном-стенде).

- **Нет скорости:** до двух согласованных замеров `uplink_used_mbps` и `uplink_avail_mbps` равны `null`. При потере счётчика окно собирается заново. Отсутствие наблюдений не означает свободный канал.
- **`unhealthy`:** проверьте HTTP-порт LiveKit. Опрос идёт раз в секунду, статус меняется после двух последовательных ошибок. Сбой `/metrics` сам по себе не означает недоступность SFU.
- **Нет свежего снимка:** проверьте NATS, имя ноды, её пароль, ACL и CA. Снимок публикуется раз в 2 секунды и сразу при смене статуса. Через 10 секунд без обновлений API перестаёт назначать участников на ноду.

При обслуживании сначала остановите **только агент** командой `docker compose stop node-agent-mr1`. По `SIGTERM` он пытается подтвердить запись `draining`. До остановки LiveKit убедитесь, что новые подключения не назначаются и текущие звонки закончились. После обслуживания выполните `docker compose start node-agent-mr1`.

## Разработка

[cmd/node-agent](cmd/node-agent/) загружает [конфигурацию](internal/agent/config.go), запускает процесс и обрабатывает сигналы. Основная логика находится в `internal/agent`:

| Файлы | Ответственность |
|---|---|
| [run.go](internal/agent/run.go), [snapshot.go](internal/agent/snapshot.go) | Координация циклов и формирование снимка по [общему контракту](../../contracts/schemas/node.schema.json) |
| [sampling.go](internal/agent/sampling.go), [host.go](internal/agent/host.go), [metrics.go](internal/agent/metrics.go) | Опрос Linux и LiveKit, разбор метрик Prometheus |
| [window.go](internal/agent/window.go), [health.go](internal/agent/health.go) | Дельты счётчиков за окно и переходы состояния HTTP-проверки |
| [publication.go](internal/agent/publication.go), [nats.go](internal/agent/nats.go) | Отправка актуального снимка и подтверждение записи в KV |

С Go 1.25+ и C-компилятором для `-race` выполняйте из `services/node-agent/`:

```sh
go vet ./...
go test -race ./...
```

Роль Root/Child назначается маршрутом каждой встречи; NODE_ROLE и PUBLIC_WS_URL не используются. Телеметрия не выбирает upstream signaling/control. Поле `sfu_started_at` — положительное Unix-время `process_start_time_seconds` процесса SFU, либо null при неизвестном значении; перезапуск Agent его не меняет. API связывает маршрут с `root_started_at`: неизвестный старт или смена процесса Root запрещает новые назначения и Bridge до явного восстановления. Общая загрузка ресурса включает все его комнаты и трафик Bridge. Локальные signaling/metrics не опубликованы на хосте.
