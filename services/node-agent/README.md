# Node Agent

[Запуск всего стенда](../../README.md) · [Спецификация агента](../../node_agent.md) · [Схема снимка](../../contracts/schemas/node.schema.json) · [Go API](../api/README.md)

Один экземпляр наблюдает за одним LiveKit и публикует его состояние в NATS JetStream KV. Агент не принимает входящих HTTP-запросов, не выбирает маршрут, не выдаёт JWT и не имеет доступа к БД. Решение о новом подключении принимает Go API.

## Запуск

Выполните `make up` **из корня репозитория**. Локально запустятся два экземпляра одного Go-модуля:

| Контейнер Compose | Ключ в KV `nodes` | HTTP LiveKit с хоста | Метрики с хоста |
|---|---|---|---|
| `node-agent-origin` | `nodes.origin-1` | `127.0.0.1:7880` | `127.0.0.1:6789/metrics` |
| `node-agent-edge` | `nodes.edge-1` | `127.0.0.1:7980` | `127.0.0.1:6790/metrics` |

Внутри локальной сети Docker агенты обращаются к `livekit-origin` и `livekit-edge`, а не к `127.0.0.1`. Для пересборки только агентов на работающем стенде используйте `docker compose up --build --wait node-agent-origin node-agent-edge`.

## Конфигурация

| Переменные контейнера | Что определяют |
|---|---|
| `NODE_ID`, `NODE_ROLE`, `PUBLIC_WS_URL` | Постоянный ID, роль `origin` или `edge` и адрес сигналинга **для клиента** |
| `LIVEKIT_HEALTH_URL`, `LIVEKIT_METRICS_URL` | Внутренние адреса `/` и `/metrics` своего LiveKit |
| `UPLINK_CAP_MBPS`, `WINDOW_SECONDS` | Лимит в Мбит/с и окно измерения от 5 до 10 секунд, по умолчанию 6 |
| `NIC_SOURCE`, `NIC_INTERFACE` | Источник трафика и имя интерфейса для режима `host` |
| `NATS_URL`, `NATS_PASSWORD`, `NATS_CA_FILE` | Адрес брокера, пароль пользователя `node-<NODE_ID>` и файл CA для `tls://` |

**Две SFU на одном ПК:** [локальный Compose](../../compose.yaml) использует `NIC_SOURCE=livekit_metrics`. Считаются исходящие байты отдельного LiveKit, а не общий трафик машины. В `.env` меняйте `ORIGIN_UPLINK_CAP_MBPS`, `EDGE_UPLINK_CAP_MBPS` и соответствующие `*_PUBLIC_WS_URL`.

**Выделенный Linux-хост:** [Origin](../../compose.origin-host.yaml) или [Edge](../../compose.edge-host.yaml) запускает агент в сети хоста с `NIC_SOURCE=host`. Укажите `NIC_INTERFACE` внешнего канала. Учитывается трафик всех процессов на этом интерфейсе. Настройте VPN, адрес брокера `AGENT_NATS_HOST`, отдельный пароль агента и CA по [инструкции развёртывания](../../infrastructure.md#4-развёртывание-на-разных-хостах).

## Диагностика

Из корня репозитория на локальном стенде:

```sh
docker compose ps node-agent-origin node-agent-edge
docker compose logs --tail 30 node-agent-origin node-agent-edge
curl -fsS http://127.0.0.1:7880/
curl -fsS http://127.0.0.1:6789/metrics | grep -E '^livekit_(room_total|participant_total|node_packet_total|packet_bytes)\b'
```

Это проверка процессов и источника данных. Чтобы проверить, что API получил снимок и может выдать JWT, выполните [пример входа во встречу](../../api.md#пример-на-локальном-стенде).

- **Нет скорости:** до двух согласованных замеров `uplink_used_mbps` и `uplink_avail_mbps` равны `null`. При потере счётчика окно собирается заново. Отсутствие наблюдений не означает свободный канал.
- **`unhealthy`:** проверьте HTTP-порт LiveKit. Опрос идёт раз в секунду, статус меняется после двух последовательных ошибок. Сбой `/metrics` сам по себе не означает недоступность SFU.
- **Нет свежего снимка:** проверьте NATS, имя ноды, её пароль, ACL и CA. Снимок публикуется раз в 2 секунды и сразу при смене статуса. Через 10 секунд без обновлений API перестаёт назначать участников на ноду.

При обслуживании сначала остановите **только агент** командой `docker compose stop node-agent-origin`. По `SIGTERM` он пытается подтвердить запись `draining`. До остановки LiveKit убедитесь, что новые подключения не назначаются и текущие звонки закончились. После обслуживания выполните `docker compose start node-agent-origin`.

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
