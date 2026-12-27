# Go API

[Запуск всего стенда](../../README.md) · [Спецификация API](../../api.md) · [OpenAPI](contracts/openapi.yaml) · [Node Agent](../node-agent/README.md)

Сервис управляет встречами, проверяет права участников и выбирает SFU. PostgreSQL хранит встречи и разрешения, NATS KV — состояние нод и маршруты. После `join` клиент подключается к LiveKit напрямую, медиатрафик через API не проходит.

## Запуск и проверка

Из **корня репозитория** запустите `make up`: локально по умолчанию включены собственная сборка обеих SFU с нативным Top-5, без внешнего Audio. Compose дождётся инициализации NATS и успешного применения миграций Goose. Для `start` и `join` нужны также работающие Origin и его агент. Только для совместимых изменений API достаточно `docker compose up --build --wait api`; нынешний переход требует [координированного обновления](../../infrastructure.md#переход-на-единые-права-и-формат-2) ACL, обеих SFU, API, Recorder и web после завершения старых записей, квитанций и резервного копирования.

```sh
curl -fsS -o /dev/null -w '%{http_code}\n' "http://127.0.0.1:${API_PORT:-18081}/healthz"
docker compose logs --tail 30 api api-migrate
```

`204` означает, что процесс принимает HTTP-запросы. Для проверки доступа к PostgreSQL запросите список встреч организатора. Команды ниже не печатают JWT и не передают его в аргументах `curl`. Не включайте трассировку оболочки `set -x`.

```sh
token=$(docker compose exec -T api /api issue-token -user teacher -organizer)
printf 'Authorization: Bearer %s\n' "$token" | curl -fsS -H @- "http://127.0.0.1:${API_PORT:-18081}/v1/meetings"
unset token
```

На чистой БД в ответе будут `items: []` и `next_cursor: null`. Если порт изменён в `.env`, укажите его и в оболочке. [Пример полного цикла встречи](../../api.md#пример-на-локальном-стенде) дополнительно проверяет размещение, приглашение участника и изменение отдельного права без переподключения.

## Права и маршрутизация

- `issue-token -user ID -organizer` выдаёт оператору пропуск для создания и управления своими встречами. Вместо `-organizer` используйте `-meeting ID_ВСТРЕЧИ` для приглашения участника. Оба варианта действуют один час.
- `POST /v1/meetings/{meeting_id}/start` закрепляет Origin и автоматически назначает [запись](../recorder/README.md). Повторный вызов не меняет ни медиасервер, ни UUID записи. Состояние `recorded` после `end` означает готовность исходников, а не общего WebM.
- `POST /v1/meetings` требует только `title`; необязательный `default_permissions` содержит ровно три boolean `microphone`, `camera`, `screen` без `null`; если объекта нет, все три запрещены. Ответы всегда содержат полный объект. Старые `mode` и `scenario` не принимаются.
- `POST /v1/meetings/{meeting_id}/join` принимает строго `{}` и выдаёт **отдельный** LiveKit JWT на минуту с подписанным `vks_join_id`. У всех, включая владельца, публикации изначально запрещены до SFU-синхронизации, data и изменение своих метаданных запрещены. Ответ без `can_publish`. API JWT и LiveKit JWT невзаимозаменяемы. Маршрутизация общая: Origin или подтверждённый прямой Edge; выдача прав не меняет узел.
- Владелец получает три права; гость наследует default, но персональный запрет переживает ручной `join`, а персональное разрешение — лишь до следующего ручного входа. SDK resume/reconnect сохраняет настройки и руку.
- Руки доступны всем, видны всем через `/participation`. Только владелец видит `participants` с подтверждёнными SID/правами и меняет отдельный источник через `PATCH /v1/meetings/{meeting_id}/participants/{user_id}/permissions`. `204` — применено, `202 {"pending":true}` — сохранено и ожидает подтверждения, `409` — перечитать состояние/SID. Самому себе и службам права не меняют.
- SFU подтверждает присутствие и применённую ревизию через `permissions.<node_id>.sync` сразу при ACTIVE и раз в 5 с; API немедленно доставляет `.set` после commit. Снимок живёт 15 с, привязан к входу, SID и ревизии. Нет подтверждений — публикации закрываются, `denied` — немедленно. Разрешение не включает устройство, отзыв прекращает источник без второго соединения, `join` или JWT.
- После join и каждые 5 секунд клиент вызывает `POST /v1/meetings/{meeting_id}/audio` с API JWT и нодой из последнего join. Нет собственного join или нода устарела — `403`, встреча не live — `409`, недоступен NATS — `503 dependency_unavailable`.
- `/audio` разрешает только слушать Top-5 и не выдаёт публикационных прав. С [нативным LiveKit](../../livekit_top5.md) join всегда возвращает `audio_mode: "native"`. Пять стабильных Opus-слотов без своего голоса находятся в основной комнате; второе соединение не требуется. Тело `/audio`: `{"node_id":"edge-1","participant_sid":"PA_current"}`. Вместо команды `.cmd` и личного JWT используется [подтверждаемое разрешение `.grant`](../../contracts.md#личные-аудиослоты) на 15 с.
- Внешний Audio, дополнительные личные комнаты и выдача аудио-JWT не поддерживаются. Выделенные конфигурации используют тот же нативный режим.
- Bridge на обеих SFU видим как `bridge:<edge-id>`, может публиковать и подписываться на медиа, но не публиковать data. Имена ретранслируемых треков сохраняют исходный user ID. JWT не журналируются.
- `401` — проверьте API JWT, `403` — права пользователя, `409` — состояние встречи, `503 no_capacity` — доступность нод и готовность маршрута. `end` прекращает выдачу новых токенов, но не отключает уже подключённые клиенты.

## Конфигурация

[compose.api.yaml](../../compose.api.yaml) передаёт переменные контейнеру из корневого `.env`. Не копируйте весь `.env` в сервис.

| Настройки | Назначение |
|---|---|
| `API_PORT`, `API_JWT_SECRET` | Порт на хосте и отдельный секрет подписи REST JWT. В контейнере HTTP слушает `:8080`. |
| `PGHOST`, `PGDATABASE`, `PGPASSWORD`, `PGSSLMODE` | Рабочая роль `api` без DDL. Пароль берётся из `PG_API_PASSWORD`, не из секрета мигратора. |
| `NATS_URL`, `NATS_PASSWORD`, `NATS_CA_FILE` | Логин `api`, пароль из `NATS_API_PASSWORD`, в режиме TLS — доверенный CA. |
| `LIVEKIT_NODES`, `*_LIVEKIT_API_KEY`, `*_LIVEKIT_API_SECRET` | Соответствие `node_id:role:префикс` и ключей SFU. У каждой SFU свой секрет. |
| `*_BRIDGE_WS_URL` | Адрес SFU из сети [Bridge](../../api.md#управление-каскадом), отдельно от адреса браузера. |

## Где менять код

| Путь | Ответственность |
|---|---|
| [cmd/api](cmd/api/) | Запуск, конфигурация подключений, CLI оператора и остановка HTTP-сервера |
| [internal/meetings](internal/meetings/) | [Жизненный цикл встречи](internal/meetings/lifecycle.go), [права участников](internal/meetings/participants.go) и [транзакции PostgreSQL](internal/meetings/store.go) |
| [internal/routing](internal/routing/) | [Подписка на ноды](internal/routing/registry_watch.go), [выбор SFU](internal/routing/selection.go), [маршруты комнат](internal/routing/router.go) и [статусы Bridge](internal/routing/bridge_status.go) |
| [internal/tokens](internal/tokens/) | [Проверка Bearer JWT](internal/tokens/access.go) и [выдача токена выбранной SFU](internal/tokens/livekit.go) |
| [internal/recording](internal/recording/) | Команды Recorder, проверка события JetStream по номеру, фиксация результата в PostgreSQL |
| [internal/identifier](internal/identifier/) | Правила идентификаторов для URL, JWT и NATS |
| [migrations](migrations/) и [contracts](contracts/) | Прикладная схема БД и собственные контракты API |

Для локальной разработки с Go 1.25+ выполняйте из `services/api/`:

```sh
go vet ./...
go test -race ./...
```

Для `-race` на Linux нужен C-компилятор. [Общие схемы обмена](../../contracts/) не копируются в модуль. Применённые SQL-миграции не переписываются: добавляйте следующий номер по [правилам разработки](../../development.md).
