# Go API

[Запуск всего стенда](../../README.md) · [Спецификация API](../../api.md) · [OpenAPI](contracts/openapi.yaml) · [Node Agent](../node-agent/README.md)

Сервис управляет встречами, проверяет права участников и выбирает SFU. PostgreSQL хранит встречи и разрешения, NATS KV — состояние нод и маршруты. После `join` клиент подключается к LiveKit напрямую, медиатрафик через API не проходит.

## Запуск и проверка

Из **корня репозитория** запустите `make up`. Compose дождётся инициализации NATS и успешного применения миграций Goose. Для `start` и `join` нужны также работающие Origin и его агент. После изменения только API на уже запущенном стенде достаточно `docker compose up --build --wait api`.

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

На чистой БД в ответе будут `items: []` и `next_cursor: null`. Если порт изменён в `.env`, укажите его и в оболочке. [Пример полного цикла встречи](../../api.md#пример-на-локальном-стенде) дополнительно проверяет размещение, приглашение зрителя и смену роли.

## Права и маршрутизация

- `issue-token -user ID -organizer` выдаёт оператору пропуск для создания и управления своими встречами. Вместо `-organizer` используйте `-meeting ID_ВСТРЕЧИ` для приглашения зрителя. Оба варианта действуют один час.
- `POST /v1/meetings/{meeting_id}/start` закрепляет Origin и автоматически назначает [запись](../recorder/README.md). Повторный вызов не меняет ни медиасервер, ни UUID записи. Состояние `recorded` после `end` означает готовность исходников, а не общего WebM.
- `POST /v1/meetings` принимает независимый от `scenario` режим `mode: "conference" | "webinar"`; пропущенное поле и старые записи остаются `webinar`. Ответы встреч и списков всегда содержат `mode`.
- `POST /v1/meetings/{meeting_id}/join` выдаёт **отдельный** LiveKit JWT на минуту. В `conference` любой приглашённый участник может войти как `speaker` на готовый Edge или Origin. В `webinar` роль `speaker` доступна только владельцу или одобренному участнику и направляется на Origin, как раньше. Обычные пользователи не могут публиковать data. API JWT и LiveKit JWT невзаимозаменяемы.
- После join и каждые 5 секунд клиент обоих режимов вызывает `POST /v1/meetings/{meeting_id}/audio` с API JWT и `{"node_id":"<нода из последнего join>"}`. Успех возвращает только `{"token":"<LiveKit JWT>"}` для подписки на `audio:<meeting_id>:<user_id>` на той же SFU; данные и публикации запрещены. Нет собственного join или нода устарела — `403`, встреча не live — `409`, недоступен NATS — `503 dependency_unavailable`. До нового успешного join API не угадывает ноду старых участников.
- API публикует Core NATS `audio.<node_id>.cmd`: `{"version":1,"node_id":"…","meeting_id":"…","user_id":"…","issued_at":"…Z","expires_at":"…Z","source_token":"…","slot_token":"…"}`. UTC RFC3339, окно команды 15 секунд; оба JWT имеют `nbf` с секундной точностью и `exp=nbf+60`. `source_token`: `sub=audio:source`, основная комната, скрытая подписка без публикаций/data. `slot_token`: `sub=audio:slots`, персональная комната, видимый publisher с data, без подписки. [Схема команды](../../contracts/schemas/audio.schema.json). Worker использует локальный `LIVEKIT_URL`; URL в команде нет. Flush проверяет доступность брокера, но не подтверждает обработку команды worker.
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
