# Go API

[Запуск всего стенда](../../README.md) · [Спецификация API](../../api.md) · [OpenAPI](contracts/openapi.yaml) · [Node Agent](../node-agent/README.md)

Сервис управляет встречами, проверяет допуск участников и выбирает SFU. PostgreSQL хранит встречи и кандидат/текущую медиасессию, NATS KV — состояние нод и маршруты. Права, руки и присутствие хранятся только в живой комнате Origin SFU. После `join` клиент открывает signaling через API proxy; WebRTC идёт к MR напрямую, медиатрафик через API не проходит.

## Запуск и проверка

Из **корня репозитория** запустите `make up`: локально по умолчанию включены собственная сборка всех MR с нативным Top-5, без внешнего Audio. Compose дождётся инициализации NATS и успешного применения миграций Goose. Для `start` и `join` нужны также работающие Origin и его агент. Только для совместимых изменений API достаточно `docker compose up --build --wait api`; нынешний переход требует [координированного обновления](../../infrastructure.md#переход-на-единые-права-и-формат-2) ACL, обеих SFU, API, Recorder и web после завершения старых записей, квитанций и резервного копирования.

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

Открытая регистрация не требует подтверждения почты. Аккаунт управляет своими встречами. Создание без входа выключено по умолчанию. Для обновления соблюдайте drain и миграцию 00010 по общей инструкции; несовместимые компоненты переключаются вместе. Для включения установите `ALLOW_ANONYMOUS_MEETINGS=true` в `.env` одинаково на всех экземплярах и пересоздайте API (`docker compose up -d --no-deps --force-recreate --wait api`). Отключение не мешает управлять уже созданной встречей. После появления новых владельцев откат миграции требует восстановления резервной копии до перехода.

- `issue-token -user ID -organizer` выдаёт оператору пропуск для создания и управления своими встречами. Вместо `-organizer` используйте `-meeting ID_ВСТРЕЧИ` для приглашения участника. Оба варианта действуют один час.
- `POST /v1/meetings/{meeting_id}/start` закрепляет Root и автоматически назначает [запись](../recorder/README.md). Повторный вызов не меняет ни медиасервер, ни UUID записи. Состояние `recorded` после `end` означает готовность исходников, а не общего WebM.
- `POST /v1/meetings` требует только `title`; необязательный `default_permissions` содержит ровно три boolean `microphone`, `camera`, `screen` без `null`; если объекта нет, все три запрещены. Ответы всегда содержат полный объект. Старые `mode` и `scenario` не принимаются.
- `POST /v1/meetings/{meeting_id}/join` принимает строго `{}` и выдаёт **отдельный** LiveKit JWT на минуту с подписанным `vks_session_id`. У всех, включая владельца, публикации изначально запрещены до SFU-синхронизации, data и изменение своих метаданных запрещены. Ответ без `can_publish`. API JWT и LiveKit JWT невзаимозаменяемы. Маршрутизация общая: Origin или подтверждённый прямой Edge; выдача прав не меняет узел.
- REST join сохраняет кандидата; прежний неиспользованный кандидат отзывается, текущий RTC остаётся. Первый Upgrade атомарно захватывает назначение и одно из 512 мест, закрывает точную прежнюю session/SID и ждёт барьера Root перед новым upstream. SQL хранит канонический session_id, MR, root_started_at, сроки, статус, SID и отзыв.
- Владелец получает три права; гость наследует default. Пока существует та же Origin room, явный персональный запрет переживает ручной `join`, а разрешение сбрасывается к default; рука опускается. SDK resume сохраняет права и руку. После фактического удаления комнаты или перезапуска Origin всё временное состояние исчезает, без восстановления из SQL, KV или отдельного реестра.
- Права, руки и присутствие передаются reliable DataChannel: запросы `vks.control.request.v2`, снимок и дельты `vks.control.state.v2` только от `vks:control`. Нет `version`, `epoch`, `revision`, `request_id`, `pending` и ACK. Завершение publishData означает только отправку; интерфейс меняется по событию Origin. Только владелец получает чужие актуальные SID и права; команда задаёт источник и явное `allowed`. После connect/Reconnected — местный полный sync, части снимка собираются атомарно. API JWT не нужен во время звонка; старых HTTP-операций участия, рук, прав и `/audio` нет.
- Права действуют без сроков и продлений. Разрешение не включает устройство; отзыв прекращает источник. Только Origin владеет состоянием, Edge получает снимок при установлении и FIFO-события через отдельный надёжный упорядоченный Bridge DataChannel `vks.roomcontrol.v2`, без ACK, фоновой сверки и NATS fallback. Недоступность API/NATS блокирует новый допуск, но не команды живой пары.
- JWT Edge содержит `vks_bridge_session=command_id:bridge_instance_id` текущей готовой пары, на Origin этого атрибута нет. Потеря или замена Bridge отключает всех управляемых людей старой пары на Edge, включая pre-ACTIVE, и убирает их присутствие на Origin; остальные Edge и Origin-local остаются. Для новой пары нужен свежий API join, старый JWT и автоматический SDK reconnect не подходят.
- После допуска все могут слушать Top-5 без аудиогрантов и периодических запросов. Join возвращает `audio_mode: "native"`: пять стабильных Opus-слотов без собственного голоса находятся в основной комнате; второго соединения нет.
- Внешний Audio, дополнительные личные комнаты и выдача аудио-JWT не поддерживаются. Выделенные конфигурации используют тот же нативный режим.
- Bridge на всех MR видим как `bridge:<edge-id>`, может публиковать и подписываться на медиа, но не отправлять обычные UserPacket. Отдельный `vks.roomcontrol.v2` не расширяет `canPublishData`: он проверяет служебный JWT с `vks_origin_id`, `vks_bridge_command`, запретом обновления metadata и UUID-приветствие процесса. Имена ретранслируемых треков сохраняют исходный user ID. JWT не журналируются.
- `401` — недействительный токен, `403` — права/назначение, `409` — состояние, `503 no_capacity` — ресурс или маршрут. End блокирует join/resume и повторяет закрытый RTC end каждому MR через SQL deliveries; terminal сохраняет слушателей, но отзывает публикацию всех ролей.

Оба SDK пути `/signal/{mr}/rtc` и `/signal/{mr}/rtc/v1`, их `/validate`, refresh и reconnect обслуживает [signaling](internal/signaling/); `/validate` не заменяет сессию. Подробный [протокол сессий и RTC](../../api.md#сессия-signaling-и-управление-rtc).

## Конфигурация

[compose.api.yaml](../../compose.api.yaml) передаёт переменные контейнеру из корневого `.env`. Не копируйте весь `.env` в сервис.

| Настройки | Назначение |
|---|---|
| `API_PORT`, `API_PUBLIC_URL`, `API_JWT_SECRET` | Порт на хосте, публичный origin и отдельный секрет подписи REST JWT. |
| `API_LISTEN_ADDR` | Адрес HTTP listener Go API; по умолчанию `:8080`. Для изолированного запуска без Docker можно задать другой loopback-порт. |
| `PGHOST`, `PGDATABASE`, `PGPASSWORD`, `PGSSLMODE` | Рабочая роль `api` без DDL. Пароль берётся из `PG_API_PASSWORD`, не из секрета мигратора. |
| `NATS_URL`, `NATS_PASSWORD`, `NATS_CA_FILE` | Логин `api`, пароль из `NATS_API_PASSWORD`, в режиме TLS — доверенный CA. |
| `LIVEKIT_NODES`, `*_LIVEKIT_API_KEY`, `*_LIVEKIT_API_SECRET` | Соответствие `node_id:префикс` и ключей SFU. У каждой SFU свой секрет. |
| `*_SIGNALING_URL`, `*_CONTROL_URL`, `*_CONTROL_TOKEN`, `*_RECORDER_ENABLED` | Доверенные внутренние endpoints, контрольный секрет ≥32 байт и возможность записи; не телеметрия. |

## Где менять код

| Путь | Ответственность |
|---|---|
| [cmd/api](cmd/api/) | Запуск, конфигурация подключений, CLI оператора и остановка HTTP-сервера |
| [internal/meetings](internal/meetings/) | [Жизненный цикл встречи](internal/meetings/lifecycle.go), [вход](internal/meetings/participants.go), сессии API и закрытая доставка завершения, [транзакции PostgreSQL](internal/meetings/store.go) |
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

Для `-race` на Linux нужен C-компилятор. [Общие схемы обмена](../../contracts/) не копируются в модуль. Применённые SQL-миграции не переписываются: добавляйте следующий номер по [правилам разработки](../../development.md). Миграция `00007_room_admission.sql` откажется применяться, пока есть live-встречи: сначала штатно завершите их на прежней версии стека, затем обновляйте API, SFU, web и NATS ACL вместе.

Подписанный vks_root_started_at обязателен в human и обоих Bridge JWT: положительное конечное Unix-время запуска Root, lossless десятичная строка (FormatFloat f,-1). API берёт его из route.root_started_at; принимающий Root SFU перед Room.Join сравнивает со своим действительным process_start_time_seconds, не с кешем Agent. Поэтому перезапуск Root отвергает старые JWT и Bridge даже до следующего heartbeat. Атрибут сохраняется при refresh, не публикуется в ParticipantInfo и не попадает в браузерный control JSON.
