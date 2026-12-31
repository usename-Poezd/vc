# Контракты платформы

[Архитектура и этапы](self_hosted.md) · [Инфраструктура](infrastructure.md) · [Разработка](development.md) · [Node Agent](node_agent.md)

Контракты фиксируют форматы и обязательства участников обмена. [Node Agent](node_agent.md) и [Go API](api.md) обеспечивают телеметрию, маршруты и подключение к встречам; Go Media Recorder на MR с возможностью записи и двунаправленный [Bridge](services/bridge/) каждого MR управляются Core-командами API и подтверждают состояние. В локальном режиме по умолчанию собственная сборка LiveKit на обеих SFU проверяет допуск и выдаёт пять стабильных персональных Opus-слотов основной комнаты через одно клиентское соединение. Внешних аудиопроцессов и второй клиентской комнаты нет; выделенные конфигурации используют тот же нативный режим. Durable-импорт результатов и воркеры — будущие функции. Владелец публикации сообщения или записи объекта указан в `x-owner`, `x-publisher` и описаниях.

## 1. Каталог

### Общие межсервисные контракты — `contracts/`

| Контракт | Что задаёт | Источник / владелец | Потребители |
|---|---|---|---|
| [NATS, AsyncAPI 3.0](contracts/nats.yaml) | Subjects, издатели и подписчики, payload-схемы, JetStream/Core, KV, порядок работы с S3 и подтверждениями | API; конкретные издатели перечислены в каналах | API, Recorder, Media, ASR, AI, Bridge, SFU, Node Agent |
| [Общие типы](contracts/schemas/common.schema.json) | Идентификаторы, UTC-время, единый `media_permissions` с тремя boolean, ревизии, логические S3-пути, ошибки, метаданные событий | API | Все схемы ниже и REST; издатели и потребители этих данных |
| [События `MEETINGS`](contracts/schemas/events.schema.json) | `meetings.recorded`, `meetings.media_ready`, `meetings.transcribed`, `meetings.analyzed`, `meetings.dlq` | Общая схема — API; публикация — Recorder, Media, ASR, AI; DLQ — соответствующий воркер | `recorded`: Media, ASR, API; `media_ready`: API; `transcribed`: AI, API; `analyzed` и DLQ: API |
| [Манифест записи](contracts/schemas/manifest.schema.json) | Встреча, начало и длительность записи, сегменты дорожек, кодеки, ключи и смещения | Recorder; итоговый `manifest.json` после загрузки дорожек | Media и ASR |
| [Артефакты ASR и AI](contracts/schemas/artifacts.schema.json) | Транскрипт и единый отчёт `content: {topics, questions, quotes}`; три массива обязательны, могут быть пустыми, цитаты проверяемы по транскрипту | Общая схема — API; транскрипт записывает ASR, отчёт — AI | Транскрипт: AI и API; отчёт: API; REST повторно использует сегмент и отчёт по `$ref` |
| [Снимок ноды](contracts/schemas/node.schema.json) | Значение `nodes.<node_id>` в KV `nodes`, здоровье SFU и телеметрия | Свой Node Agent `node-{node_id}`; источники измерений — [спецификация агента](node_agent.md) | API |
| [Маршрут комнаты](contracts/schemas/room-route.schema.json) | Значение `rooms.<meeting_id>` в KV `room_routes`, root_node_id/root_started_at, Child parent_id и готовность мостов | Только API; создание и обновление через CAS | Экземпляры API |
| [Команды и статусы Bridge](contracts/schemas/bridge.schema.json) | Команда `start` / `stop`, подключения, поколение; подтверждение готовности конкретной комнаты | Общая схема и команды — API; статусы — целевой Bridge `bridge-{node_id}` | Команду читает Bridge, статус — API |
| [Личные аудиослоты](contracts/schemas/audio.schema.json) | Reliable LiveKit data `audio.slots`, без grants и продлений | SFU | Карта пяти слотов — только получатель |
| [Управление комнатой](contracts/schemas/room-control.schema.json) | Закрытые RTC inspect/close/end JSON; browser commands/events v2 без ACK | Допуск и завершение — API; локальное присутствие — каждая SFU; динамическое состояние — Origin SFU | API, SFU и web |
| [Команды и статусы Recorder](contracts/schemas/recorder.schema.json) | Core `recorder.<node_id>.cmd/status`, lease `start`, `stop`, подтверждение PubAck `MEETINGS` | Общая схема и команды — API; статусы — единственный Recorder целевого MR с capability | Команду читает Recorder, статус — API |
| [Прогресс](contracts/schemas/progress.schema.json) | Оперативное сообщение `progress.<meeting_id>`; тот же JSON в WebSocket | Общая схема — API; публикует Media, ASR или AI по `stage` | API WebSocket Hub, затем авторизованный клиент |

`recording.webm` и исходные OGG/IVF/WebM — бинарные артефакты, не JSON-документы. Их назначение, ключи и владельцы описаны в [AsyncAPI](contracts/nats.yaml), а ссылки на исходники — в манифесте. JSON Schema не проверяет кодек или содержимое файла.

### Локальные интерфейсы API — `services/api/contracts/`

| Контракт | Что задаёт | Источник / владелец | Потребители |
|---|---|---|---|
| [REST, OpenAPI 3.1](services/api/contracts/openapi.yaml) | `/v1`, операции со встречами, авторизация, подключение к SFU, результаты и WebSocket upgrade | API | Браузер и другие REST-клиенты; реализованное подмножество — в [Go API](api.md) |
| [REST-ресурсы](services/api/contracts/schemas/rest.schema.json) | Запросы и ответы, пагинация, подключение, playback, ошибки; ссылки на общие сегменты и отчёты | API | REST-обработчики и клиенты |
| [Состояния](services/api/contracts/schemas/states.schema.json) | Четыре независимых состояния, начальный снимок и допустимые переходы с триггерами | API; только API сохраняет состояния в PostgreSQL | Логика API, REST-снимки и UI |

### Примеры — тоже часть спецификации

| Набор | Назначение | Владелец и потребители |
|---|---|---|
| [Общие примеры](contracts/examples/cases.json) | `cases`: структурные `schema`, `instance`, `valid`; `audio_semantic_cases`: карты и стабильные слоты; `bridge_semantic_cases`: grants и передача без петель; `recorder_semantic_cases`: свежесть, lease, повторы, PubAck и SQL | API; проверяющие схемы, SFU, Bridge, Recorder, web и API |
| [Структурные примеры API](services/api/contracts/examples/cases.json) | Те же поля для REST и переходов состояний | API; проверяющие схемы, будущие REST-обработчики |
| [Межсервисные семантические примеры](contracts/examples/semantic-cases.json) | Пара событие/объект, патчи и дополнительные проверки согласованности | API; будущие валидаторы импорта API и чтения транскрипта AI |
| [Примеры импорта API](services/api/contracts/examples/import-cases.json) | Исходная проекция, дубликаты, исходы S3/commit и ожидаемые эффекты/Ack | API; будущие тесты durable consumer `api` |

Топология и права в [конфигурации NATS](infra/nats/topology.json), [ACL NATS](infra/nats/nats.conf) и политиках S3 обеспечивают транспорт и доступ, но не заменяют эти схемы. Команды настройки и эксплуатации находятся в [инфраструктурном руководстве](infrastructure.md).

## 2. Размещение и изменение

- Формат, который пересекает границу сервисов, помещается в `contracts/`: NATS, KV, S3-объекты и общие типы. REST и внутренняя модель переходов API остаются в `services/api/contracts/`. Общая схема не должна зависеть от локальной схемы API.
- Источник формы данных — соответствующая JSON Schema Draft 2020-12. OpenAPI и AsyncAPI ссылаются на неё, а не содержат независимую копию. Ссылки разрешаются относительно **файла, содержащего `$ref`**, не корня репозитория. Например, REST-схема использует `../../../../contracts/schemas/common.schema.json`, а OpenAPI — `../../../contracts/schemas/common.schema.json`.
- Для нового обмена сначала определяются владелец, издатель и потребители, транспорт, ключ/subject, обязательные поля, ошибки, повторы и семантические ограничения. Затем добавляются схема, ссылка из OpenAPI/AsyncAPI и примеры принятия/отклонения. Если меняются доставка или доступ, согласованно меняются топология и права; операции описаны отдельно в инфраструктурном руководстве.
- В одном изменении обновляются все затронутые `$ref`, примеры и правила потребителей. Для структурного ограничения нужен отрицательный пример; для сравнения нескольких полей или истории обработки — семантический пример. `description` и `x-*` документируют обязательства, но сами по себе не исполняют их.
- Совместимость проверяется в обе стороны: новый читатель должен понимать сохранённые старые данные, старый читатель — сообщения нового издателя на время совместной работы. Во многих схемах стоят `additionalProperties: false` или `unevaluatedProperties: false`: даже добавление необязательного поля **не гарантирует** совместимость со старым читателем. Расширение `enum` тоже может сломать читателя, а ужесточение ограничений — отвергнуть прежние данные.
- Несовместимое изменение не вносится молча в действующий формат: сначала задаётся отдельная версия и способ её различения/маршрутизации, затем порядок обновления издателей и потребителей и судьба сохранённых событий/объектов. Наличие `version` в JSON само по себе этого не решает. Текущий переход на формат 2 несовместим со старым web и Recorder; параллельная работа версий не поддерживается. До миграции нужны завершение старых встреч и записей, получение квитанций прежним стеком, остановка писателей и копии БД/spool с границей JetStream. Старые завершённые журналы, события, объекты и результаты остаются архивом прежней версии без перезаписи, повторной обработки или новых событий от их имени. Подробный [порядок перехода](infrastructure.md#переход-на-единые-права-и-формат-2).
- Управление комнатой: браузер v2, межсерверный `vks.roomcontrol.v2` через Bridge и закрытый RTC HTTP API → MR. У SFU нет NATS account, room-control subjects или admission callback. Несовместимый переход требует drain или изолированного пула; [порядок миграции и отката](infrastructure.md#переход-на-единые-права-и-формат-2).

## 3. Версия формата и ревизии данных

| Поле / механизм | Что означает |
|---|---|
| `openapi: 3.1.0`, `asyncapi: 3.0.0`, `$schema` Draft 2020-12 | Версия языка спецификации, не версия бизнес-данных |
| OpenAPI и AsyncAPI `info.version: 2.0.0`, REST `/v1` | Новая согласованная версия интерфейсов, префикс проксирования REST сохранён; старый клиент не поддерживается |
| `version: 2` | Обе команды Recorder, `state.json`, манифест, S3-транскрипт и отчёт; `meetings.recorded`, `meetings.transcribed`, `meetings.analyzed`, `meetings.dlq` и вложенное событие DLQ |
| `version: 1` | Неизменённое `meetings.media_ready`, статусы Recorder, Bridge, маршруты и прогресс; версия задаётся отдельно для каждого формата |
| Браузерные topics `vks.control.request.v2` / `vks.control.state.v2` | Версия только в topic; JSON без `version`, `epoch`, `revision`, `request_id` и `pending`. После подключения и SDK Reconnected — местный полный sync, затем дельты без ACK |
| Метка Bridge DataChannel `vks.roomcontrol.v2` | Отдельный двунаправленный бинарный Protobuf-поток, не SDK UserPacket и не версия браузерного JSON |
| `transcript_revision`, `report_revision`, `revision` в S3-JSON | Положительная монотонная ревизия результата в пределах встречи и **вида артефакта**. Новый результат — новый ключ, не новый формат |
| `event_id`, `Nats-Msg-Id` | Идентичность события и его повторной публикации, не порядковый номер результата |
| `recording_id`, `stream_seq` Recorder | Постоянный UUID записи равен `event_id` и `Nats-Msg-Id` её `meetings.recorded`; `stream_seq` — положительный sequence уже полученного PubAck `MEETINGS`, не ID записи и не версия |
| Ревизия записи NATS KV | Метаданные KV для упорядочивания изменений и CAS; не дублируется как версия JSON маршрута |
| `generation`, `command_id`, `bridge_instance_id` | Поколение команды для пары встреча/Edge, идентичность команды и экземпляра Bridge; не версия схемы |

Манифест и S3-артефакты требуют `version: 2`; снимок ноды не получает нового поля версии. `revision` в транскрипте или отчёте не заменяет версию формата. В новых данных нет `scenario` и `mode`, специализированных форм отчёта больше нет.

Опубликованные транскрипты и отчёты неизменяемы. Повтор той же ревизии использует тот же объект и `event_id`; изменение содержимого требует новой ревизии и ключа. `report_revision` и `transcript_revision` не обязаны быть равны: отчёт указывает, по какой ревизии транскрипта он построен. Это не версия Goose: миграции БД и формат межсервисного обмена развиваются отдельно.

## 4. Структура и семантика

**Структурная проверка** по JSON Schema проверяет типы, обязательные и лишние поля, диапазоны, шаблоны, `enum`, ветви `oneOf` и выраженные условия `if/then`. С `FormatChecker` дополнительно проверяются используемые `uuid`, `date-time`, `uri`; `Z$` ограничивает время UTC. В частности, схемы уже связывают вид дорожки с кодеком/расширением, `online` с `sfu_healthy=true`, `ready` Bridge с наличием `ready_until`, а отчёт требует единые массивы `topics`, `questions`, `quotes`.

**Семантическая проверка** сравнивает значения, документы, транспортные метаданные и историю обработки. Эти правила обязательны, даже когда каждый JSON отдельно структурно корректен:

| Область | Дополнительные ограничения и ответственный |
|---|---|
| Subjects и KV-ключи | Потребитель сверяет `type` с subject события, `node_id` с адресом команды/статуса или KV-ключом, `meeting_id` с `progress.<meeting_id>` и ключом маршрута |
| Снимок ноды | Агент вычисляет `uplink_avail_mbps=max(0, cap-used)`; API проверяет свежесть по времени **записи KV**, не только `updated_at`. HTTP-здоровье SFU не доказывает готовность Bridge |
| Маршрут и Bridge | API разрешает только звезду: уникальные MR, parent_id равен root_node_id, нет самоссылок. Root неизменен в live. Перед новым назначением обязательны совпадение root_started_at, generation, command_id, bridge_instance_id и свежее подтверждение с observed_at < ready_until ≤ observed_at + 10 с. |
| Личное аудио | Допуск управляемой сессии открывает Top-5 без отдельных grants и сроков. SFU исключает свой голос и выдаёт адресную карту пяти слотов; карта не доказывает RTP. |
| Recorder | Recorder/API сверяют subject, Origin и идентичность записи; свежесть команды/статуса строго менее 10 с, будущее время отклоняется. Lease `start` истекает в `issued_at + 10 с`. `recorded` подтверждает завершённые S3-загрузки и уже полученный PubAck `MEETINGS`; API атомарно фиксирует состояние и `recording_id` в `processed_events`. Подробности ниже |
| Манифест | Recorder и потребители проверяют принадлежность ключей встрече, уникальность ключей и `offset_ms <= duration_ms`. Recorder ограничивает одновременные видеоканалы экраном и камерой; сегментов после переподключений может быть больше двух. Наличие JSON не доказывает завершение загрузки дорожек |
| S3-результат и событие | AI/API сверяют встречу, версию формата, ревизии, логический ключ и загруженный объект; API сверяет также сохранённые метаданные встречи. Для транскрипта `len(segments) == segment_count`; ревизия JSON равна ревизии события и числу в ключе. Для отчёта совпадают `report_revision` и `transcript_revision` с соответствующими полями объекта |
| Содержимое результата | Потребитель проверяет `end_ms >= start_ms`, уникальность `segment_id` и сортировку по `(start_ms, segment_id)`. Таймкоды уже включают смещение от начала встречи. Цитаты отчёта подтверждаются указанной ревизией исходного транскрипта; одна схема отчёта этого не доказывает |
| Повторы и состояния | API атомарно сравнивает текущее состояние, фиксирует результат, состояние и `event_id` до Ack. Повтор после commit не повторяет эффекты; старые ревизии и DLQ не откатывают новые готовые результаты. Отчёт старого транскрипта не завершает анализ нового. Core `progress` не является постоянным состоянием |
| DLQ | Воркер сверяет встречу с `source_event`, сохраняет стабильную идентичность DLQ для исходного события/consumer и получает PubAck перед Term. Схема проверяет соответствие `stage`, `consumer` и вида исходного события, но не факт третьей попытки или PubAck. API сохраняет DLQ до Ack и не перепубликует её |

В контракте `recordings/<meeting_id>/…` — **логический путь**. При обращении к S3: `Bucket=recordings`, `Key=<meeting_id>/…`, то есть удаляется ровно начальный `recordings/`. Проверка регулярного выражения не доказывает, что ID или ревизия внутри пути совпадают с соседними полями, а объект существует и доступен.

### Bridge: Core-протокол этапа 3

Один экземпляр Bridge на каждом MR читает только `bridge.<node_id>.cmd` и пишет в `bridge.<node_id>.status`. `start` содержит два минутных JWT для `bridge:<edge-id>` (`edge-id=node_id`) и одной комнаты `meeting_id`. **На обеих SFU**: `canPublish=true`, `canSubscribe=true`, `canPublishData=false`, `canUpdateOwnMetadata=false`, `hidden=false`, подписанные `vks_origin_id=upstream_node_id` и `vks_bridge_command=command_id`. Upstream обязан быть Root этой встречи; роли MR не фиксируются конфигурацией. Один Bridge обслуживает разные встречи независимо. Bridge видим, но не является человеком. `edge.ws_url` совпадает с `LIVEKIT_URL`; Bridge проверяет привязку и grants, подписи проверяют SFU. Для обеих операций `issued_at <= now < expires_at`, срок команды не более 5 минут и не позже срока JWT. Срок разрешает начать подключение, но не ограничивает продолжительность звонка.

Медиа передаются в обе стороны без перекодирования. Локальный источник Edge идёт на Origin и оттуда на другой Edge; локальный источник Origin — на Edge. Возврат источника в исходную ветвь и повторное зацикливание/дублирование запрещены: нельзя ни возвращать собственные публикации, ни просто отвергать все `bridge:*` на Origin, иначе другой Edge не получит источник. У пересланной дорожки `trackName` — **исходный `user_id`**, `source` сохраняет вид источника. Это единая идентичность для плиток web, Top-5 и Recorder на Origin; приватные слоты в каскад не попадают.

Повтор текущих `command_id` и `generation` возвращает состояние с новым `observed_at`, не перезапускает сессию. Старые поколения и конфликтующие команды отбрасываются. Новый запуск ждёт завершения предыдущего в этой комнате. `ready` требует прежней готовности транспортов и медиа, двух открытых room-control DataChannel и успешной пересылки первого Edge Ready на Origin; RTP для готовности не обязателен. Запуск ограничен 20 с. После отмены пары status и probe не возвращают `ready`, даже пока Disconnect не завершён. Готовность повторяется каждые 2 с с `ready_until = observed_at + 5 с`; `failed` и `stopped` не дают права назначения. Новый процесс создаёт новый `bridge_instance_id` и ждёт команды API; новая команда либо экземпляр требуют нового входа людей Edge. В KV `stopped` без `bridge_instance_id` означает ожидающий подтверждения `stop`, а с ним — закрытую сессию.

Перед выдачей JWT участнику на готовый Edge API дополнительно отправляет тот же `start` как Core request с адресом ответа. Это **только проверка**: Bridge не открывает комнату, а отвечает `ready` в одноразовый inbox лишь для текущей работающей сессии. `allow_responses` разрешает один такой ответ без права публиковать в произвольные `_INBOX.>`. Тайм-аут 250 мс, другой экземпляр или несовпадение команды исключают Edge даже при ещё действующем `ready_until`. Обычные команды без reply и периодические статусы не зависят от запросов участников.

### Реестр MR и закрытый RTC

API_PUBLIC_URL — доверенный публичный http(s) origin браузера без path/query/userinfo (локально http://127.0.0.1:18082). Внешний HTTPS-прокси сохраняет Host/Origin/Upgrade и направляет как /v1/, так и /signal/ в Go API.

LIVEKIT_NODES=mr-1:MR1,mr-2:MR2,mr-3:MR3 задаёт ID и префикс, без фиксированной роли. Для каждого префикса обязательны *_LIVEKIT_API_KEY, *_LIVEKIT_API_SECRET, *_SIGNALING_URL, *_CONTROL_URL, *_CONTROL_TOKEN (≥32 байт), *_RECORDER_ENABLED (boolean). Signal URL доступен API и Bridge, Control URL — только доверенному API. Телеметрия не задаёт адреса или credentials. У каждого MR свои ключи SFU и контрольный секрет. Добавление MR требует своего Node Agent и Bridge с отдельными NATS ACL; LiveKit не получает NATS credentials.

meetings.root_node_id закрепляет Root; recording_node_id отдельно указывает MR с рабочим Recorder. Возможность записи не является ролью. Локально Recorder есть только на mr-1: встречи с автоматической записью требуют этого ресурса; остальные MR взаимозаменяемы для встреч без записи и дочерних связей.

Маршрут version=1 содержит meeting_id, root_node_id, root_started_at, edges и updated_at; ребро содержит node_id, parent_id, generation, command_id, state и при ready bridge_instance_id/observed_at/ready_until. parent_id равен Root, ресурсы уникальны и не ссылаются на себя. generation — только порядок команд Bridge, KV CAS-ревизия — только конкурентные изменения. root_started_at соответствует положительному process_start_time_seconds SFU из nodes.sfu_started_at (при неизвестности null и ресурс не schedulable). Перезапуск Agent не меняет эту величину. Root restart запрещает новые назначения старому маршруту, не восстанавливает права автоматически.

### Сессия, signaling и управление RTC

Браузер получает публичный ws_url API: ws(s)://<API_PUBLIC_URL>/signal/{node_id}, не адрес SFU. SDK вызывает /signal/{mr}/rtc или /signal/{mr}/rtc/v1; соответствующие /validate обслуживаются без захвата сессии. API удаляет внешний префикс, сохраняет SDK query, join_request, reconnect и SID, передаёт текстовые/бинарные кадры, ping/pong и закрытие. SDK JWT в query — секрет: access logs, tracing и ошибки не должны сохранять URL/query. Медиа и DataChannel идут напрямую браузер ↔ MR по WebRTC/TURN.

До upstream API проверяет подпись и срок JWT, пользователя/комнату/MR, live/анонимный срок, текущее назначение и пару Bridge. Upstream берётся только из доверенной конфигурации, не из JWT/телеметрии. Refresh сохраняет подписанные атрибуты и запрет начальной публикации; старый refresh после замены отклоняется. Redirect/roomMoved не позволяет сменить MR. Прямой пользовательский signaling SFU закрыт: иначе браузер обойдёт отзыв API. Bridge, Recorder и административный клиент используют доверенный доступ.

Ручной REST join сохраняет кандидата с новым случайным session_id; выдача кандидата не отключает работающий RTC. В SQL один текущий вход пары (meeting_id,user_id), без пользовательского generation. Первый Upgrade атомарно захватывает попытку и место из 512, обновляет entry_version/join_until. Замена сначала блокирует старые Upgrade и незавершённый upstream, адресно закрывает прежние MR/session/SID и ждёт удаления из Root FIFO; только затем открывает новый upstream. Сетевой обмен идёт вне SQL-транзакции. Неизвестный исход закрытия блокирует замену, но не разрешает второй публикующий транспорт. Ошибка до захвата не вытесняет текущий вход; ошибка после подтверждённого закрытия может оставить пользователя без звонка.

JoinResponse привязывает SID, только RTC ACTIVE добавляет присутствие. Неудачный ICE не создаёт фиктивный Joined/Left. Resume требует ту же сессию/MR/пару/SID, полное SDK-переподключение — безопасное закрытие старого SID в той же логической сессии. Обрыв WSS не доказывает остановку RTP; SQL не является roster. Истечение JWT не обрывает установленный RTC. Участник без дорожек учитывается наравне с публикующим.

Закрытый интерфейс API → MR использует Authorization: Bearer <RESOURCE_CONTROL_TOKEN> (не менее 32 байт), только приватную сеть и ограниченные JSON-тела до 4096 байт:

| POST | Запрос | Успех |
|---|---|---|
| /vks/rtc/inspect | {meeting_id} | {exists,participants:[{user_id,session_id,sid,state}]}; state=pending/connecting/active/closing, только местные люди, включая pre-ACTIVE |
| /vks/rtc/close | {meeting_id,user_id,session_id,sid} | {} после точного закрытия и барьера очистки Root; устаревшая ссылка — no-op |
| /vks/rtc/end | {meeting_id} | {} после terminal fence и локального отзыва публикации; слушатели остаются |

До создания комнаты pending имеет пустой sid, возможен даже при exists=false; connecting/active/closing имеют точный SID. Closing учитывается до завершения фактического RTC shutdown. Остановленный транспорт, ожидающий лишь Left echo Root, уже не занимает место в физическом inspect. Тайм-аут, недоступность и неподтверждённая очистка — ошибка, не пустота и не успех. Bridge, Recorder, виртуальные слоты и удалённая проекция не входят в inspect. API повторяет meeting_lifecycle_deliveries каждому задействованному MR, включая Root; ответ Root не подтверждает применение на детях. End закрывает новые join/resume и отменяет попытки на всех репликах; поздно открытый транспорт также закрывается перед подтверждением задания.

Автозавершение: опрос каждые 5 с, непрерывно подтверждённая пустота 180 с после состоявшейся попытки входа. Учитываются local pre-ACTIVE, люди без треков и незавершённые попытки API; неизвестный ответ или разрыв наблюдений более 10 с сбрасывает окно. Перед SQL end под блокировкой строки повторно проверяются live, entry_version, join_until и отсутствие входа. Истёкшие попытки освобождаются только после сверки MR.

### Единый вход и права

Root конкретной встречи — единственный владелец динамических прав, рук и активного состава. API хранит кандидат/текущее назначение и состояние попытки, но не второй roster или изменяемые права. Удаление Root room/перезапуск теряет оперативное состояние; оно не восстанавливается из SQL. Маршрут привязан к root_started_at из телеметрии sfu_started_at; неизвестное или изменившееся время запуска Root блокирует назначения и Bridge до явного восстановления маршрута.

Браузер посылает reliable `vks.control.request.v2`: `{action:"sync"}`, `{action:"set_hand",raised:bool}` или `{action:"set_permission",user_id,participant_sid,source,allowed:bool}`. Личность задаёт живой транспорт; SFU поглощает topic после штатной транспортной дедупликации. Отправка команды не означает решение Origin: ACK и ожидания применения нет. Изменения `vks.control.state.v2` приходят только от `vks:control` в строгих формах `snapshot`, `participant_joined`, `participant_left`, `hand_changed`, `permissions_changed`, `error` или `room_ended`; JSON не содержит `version`, `epoch`, `revision`, `request_id` или `pending`. Команды — явные присваивания, повтор без изменения не порождает дельту. Отказ `forbidden`, `invalid_request`, `stale_session` или `authority_unavailable` приходит только инициатору без снимка.

Всем доступны отсортированные по ID `roster` и руки, собственная рука и `count`, равный длине списка. Только владелец видит SID и права остальных в `participants`, чужом `participant_joined` и `permissions_changed`; клиент-цель получает фактические grants через SDK. Публикации не определяют присутствие. После connect и SDK Reconnected `sync` получает местный полный снимок; ранний запрос ждёт ACTIVE, Writable и собственного authoritative joined. Снимок больше 65536 байт сначала повторно сериализуется без имён, затем при необходимости делится по 32 записи с `more:true` до последней части. Браузер собирает до 512 уникальных людей атомарно, без обрезания. При reconnect незавершённый снимок отбрасывается, команды отключены до полного sync; они не переигрываются. Неверный авторизованный поток вызывает один свежий sync, повторный сбой восстановления завершает вызов. `room_ended` необратим, в том числе во время sync.

SFU не вызывает API и не подключается к NATS. Подписанный vks_root_started_at обязателен в human и обоих Bridge JWT: положительное конечное Unix-время запуска Root, lossless десятичная строка (FormatFloat f,-1). API берёт его из route.root_started_at; принимающий Root SFU перед Room.Join сравнивает со своим действительным process_start_time_seconds, не с кешем Agent. Поэтому перезапуск Root отвергает старые JWT и Bridge даже до следующего heartbeat. Атрибут сохраняется при refresh, не публикуется в ParticipantInfo и не попадает в браузерный control JSON. API проверяет вход до upstream; SFU локально проверяет подписанные vks_session_id, vks_root_id, доверенные роль/defaults и на дочернем MR vks_bridge_session текущей пары command_id:bridge_instance_id. Межсерверный reliable ordered Protobuf DataChannel — vks.roomcontrol.v2. Root отправляет полный снимок, включая пустой, Child отвечает Ready; после ACTIVE идёт Joined с именем, ролью, defaults и точной session/SID. Нет Reserve/Reservation, ACK успешных команд или NATS fallback.

API повторяет SQL meeting_lifecycle_deliveries через POST /vks/rtc/end на каждом MR, включая Root, до подтверждённого локального отзыва. Terminal fence запрещает поздний вход и resume; слушатели остаются. Ответ Root не доказывает применение на Child. Отсутствие комнаты считается успехом только после исключения позднего входа.

API опрашивает POST /vks/rtc/inspect каждые 5 с, учитывая местных людей до ACTIVE и без треков, плюс незавершённые попытки API. Нужны 180 с непрерывной подтверждённой пустоты после попытки входа; неизвестный ответ/разрыв более 10 с сбрасывает окно. entry_version/join_until и текущий live повторно проверяются под SQL-lock перед end.

Ручной новый session_id сбрасывает руку и временные разрешения к defaults; явный гостевой запрет сохраняется до уничтожения Root room. SDK-восстановление той же сессии сохраняет руку и решения. Потеря Bridge очищает только его Link на Root и закрывает все местные транспорты старой пары, включая pre-ACTIVE. Для новой пары нужен свежий API join; Root-local и другие связи не затрагиваются. API/SQL/NATS-сбой может блокировать новый вход, но не команды установленной пары.

Разрешение микрофона, камеры или экрана никогда не включает устройство автоматически; отзыв прекращает только соответствующий захват и публикацию, не входящее медиа. Системный звук экрана и произвольная публикация клиентских data запрещены; зарезервированный протокол перехватывает SFU и не пересылает участникам.

### Личные аудиослоты

Пять стабильных персональных Opus-слотов `slot:0..4` доступны допущенной управляемой сессии в основной комнате без отдельного аудиоразрешения, JWT, lease, REST `/audio` и продлений. Один `Room.connect` обслуживает видео, публикации и Top-5 без своего голоса. Обычным участникам SFU запрещает исходные микрофоны; Bridge и Recorder получают оригиналы, незаметного fallback нет. Reliable `audio.slots` от `audio:slots` содержит пять исходных user ID или пустых строк, приходит при изменении и каждые 2 с. Это карта источников, не подтверждение получения RTP. При уходе/закрытии сессии вывод очищается; сбой API или NATS сам по себе не выключает звук.

Уровни локальных и Bridge-микрофонов определяются одинаково из RFC6464 текущего RTP, иначе эвристикой Opus без декодирования; Bridge сохраняет расширение. Сохранившийся источник сохраняет слот. Непустые user ID уникальны и не равны получателю; пустые строки могут повторяться.

### Recorder: Core-протокол этапа 3

На каждом Origin работает **один** [Recorder](recorder.md); текущие subjects — `recorder.origin-1.cmd` и `recorder.origin-1.status`. В [ACL](infra/nats/nats.conf) API может отправлять команды этому Origin и читать его статусы; Recorder — читать свои команды и публиковать статусы и `meetings.recorded`. `_INBOX.recorder.>` служит для PubAck. API разрешён `$JS.API.STREAM.MSG.GET.MEETINGS` для проверки события по номеру. Права S3, [топология](infra/nats/topology.json), KV и durable consumers не меняются.

API публикует актуальную команду **раз в 1 с**:

- Общие обязательные поля: `version=2`, `meeting_id`, `node_id`, `recording_id` (UUID), `started_at`, `action`, `issued_at`. Прежний `scenario` строго отвергается.
- Только `start` дополнительно содержит `token`; только `stop` — `ended_at`. `started_at` и `ended_at` — неизменные времена из PostgreSQL, сериализованные в RFC 3339 UTC; `ended_at >= started_at`. Время подключения Recorder не заменяет `started_at`.
- `recording_id` постоянен при повторах, в `start` и `stop`, и равен `event_id`/`Nats-Msg-Id` события записи. Нельзя менять Origin или SQL-времена уже начатой записи. Старые встречи v3 без записи не запускаются задним числом и не получают выдуманный `recording_id`.
- `issued_at` обновляется при повторе. Короткий LiveKit JWT при необходимости перевыпускается: комната `meeting_id`, `hidden=true`, `recorder=true`, `canSubscribe=true`, `canPublish=false`, `canPublishData=false`. Служебный `sub` содержит `:`, недоступный пользовательским идентификаторам API. JWT остаётся только в памяти и Core `start`: никаких токенов в логах, JS, KV, файлах, статусах или ошибках.

Recorder принимает команду только при совпадении subject, Origin и метаданных записи и **`0 <= now - issued_at < 10 с`**. Свежий `start` продлевает разрешение на захват до `issued_at + 10 с`; запоздавший повтор не сокращает этот срок и не создаёт вторую сессию. Если команды перестали поступать, захват прекращается. Новый `start` после паузы открывает новые сегменты. После `stop` или терминального исхода возобновление запрещено. Другой `recording_id` не создаёт вторую запись той же встречи.

Статус обязательно содержит `version=1`, `meeting_id`, `node_id`, `recording_id`, `state`, `observed_at` UTC. Только `recorded` содержит положительное целое `stream_seq`:

1. `recording` — только после фактического подключения к LiveKit.
2. `finalizing` — только после отключения; далее завершаются дорожки, S3-загрузки и манифест.
3. `recorded` — только после успешных загрузок raw и `manifest.json` **и** PubAck `MEETINGS` для `meetings.recorded`, где `event_id=recording_id`; `stream_seq` равен sequence именно этого PubAck. Отправка публикации без PubAck не позволяет объявить `recorded`.
4. `failed` — терминальная неуспешная запись; частичные объекты не объявляются готовыми. `recorded` и `failed` не содержат JWT и не меняют терминальный исход при повторе.

Recorder отвечает текущим статусом на свежую повторную команду. В том числе после завершения повторяет `recorded`/`failed` с **новым `observed_at`**, прежними идентификаторами и тем же `stream_seq` для `recorded`; не переподключается, не загружает объекты заново и не создаёт новое событие. Это позволяет восстановиться после потери Core-статуса или ошибки SQL commit.

API принимает статус только при совпадении subject, Origin, `meeting_id`, `recording_id` сохранённой записи и **`0 <= now - observed_at < 10 с`**. Свежесть на границе ровно 10 с уже недостаточна. Времена в будущем отклоняются, а старый `observed_at` не заменяет новый. Переходы монотонны: `recording → finalizing → recorded` либо `failed`; потеря промежуточного Core-статуса разрешает переход вперёд сразу к следующей фазе/терминальному исходу. Терминальный исход не заменяется другим; запоздалые `recording`, `finalizing`, `failed` не откатывают `recorded`, а `start` после `stop` не возвращает захват.

При свежем `recorded` API читает из `MEETINGS` сообщение с указанным `stream_seq`. Проверяет subject, `Nats-Msg-Id`, `event_id`, встречу, версию 2, время и `manifest_key`. Только затем **одной транзакцией** обновляет встречу и вставляет `recording_id` в `processed_events`. После ошибки commit повтор команды позволяет получить подтверждение снова. Если событие уже истекло (7 суток), номер из статуса не заменяет проверку: требуется восстановить событие и согласовать его номер.

Новые `state.json`, манифест и событие записи имеют `version:2` без сценария. Recorder проверяет версию журнала до сопоставления метаданных: старый или некорректный журнал означает отказ, не создание новой записи вместо него. Восстановление относится к тому же формату; старые завершённые журналы и объекты остаются архивом, а незавершённые операции и PubAck нужно восстановить прежним стеком до переключения.

Это не готовность итогового `recording.webm` и **не замена будущему независимому durable pull consumer `api`**. При его реализации повтор того же `event_id` дедуплицируется по `processed_events`. Core не персистентен и сам по себе не гарантирует восстановление после аварии Recorder.

## 5. Как проверять примеры

### Структурные наборы и спецификации

В обоих файлах `examples/cases.json` поле `schema` разрешается относительно самого файла примеров; проверяется `instance`, а не оболочка случая. Ожидается равенство результата проверки полю `valid`: отрицательный случай должен быть отвергнут. Имена случаев уникальны внутри своего набора.

Из корня репозитория выполните одну команду:

```sh
uv run --python 3.12 --with 'jsonschema[format]==4.23.0' --with 'referencing==0.35.1' --with 'PyYAML==6.0.2' --with 'openapi-spec-validator==0.7.2' python - <<'PY'
import json
from pathlib import Path
from urllib.parse import urljoin

import yaml
from jsonschema import Draft202012Validator, FormatChecker
from openapi_spec_validator import validate
from referencing import Registry, Resource
from referencing.jsonschema import DRAFT202012

roots = [Path('contracts'), Path('services/api/contracts')]
schemas = sorted(p for root in roots for p in root.rglob('*.schema.json'))
docs = {p.resolve().as_uri(): json.loads(p.read_text()) for p in schemas}
for p in schemas:
    Draft202012Validator.check_schema(docs[p.resolve().as_uri()])
for p in [Path('contracts/nats.yaml'), Path('services/api/contracts/openapi.yaml')]:
    docs[p.resolve().as_uri()] = yaml.safe_load(p.read_text())
registry = Registry().with_resources(
    (uri, Resource.from_contents(doc, default_specification=DRAFT202012))
    for uri, doc in docs.items()
)

def refs(value):
    if isinstance(value, dict):
        if '$ref' in value:
            yield value['$ref']
        for child in value.values():
            yield from refs(child)
    elif isinstance(value, list):
        for child in value:
            yield from refs(child)

# Все $ref в текущих схемах и YAML, включая неиспользованные ветви.
# Registry содержит только локальные документы: сетевого загрузчика нет.
ref_count = 0
for uri, doc in docs.items():
    for ref in refs(doc):
        registry.resolver(uri).lookup(ref)
        ref_count += 1

count = 0
case_counts = {}
for root in roots:
    p = root / 'examples/cases.json'
    cases = json.loads(p.read_text())['cases']
    positive = sum(c['valid'] for c in cases)
    case_counts[str(p)] = (positive, len(cases) - positive)
    assert len({c['name'] for c in cases}) == len(cases), p
    for case in cases:
        target = urljoin(p.resolve().as_uri(), case['schema'])
        registry.resolver().lookup(target)
        validator = Draft202012Validator(
            {'$ref': target}, registry=registry, format_checker=FormatChecker()
        )
        errors = list(validator.iter_errors(case['instance']))
        assert (not errors) == case['valid'], (
            str(p), case['name'], [e.message for e in errors]
        )
        count += 1

uri = Path('services/api/contracts/openapi.yaml').resolve().as_uri()
validate(docs[uri], base_uri=uri)
print(f'OK: {len(schemas)} схем Draft 2020-12, {ref_count} $ref, {count} структурных случаев, OpenAPI')
for path, (positive, negative) in case_counts.items():
    print(f'{path}: {positive} положительных, {negative} отрицательных')
shared_cases = json.loads(Path('contracts/examples/cases.json').read_text())
for name in ['recorder_semantic_cases', 'audio_semantic_cases', 'bridge_semantic_cases']:
    print(f'{name}: {len(shared_cases[name])} семантических случаев (этой командой не проверяются)')
PY
```

Команда не требует запущенных сервисов и не меняет файлы проекта. При первом запуске `uv` может загрузить Python и пакеты; для автономного запуска они должны уже находиться в локальном кеше. Схемы проекта и их ссылки читаются с диска, удалённые схемы не скачиваются.

Что означает успешное завершение:

- Все `*.schema.json` в двух каталогах допустимы по метасхеме Draft 2020-12.
- Все `$ref` в этих схемах, OpenAPI и AsyncAPI разрешаются, включая относительные пути и JSON Pointer-фрагменты; ссылки из двух наборов `cases.json` тоже разрешаются.
- Все положительные и отрицательные структурные примеры соответствуют ожидаемому `valid`, с проверкой форматов.
- OpenAPI 3.1 проходит проверку спецификации библиотекой `openapi-spec-validator`.

**Не проверяются:** семантические наборы ниже (`recorder_semantic_cases`, `audio_semantic_cases`, `bridge_semantic_cases`), доступность S3/NATS, ACL, содержимое медиа, HTTP-ответы работающего API, фактические транзакции и порядок Ack. Разрешение ссылок и YAML-разбор [AsyncAPI](contracts/nats.yaml) — не полная проверка спецификации AsyncAPI 3.0. Для неё нужна официальная схема/валидатор AsyncAPI; в этой автономной команде они не загружаются. Версия языка AsyncAPI не проверяется метасхемой Draft 2020-12 для payload-схем.

### Примеры аудио и двунаправленного Bridge

В общих `cases` случаи аудио и отрицательные варианты проверяют форму нативного разрешения, обязательные поля, версию, идентификаторы, SID сессии, UTC, запрет лишних полей и форму `sources`: ровно пять строк с допустимыми ID или пустым значением. `uniqueItems` намеренно нет: несколько пустых слотов корректны. Непустые дубликаты и собственный голос отклоняются семантически, а не схемой.

`audio_semantic_cases` проверяются отдельно, не командой выше:

1. Взять `instance` случая `base_case` из `cases`, применить `instance_patch` как JSON Merge Patch RFC 7396. Итог остаётся структурно валидным.
2. Если не указано иначе, subject — `audio.edge-1.grant`, локальная нода `edge-1`, встреча активна, доступ разрешён, последняя нода join — `edge-1`, пользователь — `listener`. Время и текущий SID сессии берутся из случая и его контекста; grant должен соответствовать этой сессии и 15-секундному сроку.
3. `context` дополняет исходное состояние/транспорт: прежний lease, REST-auth/последний join, текущую сессию либо отправителя/topic/reliable data. Оно не передаётся в NATS. Для карты слотов владелец `listener`, источник data `audio:slots`, topic `audio.slots`, reliable=true и основная комната по умолчанию правильны.
4. Сопоставить принятие с `valid`, эффекты с `expected`: подтверждение SFU, session-bound lease, срок и прекращение RTP, отказ для старого SID, отсутствие своего голоса, стабильность слотов и reliable-отправку каждые 2 с. Отказ не продлевает lease; аудио-JWT и дополнительная комната не создаются.

`bridge_semantic_cases` используют `base_case=bridge-start` и такие же Merge Patch-правила. По умолчанию subject `bridge.edge-1.cmd`, `now=issued_at+1 с`; оба JWT минутные, `sub=bridge:edge-1`, комната `meeting_id`, publish+subscribe=true, publishData/hidden=false, canUpdateOwnMetadata=false, `attributes.vks_origin_id=upstream_node_id` и `attributes.vks_bridge_command=command_id`. `jwt_patch.upstream` / `jwt_patch.edge` меняет grants или атрибуты. `context` с `source_node`, `destination_node`, `path`, `track_name`, `source_user_id` задаёт наблюдаемую пересылку, `expected` — необходимость передачи и запрет обратной петли. Проверяющий наблюдает обе SFU и другой Edge, а не только финальный JSON. Наборы — спецификация для адресных тестов потребителей, **не исполненные проверки или результаты измерений**.

### Примеры Recorder

В общих `cases` случаи `recorder-*` и `reject-recorder-*` проверяют только структуру: обе команды, четыре статуса, обязательные поля, версию, UTC, UUID, взаимоисключение `token`/`ended_at`, запрет лишних полей и наличие положительного целого `stream_seq` **только** у `recorded`. Общая схема Recorder участвует в том же обходе `$ref` и проверке Draft 2020-12. Счётчики команды выше вычисляются из файлов, а не задаются вручную; семантические случаи не включаются в число структурных.

`recorder_semantic_cases` в том же файле — отдельная спецификация поведения, **не исполняемый тест** приведённой команды:

1. Найти структурный `base_case` в `cases`, применить `instance_patch` как JSON Merge Patch RFC 7396 (при отсутствии — без изменений).
2. Полученный payload должен оставаться структурно валидным. `subject`, `now` и `context` задают транспорт, время и предысторию; контекст не является частью передаваемого JSON.
3. Проверить свежесть, принадлежность записи, lease, порядок фаз и наличие PubAck/commit. Сопоставить семантическое принятие с `valid` и все эффекты с `expected`. Отказ не должен продлевать lease или менять SQL/сессию.
4. Для повторов и ошибок наблюдать действия обработчика: число подключений/публикаций, завершённые загрузки, PubAck, SQL-транзакцию и уведомление после commit. Проверка одного конечного payload этого не доказывает.

Набор охватывает границу 10 с, будущее время, lease от `issued_at`, перестановку `start` после `stop`, подмену идентификаторов/метаданных, преждевременные статусы, отсутствие PubAck, терминальные повторы, монотонность, commit и дедупликацию. В реализации Recorder/API эти случаи должны стать входами адресных тестов обработчиков.

Единый положительный пример отчёта — `s3-report-meeting`, события — `analyzed-meeting`; прежние специализированные формы не поддерживаются. `s3-report-empty` задаёт допустимые пустые массивы. У темы обязательны `title`, `summary`, `start_ms`, `end_ms`; `questions` и `quotes` используют общий тип цитаты. Поля `base_case`, `event_case`, `artifact_case` нужно отдельно разрешать по именам наборов: структурный скрипт не исполняет эти связи и семантические случаи.

### Семантические наборы: пример `meetings.transcribed`

В [общих структурных примерах](contracts/examples/cases.json) случай `transcribed` описывает реальный тип события `meetings.transcribed`: встреча `mtg_9f2a1c`, `version=2`, `transcript_revision=1`, ключ `recordings/mtg_9f2a1c/transcripts/1.json`, `segment_count=234`. Случай `s3-transcript-meeting` — объект той же встречи и ревизии с **одним** сегментом. Каждый по отдельности структурно валиден, но их пара не согласована.

[Семантический набор](contracts/examples/semantic-cases.json) специально использует это различие:

1. Найти исходные случаи по `event_case` и `artifact_case` в соседнем `cases.json`, взять их `instance`.
2. Независимо применить `event_patch` / `artifact_patch` как JSON Merge Patch RFC 7396: объекты объединяются рекурсивно, `null` удаляет поле, массив заменяется целиком; исходные случаи не изменять.
3. Проверить получившиеся событие и объект по их исходным структурным схемам. Здесь даже семантически отрицательные пары должны проходить структурную проверку.
4. Вывести ожидаемый логический путь из встречи и ревизии. Сверить его с событием, фактический `object_key` — с S3 Key без имени бакета. Если `object_key` не указан, получить его удалением начального `recordings/` из пути события.
5. Проверить совпадение встречи, версии формата и ревизии, число сегментов, времена, уникальность и порядок. Результат **этих дополнительных проверок** сравнить с `valid`; `reason` поясняет ожидаемое правило.

Так, `accept-full-transcript` заменяет `segment_count` на `1` и ожидает принятие с `Key=mtg_9f2a1c/transcripts/1.json`. `reject-segment-count-mismatch` не меняет `234`: структуры корректны, но пара должна быть отклонена. В `reject-inverted-segment-time` оба времени неотрицательны, поэтому схема их принимает, однако `end_ms < start_ms` требует отказа. Аналогично проверяются отчёты и их связь с ревизией транскрипта. Проверка достоверности цитат дополнительно требует сам исходный транскрипт: пара событие/отчёт его не заменяет.

[Набор импорта API](services/api/contracts/examples/import-cases.json) проверяется иначе: `event_case` берётся из общих структурных примеров, к событию применяется Merge Patch, а `before` и `seen_event_ids` задают исходное сохранённое состояние. Для заданных исходов `s3` и `commit` обработчик должен дать все эффекты из `expected`, включая отсутствие запрещённых эффектов:

- `import-before-ack`: после валидного S3 и успешного commit сохраняются результат и `event_id`, затем разрешён Ack.
- `redelivery-after-commit-before-ack`: уже сохранённое событие подтверждается без чтения S3 и повторных изменений.
- `old-transcript-does-not-overwrite` и случаи старого отчёта/DLQ: текущая новая проекция не откатывается.
- Ошибка S3, валидации или commit: нет сохранённого `event_id`, успешного Ack или Term; повторная доставка возможна в пределах хранения потока.
- `dlq-is-persisted-not-republished`: DLQ сохраняется транзакционно, но `publish_dlq=false`, как и во всех остальных случаях API.

Эти два семантических файла сейчас являются спецификацией ожидаемого поведения, не готовым исполняемым тестом. Их можно разобрать по описанным шагам вручную; при реализации потребителей они должны стать входами тестов семантического валидатора и обработчика. Проверка одного конечного JSON не докажет порядок commit/Ack: для этого тест обработчика должен наблюдать последовательность действий и отсутствие побочных эффектов при ошибке.
