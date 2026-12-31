# Инфраструктура ВКС: запуск и обслуживание

Media Resource (MR) объединяет LiveKit, Bridge и Node Agent. Роль Root определяется маршрутом конкретной встречи, не конфигурацией узла: один ресурс может быть Root для A и Child для B. Recorder — отдельная возможность MR, а не синоним Root. В локальном стенде три MR, Recorder установлен только на mr-1.

Браузер использует REST и signaling Go API; WebRTC идёт непосредственно к выбранному MR/TURN. LiveKit не имеет NATS-соединений, credentials, подписок, публикаций или зависимости запуска от nats-init. API, Bridge, Agent, Recorder и обработчики записей сохраняют собственный брокерный доступ. Живые руки/права/состав принадлежат Root room, не SQL/NATS.

## 1. Быстрый старт на одном ПК

Из корня репозитория, после установки Docker Engine 28+, актуального Compose с include/!reset/!override и Make/OpenSSL:

~~~sh
make config
make up
docker compose ps -a
curl -fsS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:18081/healthz
docker compose exec -T livekit-mr1 wget -qO- http://127.0.0.1:7880/
~~~

make config дополняет .env и проверяет Compose; make up собирает сервисы и применяет Goose. postgres-init/api-migrate/nats-init/storage-init должны завершиться с кодом 0. Health API 204 не подтверждает доступность маршрута или WebRTC. Откройте http://127.0.0.1:18082. Signaling/метрики SFU не опубликованы на хосте, поэтому curl localhost:7880 с хоста больше не используется. Для существующей установки сначала выполните процедуру перехода ниже. make down сохраняет тома; down -v удаляет данные.

### Секреты и параметры

.env не хранится в Git. Не публикуйте docker compose config без -q: результат содержит секреты. API_JWT_SECRET не передаётся MR. Для каждой SFU отдельные LIVEKIT_API_KEY/SECRET и RESOURCE_CONTROL_TOKEN ≥32 байт; API получает соответствующие *_CONTROL_TOKEN из доверенного реестра. На медиа-хост передавайте только его собственные ключи, пароль Agent/Bridge и при наличии Recorder его S3/NATS credentials, не полный control .env.

API_PUBLIC_URL — доверенный публичный http(s) origin браузера без path/query/userinfo (локально http://127.0.0.1:18082). Внешний HTTPS-прокси сохраняет Host/Origin/Upgrade и направляет как /v1/, так и /signal/ в Go API.

LIVEKIT_NODES=mr-1:MR1,mr-2:MR2,mr-3:MR3 задаёт ID и префикс, без фиксированной роли. Для каждого префикса обязательны *_LIVEKIT_API_KEY, *_LIVEKIT_API_SECRET, *_SIGNALING_URL, *_CONTROL_URL, *_CONTROL_TOKEN (≥32 байт), *_RECORDER_ENABLED (boolean). Signal URL доступен API и Bridge, Control URL — только доверенному API. Телеметрия не задаёт адреса или credentials. У каждого MR свои ключи SFU и контрольный секрет. Добавление MR требует своего Node Agent и Bridge с отдельными NATS ACL; LiveKit не получает NATS credentials.

meetings.root_node_id закрепляет Root; recording_node_id отдельно указывает MR с рабочим Recorder. Возможность записи не является ролью. Локально Recorder есть только на mr-1: встречи с автоматической записью требуют этого ресурса; остальные MR взаимозаменяемы для встреч без записи и дочерних связей.

## 2. Сети и адреса

| Путь | Кто имеет доступ |
|---|---|
| Web :18082, /v1 и /signal | Браузер через HTTPS в эксплуатации; оба префикса идут API |
| API :18081 (loopback) | Локальная диагностика; внешнему браузеру отдельная публикация не нужна |
| mr1/2/3 signaling+management :7880/:7980/:8080 | Только API, Bridge, Recorder и локальные health checks; не публичный reverse proxy |
| Метрики :6789/:6790/:6791 | Agent/Prometheus, не Интернет |
| NATS :4222 | Только собственные роли API/Agent/Bridge/Recorder/workers; SFU не имеет credentials |
| PostgreSQL :15432 loopback | Разработка; штатно только API/мигратор через database network |

У каждого MR своя сеть mr1-media/mr2-media/mr3-media. API подключается к ним через конфигурацию среды, Bridge должен достигать своего MR и Root любой встречи. SFU не подключается к private (broker/storage) или database. Recorder подключается только к MR с recording capability и хранилищу. Между API и SFU в распределённой установке используется приватный VPN либо защищённый внутренний HTTPS; Bearer control token не заменяет сетевую изоляцию.

| MR | ICE TCP | ICE UDP локально | TURN UDP | ICE UDP выделенного хоста |
|---|---|---|---|---|
| mr-1 | 7881 | 50000–50255 | 3478 | 50000–50999 |
| mr-2 | 7981 | 51000–51255 | 3479 | 51000–51999 |
| mr-3 | 8081 | 52000–52255 | 3480 | 52000–52999 |

ICE/TURN доступны клиентам и Bridge, signaling/control закрыты. Сохраняйте UDP-порты при NAT 1:1, проверяйте конфликт с ip_local_port_range и добавляйте диапазон в ip_local_reserved_ports, сохраняя прежние резервы. TURN relay-диапазоны остаются локальными и не публикуются. NODE_IP — доступный клиентам IPv4; *_MEDIA_BIND_IP — адрес интерфейса для media/TURN. Для удалённых клиентов настройте доступные ICE адреса, firewall и TLS публичного API.

## 3. Инициализация данных и права

PostgreSQL: postgres-init создаёт роли; api-migrate выполняет Goose от api_migrator; api имеет DML без DDL, воркеры не имеют SQL. Применённые миграции не переписываются. 00010 отделяет root_node_id от recording_node_id и вводит SQL media sessions без пользовательского generation. Версии сохраняются в goose_db_version; make migrate применяет новые версии. До миграции сохраните БД; services/api/adopt.sql предназначен только для принятия старой схемы её мигратором.

NATS: nats-init создаёт/обновляет топологию без сброса потребителей. nodes: TTL 10 с, History 1, heartbeat 2 с. room_routes: History 1 без TTL, только API Create/CAS. MEETINGS хранит 7 суток, лимит 1 ГиБ, отдельные durable pull media/asr/ai/api. ACL обновляются пересборкой образа, не простым restart. Node пишет только свой ключ; Bridge читает bridge.<self>.cmd и пишет bridge.<self>.status, адресный readiness reply ограничен allow_responses. Recorder только на MR с capability. У LiveKit нет NATS account, permissions inbox или roomctl subjects. JWT не сохраняются в KV/JetStream и журналах.

### RustFS

[storage-init](infra/storage/init.py) создаёт приватный бакет `recordings` и применяет [IAM-политики](infra/storage/policies/). При обнаружении существующей bucket policy он останавливается, не перезаписывая её. Используйте выделенное хранилище, регион `us-east-1`, адресацию path-style. Например, для `recordings/mtg_001/transcripts/1.json` запрос содержит `Bucket=recordings` и `Key=mtg_001/transcripts/1.json`.

| Роль / S3 Access Key ID | Чтение | Запись |
|---|---|---|
| Recorder / `recorder` | Нет | Исходники и `manifest.json` |
| Media / `media` | Исходники и манифест | `recording.webm` |
| ASR / `asr` | OGG и манифест | `transcripts/*.json` |
| AI / `ai-orchestrator` | Транскрипты | `reports/*.json` |
| API / `api` | Итоговый WebM, транскрипты и отчёты | Нет |


## 4. Развёртывание на разных хостах

Control: задайте CONTROL_VPN_IP и MR1/2/3_VPN_IP (приватные IPv4, не wildcard), API_PUBLIC_URL внешнего origin. Поместите server.crt/server.key/ca.crt в tls/; SAN включает DNS:nats и VPN адрес подключения. Ключ доступен только нужным root-контейнерам. Разрешите 4222 только доверенным media-хостам, 9443 S3 только Recorder; PostgreSQL не публикуется. Внешний HTTPS-proxy направляет /v1/ и /signal/, сохраняет Host/Origin/Upgrade и не пишет query в access logs.

~~~sh
docker compose -f compose.control.yaml up --build --wait
# Отдельный MR1-хост:
docker compose -f compose.mr1.yaml -f compose.mr1-host.yaml up --build --wait
# На MR2 и MR3 соответственно:
docker compose -f compose.mr2.yaml -f compose.mr2-host.yaml up --build --wait
docker compose -f compose.mr3.yaml -f compose.mr3-host.yaml up --build --wait
~~~

Host-профили используют Linux host networking. Задайте собственные MRn_VPN_IP, MRn_NODE_IP, MRn_MEDIA_BIND_IP, MRn_UPLINK_CAP_MBPS, NIC_INTERFACE, AGENT_NATS_HOST и секреты. Сигналинг/management SFU привязан к loopback и VPN: firewall разрешает эти порты только API и служебным Bridge/Recorder. SFU не получает CA брокера/NATS_PASSWORD; CA нужен Agent/Bridge/Recorder. VPN должен обеспечивать достижимость любого Root для Bridge, включая двунаправленный ICE; API registry указывает приватные адреса MR. Нельзя открывать прямой SFU пользовательский signaling через публичный TLS proxy.

## 5. Проверки и диагностика

~~~sh
docker compose logs --tail 50 api livekit-mr1 livekit-mr2 livekit-mr3
docker compose logs --tail 50 bridge-mr1 bridge-mr2 bridge-mr3 node-agent-mr1 node-agent-mr2 node-agent-mr3 recorder
~~~

no_capacity: проверить свежий Node Agent, sfu_started_at, uplink и соответствие route/Bridge command/instance. Подмена адреса в KV не исправляет trusted registry. После restart Root не выбирайте новый Root для live автоматически: оперативное состояние потеряно, root_started_at fence требует явного восстановления маршрута/новой встречи.

Drain: остановите только node-agent-mrN; он пытается подтвердить draining перед выходом. Если брокер недоступен, дождитесь TTL 10 с и прекращения новых назначений. Действующие комнаты остаются на MR; дождитесь завершения всех его Root- и Child-комнат, pending API attempts, lifecycle deliveries и записи, затем останавливайте Bridge/SFU. После обслуживания запустите SFU/Bridge/Agent, дождитесь свежих метрик. Restart Root активного звонка не является безопасным drain. Подписанный vks_root_started_at обязателен в human и обоих Bridge JWT: положительное конечное Unix-время запуска Root, lossless десятичная строка (FormatFloat f,-1). API берёт его из route.root_started_at; принимающий Root SFU перед Room.Join сравнивает со своим действительным process_start_time_seconds, не с кешем Agent. Поэтому перезапуск Root отвергает старые JWT и Bridge даже до следующего heartbeat. Атрибут сохраняется при refresh, не публикуется в ParticipantInfo и не попадает в браузерный control JSON.

Отказ административной связи означает неизвестное присутствие/отзыв: нельзя считать комнату пустой или подтверждать замену. При изоляции мгновенный отзыв на недоступном MR не гарантируется; API запрещает будущий вход и повторяет доставку. Потеря API/WSS не доказывает остановку RTP; reconnect зависит от восстановления proxy. Без NATS установленные Bridge DataChannel продолжают управление, но новые маршруты/пары могут быть недоступны.

### Переход на единые права и формат 2

Вариант B — несовместимый cutover без совместимости Bridge v1/v2. Старые live-комнаты нельзя подключать к новому MR. Допустим только полный drain или физически изолированный старый пул с прежними API, БД/схемой, KV, credentials и ingress до окончания звонков. Один маршрут/комната никогда не смешивает версии. Маршруты старого формата не принимаются новым API.

1. Закройте новые create/start/join и внешние signaling Upgrade на старом ingress. Штатно завершите встречи прежним API, дождитесь отключения/выхода людей, остановки Bridge и terminal записей. Сверьте lifecycle deliveries: недоступный узел — неизвестность, а не успешное завершение. Не останавливайте Recorder с незавершёнными загрузками.
2. Дождитесь recorded/failed и подтверждённого PubAck MEETINGS. Старый spool с неопределённым PublishedAt/Seq восстанавливайте старым стеком; не имитируйте успех и не переписывайте event_id. Остановите старые API/proxy/Bridge/Recorder/Agent и другие писатели. Сохраните версии образов, прежние ACL/config/secrets, полный SQL dump, recorder-data/spool, границу и backup JetStream/KV, архивы S3. Не используйте down -v.
3. До изменения БД проверьте восстановление резервной копии на изолированном пуле. Goose 00010_media_sessions.sql требует отсутствия live: добавляет root_node_id (backfill из прежнего recording_node_id), удаляет пользовательский meeting_participants.generation и создаёт meeting_media_sessions/meeting_media_assignments. 00007 и прочие применённые миграции не переписываются. entry_version, join_until и meeting_lifecycle_deliveries сохраняются. Рабочая роль api получает только новые DML-права; DDL остаётся мигратору.
4. Старые rooms.* в KV room_routes после сохранения backup удалите адресно через административный KV-клиент, когда ни один старый писатель уже не работает. Не переносите в новый маршрут origin_node_id/upstream_node_id или старую готовность. Дождитесь свежих nodes.* новой схемы (TTL 10 с); не используйте снимки с role/public_ws_url. Новые маршруты создаёт API с root_node_id/root_started_at и edges.parent_id. Старую SQL/S3/JetStream историю встреч и результатов не изменяйте, не удаляйте и не переиздавайте от её имени события.
5. Подготовьте mr-1/mr-2/mr-3 и доверенный реестр API, отдельные SFU keys/control tokens; Recorder включён только там, где он установлен. Пересоберите NATS ACL: удалить SFU audio-* credentials, permissions inbox и roomctl subjects; сохранить нужные Bridge/Agent/Recorder/API права. Удалите SFU NATS secrets, CA mounts, зависимости nats-init и broker network, не затрагивая другие сервисы. Закройте публичный прямой SFU signaling, проверьте внутренний доступ Bridge/Recorder/API и публичные ICE/TURN.
6. Примените миграции и согласованно запустите API/proxy, SFU, Bridge v2, Agent, Recorder и web. API_PUBLIC_URL должен соответствовать внешнему origin; HTTPS-прокси направляет /v1/ и /signal/. Не открывайте входы до проверки обоих SDK путей, validate без захвата, refresh/resume/full reconnect, stale JWT/MR substitution, exact-close/end, повторной доставки, лимита 512 и отсутствия ложной пустоты. Проверка запуска SFU без брокера и сетевых попыток NATS отдельная от запуска всего стека.
7. До открытия трафика проверьте Top-5 без своего голоса, камеру, экран, запись, права и восстановление snapshot. Сохраните фактические результаты; приведённый порядок не является утверждением об уже выполненной проверке. После открытия создавайте новые meeting ID.

**Откат.** До применения 00010 и несовместимых ACL можно вернуть сохранённые образы/ingress изолированного старого пула, не смешивая его с новым. После миграции простого отката образа недостаточно: остановите новые входы, drain новых комнат и писателей, сохраните новые данные и восстановите согласованный старый snapshot SQL/KV/ACL/config/spool либо выполните проверенную обратную миграцию в изолированной копии. Goose Down 00010 возвращает колонку generation со значением 1 и удаляет новые session tables/root_node_id, но не восстанавливает прежние поколения, RTC, динамические права или сведения о незавершённых попытках. Поэтому Down сам по себе не даёт безопасного live-rollback. Не переигрывайте завершённые записи; согласуйте offsets JetStream и spool с выбранной точкой восстановления. Возврат требует согласованных API/SFU/Bridge/Agent/web и сети. До подтверждения восстановления новые входы закрыты.

## 6. Исторические результаты

Следующие отчёты относятся к прежнему двухузловому стенду и его образам/именам сервисов; это не подтверждение проверок варианта B и не текущие инструкции запуска.

## 6. Что проверено на этапе 1

Результаты ниже относятся только к историческим проверкам этапа 1, **не подтверждают конференцию, двунаправленный каскад или личные аудиослоты**. `make config` проверяет только конфигурации Compose, а не работу сервисов.

| Область | Проверенный результат |
|---|---|
| Compose и конфигурация | Проверены четыре варианта Compose, генерация и повторное дополнение `.env` без смены секретов, чистый и повторный запуск локального стенда. Отдельная конфигурация Control поднята с тестовыми сертификатами. |
| LiveKit и Prometheus | Обе SFU ответили по HTTP и отдали метрики, оба Prometheus видят свои цели. TURN на обоих UDP-портах ответил требованием аутентификации на запрос Allocate. |
| PostgreSQL | Проверены чистая установка, откат на временном томе, повторное применение, обновление прежней схемы с сохранением встречи, сегмента и отчёта, владелец таблиц, запрет DDL для API, удаление ролей воркеров, русский поиск и защита от повторного `event_id`. |
| Изоляция и TLS | В контейнере `storage-init` нет SQL-паролей и DNS-имён PostgreSQL. Проверены TLS NATS, подписанные S3-запросы через HTTPS и закрытие административных путей. |
| NATS | Проверены KV Watch и CAS, исчезновение heartbeat при сохранении маршрута, запреты записи чужого ключа и доступа к чужим ответам, команды Bridge, независимая доставка и Ack. Потребитель API дочитал пять типов событий и сохранил позицию после повторной настройки брокера. |
| RustFS | Проверены повторная инициализация, сохранение существующей bucket policy, права пяти ролей, вложенные префиксы, multipart, подписанные GET/Range и PUT, запреты анонимного доступа, admin, list и delete. |
| [Контракты](contracts.md) | Проверены OpenAPI, AsyncAPI, соответствие топологии, 10 JSON Schema и 67 структурных примеров. Дополнительно сверены 16 пар «событие — объект», а также ссылки и правила Ack в 11 сценариях импорта. Это не исполнение обработчика API. |

## 7. Проверка подключений на этапе 2

`/healthz` не проверяет наличие свободного SFU. Выполните [пример создания встречи и входа](api.md#пример-на-локальном-стенде). Для планового обслуживания останавливайте сначала только `node-agent-origin` или `node-agent-edge`: `docker compose stop node-agent-origin`. Убедитесь, что API больше не назначает участников на эту ноду. Дождитесь завершения активных звонков, только потом останавливайте её LiveKit. Для возврата агента — `docker compose start node-agent-origin`. После прогрева проверяйте повторный `join` для активной встречи.

**За пределами этих проверок:** медиа через TURN, разные физические хосты, каскадирование, запись, импорт результатов и нагрузочные эксперименты. Их нельзя подтвердить проверками доступности контейнеров.
