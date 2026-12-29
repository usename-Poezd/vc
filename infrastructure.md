# Инфраструктура: запуск и обслуживание

Репозиторий содержит только инфраструктуру. Исходников приложений и Dockerfile для них здесь нет. Заранее загрузите совместимые образы LiveKit, Bridge, Node Agent и Recorder. Имена образов задаются в `.env`; значения по умолчанию приведены в `.env.example`.

## Локальный стенд

Нужны Docker Engine, актуальный Docker Compose с поддержкой `include`, `extends`, `!reset`, `!override`, `configs.content`, а также Make и OpenSSL.

```sh
make init
# При необходимости измените адреса и имена образов в .env.
make config
make up
```

`make init` создаёт `.env` из шаблона, дополняет отсутствующие настройки и заполняет пустые секреты. Повторный запуск сохраняет уже выданные значения. Существующие устаревшие ключи из `.env` не удаляются, но текущие конфигурации их не используют. Не публикуйте `.env` и не копируйте его целиком на отдельные хосты.

`compose.yaml` запускает один MR: `livekit`, `bridge`, `node-agent`, `prometheus`. Независимый `recorder` использует только NATS и S3. PostgreSQL, NATS и RustFS подключаются через отдельные Compose-файлы. Инициализаторы `nats-init` и `storage-init` готовят брокер и хранилище. Bridge и Node Agent ждут NATS, Recorder ждёт NATS и S3. PostgreSQL запускается без прикладных ролей и миграций.

Сети разделены:

- `media`: LiveKit, Bridge, Node Agent и Prometheus.
- `private`: NATS, RustFS, их инициализаторы, Bridge, Node Agent и Recorder.
- `database`: только PostgreSQL.

В локальном стенде контейнеры не используют сеть хоста. Node Agent читает сетевые показатели LiveKit через `NIC_SOURCE=livekit_metrics`. LiveKit не получает доступа к брокеру или хранилищу. Контейнеры подключаются к NATS и S3 по внутренним адресам без TLS. Монтировать сертификаты здесь не нужно. Не подключайте недоверенные контейнеры к `private`.

PostgreSQL доступен на `127.0.0.1:${POSTGRES_PORT}` (по умолчанию 15432), Prometheus на `http://127.0.0.1:19090`. Signaling и метрики LiveKit по умолчанию опубликованы только на loopback. Порты и адреса LiveKit задаются через `MR_*`. Для внешнего медиатрафика настройте достижимый `MR_NODE_IP`, `MR_MEDIA_BIND_IP` и firewall. Не открывайте signaling/control LiveKit в публичную сеть.

```sh
docker compose ps
docker compose logs --tail 50 livekit bridge node-agent prometheus recorder
docker compose logs --tail 50 nats-init storage-init
make down
```

`make up` собирает только инфраструктурные образы NATS и инициализаторов. Образы приложений должны быть подготовлены заранее. Команда не удаляет контейнеры прежних сервисов автоматически. `make config` проверяет декларации локального и отдельных стеков, но не подтверждает работоспособность приложений, запись или доставку событий.

## Отдельный MR

`compose.mr.yaml` содержит только LiveKit, Bridge, Node Agent и Prometheus. Создайте отдельный `mr.env` с настройками `MR_*` из шаблона. Передайте этому хосту только его учётные данные NATS и сертификат CA брокера. `MR_ID` должен совпадать с идентификатором в ACL брокера.

```sh
docker compose --env-file mr.env -f compose.mr.yaml config -q
docker compose --env-file mr.env -f compose.mr.yaml up -d --wait
```

Отдельный MR рассчитан на Linux. Bridge, Node Agent и Prometheus используют сеть хоста. Node Agent читает счётчики интерфейса `MR_NIC_INTERFACE`. LiveKit остаётся в собственной контейнерной сети. Для внутреннего signaling укажите IPv4 VPN в `MR_SIGNAL_BIND_IP`, ограничьте доступ доверенными клиентами и Bridge. Метрики и Prometheus слушают loopback. `MR_NATS_HOST` должен совпадать с SAN сертификата; `MR_NATS_CA_PATH` указывает сертификат CA. Подключение к брокеру использует TLS.

## Отдельный Recorder

`compose.recorder.yaml` не зависит от MR, LiveKit или его учётных данных. Создайте `recorder.env` с настройками `RECORDER_*`, `NATS_RECORDER_PASSWORD` и `S3_RECORDER_SECRET_ACCESS_KEY`. Укажите доступные адреса NATS с TLS и S3 с HTTPS. Для них можно использовать разные сертификаты CA.

```sh
docker compose --env-file recorder.env -f compose.recorder.yaml config -q
docker compose --env-file recorder.env -f compose.recorder.yaml up -d --wait
```

Не копируйте учётные данные администраторов NATS и RustFS в MR или Recorder. Файлы `compose.postgres.yaml`, `compose.nats.yaml`, `compose.storage.yaml` можно запускать независимо. Брокер и S3 в них доступны только внутри закрытой Docker-сети. Для удалённых клиентов настройте защищённый доступ по адресам, указанным в конфигурациях MR и Recorder.

## Данные и остановка

Тома `postgres-data`, `nats_data`, `rustfs-data`, `recorder-data` и `prometheus-data` сохраняются при `docker compose down`. Recorder хранит незавершённые загрузки в `/spool`. Перед обслуживанием дождитесь их завершения и сделайте согласованные резервные копии PostgreSQL, JetStream, S3 и spool.

Очистка конфигураций не удаляет существующее состояние. Инициализаторы не отзывают прежние IAM-права RustFS и не удаляют сохранённые потоки или consumers NATS. При обновлении потока сохраняются его прежние subjects. Минимальная топология без исторических настроек получается только на новых изолированных томах; не удаляйте рабочие данные ради такой проверки.

Не используйте `down -v`, не удаляйте существующие тома и не меняйте имя проекта Compose без плана переноса данных. Изменение пароля в `.env` не меняет автоматически пароль уже созданного пользователя PostgreSQL. Не останавливайте LiveKit с активными комнатами. Сначала остановите Node Agent, чтобы прекратить новые назначения, затем дождитесь завершения медиасессий и записи. Проверки конфигураций не заменяют проверку восстановления данных и работы совместимых образов.
