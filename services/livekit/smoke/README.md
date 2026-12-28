# Проверка SFU в настоящем Chromium

Проверяются собственные SFU, настоящий Bridge, надёжные DataChannel браузера,
WebRTC и декодированный Opus. Только API-допуск заменён небольшой фикстурой
NATS Core. Команды, состояние комнаты, права, поднятые руки и интерфейс берутся
из настоящих SFU и web. Нельзя запускать на общем или пользовательском стенде:
фикстура подписывается на `roomctl.api.admit.*` своего NATS.

## Отдельное окружение

Нужны Node.js 22+, Chromium, установленный `agent-browser`, зависимости
`services/web` из lockfile (`npm ci` в этом каталоге). Используется
`livekit-client` строго 2.26.3 и сборка настоящих `RoomControl` и `enterRoom`
через esbuild в памяти, без изменения web/dist.

Перед работой с браузером прочитайте установленную инструкцию:

```sh
agent-browser skills get core
```

Соберите обе программы отдельно, в один приватный каталог. Значение `D`
передайте во все терминалы:

```sh
D=$(mktemp -d)
printf '%s\n' "$D"
services/livekit/livekit-go.sh build -o "$D/sfu" ./cmd/server
(cd services/bridge && sh sdk-go.sh build -o "$D/bridge" ./cmd/bridge)
```

Запустите отдельный NATS на свободном loopback-порту:

```sh
nats-server -a 127.0.0.1 -p 14222
```

Две SFU запускаются в разных терминалах, с отдельными сигналингом, RTC TCP и
диапазонами ICE UDP. Даже для этого NATS без аутентификации требуется непустой
`NATS_PASSWORD`. Короткие таймауты нужны для проверки реального удаления комнаты.

```sh
NODE_ID=origin-1 NATS_URL=nats://127.0.0.1:14222 NATS_PASSWORD=smoke \
  "$D/sfu" --dev --config-body 'port: 17880
bind_addresses: [127.0.0.1]
rtc: {node_ip: 127.0.0.1, enable_loopback_candidate: true, tcp_port: 17881, port_range_start: 20000, port_range_end: 20255}
audio: {update_interval: 100}
room: {empty_timeout: 1, departure_timeout: 1, enabled_codecs: [{mime: audio/opus}, {mime: video/vp9}]}'
```

```sh
NODE_ID=edge-1 NATS_URL=nats://127.0.0.1:14222 NATS_PASSWORD=smoke \
  "$D/sfu" --dev --config-body 'port: 18880
bind_addresses: [127.0.0.1]
rtc: {node_ip: 127.0.0.1, enable_loopback_candidate: true, tcp_port: 18881, port_range_start: 21000, port_range_end: 21255}
audio: {update_interval: 100}
room: {empty_timeout: 1, departure_timeout: 1, enabled_codecs: [{mime: audio/opus}, {mime: video/vp9}]}'
```

В четвёртом терминале нужен настоящий процесс Bridge, подключённый к тому же
NATS и Edge:

```sh
NODE_ID=edge-1 LIVEKIT_URL=ws://127.0.0.1:18880 \
  NATS_URL=nats://127.0.0.1:14222 NATS_PASSWORD=smoke "$D/bridge"
```

API, БД и Redis не нужны. Runner сам публикует start/stop только своей случайной
комнаты и ждёт matching ready/stopped. Оба служебных JWT подписаны с origin и
command, каждый новый start имеет новый UUID и generation. Человеческий токен
Edge выдаётся только после ready с подписанной текущей парой command/instance.
Повтор при запуске отправляет ту же команду, не создавая новые пары.

## Запуск

Из корня репозитория:

```sh
SMOKE_MODE=audio node services/livekit/smoke/run.mjs   # Только Origin, декодированный Opus
SMOKE_MODE=control SMOKE_SCREENSHOT="$D/room-control.png" \
  node services/livekit/smoke/run.mjs                 # Origin + Edge + Bridge + интерфейс
SMOKE_SCREENSHOT="$D/room-control.png" \
  node services/livekit/smoke/run.mjs                 # Всё, режим по умолчанию
```

В audio-режиме Edge и Bridge не требуются. В control/all снимок делается после
нажатия настоящей кнопки руки listener на Edge. Откройте PNG и проверьте реальный
интерфейс. `SMOKE_SCREENSHOT` должен быть абсолютным путём к файлу в существующем
каталоге. Без него файл остаётся в системном временном каталоге; путь выводится
в отчёте. Сам runner не удаляет снимок.

Переменные окружения:

* `SMOKE_MODE`: `all`, `audio`, `control`.
* `LIVEKIT_URL`: `ws://127.0.0.1:17880`; `LIVEKIT_EDGE_URL`: `ws://127.0.0.1:18880`.
* `NATS_URL`: `nats://127.0.0.1:14222`, только отдельный Core без аутентификации.
* `LIVEKIT_NODE_ID`: `origin-1`; `LIVEKIT_EDGE_NODE_ID`: `edge-1`.
* `LIVEKIT_API_KEY`: `devkey`; `LIVEKIT_API_SECRET`: `secret`.
* `LIVEKIT_EDGE_API_KEY`, `LIVEKIT_EDGE_API_SECRET`: отдельные ключи Edge,
  если отличаются; по умолчанию используются ключи Origin.
* `SMOKE_SCREENSHOT`: абсолютный путь к PNG.
* `CHROMIUM`: абсолютный путь к исполняемому Chromium.
* `AGENT_BROWSER_BIN`: путь к CLI, не команда с аргументами.

## Что проверяется

### Пять аудиослотов

* WebAudio-источники 440/880 Гц кодируются настоящим микрофонным Opus. A → B → A
  проверяется по декодированным RMS/частоте, а не только по карте источников.
  Звук не выводится в динамики.
* До RTP существуют ровно пять персональных `slot:0`…`slot:4`, SDP/MSID,
  согласованные SSRC, Opus/48000 и настоящие receivers. Пустые слоты не обязаны
  выдавать `TrackSubscribed`.
* Смена говорящего сохраняет слот, Track SID, SSRC, receiver, audio element,
  число offer и подписки. Звучит ровно один слот.
* Надёжные карты `audio.slots` проверяются по sender, пяти строкам, отсутствию
  себя/дублей, соответствию декодированному источнику и периодическому обновлению.
* Чужие персональные SID запрашиваются через сырой SDK signaling и не должны
  попасть в SDP/receivers атакующего. Подписка на исходный микрофон запрещена.
* Unsubscribe останавливает RTP/звук; resubscribe возвращает тот же SSRC.
  Signal resume сохраняет SID/receivers; полный SDK reconnect возвращает ровно
  пять слотов и готовое управление без обновления grants.
* Нет HTTP-выдачи прав, медиализа или таймера продления.

### Управление комнатой и настоящий интерфейс

* Используются только `vks.control.request.v2` / `vks.control.state.v2` и настоящий
  web `RoomControl`. Завершение отправки команды не считается её исполнением:
  ожидаются состояние, DOM и SDK grants, без ACK, версий, повторов или sync в цикле.
* Три участника без треков видны на обоих SFU. Гость не получает чужие SID/права.
  Отказ гостю адресный, некорректные запросы отвергаются.
* `set_hand(true), true, false` с Edge даёт ровно два упорядоченных перехода у
  отправителя и слушателей Origin без дополнительного sync.
* Решение Origin действительно позволяет опубликовать микрофон Edge; запрет
  удаляет настоящую публикацию. Проверяются все три источника и SDK grants.
* Signal resume сохраняет SID, руку и права. Полный SDK reconnect сохраняет
  решения и отсекает заменённый SID. Новый ручной вход меняет SID, снимает руку,
  сбрасывает временные разрешения и сохраняет явные запреты. Старые SID/JWT не
  могут заменить текущего участника.
* После проверки трёх участников открывается iframe с настоящим `#room` из web,
  стилями, эмблемой и собранным `enterRoom`, без lobby/app.js. CLI нажимает `#hand`:
  кнопка становится «Опустить руку», а host видит listener. На этом этапе
  сохраняется полноразмерный снимок.
* Stop при живых listener и remote отключает обоих Edge-людей, но не host/guest
  Origin. Интерфейс предлагает повторный вход; руки и присутствие Edge исчезают.
  После нового start прежние credentials проверяются **до** выдачи свежих:
  старый API join ещё действителен, но JWT прежней пары отвергается. Свежий вход
  получает другой SID, без прежней руки, с правильными правами и списком.
* Единственный Edge-участник удерживает настоящую Origin комнату через
  12-секундное окно idle sweep; проверяется реальный `ListRooms` и живая проекция.
* После всех leave мост явно останавливается: он сам удерживает комнату.
  Runner ждёт реального удаления (не более 25 секунд), входит на Origin заново
  и проверяет исходные права, пустую историю рук и отсутствие прежних участников.

## Изоляция и результат

JSON-записи содержат этапы, SID/SSRC и декодированную статистику, но не JWT или
служебные credentials. Успех заканчивается
`PASS native SFU <mode> browser smoke` и кодом 0. Ошибка содержит этап и последние
настоящие состояния, код выхода 1. Общий предел — 240 секунд; отдельные ожидания
ограничены.

Каждый запуск получает случайную комнату, capability-URL на loopback HTTP,
отдельную headless browser session и временный профиль. Унаследованные настройки
CDP/provider/profile/state/proxy игнорируются. Чужие вкладки, работающие сервисы,
конфигурация сети и данные приложения не меняются. По окончании и SIGINT/SIGTERM
закрываются только свои браузер/соединения/профиль и собственная пара Bridge.
После проверки остановите только запущенные для неё процессы и удалите свой `D`.
