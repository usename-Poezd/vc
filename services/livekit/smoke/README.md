# Native Top-5: одна SFU, настоящий Chromium

## Подготовка

В отдельных терминалах запустите локальный NATS без ACL и **собранный custom
бинарник** SFU (не стандартный LiveKit). Ключ dev-режима — `devkey` / `secret`:

```sh
docker run --rm --name top5-smoke-nats -p 127.0.0.1:14222:4222 nats:2.11-alpine
```

```sh
services/livekit/livekit-go.sh build -o /tmp/livekit-top5 ./cmd/server
NODE_ID=origin-1 NATS_URL=nats://127.0.0.1:14222 NATS_PASSWORD=smoke \
  /tmp/livekit-top5 --dev --config-body 'port: 17880
bind_addresses: [127.0.0.1]
rtc: {node_ip: 127.0.0.1, enable_loopback_candidate: true, tcp_port: 17881, udp_port: 17882, port_range_start: 0, port_range_end: 0}
audio: {update_interval: 100}
room: {enabled_codecs: [{mime: audio/opus}, {mime: video/vp9}]}'
```

`NATS_PASSWORD` custom бинарнику нужен непустой, даже когда NATS без ACL.
API всегда использует нативные слоты; отдельного флага режима нет.
WebRTC-порты SFU должны быть доступны локальному Chromium.

При установленных Node.js 22+, agent-browser, Chromium и зависимостях
`services/web` (`livekit-client` 2.26.3), из корня репозитория:

```sh
node services/livekit/smoke/run.mjs
# При необходимости указать Chromium явно:
CHROMIUM=/absolute/path/to/chromium node services/livekit/smoke/run.mjs
```

Доступные переопределения: `LIVEKIT_URL`, `NATS_URL`, `LIVEKIT_NODE_ID`,
`LIVEKIT_API_KEY`, `LIVEKIT_API_SECRET`, `AGENT_BROWSER_BIN`, `CHROMIUM`.
Дефолты соответствуют стенду выше. `AGENT_BROWSER_BIN` — путь к исполняемому
CLI, не команда с аргументами.

## Что проверяет

Один отдельный headless Chromium, одна страница, два издателя (Alice/Bob),
слушатель и дополнительный участник для проверки изоляции. Все подключения
используют `autoSubscribe:false` и `singlePeerConnection:true`.

* Настоящие WebAudio-синусоиды 440/880 Гц кодируются браузером в Opus как
  `Microphone`. Для выбора источника используется mute/unmute A → B → A.
* До первого RTP проверяются пять виртуальных публикаций `slot:0`…`slot:4`,
  их персональные SID, SDP/MSID, SSRC, Opus/48000 и пять WebRTC receivers.
  `TrackSubscribed` для пустых слотов **не требуется**.
* После появления RTP проверяются связь SDK-публикации с receiver, SSRC,
  реальная частота и RMS **декодированного** звука через WebAudio analyser.
  Карта не заменяет проверку звука. Звук не выводится на колонки.
* При A → B → A сохраняются slot index, Track SID, SSRC, receiver, audio element,
  число локальных и удалённых SDP offers и подписок. Одновременно слышен ровно один слот.
* Проверяются reliable `audio.slots`, отправитель `audio:slots`, структура,
  отсутствие self/дубликатов, соответствие слышимому источнику и heartbeat 2 с.
* Разрешения отправляются тестом через NATS Core request
  `audio.origin-1.grant`, с текущим `localParticipant.sid`, version 1,
  RFC3339 UTC `issued_at`/`expires_at` без дробных секунд и сроком 15 с.
  Ответы сравниваются с точными байтами `ok`/`denied`, без trim.
* Отклоняются grant с чужим/несуществующим SID, другой комнатой/нодой и
  истёкшим сроком. Чужие SID слотов запрашиваются напрямую через signaling,
  минуя поиск публикаций SDK: они не должны попадать в SDP/receivers клиента.
* Обычные микрофоны запрашиваются явно, не только выключены клиентским
  `autoSubscribe`: сервер не должен отдавать их. Проверяется self-exclusion.
* При явной отписке от занятого слота RTP прекращается; при повторной
  подписке звук возвращается с тем же SSRC.
* Проверяются signal resume и full reconnect посредством локальных test hooks
  SDK. После full reconnect разрешение выдаётся на актуальный SID; старый SID,
  если он изменился, отклоняется. Запрещённые исходные подписки не восстанавливаются.
* Без обновления проходит настоящий срок 15 с: карта очищается, последующие
  карты прекращаются, RTP-счётчики перестают расти и декодированный звук затихает.
  Повторное разрешение восстанавливает те же пять выходов, не второй набор.

## Результат и изоляция

В stdout выводятся JSON-этапы с частотами, RTP-статистикой, SID/SSRC и
сокращённым SDP. Успех заканчивается строкой
`PASS native Top-5 browser smoke` и кодом 0. Ошибка — код 1 с этапом и
диагностикой всех комнат. Общий watchdog браузерного сценария — 180 с;
реальное ожидание истечения занимает не менее 15 с.

Каждый запуск создаёт случайную комнату, собственную agent-browser session,
временный профиль и loopback HTTP-сервер на свободном порту. Пользовательские
CDP/profile/state/provider настройки не используются; реальные окна и вкладки,
сеть ОС, существующие серверы и конфигурация пользователя не изменяются.
При завершении, ошибке, SIGINT/SIGTERM закрываются только собственные комнаты
и браузер, удаляется временный профиль. Пустую комнату SFU удаляет своим обычным
механизмом. Тест не является проверкой каскада, API `/audio` или production ACL.
