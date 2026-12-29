# Audio slots — персональный Top-5

Патч заменяет обычные подписки на аудио для пользовательских участников
пятью постоянными исходящими Opus-треками. Сервер выбирает, какие микрофоны
направлять в каждый из этих треков. При смене спикера не создаётся новый
трек и не требуется новое согласование SDP: меняются источник RTP и карта
слотов.

Bridge и Recorder сохраняют штатные подписки на исходные треки, чтобы
каскадирование и запись не зависели от персонального Top-5.

Патч не микширует и не декодирует аудио. Он не управляет доступом
к конференции и не использует API или NATS.

## С чего начать читать

| Файл | За что отвечает | Ключевые функции |
| --- | --- | --- |
| [audio-slots.patch](audio-slots.patch) | Точки подключения к LiveKit | `EnableAudioSlots`, `Room.Join`, `Room.onTrackPublished`, RTP tap |
| [rtc/slots_room.go](rtc/slots_room.go) | Жизненный цикл комнаты и микрофонов | `newSlotRoom`, `publish` |
| [rtc/slots_session.go](rtc/slots_session.go) | Персональные треки, подписки, signaling и RTCP | `join`, `sendMap`, `write`, `Bind` |
| [audio/router.go](audio/router.go) | Выбор спикеров и маршрутов | `rankLocked`, `assignLocked`, `routesLocked` |
| [audio/source.go](audio/source.go) | Приём RTP, оценка голоса, владение payload | `Push`, `opusInfo` |
| [audio/listener.go](audio/listener.go) | Очередь слушателя, карты и выходные RTP-часы | `enqueue`, `runPackets`, `timeline.rewrite` |

`audio/` не зависит от RTC. `rtc/` адаптирует аудиороутер к внутренним
типам LiveKit и Pion. Сам `.patch` содержит только изменения upstream.

## 1. Как патч попадает в LiveKit

[../livekit-go.sh](../livekit-go.sh) скачивает зафиксированную версию LiveKit
и собирает её во временной копии. [build.sh](build.sh) применяет
`audio-slots.patch` и копирует исходники в `pkg/audio` и `pkg/rtc`
внутри этой копии. Общий код проверки identity находится в
[../shared/identity.go](../shared/identity.go).

Точка входа — добавленный патчем вызов `rtc.EnableAudioSlots()` в
`cmd/server/main.go`. Он включает фичу до создания комнат.

| Upstream | Момент вызова |
| --- | --- |
| `cmd/server/main.go` | Включение фичи |
| `pkg/rtc/room.go` | Создание/закрытие комнаты, join, resume, SyncState, публикация и подписки |
| `pkg/rtc/participant.go` | Готовность reliable DataChannel, периодические RTCP-отчёты |
| `pkg/sfu/receiver_base.go` | Вызов AudioTap перед штатной рассылкой RTP |

## 2. Жизненный цикл

```mermaid
flowchart TD
    Start["cmd/server/main.go"] --> Enable["rtc.EnableAudioSlots()"]
    Enable --> Room["LiveKit Room constructor"]
    Room --> New["newSlotRoom()"]
    New --> Router["audio.NewRoom(): тикер 20 ms"]
    Room --> Join["Room.Join()"]
    Join --> Eligibility{"Обычная identity и CanSubscribe?"}
    Eligibility -->|Нет| Standard["Без персональной slotSession"]
    Eligibility -->|Да| Session["slotRoom.join(): slotSession"]
    Session --> Tracks["5 TrackLocalStaticRTP"]
    Tracks --> Add["ParticipantImpl.AddTrackLocal()"]
    Add --> Listener["audio.Room.AddListener()"]
    Listener --> Response["audio:slots в JoinResponse"]
    Room --> Publish["onTrackPublished / onTrackUpdated"]
    Publish --> Filter{"Подходящий незашифрованный микрофон?"}
    Filter -->|Да| Source["slotRoom.publish(): Source"]
    Source --> Tap["ReceiverBase.AudioTap"]
    Filter -->|Нет| Skip["Не включать в Top-5"]
    Source --> Detach["Track close: снять tap и закрыть Source"]
    Listener --> Stop["Participant close: закрыть Listener"]
    Room --> Close["Room.Close(): остановить роутер"]
```

- **Room.** `slotRoom` запускает один роутер для валидного имени комнаты.
- **Join.** До отправки JoinResponse создаются виртуальный publisher
  `audio:slots` и пять локальных треков. Publisher и его треки не входят
  в общие Room.participants и RoomTrackManager: они персональны.
- **Publish.** Для незашифрованного микрофона с Opus receiver регистрируется
  Source. Повторный update того же трека обновляет mute. Bridge передаёт
  ID оригинального автора в имени микрофона; его identity должна быть
  зарезервирована доверенным издателем JWT.
- **Close.** Закрытие участника инвалидирует персональную сессию и очищает
  очередь. Закрытие микрофона снимает AudioTap. Закрытие комнаты прекращает
  пересчёт маршрутов и закрывает её источники и слушателей.

## 3. Control path и media path

```mermaid
flowchart LR
    subgraph Control["Control path: каждые 20 ms и при изменениях"]
        Tick["Room.update()"] --> Rank["rankLocked(): Top-6"]
        Rank --> Assign["Listener.assignLocked(): Top-5 для слушателя"]
        Assign --> View["Атомарный listenerView"]
        View --> Routes["routesLocked(): Source → получатели"]
        View --> Maps["runMaps(): текущая карта"]
        Maps --> DC["Reliable DataChannel audio.slots"]
    end
    subgraph Media["Media path: каждый RTP-пакет"]
        RX["ReceiverBase"] --> Tap["AudioTap"]
        Tap --> Push["Source.Push()"]
        Push --> Voice["Opus / Audio Level → voice score"]
        Push --> Read["Чтение Source.routes"]
        Read --> Copy["Одна копия payload, refcount"]
        Copy --> Queues["Очереди слушателей"]
        Queues --> Run["Listener.runPackets()"]
        Run --> Rewrite["timeline.rewrite()"]
        Rewrite --> Write["slotTrack.write()"]
        Write --> Pion["TrackLocalStaticRTP.WriteRTP()"]
    end
    Voice -. состояние голоса .-> Rank
    Routes -. атомарный снимок .-> Read
    View -. проверка актуальности .-> Run
    Pion --> Browser["Браузер"]
    DC --> Browser
```

### Выбор спикеров

1. `Source.Push` получает данные закодированного Opus и согласованное
   RTP-расширение Audio Level. `voice.update` обновляет score, учитывая
   сглаживание, начало речи и короткие паузы.
2. Один тикер комнаты каждые 20 мс вызывает `rankLocked`. Он поддерживает
   отсортированные шесть лучших источников, а не сортирует всех участников.
3. `Listener.assignLocked` выбирает доступных авторов из этих шести,
   исключая собственный микрофон. Шестой является резервом, а не гарантией
   пяти доступных авторов при произвольных ограничениях подписок.
4. Оставшиеся в пятёрке авторы сохраняют свои номера слотов. Новые авторы
   занимают освободившиеся позиции. Отключённые слоты не участвуют в RTP
   рассылке.
5. При изменении назначений `routesLocked` строит обратный индекс
   «источник → получатели» и публикует его атомарно для RTP.

### Передача одного пакета

1. LiveKit вызывает AudioTap перед стандартным BroadcastRTP. Tap поверх
   receiver обслуживает персональные слоты, а штатный путь остаётся для
   обычных подписок, например Bridge и Recorder.
2. `Source.Push` проверяет Opus, порядок пакетов и идентификатор поколения
   потока. Под `Source.mu` обновляет score и читает готовый список маршрутов.
   Если получателей нет, payload не копируется.
3. Для всех получателей создаётся одна копия payload из sync.Pool.
   Каждое назначение получает ссылку на один буфер.
4. `Listener.enqueue` кладёт пакет в очередь на 32 элемента. Если очередь
   полна, старейший пакет вытесняется. Запись в сеть не происходит под
   блокировкой очереди.
5. Worker `runPackets` проверяет, не сменился ли слот, не устарел ли пакет
   (100 мс), не перезапустился ли поток и всё ли ещё разрешено.
6. `timeline.rewrite` преобразует sequence number и timestamp в выходные
   часы слота. При смене источника эти часы продолжаются; новый входной
   SSRC не сбрасывает их.
7. `slotTrack.write` записывает RTP через Pion и обновляет статистику
   текущего binding. После обработки ссылки на payload освобождаются.

## 4. Карта слотов, подписки, RTCP

Формат персональной карты:

```json
{"sources":["alice","bob","","",""]}
```

Она идёт в reliable DataChannel с topic `audio.slots` от виртуального
publisher. Индекс массива соответствует имени трека `slot:<index>`.
Пустая строка означает отсутствие назначенного автора. Первый снимок
отправляется после готовности транспорта, текущий повторяется на resume.
Сообщения карты и RTP идут независимо: это не общий атомарный поток.

Клиент управляет подписками и отключением слотов через обычные
Subscribe/Unsubscribe/UpdateTrackSettings. Методы ParticipantImpl
перехватывают только SID личных слотов, остальные делегируют штатному
SubscriptionManager. SyncState восстанавливает состояние подписок.

У каждого исходящего слота собственный SSRC и `RTPStatsSender`.
`slotTrack.report` строит SR с выходными timestamp, `reports` добавляет
SR и SDES в периодические RTCP-отчёты участника. Полученный RR может
обновить media RTT.

## 5. Конкурентность и владение данными

| Объект | Кто и когда изменяет |
| --- | --- |
| `Room.mu` | Тикер и изменения источников, слушателей, назначений |
| `Source.mu` | Входящий RTP и сброс voice при mute; рейтинг читает snapshot под этим mutex |
| `Source.routes` | Роутер публикует готовые списки атомарно |
| `Listener.view` | Роутер публикует неизменяемые назначения; worker читает их |
| `Listener.mu` | RTP enqueue, pop и очистка ограниченной очереди |
| `slotSession.mu` | Подписки и готовность карты |
| `slotTrack.mu` | Binding, sender stats и отчёты |

RTP-путь не берёт Room.mu. Это не означает, что весь путь lock-free:
Source и очередь слушателя используют свои mutex. Снимки не
модифицируются после публикации; смена объекта assignment позволяет
отбросить пакеты старого назначения. Карта отправляется отдельной
горутиной, поэтому медленное signaling не задерживает RTP worker.

## 6. Проверки

Из корня репозитория (с доступным Go toolchain; скрипт сам применит
патчи к временной копии upstream):

```sh
sh services/livekit/livekit-go.sh test ./pkg/audio
sh services/livekit/livekit-go.sh test ./pkg/rtc -run '^TestAudioSlot'
sh services/livekit/livekit-go.sh test -race ./pkg/audio
```

Сценарии для чтения вместе с кодом:

- [audio/router_test.go](audio/router_test.go) — устойчивость назначений,
  права, bounded queue, владение payload, закрытие и RTP timeline.
- [audio/selector_test.go](audio/selector_test.go) — оценка голосов,
  гистерезис, Opus framing и смена источника.
- [audio/jitter_test.go](audio/jitter_test.go) — устойчивость выбора к jitter.
- [rtc/slots_test.go](rtc/slots_test.go) — join, подписки и Bridge republish.
