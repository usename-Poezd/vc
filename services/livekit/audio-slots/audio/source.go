package audio

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/rtp"
)

const (
	speechHold  = 180 * time.Millisecond
	attackTime  = 40 * time.Millisecond
	releaseTime = 160 * time.Millisecond
	levelLimit  = 65 // RFC 6464, dBov. Необязательный бит V ненадёжен.
)

// Source принадлежит одной публикации, а не SID трека.
type Source struct {
	room          *Room
	user          string
	allowed       func(string) bool
	closed, muted atomic.Bool
	routes        atomic.Pointer[routeList]

	// Приоритет и начало ожидания меняет только комната под Room.mu.
	priority  int
	waitSince time.Time

	mu                  sync.Mutex
	voice               voice
	stream              atomic.Uint64
	sequence, timestamp uint64
	started             bool
}

type voice struct {
	onset, lastVoice, lastPacket time.Time
	score                        float64
}

// update объединяет признак речи из Opus с уровнем RFC 6464.
// Score растёт и затухает с разными временными окнами.
func (v *voice) update(now time.Time, packet *rtp.Packet, levelID uint8, speaking bool) {
	level := byte(40) // Без согласованного расширения считаем речь равной −40 dBov.
	if levelID != 0 {
		if ext := packet.GetExtension(levelID); len(ext) == 1 {
			level = ext[0] & 0x7f
		}
	}

	speaking = speaking && level <= levelLimit
	strength := float64(127 - level)
	if v.lastVoice.IsZero() || now.Sub(v.lastVoice) >= speechHold {
		if speaking {
			*v = voice{onset: now, lastPacket: now, lastVoice: now, score: strength}
		}
		return
	}

	// Переходы к громкой речи быстрее, чем затухание после неё.
	target, window := float64(0), releaseTime
	if speaking {
		v.lastVoice = now
		target = strength
		if target > v.score {
			window = attackTime
		}
	}

	dt := now.Sub(v.lastPacket)
	v.score += (target - v.score) * float64(dt) / float64(window+dt)
	v.lastPacket = now
}

// Один буфер payload разделяют получатели пакета; refs учитывает очереди.
type packetBuffer struct {
	refs                        atomic.Int32
	payload                     []byte
	at                          time.Time
	stream, sequence, timestamp uint64
	duration                    uint32
	payloadType                 uint8
	marker                      bool
}

var packetBuffers = sync.Pool{New: func() any { return new(packetBuffer) }}

func (b *packetBuffer) release() {
	if b.refs.Add(-1) == 0 {
		packetBuffers.Put(b)
	}
}

func (s *Source) Close() {
	r := s.room
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sources[s.user] == s {
		s.closeLocked()
		delete(r.sources, s.user)
		r.rebuildLocked(time.Now())
	}
}

func (s *Source) closeLocked() {
	s.closed.Store(true)
	s.routes.Store(nil)
}

// Mute сбрасывает накопленный голосовой score и пересчитывает маршруты.
func (s *Source) Mute(muted bool) {
	r := s.room
	r.mu.Lock()
	defer r.mu.Unlock()
	if s.closed.Load() || s.muted.Load() == muted {
		return
	}
	s.mu.Lock()
	s.muted.Store(muted)
	s.voice = voice{}
	s.mu.Unlock()

	r.rebuildLocked(time.Now())
}

// permits проверяется и при выборе источника, и при доставке RTP.
func (s *Source) permits(self string) bool {
	return s.user != self && !s.closed.Load() && !s.muted.Load() && (s.allowed == nil || s.allowed(self))
}

// Push заимствует пакет до возврата. Буфер LiveKit выдаёт возрастающий номер
// потока при создании и перезапуске, в том числе при повторном SSRC.
func (s *Source) Push(packet *rtp.Packet, levelID uint8, sequence, timestamp, stream uint64) {
	if packet == nil || packet.PayloadType == 13 || s.closed.Load() || s.muted.Load() {
		return
	}

	// Opus разбирается без декодирования PCM.
	duration, speaking, valid := opusInfo(packet.Payload)
	if !valid {
		return
	}

	// Отбрасываем пакеты предыдущего потока и неупорядоченные отсчёты.
	s.mu.Lock()
	current := s.stream.Load()
	if s.closed.Load() || s.muted.Load() || stream < current ||
		s.started && stream == current && (sequence <= s.sequence || timestamp <= s.timestamp) {
		s.mu.Unlock()
		return
	}
	if stream != current {
		s.stream.Store(stream)
	}

	// Обновляем входную timeline и состояние голоса даже без получателей.
	s.started, s.sequence, s.timestamp = true, sequence, timestamp
	now := time.Now()
	s.voice.update(now, packet, levelID, speaking)
	routes := s.routes.Load()
	s.mu.Unlock()

	if routes == nil {
		return
	}

	// Вне блокировки источника делаем одну копию заимствованного payload.
	b := packetBuffers.Get().(*packetBuffer)
	b.payload = append(b.payload[:0], packet.Payload...)
	b.at, b.stream, b.sequence, b.timestamp = now, stream, sequence, timestamp
	b.duration, b.payloadType, b.marker = duration, packet.PayloadType, packet.Marker
	// Каждое назначение получает одну ссылку, в том числе при закрытии очереди.
	b.refs.Store(int32(len(*routes)))
	for _, slot := range *routes {
		slot.listener.enqueue(queuedPacket{slot, b})
	}
}

// opusInfo разбирает кадры RFC 6716 без декодирования и выделения памяти.
// Пустые кадры и кадры из 1–2 байт включают DTX и шумовой пакет F8 FF FE.
// Заполнение не считается звуком. Длительность дана в отсчётах RTP 48 кГц,
// в том числе для SILK.
func opusInfo(payload []byte) (samples uint32, voiced, valid bool) {
	if len(payload) == 0 {
		return 0, false, false
	}

	// TOC определяет конфигурацию кодека и количество кадров.
	config := payload[0] >> 3
	var frame uint32
	switch {
	case config < 12:
		frame = [...]uint32{480, 960, 1920, 2880}[config&3]
	case config < 16:
		frame = 480 << (config & 1)
	default:
		frame = 120 << (config & 3)
	}

	body := payload[1:]
	count := 1
	vbr := false
	switch payload[0] & 3 {
	case 1:
		count = 2
	case 2:
		count, vbr = 2, true
	case 3:
		if len(body) == 0 {
			return 0, false, false
		}
		control := body[0]
		body = body[1:]
		count, vbr = int(control&63), control&128 != 0
		if control&64 != 0 {
			padding := 0
			for {
				if len(body) == 0 {
					return 0, false, false
				}
				p := body[0]
				body = body[1:]
				if p == 255 {
					padding += 254
				} else {
					padding += int(p)
					break
				}
			}
			if padding > len(body) {
				return 0, false, false
			}
			body = body[:len(body)-padding]
		}
	}

	// Ограничение длительности пакета Opus: не более 120 мс.
	if count == 0 || frame*uint32(count) > 5760 {
		return 0, false, false
	}

	if !vbr {
		if len(body)%count != 0 || len(body)/count > 1275 {
			return 0, false, false
		}
		voiced = len(body)/count > 2
	} else {
		// Длины всех кадров идут перед данными. Считаем сумму без среза кадров,
		// чтобы не выделять память для каждого входящего пакета.
		total := 0
		for range count - 1 {
			if len(body) == 0 {
				return 0, false, false
			}
			size := int(body[0])
			body = body[1:]
			if size >= 252 {
				if len(body) == 0 {
					return 0, false, false
				}
				size += 4 * int(body[0])
				body = body[1:]
			}
			total += size
			voiced = voiced || size > 2
		}
		last := len(body) - total
		if last < 0 || last > 1275 {
			return 0, false, false
		}
		voiced = voiced || last > 2
	}
	return frame * uint32(count), voiced, true
}
