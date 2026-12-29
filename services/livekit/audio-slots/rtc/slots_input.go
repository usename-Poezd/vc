package rtc

import (
	"sync"
	"time"

	"github.com/pion/rtp"

	"github.com/livekit/livekit-server/pkg/sfu/buffer"
)

const (
	speechHold  = 180 * time.Millisecond
	attackTime  = 40 * time.Millisecond
	releaseTime = 160 * time.Millisecond
	levelLimit  = 65 // RFC 6464, dBov. Необязательный бит V ненадёжен.
)

// input принадлежит одной публикации, а не SID трека.
type input struct {
	author string
	track  *MediaTrack
	voice  voice
}

type voice struct {
	mu                           sync.Mutex
	onset, lastVoice, lastPacket time.Time
	score                        float64

	// Приоритет и начало ожидания меняет только цикл событий комнаты.
	priority  int
	waitSince time.Time
}

func (v *voice) reset() {
	v.mu.Lock()
	v.onset, v.lastVoice, v.lastPacket = time.Time{}, time.Time{}, time.Time{}
	v.score = 0
	v.mu.Unlock()
}

// update объединяет признак речи из Opus с уровнем RFC 6464.
// Вызывающий удерживает v.mu.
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
			v.onset, v.lastPacket, v.lastVoice = now, now, now
			v.score = strength
		}
		return
	}

	// Оценка растёт быстрее, чем затухает.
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

// accept не ведёт входные RTP-часы: порядок и дубликаты обрабатывает SFU.
// Запоздавший пакет может заполнить пропуск, но не возобновляет речь.
func (in *input) accept(pkt *buffer.ExtPacket, levelID uint8) (uint32, bool) {
	if pkt == nil || pkt.Packet == nil || pkt.Packet.PayloadType == 13 {
		return 0, false
	}
	duration, speaking, valid := opusInfo(pkt.Packet.Payload)
	if !valid {
		return 0, false
	}
	in.voice.mu.Lock()
	defer in.voice.mu.Unlock()
	// Микрофон могли выключить, пока AudioTap ждал мьютекс.
	if in.track != nil && in.track.IsMuted() {
		return 0, false
	}
	if !pkt.IsOutOfOrder {
		in.voice.update(time.Unix(0, pkt.Arrival), pkt.Packet, levelID, speaking)
	}
	return duration, true
}

// opusInfo разбирает кадры RFC 6716 без декодирования и выделения памяти.
// Кадры до двух байт включительно считаем тишиной (DTX, F8 FF FE).
// Длительность измеряем в отсчётах RTP 48 кГц, в том числе для SILK.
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
