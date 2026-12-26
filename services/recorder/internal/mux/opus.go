package mux

import (
	"encoding/binary"
	"errors"
)

type audioState struct {
	pending  []byte
	granule  uint64
	page     uint32
	expected uint32
}

func (w *Writer) pushAudio(p packet) error {
	samples, valid := opusSamples(p.payload)
	if !valid {
		return w.lost(p.received)
	}

	_, first, reset := w.clock.advance(p.timestamp, p.received, 48000)

	// У пакетов тишины SFU метки могут отличаться на доли миллисекунды.
	// Сравниваем с суммой длительностей всего сегмента, а не с предыдущим
	// пакетом: допуск не накапливается и меньше минимального кадра Opus (2,5 мс).
	const tolerance = 2 * 48
	drift := int32(p.timestamp - w.audio.expected)
	if w.out != nil && (reset || drift < -tolerance || drift > tolerance) {
		// Ogg не представляет пропуск RTP простым скачком granule position:
		// число декодированных семплов должно совпадать с granule position.
		if err := w.closeSegment(); err != nil {
			return err
		}
	}

	if w.out == nil {
		out, err := w.open(first)
		if err != nil {
			return err
		}

		if out == nil {
			return errors.New("mux: open вернул nil выход")
		}

		w.out = out
		w.audio.expected = p.timestamp
		if err := w.audioHeaders(); err != nil {
			return err
		}
	}

	if err := w.flushAudio(false); err != nil {
		return err
	}

	// Один пакет задерживается для EOS: переписывать последний Ogg page нельзя.
	w.audio.pending = append(w.audio.pending[:0], p.payload...)
	w.audio.granule += uint64(samples)
	w.audio.expected += uint32(samples)

	return nil
}

func (w *Writer) audioHeaders() error {
	var head [19]byte
	copy(head[:], "OpusHead")
	head[8] = 1
	head[9] = 2 // WebRTC Opus: mapping family 0; mono-пакеты тоже допустимы.
	binary.LittleEndian.PutUint32(head[12:], 48000)
	if err := w.oggPage(head[:], 2, 0); err != nil {
		return err
	}

	var tags [24]byte
	copy(tags[:], "OpusTags")
	binary.LittleEndian.PutUint32(tags[8:], 8)
	copy(tags[12:], "recorder")

	return w.oggPage(tags[:], 0, 0)
}

func (w *Writer) flushAudio(eos bool) error {
	if len(w.audio.pending) == 0 {
		return nil
	}

	flags := byte(0)
	if eos {
		flags = 4
	}

	if err := w.oggPage(w.audio.pending, flags, w.audio.granule); err != nil {
		return err
	}

	w.audio.pending = w.audio.pending[:0]
	return nil
}

var oggCRC = func() [256]uint32 {
	var table [256]uint32
	for i := range table {
		r := uint32(i) << 24
		for range 8 {
			if r&0x80000000 != 0 {
				r = r<<1 ^ 0x04c11db7
			} else {
				r <<= 1
			}
		}

		table[i] = r
	}

	return table
}()

func (w *Writer) oggPage(payload []byte, flags byte, granule uint64) error {
	// Максимальный валидный Opus-пакет помещается в одну страницу Ogg.
	var header [27 + 255]byte
	segments := len(payload)/255 + 1
	if segments > 255 {
		return errors.New("mux: Opus-пакет не помещается на страницу Ogg")
	}

	copy(header[:], "OggS")
	header[5] = flags
	binary.LittleEndian.PutUint64(header[6:], granule)
	binary.LittleEndian.PutUint32(header[14:], 1) // Каждый сегмент — отдельный Ogg stream.
	binary.LittleEndian.PutUint32(header[18:], w.audio.page)
	header[26] = byte(segments)
	for i := range segments - 1 {
		header[27+i] = 255
	}

	header[27+segments-1] = byte(len(payload) % 255)
	pageHeader := header[:27+segments]

	var crc uint32
	for _, part := range [][]byte{pageHeader, payload} {
		for _, b := range part {
			crc = crc<<8 ^ oggCRC[byte(crc>>24)^b]
		}
	}

	binary.LittleEndian.PutUint32(header[22:], crc)
	if err := writeFull(w.out, pageHeader); err != nil {
		return err
	}

	if err := writeFull(w.out, payload); err != nil {
		return err
	}

	w.audio.page++
	return nil
}

// opusSamples проверяет framing RFC 6716 §3 и возвращает длительность при 48 кГц.
// Сжатое содержимое фреймов не декодируется; нулевой фрейм разрешён для DTX.
func opusSamples(data []byte) (int, bool) {
	if len(data) == 0 {
		return 0, false
	}

	config := data[0] >> 3
	var frameSamples int
	switch {
	case config < 12:
		frameSamples = [...]int{480, 960, 1920, 2880}[config&3]
	case config < 16:
		frameSamples = 480 << (config & 1)
	default:
		frameSamples = 120 << (config & 3)
	}

	body := data[1:]
	switch data[0] & 3 {
	case 0:
		return frameSamples, len(body) <= 1275
	case 1:
		return frameSamples * 2, len(body)%2 == 0 && len(body)/2 <= 1275 && frameSamples*2 <= 5760
	case 2:
		size, rest, ok := opusFrameLength(body)
		if !ok || size > len(rest) {
			return 0, false
		}

		return frameSamples * 2, len(rest)-size <= 1275 && frameSamples*2 <= 5760
	}

	if len(body) == 0 {
		return 0, false
	}

	control := body[0]
	count := int(control & 63)
	if count == 0 || count > 48 || frameSamples*count > 5760 {
		return 0, false
	}

	body = body[1:]
	if control&64 != 0 {
		padding := 0
		for {
			if len(body) == 0 {
				return 0, false
			}

			value := body[0]
			body = body[1:]
			if value == 255 {
				padding += 254
				continue
			}

			padding += int(value)
			break
		}

		if padding > len(body) {
			return 0, false
		}

		body = body[:len(body)-padding]
	}

	if control&128 == 0 {
		return frameSamples * count, len(body)%count == 0 && len(body)/count <= 1275
	}

	total := 0
	for range count - 1 {
		size, rest, ok := opusFrameLength(body)
		if !ok {
			return 0, false
		}

		total += size
		body = rest
	}

	return frameSamples * count, total <= len(body) && len(body)-total <= 1275
}

func opusFrameLength(data []byte) (int, []byte, bool) {
	if len(data) == 0 {
		return 0, nil, false
	}

	size := int(data[0])
	data = data[1:]
	if size >= 252 {
		if len(data) == 0 {
			return 0, nil, false
		}

		size += 4 * int(data[0])
		data = data[1:]
	}

	return size, data, true
}
