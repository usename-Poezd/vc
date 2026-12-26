package mux

import (
	"encoding/binary"
	"errors"

	"github.com/pion/rtp/codecs"
	"github.com/pion/rtp/codecs/vp9"
)

type videoState struct {
	frame       []byte
	active      bool
	needKey     bool
	first       packet
	predicted   bool
	temporal    uint8
	havePicture bool
	picture     uint16

	width         uint16
	height        uint16
	base          uint64
	haveLast      bool
	lastTimestamp uint32
}

func (w *Writer) pushVideo(p packet) error {
	var descriptor codecs.VP9Packet
	body, err := descriptor.Unmarshal(p.payload)
	if err != nil || len(body) == 0 {
		return w.lost(p.received)
	}

	// E относится к пространственному кадру; Marker — ко всей SVC-картинке.
	// SID=0 не зависит от верхних SID. Временные слои сохраняются все.
	if descriptor.L && descriptor.SID != 0 {
		return nil
	}

	if descriptor.D {
		return w.lost(p.received)
	}

	v := &w.video
	if descriptor.B {
		if v.active {
			if err := w.lost(p.received); err != nil {
				return err
			}
		}

		if v.haveLast && p.timestamp == v.lastTimestamp {
			return nil
		}

		if v.needKey && descriptor.P {
			w.requestPLI(p.received)
			return nil
		}

		v.active = true
		v.first = p
		// Заголовок первого RTP-пакета нужен, но его большой payload не удерживаем.
		v.first.payload = nil
		v.frame = v.frame[:0]
		v.predicted = descriptor.P
		v.temporal = descriptor.TID
		v.havePicture = descriptor.I
		v.picture = descriptor.PictureID
	}

	if !v.active {
		w.requestPLI(p.received)
		return nil
	}

	if p.timestamp != v.first.timestamp || descriptor.P != v.predicted || descriptor.TID != v.temporal || descriptor.I != v.havePicture || (descriptor.I && descriptor.PictureID != v.picture) {
		return w.lost(p.received)
	}

	if len(body) > maxFrameBytes-len(v.frame) || (p.marker && !descriptor.E) {
		return w.lost(p.received)
	}

	if len(v.frame)+len(body) > cap(v.frame) {
		// append может выделить capacity сверх лимита. Ограничиваем сам backing array.
		capacity := max(2*cap(v.frame), len(v.frame)+len(body))
		capacity = min(capacity, maxFrameBytes)
		frame := make([]byte, len(v.frame), capacity)
		copy(frame, v.frame)
		v.frame = frame
	}

	v.frame = append(v.frame, body...)
	if !descriptor.E {
		return nil
	}

	v.active = false
	return w.writeVideoFrame()
}

func (w *Writer) writeVideoFrame() error {
	v := &w.video
	var header vp9.Header
	if err := header.Unmarshal(v.frame); err != nil {
		return w.lost(v.first.received)
	}

	key := !header.ShowExistingFrame && !header.NonKeyFrame && !v.predicted
	if v.needKey && !key {
		w.requestPLI(v.first.received)
		return nil
	}

	// Размеры берём из самого keyframe, а не из SS верхних пространственных слоёв.
	if key && (header.Width() == 0 || header.Height() == 0) {
		return w.lost(v.first.received)
	}

	ticks, first, reset := w.clock.advance(v.first.timestamp, v.first.received, 90000)
	if reset || (key && w.out != nil && (v.width != header.Width() || v.height != header.Height())) {
		// Полный текущий keyframe сохраняем: он уже может открыть новый сегмент.
		if err := w.closeSegment(); err != nil {
			return err
		}

		v.needKey = true
		if !key {
			v.frame = v.frame[:0]
			w.requestPLI(v.first.received)
			return nil
		}
	}

	if w.out == nil {
		if !key {
			v.needKey = true
			w.requestPLI(v.first.received)
			return nil
		}

		out, err := w.open(first)
		if err != nil {
			return err
		}

		if out == nil {
			return errors.New("mux: open вернул nil выход")
		}

		w.out = out
		v.base = ticks
		v.width = header.Width()
		v.height = header.Height()
		if err := w.ivfHeader(); err != nil {
			return err
		}
	}

	var frameHeader [12]byte
	binary.LittleEndian.PutUint32(frameHeader[:], uint32(len(v.frame)))
	binary.LittleEndian.PutUint64(frameHeader[4:], ticks-v.base)
	if err := writeFull(w.out, frameHeader[:]); err != nil {
		return err
	}

	if err := writeFull(w.out, v.frame); err != nil {
		return err
	}

	v.needKey = false
	v.haveLast = true
	v.lastTimestamp = v.first.timestamp
	v.frame = v.frame[:0]

	return nil
}

func (w *Writer) ivfHeader() error {
	var header [32]byte
	copy(header[:], "DKIF")
	binary.LittleEndian.PutUint16(header[6:], 32)
	copy(header[8:], "VP90")
	binary.LittleEndian.PutUint16(header[12:], w.video.width)
	binary.LittleEndian.PutUint16(header[14:], w.video.height)
	binary.LittleEndian.PutUint32(header[16:], 90000)
	binary.LittleEndian.PutUint32(header[20:], 1)

	return writeFull(w.out, header[:])
}
