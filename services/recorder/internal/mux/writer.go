// Package mux потоково сохраняет Opus и базовый пространственный слой VP9 без перекодирования.
package mux

import (
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/pion/rtp"
)

const (
	reorderPackets = 128
	reorderDelay   = 100 * time.Millisecond
	maxQueueBytes  = 2 << 20
	maxPayload     = 65535
	maxFrameBytes  = 8 << 20
	pliInterval    = 500 * time.Millisecond
)

type packet struct {
	timestamp uint32
	marker    bool
	received  time.Time
	payload   []byte
}

// Writer принадлежит одной RTP-дорожке; Push и Close вызываются последовательно.
// Пакет можно переиспользовать после Push. pli должен быть неблокирующим.
// Открытый выход всегда закрывает Writer; ошибки вывода терминальные.
//
// Буфер перестановки: 128 пакетов / 100 мс / 2 МиБ; VP9-кадр: до 8 МиБ.
// Таймеров нет: время ожидания проверяет следующий Push, хвост разбирает Close.
// VP9 SVC сохраняет все временные слои SID=0, начиная с полного keyframe.
// Разрывы аудио, потери видео и смена разрешения разделяют сегменты.
// RTP-шкала привязана к received первого валидного кадра; RTCP SR недоступен.
// Разрыв шкалы назад или более 10 секунд привязывает её заново к received.
//
// Проверяются framing и заголовки, но сжатое содержимое не декодируется.
// IVF содержит неизвестное число кадров (0); Ogg Opus — pre-skip=0,
// поскольку задержка исходного энкодера из RTP неизвестна.
// Ожидается исходный RTP после обработки RTX; SSRC разных источников не чередуются.
type Writer struct {
	kind string
	open func(time.Time) (io.WriteCloser, error)
	pli  func()

	queue      map[int64]packet
	queueBytes int
	haveSource bool
	ssrc       uint32
	highest    int64
	expected   int64
	started    bool
	now        time.Time

	out   io.WriteCloser
	audio audioState
	video videoState
	clock mediaClock

	lastPLI time.Time
	havePLI bool
	closed  bool
	err     error
}

// New создаёт упаковщик audio, video_screen или video_camera.
func New(kind string, open func(first time.Time) (io.WriteCloser, error), pli func()) *Writer {
	w := &Writer{kind: kind, open: open, pli: pli, queue: make(map[int64]packet)}
	w.video.needKey = true

	if kind != "audio" && kind != "video_screen" && kind != "video_camera" {
		w.err = fmt.Errorf("mux: неизвестный вид дорожки %q", kind)
	} else if open == nil {
		w.err = errors.New("mux: отсутствует функция открытия сегмента")
	}

	return w
}

// Push принимает исходный RTP-пакет, уже освобождённый WebRTC от RTX и padding.
func (w *Writer) Push(pkt *rtp.Packet, received time.Time) error {
	if w.err != nil {
		return w.err
	}

	if w.closed {
		return io.ErrClosedPipe
	}

	if pkt == nil {
		return errors.New("mux: nil RTP-пакет")
	}

	if received.After(w.now) {
		w.now = received
	}

	if w.haveSource && pkt.SSRC != w.ssrc {
		if err := w.drain(true); err != nil {
			return w.fail(err)
		}

		if err := w.lost(w.now); err != nil {
			return w.fail(err)
		}

		w.haveSource = false
		w.started = false
		w.clock = mediaClock{}
		w.video.haveLast = false
	}

	sequence := int64(pkt.SequenceNumber)
	if !w.haveSource {
		w.haveSource = true
		w.ssrc = pkt.SSRC
		w.highest = sequence
	} else {
		sequence = w.highest + int64(int16(pkt.SequenceNumber-uint16(w.highest)))
	}

	if w.started && sequence < w.expected {
		return nil
	}

	if _, duplicate := w.queue[sequence]; duplicate {
		return nil
	}

	if sequence > w.highest {
		w.highest = sequence
	}

	p := packet{timestamp: pkt.Timestamp, marker: pkt.Marker, received: received}
	if len(pkt.Payload) > maxPayload {
		// Пакет вне пределов RTP пропускается как потерянный, без копирования.
		if err := w.drain(true); err != nil {
			return w.fail(err)
		}

		if err := w.lost(w.now); err != nil {
			return w.fail(err)
		}

		w.started = true
		w.expected = sequence + 1
		return nil
	}

	// Обычный последовательный поток не требует копирования в reorder-очередь.
	if w.started && sequence == w.expected && len(w.queue) == 0 {
		p.payload = pkt.Payload
		w.expected++
		if err := w.consume(p); err != nil {
			return w.fail(err)
		}

		return nil
	}

	// Сначала освобождаем место; даже временно не превышаем лимит памяти.
	if len(w.queue) == reorderPackets || w.queueBytes+len(pkt.Payload) > maxQueueBytes {
		if err := w.drain(true); err != nil {
			return w.fail(err)
		}

		if sequence < w.expected {
			return nil
		}
	}

	p.payload = append([]byte(nil), pkt.Payload...)
	w.queue[sequence] = p
	w.queueBytes += len(p.payload)
	if err := w.drain(false); err != nil {
		return w.fail(err)
	}

	return nil
}

func (w *Writer) firstQueued() (int64, time.Time) {
	first := w.highest
	var oldest time.Time
	for sequence, p := range w.queue {
		if sequence < first {
			first = sequence
		}

		if oldest.IsZero() || p.received.Before(oldest) {
			oldest = p.received
		}
	}

	return first, oldest
}

func (w *Writer) drain(force bool) error {
	for len(w.queue) != 0 {
		if w.started {
			if p, ok := w.queue[w.expected]; ok {
				delete(w.queue, w.expected)
				w.queueBytes -= len(p.payload)
				w.expected++

				if err := w.consume(p); err != nil {
					return err
				}

				continue
			}
		}

		first, oldest := w.firstQueued()
		if !force && w.highest-first < reorderPackets-1 && len(w.queue) < reorderPackets && w.queueBytes < maxQueueBytes && w.now.Sub(oldest) < reorderDelay {
			if !w.started || w.highest-w.expected < reorderPackets {
				return nil
			}
		}

		if w.started && first != w.expected {
			if err := w.lost(w.now); err != nil {
				return err
			}
		}

		w.started = true
		w.expected = first
	}

	return nil
}

func (w *Writer) consume(p packet) error {
	if len(p.payload) == 0 {
		return nil
	}

	if w.kind == "audio" {
		return w.pushAudio(p)
	}

	return w.pushVideo(p)
}

func (w *Writer) requestPLI(now time.Time) {
	if w.pli == nil || (w.havePLI && now.Sub(w.lastPLI) < pliInterval) {
		return
	}

	w.havePLI = true
	w.lastPLI = now
	w.pli()
}

func (w *Writer) lost(now time.Time) error {
	if w.kind != "audio" {
		w.video.frame = w.video.frame[:0]
		w.video.active = false
		w.video.needKey = true
		w.requestPLI(now)
	}

	return w.closeSegment()
}

func (w *Writer) closeSegment() error {
	if w.out == nil {
		return nil
	}

	var err error
	if w.kind == "audio" {
		err = w.flushAudio(true)
	}

	err = errors.Join(err, w.out.Close())
	w.out = nil
	w.audio = audioState{}

	return err
}

func (w *Writer) fail(err error) error {
	// При ошибке Write не дописываем повреждённый контейнер, но закрываем выход.
	if w.out != nil {
		err = errors.Join(err, w.out.Close())
		w.out = nil
	}

	w.err = err
	clear(w.queue)
	w.queueBytes = 0
	w.audio = audioState{}
	w.video.frame = nil

	return err
}

// Close разбирает переставленные пакеты, отбрасывает неполный VP9-кадр и закрывает выход.
func (w *Writer) Close() error {
	if w.closed {
		return w.err
	}

	w.closed = true
	if w.err != nil {
		return w.err
	}

	if err := w.drain(true); err != nil {
		return w.fail(err)
	}

	w.video.frame = nil
	w.video.active = false
	if err := w.closeSegment(); err != nil {
		return w.fail(err)
	}

	return nil
}

type mediaClock struct {
	set       bool
	timestamp uint32
	ticks     uint64
	anchor    time.Time
}

func (c *mediaClock) advance(timestamp uint32, received time.Time, rate uint32) (uint64, time.Time, bool) {
	delta := int64(int32(timestamp - c.timestamp))
	reset := c.set && (delta < 0 || delta > int64(rate)*10)
	if !c.set || reset {
		*c = mediaClock{set: true, timestamp: timestamp, anchor: received}
	} else {
		c.timestamp = timestamp
		c.ticks += uint64(delta)
	}

	// Деление до умножения не переполняется даже после многолетнего захвата.
	elapsed := time.Duration(c.ticks/uint64(rate))*time.Second + time.Duration(c.ticks%uint64(rate))*time.Second/time.Duration(rate)
	return c.ticks, c.anchor.Add(elapsed), reset
}

func writeFull(out io.Writer, data []byte) error {
	n, err := out.Write(data)
	if err != nil {
		return err
	}

	if n != len(data) {
		return io.ErrShortWrite
	}

	return nil
}
