package mux

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/pion/rtp"
)

var chromeKeyframe = []byte{
	0x82, 0x49, 0x83, 0x42, 0x00, 0x77, 0xf0, 0x32,
	0x34, 0x30, 0x38, 0x24, 0x1c, 0x19, 0x40, 0x18,
	0x03, 0x40, 0x5f, 0xb4,
}

var largeKeyframe = []byte{
	0x82, 0x49, 0x83, 0x42, 0x40, 0xef, 0xf0, 0x86,
	0xf4, 0x04, 0x21, 0xa0, 0xe0, 0x00, 0x30, 0x70,
	0x00, 0x00, 0x00, 0x01,
}

type memoryOutput struct {
	bytes.Buffer
	closed   int
	writeErr error
	closeErr error
	short    bool
}

func (o *memoryOutput) Write(data []byte) (int, error) {
	if o.writeErr != nil {
		return 0, o.writeErr
	}

	if o.short {
		return len(data) - 1, nil
	}

	return o.Buffer.Write(data)
}

func (o *memoryOutput) Close() error {
	o.closed++
	return o.closeErr
}

type outputs struct {
	files []*memoryOutput
	first []time.Time
}

func (o *outputs) open(first time.Time) (io.WriteCloser, error) {
	if len(o.files) > 0 && o.files[len(o.files)-1].closed != 1 {
		return nil, errors.New("предыдущий сегмент не закрыт")
	}

	file := &memoryOutput{}
	o.files = append(o.files, file)
	o.first = append(o.first, first)
	return file, nil
}

func push(t *testing.T, w *Writer, sequence uint16, timestamp uint32, received time.Time, payload []byte, marker bool) {
	t.Helper()
	p := &rtp.Packet{Header: rtp.Header{Version: 2, SequenceNumber: sequence, Timestamp: timestamp, SSRC: 1, Marker: marker}, Payload: payload}
	if err := w.Push(p, received); err != nil {
		t.Fatal(err)
	}
}

func finish(t *testing.T, w *Writer) {
	t.Helper()
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

func vp9Payload(descriptor byte, body []byte) []byte {
	return append([]byte{descriptor}, body...)
}

type oggPage struct {
	flags   byte
	granule uint64
	payload []byte
}

func readOgg(t *testing.T, data []byte) []oggPage {
	t.Helper()
	var pages []oggPage
	for len(data) != 0 {
		if len(data) < 27 || string(data[:4]) != "OggS" || data[4] != 0 {
			t.Fatal("некорректный заголовок Ogg")
		}

		segments := int(data[26])
		if len(data) < 27+segments {
			t.Fatal("оборвана таблица lacing")
		}

		size := 0
		for _, n := range data[27 : 27+segments] {
			size += int(n)
		}

		end := 27 + segments + size
		if len(data) < end || segments == 0 || data[27+segments-1] == 255 {
			t.Fatal("пакет Ogg оборван")
		}

		if binary.LittleEndian.Uint32(data[18:]) != uint32(len(pages)) {
			t.Fatal("нарушена последовательность страниц")
		}

		// Независимый битовый CRC проверяет и заголовки, и большие lacing tables.
		var crc uint32
		for i, b := range data[:end] {
			if i >= 22 && i < 26 {
				b = 0
			}

			crc ^= uint32(b) << 24
			for range 8 {
				if crc&0x80000000 != 0 {
					crc = crc<<1 ^ 0x04c11db7
				} else {
					crc <<= 1
				}
			}
		}

		if crc != binary.LittleEndian.Uint32(data[22:]) {
			t.Fatal("неверный CRC Ogg")
		}

		pages = append(pages, oggPage{data[5], binary.LittleEndian.Uint64(data[6:]), data[27+segments : end]})
		data = data[end:]
	}

	return pages
}

type ivfFrame struct {
	pts     uint64
	payload []byte
}

func readIVF(t *testing.T, data []byte, width, height uint16) []ivfFrame {
	t.Helper()
	if len(data) < 32 || string(data[:4]) != "DKIF" || string(data[8:12]) != "VP90" {
		t.Fatal("неверный контейнер IVF")
	}

	if binary.LittleEndian.Uint16(data[12:]) != width || binary.LittleEndian.Uint16(data[14:]) != height {
		t.Fatal("IVF содержит размеры другого пространственного слоя")
	}

	if binary.LittleEndian.Uint32(data[16:]) != 90000 || binary.LittleEndian.Uint32(data[20:]) != 1 {
		t.Fatal("IVF теряет RTP timebase")
	}

	var frames []ivfFrame
	data = data[32:]
	for len(data) != 0 {
		if len(data) < 12 {
			t.Fatal("оборван заголовок кадра IVF")
		}

		size := int(binary.LittleEndian.Uint32(data))
		if size > len(data)-12 {
			t.Fatal("оборван кадр IVF")
		}

		frames = append(frames, ivfFrame{binary.LittleEndian.Uint64(data[4:]), data[12 : 12+size]})
		data = data[12+size:]
	}

	return frames
}

func TestNoMediaDoesNotOpen(t *testing.T) {
	for _, kind := range []string{"audio", "video_screen", "video_camera"} {
		t.Run(kind, func(t *testing.T) {
			var files outputs
			w := New(kind, files.open, nil)
			now := time.Unix(100, 0)

			push(t, w, 1, 0, now, nil, false)
			if kind == "audio" {
				push(t, w, 2, 960, now, []byte{0xfb}, false)
			} else {
				push(t, w, 2, 3000, now, []byte{0x80}, false)
				push(t, w, 3, 6000, now, vp9Payload(0x0c, []byte{0}), true)
			}

			finish(t, w)
			finish(t, w)
			if len(files.files) != 0 {
				t.Fatal("пустое или повреждённое медиа открыло файл")
			}
		})
	}
}

func TestAudioReorderWrapAndFinalPacket(t *testing.T) {
	var files outputs
	w := New("audio", files.open, nil)
	now := time.Unix(100, 0)
	payload := []byte{0xf8, 0x11}

	// Первый пришедший пакет не обязательно первый по sequence number.
	push(t, w, 0, 0, now.Add(20*time.Millisecond), payload, false)
	payload[1] = 0x22
	push(t, w, math.MaxUint16, math.MaxUint32-959, now.Add(25*time.Millisecond), payload, false)
	push(t, w, 0, 0, now.Add(30*time.Millisecond), []byte{0xf8, 0xff}, false)
	push(t, w, 1, 960, now.Add(40*time.Millisecond), []byte{0xe8, 0x33}, false)
	finish(t, w)

	if len(files.files) != 1 || files.files[0].closed != 1 || !files.first[0].Equal(now.Add(25*time.Millisecond)) {
		t.Fatal("неверное начало или закрытие аудиосегмента")
	}

	pages := readOgg(t, files.files[0].Bytes())
	if len(pages) != 5 || pages[0].flags != 2 || string(pages[0].payload[:8]) != "OpusHead" || binary.LittleEndian.Uint16(pages[0].payload[10:]) != 0 {
		t.Fatal("некорректный OpusHead")
	}

	if string(pages[1].payload[:8]) != "OpusTags" {
		t.Fatal("отсутствует OpusTags")
	}

	wantPayloads := [][]byte{{0xf8, 0x22}, {0xf8, 0x11}, {0xe8, 0x33}}
	wantGranules := []uint64{960, 1920, 2160}
	for i, want := range wantPayloads {
		if !bytes.Equal(pages[i+2].payload, want) || pages[i+2].granule != wantGranules[i] {
			t.Fatalf("Opus-пакет %d потерян, переставлен или имеет неверную длительность", i)
		}
	}

	if pages[4].flags != 4 {
		t.Fatal("последний пакет не помечен EOS")
	}
}

func TestAudioLacingAndSinglePacketEOS(t *testing.T) {
	for _, size := range []int{255, 510, 1276} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			var files outputs
			w := New("audio", files.open, nil)
			payload := make([]byte, size)
			payload[0] = 0xf8
			push(t, w, 1, 1, time.Unix(100, 0), payload, false)
			finish(t, w)

			pages := readOgg(t, files.files[0].Bytes())
			if len(pages) != 3 || !bytes.Equal(pages[2].payload, payload) || pages[2].flags != 4 || pages[2].granule != 960 {
				t.Fatal("одиночный Opus-пакет потерян или неверно разбит на сегменты Ogg")
			}
		})
	}
}

func TestAudioTimestampRoundingDoesNotAccumulate(t *testing.T) {
	var files outputs
	w := New("audio", files.open, nil)
	now := time.Unix(100, 0)

	// Метки уходят на 1 мс за пакет. Три первых ещё укладываются
	// в допуск относительно начала, четвёртый уже требует своего смещения.
	for i := range 4 {
		push(t, w, uint16(i), uint32(i*1008), now.Add(time.Duration(i)*21*time.Millisecond), []byte{0xf8, 1}, false)
	}
	finish(t, w)

	if len(files.files) != 2 || !files.first[1].Equal(now.Add(63*time.Millisecond)) {
		t.Fatal("округление разбило дорожку на одиночные пакеты или накопило сдвиг")
	}
	pages := readOgg(t, files.files[0].Bytes())
	if len(pages) != 5 || pages[4].granule != 2880 {
		t.Fatal("длительность страницы должна зависеть от семплов, а не округления RTP")
	}
}

func TestAudioLossAndDTXSplitAtRTPTime(t *testing.T) {
	for _, lostSequence := range []bool{false, true} {
		name := "DTX"
		if lostSequence {
			name = "loss"
		}

		t.Run(name, func(t *testing.T) {
			var files outputs
			w := New("audio", files.open, nil)
			now := time.Unix(100, 0)
			push(t, w, 1, 0, now, []byte{0xf8, 1}, false)
			push(t, w, 2, 960, now.Add(120*time.Millisecond), []byte{0xf8, 2}, false)

			sequence := uint16(3)
			if lostSequence {
				sequence++
			}

			push(t, w, sequence, 2880, now.Add(140*time.Millisecond), []byte{0xf8, 3}, false)
			push(t, w, sequence+1, 3840, now.Add(260*time.Millisecond), []byte{0xf8, 4}, false)
			finish(t, w)

			if len(files.files) != 2 || !files.first[1].Equal(now.Add(60*time.Millisecond)) {
				t.Fatal("пропуск аудио должен сохранить смещение по RTP, а не по сетевому jitter")
			}

			for _, file := range files.files {
				pages := readOgg(t, file.Bytes())
				if file.closed != 1 || len(pages) != 4 || pages[3].granule != 1920 || pages[3].flags != 4 {
					t.Fatal("разрыв оставил незакрытый или несогласованный Ogg")
				}
			}
		})
	}
}

func TestVP9SVCReorderAndFirstKeyframe(t *testing.T) {
	var files outputs
	pli := 0
	w := New("video_screen", files.open, func() { pli++ })
	now := time.Unix(100, 0)
	predicted := []byte{0x86, 0x12}

	// Хвост кадра, inter-frame и ложный P=0 не могут начать IVF.
	push(t, w, 0, 0, now, vp9Payload(0x04, []byte{1}), false)
	push(t, w, 1, 3000, now.Add(time.Millisecond), vp9Payload(0x4c, predicted), true)
	push(t, w, 2, 6000, now.Add(2*time.Millisecond), vp9Payload(0x0c, predicted), true)

	// Flexible VP9 SVC: SID=0 заканчивается без Marker; SID=1 пропускается.
	first := append([]byte{0xb8, 5, 0}, chromeKeyframe[:10]...)
	last := append([]byte{0xb4, 5, 0}, chromeKeyframe[10:]...)
	push(t, w, 3, 9000, now.Add(10*time.Millisecond), first, false)
	push(t, w, 5, 9000, now.Add(11*time.Millisecond), []byte{0xbc, 5, 3, 0xff}, true)
	push(t, w, 4, 9000, now.Add(12*time.Millisecond), last, false)

	// Все временные слои SID=0 сохраняются вместе с их зависимостями.
	temporal := append([]byte{0xfc, 6, 0x40, 2}, predicted...)
	push(t, w, 6, 12000, now.Add(20*time.Millisecond), temporal, false)
	finish(t, w)

	if len(files.files) != 1 || !files.first[0].Equal(now.Add(10*time.Millisecond)) || files.files[0].closed != 1 {
		t.Fatal("запись началась до первого полного keyframe")
	}

	frames := readIVF(t, files.files[0].Bytes(), 1920, 804)
	if len(frames) != 2 || frames[0].pts != 0 || frames[1].pts != 3000 || !bytes.Equal(frames[0].payload, chromeKeyframe) || !bytes.Equal(frames[1].payload, predicted) {
		t.Fatal("базовый слой SVC собран неверно")
	}

	if pli != 1 {
		t.Fatal("ожидание keyframe должно запрашивать PLI без шторма")
	}
}

func TestVP9LossRecoveryAndIncompleteTail(t *testing.T) {
	var files outputs
	pli := 0
	w := New("video_camera", files.open, func() { pli++ })
	now := time.Unix(100, 0)
	push(t, w, 1, 0, now, vp9Payload(0x0c, chromeKeyframe), true)
	push(t, w, 2, 3000, now.Add(120*time.Millisecond), vp9Payload(0x4c, []byte{0x86, 1}), true)

	// Неизвестный потерянный пакет мог быть базовым reference frame.
	push(t, w, 4, 9000, now.Add(140*time.Millisecond), vp9Payload(0x4c, []byte{0x86, 2}), true)
	push(t, w, 5, 12000, now.Add(260*time.Millisecond), vp9Payload(0x0c, chromeKeyframe), true)
	push(t, w, 6, 15000, now.Add(280*time.Millisecond), vp9Payload(0x48, []byte{0x86, 3}), false)
	finish(t, w)

	if len(files.files) != 2 || pli != 1 || !files.first[1].Equal(now.Add(133333333*time.Nanosecond)) {
		t.Fatal("потеря не разделила декодируемые сегменты по RTP-шкале")
	}

	first := readIVF(t, files.files[0].Bytes(), 1920, 804)
	second := readIVF(t, files.files[1].Bytes(), 1920, 804)
	if len(first) != 2 || len(second) != 1 || !bytes.Equal(second[0].payload, chromeKeyframe) {
		t.Fatal("зависимый или неполный хвост попал в IVF")
	}
}

func TestVP9TimestampWrapAndResolutionChange(t *testing.T) {
	var files outputs
	w := New("video_camera", files.open, nil)
	now := time.Unix(100, 0)
	start := uint32(math.MaxUint32 - 2999)
	push(t, w, math.MaxUint16, start, now, vp9Payload(0x0c, chromeKeyframe), true)
	push(t, w, 0, 0, now.Add(30*time.Millisecond), vp9Payload(0x4c, []byte{0x86, 1}), true)
	push(t, w, 1, 3000, now.Add(60*time.Millisecond), vp9Payload(0x0c, largeKeyframe), true)
	finish(t, w)

	if len(files.files) != 2 || !files.first[1].Equal(now.Add(66666666*time.Nanosecond)) {
		t.Fatal("wraparound или смена разрешения потеряли шкалу времени")
	}

	old := readIVF(t, files.files[0].Bytes(), 1920, 804)
	current := readIVF(t, files.files[1].Bytes(), 3840, 2160)
	if len(old) != 2 || old[1].pts != 3000 || len(current) != 1 || current[0].pts != 0 || !bytes.Equal(current[0].payload, largeKeyframe) {
		t.Fatal("новое разрешение должно начинаться с текущего keyframe, без его потери")
	}
}

func TestVP9OversizedFrameRecovery(t *testing.T) {
	var files outputs
	pli := 0
	w := New("video_screen", files.open, func() { pli++ })
	now := time.Unix(100, 0)
	fragment := make([]byte, maxPayload)
	fragment[0] = 0x08
	copy(fragment[1:], chromeKeyframe)
	push(t, w, 0, 0, now, fragment, false)
	fragment[0] = 0
	for sequence := uint16(1); sequence <= 128; sequence++ {
		push(t, w, sequence, 0, now, fragment, false)
	}

	push(t, w, 129, 3000, now.Add(time.Millisecond), vp9Payload(0x0c, chromeKeyframe), true)
	finish(t, w)

	if len(files.files) != 1 || pli != 1 {
		t.Fatal("слишком большой кадр не отброшен с восстановлением на следующем keyframe")
	}

	frames := readIVF(t, files.files[0].Bytes(), 1920, 804)
	if len(frames) != 1 || !bytes.Equal(frames[0].payload, chromeKeyframe) {
		t.Fatal("повреждённый большой кадр попал в IVF")
	}
}

func TestOutputFailuresAreTerminal(t *testing.T) {
	writeFailure := errors.New("write failure")
	closeFailure := errors.New("close failure")
	for _, kind := range []string{"audio", "video_camera"} {
		for _, failure := range []string{"open", "write", "short", "close"} {
			t.Run(kind+"/"+failure, func(t *testing.T) {
				file := &memoryOutput{}
				want := writeFailure
				switch failure {
				case "write":
					file.writeErr = writeFailure
				case "short":
					file.short = true
					want = io.ErrShortWrite
				case "close":
					file.closeErr = closeFailure
					want = closeFailure
				}

				opened := 0
				w := New(kind, func(time.Time) (io.WriteCloser, error) {
					opened++
					if failure == "open" {
						return nil, writeFailure
					}

					return file, nil
				}, nil)

				payload := []byte{0xf8, 0}
				if kind != "audio" {
					payload = vp9Payload(0x0c, chromeKeyframe)
				}

				push(t, w, 1, 0, time.Unix(100, 0), payload, true)
				if err := w.Close(); !errors.Is(err, want) {
					t.Fatalf("ошибка вывода потеряна: %v", err)
				}

				if err := w.Push(&rtp.Packet{}, time.Unix(101, 0)); !errors.Is(err, want) {
					t.Fatalf("после ошибки запись продолжилась: %v", err)
				}

				if err := w.Close(); !errors.Is(err, want) {
					t.Fatalf("повторное закрытие потеряло ошибку: %v", err)
				}

				if opened != 1 || (failure != "open" && file.closed != 1) {
					t.Fatal("выход не закрыт ровно один раз")
				}
			})
		}
	}
}

func TestCloseFailurePreventsNextSegment(t *testing.T) {
	failure := errors.New("close failure")
	file := &memoryOutput{closeErr: failure}
	opened := 0
	w := New("audio", func(time.Time) (io.WriteCloser, error) {
		opened++
		return file, nil
	}, nil)
	now := time.Unix(100, 0)
	push(t, w, 1, 0, now, []byte{0xf8, 0}, false)
	push(t, w, 2, 1920, now.Add(time.Millisecond), []byte{0xf8, 1}, false)

	if err := w.Close(); !errors.Is(err, failure) || opened != 1 || file.closed != 1 {
		t.Fatal("новый сегмент открыт после ошибки закрытия предыдущего")
	}
}

func TestOpusFramingDurations(t *testing.T) {
	cases := []struct {
		name    string
		payload []byte
		samples int
	}{
		{"CELT 2.5ms", []byte{0x80}, 120},
		{"SILK 60ms", []byte{0x18}, 2880},
		{"CBR 120ms", []byte{0x19, 0, 0}, 5760},
		{"VBR two", []byte{0x82, 1, 0xaa, 0xbb}, 240},
		{"VBR three", []byte{0x83, 0x83, 0, 1, 0xaa}, 360},
		{"padding", []byte{0x83, 0x41, 2, 0xaa, 0, 0}, 120},
		{"too long", []byte{0x1b, 3, 0, 0, 0}, 0},
		{"zero frames", []byte{0xfb, 0}, 0},
		{"too many frames", []byte{0x83, 49}, 0},
		{"odd CBR", []byte{0x81, 1}, 0},
		{"truncated VBR", []byte{0x82, 5, 0}, 0},
		{"truncated extended size", []byte{0x82, 252}, 0},
		{"truncated padding", []byte{0x83, 0x41, 255}, 0},
		{"oversized padding", []byte{0x83, 0x41, 3, 0}, 0},
		{"oversized frame", append([]byte{0xf8}, make([]byte, 1276)...), 0},
		{"empty", nil, 0},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			samples, valid := opusSamples(tc.payload)
			if valid != (tc.samples != 0) || (valid && samples != tc.samples) {
				t.Fatalf("длительность %d, валидность %v; ожидалось %d", samples, valid, tc.samples)
			}
		})
	}
}
