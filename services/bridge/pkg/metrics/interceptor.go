package metrics

import (
	"sync/atomic"

	"github.com/pion/interceptor"
	"github.com/pion/rtp"
)

// Traffic суммирует RTP-трафик всех подключений одного класса сети.
type Traffic struct {
	interceptor.NoOp
	incoming atomic.Uint64
	outgoing atomic.Uint64
}

func (t *Traffic) NewInterceptor(string) (interceptor.Interceptor, error) {
	return t, nil
}

func (t *Traffic) BindRemoteStream(_ *interceptor.StreamInfo, reader interceptor.RTPReader) interceptor.RTPReader {
	return interceptor.RTPReaderFunc(func(buf []byte, a interceptor.Attributes) (int, interceptor.Attributes, error) {
		n, a, err := reader.Read(buf, a)
		if err == nil && n > 0 {
			t.incoming.Add(uint64(n))
		}
		return n, a, err
	})
}

func (t *Traffic) BindLocalStream(_ *interceptor.StreamInfo, writer interceptor.RTPWriter) interceptor.RTPWriter {
	return interceptor.RTPWriterFunc(func(h *rtp.Header, payload []byte, a interceptor.Attributes) (int, error) {
		// Результат Write может включать накладные расходы SRTP.
		size := h.MarshalSize() + len(payload) + int(h.PaddingSize)
		n, err := writer.Write(h, payload, a)
		if err == nil && n > 0 {
			t.outgoing.Add(uint64(size))
		}
		return n, err
	})
}
