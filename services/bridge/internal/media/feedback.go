package media

import (
	"sync"

	"github.com/pion/interceptor"
	"github.com/pion/rtcp"
)

type feedbackTarget struct {
	owner   *localTrack
	request func()
}

// SDK сам дренирует RTPSender.ReadRTCP для TrackLocalStaticRTP. Перехватчик
// наблюдает тот же поток, не конкурируя с SDK за чтение и не ломая NACK/TWCC.
// NACK обслуживает локальный Pion retransmit buffer: upstream имеет другие SSRC.
type feedbackRouter struct {
	mu      sync.RWMutex
	targets map[uint32]feedbackTarget
}

func (r *feedbackRouter) NewInterceptor(string) (interceptor.Interceptor, error) {
	return &feedbackInterceptor{router: r}, nil
}

func (r *feedbackRouter) add(ssrc uint32, owner *localTrack, request func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.targets[ssrc] = feedbackTarget{owner: owner, request: request}
}

func (r *feedbackRouter) remove(ssrc uint32, owner *localTrack) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if target, ok := r.targets[ssrc]; ok && target.owner == owner {
		delete(r.targets, ssrc)
	}
}

func (r *feedbackRouter) request(ssrc uint32) {
	r.mu.RLock()
	target, ok := r.targets[ssrc]
	r.mu.RUnlock()
	if ok {
		target.request()
	}
}

func (r *feedbackRouter) route(packets []rtcp.Packet) {
	for _, packet := range packets {
		switch p := packet.(type) {
		case *rtcp.PictureLossIndication:
			r.request(p.MediaSSRC)
		case *rtcp.FullIntraRequest:
			// FIR обычно несёт MediaSSRC=0, адресат находится в FCI entries.
			for _, entry := range p.FIR {
				r.request(entry.SSRC)
			}
		}
	}
}

type feedbackInterceptor struct {
	interceptor.NoOp
	router *feedbackRouter
}

func (i *feedbackInterceptor) BindRTCPReader(reader interceptor.RTCPReader) interceptor.RTCPReader {
	return interceptor.RTCPReaderFunc(func(buf []byte, attributes interceptor.Attributes) (int, interceptor.Attributes, error) {
		n, attributes, err := reader.Read(buf, attributes)
		if err == nil && n > 0 {
			if packets, parseErr := rtcp.Unmarshal(buf[:n]); parseErr == nil {
				i.router.route(packets)
			}
		}
		return n, attributes, err
	})
}
