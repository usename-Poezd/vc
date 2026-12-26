package audio

import (
	"encoding/json"
	"time"

	"github.com/nats-io/nats.go"
)

// LiveKit 1.14 принимает RFC 6464, но не включает его в SDP подписчика.
// Для локальных микрофонов используем измерение SFU. У Bridge одна identity
// на все его треки: её уровень нельзя приписывать ни одному из их авторов.
const levelTTL = 500 * time.Millisecond

type levelSnapshot struct {
	At     time.Time          `json:"at"`
	Active map[string]float32 `json:"active"`
}

type levelBus struct {
	nc            *nats.Conn
	node, meeting string
}

func (b levelBus) subject(node string) string { return "audio-levels." + node + "." + b.meeting }

func (b levelBus) share(inputs map[string]*input, now time.Time) {
	var active map[string]float32
	for user, src := range inputs {
		if src.local == nil || src.pub.IsMuted() {
			continue
		}
		if level := src.local.AudioLevel(); level > 0 {
			if active == nil {
				active = make(map[string]float32)
			}
			active[user] = level
		}
	}
	if len(active) != 0 {
		data, err := json.Marshal(levelSnapshot{now.UTC(), active})
		if err == nil {
			_ = b.nc.Publish(b.subject(b.node), data)
		}
	}
}

// Снимок не создаёт источники и не продлевает жизнь голоса без RTP.
func (b levelBus) accept(msg *nats.Msg, inputs map[string]*input, now time.Time) {
	if msg.Subject == b.subject(b.node) || len(msg.Data) > 64<<10 {
		return
	}
	var snap levelSnapshot
	if json.Unmarshal(msg.Data, &snap) != nil || snap.At.After(now.Add(100*time.Millisecond)) || now.Sub(snap.At) >= levelTTL {
		return
	}
	for user, level := range snap.Active {
		src := inputs[user]
		if src == nil || src.local != nil || level <= 0 || level > 1 || !snap.At.After(src.measured) {
			continue
		}
		// На Origin identity указывает настоящий Edge. На Edge через его
		// собственный Bridge приходят и Origin, и другие участники звезды.
		if src.bridge != b.node && msg.Subject != b.subject(src.bridge) {
			continue
		}
		src.reported, src.measured = level, snap.At
	}
}

func (src *input) reading(now time.Time) float32 {
	if src.local != nil {
		return src.local.AudioLevel()
	}
	if now.Sub(src.measured) < levelTTL {
		return src.reported
	}
	return 0
}
