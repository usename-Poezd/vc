package audio

// opusInfo parses RFC 6716 packet framing without decoding or allocating.
// Empty / 1–2 byte encoded frames include real DTX and the common F8 FF FE
// comfort-noise packet. Padding is not audio and cannot make DTX look voiced.
// The result's duration always uses Opus's 48 kHz RTP clock, even for SILK.
func opusInfo(payload []byte) (samples uint32, voiced, valid bool) {
	if len(payload) == 0 {
		return 0, false, false
	}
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
	if count == 0 || frame*uint32(count) > 5760 {
		return 0, false, false
	}
	if !vbr {
		if len(body)%count != 0 || len(body)/count > 1275 {
			return 0, false, false
		}
		voiced = len(body)/count > 2
	} else {
		// All length fields precede the frame data. Track their sum, not a
		// slice of frames, to avoid allocations on every incoming packet.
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
