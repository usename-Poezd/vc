package rtpstats

// SlotSenderTotals follows GetRtcpSenderReport without truncating to RTCP's
// 32-bit fields. Unlike a sequence-number delta it also sees late gap fills.
func (r *RTPStatsSender) SlotSenderTotals() (packets, octets uint64) {
	r.lock.Lock()
	defer r.lock.Unlock()
	if !r.initialized {
		return 0, 0
	}
	return r.getPacketsSeenPlusDuplicates(r.extStartSN, r.extHighestSN), r.bytes + r.bytesDuplicate + r.bytesPadding
}
