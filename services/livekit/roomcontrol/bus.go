package roomcontrol

import "context"

type Transport struct {
	User    string `json:"user_id"`
	Session string `json:"session_id"`
	SID     string `json:"sid"`
	State   string `json:"state"`
}

func (r *Room) Inspect() []Transport {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]Transport, 0, len(r.locals)+len(r.closing))
	for _, s := range r.locals {
		state := "connecting"
		if s.active {
			state = "active"
		}
		out = append(out, Transport{User: s.who.UserId, Session: s.who.SessionId, SID: s.who.ParticipantSid, State: state})
	}
	for _, s := range r.closing {
		select {
		case <-s.stopped:
			// A pending remote cleanup barrier is not a live RTC object.
			continue
		default:
		}
		out = append(out, Transport{User: s.who.UserId, Session: s.who.SessionId, SID: s.who.ParticipantSid, State: "closing"})
	}
	return out
}
func (s *LocalSession) finishBarrier() {
	if s.barrierDone {
		return
	}
	s.barrierDone = true
	close(s.barrier)
	// Keep exact closing coordinates until RTC shutdown AND ordered cleanup finish.
	go func() {
		<-s.stopped
		<-s.barrier
		r := s.room
		r.mu.Lock()
		if r.closing[s.who.ParticipantSid] == s {
			delete(r.closing, s.who.ParticipantSid)
		}
		r.mu.Unlock()
	}()
}
func (r *Room) CloseTransport(ctx context.Context, user, session, sid string) error {
	if !ValidID(user) || !ValidID(session) || !participantSID(sid) {
		return errAdmissionDenied
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return errUnavailable
	}
	s := r.locals[user]
	if s == nil || s.who.SessionId != session || s.who.ParticipantSid != sid {
		s = r.closing[sid]
	}
	if s == nil || s.who.UserId != user || s.who.SessionId != session {
		r.mu.Unlock()
		return nil
	}
	s.close(true, true)
	barrier, stopped := s.barrier, s.stopped
	var lost <-chan struct{}
	if s.link != nil {
		lost = s.link.done
	}
	r.unlock()
	select {
	case <-stopped:
	case <-ctx.Done():
		return ctx.Err()
	}
	// Prefer a completed FIFO barrier even when the Link has since closed.
	select {
	case <-barrier:
		return nil
	default:
	}
	select {
	case <-barrier:
		return nil
	case <-lost:
		return errUnavailable
	case <-ctx.Done():
		return ctx.Err()
	}
}
