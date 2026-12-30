package routing

import (
	"encoding/json"

	"github.com/livekit/protocol/auth"
)

type BridgeClaim struct {
	Network  string `json:"network"`
	Fallback bool   `json:"fallback,omitempty"`
}

type sessionGrants struct {
	auth.ClaimGrants
	Bridge *BridgeClaim `json:"vc_bridge,omitempty"`
}

func (pi *ParticipantInit) marshalGrants() ([]byte, error) {
	if pi.Bridge == nil {
		return json.Marshal(pi.Grants)
	}
	claims := sessionGrants{Bridge: pi.Bridge}
	if pi.Grants != nil {
		claims.ClaimGrants = *pi.Grants
	}
	return json.Marshal(&claims)
}
