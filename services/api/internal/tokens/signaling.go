package tokens

import (
	"errors"
	"strconv"
	"strings"

	"dipl/api/internal/identifier"
	"github.com/golang-jwt/jwt/v5"
)

var ErrSignalingToken = errors.New("invalid signaling credentials")

// HumanClaims contains only signed, API-issued admission data. These attributes
// are private SFU input, not participant metadata.
type HumanClaims struct {
	jwt.RegisteredClaims
	Name       string            `json:"name,omitempty"`
	Kind       string            `json:"kind,omitempty"`
	Attributes map[string]string `json:"attributes"`
	Video      map[string]any    `json:"video"`
}

func (c HumanClaims) Room() string      { s, _ := c.Video["room"].(string); return s }
func (c HumanClaims) SessionID() string { return c.Attributes["vks_session_id"] }
func (c HumanClaims) RootID() string    { return c.Attributes["vks_root_id"] }
func (c HumanClaims) RootStartedAt() float64 {
	value, _ := strconv.ParseFloat(c.Attributes["vks_root_started_at"], 64)
	return value
}
func (c HumanClaims) BridgeSession() string { return c.Attributes["vks_bridge_session"] }

func (c HumanClaims) Validate() error {
	rootStartedAt := c.RootStartedAt()
	if !validRootStartedAt(rootStartedAt) || strconv.FormatFloat(rootStartedAt, 'f', -1, 64) != c.Attributes["vks_root_started_at"] {
		return ErrSignalingToken
	}
	if (c.Kind != "" && c.Kind != "standard") || !identifier.Valid(c.Subject) || !identifier.Valid(c.Room()) || !identifier.Valid(c.SessionID()) || !identifier.Valid(c.RootID()) {
		return ErrSignalingToken
	}
	for _, k := range []string{"vks_is_host", "vks_default_microphone", "vks_default_camera", "vks_default_screen"} {
		if c.Attributes[k] != "true" && c.Attributes[k] != "false" {
			return ErrSignalingToken
		}
	}
	if c.BridgeSession() != "" {
		pair := strings.Split(c.BridgeSession(), ":")
		if len(pair) != 2 || !identifier.Valid(pair[0]) || !identifier.Valid(pair[1]) {
			return ErrSignalingToken
		}
	}
	for k, v := range c.Video {
		switch k {
		case "room":
		case "roomJoin", "canSubscribe":
			if v != true {
				return ErrSignalingToken
			}
		case "canPublish", "canPublishData", "canUpdateOwnMetadata":
			if v != false {
				return ErrSignalingToken
			}
		default:
			return ErrSignalingToken
		}
	}
	for _, k := range []string{"roomJoin", "canSubscribe"} {
		if c.Video[k] != true {
			return ErrSignalingToken
		}
	}
	for _, k := range []string{"canPublish", "canPublishData", "canUpdateOwnMetadata"} {
		if c.Video[k] != false {
			return ErrSignalingToken
		}
	}
	return nil
}

func (k LiveKitKey) VerifyHuman(raw string) (HumanClaims, error) {
	var c HumanClaims
	if len(raw) == 0 || len(raw) > 16384 || k.APIKey == "" || len(k.Secret) == 0 {
		return c, ErrSignalingToken
	}
	_, err := jwt.ParseWithClaims(raw, &c, func(*jwt.Token) (any, error) { return k.Secret, nil }, jwt.WithValidMethods([]string{"HS256"}), jwt.WithIssuer(k.APIKey), jwt.WithExpirationRequired(), jwt.WithIssuedAt())
	if err != nil {
		return HumanClaims{}, ErrSignalingToken
	}
	return c, nil
}

// SameAdmission rejects refreshes that change any signed admission coordinate,
// role, defaults, or display name; refreshed expiry alone may change.
func (c HumanClaims) SameAdmission(other HumanClaims) bool {
	if c.Subject != other.Subject || c.Room() != other.Room() || c.Name != other.Name || len(c.Attributes) != len(other.Attributes) {
		return false
	}
	for k, v := range c.Attributes {
		if other.Attributes[k] != v {
			return false
		}
	}
	return true
}
