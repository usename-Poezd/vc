// Package tokens разделяет пропуска REST API и права подключения к LiveKit.
// У них разные ключи, получатели и сроки действия.
package tokens

import (
	"errors"
	"net/http"
	"strings"
	"time"

	"dipl/api/internal/identifier"
	"dipl/api/internal/meetings"
	"github.com/golang-jwt/jwt/v5"
)

const (
	issuer   = "vks"
	audience = "vks-api"
)

// AccessKey подписывает и проверяет только пропуска REST API.
type AccessKey []byte

type accessClaims struct {
	jwt.RegisteredClaims
	Organizer   bool   `json:"organizer,omitempty"`
	MeetingID   string `json:"meeting_id,omitempty"`
	DisplayName string `json:"display_name,omitempty"`
}

// Validate вызывается и при выпуске, и при проверке подписи библиотекой JWT.
// Организатор управляет своими встречами, приглашённый получает доступ к одной.
func (c accessClaims) Validate() error {
	organizer := c.Organizer && c.MeetingID == ""
	guest := !c.Organizer && identifier.Valid(c.MeetingID)

	if c.DisplayName != "" {
		name, err := meetings.NormalizeDisplayName(c.DisplayName)
		if err != nil || name != c.DisplayName || !guest {
			return errors.New("invalid guest display name or scope")
		}
	}
	if !identifier.Valid(c.Subject) || !(organizer || guest) {
		return errors.New("expected a user ID and exactly one of -organizer or -meeting ID")
	}

	return nil
}

// Issue выдаёт часовой пропуск с одной областью доступа.
func (key AccessKey) Issue(p meetings.Principal) (string, error) {
	if p.SessionKind != "" {
		return "", errors.New("cannot issue a JWT for a browser session")
	}
	c := accessClaims{
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    issuer,
			Audience:  jwt.ClaimStrings{audience},
			Subject:   p.UserID,
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
		},
		Organizer:   p.Organizer,
		MeetingID:   p.MeetingID,
		DisplayName: p.DisplayName,
	}

	if err := c.Validate(); err != nil {
		return "", err
	}

	return jwt.NewWithClaims(jwt.SigningMethodHS256, c).SignedString([]byte(key))
}

// Authenticate берёт идентификатор участника только из проверенного Bearer JWT.
func (key AccessKey) Authenticate(req *http.Request) (meetings.Principal, error) {
	scheme, raw, ok := strings.Cut(req.Header.Get("Authorization"), " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || len(req.Header.Values("Authorization")) != 1 {
		return meetings.Principal{}, errors.New("expected bearer token")
	}

	p, _, err := key.Verify(raw)
	return p, err
}

// Verify проверяет API JWT и возвращает подписанный срок его действия.
func (key AccessKey) Verify(raw string) (meetings.Principal, time.Time, error) {
	var c accessClaims
	_, err := jwt.ParseWithClaims(raw, &c, func(*jwt.Token) (any, error) { return []byte(key), nil },
		jwt.WithValidMethods([]string{"HS256"}),
		jwt.WithExpirationRequired(),
		jwt.WithIssuer(issuer),
		jwt.WithAudience(audience),
	)
	if err != nil {
		return meetings.Principal{}, time.Time{}, err
	}

	return meetings.Principal{UserID: c.Subject, Organizer: c.Organizer, MeetingID: c.MeetingID, DisplayName: c.DisplayName}, c.ExpiresAt.Time, nil
}
