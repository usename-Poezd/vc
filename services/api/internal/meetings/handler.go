package meetings

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"dipl/api/internal/identifier"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type failure struct {
	status    int
	code      string
	message   string
	retryable bool
}

func (e *failure) Error() string { return e.code }

var (
	invalidRequest  = &failure{400, "invalid_request", "Некорректный запрос.", false}
	unauthenticated = &failure{401, "unauthenticated", "Требуется авторизация.", false}
	forbidden       = &failure{403, "forbidden", "Недостаточно прав.", false}
	notFound        = &failure{404, "not_found", "Встреча или участник не найдены.", false}
	invalidState    = &failure{409, "invalid_state", "Операция недоступна в текущем состоянии.", false}
	noCapacity      = &failure{503, "no_capacity", "Нет доступного маршрута подключения.", true}
	unavailable     = &failure{503, "dependency_unavailable", "Сервис временно недоступен.", true}
)

type meetingDB interface {
	rowQuerier
	Query(context.Context, string, ...any) (pgx.Rows, error)
	BeginTx(context.Context, pgx.TxOptions) (pgx.Tx, error)
}

type handler struct {
	db             meetingDB
	placement      Placement
	authenticate   func(*http.Request) (Principal, error)
	issue          func(Principal) (string, error)
	allowAnonymous bool
	hashSlots      chan struct{}
}

// New обслуживает жизненный цикл встреч и участие в них через маршруты /v1.
func New(db *pgxpool.Pool, placement Placement, authenticate func(*http.Request) (Principal, error), issue func(Principal) (string, error), allowAnonymous bool) http.Handler {
	h := &handler{db: db, placement: placement, authenticate: authenticate, issue: issue,
		allowAnonymous: allowAnonymous, hashSlots: make(chan struct{}, 2)}
	mux := http.NewServeMux()

	mux.HandleFunc("POST /v1/auth/register", browserPost(h.account(true)))
	mux.HandleFunc("POST /v1/auth/login", browserPost(h.account(false)))
	mux.HandleFunc("POST /v1/auth/session", browserPost(h.session))
	mux.HandleFunc("POST /v1/auth/logout", browserPost(h.logout))
	mux.HandleFunc("POST /v1/auth/prepare-anonymous", browserPost(h.anonymous(h.prepareAnonymous)))
	mux.HandleFunc("POST /v1/anonymous-meetings", browserPost(h.anonymous(h.createAnonymous)))

	mux.HandleFunc("GET /v1/meetings", h.wrap(h.list))
	mux.HandleFunc("POST /v1/meetings", h.wrap(h.create))
	mux.HandleFunc("GET /v1/meetings/{meeting_id}", h.wrap(h.get))

	for _, action := range []string{"start", "end", "cancel"} {
		mux.HandleFunc("POST /v1/meetings/{meeting_id}/"+action, h.wrap(h.changeState(action)))
	}

	mux.HandleFunc("POST /v1/meetings/{meeting_id}/join", h.wrap(h.join))
	mux.HandleFunc("POST /v1/meetings/{meeting_id}/guest", h.guest)

	return mux
}

type operation func(http.ResponseWriter, *http.Request, Principal) error

func (h *handler) wrap(next operation) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")

		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()
		r = r.WithContext(ctx)
		p, err := h.authorize(r)
		if err != nil {
			writeError(w, err)
			return
		}
		if !identifier.Valid(p.UserID) || (p.MeetingID != "" && !identifier.Valid(p.MeetingID)) {
			writeError(w, unauthenticated)
			return
		}

		if id := r.PathValue("meeting_id"); id != "" && !identifier.Valid(id) {
			writeError(w, invalidRequest)
			return
		}
		if id := r.PathValue("user_id"); id != "" && !identifier.Valid(id) {
			writeError(w, invalidRequest)
			return
		}

		if err := next(w, r, p); err != nil {
			writeError(w, err)
		}
	}
}

type errorDetail struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
}

func writeError(w http.ResponseWriter, err error) {
	e := unavailable
	var known *failure
	if errors.As(err, &known) {
		e = known
	}

	if e.status == http.StatusTooManyRequests {
		retry := "60"
		if e == hashBusy {
			retry = "1"
		}
		w.Header().Set("Retry-After", retry)
	}
	if e.status == http.StatusUnauthorized {
		w.Header().Set("WWW-Authenticate", "Bearer")
	}

	writeJSON(w, e.status, struct {
		Error     errorDetail `json:"error"`
		RequestID string      `json:"request_id"`
	}{errorDetail{e.code, e.message, e.retryable}, "req_" + rand.Text()})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	// Ответы содержат только типы, поддерживаемые JSON. При разрыве соединения
	// нельзя пытаться отправить клиенту второй HTTP-ответ.
	_ = json.NewEncoder(w).Encode(value)
}

func decodeJSON(w http.ResponseWriter, r *http.Request, value any) error {
	if contentType := r.Header.Get("Content-Type"); contentType != "" {
		mediaType, _, err := mime.ParseMediaType(contentType)
		if err != nil || mediaType != "application/json" {
			return invalidRequest
		}
	}

	r.Body = http.MaxBytesReader(w, r.Body, 8192)
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()

	if err := d.Decode(value); err != nil {
		return invalidRequest
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return invalidRequest
	}

	return nil
}

func parsePage(r *http.Request) (int, *pageCursor, error) {
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return 0, nil, invalidRequest
	}

	limit := 50
	if values, ok := query["limit"]; ok {
		if len(values) != 1 || values[0] == "" {
			return 0, nil, invalidRequest
		}

		limit, err = strconv.Atoi(values[0])
		if err != nil || limit < 1 || limit > 100 {
			return 0, nil, invalidRequest
		}
	}

	if values, ok := query["cursor"]; ok {
		if len(values) != 1 || len(values[0]) == 0 || len(values[0]) > 512 {
			return 0, nil, invalidRequest
		}

		data, err := base64.RawURLEncoding.Strict().DecodeString(values[0])
		if err != nil {
			return 0, nil, invalidRequest
		}
		var cursor pageCursor
		d := json.NewDecoder(bytes.NewReader(data))
		d.DisallowUnknownFields()
		if err := d.Decode(&cursor); err != nil || d.Decode(new(any)) != io.EOF || !identifier.Valid(cursor.MeetingID) || cursor.CreatedAt.IsZero() || cursor.CreatedAt.Location() != time.UTC {
			return 0, nil, invalidRequest
		}

		return limit, &cursor, nil
	}

	return limit, nil, nil
}
