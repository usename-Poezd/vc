// Package identifier проверяет идентификаторы API по контракту common.schema.json.
package identifier

import "regexp"

var pattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

// Valid проверяет, что ID занимает ровно один сегмент пути и один токен NATS.
// Разделители и подстановочные символы нельзя принимать даже из подписанного JWT.
func Valid(s string) bool {
	return pattern.MatchString(s)
}
