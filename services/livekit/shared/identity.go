package rtc

import "strings"

func validID(id string) bool {
	if len(id) == 0 || len(id) > 128 {
		return false
	}
	for i := range len(id) {
		c := id[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

// Доверенный издатель JWT резервирует bridge:<id> за мостами.
// Проверяем подписанную identity, а не отображаемое имя.
func isBridgeIdentity(id string) bool {
	edge, ok := strings.CutPrefix(id, "bridge:")
	return ok && validID(edge)
}
