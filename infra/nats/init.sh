#!/bin/sh
set -eu
set -o pipefail

# Все инструменты уже есть в закреплённом nats-box. Сетевых установок нет.
# --raw CLI при тайм-ауте может завершиться с кодом 0: проверяем JSON-ответ,
# а также каждую ошибку JetStream отдельно, не скрывая её повторным create.
request() {
  # CLI не должен читать из того же stdin, что и цикл по топологии.
  response=$(nats --no-context --inbox-prefix _INBOX.bootstrap request --raw "$1" "$2" </dev/null)
  if ! printf '%s\n' "$response" | jq -e 'type == "object" and has("type")' >/dev/null; then
    printf 'Нет корректного ответа JetStream: %s\n' "$1" >&2
    return 1
  fi
  printf '%s\n' "$response"
}

require_success() {
  if printf '%s\n' "$1" | jq -e 'has("error")' >/dev/null; then
    printf '%s\n' "$1" | jq -c '{type, error}' >&2
    return 1
  fi
}

jq -c '.streams[]' /etc/nats/topology.json | while IFS= read -r config; do
  name=$(printf '%s\n' "$config" | jq -r '.name')
  info=$(request "\$JS.API.STREAM.INFO.$name" '{}')
  if printf '%s\n' "$info" | jq -e '.error.err_code == 10059' >/dev/null; then
    action=CREATE
  else
    require_success "$info"
    action=UPDATE
  fi
  result=$(request "\$JS.API.STREAM.$action.$name" "$config")
  require_success "$result"
  printf 'Stream %s: %s\n' "$name" "$action"
done

# Durable CREATE API делает upsert; не удаляет consumer, ack cursor и backlog.
# Новый api получает всю сохранившуюся историю MEETINGS через deliver_policy=all;
# повторный запуск сохраняет его курсор, как и курсоры существующих воркеров.
# Несовместимое изменение завершается ошибкой вместо потери состояния.
jq -c '.consumers[]' /etc/nats/topology.json | while IFS= read -r config; do
  stream=$(printf '%s\n' "$config" | jq -r '.stream_name')
  durable=$(printf '%s\n' "$config" | jq -r '.config.durable_name')
  result=$(request "\$JS.API.CONSUMER.DURABLE.CREATE.$stream.$durable" "$config")
  require_success "$result"
  printf 'Consumer %s/%s: готов\n' "$stream" "$durable"
done
