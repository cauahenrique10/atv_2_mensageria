#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

export AWS_ACCESS_KEY_ID=x
export AWS_SECRET_ACCESS_KEY=x
export AWS_DEFAULT_REGION=us-east-1
ENDPOINT="http://localhost:9324"
QUEUE_URL="$ENDPOINT/000000000000/guias"
DLQ_URL="$ENDPOINT/000000000000/guias-dlq"

mkdir -p evidencias

check_elasticmq() {
  if ! aws sqs list-queues --endpoint-url "$ENDPOINT" >/dev/null 2>&1; then
    echo "ERRO: ElasticMQ nao esta respondendo em $ENDPOINT."
    echo "Em outro terminal, execute:"
    echo "  docker run --rm -p 9324:9324 softwaremill/elasticmq-native"
    exit 1
  fi
}

setup_queue() {
  echo "Criando fila 'guias' (VisibilityTimeout=15)..."
  aws sqs create-queue \
    --queue-name guias \
    --attributes VisibilityTimeout=15 \
    --endpoint-url "$ENDPOINT"
}

reset_sem_dlq() {
  echo "Recriando fila 'guias' sem RedrivePolicy (VisibilityTimeout=15)..."
  aws sqs delete-queue --queue-url "$QUEUE_URL" --endpoint-url "$ENDPOINT" >/dev/null 2>&1 || true
  setup_queue >/dev/null
  sleep 1
}

setup_dlq() {
  echo "Criando fila 'guias-dlq'..."
  aws sqs create-queue --queue-name guias-dlq --endpoint-url "$ENDPOINT" >/dev/null
  DLQ_ARN=$(aws sqs get-queue-attributes \
    --queue-url "$DLQ_URL" \
    --attribute-names QueueArn \
    --endpoint-url "$ENDPOINT" \
    --query 'Attributes.QueueArn' \
    --output text)

  echo "Configurando RedrivePolicy na fila 'guias' (maxReceiveCount=3 -> $DLQ_ARN)..."
  aws sqs set-queue-attributes \
    --queue-url "$QUEUE_URL" \
    --attributes "{\"RedrivePolicy\":\"{\\\"deadLetterTargetArn\\\":\\\"$DLQ_ARN\\\",\\\"maxReceiveCount\\\":\\\"3\\\"}\"}" \
    --endpoint-url "$ENDPOINT"
  aws sqs purge-queue --queue-url "$QUEUE_URL" --endpoint-url "$ENDPOINT" >/dev/null 2>&1 || true
  aws sqs purge-queue --queue-url "$DLQ_URL" --endpoint-url "$ENDPOINT" >/dev/null 2>&1 || true
  sleep 1
}

run_teste1() {
  echo "=== Teste 1: Um consumidor ==="
  reset_sem_dlq
  python -u consumidor.py > evidencias/teste1-um-consumidor.txt 2>&1 &
  CONS_PID=$!
  sleep 2
  python -u produtor.py
  echo "Aguardando ~38s para observar a mensagem invalida reaparecer..."
  sleep 38
  kill "$CONS_PID" 2>/dev/null || true
  wait "$CONS_PID" 2>/dev/null || true
  echo "Salvo em evidencias/teste1-um-consumidor.txt"
}

run_teste2() {
  echo "=== Teste 2: Dois consumidores ==="
  reset_sem_dlq
  python -u consumidor.py > evidencias/teste2-consumidor-A.txt 2>&1 &
  PID_A=$!
  python -u consumidor.py > evidencias/teste2-consumidor-B.txt 2>&1 &
  PID_B=$!
  sleep 2
  python -u produtor.py
  echo "Aguardando ~38s para observar divisao e reentrega..."
  sleep 38
  kill "$PID_A" "$PID_B" 2>/dev/null || true
  wait "$PID_A" "$PID_B" 2>/dev/null || true
  echo "Salvo em evidencias/teste2-consumidor-A.txt e evidencias/teste2-consumidor-B.txt"
}

run_teste3() {
  echo "=== Teste 3: DLQ (maxReceiveCount=3) ==="
  setup_dlq
  TMP_CONS=$(mktemp)
  TMP_PROD=$(mktemp)

  python -u consumidor.py > "$TMP_CONS" 2>&1 &
  CONS_PID=$!
  sleep 2
  python -u produtor.py > "$TMP_PROD" 2>&1
  echo "Aguardando ~52s para 3 tentativas e ida para a DLQ..."
  sleep 52
  kill "$CONS_PID" 2>/dev/null || true
  wait "$CONS_PID" 2>/dev/null || true

  {
    echo "=== 1. Atributos da fila principal (guias) com RedrivePolicy ==="
    aws sqs get-queue-attributes \
      --queue-url "$QUEUE_URL" \
      --attribute-names VisibilityTimeout RedrivePolicy QueueArn \
      --endpoint-url "$ENDPOINT"
    echo ""
    echo "=== 2. Saida do produtor.py ==="
    cat "$TMP_PROD"
    echo ""
    echo "=== 3. Saida do consumidor.py (mesmo codigo original) ==="
    cat "$TMP_CONS"
    echo ""
    echo "=== 4. Contagem de mensagens na fila principal (guias) ==="
    aws sqs get-queue-attributes \
      --queue-url "$QUEUE_URL" \
      --attribute-names ApproximateNumberOfMessages ApproximateNumberOfMessagesNotVisible \
      --endpoint-url "$ENDPOINT"
    echo ""
    echo "=== 5. Contagem de mensagens na DLQ (guias-dlq) ==="
    aws sqs get-queue-attributes \
      --queue-url "$DLQ_URL" \
      --attribute-names ApproximateNumberOfMessages \
      --endpoint-url "$ENDPOINT"
    echo ""
    echo "=== 6. Mensagem movida para a DLQ (guias-dlq) ==="
    aws sqs receive-message \
      --queue-url "$DLQ_URL" \
      --attribute-names All \
      --visibility-timeout 0 \
      --endpoint-url "$ENDPOINT"
  } > evidencias/teste3-dlq.txt 2>&1

  rm -f "$TMP_CONS" "$TMP_PROD"
  echo "Salvo em evidencias/teste3-dlq.txt"
}

show_status() {
  echo "=== Filas existentes ==="
  aws sqs list-queues --endpoint-url "$ENDPOINT"
  echo "=== Atributos de guias ==="
  aws sqs get-queue-attributes --queue-url "$QUEUE_URL" --attribute-names All --endpoint-url "$ENDPOINT" || true
  echo "=== Atributos de guias-dlq ==="
  aws sqs get-queue-attributes --queue-url "$DLQ_URL" --attribute-names All --endpoint-url "$ENDPOINT" || true
}

CMD="${1:-tudo}"
check_elasticmq

case "$CMD" in
  setup)
    setup_queue
    ;;
  sem-dlq)
    setup_queue >/dev/null
    reset_sem_dlq
    ;;
  setup-dlq)
    setup_queue >/dev/null
    setup_dlq
    ;;
  teste1)
    setup_queue >/dev/null
    run_teste1
    ;;
  teste2)
    setup_queue >/dev/null
    run_teste2
    ;;
  teste3)
    setup_queue >/dev/null
    run_teste3
    ;;
  status)
    show_status
    ;;
  tudo)
    setup_queue
    run_teste1
    run_teste2
    run_teste3
    echo "Demonstracao completa finalizada!"
    ;;
  *)
    echo "Uso: $0 [tudo|setup|sem-dlq|setup-dlq|teste1|teste2|teste3|status]"
    exit 1
    ;;
esac
