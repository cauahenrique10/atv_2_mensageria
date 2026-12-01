# Atividade Individual 2 — Mensageria (Rota Vital)

Implementação de comunicação assíncrona compatível com **Amazon SQS** para o sistema **Rota Vital** (emissão de guias de transporte hospitalar), utilizando o **Caminho A: ElasticMQ local em Docker**, sem necessidade de conta em provedor de nuvem.

## Caminho escolhido e stack
- **Broker SQS local:** `softwaremill/elasticmq-native` (porta `9324`)
- **Linguagem / SDK:** Python 3.12 + `boto3`
- **CLI:** AWS CLI v2 (`--endpoint-url http://localhost:9324`)
- **Credenciais locais (fictícias):** `AWS_ACCESS_KEY_ID=x`, `AWS_SECRET_ACCESS_KEY=x`, `AWS_DEFAULT_REGION=us-east-1`

## Estrutura da pasta
- `produtor.py` — publica 20 pedidos válidos (`R-001` a `R-020`, `hospital: H-Recife`) e 1 pedido inválido (`{"hospital": "H-Recife"}`, sem `requisicaoId`).
- `consumidor.py` — lê mensagens em loop (`MaxNumberOfMessages=10`, `WaitTimeSeconds=10`), processa e só chama `delete_message` após sucesso; em erro, imprime o motivo e `ApproximateReceiveCount`.
- `rodar_demo.sh` — script auxiliar para configurar as filas e reproduzir os testes.
- `requirements.txt` — dependência (`boto3`).
- `evidencias/` — logs de execução e prints de tela.

---

## Como rodar (passo a passo)

### Pré-requisitos
- Docker Desktop ativo
- AWS CLI v2
- Python 3.12 com dependências instaladas:
  ```bash
  pip install -r requirements.txt
  ```

### 1. Subir a fila ElasticMQ (Terminal 1)
Deixe este terminal aberto rodando o container:
```bash
docker run --rm -p 9324:9324 softwaremill/elasticmq-native
```

### 2. Criar a fila `guias` (Terminal 2)
No Git Bash ou WSL, dentro da pasta `atividade2-mensageria/`:
```bash
export AWS_ACCESS_KEY_ID=x AWS_SECRET_ACCESS_KEY=x AWS_DEFAULT_REGION=us-east-1
aws sqs create-queue --queue-name guias --attributes VisibilityTimeout=15 --endpoint-url http://localhost:9324
```

### 3. Teste 1 — Um consumidor (sem DLQ)
- No **Terminal 2**, inicie um consumidor:
  ```bash
  python -u consumidor.py
  ```
- No **Terminal 3**, execute o produtor:
  ```bash
  python -u produtor.py
  ```
- Observe as 20 guias (`G-R-001` a `G-R-020`) sendo emitidas e a mensagem inválida voltando a cada ~15 s com `ApproximateReceiveCount` aumentando (`1`, `2`, `3`...).

### 4. Teste 2 — Dois consumidores em paralelo
- Interrompa o consumidor anterior (`Ctrl+C`) e limpe a fila se necessário (`./rodar_demo.sh sem-dlq`).
- Abra **dois terminais separados** e rode `python -u consumidor.py` em cada um (eles terão PIDs diferentes).
- Em outro terminal, rode `python -u produtor.py` e observe a divisão das mensagens entre os dois PIDs.

### 5. Teste 3 (Opcional) — Configurar e testar DLQ (`guias-dlq`)
Crie a fila de destino e configure a `RedrivePolicy` com `maxReceiveCount=3`:
```bash
aws sqs create-queue --queue-name guias-dlq --endpoint-url http://localhost:9324
DLQ_ARN=$(aws sqs get-queue-attributes --queue-url http://localhost:9324/000000000000/guias-dlq --attribute-names QueueArn --endpoint-url http://localhost:9324 --query 'Attributes.QueueArn' --output text)
aws sqs set-queue-attributes \
  --queue-url http://localhost:9324/000000000000/guias \
  --attributes "{\"RedrivePolicy\":\"{\\\"deadLetterTargetArn\\\":\\\"$DLQ_ARN\\\",\\\"maxReceiveCount\\\":\\\"3\\\"}\"}" \
  --endpoint-url http://localhost:9324
```
Depois rode `python -u consumidor.py` e `python -u produtor.py`. Após 3 falhas, a mensagem inválida sai da fila `guias` e pode ser inspecionada em `guias-dlq`:
```bash
aws sqs receive-message --queue-url http://localhost:9324/000000000000/guias-dlq --attribute-names All --visibility-timeout 0 --endpoint-url http://localhost:9324
```

### Atalho com `rodar_demo.sh`
Com o ElasticMQ rodando no Terminal 1, também é possível usar:
```bash
./rodar_demo.sh tudo       # executa testes 1, 2 e 3 salvando logs em evidencias/
./rodar_demo.sh sem-dlq    # remove RedrivePolicy e limpa a fila guias (para gravar sem DLQ)
./rodar_demo.sh setup-dlq  # cria guias-dlq e aplica RedrivePolicy (maxReceiveCount=3)
./rodar_demo.sh status     # mostra filas e atributos atuais
```

---

## Respostas às perguntas

### 1. Por que o consumidor só apaga a mensagem depois de processar? O que aconteceria se apagasse antes?
Eu só chamo `delete_message` depois que `processar(pedido)` termina sem erro porque apagar a mensagem confirma para a fila que aquela guia foi emitida com sucesso. Se eu apagasse antes de processar e ocorresse uma falha (como no meu Teste 1, PID `22484`, quando `processar` lançou `ValueError` por falta de `requisicaoId`) ou o processo caísse no meio, a mensagem sumiria da fila e o pedido seria perdido sem reprocessamento.

### 2. Com dois consumidores, como as mensagens se dividiram? A ordem foi mantida? O que a documentação do SQS diz sobre ordem em filas padrão?
No meu Teste 2, as 20 mensagens válidas se dividiram igualmente entre os dois processos: o consumidor A (PID `8572`) processou 10 guias (`R-001`, `R-005`, `R-006`, `R-007`, `R-009`, `R-010`, `R-013`, `R-015`, `R-017`, `R-020`) e o consumidor B (PID `10468`) processou as outras 10 (`R-002`, `R-003`, `R-004`, `R-008`, `R-011`, `R-012`, `R-014`, `R-016`, `R-018`, `R-019`). A ordem global **não** foi mantida de forma sequencial entre os dois consumidores (elas saíram intercaladas, e até a mensagem inválida alternou entre o PID `8572` nas tentativas `1` e `3` e o PID `10468` na tentativa `2`). Segundo a documentação oficial do Amazon SQS, filas padrão (*Standard queues*) oferecem apenas ordenação **best-effort** (melhor esforço): por serem distribuídas e permitirem leitura paralela, mensagens podem chegar fora de ordem; quando ordem estrita é obrigatória, a AWS indica usar filas **FIFO**.

### 3. A fila padrão entrega pelo menos uma vez e a mesma mensagem pode chegar duas vezes. O que isso exige do consumidor? Como torná-lo idempotente?
A documentação oficial do Amazon SQS define entrega **at-least-once** (pelo menos uma vez) para filas padrão: por falhas de rede, expiração de *visibility timeout* ou arquitetura distribuída, uma mensagem já entregue pode aparecer novamente. Isso exige que o consumidor seja **idempotente**, ou seja, processar o mesmo pedido duas vezes precisa produzir o mesmo efeito final sem emitir guia duplicada. Para tornar o `consumidor.py` idempotente, eu registraria o `requisicaoId` (ex.: `R-005`) em banco de dados com restrição de unicidade (`UNIQUE`) ou verificaria antes se a guia daquela requisição já foi criada — se já existir, não emito outra e apenas confirmo com `delete_message`.

### 4. Explique o visibility timeout com o que vimos na mensagem inválida. Para que serve uma DLQ?
O **visibility timeout** (configurado em `15` segundos na fila `guias`) é a janela em que uma mensagem entregue a um consumidor fica oculta para os demais enquanto ele a processa. Como a mensagem inválida `{"hospital": "H-Recife"}` falhou no `processar()`, o `delete_message` não foi executado; após ~15 segundos o timeout venceu, ela voltou a ficar visível e foi reentregue com `ApproximateReceiveCount` subindo (`'1'`, `'2'`, `'3'` no Teste 1, e alternando entre os PIDs `8572` e `10468` no Teste 2). A **DLQ (Dead-Letter Queue)** serve para tirar de circulação mensagens que falham repetidamente: no Teste 3 (PID `20144`), com `maxReceiveCount=3` na `RedrivePolicy`, após 3 falhas a fila `guias` zerou (`ApproximateNumberOfMessages: "0"`) e a mensagem inválida foi movida para `guias-dlq` (`ApproximateNumberOfMessages: "1"`), evitando loop infinito e permitindo inspeção posterior.

### 5. No Rota Vital, qual a diferença entre o hospital chamar a emissão de guia diretamente (síncrono) e passar por uma fila (assíncrono)? O que se ganha e o que se perde?
Na chamada **síncrona** (ex.: requisição HTTP direta), o hospital fica esperando o serviço emissor concluir; se o emissor estiver lento ou fora do ar, o hospital recebe erro na hora. Passando por uma **fila (assíncrono)**, o hospital só envia o pedido para a fila e segue trabalhando, enquanto os consumidores processam em segundo plano. **Ganha-se** desacoplamento, tolerância a picos e quedas temporárias (as mensagens ficam retidas na fila), escala horizontal simples (basta abrir mais consumidores como no Teste 2) e isolamento de erros com DLQ. **Perde-se** a confirmação imediata da guia na mesma chamada (sendo necessário consultar o status ou notificar depois) e passa a ser necessário tratar ordem *best-effort*, entrega *at-least-once* e idempotência no consumidor.

---

## Uso de IA
- **Ferramenta utilizada:** Antigravity
- **Finalidade:** gerar a estrutura inicial dos códigos Python (`produtor.py`, `consumidor.py`), o script `rodar_demo.sh`, apoiar na execução dos testes locais e elaborar o rascunho deste `README.md`.
- **Como foi validado:** revisão manual dos códigos Python e da configuração das filas no ElasticMQ (`VisibilityTimeout=15` e `RedrivePolicy` com `maxReceiveCount=3`), execução completa dos três cenários de teste salvos em `evidencias/` (1 consumidor, 2 consumidores com PIDs distintos e redirecionamento da mensagem inválida para `guias-dlq`), além de conferência das respostas com a documentação oficial do Amazon SQS.

---

## Evidências

Arquivos de saída coletados em `evidencias/`:
- [evidencias/teste1-um-consumidor.txt](evidencias/teste1-um-consumidor.txt) — execução com 1 consumidor (PID `22484`), 20 guias emitidas e mensagem inválida retornando a cada ~15 s (`ApproximateReceiveCount` `1`, `2`, `3`).
- [evidencias/teste2-consumidor-A.txt](evidencias/teste2-consumidor-A.txt) — saída do consumidor A (PID `8572`) com 10 guias e tentativas `1` e `3` da mensagem inválida.
- [evidencias/teste2-consumidor-B.txt](evidencias/teste2-consumidor-B.txt) — saída do consumidor B (PID `10468`) com 10 guias e tentativa `2` da mensagem inválida.
- [evidencias/teste3-dlq.txt](evidencias/teste3-dlq.txt) — configuração da `RedrivePolicy` (`maxReceiveCount=3`), execução do consumidor (PID `20144`), fila `guias` zerada e mensagem inválida movida para `guias-dlq`.

Prints dos terminais (salvos em `evidencias/`):

1. **ElasticMQ no ar (Docker):** [evidencias/print-01-elasticmq.jpg](evidencias/print-01-elasticmq.jpg)
   ![ElasticMQ no ar](evidencias/print-01-elasticmq.jpg)
2. **Criação da fila `guias` (`VisibilityTimeout=15`):** [evidencias/print-02-criar-fila.jpg](evidencias/print-02-criar-fila.jpg)
   ![Criação da fila guias](evidencias/print-02-criar-fila.jpg)
3. **Produtor enviando as 21 mensagens:** [evidencias/print-03-produtor.jpg](evidencias/print-03-produtor.jpg)
   ![Produtor enviando 21 mensagens](evidencias/print-03-produtor.jpg)
4. **Consumidor 1 (`PID=22068`) processando parte das guias:** [evidencias/print-04-consumidor-1.jpg](evidencias/print-04-consumidor-1.jpg)
   ![Consumidor 1 processando guias](evidencias/print-04-consumidor-1.jpg)
5. **Consumidor 2 processando guias e recebendo reentregas (`ApproximateReceiveCount` pares):** [evidencias/print-05-consumidor-2-e-reentrega.jpg](evidencias/print-05-consumidor-2-e-reentrega.jpg)
   ![Consumidor 2 e reentrega](evidencias/print-05-consumidor-2-e-reentrega.jpg)
6. **Consumidor 1 recebendo reentregas da mensagem inválida (`ApproximateReceiveCount` subindo):** [evidencias/print-06-mensagem-invalida-reentrega.jpg](evidencias/print-06-mensagem-invalida-reentrega.jpg)
   ![Mensagem inválida voltando](evidencias/print-06-mensagem-invalida-reentrega.jpg)
7. **Mensagem inválida na DLQ (`guias-dlq`) após 3 tentativas:** [evidencias/print-07-dlq.jpg](evidencias/print-07-dlq.jpg)
   ![Mensagem na DLQ](evidencias/print-07-dlq.jpg)
