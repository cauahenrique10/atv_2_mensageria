import json
import os
import boto3

ENDPOINT = "http://localhost:9324"

sqs = boto3.client(
    "sqs",
    endpoint_url=ENDPOINT,
    region_name="us-east-1",
    aws_access_key_id="x",
    aws_secret_access_key="x",
)

queue_url = sqs.get_queue_url(QueueName="guias")["QueueUrl"]


def processar(pedido: dict) -> None:
    if "requisicaoId" not in pedido or not pedido["requisicaoId"]:
        raise ValueError("Pedido inválido: campo 'requisicaoId' ausente")
    print(os.getpid(), "guia G-" + pedido["requisicaoId"], pedido.get("hospital"), flush=True)


def main() -> None:
    print(f"[consumidor PID={os.getpid()}] Escutando fila: {queue_url}", flush=True)
    while True:
        resp = sqs.receive_message(
            QueueUrl=queue_url,
            MaxNumberOfMessages=10,
            WaitTimeSeconds=10,
            MessageSystemAttributeNames=["ApproximateReceiveCount"],
        )
        for msg in resp.get("Messages", []):
            try:
                pedido = json.loads(msg["Body"])
                processar(pedido)
                sqs.delete_message(
                    QueueUrl=queue_url,
                    ReceiptHandle=msg["ReceiptHandle"],
                )
            except Exception as exc:
                print(
                    "falhou; volta para a fila:",
                    exc,
                    msg.get("Attributes"),
                    flush=True,
                )


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print(f"\n[consumidor PID={os.getpid()}] Encerrado.", flush=True)
