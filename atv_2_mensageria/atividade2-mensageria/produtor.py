import json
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


def main() -> None:
    for i in range(1, 21):
        pedido = {
            "requisicaoId": f"R-{i:03d}",
            "hospital": "H-Recife",
        }
        sqs.send_message(
            QueueUrl=queue_url,
            MessageBody=json.dumps(pedido),
        )

    pedido_invalido = {"hospital": "H-Recife"}
    sqs.send_message(
        QueueUrl=queue_url,
        MessageBody=json.dumps(pedido_invalido),
    )

    print("21 mensagens enviadas", flush=True)


if __name__ == "__main__":
    main()
