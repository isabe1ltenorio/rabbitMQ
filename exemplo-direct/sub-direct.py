import pika
import sys

class RabbitmqConsumer:
    def __init__(self, queue_name, routing_key, callback) -> None:
        self.__host = "localhost"
        self.__port = 5672
        self.__username = "guest"
        self.__password = "guest"
        self.__queue = queue_name
        self.__exchange = "notificacoes"
        self.__routing_key = routing_key
        self.__callback = callback
        self.__channel = self.__create_channel()

    def __create_channel(self):
        connection_parameters = pika.ConnectionParameters(
            host=self.__host,
            port=self.__port,
            credentials=pika.PlainCredentials(
                username=self.__username,
                password=self.__password
            )
        )

        channel = pika.BlockingConnection(connection_parameters).channel()
        channel.queue_declare(
            queue=self.__queue,
            durable=True
        )
        channel.queue_bind(
            exchange=self.__exchange,
            queue=self.__queue,
            routing_key=self.__routing_key
        )
        channel.basic_consume(
            queue=self.__queue,
            auto_ack=True,
            on_message_callback=self.__callback
        )

        return channel
    
    def start(self):
        print(f'[{self.__queue.upper()}] Escutando na porta 5672 (routing_key: {self.__routing_key})')
        self.__channel.start_consuming()

def minha_callback(queue_name):
    def callback(ch, method, properties, body):
        print(f'[{queue_name.upper()}] Recebeu: {body}')
    return callback

if len(sys.argv) < 2:
    print("Uso: python consumer.py [cadastro|compra]")
    sys.exit(1)

tipo = sys.argv[1]

if tipo == "cadastro":
    rabitmq_consumer = RabbitmqConsumer("fila_cadastro", "novo_usuario", minha_callback("fila_cadastro"))
elif tipo == "compra":
    rabitmq_consumer = RabbitmqConsumer("fila_pedido", "nova_compra", minha_callback("fila_compra"))
else:
    print("Tipo inválido! Use 'cadastro' ou 'compra'")
    sys.exit(1)

rabitmq_consumer.start()