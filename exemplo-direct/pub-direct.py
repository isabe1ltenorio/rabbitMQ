import pika
import json
from datetime import datetime

class RabbitmqDirectPublisher:
    def __init__(self):
        self.__exchange = "notificacoes"
        self.__connection = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
        self.__channel = self.__connection.channel()
        
        self.__channel.exchange_declare(
            exchange=self.__exchange, 
            exchange_type="direct",
            durable=True
        )

    def send_message(self, routing_key: str, body: dict):
        """
        Envia mensagem com routing_key específica
        routing_key: 'novo_usuario' ou 'nova_compra'
        """
        self.__channel.basic_publish(
            exchange=self.__exchange,
            routing_key=routing_key, 
            body=json.dumps(body, ensure_ascii=False),
            properties=pika.BasicProperties(
                delivery_mode=2,
            )
        )
        print(f"Mensagem enviada para routing_key '{routing_key}'")

    def close(self):
        self.__connection.close()

if __name__ == "__main__":
    pub = RabbitmqDirectPublisher()
    
    try:
        # Envia com routing_key 'novo_usuario' → vai pra fila_cadastro
        pub.send_message("novo_usuario", {
            "evento": "novo_usuario",
            "dados": {
                "id": 123,
                "nome": "Isabel Tenorio",
                "email": "isabel.tenorio@email.com",
                "telefone": "+55 87 97777-8888"
            },
            "timestamp": datetime.now().isoformat()
        })
        
        # Envia com routing_key 'nova_compra' → vai pra fila_pedido
        pub.send_message("nova_compra", {
            "evento": "nova_compra",
            "timestamp": datetime.now().isoformat(),
            "dados": {
                "id_pedido": 456,
                "id_usuario": 123,
                "valor_total": 150.75,
                "produtos": [
                    {"nome": "Notebook", "preco": 100.50},
                    {"nome": "Mouse", "preco": 50.25}
                ]
            }
        })
        
        # Mais um usuário
        pub.send_message("novo_usuario", {
            "evento": "novo_usuario",
            "dados": {
                "id": 321,
                "nome": "Matheus Marcos",
                "email": "matheus.marcos@email.com",
                "telefone": "+55 87 99999-8888"
            },
            "timestamp": datetime.now().isoformat()
        })     
        
    finally:
        pub.close()