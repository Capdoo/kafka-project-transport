# Kafka Project Transport

_Envio de mensajes por tópicos en Kafka para la recarga de tarjetas de transporte_

## Infraestructura

_Se tiene la infraestructura en docker-compose.yml._

Se configuran kafka, schema-registry, akhq, conduktor y mysql.

```
docker compose up -d
```

Mira **Deployment** para conocer como desplegar el proyecto.


### Contratos avro 

_Una serie de ejemplos paso a paso que te dice lo que debes ejecutar para tener un entorno de desarrollo ejecutandose_

_Version 1 Ejemplo_

```
{
    "eventId": "evt-001-{{$randomUUID}}",
    "correlationId": "corr-20261121-000001",
    "occurredAt": 1795302000000,
    "rechargeId": "rch-002-{{$randomUUID}}",
    "cardId": "CARD-987654321",
    "customerId": "CUS-123456",
    "customerMail": "mazher_2010@hotmail.com",
    "amount": 15,
    "currency": "PEN",
    "payment": "YAPE",
    "source": "recharge-service"
}
```

_Version 2 Ejemplo_

```
  {
    "eventId": "evt-002-{{$randomUUID}}",
    "correlationId": "corr-002",
    "occurredAt": 1763800000000,
    "rechargeId": "rch-002-{{$randomUUID}}",
    "cardId": "card-987654320",
    "customerId": "CUS-456",
    "customerMail": "mazher_2010@hotmail.com",
    "amount": 20,
    "currency": "PEN",
    "payment": "YAPE",
    "source": "recharge-service",
    "paymentInfo": {
      "provider": "YAPE",
      "providerTransactionId": "yape-tx-789",
      "confirmedAt": 1763800005000
    }
  }
```

_Manejo de errores: Guardar mensajes pendientes en MySQL: Estado Pendiente_

![description](ERR_STEP_1.jpg)

_Estabilización del ambiente_


_Manejo de errores: Cambiar estado de mensajes en MySQL : Estado Enviado_

![description](ERR_STEP_2.jpg)



---
[Rafael Ñontol](https://github.com/Capdoo)