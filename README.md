# Тестовое задание для "НДМ Системы" на должность Go разработчика

Запуск

```bash
go run main.go -host 127.0.0.1 -port 8080 -maxTimeout 60
```

Положить в очередь

```bash
curl -XPUT http://127.0.0.1:8080/queueName?v=message
```

Достать из очереди

```bash
curl http://127.0.0.1:8080/queueName?timeout=5
```

_Timeout <= 0 - сразу возвращает 404_
