# Order Service
 
Cервис для приёма, хранения и просмотра заказов.

## Запуск
 
```bash
# Клонировать репозиторий
git clone https://github.com/ValentinIR21/testovoe_wb.git
 
# Запустить все сервисы
docker-compose up --build
```
Сервис будет доступен на **http://localhost:8081**

## API
 
| Метод | Путь | Описание |
|-------|------|----------|
| `GET` | `/order/{uid}` | Получить заказ по UID |
| `GET` | `/orders` | Получить все заказы |
| `POST` | `/order/publish` | Отправить новый заказ в Kafka |
| `GET` | `/` | Веб-интерфейс |
