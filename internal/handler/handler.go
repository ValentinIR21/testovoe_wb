package handler

import (
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"orders/internal/broker"
	"orders/internal/domain"
	"orders/internal/service"
	"strings"
)

type OrderHandler struct {
	service service.OrderService
	kafka   *broker.KafkaBroker
}

func NewOrderHandler(service service.OrderService, kafka *broker.KafkaBroker) *OrderHandler {
	return &OrderHandler{service: service, kafka: kafka}
}

func (h *OrderHandler) Routes() {
	http.HandleFunc("/order/publish", h.publishOrder)
	http.HandleFunc("/order/", h.findByUID)
	http.HandleFunc("/orders", h.findAll)

	http.Handle("/", http.FileServer(http.Dir("./web")))
}

// Возвращение заказа по UID
func (h *OrderHandler) findByUID(w http.ResponseWriter, r *http.Request) {

	if r.Method != http.MethodGet {
		writeError(w, "Ожидается метод GET", http.StatusMethodNotAllowed)
		return
	}

	ctx := r.Context()

	uid := strings.TrimPrefix(r.URL.Path, "/order/")
	if uid == "" {
		writeError(w, "UID не указан", http.StatusBadRequest)
		return
	}

	order, err := h.service.GetOrder(ctx, uid)
	if err != nil {

		if errors.Is(err, service.ErrOrderNotFound) {
			writeError(w, "Заказ не найден", http.StatusNotFound)
			return
		}

		log.Printf("(handler) ошибка GetOrder uid=%s: %v", uid, err)
		writeError(w, "Внутренняя ошибка сервера", http.StatusInternalServerError)

		return
	}

	writeJSON(w, order, http.StatusOK)
}

// Возвращение всех заказов
func (h *OrderHandler) findAll(w http.ResponseWriter, r *http.Request) {

	if r.Method != http.MethodGet {
		writeError(w, "Ожидается метод GET", http.StatusMethodNotAllowed)
		return
	}

	ctx := r.Context()

	orders, err := h.service.GetAllOrders(ctx)
	if err != nil {
		log.Printf("(handler) ошибка GetAllOrders: %v", err)
		writeError(w, "Ошибка получения заказов", http.StatusInternalServerError)
		return
	}

	if orders == nil {
		orders = []domain.Order{}
	}

	writeJSON(w, orders, http.StatusOK)

}

// Принимает JSON заказ и отправляет его в Kafka
func (h *OrderHandler) publishOrder(w http.ResponseWriter, r *http.Request) {

	if r.Method != http.MethodPost {
		writeError(w, "Ожидается метод POST", http.StatusMethodNotAllowed)
		return
	}

	var order domain.Order

	if err := json.NewDecoder(r.Body).Decode(&order); err != nil {
		writeError(w, "Невалидный JSON", http.StatusBadRequest)
		return
	}

	if err := h.kafka.PublishOrder("new_orders", order); err != nil {
		log.Printf("(Handler) ошибка PublishOrder uid=%s, %v", order.OrderUID, err)
		writeError(w, "ошибка при отправке в Kafka", http.StatusInternalServerError)
		return
	}

	writeJSON(w, map[string]string{
		"status":    "accept",
		"order_uid": order.OrderUID,
	}, http.StatusAccepted)

}

// Сериализация данных в JSON и отправка
func writeJSON(w http.ResponseWriter, data any, status int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}

// Отправка JSON-ответа с сообщением об ошибке
func writeError(w http.ResponseWriter, message string, status int) {
	writeJSON(w, map[string]string{"error": message}, status)
}
