package service

import (
	"context"
	"errors"
	"fmt"
	"log"
	"orders/internal/cache"
	"orders/internal/domain"
	"orders/internal/repository"
)

var (
	ErrOrderNotFound   = errors.New("заказ не найден")
	ErrInvalidOrder    = errors.New("невалидный запрос")
	ErrOrderSaveFailed = errors.New("Ошибка сохранения заказа")
)

type OrderService interface {
	GetOrder(ctx context.Context, uid string) (domain.Order, error)
	GetAllOrders(ctx context.Context) ([]domain.Order, error)
	ProcessOrder(ctx context.Context, order domain.Order) error
}

type orderService struct {
	repos repository.OrderRepository
	cache *cache.OrderCache
}

func NewOrderService(repos repository.OrderRepository, cache *cache.OrderCache) OrderService {
	return &orderService{
		repos: repos,
		cache: cache,
	}
}

// Возвращаение заказа из кэша или БД. Сохранения заказа в кэше
func (s *orderService) GetOrder(ctx context.Context, uid string) (domain.Order, error) {

	if order, ok := s.cache.Get(uid); ok {
		log.Printf("(service) Кэш найден order=%s", uid)
		return order, nil
	}
	log.Printf("(service) Кэш не найден order=%s", uid)

	order, err := s.repos.FindByUID(ctx, uid)
	if err != nil {
		return domain.Order{}, fmt.Errorf("%w, %s", ErrOrderNotFound, uid)
	}

	s.cache.Set(order)
	log.Printf("(service) order=%s добавлен в cache", uid)

	return order, nil
}

// Возвращение всех заказов из БД
func (s *orderService) GetAllOrders(ctx context.Context) ([]domain.Order, error) {

	order, err := s.repos.FindAll(ctx)
	if err != nil {
		return nil, fmt.Errorf("не удалось получить список заказов: %w", err)
	}

	return order, nil
}

// Точка входа для новых заказов (из Kafka). (Валидация, сохранение в БД, обновления кэша)
func (s *orderService) ProcessOrder(ctx context.Context, order domain.Order) error {

	if err := validateOrder(order); err != nil {
		return fmt.Errorf("%w, %v", ErrInvalidOrder, err)
	}

	if err := s.repos.Save(ctx, order); err != nil {
		return fmt.Errorf("%w, %v", ErrOrderSaveFailed, err)
	}

	s.cache.Set(order)

	log.Printf("(service) заказ %s сохренен в БД и кэше", order.OrderUID)

	return nil
}

// Валидация
func validateOrder(order domain.Order) error {

	if order.OrderUID == "" {
		return errors.New("order_uid обязателен")
	}

	if order.TrackNumber == "" {
		return errors.New("track_number обязателен")
	}

	if order.Delivery.Name == "" || order.Delivery.Phone == "" {
		return errors.New("delivery.name и delivery.phone обязательны")
	}

	if order.Payment.Transaction == "" {
		return errors.New("payment.transaction обязателен")
	}

	if order.Payment.Amount <= 0 {
		return errors.New("payment.amount должен быть положительным")
	}

	if len(order.Items) == 0 {
		return errors.New("Заказ должен содержать хотя бы один товар")
	}

	return nil
}
