package repository

import (
	"context"
	"orders/internal/domain"
)

type OrderRepository interface {
	Save(ctx context.Context, order domain.Order) error
	FindByUID(ctx context.Context, uid string) (domain.Order, error)
	FindAll(ctx context.Context) ([]domain.Order, error)
}

type Repository interface {
	OrderRepository
	Close()
}
