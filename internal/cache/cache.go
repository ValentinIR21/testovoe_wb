package cache

import (
	"log"
	"orders/internal/domain"
	"sync"
	"time"
)

type entry struct {
	order     domain.Order
	createdAt time.Time
}

type OrderCache struct {
	mu   sync.RWMutex
	data map[string]entry
	ttl  time.Duration
}

const DefaultTTL = 24 * time.Hour

// Создание Кэша и запуск фоновой горутины очистки
func NewOrderCache(ttl time.Duration, cleanupInterval time.Duration) *OrderCache {

	c := &OrderCache{
		data: make(map[string]entry),
		ttl:  ttl,
	}

	go c.clean(cleanupInterval)

	return c
}

// Восстановление кэша из БД
func (c *OrderCache) LoadData(orders []domain.Order) {

	c.mu.Lock()
	defer c.mu.Unlock()

	for _, order := range orders {
		c.data[order.OrderUID] = entry{
			order:     order,
			createdAt: time.Now(),
		}
	}
	log.Printf("(cache) Cache успешно восстановлен из БД, всего: %d", len(orders))
}

// Создание или обновления заказа в cache
func (c *OrderCache) Set(order domain.Order) {

	c.mu.Lock()
	defer c.mu.Unlock()

	c.data[order.OrderUID] = entry{
		order:     order,
		createdAt: time.Now(),
	}
}

// Возвращение заказа из кеша, если он существует и не протух
func (c *OrderCache) Get(uid string) (domain.Order, bool) {

	c.mu.RLock()
	e, ok := c.data[uid]

	if !ok {
		c.mu.RUnlock()
		return domain.Order{}, false
	}

	if time.Since(e.createdAt) > c.ttl {
		c.mu.RUnlock()

		c.mu.Lock()
		delete(c.data, uid)
		c.mu.Unlock()

		return domain.Order{}, false
	}
	c.mu.RUnlock()

	return e.order, true

}

// Удаление всех "протухших" записей раз в интервал
func (c *OrderCache) clean(interval time.Duration) {

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for range ticker.C {
		c.deleteRecords()
	}
}

// Возвращение кол-во записей в cache
func (c *OrderCache) Len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return len(c.data)
}

// Удаление всех "протухших" записей за одну операцию
func (c *OrderCache) deleteRecords() {

	now := time.Now()

	c.mu.Lock()
	defer c.mu.Unlock()

	deleted := 0

	for uid, e := range c.data {
		if now.Sub(e.createdAt) > c.ttl {
			delete(c.data, uid)
			deleted++
		}
	}

	if deleted > 0 {
		log.Printf("(Cache) Очистка в cache. Всего: %d, осталось: %d", deleted, len(c.data))
	}
}
