package history

import (
	"math"
	"sync"
	"time"

	"github.com/rs/zerolog"
)

// minSampleInterval — минимальный интервал между сохраняемыми точками.
// BLE-пакеты приходят значительно чаще, чем нужна точность истории,
// поэтому лишние значения отбрасываются ещё до записи в кольцо.
const minSampleInterval = 10 * time.Second

// HistoryPoint — точка данных для истории.
// Timestamp хранится в Unix-секундах: этого достаточно для 10-секундной
// дискретизации и вдвое сокращает память по сравнению с time.Time.
type HistoryPoint struct {
	Value     float64
	Timestamp int64
}

// HistoryRing — кольцевой буфер для хранения истории с индексацией
type HistoryRing struct {
	Points      []HistoryPoint
	Size        int
	Index       int
	Full        bool
	mu          sync.RWMutex
	lastCleanup time.Time
	lastAdded   time.Time
	validCount  int // количество валидных точек
}

// Manager — менеджер истории значений
type Manager struct {
	config  HistoryConfig
	logger  zerolog.Logger
	buffers map[string]map[string]*HistoryRing // mac -> field -> ring
	mu      sync.RWMutex
}

// HistoryConfig — настройки истории
type HistoryConfig struct {
	Enabled   bool
	Intervals []string
}

// NewManager — создание нового менеджера истории
func NewManager(config HistoryConfig, logger zerolog.Logger) *Manager {
	return &Manager{
		config:  config,
		logger:  logger.With().Str("component", "history").Logger(),
		buffers: make(map[string]map[string]*HistoryRing),
	}
}

// NewHistoryRing — создание нового кольцевого буфера
func NewHistoryRing(size int) *HistoryRing {
	return &HistoryRing{
		Points:      make([]HistoryPoint, size),
		Size:        size,
		Index:       0,
		Full:        false,
		validCount:  0,
		lastCleanup: time.Now(),
	}
}

// Add — добавление точки в буфер
func (r *HistoryRing) Add(value float64) {
	now := time.Now()

	r.mu.Lock()
	defer r.mu.Unlock()

	// Прореживаем слишком частые обновления: 8640 слотов по 10 секунд
	// покрывают ровно сутки, а память расходуется предсказуемо.
	if !r.lastAdded.IsZero() && now.Sub(r.lastAdded) < minSampleInterval {
		return
	}
	r.lastAdded = now

	// Если точка в этом слоте была валидная, уменьшаем счетчик
	if r.Points[r.Index].Timestamp != 0 {
		r.validCount--
	}

	r.Points[r.Index] = HistoryPoint{
		Value:     value,
		Timestamp: now.Unix(),
	}

	r.Index = (r.Index + 1) % r.Size
	if r.Index == 0 {
		r.Full = true
	}

	r.validCount++

	// Периодическая очистка (раз в 5 минут)
	if time.Since(r.lastCleanup) > 5*time.Minute {
		r.cleanupOldPoints()
		r.lastCleanup = time.Now()
	}
}

// cleanupOldPoints — очистка старых точек (старше 24 часов)
func (r *HistoryRing) cleanupOldPoints() {
	cutoff := time.Now().Add(-24 * time.Hour).Unix()
	for i := 0; i < r.Size; i++ {
		if r.Points[i].Timestamp != 0 && r.Points[i].Timestamp < cutoff {
			r.Points[i] = HistoryPoint{}
			r.validCount--
		}
	}
}

// GetAverage — получение среднего значения за период
func (r *HistoryRing) GetAverage(duration time.Duration) (float64, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	// Оптимизация: если нет валидных точек, сразу возвращаем false
	if r.validCount == 0 {
		return 0, false
	}

	cutoff := time.Now().Add(-duration).Unix()
	var sum float64
	var count int

	// Валидные точки всегда образуют непрерывный диапазон перед Index,
	// поэтому идём назад ровно на validCount, а не по всему буферу.
	idx := r.Index
	for n := 0; n < r.validCount; n++ {
		idx--
		if idx < 0 {
			idx = r.Size - 1
		}

		point := r.Points[idx]
		if point.Timestamp != 0 && point.Timestamp > cutoff {
			sum += point.Value
			count++
		}
	}

	if count == 0 {
		return 0, false
	}

	return math.Round((sum/float64(count))*100) / 100, true
}

// Cleanup — удаление старых точек
func (r *HistoryRing) Cleanup(cutoff time.Time) {
	cutoffUnix := cutoff.Unix()

	r.mu.Lock()
	defer r.mu.Unlock()

	for i := 0; i < r.Size; i++ {
		if r.Points[i].Timestamp != 0 && r.Points[i].Timestamp < cutoffUnix {
			r.Points[i] = HistoryPoint{}
			r.validCount--
		}
	}
}

// Count — количество точек в буфере
func (r *HistoryRing) Count() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.validCount
}

// AddValue — добавление значения в историю
func (m *Manager) AddValue(mac, field string, value float64) {
	if !m.config.Enabled {
		return
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, ok := m.buffers[mac]; !ok {
		m.buffers[mac] = make(map[string]*HistoryRing)
	}

	if _, ok := m.buffers[mac][field]; !ok {
		m.buffers[mac][field] = NewHistoryRing(8640) // 24 часа при интервале 10 секунд
	}

	m.buffers[mac][field].Add(value)
}

// GetAverage — получение среднего значения за интервал
func (m *Manager) GetAverage(mac, field string, interval string) (float64, bool) {
	if !m.config.Enabled {
		return 0, false
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	macBuffers, ok := m.buffers[mac]
	if !ok {
		return 0, false
	}

	ring, ok := macBuffers[field]
	if !ok {
		return 0, false
	}

	duration := parseInterval(interval)
	if duration == 0 {
		return 0, false
	}

	return ring.GetAverage(duration)
}

// GetAllAverages — получение всех средних значений для устройства
func (m *Manager) GetAllAverages(mac string) map[string]map[string]float64 {
	if !m.config.Enabled {
		return nil
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	result := make(map[string]map[string]float64)

	macBuffers, ok := m.buffers[mac]
	if !ok {
		return result
	}

	for field, ring := range macBuffers {
		fieldAverages := make(map[string]float64)
		for _, interval := range m.config.Intervals {
			duration := parseInterval(interval)
			if duration > 0 {
				if avg, ok := ring.GetAverage(duration); ok {
					fieldAverages[interval] = avg
				}
			}
		}
		if len(fieldAverages) > 0 {
			result[field] = fieldAverages
		}
	}

	return result
}

// Cleanup — очистка старых данных
func (m *Manager) Cleanup(maxAge time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()

	cutoff := time.Now().Add(-maxAge)

	for mac, fields := range m.buffers {
		for _, ring := range fields {
			ring.Cleanup(cutoff)
		}

		// Удаляем устройства без данных
		hasData := false
		for _, ring := range fields {
			if ring.Count() > 0 {
				hasData = true
				break
			}
		}
		if !hasData {
			delete(m.buffers, mac)
		}
	}
}

// GetStats — получение статистики по истории
func (m *Manager) GetStats() map[string]interface{} {
	m.mu.RLock()
	defer m.mu.RUnlock()

	totalDevices := len(m.buffers)
	totalFields := 0
	totalPoints := 0

	for _, fields := range m.buffers {
		totalFields += len(fields)
		for _, ring := range fields {
			totalPoints += ring.Count()
		}
	}

	return map[string]interface{}{
		"total_devices": totalDevices,
		"total_fields":  totalFields,
		"total_points":  totalPoints,
	}
}

// parseInterval — парсинг строкового интервала в time.Duration
func parseInterval(interval string) time.Duration {
	switch interval {
	case "1m":
		return time.Minute
	case "10m":
		return 10 * time.Minute
	case "1h":
		return time.Hour
	case "24h":
		return 24 * time.Hour
	case "7d":
		return 7 * 24 * time.Hour
	default:
		return 0
	}
}
