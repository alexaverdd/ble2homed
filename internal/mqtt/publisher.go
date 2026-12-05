package mqtt

import (
	"crypto/md5"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/avaksru/ble2homed/pkg/types"
	"github.com/rs/zerolog"
)

// Publisher — публикация данных в MQTT с поддержкой разных режимов
type Publisher struct {
	client              *Client
	config              *types.Config
	logger              zerolog.Logger
	devices             map[string]*types.Device
	deviceCreatedTimes  map[string]time.Time // время создания каждого устройства
	offlinePublished    map[string]bool      // флаг что оффлайн статус уже был отправлен
	onlinePublished     map[string]time.Time // время последней публикации online
	mu                  sync.RWMutex
	asyncCh             chan publishJob // очередь фоновой публикации
	configMu            sync.RWMutex    // защищает KnownDevices/KnownDevicesOrder
	dbMu                sync.RWMutex    // защищает кэш базы устройств
	dbDevices           map[string]*dbDevice
	dbOrder             []string
	statusMu            sync.Mutex // сериализует публикацию status/ble
	statusPublishMu     sync.Mutex // сохраняет порядок online/offline статусов
	maxDevices          int        // максимальное количество устройств
	version             string
	permitJoin          atomic.Bool
	lastBleStatusHash   string // хэш последнего опубликованного status/ble
	lastDeviceAddedTime time.Time
}

// publishJob — задача для фоновой MQTT-публикации.
type publishJob struct {
	topic            string
	payload          []byte
	retain           bool
	skipIfOfflineMAC string
	onSuccess        func()
}

// onlineHeartbeatInterval — как часто повторять retained-статус online,
// если устройство постоянно присылает пакеты.
const onlineHeartbeatInterval = 30 * time.Second

// onlineHeartbeatFor подбирает интервал heartbeat так, чтобы lastSeen
// гарантированно обновлялся до истечения presence_timeout устройства.
func (p *Publisher) onlineHeartbeatFor(mac string) time.Duration {
	p.configMu.RLock()
	timeout := p.config.PresenceTimeout
	if knownDevice, ok := p.config.KnownDevices[mac]; ok && knownDevice.PresenceTimeout > 0 {
		timeout = knownDevice.PresenceTimeout
	}
	p.configMu.RUnlock()

	heartbeat := onlineHeartbeatInterval
	if timeout > 0 {
		candidate := time.Duration(timeout) * time.Second / 2
		if candidate < heartbeat {
			heartbeat = candidate
		}
	}
	if heartbeat < time.Second {
		heartbeat = time.Second
	}
	return heartbeat
}

// NewPublisher — создание нового publisher
func NewPublisher(client *Client, config *types.Config, logger zerolog.Logger, version string) *Publisher {
	maxDevices := 1000 // по умолчанию 1000 устройств
	if config.MaxConnections > 0 {
		maxDevices = config.MaxConnections
	}

	if config.DatabasePath == "" {
		config.DatabasePath = "/opt/homed-ble/database.json"
	}

	// Настраиваем zerolog для вывода в консоль с уровнем из конфигурации
	zerolog.TimeFieldFormat = time.RFC3339
	zerolog.SetGlobalLevel(getLogLevel(config.Log.Level))

	publisher := &Publisher{
		client:             client,
		config:             config,
		logger:             logger.With().Str("component", "publisher").Logger(),
		devices:            make(map[string]*types.Device),
		deviceCreatedTimes: make(map[string]time.Time),
		offlinePublished:   make(map[string]bool),
		onlinePublished:    make(map[string]time.Time),
		asyncCh:            make(chan publishJob, 1024),
		dbDevices:          make(map[string]*dbDevice),
		maxDevices:         maxDevices,
		version:            version,
	}
	publisher.permitJoin.Store(!config.OnlyKnownDevices)
	go publisher.runAsyncPublisher()

	// ✅ Загружаем базу устройств в память ОДИН РАЗ при старте.
	// Дальше все чтения идут из памяти, а на диск пишем только при изменениях.
	if err := publisher.initDeviceDatabase(); err != nil {
		publisher.logger.Warn().Err(err).Msg("Failed to load device database at startup")
	}

	if err := publisher.loadKnownDevicesFromDatabase(); err != nil {
		publisher.logger.Warn().Err(err).Msg("Failed to load known devices from database at startup")
	}

	return publisher
}

// publishAsync ставит сообщение в очередь фоновой публикации.
// Если очередь переполнена, сообщение отбрасывается: для телеметрии
// важнее не блокировать BLE-сканер, чем доставить устаревший пакет.
func (p *Publisher) publishAsync(topic string, payload []byte, retain bool) {
	p.enqueue(publishJob{topic: topic, payload: payload, retain: retain})
}

func (p *Publisher) enqueue(job publishJob) bool {
	select {
	case p.asyncCh <- job:
		return true
	default:
		p.logger.Debug().Str("topic", job.topic).Msg("Publish queue is full, dropping message")
		return false
	}
}

// runAsyncPublisher — единственный воркер фоновой публикации.
func (p *Publisher) runAsyncPublisher() {
	for job := range p.asyncCh {
		// Если устройство уже успело уйти в offline, устаревший online
		// не должен перезаписать retained-статус.
		if job.skipIfOfflineMAC != "" {
			p.statusPublishMu.Lock()
			device, exists := p.GetDevice(job.skipIfOfflineMAC)
			if !exists || !device.IsOnline() {
				p.statusPublishMu.Unlock()
				continue
			}
			err := p.client.PublishJSON(job.topic, job.payload, job.retain)
			p.statusPublishMu.Unlock()

			if err != nil {
				p.logger.Warn().Err(err).Str("topic", job.topic).Msg("Async publish failed")
				continue
			}
			if job.onSuccess != nil {
				job.onSuccess()
			}
			continue
		}

		if err := p.client.PublishJSON(job.topic, job.payload, job.retain); err != nil {
			p.logger.Warn().Err(err).Str("topic", job.topic).Msg("Async publish failed")
			continue
		}
		if job.onSuccess != nil {
			job.onSuccess()
		}
	}
}

func getLogLevel(level string) zerolog.Level {
	switch strings.ToLower(level) {
	case "debug":
		return zerolog.DebugLevel
	case "info":
		return zerolog.InfoLevel
	case "warn":
		return zerolog.WarnLevel
	case "error":
		return zerolog.ErrorLevel
	default:
		return zerolog.InfoLevel
	}
}

// GetOrCreateDevice — получение или создание устройства
func (p *Publisher) GetOrCreateDevice(mac string) *types.Device {
	p.mu.Lock()
	defer p.mu.Unlock()

	normalizedMAC := types.NormalizeMACForTopic(mac)

	if device, exists := p.devices[normalizedMAC]; exists {
		return device
	}

	// Проверяем лимит устройств
	if len(p.devices) >= p.maxDevices {
		p.logger.Warn().
			Int("current", len(p.devices)).
			Int("max", p.maxDevices).
			Str("mac", normalizedMAC).
			Msg("Max devices limit reached, cannot add new device")
		return nil
	}

	device := types.NewDevice(normalizedMAC)
	p.devices[normalizedMAC] = device
	p.deviceCreatedTimes[normalizedMAC] = time.Now()
	p.logger.Info().Str("mac", normalizedMAC).Msg("New device discovered")
	p.lastDeviceAddedTime = time.Now()
	return device
}

// GetDevice — получение устройства (поддерживает как MAC так и настроенное имя)
func (p *Publisher) GetDevice(identifier string) (*types.Device, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	// Сначала пробуем как MAC
	normalizedMAC := types.NormalizeMACForTopic(identifier)
	if device, exists := p.devices[normalizedMAC]; exists {
		return device, exists
	}

	// Если не найдено - ищем по настроенному имени
	p.configMu.RLock()
	defer p.configMu.RUnlock()
	for mac, knownDevice := range p.config.KnownDevices {
		if knownDevice.Name != "" && strings.EqualFold(knownDevice.Name, identifier) {
			if device, exists := p.devices[mac]; exists {
				return device, exists
			}
		}
	}

	return nil, false
}

// findDeviceByIdentifier должен вызываться с удерживаемым p.mu.
func (p *Publisher) findDeviceByIdentifier(identifier string) (string, *types.Device) {
	normalizedID := types.NormalizeMACForTopic(identifier)
	if device, exists := p.devices[normalizedID]; exists {
		return normalizedID, device
	}

	p.configMu.RLock()
	_, isKnown := p.config.KnownDevices[normalizedID]
	p.configMu.RUnlock()
	if isKnown {
		return normalizedID, nil
	}

	for mac, device := range p.devices {
		p.configMu.RLock()
		knownDevice, exists := p.config.KnownDevices[mac]
		p.configMu.RUnlock()
		if exists && knownDevice.Name != "" && strings.EqualFold(knownDevice.Name, identifier) {
			return mac, device
		}
	}

	p.configMu.RLock()
	defer p.configMu.RUnlock()
	for mac, knownDevice := range p.config.KnownDevices {
		if knownDevice.Name != "" && strings.EqualFold(knownDevice.Name, identifier) {
			return mac, nil
		}
	}

	return "", nil
}

func (p *Publisher) RemoveDevice(identifier string) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	mac, _ := p.findDeviceByIdentifier(identifier)
	if mac == "" {
		return "", fmt.Errorf("device not found: %s", identifier)
	}

	delete(p.devices, mac)
	delete(p.deviceCreatedTimes, mac)
	delete(p.onlinePublished, mac)
	delete(p.offlinePublished, mac)
	lastExposeHash.Delete(mac)

	p.configMu.Lock()
	if p.config.KnownDevices != nil {
		if _, exists := p.config.KnownDevices[mac]; exists {
			delete(p.config.KnownDevices, mac)
			for i, id := range p.config.KnownDevicesOrder {
				if id == mac {
					p.config.KnownDevicesOrder = append(p.config.KnownDevicesOrder[:i], p.config.KnownDevicesOrder[i+1:]...)
					break
				}
			}
		}
	}
	p.configMu.Unlock()

	if err := p.removeDeviceFromDatabase(mac); err != nil {
		return "", err
	}

	return mac, nil
}

func (p *Publisher) removeDeviceFromDatabase(mac string) error {
	normalizedID := types.NormalizeMACForTopic(mac)
	if normalizedID == "" {
		normalizedID = mac
	}

	p.dbMu.Lock()
	defer p.dbMu.Unlock()

	if _, exists := p.dbDevices[normalizedID]; !exists {
		return nil
	}

	delete(p.dbDevices, normalizedID)
	for i, id := range p.dbOrder {
		if id == normalizedID {
			p.dbOrder = append(p.dbOrder[:i], p.dbOrder[i+1:]...)
			break
		}
	}

	return p.saveDeviceDatabaseLocked()
}

func (p *Publisher) UpdateDevice(identifier string, data map[string]interface{}) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	mac, device := p.findDeviceByIdentifier(identifier)
	if mac == "" {
		mac = types.NormalizeMACForTopic(identifier)
		if mac == "" {
			mac = identifier
		}
	}

	if device == nil {
		device = types.NewDevice(mac)
		p.devices[mac] = device
	}

	p.configMu.Lock()
	if p.config.KnownDevices == nil {
		p.config.KnownDevices = make(map[string]types.KnownDevice)
	}

	knownDevice := p.config.KnownDevices[mac]

	if name, ok := data["name"].(string); ok && name != "" {
		device.SetName(name)
		knownDevice.Name = name
	}

	if active, ok := data["active"].(bool); ok {
		device.SetOnline(active)
	}

	if cloud, ok := data["cloud"].(bool); ok {
		knownDevice.HOMEdCloud = cloud
	}

	if discovery, ok := data["discovery"].(bool); ok {
		knownDevice.HOMEdDiscovery = discovery
	}

	p.config.KnownDevices[mac] = knownDevice
	if !containsString(p.config.KnownDevicesOrder, mac) {
		p.config.KnownDevicesOrder = append(p.config.KnownDevicesOrder, mac)
	}
	p.configMu.Unlock()

	return p.saveKnownDeviceToDatabase(device, knownDevice, data)
}

func (p *Publisher) saveKnownDeviceToDatabase(device *types.Device, knownDevice types.KnownDevice, data map[string]interface{}) error {
	normalizedID := types.NormalizeMACForTopic(device.MAC)
	if normalizedID == "" {
		normalizedID = device.MAC
	}

	name := device.GetName()
	if name == "" {
		name = normalizedID
	}

	exposes := device.GetHomedExpose().Common.Items
	if parsed, ok := parseStringSlice(data["exposes"]); ok && len(parsed) > 0 {
		exposes = parsed
	}

	real := false
	if r, ok := data["real"].(bool); ok {
		real = r
	}

	active := device.IsOnline()

	p.dbMu.Lock()
	defer p.dbMu.Unlock()

	entry, exists := p.dbDevices[normalizedID]
	if !exists {
		p.dbDevices[normalizedID] = &dbDevice{
			Active:    active,
			Cloud:     knownDevice.HOMEdCloud,
			Discovery: knownDevice.HOMEdDiscovery,
			Exposes:   exposes,
			ID:        normalizedID,
			Name:      name,
			Real:      real,
		}
		p.dbOrder = append(p.dbOrder, normalizedID)
		return p.saveDeviceDatabaseLocked()
	}

	// Обновляем только изменяемые поля
	updated := false
	if entry.Name != name {
		entry.Name = name
		updated = true
	}

	if entry.Active != active {
		entry.Active = active
		updated = true
	}

	if entry.Cloud != knownDevice.HOMEdCloud {
		entry.Cloud = knownDevice.HOMEdCloud
		updated = true
	}

	if entry.Discovery != knownDevice.HOMEdDiscovery {
		entry.Discovery = knownDevice.HOMEdDiscovery
		updated = true
	}

	if entry.Real != real {
		entry.Real = real
		updated = true
	}

	// ✅ НИКОГДА НЕ УДАЛЯЕМ СУЩЕСТВУЮЩИЕ EXPOSES
	// Добавляем только новые, которых еще нет в списке
	existingExposes := make(map[string]bool, len(entry.Exposes))
	for _, exp := range entry.Exposes {
		existingExposes[exp] = true
	}

	for _, newExp := range exposes {
		if !existingExposes[newExp] {
			entry.Exposes = append(entry.Exposes, newExp)
			existingExposes[newExp] = true
			updated = true
		}
	}

	if !updated {
		return nil
	}

	return p.saveDeviceDatabaseLocked()
}

func parseStringSlice(value interface{}) ([]string, bool) {
	switch items := value.(type) {
	case []string:
		return items, true
	case []interface{}:
		result := make([]string, 0, len(items))
		for _, item := range items {
			if s, ok := item.(string); ok {
				result = append(result, s)
			}
		}
		return result, true
	default:
		return nil, false
	}
}

func containsString(list []string, value string) bool {
	for _, item := range list {
		if item == value {
			return true
		}
	}
	return false
}

// GetAllDevices — получение всех устройств
func (p *Publisher) GetAllDevices() map[string]*types.Device {
	p.mu.RLock()
	defer p.mu.RUnlock()
	result := make(map[string]*types.Device, len(p.devices))
	for k, v := range p.devices {
		result[k] = v
	}
	return result
}

// Config — получить конфигурацию
type deviceDatabase struct {
	Devices   []dbDevice `json:"devices"`
	Timestamp int64      `json:"timestamp"`
	Version   string     `json:"version"`
}

type dbDevice struct {
	Active    bool     `json:"active"`
	Cloud     bool     `json:"cloud"`
	Discovery bool     `json:"discovery"`
	Exposes   []string `json:"exposes"`
	ID        string   `json:"id"`
	Name      string   `json:"name"`
	Real      bool     `json:"real"`
}

func (p *Publisher) Config() *types.Config {
	return p.config
}

// GetBindKey — потокобезопасно получить bindkey устройства.
func (p *Publisher) GetBindKey(mac string) string {
	normalizedMAC := types.NormalizeMACForTopic(mac)

	p.configMu.RLock()
	knownDevice, exists := p.config.KnownDevices[normalizedMAC]
	p.configMu.RUnlock()

	if !exists {
		return ""
	}
	return knownDevice.BindKey
}

// KnownDeviceMACs — снимок MAC-адресов известных устройств.
func (p *Publisher) KnownDeviceMACs() []string {
	p.configMu.RLock()
	defer p.configMu.RUnlock()

	result := make([]string, 0, len(p.config.KnownDevices))
	for mac := range p.config.KnownDevices {
		result = append(result, mac)
	}
	return result
}

func (p *Publisher) IsPermitJoin() bool {
	return p.permitJoin.Load()
}

// ResetPresenceState сбрасывает кэш опубликованных online/offline статусов.
// Вызывается после переподключения к брокеру, чтобы retained-статусы
// устройств были восстановлены при ближайших пакетах.
func (p *Publisher) ResetPresenceState() {
	p.mu.Lock()
	p.onlinePublished = make(map[string]time.Time)
	p.offlinePublished = make(map[string]bool)
	p.mu.Unlock()
}

func (p *Publisher) SetPermitJoin(enabled bool) error {
	p.permitJoin.Store(enabled)
	p.configMu.Lock()
	p.config.OnlyKnownDevices = !enabled
	p.configMu.Unlock()

	if !enabled {
		if err := p.loadKnownDevicesFromDatabase(); err != nil {
			p.logger.Warn().Err(err).Msg("Failed to load known devices from database")
		}
	}

	return nil
}

func (p *Publisher) RefreshKnownDevicesFromDatabase() error {
	return p.loadKnownDevicesFromDatabase()
}

// loadKnownDevicesFromDatabase — загрузка известных устройств из database.json.
//
// Работает по принципу "merge с приоритетом конфига":
//   - HOMEd-поля (Name, HOMEdCloud, HOMEdDiscovery) обновляются из БД,
//     потому что их пользователь может менять через веб-UI.
//   - ble2homed-поля (PresenceTimeout, MinRSSI, BindKey, Model) НЕ трогаются,
//     потому что их в БД нет, и они должны браться из config.json.
//   - Устройства, отсутствующие в config.json, добавляются из БД с дефолтами.
func (p *Publisher) loadKnownDevicesFromDatabase() error {
	// Снимок базы из памяти (на диск не ходим).
	p.dbMu.RLock()
	entries := make([]dbDevice, 0, len(p.dbOrder))
	for _, id := range p.dbOrder {
		if entry, ok := p.dbDevices[id]; ok {
			entries = append(entries, *entry)
		}
	}
	p.dbMu.RUnlock()

	if len(entries) == 0 {
		return nil
	}

	p.configMu.Lock()
	defer p.configMu.Unlock()

	// Инициализируем карту, если её ещё нет
	if p.config.KnownDevices == nil {
		p.config.KnownDevices = make(map[string]types.KnownDevice)
	}

	// Порядок: сначала идут устройства из config.json (в их исходном порядке),
	// затем добавляются устройства из БД, которых нет в config.json.
	order := make([]string, 0, len(p.config.KnownDevicesOrder)+len(entries))
	order = append(order, p.config.KnownDevicesOrder...)

	for _, entry := range entries {
		id := types.NormalizeMACForTopic(entry.ID)
		if id == "" {
			continue
		}

		if existing, ok := p.config.KnownDevices[id]; ok {
			// Устройство уже есть в config.json.
			// Обновляем только HOMEd-поля — они могут меняться через веб-UI.
			// ble2homed-поля (PresenceTimeout, MinRSSI, BindKey, Model)
			// сохраняются нетронутыми — они читаются из config.json.
			existing.Name = entry.Name
			existing.HOMEdCloud = entry.Cloud
			existing.HOMEdDiscovery = entry.Discovery
			p.config.KnownDevices[id] = existing
		} else {
			// Устройства нет в config.json (например, добавлено через HOMEd UI).
			// Создаём запись с дефолтами. PresenceTimeout=0 → сработает
			// глобальный из config.json.
			p.config.KnownDevices[id] = types.KnownDevice{
				Name:           entry.Name,
				HOMEdCloud:     entry.Cloud,
				HOMEdDiscovery: entry.Discovery,
			}
		}

		if !containsString(order, id) {
			order = append(order, id)
		}
	}

	p.config.KnownDevicesOrder = order
	return nil
}

// loadDeviceDatabase читает базу с диска. Используется только при старте.
func (p *Publisher) loadDeviceDatabase() (*deviceDatabase, error) {
	path := filepath.FromSlash(p.config.DatabasePath)
	if path == "" {
		return &deviceDatabase{Devices: []dbDevice{}}, nil
	}

	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return &deviceDatabase{Devices: []dbDevice{}}, nil
		}
		return nil, err
	}

	var db deviceDatabase
	if err := json.Unmarshal(data, &db); err != nil {
		return nil, err
	}

	if db.Devices == nil {
		db.Devices = []dbDevice{}
	}

	return &db, nil
}

// initDeviceDatabase загружает базу в память один раз при старте.
func (p *Publisher) initDeviceDatabase() error {
	db, err := p.loadDeviceDatabase()
	if err != nil {
		return err
	}

	db.Devices = p.deduplicateDevices(db.Devices)

	p.dbMu.Lock()
	defer p.dbMu.Unlock()

	p.dbDevices = make(map[string]*dbDevice, len(db.Devices))
	p.dbOrder = make([]string, 0, len(db.Devices))

	for i := range db.Devices {
		entry := db.Devices[i]
		id := types.NormalizeMACForTopic(entry.ID)
		if id == "" {
			continue
		}
		if _, exists := p.dbDevices[id]; exists {
			continue
		}
		entry.ID = id
		p.dbDevices[id] = &entry
		p.dbOrder = append(p.dbOrder, id)
	}

	return nil
}

// saveDeviceDatabaseLocked сохраняет кэш базы на диск.
// Должен вызываться с удерживаемым p.dbMu.
func (p *Publisher) saveDeviceDatabaseLocked() error {
	path := filepath.FromSlash(p.config.DatabasePath)
	if path == "" {
		return fmt.Errorf("database path is not configured")
	}

	devices := make([]dbDevice, 0, len(p.dbOrder))
	for _, id := range p.dbOrder {
		if entry, ok := p.dbDevices[id]; ok {
			devices = append(devices, *entry)
		}
	}

	db := deviceDatabase{
		Devices:   devices,
		Timestamp: time.Now().Unix(),
		Version:   p.version,
	}

	content, err := json.Marshal(&db)
	if err != nil {
		return err
	}

	return writeFileAtomic(path, content, 0o644)
}

// writeFileAtomic пишет файл через временный файл и rename,
// чтобы не оставить обрезанный JSON при сбое питания.
func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}

	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)

	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Chmod(tmpName, perm); err != nil {
		return err
	}

	if err := os.Rename(tmpName, path); err != nil {
		// Windows не всегда позволяет rename поверх существующего файла.
		if removeErr := os.Remove(path); removeErr == nil {
			if renameErr := os.Rename(tmpName, path); renameErr == nil {
				return nil
			}
		}
		return err
	}

	return nil
}

func (p *Publisher) hasUsefulDeviceData(device *types.Device) bool {
	return device.HasUsefulDeviceData()
}

// deduplicateDevices — удаление дубликатов устройств по MAC-адресу
// Оставляет только первую запись для каждого уникального MAC
func (p *Publisher) deduplicateDevices(devices []dbDevice) []dbDevice {
	seen := make(map[string]bool)
	result := make([]dbDevice, 0, len(devices))

	for _, device := range devices {
		normalizedID := types.NormalizeMACForTopic(device.ID)
		if normalizedID == "" {
			continue
		}

		if !seen[normalizedID] {
			seen[normalizedID] = true
			result = append(result, device)
		} else {
			p.logger.Debug().
				Str("mac", normalizedID).
				Msg("Removing duplicate device from database")
		}
	}

	return result
}

func (p *Publisher) updateDeviceDatabase(device *types.Device) (newEntry bool, changed bool, err error) {
	if !p.hasUsefulDeviceData(device) {
		return false, false, nil
	}

	normalizedID := types.NormalizeMACForTopic(device.MAC)
	if normalizedID == "" {
		normalizedID = device.MAC
	}

	exposes := device.GetHomedExpose().Common.Items

	// Снимок config берём до dbMu, чтобы не нарушать порядок блокировок.
	p.configMu.RLock()
	_, isKnown := p.config.KnownDevices[normalizedID]
	p.configMu.RUnlock()
	permitJoin := p.IsPermitJoin()

	p.dbMu.Lock()

	// 🔄 Если устройство уже есть в БД — обновляем только exposes (добавляем новые)
	if entry, exists := p.dbDevices[normalizedID]; exists {
		existingExposes := make(map[string]bool, len(entry.Exposes))
		for _, exp := range entry.Exposes {
			existingExposes[exp] = true
		}

		updated := false
		for _, newExp := range exposes {
			if !existingExposes[newExp] {
				entry.Exposes = append(entry.Exposes, newExp)
				existingExposes[newExp] = true
				updated = true
			}
		}

		if updated {
			err := p.saveDeviceDatabaseLocked()
			p.dbMu.Unlock()
			if err != nil {
				return false, false, err
			}
			p.logger.Debug().
				Str("mac", normalizedID).
				Msg("Updated exposes in database")
		} else {
			p.dbMu.Unlock()
			p.logger.Debug().
				Str("mac", normalizedID).
				Msg("Device already exists in database, exposes up to date")
		}
		return false, updated, nil
	}

	// Устройство не найдено в БД — добавляем, если permitJoin включён
	// или устройство уже есть в known_devices (известное устройство)
	if !permitJoin && !isKnown {
		p.dbMu.Unlock()
		return false, false, nil
	}

	name := device.GetName()
	if name == "" {
		name = normalizedID
	}

	entry := &dbDevice{
		Active:    device.IsOnline(),
		Cloud:     false,
		Discovery: false,
		Exposes:   exposes,
		ID:        normalizedID,
		Name:      name,
		Real:      false,
	}
	p.dbDevices[normalizedID] = entry
	p.dbOrder = append(p.dbOrder, normalizedID)

	err = p.saveDeviceDatabaseLocked()
	if err != nil {
		// Не оставляем в памяти запись, которую не смогли сохранить:
		// иначе она разойдётся с KnownDevices и status/ble.
		delete(p.dbDevices, normalizedID)
		if n := len(p.dbOrder); n > 0 && p.dbOrder[n-1] == normalizedID {
			p.dbOrder = p.dbOrder[:n-1]
		}
		p.dbMu.Unlock()
		return false, false, err
	}
	p.dbMu.Unlock()

	p.configMu.Lock()
	if p.config.KnownDevices == nil {
		p.config.KnownDevices = make(map[string]types.KnownDevice)
	}
	if _, exists := p.config.KnownDevices[normalizedID]; !exists {
		p.config.KnownDevices[normalizedID] = types.KnownDevice{
			Name:           name,
			HOMEdCloud:     false,
			HOMEdDiscovery: false,
		}
	}
	if !containsString(p.config.KnownDevicesOrder, normalizedID) {
		p.config.KnownDevicesOrder = append(p.config.KnownDevicesOrder, normalizedID)
	}
	p.configMu.Unlock()

	return true, true, nil
}

// IsDeviceNew — проверка, является ли устройство недавно добавленным
// Внутренне вызывает GetOrCreateDevice для корректного отслеживания
func (p *Publisher) IsDeviceNew(mac string) bool {
	p.mu.RLock()
	normalizedMAC := types.NormalizeMACForTopic(mac)
	_, exists := p.devices[normalizedMAC]
	p.mu.RUnlock()

	// Если устройства не было в момента проверки, оно новое
	return !exists
}

func (p *Publisher) ShouldProcessAdvertisement(mac string) bool {
	if p.IsPermitJoin() {
		return true
	}

	normalizedMAC := types.NormalizeMACForTopic(mac)
	if normalizedMAC == "" {
		return false
	}

	p.configMu.RLock()
	_, known := p.config.KnownDevices[normalizedMAC]
	p.configMu.RUnlock()
	return known
}

// PublishAdvertisement — публикация advertising данных в HOMEd стиле
func (p *Publisher) PublishAdvertisement(mac string, adv types.Advertisement, parsed map[string]types.ParsedValue) error {
	device := p.GetOrCreateDevice(mac)
	if device == nil {
		return fmt.Errorf("cannot create device: max devices limit reached")
	}

	wasOffline := !device.IsOnline()
	device.UpdateLastSeen()
	device.SetAdvertisementMeta(adv.Name, adv.RSSI)

	// Online публикуем при переходе offline→online и затем не чаще heartbeat.
	// Раньше retained-статус уходил на каждый пакет, создавая постоянный поток MQTT.
	normalizedMAC := types.NormalizeMACForTopic(mac)
	now := time.Now()
	heartbeat := p.onlineHeartbeatFor(normalizedMAC)

	p.mu.Lock()
	delete(p.offlinePublished, normalizedMAC)
	lastOnline := p.onlinePublished[normalizedMAC]
	publishOnline := wasOffline || now.Sub(lastOnline) >= heartbeat
	if publishOnline {
		p.onlinePublished[normalizedMAC] = now
	}
	p.mu.Unlock()

	if publishOnline {
		p.logger.Debug().Str("mac", mac).Msg("Publishing online status for active device")
		p.publishDeviceStatusAsync(mac, "online", device.GetLastSeen())
	}

	// Если устройство перешло из оффлайна — логируем это отдельно
	if wasOffline {
		p.logger.Info().Str("mac", mac).Msg("Device came online")
	}

	// Обновляем распарсенные значения
	for key, val := range parsed {
		device.SetParsedValue(key, val)
		// Сохраняем battery в device.Battery для GetFDFlat()
		if key == "battery" {
			if b, ok := val.Value.(int); ok {
				device.SetBattery(b)
			}
		}
	}

	// Логируем распарсенные полезные данные
	usefulFields := map[string]interface{}{}
	for key, val := range parsed {
		switch key {
		case "temp", "humidity", "battery", "pressure", "illuminance", "steps":
			if val.Value != nil {
				usefulFields[key] = val.Value
			}
		}
	}

	if len(usefulFields) > 0 {
		logEvent := p.logger.Debug().Str("mac", mac)
		for k, v := range usefulFields {
			logEvent = logEvent.Interface(k, v)
		}
		logEvent.Msg("Device sensor data parsed")
	}

	// ✅ Сначала обновляем exposes в БД, чтобы expose публиковался с полным набором
	newEntry, changed, err := p.updateDeviceDatabase(device)
	if err != nil {
		p.logger.Error().Err(err).Str("mac", mac).Msg("Failed to update device in database")
	} else if newEntry {
		p.PublishBleStatusNow()
	} else if changed {
		p.PublishBleStatusIfChanged()
	}

	// Публикуем в HOMEd стиле через общую очередь, без горутины на каждый пакет.
	if err := p.publishHomed(mac, parsed, device); err != nil {
		p.logger.Error().Err(err).Str("mac", mac).Msg("Failed to publish advertisement")
	}

	// Публикуем expose для HOMEd (после обновления БД, чтобы набор полей был полным)
	if err := p.publishExpose(mac); err != nil {
		return err
	}

	return nil
}

// publishHomed — публикация в стиле HOMEd
func (p *Publisher) publishHomed(mac string, parsed map[string]types.ParsedValue, device *types.Device) error {
	base := p.config.Publish.BasePrefix
	topicName := p.config.GetDeviceTopicName(mac)

	// Проверяем есть ли полезные данные для публикации
	hasUsefulData := false
	for key, val := range parsed {
		switch key {
		case "temp", "humidity", "battery", "pressure", "illuminance", "steps":
			if val.Value != nil {
				hasUsefulData = true
				break
			}
		}
	}

	// Публикуем только если есть полезные данные
	if hasUsefulData {
		// fd/{mac} — текущие значения как плоский JSON
		fdFlat := device.GetFDFlat()
		fdBytes, err := json.Marshal(fdFlat)
		if err != nil {
			return err
		}
		p.publishAsync(fmt.Sprintf("%s/fd/ble/%s", base, topicName), fdBytes, false)
	}

	return nil
}

// lastExposeHash — кэш хэшей последних опубликованных expose для каждого MAC
var lastExposeHash sync.Map

// publishExpose — публикация expose для HOMEd (публикуется только при изменении набора полей в БД)
func (p *Publisher) publishExpose(mac string) error {
	// Всегда берем exposes из кэша базы в памяти, чтобы набор полей был
	// стабильным и не менялся при получении частичных BLE пакетов.
	normalizedID := types.NormalizeMACForTopic(mac)
	if normalizedID == "" {
		normalizedID = mac
	}

	p.dbMu.RLock()
	var exposes []string
	if entry, ok := p.dbDevices[normalizedID]; ok && len(entry.Exposes) > 0 {
		exposes = append([]string(nil), entry.Exposes...)
	}
	p.dbMu.RUnlock()

	if len(exposes) == 0 {
		return nil
	}

	// Собираем только sensor поля (без "last")
	sensorItems := make([]string, 0, len(exposes))
	for _, item := range exposes {
		if item != "last" && item != "rssi" {
			sensorItems = append(sensorItems, item)
		}
	}

	// Если нет сенсорных полей — не публикуем
	if len(sensorItems) == 0 {
		return nil
	}

	// Проверяем, изменился ли набор exposes с прошлого раза
	currentHash := fmt.Sprintf("%v", sensorItems)
	lastHashObj, _ := lastExposeHash.LoadOrStore(normalizedID, "")
	lastHash, _ := lastHashObj.(string)

	if currentHash == lastHash {
		return nil // Набор полей не изменился — пропускаем
	}

	// Строим expose из данных базы
	items := make([]string, 0, len(exposes))
	options := make(map[string]types.ExposeOption, len(exposes))

	for _, item := range exposes {
		if item == "last" {
			continue
		}
		items = append(items, item)

		unit := ""
		switch item {
		case "temperature":
			unit = "°C"
		case "humidity":
			unit = "%"
		case "battery":
			unit = "%"
		case "voltage":
			unit = "V"
		case "pressure":
			unit = "hPa"
		case "illuminance":
			unit = "lx"
		case "rssi":
			unit = "dBm"
		case "steps":
			unit = "steps"
		}

		options[item] = types.ExposeOption{
			State: "measurement",
			Type:  "sensor",
			Unit:  unit,
		}
	}

	expose := types.HomedExpose{
		Common: types.ExposeCommon{
			Items:   items,
			Options: options,
		},
	}

	base := p.config.MQTTPrefix
	topicName := p.config.GetDeviceTopicName(mac)

	exposeBytes, err := json.Marshal(expose)
	if err != nil {
		return err
	}

	topic := fmt.Sprintf("%s/expose/ble/%s", base, topicName)
	p.enqueue(publishJob{
		topic:   topic,
		payload: exposeBytes,
		retain:  true,
		onSuccess: func() {
			lastExposeHash.Store(normalizedID, currentHash)
			p.logger.Debug().Str("mac", mac).Strs("items", sensorItems).Msg("Expose published from database")
		},
	})

	return nil
}

// PublishStartupExpose — публикация expose на старте из базы данных
func (p *Publisher) PublishStartupExpose(mac string) error {
	normalizedID := types.NormalizeMACForTopic(mac)
	if normalizedID == "" {
		normalizedID = mac
	}

	// Берём устройство из кэша базы в памяти.
	p.dbMu.RLock()
	var exposes []string
	if entry, ok := p.dbDevices[normalizedID]; ok && len(entry.Exposes) > 0 {
		exposes = append([]string(nil), entry.Exposes...)
	}
	p.dbMu.RUnlock()

	if len(exposes) == 0 {
		// Устройства нет в БД или нет exposes — опубликуем при первом обнаружении.
		return nil
	}

	// Строим expose из данных базы
	items := make([]string, 0, len(exposes))
	options := make(map[string]types.ExposeOption, len(exposes))

	for _, item := range exposes {
		if item == "last" {
			continue
		}

		items = append(items, item)

		unit := ""
		class := ""
		switch item {
		case "temperature":
			unit = "°C"
		case "humidity":
			unit = "%"
		case "battery":
			unit = "%"
		case "voltage":
			unit = "V"
		case "pressure":
			unit = "hPa"
		case "illuminance":
			unit = "lx"
		case "rssi":
			unit = "dBm"
		case "steps":
			unit = "steps"
		}

		options[item] = types.ExposeOption{
			Class: class,
			State: "measurement",
			Type:  "sensor",
			Unit:  unit,
		}
	}

	expose := types.HomedExpose{
		Common: types.ExposeCommon{
			Items:   items,
			Options: options,
		},
	}

	base := p.config.MQTTPrefix
	topicName := p.config.GetDeviceTopicName(mac)

	exposeBytes, err := json.Marshal(expose)
	if err != nil {
		return err
	}

	topic := fmt.Sprintf("%s/expose/ble/%s", base, topicName)
	if err := p.client.PublishJSON(topic, exposeBytes, true); err != nil {
		return err
	}

	// Инициализируем хэш expose, чтобы runtime publishExpose() не перезаписал
	// полный expose из БД частичными данными от первого BLE пакета
	sensorItems := make([]string, 0)
	for _, item := range exposes {
		if item != "last" && item != "rssi" {
			sensorItems = append(sensorItems, item)
		}
	}
	lastExposeHash.Store(normalizedID, fmt.Sprintf("%v", sensorItems))

	return nil
}

// publishDeviceOffline — публикация offline статуса устройства
func (p *Publisher) publishDeviceOffline(mac string, device *types.Device) error {
	p.statusPublishMu.Lock()
	defer p.statusPublishMu.Unlock()

	// Пока мы ждали очередь, устройство могло появиться и выйти online.
	if current, exists := p.GetDevice(mac); exists && current.IsOnline() {
		return nil
	}

	base := p.config.MQTTPrefix
	topicName := p.config.GetDeviceTopicName(mac)

	topic := fmt.Sprintf("%s/device/ble/%s", base, topicName)

	payload := map[string]interface{}{
		"lastSeen": device.GetLastSeen().Unix(),
		"status":   "offline",
	}

	payloadBytes, _ := json.Marshal(payload)
	return p.client.PublishJSON(topic, payloadBytes, true)
}

// publishBleStatus — публикация статуса всех устройств в топик status/ble
// Устройства сортируются в порядке, определённом в config.json (KnownDevicesOrder).
// Если force=true, публикация выполняется независимо от хэша.
// Возвращает true если статус поставлен в очередь публикации.
func (p *Publisher) publishBleStatus(force bool) (bool, error) {
	p.statusMu.Lock()
	defer p.statusMu.Unlock()

	base := p.config.MQTTPrefix
	topic := fmt.Sprintf("%s/status/ble", base)

	var status types.BleStatus
	status.Devices = make([]types.BleStatusDevice, 0)
	status.Names = false
	status.PermitJoin = p.permitJoin.Load()
	status.Version = p.version
	status.Timestamp = time.Now().Unix()

	// Снимок конфига и кэша базы без удержания нескольких блокировок сразу.
	p.configMu.RLock()
	order := append([]string(nil), p.config.KnownDevicesOrder...)
	knownDevices := make(map[string]types.KnownDevice, len(p.config.KnownDevices))
	for mac, knownDevice := range p.config.KnownDevices {
		knownDevices[mac] = knownDevice
	}
	p.configMu.RUnlock()

	p.dbMu.RLock()
	exposesByID := make(map[string][]string, len(p.dbDevices))
	for id, entry := range p.dbDevices {
		exposes := make([]string, len(entry.Exposes))
		copy(exposes, entry.Exposes)
		exposesByID[id] = exposes
	}
	p.dbMu.RUnlock()

	// Используем KnownDevicesOrder для сохранения порядка из config.json
	for _, mac := range order {
		knownDevice, exists := knownDevices[mac]
		if !exists {
			continue // На случай если порядок рассинхронизирован с картой
		}

		statusDevice := types.BleStatusDevice{
			Active:    true,
			Cloud:     knownDevice.HOMEdCloud,
			Discovery: knownDevice.HOMEdDiscovery,
			ID:        mac,
			Name:      knownDevice.Name,
			Real:      true,
		}

		// Всегда берем exposes из кэша базы, чтобы набор полей был стабильным
		// и не менялся при получении частичных BLE пакетов
		if exposes, ok := exposesByID[types.NormalizeMACForTopic(mac)]; ok {
			statusDevice.Exposes = exposes
			statusDevice.Last = 0
		}

		status.Devices = append(status.Devices, statusDevice)
	}

	// Сериализуем и считаем хэш только по устройствам и состоянию PermitJoin,
	// чтобы timestamp не ломал логику публикации при отсутствии изменений.
	hashSource := struct {
		Devices    []types.BleStatusDevice `json:"devices"`
		PermitJoin bool                    `json:"permitJoin"`
		Names      bool                    `json:"names"`
	}{
		Devices:    status.Devices,
		PermitJoin: status.PermitJoin,
		Names:      status.Names,
	}
	hashBytes, err := json.Marshal(hashSource)
	if err != nil {
		return false, err
	}

	// Вычисляем хэш текущего состояния
	currentHash := fmt.Sprintf("%x", md5.Sum(hashBytes))

	// Если хэш не изменился и публикация не принудительная, пропускаем публикацию
	if !force && currentHash == p.lastBleStatusHash {
		return false, nil
	}

	statusBytes, err := json.Marshal(status)
	if err != nil {
		return false, err
	}

	if !p.enqueue(publishJob{
		topic:   topic,
		payload: statusBytes,
		retain:  true,
		onSuccess: func() {
			p.statusMu.Lock()
			p.lastBleStatusHash = currentHash
			p.statusMu.Unlock()
			p.logger.Info().
				Int("device_count", len(status.Devices)).
				Str("topic", topic).
				Msg("BLE status published")
		},
	}) {
		// Очередь переполнена — хэш не обновляем, повторим на следующем тике.
		return false, nil
	}

	return true, nil
}

// PublishBleStatusIfChanged — публикация BLE статуса если произошли изменения
// Вызывается при добавлении нового устройства или изменении статуса
func (p *Publisher) PublishBleStatusIfChanged() {
	published, err := p.publishBleStatus(false)
	if err != nil {
		p.logger.Error().Err(err).Msg("Failed to publish BLE status")
	} else if published {
		p.logger.Debug().Msg("BLE status was updated and published")
	}
}

func (p *Publisher) PublishBleStatusNow() {
	_, err := p.publishBleStatus(true)
	if err != nil {
		p.logger.Error().Err(err).Msg("Failed to publish BLE status now")
	}
}

// PublishHistoryValue — публикация исторического значения
func (p *Publisher) PublishHistoryValue(mac, field, interval string, value float64) error {
	base := p.config.Publish.BasePrefix
	topicName := p.config.GetDeviceTopicName(mac)

	topic := fmt.Sprintf("%s/hist/%s/%s/%s", base, interval, topicName, field)
	return p.client.Publish(topic, value, false)
}

// PublishCommandResponse — публикация ответа на команду
func (p *Publisher) PublishCommandResponse(mac, service, char string, data []byte, responseType string) error {
	base := p.config.Publish.BasePrefix
	topicName := p.config.GetDeviceTopicName(mac)

	var topic string
	switch responseType {
	case "data":
		topic = fmt.Sprintf("%s/fd/%s/data/%s/%s", base, topicName, service, char)
	case "written":
		topic = fmt.Sprintf("%s/fd/%s/written/%s/%s", base, topicName, service, char)
	case "pong":
		topic = fmt.Sprintf("%s/fd/%s/pong", base, topicName)
	default:
		return fmt.Errorf("unknown response type: %s", responseType)
	}

	return p.client.Publish(topic, data, false)
}

func (p *Publisher) PublishEvent(eventType string, payload interface{}) error {
	topic := fmt.Sprintf("%s/event/%s", p.config.Publish.BasePrefix, eventType)

	jsonBytes, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	return p.client.PublishJSON(topic, jsonBytes, false)
}

// publishDeviceStatus — публикация статуса устройства (online/offline)
func (p *Publisher) publishDeviceStatus(mac string, status string, lastSeen time.Time) error {
	// Online-статусы публикуются через очередь. Общий мьютекс гарантирует,
	// что offline не будет перезаписан устаревшим online и наоборот.
	p.statusPublishMu.Lock()
	defer p.statusPublishMu.Unlock()

	topicName := p.config.GetDeviceTopicName(mac)
	topic := fmt.Sprintf("%s/device/ble/%s", p.config.MQTTPrefix, topicName)

	payload := map[string]interface{}{
		"lastSeen": lastSeen.Unix(),
		"status":   status,
	}

	payloadBytes, _ := json.Marshal(payload)
	return p.client.PublishJSON(topic, payloadBytes, true)
}

// publishDeviceStatusAsync — постановка online-статуса в очередь публикации.
func (p *Publisher) publishDeviceStatusAsync(mac string, status string, lastSeen time.Time) {
	topicName := p.config.GetDeviceTopicName(mac)
	topic := fmt.Sprintf("%s/device/ble/%s", p.config.MQTTPrefix, topicName)

	payload := map[string]interface{}{
		"lastSeen": lastSeen.Unix(),
		"status":   status,
	}

	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		p.logger.Error().Err(err).Str("mac", mac).Msg("Failed to marshal device status")
		return
	}

	p.enqueue(publishJob{
		topic:            topic,
		payload:          payloadBytes,
		retain:           true,
		skipIfOfflineMAC: mac,
	})
}

// CheckOfflineDevices — проверка устройств на offline по presence_timeout
func (p *Publisher) CheckOfflineDevices() {
	// Получаем копию устройств под RLock
	p.mu.RLock()
	devicesCopy := make(map[string]*types.Device, len(p.devices))
	for k, v := range p.devices {
		devicesCopy[k] = v
	}
	p.mu.RUnlock()

	p.configMu.RLock()
	presenceTimeout := p.config.PresenceTimeout
	onlyKnown := p.config.OnlyKnownDevices
	knownMACs := make([]string, 0, len(p.config.KnownDevices))
	for mac := range p.config.KnownDevices {
		knownMACs = append(knownMACs, mac)
	}
	p.configMu.RUnlock()

	now := time.Now()

	for mac, device := range devicesCopy {
		// Проверяем online статус через потокобезопасные методы
		isOnline := device.IsOnline()
		lastSeen := device.GetLastSeen()

		if !isOnline {
			// Устройство уже помечено offline. Но возможно, публикация offline
			// ранее упала (MQTT не был подключён, таймаут publish и т.п.).
			// Пробуем ещё раз, если флаг offlinePublished не установлен —
			// это значит, что успешной публикации ещё не было.
			p.mu.RLock()
			alreadySent := p.offlinePublished[mac]
			p.mu.RUnlock()

			if alreadySent {
				continue
			}

			if err := p.publishDeviceStatus(mac, "offline", lastSeen); err != nil {
				p.logger.Error().Err(err).Str("mac", mac).
					Msg("Failed to republish offline status")
			} else {
				p.mu.Lock()
				p.offlinePublished[mac] = true
				p.mu.Unlock()
				p.logger.Info().Str("mac", mac).
					Msg("Offline status republished successfully")
			}
			continue
		}

		// Определяем timeout для устройства
		timeout := presenceTimeout
		p.configMu.RLock()
		if knownDevice, ok := p.config.KnownDevices[mac]; ok && knownDevice.PresenceTimeout > 0 {
			timeout = knownDevice.PresenceTimeout
		}
		p.configMu.RUnlock()

		if timeout <= 0 {
			continue // timeout не задан, пропускаем
		}

		// Проверяем, прошло ли достаточно времени
		elapsed := now.Sub(lastSeen).Seconds()
		if elapsed > float64(timeout) {
			// Устройство offline — используем потокобезопасный метод
			device.SetOnline(false)

			// ✅ Отправляем статус OFFLINE ТОЛЬКО ОДИН РАЗ при переходе
			p.mu.Lock()
			alreadySent := p.offlinePublished[mac]
			p.mu.Unlock()

			if !alreadySent {
				p.logger.Info().
					Str("mac", mac).
					Float64("elapsed", elapsed).
					Int("timeout", timeout).
					Msg("Device went offline (timeout)")

				if err := p.publishDeviceStatus(mac, "offline", lastSeen); err != nil {
					p.logger.Error().Err(err).Str("mac", mac).Msg("Failed to publish offline status")
				} else {
					p.mu.Lock()
					p.offlinePublished[mac] = true
					p.mu.Unlock()
				}
			}
		}
	}

	// Если only_known_devices=true, публикуем offline для всех известных устройств
	if onlyKnown {
		for _, mac := range knownMACs {
			p.mu.RLock()
			_, exists := p.devices[mac]
			p.mu.RUnlock()
			if !exists {
				// ✅ Отправляем статус OFFLINE ТОЛЬКО ОДИН РАЗ для известных устройств
				p.mu.Lock()
				alreadySent := p.offlinePublished[mac]
				p.mu.Unlock()

				if !alreadySent {
					// Устройство не найдено в активных — публикуем offline
					if err := p.publishDeviceOffline(mac, &types.Device{
						MAC:      mac,
						LastSeen: time.Now(),
						Online:   false,
					}); err != nil {
						p.logger.Error().Err(err).Str("mac", mac).Msg("Failed to publish offline status for known device")
					} else {
						p.mu.Lock()
						p.offlinePublished[mac] = true
						p.mu.Unlock()
					}
				}
			}
		}
	}
}
