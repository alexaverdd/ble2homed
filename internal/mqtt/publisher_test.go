package mqtt

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/avaksru/ble2homed/pkg/types"
	"github.com/rs/zerolog"
)

func testPublisher(t *testing.T, known map[string]types.KnownDevice) (*Publisher, *types.Config) {
	t.Helper()

	cfg := &types.Config{
		DatabasePath:      filepath.Join(t.TempDir(), "database.json"),
		KnownDevices:      known,
		KnownDevicesOrder: make([]string, 0, len(known)),
		PresenceTimeout:   60,
		MQTT: types.MQTTConfig{
			QoS: 1,
		},
		Publish: types.PublishConfig{
			BasePrefix: "homed",
		},
		MQTTPrefix: "homed",
		Log: types.LogConfig{
			Level: "error",
		},
	}
	for mac := range known {
		cfg.KnownDevicesOrder = append(cfg.KnownDevicesOrder, mac)
	}

	client := NewClient(&MQTTConfig{QoS: 1}, zerolog.Nop())
	return NewPublisher(client, cfg, zerolog.Nop(), "test"), cfg
}

func TestDeviceDatabaseCacheSurvivesFileRemoval(t *testing.T) {
	mac := "aa:bb:cc:dd:ee:ff"
	publisher, cfg := testPublisher(t, map[string]types.KnownDevice{
		mac: {Name: "test sensor"},
	})

	device := types.NewDevice(mac)
	device.SetParsedValue("temp", types.ParsedValue{
		Value:     21.5,
		Unit:      "°C",
		Type:      "temp",
		Source:    "test",
		Timestamp: time.Now(),
	})

	added, changed, err := publisher.updateDeviceDatabase(device)
	if err != nil {
		t.Fatalf("updateDeviceDatabase() error = %v", err)
	}
	if !added || !changed {
		t.Fatalf("updateDeviceDatabase() = (%v, %v), want (true, true)", added, changed)
	}

	publisher.dbMu.RLock()
	entry, exists := publisher.dbDevices[mac]
	publisher.dbMu.RUnlock()
	if !exists {
		t.Fatal("device was not added to in-memory database")
	}
	if len(entry.Exposes) == 0 {
		t.Fatal("device exposes were not saved in memory")
	}

	data, err := os.ReadFile(cfg.DatabasePath)
	if err != nil {
		t.Fatalf("ReadFile(%q) error = %v", cfg.DatabasePath, err)
	}
	var db deviceDatabase
	if err := json.Unmarshal(data, &db); err != nil {
		t.Fatalf("database is not valid JSON: %v", err)
	}
	if len(db.Devices) != 1 || db.Devices[0].ID != mac {
		t.Fatalf("unexpected database contents: %+v", db.Devices)
	}

	// Удаляем файл: все дальнейшие чтения должны идти из памяти.
	if err := os.Remove(cfg.DatabasePath); err != nil {
		t.Fatalf("Remove() error = %v", err)
	}
	if err := publisher.loadKnownDevicesFromDatabase(); err != nil {
		t.Fatalf("loadKnownDevicesFromDatabase() tried to read the removed file: %v", err)
	}
	if _, ok := publisher.config.KnownDevices[mac]; !ok {
		t.Fatal("known device disappeared after in-memory reload")
	}
}

func TestDeviceDatabaseReloadFromDisk(t *testing.T) {
	mac := "11:22:33:44:55:66"
	publisher, cfg := testPublisher(t, map[string]types.KnownDevice{
		mac: {Name: "persisted sensor"},
	})

	device := types.NewDevice(mac)
	device.SetParsedValue("humidity", types.ParsedValue{
		Value:     55.0,
		Unit:      "%",
		Type:      "humidity",
		Source:    "test",
		Timestamp: time.Now(),
	})
	if _, _, err := publisher.updateDeviceDatabase(device); err != nil {
		t.Fatalf("updateDeviceDatabase() error = %v", err)
	}

	reloaded := NewPublisher(NewClient(&MQTTConfig{QoS: 1}, zerolog.Nop()), cfg, zerolog.Nop(), "test")
	reloaded.dbMu.RLock()
	entry, exists := reloaded.dbDevices[mac]
	reloaded.dbMu.RUnlock()
	if !exists {
		t.Fatal("device was not loaded from database on startup")
	}
	if len(entry.Exposes) == 0 {
		t.Fatal("device exposes were not loaded from database")
	}
}

func TestConcurrentConfigAndAdvertisementAccess(t *testing.T) {
	known := make(map[string]types.KnownDevice, 20)
	for i := 0; i < 20; i++ {
		mac := types.NormalizeMACForTopic(fmt.Sprintf("aa:bb:cc:dd:ee:%02x", i))
		known[mac] = types.KnownDevice{Name: "sensor"}
	}

	publisher, _ := testPublisher(t, known)

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				publisher.SetPermitJoin(j%2 == 0)
				publisher.ShouldProcessAdvertisement("aa:bb:cc:dd:ee:00")
				publisher.IsPermitJoin()
			}
		}()
	}

	for mac := range known {
		mac := mac
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				device := types.NewDevice(mac)
				device.SetParsedValue("temp", types.ParsedValue{
					Value:     float64(j),
					Type:      "temp",
					Timestamp: time.Now(),
				})
				publisher.PublishAdvertisement(mac, types.Advertisement{
					Addr: mac,
					RSSI: -60,
					Name: "sensor",
				}, map[string]types.ParsedValue{
					"temp": {
						Value:     float64(j),
						Type:      "temp",
						Timestamp: time.Now(),
					},
				})
				publisher.CheckOfflineDevices()
			}
		}()
	}

	wg.Wait()
}
