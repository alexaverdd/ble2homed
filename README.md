# ble2homed — BLE → MQTT мост для HOMEd

Сканирует эфир Bluetooth Low Energy, разбирает рекламные пакеты (advertising) без подключения к устройствам и публикует данные в MQTT в формате HOMEd.

Мост рассчитан на круглосуточную работу на маломощных устройствах: роутерах OpenWrt, Orange Pi, Raspberry Pi и обычных Linux-системах.

## 🧭 Как это работает

```text
BLE-устройства
     │ advertising
     ▼
[BLE-сканер] ──► фильтр MAC/RSSI ──► дедупликация 1 с
     │
     ▼
[Парсеры] ──► BTHome, Xiaomi, ATC/PVVX, Mi Band, Eddystone, iBeacon…
     │
     ▼
[Publisher] ──► database.json (exposes) ──► единая очередь MQTT
     │
     ├──► HOMEd-топики: status, expose, device, fd, hist, event
     └──► история в памяти (средние за интервалы)
```

Ключевые особенности реализации:

- BLE-сканер не блокируется на MQTT: публикация идёт через фоновую очередь, при её переполнении устаревшая телеметрия отбрасывается.
- База устройств `database.json` читается в память один раз при старте, а на диск пишется только при изменениях — атомарно, через временный файл и `rename`.
- Retained-статусы `online`/`offline` публикуются без шторма: `online` — при переходе в онлайн и далее не чаще heartbeat, `offline` — один раз.
- `status/ble` публикуется только при изменении состава устройств или их exposes (плюс периодическая проверка раз в минуту).

## ✨ Возможности

- Непрерывное фоновое сканирование BLE с защитой от зависания адаптера (watchdog и автовосстановление)
- Полная совместимость с HOMEd: `status`, `expose`, `device`, `command`, `service`
- Автообнаружение новых устройств через режим интеграции HOMEd (permit join)
- Парсинг advertising без подключения к устройству
- Отдельные поля в `fd` и отдельные топики истории для каждого сенсора
- Встроенная база устройств (`database.json`), общая с веб-интерфейсом HOMEd
- Опциональная история значений со средними за интервалы
- Опциональный встроенный веб-интерфейс и HTTP API для отладки
- Конфигурация в YAML, JSON или `.conf` (JSON является подмножеством YAML)
- Ротация логов (размер, количество бэкапов, срок хранения, сжатие)
- Корректное завершение по `SIGINT`/`SIGTERM`
- Низкое потребление ресурсов, подходит для роутеров OpenWrt

## 📡 Поддерживаемые форматы и устройства

| Источник | Что разбирается |
|---|---|
| **BTHome v2** (service data `0xFCD2`) | температура, влажность, батарея, напряжение, давление, освещённость, вес, точка росы, счётчики, энергия, мощность, PM2.5/PM10, CO₂, TVOC, влажность почвы, бинарные флаги, диммер, поворот, расстояние. Зашифрованные BTHome-пакеты пока пропускаются. |
| **Xiaomi MIJIA** (service data `0xFE95`) | LYWSD02, LYWSD03MMC, LYWSDCGQ, HHCCJCY01, GCLS002: температура, влажность, батарея; поддерживается AES-расшифровка по `bind_key` |
| **ATC1441 / PVVX** | температура, влажность, батарея, напряжение (13- и 15-байтные форматы; service data `0x181A` и manufacturer data) |
| **Mi Band** (service data `0xFEE0`) | количество шагов |
| **Home Assistant / Puck.js** | JSON-подобные данные из manufacturer data: `t`/`temp`, `h`/`hum`, `b`/`bat`, `p`/`pres`, `l`/`lux` |
| **Eddystone** (service data `0xFEAA`) | URL, TX power, температура (TLM) |
| **iBeacon** (Apple manufacturer data) | UUID, major, minor, TX power |
| **Стандартные service data** (`0x1809`, `0x181A`, `0x180F`) | температура, влажность, батарея |
| **Произвольные устройства** | raw manufacturer data сохраняется в MQTT как hex-строка |

> Это именно разбор advertising-пакетов. Подключение к устройствам и работа с GATT-характеристиками пока не реализованы.

## 📋 Требования

- Linux с BlueZ и запущенным `bluetoothd`
- D-Bus (используется библиотекой Bluetooth)
- BLE-адаптер (по умолчанию используется адаптер системы, обычно `hci0`)
- Права на доступ к Bluetooth (обычно запуск от `root`)
- Go 1.22+ — только для сборки из исходников

Поддерживаются обычные дистрибутивы Linux (Debian, Ubuntu, Armbian и т.д.) и OpenWrt. На OpenWrt дополнительно нужны пакеты BlueZ/D-Bus (`bluez-daemon`, `bluez-libs`, `dbus`) и `curl` с поддержкой HTTPS для установщика.

## 🚀 Установка

Автоматическая установка одной командой:

**Debian / Ubuntu / обычный Linux:**
```bash
curl -s https://raw.githubusercontent.com/avaksru/ble2homed/master/install.sh | sudo sh
```

**OpenWrt:**
```bash
curl -s https://raw.githubusercontent.com/avaksru/ble2homed/master/install.sh | sh
```

Скрипт установки:

- скачивает готовый архив последнего релиза для архитектуры системы;
- устанавливает бинарник в `/usr/bin/homed-ble`;
- создаёт конфиг `/etc/homed/homed-ble.conf` (если файла ещё нет);
- при наличии `/usr/share/homed-web` копирует туда плагин веб-интерфейса;
- создаёт и запускает службу `homed-ble` (systemd или procd в OpenWrt).

Архив релиза содержит бинарник `homed-ble`, пример конфигурации `homed-ble.conf` и каталог `homed-web/`.

Управление службой:

```bash
# systemd
systemctl status homed-ble
systemctl restart homed-ble
journalctl -u homed-ble -f

# OpenWrt
/etc/init.d/homed-ble status
/etc/init.d/homed-ble restart
logread -f | grep homed-ble
```

Готовые бинарники также лежат на странице [релизов](https://github.com/avaksru/ble2homed/releases).

## 🔨 Сборка из исходников

```bash
git clone https://github.com/avaksru/ble2homed.git
cd ble2homed

# Обычная сборка
go build -trimpath -o ble2homed ./cmd/ble2homed/

# С версией и временем сборки
go build -trimpath \
  -ldflags "-s -w -X main.version=$(git describe --tags --always 2>/dev/null || echo dev) -X main.buildTime=$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
  -o ble2homed ./cmd/ble2homed/

# Тесты
go test ./...
```

## ▶️ Запуск

```bash
# Автопоиск конфига
./ble2homed

# С указанием пути к конфигу
./ble2homed -config /etc/homed/homed-ble.conf

# Показать версию
./ble2homed -version
```

Если путь к конфигу не указан, файл ищется в следующем порядке:

1. `/etc/homed/homed-ble.conf`
2. `homed-ble.conf`
3. `config.yaml`, `config.yml`, `config.json`
4. `configs/homed-ble.conf`, `configs/config.yaml`, `configs/config.yml`, `configs/config.json`
5. `/etc/ble2homed/homed-ble.conf`, `/etc/ble2homed/config.yaml`, `/etc/ble2homed/config.json`

Если файл не найден, используются значения по умолчанию.

## ⚙️ Конфигурация

Формат определяется по расширению: `.yaml`, `.yml` и `.conf` читаются как YAML, `.json` — как JSON. JSON-синтаксис в `.conf` тоже работает.

### Пример `homed-ble.conf`

```yaml
log:
  level: info                 # debug, info, warn, error
  file_path: /var/log/ble2homed.log
  max_size: 10                # МБ
  max_backups: 3
  max_age: 28                 # дней
  compress: true

mqtt:
  broker: tcp://127.0.0.1:1883
  username: ""
  password: ""
  client_id: ble2homed
  qos: 1

# mqtt_host: tcp://127.0.0.1:1883   # альтернатива mqtt.broker; если задан — переопределяет его
mqtt_prefix: homed                  # префикс всех HOMEd-топиков
# publish:
#   base_prefix: homed              # переопределяется значением mqtt_prefix

presence_timeout: 60                # секунд до перехода устройства в offline; 0 = отключено
max_connections: 1000               # максимум устройств в памяти
database_path: /opt/homed-ble/database.json

ble:
  scan_interval: 0                  # 0 = непрерывное сканирование
  restart_pause: 0                  # пауза между циклами, 0 = без паузы
  min_rssi: -90                     # пакеты слабее игнорируются
  filter_macs: []                   # если задан список — сканируются только эти MAC
  disable_eddystone: false
  disable_ibeacon: false
  disable_json_parsing: false
  disable_manufacturer_raw: false

history:
  enabled: false
  intervals: ["1m", "10m", "1h", "24h", "7d"]

web:
  enabled: false
  port: 8090

known_devices:
  "a4:c1:38:12:34:56":
    name: "Датчик в спальне"
    bind_key: "00112233445566778899aabbccddeeff"
    presence_timeout: 120
    homed_cloud: false
    homed_discovery: true
```

### Основные параметры

| Параметр | По умолчанию | Описание |
|---|---|---|
| `mqtt_host` | — | Адрес MQTT-брокера; если задан, переопределяет `mqtt.broker` |
| `mqtt.broker` | `tcp://localhost:1883` | Адрес MQTT-брокера |
| `mqtt.username` / `mqtt.password` | `""` | Учётные данные MQTT |
| `mqtt.client_id` | `ble2homed` | Client ID MQTT |
| `mqtt.qos` | `1` | QoS публикации (0–2) |
| `mqtt_prefix` | `homed` | Префикс всех HOMEd-топиков; переопределяет `publish.base_prefix` |
| `publish.base_prefix` | `/ble` | После загрузки конфига переопределяется значением `mqtt_prefix` |
| `presence_timeout` | `0` | Секунды без пакетов до offline; `0` отключает проверку |
| `max_connections` | `1000` | Максимальное количество устройств в памяти |
| `database_path` | `/opt/homed-ble/database.json` | База устройств и их exposes |
| `ble.scan_interval` | `0` | Длительность одного цикла сканирования, сек; `0` — непрерывно |
| `ble.restart_pause` | `0` | Пауза между циклами сканирования, сек |
| `ble.min_rssi` | `0` (применяется `-90`) | Минимальный RSSI обрабатываемых пакетов |
| `ble.filter_macs` | `[]` | Белый список MAC-адресов |
| `ble.disable_eddystone` | `false` | Отключить разбор Eddystone |
| `ble.disable_ibeacon` | `false` | Отключить разбор iBeacon |
| `ble.disable_json_parsing` | `false` | Отключить разбор JSON от Home Assistant/Puck.js |
| `ble.disable_manufacturer_raw` | `false` | Не публиковать raw manufacturer data |
| `history.enabled` | `false` | Включить публикацию истории |
| `history.intervals` | `["1m","10m","1h","24h","7d"]` | Интервалы усреднения |
| `web.enabled` | `false` | Включить встроенный веб-сервер |
| `web.port` | `8090` | Порт веб-сервера |
| `log.level` | `info` | Уровень логирования: `debug`, `info`, `warn`, `error` |
| `log.file_path` | `""` | Путь к файлу лога; пусто — только консоль |
| `log.max_size` | `100` | Максимальный размер файла лога, МБ |
| `log.max_backups` | `3` | Количество ротаций |
| `log.max_age` | `28` | Срок хранения ротаций, дней |
| `log.compress` | `true` | Сжимать старые логи |

> В текущей версии мост всегда работает в режиме «только известные устройства»: опция `only_known_devices` принудительно включается при старте. Новые устройства обрабатываются только при включённом permit join. Параметры `ble.adapter` и `ble.connect` пока не используются — применяется системный BLE-адаптер, подключение к устройствам не выполняется.

### Известные устройства

По умолчанию обрабатываются только устройства из `known_devices` и базы `database.json`. Новые устройства добавляются в режиме интеграции HOMEd: отправьте команду `togglePermitJoin` и найдите устройство через веб-интерфейс HOMEd. Повторная команда выключает режим; автоматического выключения по таймауту нет.

Поля `known_devices`:

| Поле | Описание |
|---|---|
| `name` | Отображаемое имя устройства |
| `bind_key` | 32-символьный hex-ключ для расшифровки Xiaomi MIJIA |
| `presence_timeout` | Индивидуальный таймаут offline, сек (переопределяет глобальный) |
| `homed_cloud` | Публиковать ли устройство в HOMEd Cloud |
| `homed_discovery` | Разрешить обнаружение через HOMEd |

Поля `homed_cloud` и `homed_discovery` могут меняться через веб-интерфейс HOMEd и сохраняются в `database.json`. При старте HOMEd-поля из базы имеют приоритет над конфигом, а `bind_key`, `presence_timeout` и другие локальные параметры берутся из конфига.

### База устройств `database.json`

База хранит список устройств и набор их expose-полей. Она обновляется автоматически и используется совместно с веб-интерфейсом HOMEd — редактировать её вручную не нужно.

Пример структуры:

```json
{
  "devices": [
    {
      "active": true,
      "cloud": false,
      "discovery": true,
      "exposes": ["rssi", "temperature", "humidity", "battery"],
      "id": "a4:c1:38:12:34:56",
      "name": "Датчик в спальне",
      "real": true
    }
  ],
  "timestamp": 1765000000,
  "version": "2.0.0"
}
```

Особенности:

- запись выполняется атомарно, чтобы при сбое питания не оставить повреждённый JSON;
- существующие exposes не удаляются, если устройство перестало присылать поле — набор полей может только дополняться;
- при удалении устройства через `removeDevice` запись удаляется из базы и из `known_devices`;
- каталог для `database_path` создаётся автоматически, но у процесса должны быть права на запись.

## 📚 MQTT-топики

`{prefix}` — это `mqtt_prefix` (по умолчанию `homed`). Эффективно он задаёт префикс всех топиков, включая `fd`, `hist`, `event` и `command`; `publish.base_prefix` переопределяется значением `mqtt_prefix`. `{mac}` — MAC в нижнем регистре через двоеточия.

| Топик | Retain | Назначение |
|---|---|---|
| `{prefix}/service/ble` | да | Статус сервиса: `{"status":"online"}` / `{"status":"offline"}` (LWT) |
| `{prefix}/status/ble` | да | Список устройств, `permitJoin`, версия и timestamp; публикуется при изменениях |
| `{prefix}/expose/ble/{mac}` | да | Список сенсоров устройства для HOMEd |
| `{prefix}/device/ble/{mac}` | да | Статус `online`/`offline` и `lastSeen` |
| `{prefix}/fd/ble/{mac}` | нет | Текущие значения: `rssi`, `last`, `temperature`, `humidity`, `battery`, `pressure`, `illuminance`, `steps` и др. |
| `{prefix}/hist/{interval}/{mac}/{field}` | нет | Усреднённое значение истории (число), при `history.enabled: true` |
| `{prefix}/event/ble` | нет | События изменения устройств (`removed`, `updated`) |
| `{prefix}/command/ble` | нет | Входящие команды управления |

Пример сообщения `fd`:

```json
{
  "rssi": -67,
  "last": 1765000000,
  "temperature": 22.5,
  "humidity": 45.2,
  "battery": 87
}
```

`last` — время последнего пакета в Unix-секундах. В `fd` температура публикуется как `temperature`, а в топиках истории используется внутреннее имя поля `temp`.

Пример `expose`:

```json
{
  "common": {
    "items": ["rssi", "temperature", "humidity", "battery"],
    "options": {
      "rssi": {"state": "measurement", "type": "sensor", "unit": "dBm"},
      "temperature": {"state": "measurement", "type": "sensor", "unit": "°C"},
      "humidity": {"state": "measurement", "type": "sensor", "unit": "%"},
      "battery": {"state": "measurement", "type": "sensor", "unit": "%"}
    }
  }
}
```

Пример `status/ble`:

```json
{
  "devices": [
    {
      "active": true,
      "cloud": false,
      "discovery": true,
      "exposes": ["rssi", "temperature", "humidity", "battery"],
      "id": "a4:c1:38:12:34:56",
      "name": "Датчик в спальне",
      "real": true,
      "last": 0
    }
  ],
  "names": false,
  "permitJoin": false,
  "timestamp": 1765000000,
  "version": "2.0.0"
}
```

Статус `online` для устройства публикуется при переходе из offline в online, а затем повторяется не чаще heartbeat: 30 секунд или половины `presence_timeout`, если таймаут меньше 60 секунд. `offline` публикуется один раз после истечения таймаута.

## 🎛 Управление через MQTT

Команды принимаются в топике `{prefix}/command/ble`:

```json
{"action": "togglePermitJoin"}

{"action": "removeDevice", "device": "a4:c1:38:12:34:56"}

{"action": "updateDevice", "device": "a4:c1:38:12:34:56",
 "data": {"name": "Кухня", "cloud": true, "discovery": true,
          "real": true, "exposes": ["temperature", "humidity", "battery"]}}

{"action": "getProperties", "device": "a4:c1:38:12:34:56"}
```

- `togglePermitJoin` — включить/выключить режим обнаружения новых устройств.
- `removeDevice` — удалить устройство из памяти, `known_devices` и `database.json`; принимает MAC или имя.
- `updateDevice` — изменить имя, флаги `cloud`/`discovery`/`real`, набор `exposes` или состояние `active`.
- `getProperties` — опубликовать текущие значения устройства в `{prefix}/fd/ble/{mac}`; принимает MAC или имя.

> ⚠️ GATT-команды чтения, записи и подписки (`read`, `write`, `notify`) пока не реализованы: обработчики возвращают ошибку «not implemented», а подписка на топики `{prefix}/td/...` в текущей версии не создаётся. Основные данные поступают только из advertising-пакетов.

## 🕘 История

При `history.enabled: true` числовые значения сенсоров сохраняются в памяти с шагом не чаще одного раза в 10 секунд. Раз в минуту публикуются средние значения за указанные интервалы в топики `{prefix}/hist/...`.

- История хранится только в памяти и очищается при перезапуске.
- Кольцевой буфер каждого поля рассчитан на 8640 точек — примерно 24 часа при шаге 10 секунд.
- Поддерживаемые интервалы: `1m`, `10m`, `1h`, `24h`, `7d`. Для интервала `7d` среднее считается по тем данным, которые ещё есть в 24-часовом буфере.
- В историю попадают только числовые значения (`temp`, `humidity`, `battery`, `pressure`, `illuminance`, `steps`, `voltage` и т.п.); строковые поля вроде URL Eddystone игнорируются.
- Раз в час запускается общая очистка истории; кроме того, буферы периодически удаляют точки старше 24 часов.

## 🌐 Веб-интерфейс и API

При `web.enabled: true` доступны:

- `GET /` — простая страница со списком обнаруженных устройств
- `GET /api/status` — состояние веб-сервера
- `GET /api/devices` — список устройств с RSSI, батареей и значениями
- `GET /api/device/{mac}` — подробности по устройству, включая `fd_flat`, `expose_list` и `parsed_values`

Основной веб-интерфейс интеграции находится в HOMEd (`homed-web`). Плагин из каталога `homed-web/` устанавливается в `/usr/share/homed-web/`; встроенный веб-сервер предназначен для отладки и мониторинга.

## 🩺 Диагностика

- Уровень `debug` в `log.level` включает подробный лог BLE-пакетов и парсинга.
- Если пакеты не приходят, проверьте, что адаптер включён:
  ```bash
  bluetoothctl show
  hciconfig hci0 up
  ```
- Сканер сам перезапускает адаптер, если в течение 10 минут не получено ни одного пакета. Проверка выполняется раз в минуту; после трёх неудачных попыток дополнительно используется сброс через `bluetoothctl`/`hciconfig`.
- Если устройство не появляется, проверьте `ble.min_rssi`, `ble.filter_macs`, режим permit join и права на запись `database_path`.
- Если история пуста, убедитесь, что `history.enabled: true`, устройство присылает числовые поля, и подождите хотя бы одну минуту до публикации средних.
- Для проверки MQTT используйте `mosquitto_sub`:
  ```bash
  mosquitto_sub -h localhost -t 'homed/#' -v
  ```
- Для проверки базы и статусов смотрите retained-топики `homed/status/ble`, `homed/expose/ble/#` и `homed/device/ble/#`.

## ⚠️ Ограничения

- Работает только с advertising-пакетами; GATT read/write/notify и подключение к устройствам не реализованы.
- Зашифрованные BTHome v2 пакеты пропускаются; для Xiaomi поддерживается расшифровка по `bind_key`.
- История хранится в оперативной памяти, теряется при перезапуске и покрывает около 24 часов.
- Режим permit join не выключается автоматически.
- `publish.base_prefix` фактически переопределяется значением `mqtt_prefix`.
- `ble.adapter` и `ble.connect` пока не используются.

## 📄 Лицензия

MIT
