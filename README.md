# `lan-render` — Universal Hybrid LAN + Local Render Worker

Лёгкая клиент-серверная система распределённого рендера (FFmpeg и Python-скрипты) по локальной сети на чистом Python (**0 сторонних зависимостей** для ядра — только стандартная библиотека Python 3.9+). Работает на Windows 10/11, Linux и macOS.

## Возможности

- **Гибридное распараллеливание (LAN + локальный ПК)**: `RenderPool.map_jobs()` объединяет один или несколько удалённых серверов и слоты локального ПК в единую очередь с динамическим *work-stealing*.
- **Умная балансировка без ручных процентов**:
  - **LPT-сортировка** (*Longest Processing Time first*) — самые тяжёлые задачи стартуют первыми;
  - **ETA-защита хвоста** — пул в реальном времени замеряет скорость каждого узла и не даёт медленной машине схватить последний чанк, если быстрый сервер освободится и закончит его раньше;
  - **Автоматический failover** — при сбое одного воркера задача прозрачно переназначается на другой сервер или локально.
- **Автопоиск в локальной сети (UDP broadcast)**: не нужно каждый раз прописывать IP-адреса вручную (есть повторный зонд при потере пакета в Wi-Fi и ручной override через `--worker` / `LAN_RENDER_WORKERS`).
- **Дедупликация исходников по SHA-256**: каждый входной файл загружается на воркер ровно один раз и хранится в LRU-кэше (`~/.lan_render_cache`, по умолчанию до 10 ГБ).
- **Два типа задач**:
  - `POST /job/ffmpeg` — произвольные многошаговые FFmpeg-пайплайны (с опциональным GPU-ускорением `h264_nvenc`, `h264_amf`, `h264_qsv`, `h264_videotoolbox` и поддержкой concat-списков);
  - `POST /job/python` — изолированный запуск Python-скриптов (например, покадровый NumPy/Pillow рендер, порезанный на независимые чанки).
- **Безопасность**: токен-авторизация (`X-Render-Token`, сравнение через `hmac.compare_digest`), проверка SHA-256 загружаемых и скачиваемых файлов, строгая валидация имён и плейсхолдеров (защита от path traversal).

---

## Установка и подключение к проекту

### Вариант 1: Как папка внутри проекта (без `pip`)
```bash
git clone https://github.com/AlexandrVK/lan-render.git lan_render
```
После этого в корне проекта сразу работают `from lan_render import ...` и `python -m lan_render.client discover`.

### Вариант 2: Как Python-пакет через `pip`
```bash
pip install git+https://github.com/AlexandrVK/lan-render.git
# или в editable-режиме из локальной копии:
pip install -e ./lan_render
```
Появятся CLI-команды `lan-render-worker` и `lan-render-client`.

---

## Быстрый старт на сервере-воркере

### Настройка токена
1. Скопируйте `config.example.json` в `config.json` (файл `config.json` добавлен в `.gitignore` и никогда не попадает в Git).
2. Задайте общий секретный `"token"` (одинаковый на клиенте и на всех воркерах), либо передавайте его через переменную окружения `LAN_RENDER_TOKEN`.

```json
{
  "token": "your-strong-shared-secret",
  "discovery_port": 45871,
  "http_port": 45872,
  "max_jobs": 0,
  "cache_gb": 10.0,
  "allow_python": true
}
```
> `max_jobs: 0` автоматически выбирает `min(4, cpus // 2)` параллельных слотов.

### Windows 10/11 (в один клик)
Скопируйте папку `lan_render/` (с вашим `config.json`) на удалённый ПК и запустите **`start_worker.bat`**:
1. `[1/4]` Проверит Python 3.9+ (при отсутствии установит через `winget`).
2. `[2/4]` Проверит FFmpeg (при отсутствии установит через `winget`).
3. `[3/4]` Создаст изолированное venv в `%USERPROFILE%\.lan_render_cache\venv` с `numpy` и `Pillow` (папка `lan_render/` остаётся чистой).
4. `[4/4]` Один раз откроет порты в Windows Firewall (UDP `45871` и TCP `45872` для частной сети).
5. Протестирует GPU-энкодеры и запустит сервер.

### Linux / macOS
```bash
python3 worker.py --name MyServer --max-jobs 0
# или после pip install:
lan-render-worker --name MyServer
```
Откройте в локальном фаерволе `UDP 45871` (discovery) и `TCP 45872` (HTTP API).

---

## Проверка с клиентского ПК

```bash
python -m lan_render.client discover
# или проверка конкретного IP:
python -m lan_render.client ping 192.168.1.50:45872
```

Пример вывода:
```text
Found 1 worker(s):
  - HomeMain @ 192.168.1.50:45872 | 4T / 2 parallel jobs | GPU: h264_amf | Python: on (numpy, PIL) | 32.0 ms
    Auth & /health: OK
```

---

## Примеры использования в Python

### 1. Гибридный пакетный FFmpeg-рендер (LAN + локальный ПК)
Полный пример: [`examples/ffmpeg_batch.py`](examples/ffmpeg_batch.py).

```python
import pathlib
from lan_render import RenderClient, default_local_slots, get_pool_or_none

pool = get_pool_or_none(mode="auto")
jobs = [...]  # список задач с inputs, steps, out_path, duration

def run_remote(client: RenderClient, job: dict) -> None:
    client.run_ffmpeg_job(
        job_id=job["job_id"],
        inputs=job["inputs"],
        steps=job["steps"],
        out_path=job["out_path"],
        use_hw_encoder=False,  # True -> h264_amf / h264_nvenc / h264_qsv на воркере
    )

def run_local(job: dict) -> None:
    ...  # локальный запуск FFmpeg

if pool:
    pool.map_jobs(
        jobs,
        run_remote,
        local_fn=run_local,
        local_slots=default_local_slots(),       # гибридный режим: LAN + локальный ПК
        weight_fn=lambda j: float(j["duration"]), # LPT: тяжёлые задачи идут первыми
        eta_tail_guard=True,                      # умная защита хвоста
    )
```

### 2. Нарезка тяжёлой Python-задачи на чанки
Полный пример: [`examples/python_chunked.py`](examples/python_chunked.py).

Разбейте диапазон кадров `[0..N)` на `~3 × total_slots` независимых чанков, отправьте их в `pool.map_jobs(..., clients=py_clients, local_fn=..., local_slots=..., eta_tail_guard=True)` и склейте готовые MP4-чанки без перекодирования (`ffmpeg -f concat -safe 0 -i list.txt -c copy out.mp4`).

> **Важно для бесшовной склейки (`-c copy`)**: в гибридном режиме используйте одинаковый кодек (`libx264` с едиными `profile/level/pix_fmt/timescale`) на всех узлах. Режим `use_hw_encoder=True` лучше использовать в `--mode remote` (только на GPU-воркерах).

---

## Переменные окружения

| Переменная | Назначение |
| --- | --- |
| `LAN_RENDER_TOKEN` | Переопределяет `"token"` из `config.json` |
| `LAN_RENDER_WORKERS` | Список воркеров через запятую (`192.168.1.50:45872,192.168.1.51:45872`), отключает UDP-поиск |
| `LAN_RENDER_DISCOVERY_PORT` | Порт UDP discovery (по умолчанию `45871`) |
| `LAN_RENDER_HTTP_PORT` | Порт HTTP API (по умолчанию `45872`) |

---

## Тестирование

```bash
python -m unittest discover -s tests -v
```

## Лицензия

[MIT](LICENSE)
