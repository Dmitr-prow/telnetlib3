# Project progress — Telnet Proxy/Relay Server

## Текущее состояние

- Организационная подготовка: комплект из пяти рабочих Markdown-файлов создан.
- Этап **00 — Среда и baseline** успешно завершен 2026-12-10; решение D00 согласовано пользователем.
- Этап **01 — Архитектура** завершен и утвержден пользователем 2026-12-10. Подэтапы 01.1–01.9 завершены; документы перенесены в локальный репозиторий, финальные исправления 01.9.1 выполнены.
- Этап **02 — TelnetProxy** завершен и принят пользователем после внешнего ревью исходников и тестов. Подэтапы 02.5–02.9 объединены в одну функциональную итерацию.
- Этапы **03–04 — ProxyServer, балансировка и failover** завершены и приняты после внешнего ревью. Исправление R08 дополнительно подтверждено независимыми экспериментами на Linux / Python 3.13.5 / Selector: 4 PASS.
- Этапы **05–06 — статистика и CLI** завершены и приняты после внешнего ревью. D07/D08 согласованы.
- Проект завершен: этапы **00–09** приняты. Итоговый CI №2 на `3908b2e01242abe3349b016357f2e87ce083e624` прошел полностью; D09 подтвержден на Windows / Python 3.9.25.
- `TelnetProxy` и `ProxyServer` доступны из `telnetlib3.proxy` и `telnetlib3.proxy_server` соответственно; публичный контракт D03 сохранен.
- Источник требований: `SPECIFICATION.md`.
- План: `ROADMAP.md`.
- Согласованная архитектура и журнал решений: `ARCHITECTURE.md`.
- Инструкции для агента: `AGENTS.md`.

## Репозиторий и среда

| Параметр | Значение |
|---|---|
| Upstream | https://github.com/jquast/telnetlib3 |
| Локальный путь | `D:\Telnet ProxyRelay\telnetlib3` |
| Base commit | `07a3b3ea0ea35fe515c126fd6654abab7ece8efd` — MUD server resource exhaustion and MCCP2/3 compliance (#152), 2026-11-17 |
| HEAD до архитектурного коммита | `07a3b3ea0ea35fe515c126fd6654abab7ece8efd` |
| HEAD до коммита этапа 02 | `536ea81fe837d34ca2696e56eff59b706e0f4ae4` |
| Коммит принятого этапа 02 / база итерации 03–04 | `c89f40b244f47f4a14de3cecda1b03ee54b03455` |
| Коммит принятых этапов 03–04 / база итерации 05–06 | `bd9581aa12dd89f02fe8b9c9a62d20217f720b60` |
| Рабочая ветка | `feature/telnet-proxy` |
| ОС | Windows 10 Pro, `10.0.19045`; PowerShell |
| Git | `2.56.1.windows.2` |
| Python | `3.14.6` в обоих окружениях |
| Основное окружение | `.venv`: pip `26.1.2`, tox `4.68.2` |
| Тестовое окружение | `.tox\py314` |
| telnetlib3 | `5.0.3`, editable-установка в обоих окружениях |
| OpenCode | `2.5.1`, установлен и работает |
| ChatGPT | Plus, по сообщению пользователя |

## Выполнено

- Обсуждено ТЗ и выделены основные компоненты.
- Предложен план из 10 этапов (00–09).
- Определены главные риски: прозрачность IAC, жизненный цикл соединений и границы failover.
- Подготовлены файлы для переноса контекста между ChatGPT Projects и локальным агентом.
- Проверено локальное окружение и подготовлено `py314`: `& .\.venv\Scripts\python.exe -Im pip install tox`, затем `& .\.venv\Scripts\python.exe -Im tox -e py314 --notest`; обе команды завершились с кодом `0`.
- В `py314` установлены `pexpect 4.9.0`, `pytest 9.2.0`, `pytest-asyncio 1.5.0`, `pytest-cov 7.1.0`, `pytest-timeout 2.4.0`, `pytest-xdist 3.8.0`, `trustme 1.2.1`. `pip check` в `.venv` и `.tox\py314` завершился с кодом `0`, нарушений зависимостей нет.
- Результаты baseline приняты в координационном чате. Изменений исходного кода, тестов, конфигурации и публичного API нет.

## Проверки

**Baseline от 2026-12-10.** Штатный набор upstream запускался один раз:

```powershell
& .\.venv\Scripts\python.exe -Im tox -e py314
```

Фактическая команда: `pytest --strict-markers --verbose --durations=10 telnetlib3/tests`. Дополнительные параметры применены штатно из `tox.ini`.

| Проверка | Результат |
|---|---|
| Исходный pytest | Прогон завершен полностью, код tox `0` |
| Результаты | Collected: 1686; passed: 1593; failed: 0; errors: 0; skipped: 94; warnings: 6 |
| Xfailed / Xpassed / Deselected | Не выведены |
| Продолжительность | pytest: 16,23 с; tox: 27,55 с, из них окружение `py314`: 18,00 с |
| Покрытие (`coverage.xml`) | Строки: 84,50%; ветви: 79,91% |
| Тесты прокси | Еще не написаны |
| Black / flake8 | Не запускались |
| Версии Python | Проверена 3.14.6 на Windows; прогона на Python 3.9–3.13 не было |
| Примеры документации | Еще не подготовлены |

- В JUnit XML 1687 записей: 1686 собранных тестов и один пропуск модуля `test_client_shell.py` на этапе сбора. Этот пропуск входит в 94.
- Известные причины пропусков: Unix PTY, `termios`/`fcntl`, обработчики сигналов и другие POSIX-возможности. `uvloop` на Windows не установлен; его интеграционный тест пропущен.
- `pytest-asyncio` предупредил, что `asyncio_default_fixture_loop_scope` не задан.
- После прогона `git diff --stat` и `git diff --cached --stat` пусты. Помимо пяти неотслеживаемых проектных Markdown-файлов, `git status --short` показывает `data/` (четыре JSON-файла в типовых каталогах fingerprinting: один в `client/`, три в `server/`) и `telnetlib3/tests/__pycache__/` (14 временных файлов pytest `.pyc.<число>`). Вероятный источник — тесты fingerprinting и переписывание `assert` в pytest соответственно. Содержимое JSON не просматривалось. Все 18 файлов не игнорируются: правило `*.pyc` не покрывает файлы с числовым суффиксом. Артефакты оставлены на месте.
- На шаге 00.9 ветка, HEAD и Git-статус сверены с baseline; рабочий diff и diff индекса пусты. При подготовке будущих коммитов использовать явный список добавляемых файлов, исключая тестовые артефакты.

## Этап 01 — архитектура (2026-12-10)

| Подэтап | Результат |
|---|---|
| 01.1 | Ветка и HEAD совпали с baseline; tracked diff и индекс пусты. |
| 01.2 | Аудит потоков: feed_data/read(n)/send_iac/drain; 269 целевых тестов passed (17,25 с), 10 сценариев в памяти. Первый сбор без xdist.plugin не прошел; повтор с плагином успешен. |
| 01.3 | Аудит протоколов: выбран кандидат B; 212 passed, 9 skipped, 5 warnings (4,44 с). |
| 01.4 | T01–T19: 19/19 PASS в трех последовательных прогонах на Windows/Python 3.14.6; 19 пар TCP-соединений, 38 callbacks на прогон. |
| 01.5 | Статическое ревью прототипа; R01–R07; D01 согласовано. |
| 01.6 | D02, D03, D09 согласованы. |
| 01.7 | D04–D06 и предварительное D07 согласованы; R08 принят. |
| 01.8 | CLI, упаковка, тесты, CI и документация согласованы; R09 принят. pip check в обоих окружениях успешен. |
| 01.9 | Обновленные документы перенесены в локальный репозиторий; заключительный аудит выполнен, технических блокеров для этапа 02 не обнаружено. |
| 01.9.1 | Актуализированы статусы, уточнено распределение R03 и R07 по этапам 02–04, явное включение статистического listener через `--stats-port` обозначено как предложение до согласования D08. |

Отчеты 01.2–01.8 получены от локального OpenCode; сетевой эксперимент не перезапускался в ChatGPT. Выборки 269 и 212 могут пересекаться; не суммировать как уникальные тесты. Полные списки аргументов адресных выборок не зафиксированы в отчетах. Прототип проверен статически; совместимость исполнения на 3.9 не подтверждена.

### Эксперимент 01.4

Временный файл вне Git: `%LOCALAPPDATA%\Temp\opencode\telnet_relay_01_4.py`. Сохранить для ревью. Команда из корня репозитория:

```powershell
& .\.tox\py314\Scripts\python.exe -B (Join-Path $env:LOCALAPPDATA 'Temp\opencode\telnet_relay_01_4.py')
```

T01 обычные данные; T02 negotiation; T03 SB; T04 FF FF; T05 256 значений; T06 чтение по байту; T07 двунаправленность; T08 нет локальных ответов; T09 MCCP; T10 первый 0x16; T11 backpressure; T12 хвост до FIN; T13 half-close в обеих ролях; T14 неполный IAC; T15 отмена read; T16 отмена drain; T17 TCP reset; T18 TRACE; T19 cleanup. Все PASS по отчету. T11: 8 388 608 байтов без потерь, 341 pause/resume, 128 входных пауз, обратный обмен при том же заблокированном drain. Измеренные максимумы reader 81920/43 Б, write 0/20480 Б — не гарантированные пределы. T17 реальный ConnectionResetError; T19 abort fallback не потребовался. Первый прогон выявил гонку в измерении паузы; критерий усилен, затем три успешных прогона. T18 использовал отдельный контрольный TRACE logger, глобальный TRACE штатной сессии еще проверить. Зеркальный успешный bulk-тест, повторная отмена, поздние callbacks, дедлайны и start/shutdown гонки остаются для production.

### Команды будущих проверок

```powershell
& .\.tox\py314\Scripts\python.exe -B -m pytest -o 'addopts=' -p no:cacheprovider --strict-markers --timeout=15 -q telnetlib3/tests/test_proxy.py
& .\.venv\Scripts\python.exe -Im tox -e py314
& .\.venv\Scripts\python.exe -B -m pip check
& .\.tox\py314\Scripts\python.exe -B -m pip check
# После согласованной подготовки окружений:
& .\.tox\black\Scripts\python.exe -B -m black --check --diff telnetlib3 bin
& .\.tox\flake8\Scripts\python.exe -B -m flake8 --exclude=tests telnetlib3 bin
& .\.tox\flake8_tests\Scripts\python.exe -B -m flake8 '--ignore=W504,F401,E501,F811,E402,E712,F841,W503,E203' telnetlib3/tests
& .\.venv\Scripts\python.exe -Im tox -e docs
```

Black, flake8, Sphinx отсутствуют; tox -e black изменяет файлы. Hatchling найден в .tox\.pkg; обычная сборка не выполнялась. На 06/09 собрать `python -m hatchling build -t wheel,sdist -d <temporary-dir>` из .tox\.pkg, проверить архивы, установить wheel в чистое окружение вне checkout, проверить pip check, модульный и console-script --help и коды выхода. Установки только с разрешения. Проверить Python 3.9 и всю CI-матрицу; tox может пропускать отсутствующие интерпретаторы.

## Этап 02 — TelnetProxy

- `telnetlib3/proxy.py`: один клиент — один upstream, две независимые байтовые помпы, штатный backpressure, передача хвоста и FIN в обеих ролях. D04: общий бюджет 5 с, затем `abort()` и до 1 с на подтверждение; `TimeoutError` не означает `CLOSED`, позднее подтверждение допустимо. D07: только внутренние счетчики успешно поставленных на локальную запись байтов.
- `telnetlib3/tests/test_proxy.py`: сохранены 57 принятых сценариев и добавлены 18. Реальные loopback-тесты покрывают двунаправленное байтовое равенство до EOF, IAC/MCCP, зеркальный backpressure со встречным обменом во время того же заблокированного drain и TCP reset. Управляемые сценарии покрывают FIN при блокировке, отмену, abort и поздние callbacks/транспорты.

Фактические команды на Windows 10 / Python 3.14.6:

```powershell
& .\.tox\py314\Scripts\python.exe -B -m pytest -o 'addopts=' -p no:cacheprovider --strict-markers --timeout=15 -q telnetlib3/tests/test_proxy.py
& .\.tox\py314\Scripts\python.exe -B -O -m pytest -o 'addopts=' -p no:cacheprovider --assert=rewrite --strict-markers --timeout=15 -q telnetlib3/tests/test_proxy.py
& .\.tox\py314\Scripts\python.exe -B -m pytest --strict-markers --verbose --durations=10 "--junit-xml=$xml" "--cov-report=xml:$cov" telnetlib3/tests
```

Для `-O` задан `TELNETLIB3_EXPECT_OPTIMIZED=1` и внутри теста проверен `sys.flags.optimize`. Для полного набора использованы штатные параметры `tox.ini`, `TERM=xterm-256color`, восемь xdist workers; JUnit и coverage сохранены в `%LOCALAPPDATA%\Temp\opencode\telnet-stage02-junit.xml` и `telnet-stage02-coverage.xml`.

| Проверка | Результат |
|---|---|
| Целевой набор, обычный режим | 75 passed, 0 failed, 0 skipped; код `0`. |
| Целевой набор, `-O` | 75 passed, 0 failed, 0 skipped; код `0`. |
| Полный набор с новым `test_proxy.py` | 1668 passed, 94 skipped, 0 failed, 0 errors; код `0`. |
| `ast.parse(..., feature_version=(3, 9))` | Оба файла прошли статическую проверку; код `0`. |
| Git / whitespace | `git diff --check`: код `0`. Для новых файлов `git diff --no-index --check -- /dev/null <файл>` не выдал whitespace-диагностик; код `1` означает отличие от пустого файла. Индекс пуст. |
| Black, flake8, Python 3.9 и Linux | Не запускались: локально нет инструментов и нужных сред. AST-проверка не заменяет запуск на Python 3.9. |

Предлагаемое сообщение коммита: `feat: implement byte-transparent Telnet proxy sessions`.

## Этапы 03–04 — ProxyServer, балансировка и failover

- `telnetlib3/proxy_server.py`: listener и жизненный цикл D04, синхронное резервирование/публикация, реестр, закрытие сессий, round-robin и random. Слот освобождается только после подтвержденного cleanup.
- `telnetlib3/proxy.py`: последовательные попытки, новый протокол на кандидата, неизменяемый порядок, внутренний общий бюджет 30 с и классификация D06. Прозрачный байтовый relay и публичный API сессии сохранены.
- `telnetlib3/tests/test_proxy.py`: 75 принятых сценариев и 44 новых. Реальные IPv4 loopback-соединения проверяют failover, изоляцию, лимит при half-close, байты/IAC и поздний `connection_made()` на Selector и Proactor. Управляемые сценарии проверяют ошибочные пути и подтверждение cleanup.

Фактические команды на Windows 10 / Python 3.14.6:

```powershell
$py = '.\.tox\py314\Scripts\python.exe'
& $py -B -m pytest -o 'addopts=' -p no:cacheprovider --strict-markers --timeout=15 -q telnetlib3/tests/test_proxy.py
& $py -B -O -m pytest -o 'addopts=' -p no:cacheprovider --assert=rewrite --strict-markers --timeout=15 -q telnetlib3/tests/test_proxy.py
& $py -B -m pytest -o 'addopts=' -p no:cacheprovider --strict-markers --timeout=15 -v -k late_real_accept_callback_on_shutdown telnetlib3/tests/test_proxy.py
& $py -B -m pytest --strict-markers --verbose --durations=10 "--junit-xml=$xml" "--cov-report=xml:$cov" telnetlib3/tests
```

Для `-O` задан `TELNETLIB3_EXPECT_OPTIMIZED=1` с проверкой `sys.flags.optimize` внутри теста. Полный набор запускался с `TERM=xterm-256color` и штатными параметрами `tox.ini`; отчеты `telnet-stage03-04-junit.xml` и `telnet-stage03-04-coverage.xml` находятся в `%LOCALAPPDATA%\Temp\opencode`.

| Проверка | Результат |
|---|---|
| Целевой набор, обычный режим | 119 passed, 0 skipped; код `0`. |
| Целевой набор, `-O` | 119 passed, 0 skipped; код `0`. |
| Поздний accept на Selector/Proactor | Оба варианта прошли; код `0`. |
| Полный набор | 1712 passed, 94 skipped, 0 failed, 0 errors; код `0`. |
| Статический синтаксис Python 3.9 и Git | Три Python-файла прошли `ast.parse(..., feature_version=(3, 9))`; `git diff --check` без замечаний, отдельно проверен новый файл. |
| Black, flake8, Python 3.9 и Linux | Не запускались: нет установленных инструментов и нужных сред. AST-проверка не заменяет запуск на Python 3.9. |

Предлагаемое сообщение коммита: `feat: add Telnet proxy server with balancing and failover`.

### Исправление R08 после внешнего ревью

Добавлен `test_proxy_server_shutdown_before_accepted_socket_factory` для реального TCP на Selector и Proactor. Прежняя проверка остановки после вызова factory сохранена. До исправления на Windows / Python 3.14.6 оба варианта подтвердили внешний отчет Linux / Python 3.13.5: listener остановлен, но есть `_pending=[None]`, принятый сокет не закрыт к моменту проверки, `Server._attach()` дает `AssertionError`, `wait_closed()` возвращает `TimeoutError`. Под `-O` проверка `_attach()` исчезала, но оба варианта падали из-за `TypeError` при отсоединении транспорта. Локального Linux и Python 3.9 нет.

После согласования D04 listener переведен на `loop.sock_accept()` и `loop.connect_accepted_socket()`. Сырой сокет закрывается при позднем accept или ошибке до создания транспорта. Shutdown ждет задачи приема и передачи, а для созданных транспортов — подтверждения `connection_lost()`. Тесты позднего приема проверяют фактическое закрытие сокета, завершение задач и `CLOSED`; добавлены обе проверки отмены незавершенного accept и проверка ошибки передачи.

| Проверка после исправления (Windows / Python 3.14.6) | Результат |
|---|---|
| Целевой набор, обычный режим и `-O` | По 124 passed, код `0`; под `-O` проверен `sys.flags.optimize`. |
| Selector / Proactor: поздние callbacks до и после factory, отмена незавершенного accept | 6 passed, 118 deselected, код `0`. |
| Полный набор | 1717 passed, 94 skipped, код `0`; отчеты `telnet-r08-fixed-junit.xml` и `telnet-r08-fixed-coverage.xml` в `%LOCALAPPDATA%\Temp\opencode`. |
| AST Python 3.9 и Git whitespace | Статическая проверка трех Python-файлов прошла, whitespace-диагностик нет. |

Независимая внешняя проверка R08 на Linux / Python 3.13.5 / Selector: 4 PASS. Полный набор на Linux и фактические прогоны на Python 3.9 не выполнялись.

## Этапы 05–06 — статистика и CLI

- `telnetlib3/proxy.py` учитывает исход каждой начатой попытки и момент подтвержденного закрытия. `telnetlib3/proxy_server.py` предоставляет `get_stats()` и необязательный `stats_interval` (по умолчанию выключен). Снимок содержит байты, текущие сессии и агрегаты завершенных, исходы/latency dial и отказы допуска.
- `telnetlib3/proxy_cli.py` и `[project.scripts]` в `pyproject.toml` добавляют CLI, опциональный read-only TCP-порт статистики и остановку обоих listener по сигналам. Аргументы и формат описаны в `ARCHITECTURE.md`.
- Проверки добавлены в `telnetlib3/tests/test_proxy.py` и `telnetlib3/tests/test_proxy_cli.py`. Прежний baseline: 124 целевых сценария; полный набор 1717 passed, 94 skipped.

| Проверка (Windows / Python 3.14.6) | Результат |
|---|---|
| `python -B -m pytest -o addopts= --timeout=15 -q telnetlib3/tests/test_proxy.py telnetlib3/tests/test_proxy_cli.py` и аналогичный прогон с `-O --assert=rewrite` | По 159 passed, код `0`; под `-O` проверен `sys.flags.optimize`. |
| Сигналы и shutdown | SIGINT/SIGTERM/SIGBREAK через `signal.raise_signal()` при запуске и после запуска; проверены закрытие listener, таймаут записи и очистка при ошибке bind. Отдельный smoke-процесс из установленного wheel: JSON/LF/EOF, SIGBREAK через `raise_signal`, код `0`, оба порта повторно привязаны. |
| Штатный набор `python -B -m pytest --strict-markers --durations=10 telnetlib3/tests` | 1752 passed, 94 skipped, код `0`; отчеты `junit.xml`, `coverage.xml` в `%LOCALAPPDATA%\Temp\opencode\telnet-0506`. |
| AST Python 3.9 и Git whitespace | Пять Python-файлов разобраны с `feature_version=(3, 9)`; whitespace-диагностик нет, включая новые файлы. |
| `python -m hatchling build`, установка wheel офлайн вне checkout | Проверено содержимое обычного wheel/sdist, включая `py.typed`, тесты и docs в sdist. Установленные модуль и `telnetlib3-proxy` вернули `0` для `--help` и `2` для неверного аргумента; `pip check` прошел. Использованы существующие runtime-зависимости из кэша. |

Независимые проверки при приемке: AST Python 3.9 — 5 PASS; `pyproject.toml` и entry point — PASS.

Сообщение коммита: `feat: add Telnet proxy statistics and CLI`.

## Этапы 07–09 — интеграция, документация и финальные проверки

- База: `94502725a413113c62d83ef08285f7762a184dcd`. Stats listener повторяет accept только после явно классифицированного обрыва/сброса принимаемого соединения; фатальный путь и R08 сохранены.
- Сквозной тест с процессом CLI и штатными Telnet endpoints проверяет round-robin, failover на резерв, обмен, snapshot и завершение обоих listener с активной сессией. Новая регрессия проверяет временный сбой accept, обмен во время паузы, возобновление статистики и остановку во время паузы; отдельный тест проверяет фатальный путь.
- Обновлены README, guidebook, две страницы API и D03. Матрица требований с доказательствами — в `ROADMAP.md`.

| Проверка (Windows / Python 3.14.6) | Результат |
|---|---|
| `python -B -m pytest -o addopts= --strict-markers --timeout=15 -q telnetlib3/tests/test_proxy.py telnetlib3/tests/test_proxy_cli.py`, затем с `-O --assert=rewrite` | По 163 passed, код `0`; под `-O` проверен `sys.flags.optimize`. |
| `python -B -m pytest --strict-markers --durations=10 telnetlib3/tests` | 1756 passed, 94 skipped, код `0`. |
| Внешний сигнал | `CTRL_BREAK_EVENT` из родительского процесса в отдельную группу CLI: код `0`, EOF активного клиента, оба порта повторно привязаны. |
| Документация | `sphinx -E -a -n -W -b html` — PASS из временной копии с разрешенными symlink `docs/intro.rst`, `docs/contributing.rst`; Windows checkout с `core.symlinks=false` хранит их как текстовые указатели. Пример API передал `b'hello'` и 5 байт в каждую сторону. Команды guidebook из установленного wheel: баннер upstream, JSON/LF/EOF, остановка proxy по внешнему CTRL_BREAK_EVENT, выход клиента по EOF. Ввод клавиатуры не эмулировался. |
| Стиль | `black --check telnetlib3/ bin/` (95 файлов), оба режима flake8 из `tox.ini`, Git whitespace — PASS; форматированы только файлы прокси и его тестов. |
| AST 3.9 | Пять Python-файлов разобраны с `feature_version=(3, 9)`; это статическая проверка. |
| D09 | `python -m hatchling build` — обычный wheel/sdist; проверены модули, `py.typed`, entry point, тесты и страницы документации в sdist. Wheel установлен вне checkout; импорты, `--help` (0), неверный аргумент (2) у модуля и entry point, `pip check` — PASS. |

Артефакты и `junit.xml`, `coverage.xml`, `regression.log`, `sphinx-resolved.log`: `%LOCALAPPDATA%\Temp\opencode\telnet-0709`. Инструменты установлены в изолированное окружение, runtime-зависимости проекта не менялись.

CI запускает tox для всей матрицы Ubuntu/Windows × 3.9–3.14. POSIX subprocess-тесты используют внешние SIGINT/SIGTERM; сценарий CTRL_BREAK_EVENT требует консоли Windows и иначе будет пропущен. Тестовый tox использует editable; проверка D09 с обычным wheel выполнена локально. Отдельный `black --check` в CI не настроен, локально он пройден.

Заключительное внешнее ревью 07–09 пройдено без блокирующих замечаний по изменениям и новым страницам API. Сообщение коммита: `feat: complete Telnet proxy integration and documentation`.

### 09.1 — исправление CI №1

- Архив `logs_132523444693.zip`, ревизия `fbd60a0c9bb4407718fcdaff659f0e167758ff71`: **7/12 PASS** в обязательной матрице. Упали Windows 3.9–3.12 и Ubuntu 3.12. Из восьми падений четыре — нулевая latency при отмене на Windows 3.9–3.12, еще четыре — два варианта stats accept на обеих ОС с Python 3.12 (`upstream.wait_closed()` не завершался).
- Тест разрешает нулевую длительность только для отмены; проверка положительной длительности таймаута сохранена. Отдельно проверены разность заданных показаний часов и однократная запись исхода. Тестовый echo закрывает writer после EOF и дожидается подтверждения, cleanup ожидает задачу обработчика. Таймауты и production-метрика не менялись.
- Архив подтвердил внешние SIGINT/SIGTERM на всех шести обязательных Ubuntu job и CTRL_BREAK_EVENT на всех шести Windows job, в том числе в job, где упали другие тесты. Строгий Sphinx в CI прошел. В CI №1 flake8, flake8_tests и codespell прошли; isort, docformatter, pydocstyle и pylint выявили замечания в proxy-файлах, исправленные в 09.1.

| Проверка после 09.1 | Результат |
|---|---|
| Исправленные сценарии, расчет latency и внешний Windows shutdown | По 6 passed на Windows / Python 3.9.25, 3.12.16 и 3.14.6. |
| Два целевых файла с `-o addopts= --strict-markers --timeout=15`, обычно и под `-O --assert=rewrite` | По 164 passed на Windows / Python 3.14.6. |
| Штатный набор `python -B -m pytest --strict-markers --durations=10 telnetlib3/tests` | 1757 passed, 94 skipped на Windows / Python 3.14.6. |
| Команды линтеров из `tox.ini`, Black и Git whitespace | isort, docformatter 1.7.7, pydocstyle, rst-lint, doc8, оба flake8, codespell, `black --check` и whitespace — PASS. Docformatter запускался на 3.13; doc8 — на временной LF-копии с разрешенными symlink. |
| `pylint telnetlib3 bin --ignore=tests`, 4.2.0 на Windows / Python 3.13.18 | Для трех proxy-модулей 10.00/10, код `0`. В полном наборе код `2`: те же 23 диагностики, что на исходной ревизии `07a3b3e`, включая `fingerprinting.py:293` I0021 (`useless-suppression`) и Windows no-member для POSIX-символов. `fingerprinting.py` не менялся; порог не снижен. |
| D09, Windows / Python 3.9.25 | PASS: `python -m hatchling build` собрал обычные wheel/sdist из исправленного дерева. Проверены модули, `py.typed`, entry point, тесты и страницы документации в sdist. В чистом `venv` вне checkout установлен wheel (подтверждено `direct_url.json`); `ProxyServer` и `TelnetProxy` импортированы из `site-packages`. Модуль и установленная команда вернули `0` для `--help` и `2` для неверного upstream. `pip check`: `No broken requirements found`. |

Исправления 09.1 приняты после внешнего статического ревью без блокирующих замечаний. Артефакты: `%LOCALAPPDATA%\Temp\opencode\telnet-091`, сборка D09 — подкаталог `d09-py39-a724685c`. Коммит: `3908b2e01242abe3349b016357f2e87ce083e624` — `fix: resolve cross-platform proxy tests and lint checks`.

### Итоговая приемка — CI №2

Архив внешнего ревью: `logs_132534952616.zip`. Проверена ревизия `3908b2e01242abe3349b016357f2e87ce083e624`. Обязательная матрица: **12/12 PASS**; все задания CI: **18/18 PASS**, 4 мин 46 сек.

| Python | Ubuntu (passed/skipped) | Windows (passed/skipped) |
|---|---:|---:|
| 3.9 | 1950/7 | 1751/97 |
| 3.10 | 1950/7 | 1751/97 |
| 3.11 | 1953/7 | 1756/95 |
| 3.12 | 1954/6 | 1757/94 |
| 3.13 | 1954/6 | 1757/94 |
| 3.14 | 1954/6 | 1757/94 |

- Ubuntu 3.9 и 3.10: по 2 xfailed и 1 xpassed; Windows 3.9 и 3.10: по 3 xpassed. Все они относятся к штатным тестам `test_tls.py`. Неожиданных падений pytest нет.
- Ubuntu 3.14 asyncio-debug и Ubuntu 3.15 optional: по 1954 passed, 6 skipped.
- Внешние сигналы: POSIX SIGINT — 8/8 PASS, POSIX SIGTERM — 8/8 PASS, Windows CTRL_BREAK_EVENT — 6/6 PASS.
- Штатные линтеры — PASS; Pylint 4.2.0 — 10.00/10, codespell — 0 замечаний, docformatter 1.7.7 — PASS. Sphinx — PASS.
- Coverage объединил 13 файлов; сформированы HTML, XML и Job Summary. Загрузка в Codecov отклонена HTTP 400 из-за отсутствия токена в форке; результат неблокирующий. Содержимого Job Summary в архиве нет, поэтому процент покрытия здесь не указан.
- Локально добавлено 164 тестовых сценария: исходные 1593 passed, итоговые 1757 passed / 94 skipped; целевые — по 164 passed обычно и под `-O`. D09 пройден при установке обычного wheel вне checkout на Windows / Python 3.9.25.

## Известные ограничения

- D01: байтовая прозрачность не охватывает границы TCP-пакетов, out-of-band urgent data и TLS-терминацию.
- D06: failover возможен только до TCP-успеха, в общем бюджете 30 с и при распознанной ошибке; неклассифицируемый смешанный `OSError` на штатных циклах Python 3.9–3.11 прекращает перебор.
- D08: статистический порт включается явно, по умолчанию слушает loopback и не предоставляет авторизацию или шифрование. Остальные согласованные контракты D01–D09 — в `ARCHITECTURE.md`.

## Закрытие проекта

Все этапы 00–09 приняты. Матрица `ROADMAP.md` закрыта, блокирующих проверок нет. Заключительный коммит: `docs: finalize Telnet proxy acceptance and CI verification`.

## Краткий журнал этапов

| Этап | Статус | Commit / проверки |
|---|---|---|
| 00 | Успешно завершен 2026-12-10; D00 согласовано | `07a3b3ea0ea35fe515c126fd6654abab7ece8efd`; tox `py314`: 1593 passed, 94 skipped, код `0` |
| 01 | Завершен и утвержден пользователем 2026-12-10; 01.1–01.9 завершены, исправления 01.9.1 выполнены | T01–T19: 3 × 19 PASS; архитектурный коммит разрешен |
| 02 | Завершен и принят после внешнего ревью | 75 passed в обычном режиме и под `-O`; штатный набор 1668 passed / 94 skipped |
| 03 | Завершен и принят после внешнего ревью | R08: Windows Selector/Proactor — 6 passed, внешний Linux Selector — 4 PASS; полный набор 1717 passed / 94 skipped |
| 04 | Завершен и принят после внешнего ревью | D06 уточнен; 124 passed в обычном режиме и под `-O` |
| 05 | Завершен и принят после внешнего ревью | D07; 159 целевых тестов в обоих режимах; независимый AST 3.9 — 5 PASS |
| 06 | Завершен и принят после внешнего ревью | D08; полный набор 1752 passed / 94 skipped; независимая проверка `pyproject.toml` и entry point — PASS |
| 07 | Принят после внешнего ревью | 163 целевых в обоих режимах, внешний CTRL_BREAK_EVENT — PASS |
| 08 | Принят после внешнего ревью | Примеры CLI/API и строгий Sphinx — PASS |
| 09 | Завершен и принят | CI №2: 12/12 обязательных и 18/18 всего; D09 на Windows 3.9.25 — PASS |
| 09.1 | Исправления приняты после внешнего статического ревью | CI №1: 7/12 PASS; CI №2 на исправленной ревизии: 12/12 PASS; локально: по 164 целевых, 1757 passed / 94 skipped |

При каждом обновлении фиксировать текущий этап, HEAD, изменения файлов/API, команды и результаты тестов, открытые проблемы, следующий шаг и предложенное сообщение коммита. Не хранить полные логи; при необходимости указывать путь к ним.
