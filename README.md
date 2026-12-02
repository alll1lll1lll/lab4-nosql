# Лабораторная работа №4 (NoSQL): графовая проекция в JanusGraph

**Вариант 123.** Продолжение лабораторных №1 (Redis), №2 (MongoDB) и №3 (Cassandra): бронирование
аудиторий. Всё, что было раньше, работает как прежде: CRUD, корзина, кеш, журнал событий в Cassandra,
эксперименты lab3. Новое — **производная графовая проекция** данных MongoDB в JanusGraph. Хранилище
графа — тот же кластер Cassandra из lab3.

| Параметр варианта | Как сделано |
|---|---|
| сценарий | наследование прав доступа: человек → организация → родительские организации → корпус → помещение |
| обход | соседи на глубине 1 и 2: `GET /api/graph/neighbors/{uid}?depth=1\|2` |
| алгоритм | связные компоненты: `ConnectedComponentVertexProgram` на `FulgoraGraphComputer` (OLAP) |
| синхронизация | сверка проекции с исходным хранилищем: по событиям (частичная) + полная по расписанию и по запросу |
| эксперимент | глубокий обход разреженного графа (100 000 вершин, средняя степень 2,1): задержка и число вершин и рёбер |

Предыдущий отчёт (lab3, Cassandra) лежит в [`docs/README_lab3.md`](docs/README_lab3.md). Бот — в
соседней папке `lab4-nosql-tg`, его новые команды описаны в п. 9.

---

## 1. Запуск

```bash
docker compose up -d --wait          # Redis, MongoDB, 3 узла Cassandra, Elasticsearch, JanusGraph
bash scripts/run-app.sh              # сборка и запуск бэкенда на :8080
curl -X POST -H 'Person-Id: 100000' 'localhost:8080/api/admin/demo-data?count=20000'
python scripts/smoke_test.py         # CRUD и журнал Cassandra (лабы 1–3)
python scripts/check_graph.py        # сверка, индексы, поиск, обходы, права, GraphComputer (lab4)
bash scripts/exp_graph_deep.sh       # эксперимент с глубоким обходом
```

| Контейнер | Назначение |
|---|---|
| `lab4-redis`, `lab4-mongo` | как в lab1–2 (MongoDB — источник истины) |
| `lab4-cassandra-1..3` | кластер lab3: журнал событий (keyspace `booking_events`) и хранилище графа (keyspace `janusgraph`) |
| `lab4-janusgraph` | JanusGraph Server 1.1.0 (TinkerPop 3.7.3), Gremlin на порту 8183 хоста |
| `lab4-janusgraph-proxy` | socat: публикует Gremlin как обычный порт `8182` |
| `lab4-elasticsearch` | Elasticsearch 8.15.3, backend mixed-индекса `byText`, порт `9200` |

Контейнеры и подсеть переименованы (`lab4-*`, 172.31.0.0/24), чтобы не конфликтовать с остановленными
контейнерами lab3.

**Почему JanusGraph в `network_mode: host`.** Узлы Cassandra объявляют клиентам адрес
`127.0.0.1:9042/9043/9044` (`broadcast_rpc_address`, см. lab3). Драйвер JanusGraph, как и приложение,
должен видеть узлы по этим адресам, а из bridge-сети `127.0.0.1` — это сам контейнер. В WSL у
host-контейнера порт не пробрасывается в Windows по `localhost`, поэтому добавлен прокси: socat в
bridge-сети слушает опубликованный `8182` и пересылает на шлюз сети `172.31.0.1:8183`, то есть на
JanusGraph.

## 2. Модель графа

Граф — **производная копия** MongoDB. Ни одна запись не делается в граф «первичной»: всё вычисляется
из документов `persons`, `organizations`, `rooms`, `bookings`.

```
person ──member_of──▶ organization ──part_of──▶ organization (родитель)
                          │
                          └──can_access──▶ building ──contains──▶ room
                          └──can_access──▶ room
person ──booked──▶ room
```

| Вершина | Откуда | Свойства |
|---|---|---|
| `person` | `persons` | `uid`, `name`, `role` |
| `organization` | `organizations` | `uid`, `name`, `type`, `active` |
| `building` | выводится из помещений: префикс id (`K49-1312` → `K49`) | `uid`, `name` |
| `room` | `rooms` | `uid`, `name`, `roomType`, `capacity`, `teacherOnly`, `floor` |

| Ребро (направленное) | Кратность | Откуда | Свойства |
|---|---|---|---|
| `member_of` person→organization | SIMPLE | `persons.memberships[]` | `role` (MEMBER/LEAD), `since` |
| `part_of` organization→organization | MANY2ONE (один родитель) | `organizations.parentId` | `parentType` |
| `can_access` organization→building\|room | SIMPLE | `organizations.grants[]` | `level` (BOOK/MANAGE), `grantedBy` |
| `contains` building→room | ONE2MANY (у помещения один корпус) | `rooms` | `floor` |
| `booked` person→room | MULTI | `bookings` | `status`, `eventDate`, `organizationId` |

**Стабильные идентификаторы.** У каждой вершины есть `uid = <тип>:<id в MongoDB>` (`person:100000`,
`room:K49-1312`). У каждого ребра есть `eid`, который вычисляется из исходного документа:
`member_of:200000:pikt`, `can_access:pikt:building:K49`, `booked:<id заявки>`. Внутренние id JanusGraph
нигде наружу не выходят. Сверка идёт по ключу, повторная запись идемпотентна.

**Новые данные в MongoDB** (для сценария): у организаций есть `parentId` и `grants`, у людей есть
`memberships`. Иерархия в seed такая. Университет `itmo` (право на корпус GR) — родитель `pikt` (K49),
`fitip` (L9) и `student-council` (MANAGE на K49-1312). Совет — родитель `robotics-club` (G12).
`t-bank` без родителя (право на B14-358-1), это отдельный «остров». Демо-пользователи
(`/api/admin/demo-data`) детерминированно распределены по организациям, 5 % — без членства.
Новые эндпоинты:

| Метод | Путь | Что делает |
|---|---|---|
| PUT | `/api/organizations/{id}/parent` | сменить родителя (проверка цикла) |
| POST / DELETE | `/api/organizations/{id}/grants[/{type}/{target}]` | выдать или отозвать право |
| GET / POST / DELETE | `/api/organizations/{id}/members[/{personId}]` | члены организации |

### Схема и индексы

На сервере `schema.default = none`: неизвестная метка или свойство — ошибка, а не молчаливое создание
типа. Схема создаётся приложением при первом подключении (`GraphSchema.CREATE`, одна
management-транзакция). Когда ключи новые, индексы сразу ENABLED. При добавлении `byText` к
существующим данным приложение ждёт регистрации, выполняет REINDEX и проверяет ENABLED у всех
полей. Повторный запуск продолжает незавершённую миграцию. Живые экземпляры графа принудительно
не закрываются. Неуспешная регистрация или переиндексация не считается успешным подключением.

| Индекс | Тип | Ключи | Зачем |
|---|---|---|---|
| `byUid` | composite, **unique** | `uid` | точечный поиск любой вершины и сверка |
| `byKind` | composite | `kind` | полная сверка читает вершины предметной области без скана всего графа |
| `personsByRole` | composite, только `person` | `role` | выборка людей по роли |
| `edgesByEid` | composite (рёбра) | `eid` | поиск и идемпотентная перезапись ребра |
| `expNodesByNo` | composite, только `exp_node` | `expRun`, `expNo` | старт обхода в эксперименте и удаление прогона |
| `bookedByDate` | vertex-centric | `booked` по `eventDate` desc | заявки вершины в порядке даты без сортировки |
| `byText` | mixed, Elasticsearch (`search`) | `name`: TEXT; `roomType`: STRING; `capacity`: Integer | полнотекст, точный тип и диапазон вместимости |

`GET /api/graph/schema` возвращает статусы индексов, метки, кратности, параметры хранилища и число
вершин и рёбер по типам.

Проверено: все три поля `byText` — ENABLED. `GET /api/graph/search` принимает
`text`, `label`, `roomType`, `minCapacity`, `limit`; нужен хотя бы один поисковый фильтр.
`textContains` ищет целое слово, а не произвольную подстроку: `text=Энтерпрайз` находит
`room:K49-1216`. Результаты поиска по вместимости и типу сверены с `/api/rooms`:
`capacity >= 100` — 6 помещений, `roomType=COWORKING` — 23. Elasticsearch обновляет поисковую
видимость с небольшой задержкой после коммита (near-real-time); уникальность обеспечивает `byUid`,
а не mixed-индекс.

## 3. Хранилище и согласованность

```
storage.backend = cql, keyspace janusgraph
replication = NetworkTopologyStrategy {dc1: 3}
storage.cql.read-consistency-level  = LOCAL_QUORUM
storage.cql.write-consistency-level = LOCAL_QUORUM
```

Почему так:

- **RF = 3, QUORUM на чтение и запись: R + W = 2 + 2 > 3.** Любое чтение пересекается с последней
  успешной записью хотя бы на одной реплике. Граф, записанный синхронизацией, сразу виден обходам
  (read-your-writes), даже если запись и чтение попали на разные узлы.
- **Для уникального индекса `byUid` явно задан `ConsistencyModifier.LOCK`**:
  lock → повторная проверка уникальности → запись. Одного `unique()` и LOCAL_QUORUM недостаточно
  для защиты от двух транзакций, одновременно создающих один `uid`. Блокировка задаётся при
  создании схемы и миграцией существующего индекса при подключении приложения; REINDEX для этого
  не нужен. `/api/graph/schema` возвращает для `byUid` поле `consistency: "LOCK"`.
  Схема (management) тоже хранится в Cassandra, поэтому для её чтения важен согласованный уровень.
- **Отказоустойчивость.** QUORUM переживает потерю одного узла из трёх (проверено в lab3:
  `exp_quorum_loss.sh`). `ALL` сделал бы граф недоступным при любом выключенном узле.
- **`LOCAL_`** — без межДЦ-задержек, если появится второй ДЦ. Сейчас ДЦ один, это то же, что QUORUM.
- Цена: каждая запись ждёт 2 реплики. Видно по скорости генерации в эксперименте (~2 600 элементов/с
  пакетами по 10 000 в одной транзакции).

**Между MongoDB и графом согласованность итоговая (eventual).** Общей транзакции нет: после коммита в
MongoDB граф догоняет за `sync-interval` (3 с). Всё, что может разойтись (сбой между коммитом и
записью в граф, недоступность JanusGraph, массовая загрузка в обход сервисов), исправляет сверка
(п. 4). Обходы прав доступа поэтому информационные: решение о бронировании по-прежнему принимает
MongoDB (lab2).

**Проверка LOCK.** Бэкенд запущен на новом порту `18081`.
Существующий `byUid` мигрирован в LOCK без пересоздания данных, статус ENABLED.
Изолированный тест на Cassandra открывает две транзакции, которые обе видят отсутствие одного uid
и пытаются его создать: второй коммит отклонён с `PermanentLockingException`, остаётся одна вершина.
Пройдены 8 тестов без пропусков, smoke CRUD/Cassandra и проверка графового API (поиск, profile,
соседи, права, сверка, GraphComputer). Протоколы и схема:
[`results/graph_lock_verification_2026-12-02`](results/graph_lock_verification_2026-12-02).
Воспроизведение: `python scripts/check_graph.py --base http://localhost:18081`.

## 4. Синхронизация: сверка проекции с исходным хранилищем

```
сервис ──коммит MongoDB──▶ EventRecorder ──afterCommit──▶ DomainChangeEvent
                                                     │
              GraphSyncService: «грязные» uid вершин / id заявок
                                                     │ каждые 3 с
              GraphReconciler.scope(uids) / bookings(ids) ──▶ JanusGraph
   полная: при подключении, каждые 10 мин, после demo-data, POST /api/graph/sync/reconcile
```

Сверка (`GraphReconciler`):

1. **Эталон.** `ProjectionBuilder` строит ожидаемый граф из MongoDB. При частичной сверке заявки читаются
   только для затронутых людей и помещений. Ссылки на несуществующие объекты (членство в удалённой
   организации, заявка удалённого человека) в граф не попадают и попадают в отчёт как «висячие».
2. **Факт.** Groovy-скрипт на сервере читает вершины (через `byKind` или по `uid`) и рёбра
   (`outE` из них или по `eid`) и проецирует их в `Map` из строк и чисел.
3. **Diff** по стабильным ключам, категории расхождений:

| Категория | Что значит | Исправление |
|---|---|---|
| `missing*` | есть в MongoDB, нет в графе (потеряно событие) | создать |
| `changed*` | другие свойства или концы ребра (пропущено обновление) | перезаписать |
| `extra*` | есть в графе, нет в MongoDB (пропущено удаление) | удалить |
| `duplicate*` | несколько элементов с одним ключом | удалить все и записать заново |
| `orphan*` | элемент без `uid`/`eid` (записан в обход синхронизации) | удалить |
| `labelMismatch` | тип вершины не тот | удалить и создать заново |

4. **Применение** в порядке: удалить рёбра → удалить вершины → upsert вершин → upsert рёбер. Пакеты
   по 2 000, одна транзакция на пакет. Upsert вершины ищет её по `uid`. Upsert ребра сначала удаляет
   копии с тем же `eid`. Поэтому повтор после сбоя на середине безопасен.

Режимы: `FULL` (через индекс `byKind`, без скана хранилища), `FULL_SCAN` (`?scan=true`, скан по меткам:
находит и элементы без `kind`, записанные совсем в обход приложения), `SCOPE` (вершины из событий и все их
рёбра), `BOOKINGS` (рёбра `booked` по id заявок). `dryRun=true` только считает расхождения. После
неудачной полной сверки следующая попытка — не раньше чем через минуту, чтобы не перегружать сервер.

### Проверка

```bash
api POST '/api/graph/sync/simulate-drift?dropEdges=20'   # испортить граф в обход синхронизации
api POST '/api/graph/sync/reconcile?dryRun=true'         # что найдено
api POST '/api/graph/sync/reconcile'                     # исправить
api GET  '/api/graph/sync/status'                        # очередь, счётчики, последние отчёты
```

| Шаг | Результат |
|---|---|
| simulate-drift | удалено 20 `booked`, продублировано 3, у `room:L9-1121` capacity = 9999, лишний `person:ghost-…`, ребро без `eid` |
| dry-run | `missingEdges 20, duplicateEdges 3, orphanEdges 1, changedVertices 1, extraVertices 1` |
| reconcile | `droppedEdges 7, droppedVertices 1, upsertedVertices 1, upsertedEdges 23`, чтение 2,1 с, запись 0,7 с |
| dry-run ещё раз | `consistent: true` |

Частичная синхронизация по событиям:

| Действие через API | Через ~3 с в графе |
|---|---|
| `POST /organizations/t-bank/members {personId: 200008}` | `SCOPE {missingEdges: 1}`, чтение 335 мс + запись 208 мс; `/graph/access/200008` сразу показывает B14-358-1 |
| `PUT /bookings/{id}/submit` + `DELETE /bookings/{id2}` | `BOOKINGS {changedEdges: 1 [status], extraEdges: 1}` |
| `POST /admin/demo-data?count=20000` (вставка в обход сервисов) | полная сверка: `missingVertices 500, missingEdges 20 528` |

## 5. Обходы (Gremlin, OLTP)

Обходы пишутся на Gremlin в Java и уходят на сервер как bytecode (`GraphQueryService`). Скрипты нужны
только там, где удобнее работать на сервере: схема, пакетная запись, OLAP, profile.

### Соседи на глубине 1 и 2

`GET /api/graph/neighbors/{uid}?depth=1|2&direction=out|in|both&edgeLabels=…&limit=50`

Обход по уровням, как BFS. Каждый уровень — один запрос:

```java
g.V().has("uid", within(frontier)).toE(dir, labels)
 .project("label","eid","out","in").by(label()).by(values("eid")).by(outV().values("uid")).by(inV().values("uid"))
```

Вершина учитывается на минимальной глубине. Для каждой показано ребро, по которому до неё дошли.

| Запрос | Глубина 1 | Глубина 2 |
|---|---|---|
| `person:100000` (админ) | `organization:itmo` | 3 организации + `building:GR` |
| `organization:pikt`, рёбра part_of, can_access, contains | itmo, K49 | 2 организации, 1 корпус, 53 помещения |
| `person:200000` (profile ниже) | 33 вершины (41 ребро) | 507 вершин (7 374 ребра) |

### Наследование прав

`GET /api/graph/access/{personId}` (свои права — любому, чужие — администратору) и
`GET /api/graph/access/{personId}/rooms/{roomId}`.

```java
g.V().has("uid", personUid)
 .out("member_of").as("member")
 .emit().repeat(__.out("part_of").simplePath()).as("holder")     // организация и все её предки
 .outE("can_access").as("grant").inV().as("target")
 .union(__.hasLabel("room"), __.out("contains"))                  // помещение или помещения корпуса
 .project("room","name","teacherOnly","member","holder","level","target") ...
```

Для каждого помещения возвращаются все цепочки и лучший уровень (MANAGE > BOOK, затем кратчайшая
цепочка). Применяется правило lab2: `teacherOnly` студенту недоступно, администратору доступно всё.
Пример для `200000` (TEACHER, члены pikt и student-council): достижимо 59 помещений.

```
person:200000 -member_of-> organization:student-council -part_of-> organization:itmo
              -can_access(BOOK)-> building:GR -contains-> room:GR-327-1     (унаследовано от родителя)
```

## 6. Алгоритм: связные компоненты (GraphComputer)

`GET /api/graph/components?edges=access|all&top=10`

```groovy
def program = ConnectedComponentVertexProgram.build().edges(__.bothE(el).asAdmin()).property('component').create(graph)
def result  = graph.compute().vertices(__.hasLabel(within(labels))).edges(__.bothE(el)).program(program).submit().get()
result.graph().traversal().V().hasLabel(within(labels)).project('uid','label','component')...
```

- OLAP на встроенном `FulgoraGraphComputer`: вершины обрабатываются параллельно, значения компонент
  пересылаются сообщениями до сходимости.
- `vertices()`/`edges()` ограничивают подграф: без вершин эксперимента, только выбранные типы рёбер.
- Компоненты слабые: направление игнорируется.
- Программа запускается через `graph.compute()`, а не через `g.withComputer().connectedComponent()`.
  При `schema.default = none` каждое вычисляемое свойство должно быть ключом схемы. Поэтому в схему
  добавлены ключи `component` и `gremlin.traversalVertexProgram.haltedTraversers`.

| Рёбра | Вершин | Компонент | Одиночных | Крупнейшие | Время |
|---|---|---|---|---|---|
| `access` (member_of, part_of, can_access, contains) | 624 | 27 | 25 | itmo-дерево: 570 (5 орг., 4 корпуса, 110 помещений, 451 чел.); `t-bank`: 29 (1 орг., B14, 2 пом., 25 чел.) | 43 с |
| `all` (+ booked) | 624 | 1 | 0 | заявки связывают всех | 28 с |

Интерпретация: `t-bank` не входит в иерархию университета, это отдельный «остров прав». 25 одиночных
вершин — люди без членства (5 % демо-пользователей): у них нет прав ни на одно помещение. Заявки
склеивают всё в одну компоненту, поэтому для анализа прав берутся только рёбра структуры. 30–40 с —
цена OLAP. Fulgora читает весь граф из Cassandra, включая вершины, которые потом отфильтровываются.

## 7. Индексы и `profile()`

`GET /api/graph/profile?uid=…&name=…&eid=…&role=TEACHER&fromDate=…` выполняет фиксированный набор
обходов с `.profile()`. В ответе — шаги, длительности и аннотации JanusGraph (`condition`, `index`,
`query`). `GET /api/graph/profile/{kind}?arg=…` — один обход.

| Обход | Что показал profile | Время |
|---|---|---|
| `g.V().has('uid','person:200000')` | `GraphCentricQuery`, `index=byUid`, `multiKSQ[1]{KeySliceQuery…}` — одно чтение строки индекса | 13 мс |
| `g.V().has('name','Демо Пользователь')` | без индекса: `Query requires iterating over all vertices`, полный скан | >120 с (таймаут клиента) при 100k вершин эксперимента в графе |
| `g.V().hasLabel('person').has('role','TEACHER').count()` | `index=personsByRole`, 50 элементов | 32 мс |
| `g.V().has('uid',…).both().dedup().count()` | индекс → `JanusGraphVertexStep(BOTH)`: 41 ребро → 33 вершины | 72 мс |
| `… .both().both().dedup().count()` | второй уровень: 41 вершина → **7 374 ребра** → 507 вершин; 78 % времени — второй `VertexStep` | 318 мс |
| `g.V().has('exp_node','expRun',r).has('expNo',0)` | `index=expNodesByNo` (оба ключа, `isFitted=true`) | 3 мс |

### Проверка mixed-индекса

Отдельный прогон на Windows / Docker Desktop, JDK 21, JanusGraph 1.1.0, Elasticsearch 8.15.3,
Cassandra 5.0 (3 реплики, LOCAL_QUORUM). Снимок: **627 вершин, 20 653 ребра**, включая 20 002
бронирования; вершин эксперимента `exp_node` нет. Это одиночные замеры `profile()`, не медианы.
Запрос сравнения: `/api/graph/profile?uid=room:K49-1216&name=Энтерпрайз%201216&eid=contains:K49:K49-1216`.

| Обход | План | profile, мс |
|---|---|---:|
| `uid = room:K49-1216` | composite `byUid` | 5,212 |
| `name = 'Энтерпрайз 1216'` | `fullscan=true`: TEXT mapping не поддерживает равенство | 53,737 |
| `name textContains('Энтерпрайз')` | mixed `byText` | 13,140 |
| `room.capacity >= 100` | mixed `byText`, 6 результатов | 21,455 |
| `room.floor >= 3` | `fullscan=true`, поле не индексировано | 51,030 |

Полнотекстовый запрос в этом прогоне быстрее полного скана по равенству примерно в 4,1 раза.
Семантика запросов различается: TEXT индексирует токены, поэтому наличие `byText` не ускоряет
`has('name', exactName)`. Для точного поиска по имени нужен отдельный STRING/TEXTSTRING mapping.
На большом графе полный скан дополнительно читает вершины эксперимента; прежний таймаут в таблице
выше получен именно на таком графе, а не в этом прогоне.

Исходные ответы: [`profile_compare.json`](results/graph_verification/profile_compare.json),
[`schema.json`](results/graph_verification/schema.json),
[`search_capacity.json`](results/graph_verification/search_capacity.json).
Вся проверка: `python scripts/check_graph.py`; протоколы —
[`results/graph_verification`](results/graph_verification).
Миграция поверх существующих данных и продолжение уже созданного индекса проверяются отдельным
интеграционным тестом на изолированных графах (данные приложения не меняются):

```powershell
$env:GRAPH_INTEGRATION_HOST='localhost'
.\gradlew.bat test --rerun --tests '*GraphSchemaIntegrationTest'
```

Порядок регистрации и REINDEX соответствует
[жизненному циклу индексов JanusGraph](https://docs.janusgraph.org/v1.1/schema/index-management/index-lifecycle/).

Выводы:

- **Точечный поиск по индексу** не зависит от размера графа. Поиск по `name` без индекса читает
  все вершины хранилища, в том числе 100 000 вершин эксперимента.
- **Composite-индекс работает только на равенство по всем ключам.** Для `expNodesByNo` нужны и `expRun`,
  и `expNo`. Полнотекст и диапазон вместимости обслуживает mixed-индекс `byText` в Elasticsearch.
- **`indexOnly(person)`** у `personsByRole`: в индекс попадают только люди, и запрос обязан содержать
  метку `person`.
- **Стоимость обхода определяется числом рёбер, а не вершин.** На глубине 2 у человека 41 сосед, но
  через помещения это 7 374 ребра (все заявки на эти помещения), а уникальных вершин — 507.
  JanusGraph автоматически вставляет `JanusGraphMultiQueryStep` и `NoOpBarrierVertexOnlyStep(2500)`
  (`query.batch = true`): смежность фронта читается одним мультизапросом, а не по одной вершине.

## 8. Эксперимент: глубокий обход разреженного графа

`bash scripts/exp_graph_deep.sh` (параметры `NODES`, `WINDOW`, `EXTRA`, `DEPTHS`, `REPEATS`).

**Граф.**
- 100 000 вершин `exp_node`, 105 013 рёбер `exp_link`, средняя степень 2,1.
- У вершины `i` одно входящее ребро от случайной вершины из окна `[i−50, i−1]` (дерево, граф связный).
- С вероятностью 5 % добавляется ещё одно — появляются альтернативные пути.
- Генерация: пакетами по 10 000 вершин в одной транзакции, 78 с (2 619 элементов/с при `LOCAL_QUORUM`).

**Обход** от вершины 0 по исходящим рёбрам на глубину `d`:

```groovy
g.V().has('exp_node','expRun',run).has('expNo',0)
 .repeat(out('exp_link').dedup().barrier()).emit().times(d).count()
```

`barrier()` заставляет обрабатывать уровень целиком (BFS), `dedup()` не пускает в вершину дважды. Для
каждой глубины — 5 замеров (медиана, p95, минимум) и отдельный прогон с `profile()`: число рёбер
считается по шагу `JanusGraphVertexStep(OUT)`.

| Глубина | Вершин достигнуто | Рёбер пройдено | Отсечено dedup | Медиана, мс | p95, мс | Мин, мс | profile, мс |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 5 | 5 | 0 | 31,9 | 37,5 | 22,7 | 15,1 |
| 2 | 14 | 14 | 0 | 25,1 | 87,6 | 19,1 | 16,1 |
| 4 | 44 | 45 | 1 | 23,0 | 69,2 | 19,0 | 10,5 |
| 8 | 129 | 135 | 6 | 20,4 | 116,9 | 17,6 | 13,9 |
| 16 | 261 | 274 | 13 | 28,9 | 224,6 | 20,4 | 15,4 |
| 32 | 689 | 723 | 34 | 42,0 | 423,4 | 29,3 | 33,5 |
| 64 | 1 575 | 1 657 | 82 | 181,4 | 1 733,9 | 93,2 | 192,6 |
| 128 | 3 243 | 3 401 | 158 | 139,2 | 1 782,2 | 101,0 | 194,9 |
| 256 | 6 832 | 7 143 | 311 | 269,4 | 4 991,2 | 218,1 | 281,4 |
| 512 | 13 902 | 14 554 | 652 | 360,0 | 6 977,3 | 290,2 | 655,3 |

Выводы:

- **Число вершин растёт линейно по глубине** (≈ 27 на уровень). Из-за окна вершина `i` достижима не
  раньше чем на глубине `i/50`, поэтому фронт — «полоса» шириной в окно, а не экспонента. Это и
  есть разреженный граф: средняя степень 2,1, без «хабов».
- **Задержка до глубины ~32 почти постоянна (20–40 мс).** Её определяют накладные расходы: round-trip
  клиент → Gremlin Server → Cassandra, поиск стартовой вершины по индексу. Дальше она растёт
  примерно пропорционально числу прочитанных рёбер (~25 мкс на ребро на глубине 512). Каждый уровень —
  отдельный мультизапрос смежности фронта к Cassandra с кворумным чтением.
- **Рёбер ≈ вершин × 1,05.** 5 % рёбер ведут в уже посещённую вершину и отсекаются `dedup()`. Без
  `dedup()` число путей росло бы, и обход повторял бы работу.
- **p95 намного выше медианы на больших глубинах.** Первые замеры идут на холодном кеше узлов
  Cassandra (чтения с диска, страницы ключей), а на JVM сервера влияют GC-паузы. Минимум близок к
  медиане. Для устойчивых цифр нужно больше повторов.
- Сравнение с MongoDB: тот же обход через `$graphLookup` выполнялся бы в одном запросе. Но
  `restrictSearchWithMatch`/`maxDepth` не дают управлять барьерами по уровням, а результат
  (14 000 документов) ограничен 100 МБ памяти стадии. В графовой БД смежность хранится рядом с вершиной
  (строка вершины в `edgestore`), и каждый шаг — чтение диапазона одной партиции.

Удаление графа эксперимента (`DELETE /api/graph/experiment`) идёт по индексу `expNodesByNo` порциями
по 2 000 номеров. Это заметно дольше генерации: удаление вершины читает её смежность и пишет tombstone
на обоих концах каждого ребра.

## 9. Telegram-бот (`lab4-nosql-tg`)

| Команда | Кто | Что показывает |
|---|---|---|
| `/access [помещение]` | любой | свои доступные помещения с цепочками наследования или проверку одного помещения |
| `/neighbors <uid> [1\|2]` | любой | соседей вершины на глубине 1 и 2 (`person:…`, `organization:pikt`, `room:K49-1312`) |
| `/whocan <ИСУ> [помещение]` | админ | права другого пользователя |
| `/components [access\|all]` | админ | связные компоненты (GraphComputer) |
| `/graphsync [check\|fix\|status]` | админ | dry-run сверки, исправление, состояние синхронизации |

Если JanusGraph недоступен, бэкенд отвечает 503, бот показывает «функция недоступна». Остальные
команды работают.

## 10. Что добавлено относительно lab3

| Файл | Что |
|---|---|
| `graph/GraphConnector` | подключение по Gremlin (GraphBinary), переподключение, скрипты и bytecode |
| `graph/GraphSchema` | схема, индексы, миграции, описание схемы |
| `graph/projection/*` | модель графа (`GraphModel`) и построение эталона из MongoDB (`ProjectionBuilder`) |
| `graph/sync/*` | сверка (`GraphReconciler`), синхронизация по событиям и расписанию (`GraphSyncService`) |
| `graph/query/*` | обходы и наследование прав (`GraphQueryService`), компоненты, profile, схема (`GraphAnalyticsService`) |
| `graph/experiment/*` | генерация разреженного графа, глубокий обход, очистка |
| `controller/GraphController` | `/api/graph/**` |
| `events/DomainChangeEvent` | публикуется `EventRecorder` после коммита — сигнал синхронизации |
| `service/organization/OrganizationStructureService` | иерархия, права, членство |
| `model/Membership`, `AccessGrant`, `Building` | новые данные сценария |
| `docker-compose.yml` | `janusgraph`, `janusgraph-proxy`, `elasticsearch`, переименование контейнеров |
| `scripts/check_graph.py` | воспроизводимая проверка API графа с сохранением ответов и планов |
| `scripts/exp_graph_deep.sh` | эксперимент |
