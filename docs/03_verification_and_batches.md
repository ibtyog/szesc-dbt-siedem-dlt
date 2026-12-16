# Raport weryfikacji warstwy CLEAN, partii 1/2 i idempotentności (Zadania 3 i 4)

Dokument przedstawia zmierzone wyniki weryfikacji końcowej warstwy **`clean`**, bilansów liczności i kwot przed/po przetwarzaniu, testów spójności **PK/FK**, działania przyrostowego ładowania partiami (**Batch 1** i **Batch 2**) oraz ścisłej **idempotentności** przy ponownym uruchomieniu Partii 2. Wszystkie wartości pochodzą z realnych uruchomień pełnego zbioru Olist (9 plików CSV, `1 550 922` rekordów) w `data/olist.duckdb` poprzez `make test-idempotency`, `make verify` oraz `dbt build` / `dbt test`.

---

## 1. Bilans liczności wierszy (`raw` vs `clean` vs `quarantine_records`)

Każdy rekord ze schematu `raw` trafia dokładnie do jednej z dwóch kategorii: do odpowiedniej tabeli w `clean` (po ewentualnej deterministycznej deduplikacji dla `geolocation`) albo do wspólnej tabeli odrzutów `clean.quarantine_records`.

| Encja | `raw` (wiersze) | `clean` (wiersze docelowe) | `clean.quarantine_records` | `clean + quarantine` | Różnica (`diff`) | Uwagi dot. transformacji / deduplikacji |
|---|---:|---:|---:|---:|---:|---|
| `orders` | 99 441 | 99 410 | 31 | 99 441 | **0** | 23 `DELIVERED_BEFORE_CARRIER` + 8 `DELIVERED_WITHOUT_DELIVERY_DATE` |
| `order_items` | 112 650 | 112 566 | 84 | 112 650 | **0** | Kaskada FK: 58 od odrzuconych zamówień + 26 od odrzuconych produktów |
| `products` | 32 951 | 32 945 | 6 | 32 951 | **0** | 6 z `INVALID_PHYSICAL_DIMENSIONS` (`weight_g <= 0` lub `NULL`) |
| `customers` | 99 441 | 99 441 | 0 | 99 441 | **0** | 100% zachowane; miasta znormalizowane przez `normalize_city` |
| `sellers` | 3 095 | 3 095 | 0 | 3 095 | **0** | 100% zachowane; miasta znormalizowane przez `normalize_city` |
| `order_payments` | 103 886 | 103 841 | 45 | 103 886 | **0** | 11 błędów własnych + 34 kaskady `PARENT_ORDER_QUARANTINED` |
| `order_reviews` | 99 224 | 99 193 | 31 | 99 224 | **0** | 31 kaskad `PARENT_ORDER_QUARANTINED`; klucz złożony `(review_id, order_id)` |
| `geolocation` | 1 000 163 | **19 010** *(z `1 000 121` źródłowych)* | 42 | **1 000 163** *(po `source_row_count`)* | **0** | 42 poza Brazylią (`OUTSIDE_BRAZIL_BBOX`); `1 000 121` zredukowane do `19 010` prefiksów ZIP |
| `category_translation` | 71 | *(w `clean_products`)* | 0 | 71 | **0** | Wszystkie 71 wierszy `stg_olist__category_translation` poprawne + 2 kategorie fallback |
| **Suma 9 tabel źródłowych** | **1 550 922** | **1 550 683** *(przed dedup `geolocation`)* | **239** | **1 550 922** | **0** | Weryfikowane automatycznie przez `assert_row_count_reconciliation` |
| `clean_order_items_enriched` | — | **112 566** | — | — | — | Ziarno 1:1 z `clean_order_items` (`assert_no_fanout_in_enriched` PASS) |

### Redukcja duplikatów i agregacja `geolocation`
- W `raw.geolocation` znajduje się `1 000 163` rekordów (w tym `261 831` dokładnych duplikatów wierszy i `42` punkty spoza bounding-box Brazylii `lat [-34.0, 5.5]`, `lng [-74.0, -34.0]`).
- Najpierw `42` błędne wiersze trafiają do `clean.quarantine_records` z kodem `OUTSIDE_BRAZIL_BBOX`.
- Pozostałe **`1 000 121`** poprawnych rekordów jest w `int_olist__geolocation_dedup` -> `clean.clean_geolocation` agregowane do **`19 010`** unikalnych prefiksów `geolocation_zip_code_prefix` (redukcja o **`981 111`** wierszy, tj. o **98,10%**) z wyliczeniem mediany `lat`/`lng`, deterministycznej dominanty miasta i stanu oraz kolumny kontrolnej `source_row_count`, której suma (`SUM(source_row_count) = 1 000 121`) domyka bilans `1 000 121 + 42 = 1 000 163`.

### Rozkład `clean.quarantine_records` według tabeli i przyczyny (239 wierszy)

| `source_table` | `rejection_reason` | Typ odrzutu | Liczba wierszy |
|---|---|---|---:|
| `raw.orders` | `DELIVERED_BEFORE_CARRIER` | Walidacja własna | 23 |
| `raw.orders` | `DELIVERED_WITHOUT_DELIVERY_DATE` | Walidacja własna | 8 |
| `raw.products` | `INVALID_PHYSICAL_DIMENSIONS` | Walidacja własna | 6 |
| `raw.geolocation` | `OUTSIDE_BRAZIL_BBOX` | Walidacja własna | 42 |
| `raw.order_payments` | `NON_POSITIVE_PAYMENT` | Walidacja własna | 6 |
| `raw.order_payments` | `UNDEFINED_PAYMENT_TYPE\|NON_POSITIVE_PAYMENT` | Walidacja własna | 3 |
| `raw.order_payments` | `INVALID_PAYMENT_INSTALLMENTS` | Walidacja własna | 2 |
| `raw.order_items` | `PARENT_ORDER_QUARANTINED` | Kaskada FK | 58 |
| `raw.order_items` | `PARENT_PRODUCT_QUARANTINED` | Kaskada FK | 26 |
| `raw.order_payments` | `PARENT_ORDER_QUARANTINED` | Kaskada FK | 34 |
| `raw.order_reviews` | `PARENT_ORDER_QUARANTINED` | Kaskada FK | 31 |
| **Razem** | | **90 własnych + 149 kaskad FK** | **239** |

---

## 2. Bilans sum finansowych (tolerancja `0.00` BRL)

Wszystkie kwoty w `transform` i `clean` rzutowane są do dokładnego typu stałoprzecinkowego `DECIMAL(12, 2)`, co eliminuje błędy zaokrągleń zmiennoprzecinkowych. Kwoty w kwarantannie odtwarzane są bezpośrednio z pola `raw_payload` w formacie JSON.

| Metryka finansowa | `raw` | `clean` | `clean.quarantine_records` | `clean + quarantine` | Różnica (`diff`) |
|---|---:|---:|---:|---:|---:|
| `SUM(order_items.price)` | 13 591 643,70 | 13 583 189,28 | 8 454,42 | 13 591 643,70 | **0,00** |
| `SUM(order_items.freight_value)` | 2 251 909,54 | 2 250 549,67 | 1 359,87 | 2 251 909,54 | **0,00** |
| `SUM(order_payments.payment_value)` | 16 008 872,12 | 16 002 767,85 | 6 104,27 | 16 008 872,12 | **0,00** |

Weryfikacja braku multiplikacji (fan-out) w tabeli zintegrowanej:
- `clean.clean_order_items_enriched` zawiera dokładnie **`112 566`** wierszy (1:1 względem `clean.clean_order_items`),
- `SUM(price) = 13 583 189,28` oraz `SUM(freight_value) = 2 250 549,67` — identyczne z `clean.clean_order_items` mimo dołączenia zagregowanych płatności (`int_olist__order_payments_agg`) i recenzji (`int_olist__order_reviews_agg`), ponieważ agregacje `N:1` do poziomu `order_id` wykonywane są przed złączeniem.

---

## 3. Podsumowanie testów unikalności PK i spójności FK (`dbt`)

Bramka jakości w [dbt_project/models/clean/schema.yml](../dbt_project/models/clean/schema.yml) oraz testy singularne w `dbt_project/tests/` działają z domyślną surowością `severity: error`.

### Zmierzone wyniki poleceń `dbt` i `pytest`
- `OLIST_DB_PATH="$(pwd)/data/olist.duckdb" uv run dbt build --exclude source:raw --indirect-selection cautious --project-dir dbt_project --profiles-dir dbt_project` (wywoływane też przez `make load-full`, `make run-batch1`, `make run-batch2`):
  - **`PASS=139 WARN=0 ERROR=0 SKIP=0 NO-OP=0 TOTAL=139`** (`5` modeli incremental + `19` modeli table + `9` modeli view + `106` testów danych, w tym wszystkie `4` testy singularne: `assert_staging_preserves_raw_row_counts`, `assert_row_count_reconciliation`, `assert_financial_sums_reconciliation`, `assert_no_fanout_in_enriched`).
- `OLIST_DB_PATH="$(pwd)/data/olist.duckdb" uv run dbt test --select clean --project-dir dbt_project --profiles-dir dbt_project`:
  - **`PASS=105 WARN=0 ERROR=0 SKIP=0 NO-OP=0 TOTAL=105`** (celowane uruchomienie wyłącznie testów warstwy `clean`: testy PK/FK/`not_null`/`dbt_expectations` w `clean` oraz `assert_row_count_reconciliation`, `assert_financial_sums_reconciliation`, `assert_no_fanout_in_enriched`).
- `OLIST_DB_PATH="$(pwd)/data/olist.duckdb" uv run dbt test --select source:raw --indirect-selection cautious --project-dir dbt_project --profiles-dir dbt_project`:
  - **`PASS=65 WARN=20 ERROR=0 SKIP=0 NO-OP=0 TOTAL=85`** (wyłącznie 85 testów diagnostycznych warstwy `raw` z `sources.yml`, bez mieszania testów singularnych łączących `raw` z `transform`/`clean`; działa poprawnie również na świeżej bazie zawierającej sam schemat `raw`).
- `uv run pytest -v`:
  - **`11 passed`** (`tests/test_load_olist.py`: 6, `tests/test_clean_reconciliation.py`: 3, `tests/test_batches_and_idempotency.py`: 2).

### Kontrakt PK i FK w warstwie `clean`

| Tabela `clean` | Klucz główny (PK) | Weryfikowane klucze obce (FK -> `relationships`) | Dodatkowe asercje jakości |
|---|---|---|---|
| `clean_orders` | `order_id` (`unique`, `not_null`) | `customer_id -> clean_customers.customer_id` | `delivered_customer_date > purchase_timestamp` i `> delivered_carrier_date` |
| `clean_order_items` | `(order_id, order_item_id)` (`expect_compound_columns_to_be_unique`) | `order_id -> clean_orders`, `product_id -> clean_products`, `seller_id -> clean_sellers` | `price > 0`, `freight_value >= 0` |
| `clean_products` | `product_id` (`unique`, `not_null`) | — (kategorie uzupełnione fallbackiem + `unknown`) | `weight_g > 0`, `length/height/width_cm > 0`, brak `NULL` w `product_category_name_english` |
| `clean_customers` | `customer_id` (`unique`, `not_null`) | — | Regex `^[0-9]{5}$` dla `zip_code_prefix`, `^[A-Z]{2}$` dla `state` |
| `clean_sellers` | `seller_id` (`unique`, `not_null`) | — | Regex `^[0-9]{5}$` dla `zip_code_prefix`, `^[A-Z]{2}$` dla `state` |
| `clean_order_payments` | `(order_id, payment_sequential)` (`expect_compound_columns_to_be_unique`) | `order_id -> clean_orders` | `payment_value > 0`, `payment_installments >= 1`, brak `'not_defined'` |
| `clean_order_reviews` | `(review_id, order_id)` (`expect_compound_columns_to_be_unique`) | `order_id -> clean_orders` | `review_score` w `[1, 5]`, `review_answer_timestamp >= review_creation_date` |
| `clean_geolocation` | `geolocation_zip_code_prefix` (`unique`, `not_null`) | — | `lat` w `[-34.0, 5.5]`, `lng` w `[-74.0, -34.0]`, regex ZIP i stanu |
| `clean_order_items_enriched` | `(order_id, order_item_id)` (`expect_compound_columns_to_be_unique`) | `order_id`, `product_id`, `seller_id`, `customer_id` -> encje `clean_*` | `assert_no_fanout_in_enriched`, `price > 0`, `freight_value >= 0` |
| `quarantine_records` | `quarantine_id` (`unique`, `not_null`) | — | `not_null` dla `source_table`, `record_key`, `rejection_reason`, `raw_payload`, `loaded_at` |

---

## 4. Podział na partie (`Batch 1` / `Batch 2`) i weryfikacja idempotentności

### 4.1. Podział zbioru źródłowego (`pipelines/split_batches.py`, `cutoff_date = 2018-01-01`)

Skrypt `pipelines/split_batches.py` dzieli zamówienia ściśle względem granicy `order_purchase_timestamp < 2018-01-01 00:00:00` (`batch_1`, tj. `<= 2017-12-31 23:59:59`) oraz `>= 2018-01-01 00:00:00` (`batch_2`), a następnie dołącza spójnie po `order_id`/`customer_id` powiązane wiersze z tabel transakcyjnych. Cztery słowniki referencyjne są kopiowane w całości do obu partii.

| Tabela | Tryb podziału | `raw` | `batch_1` (`<= 2017-12-31`) | `batch_2` (`>= 2018-01-01`) | `batch_1 + batch_2` |
|---|---|---:|---:|---:|---:|
| `orders` | Podział po `order_purchase_timestamp` | 99 441 | 45 430 | 54 011 | 99 441 |
| `order_items` | Podział po `order_id` | 112 650 | 51 234 | 61 416 | 112 650 |
| `order_payments` | Podział po `order_id` | 103 886 | 47 871 | 56 015 | 103 886 |
| `order_reviews` | Podział po `order_id` | 99 224 | 45 370 | 53 854 | 99 224 |
| `customers` | Podział po `customer_id` | 99 441 | 45 430 | 54 011 | 99 441 |
| `products` | Kopia referencyjna | 32 951 | 32 951 | 32 951 | — |
| `sellers` | Kopia referencyjna | 3 095 | 3 095 | 3 095 | — |
| `category_translation` | Kopia referencyjna | 71 | 71 | 71 | — |
| `geolocation` | Kopia referencyjna | 1 000 163 | 1 000 163 | 1 000 163 | — |

### 4.2. Porównanie etapów: `Batch 1` vs `Batch 1+2` vs `Batch 1+2+2 (re-run)`

Wszystkie trzy uruchomienia przeszły bramkę `dbt build --exclude source:raw --indirect-selection cautious` z wynikiem `PASS=139 WARN=0 ERROR=0` (czas: `2.50s`, `2.97s`, `3.16s`). Stan po `Batch 1+2` (`m2`) oraz po ponownym uruchomieniu `Batch 2` (`m3`) jest **co do wiersza i grosza identyczny** ze stanem jednorazowego ładowania pełnego (`make load-full`).

| Metryka | `Batch 1` (`m1`) | `Batch 1 + 2` (`m2`) | `Batch 1 + 2 + 2 re-run` (`m3`) | Różnica `m3 - m2` |
|---|---:|---:|---:|---:|
| `raw.orders` | 45 430 | 99 441 | 99 441 | **0** |
| `raw.order_items` | 51 234 | 112 650 | 112 650 | **0** |
| `raw.order_payments` | 47 871 | 103 886 | 103 886 | **0** |
| `raw.order_reviews` | 45 370 | 99 224 | 99 224 | **0** |
| `raw.customers` | 45 430 | 99 441 | 99 441 | **0** |
| `raw.products` | 32 951 | 32 951 | 32 951 | **0** |
| `raw.sellers` | 3 095 | 3 095 | 3 095 | **0** |
| `raw.category_translation` | 71 | 71 | 71 | **0** |
| `raw.geolocation` | 1 000 163 | 1 000 163 | 1 000 163 | **0** |
| `clean.clean_orders` | 45 405 | 99 410 | 99 410 | **0** |
| `clean.clean_order_items` | 51 164 | 112 566 | 112 566 | **0** |
| `clean.clean_order_payments` | 47 838 | 103 841 | 103 841 | **0** |
| `clean.clean_order_reviews` | 45 345 | 99 193 | 99 193 | **0** |
| `clean.clean_customers` | 45 430 | 99 441 | 99 441 | **0** |
| `clean.clean_products` | 32 945 | 32 945 | 32 945 | **0** |
| `clean.clean_sellers` | 3 095 | 3 095 | 3 095 | **0** |
| `clean.clean_geolocation` *(dedup)* | 19 010 | 19 010 | 19 010 | **0** |
| `clean.clean_geolocation` *(`source_row_count`)* | 1 000 121 | 1 000 121 | 1 000 121 | **0** |
| `clean.clean_order_items_enriched` | 51 164 | 112 566 | 112 566 | **0** |
| `clean.quarantine_records` | 201 | 239 | 239 | **0** |
| `raw_price` (BRL) | 6 205 592,90 | 13 591 643,70 | 13 591 643,70 | **0,00** |
| `clean_price` (BRL) | 6 199 040,86 | 13 583 189,28 | 13 583 189,28 | **0,00** |
| `quarantine_price` (BRL) | 6 552,04 | 8 454,42 | 8 454,42 | **0,00** |
| `raw_freight` (BRL) | 994 262,74 | 2 251 909,54 | 2 251 909,54 | **0,00** |
| `clean_freight` (BRL) | 993 177,00 | 2 250 549,67 | 2 250 549,67 | **0,00** |
| `quarantine_freight` (BRL) | 1 085,74 | 1 359,87 | 1 359,87 | **0,00** |
| `raw_payment` (BRL) | 7 309 109,07 | 16 008 872,12 | 16 008 872,12 | **0,00** |
| `clean_payment` (BRL) | 7 304 243,52 | 16 002 767,85 | 16 002 767,85 | **0,00** |
| `quarantine_payment` (BRL) | 4 865,55 | 6 104,27 | 6 104,27 | **0,00** |

### 4.3. Dowód przyrostowości: rozkład `clean.clean_orders` wg `_dlt_load_id`

Poniższe wartości pochodzą z bezpośredniego przebiegu `make test-idempotency` (identyfikatory `_dlt_load_id` to znaczniki czasu `dlt` z danego uruchomienia):

| Etap uruchomienia | Wpisy w `raw._dlt_loads` | `_dlt_load_id` w `clean.clean_orders` | `min_purchase_ts` | `max_purchase_ts` | Wiersze `clean_orders` |
|---|---:|---|---|---|---:|
| Po `Batch 1` (`m1`) | 1 | `1797426970.775625` | `2016-09-04 21:15:19` | `2017-12-31 23:29:31` | **45 405** |
| Po `Batch 1 + 2` (`m2`) | 2 | `1797426970.775625` | `2016-09-04 21:15:19` | `2017-12-31 23:29:31` | **45 405** |
| | | `1797426977.266026` | `2018-01-01 02:48:41` | `2018-10-17 17:30:18` | **54 005** |
| Po `Batch 2 re-run` (`m3`) | 3 | `1797426970.775625` | `2016-09-04 21:15:19` | `2017-12-31 23:29:31` | **45 405** |
| | | `1797426984.752597` | `2018-01-01 02:48:41` | `2018-10-17 17:30:18` | **54 005** |

Widać dokładnie dwa kluczowe fakty:
1. Po przyjściu `Batch 2` wszystkie **`45 405`** zamówień z `Batch 1` zachowało swoje pierwotne `_dlt_load_id` (`1797426970.775625`) — rekordy historyczne nie zostały usunięte ani przeładowane, a obok nich dopisano **`54 005`** nowych zamówień z 2018 roku (`1797426977.266026`).
2. Po ponownym uruchomieniu `Batch 2` (`m3`) `Batch 1` pozostał nienaruszony (`45 405` wierszy pod pierwotnym ID), natomiast dla `Batch 2` `dlt` zaktualizował rekordy najnowszym `_dlt_load_id` (`1797426984.752597`) i `dbt` wykonał na nich `delete+insert` po `order_id`, utrzymując sumaryczną liczbę `99 410` bez żadnych duplikatów (`IDEMPOTENCY CHECK: PASSED`).

---

## 5. Jak `dlt` i `dbt` gwarantują ładowanie przyrostowe i idempotentność (Zad. 4 pkt 4)

### 5.1. Warstwa ekstrakcji i ładowania (`dlt` w `pipelines/load_olist.py`)
1. **`write_disposition="merge"` + `primary_key` dla 8 tabel z kluczem**:
   - Wszystkie encje posiadające naturalny lub złożony PK (`order_id`, `["order_id", "order_item_id"]`, `product_id`, `customer_id`, `product_category_name`, `["order_id", "payment_sequential"]`, `["review_id", "order_id"]`, `seller_id`) ładują się w trybie `merge`.
   - `dlt` zapisuje nową partię do tabeli przejściowej, a następnie scala ją po `primary_key` z tabelą docelową w `raw.*`: rekordy z nowymi kluczami są wstawiane, rekordy o istniejących kluczach (np. re-run `Batch 2`) są nadpisywane bez tworzenia duplikatów, a rekordy z wcześniejszych partii nieobecne w bieżącym pliku (`Batch 1`) pozostają nietknięte.
2. **`write_disposition="replace"` dla `raw.geolocation`**:
   - Plik `olist_geolocation_dataset.csv` nie ma naturalnego klucza głównego i zawiera `261 831` dokładnych duplikatów całych wierszy, które zgodnie z regułą warstwy `raw` muszą zostać w niej zachowane 1:1.
   - Gdyby zastosować `append`, ponowne uruchomienie `Batch 2` podwoiłoby tabelę `raw.geolocation` do 2 mln wierszy. Zastosowanie `replace` dla tej statycznej tabeli referencyjnej atomowo podmienia jej zawartość przy każdym ładowaniu, zachowując 100% surowych duplikatów w `raw` oraz ścisłą idempotentność.
3. **Per-wierszowy `_dlt_load_id` i historia `raw._dlt_loads`**:
   - Ponieważ `pipelines/load_olist.py` przekazuje do `dlt` tabele `pyarrow.Table`, domyślna konfiguracja normalizera Parquet nie dopisuje kolumny `_dlt_load_id`. W kodzie jawnie ustawiono `dlt.config["normalize.parquet_normalizer.add_dlt_load_id"] = True`, dzięki czemu każdy wiersz w `raw.*` dostaje ID konkretnego uruchomienia z `raw._dlt_loads` (przechowywane także w stanie pipeline'u w `data/.dlt/pipelines`).

### 5.2. Warstwa transformacji i modeli docelowych (`dbt` w `dbt_project/models/clean/`)
1. **Modele inkrementalne `delete+insert` dla 5 tabel transakcyjnych**:
   - Modele `clean_orders`, `clean_order_items`, `clean_order_payments`, `clean_order_reviews` oraz `clean_order_items_enriched` korzystają z konfiguracji `materialized='incremental'`, `incremental_strategy='delete+insert'` oraz `unique_key` równego kluczowi głównemu encji.
   - W trybie inkrementalnym (`{% if is_incremental() %}`) modele encji filtrują wiersze z warstwy `staging` warunkiem `where _dlt_load_id not in (select distinct _dlt_load_id from {{ this }} where _dlt_load_id is not null)`. Pozwala to pominąć niezmienione wiersze z `Batch 1`, a jednocześnie wczytać nowe rekordy z `Batch 2` lub — przy powtórnym uruchomieniu `Batch 2` — usunąć po `unique_key` i wstawić na nowo wyłącznie wiersze z najnowszego `_dlt_load_id`.
2. **Odświeżanie tabeli wzbogaconej po `affected_orders`**:
   - `clean_order_items_enriched` w trybie przyrostowym wyznacza zbiór `affected_orders` jako unię `order_id` pochodzących z nowych `_dlt_load_id` we wszystkich 4 tabelach wejściowych (`clean_order_items`, `clean_orders`, `clean_order_payments`, `clean_order_reviews`). Dzięki temu późniejsze dopisanie płatności lub recenzji do istniejącego zamówienia aktualizuje jego zagregowane metryki również w tabeli wzbogaconej (z dyrektywami `-- depends_on:` dla poprawnego grafu DAG w `dbt`).
3. **Deterministyczna przebudowa słowników i kwarantanny**:
   - Modele wymiarowe (`clean_products`, `clean_customers`, `clean_sellers`, `clean_geolocation`) oraz `clean.quarantine_records` zmaterializowane są jako `table`. Każde uruchomienie `dbt build` deterministycznie przelicza mediany współrzędnych i kaskadę kluczy obcych w `quarantine_records` względem aktualnego stanu `raw` i `clean`, gwarantując spójny bilans `raw == clean + quarantine` po dowolnej sekwencji partii i powtórzeń.
   - *Uwaga projektowa*: przyrostowe filtrowanie po `_dlt_load_id` zakłada, że kolejne partie nie zmieniają rekordów historycznych z poprawnych na błędne bez uruchomienia `--full-refresh` (ewentualną rozbieżność natychmiast wychwyci bramka `assert_row_count_reconciliation`).
