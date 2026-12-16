# Raport z profilowania warstwy RAW (Zadanie 1)

Dokument podsumowuje wyniki Etapu 1 procesu **ELT** dla zbioru **Brazilian E-Commerce Public Dataset by Olist** (9 plików CSV załadowanych 1:1 przez `dlt` do schematu `raw` bazy docelowej DuckDB `data/olist.duckdb`). Wszystkie liczby pochodzą bezpośrednio z tabel zmaterializowanych w schemacie `profiling` (`profiling.prof_olist__*` oraz `profiling.prof_olist__business_context`) i testów diagnostycznych `dbt test --select source:raw --indirect-selection cautious`.

---

## 1. Narzędzia profilowania i znalezisko techniczne (`dbt_profiler` + DuckDB)

Profilowanie wykonano natywnie w stosie **`dlt` + `dbt-core 1.12.8` (`dbt-duckdb 1.12.0`)**:
- **Schematy źródłowe i typy**: inferowane i wymuszone dla prefiksów kodów pocztowych (`*_zip_code_prefix` jako `VARCHAR` z zachowaniem wiodących zer) w `pipelines/load_olist.py`.
- **Testy diagnostyczne (`severity: warn`)**: 85 testów w `dbt_project/models/sources.yml` z wykorzystaniem wbudowanych testów `dbt` (`unique`, `not_null`, `relationships`) oraz pakietu `metaplane/dbt_expectations` (`0.10.10`) w składni dbt 1.12 (`data_tests` + `arguments`). Wynik: **`PASS=65 WARN=20 ERROR=0`**.
- **Ograniczenie `data-mie/dbt_profiler` (`1.0.0`) na DuckDB (istotne pod Zadanie 5)**:
  Podczas próby uruchomienia `dbt_profiler.get_profile(relation=source('raw', '...'))` wszystkie 9 modeli zakończyły się błędem kompilacji/wykonania po stronie DuckDB:
  ```text
  Catalog Error: Table with name "INFORMATION_SCHEMA.COLUMNS" does not exist because schema "INFORMATION_SCHEMA" does not exist.
  LINE 5:   from "olist".INFORMATION_SCHEMA.COLUMNS
  ```
  Pakiet `dbt_profiler` nie posiada adaptera `duckdb.sql` i w makrze `default__information_schema` generuje kwalifikację `{{ relation.information_schema() }}` (`"olist".INFORMATION_SCHEMA.COLUMNS`), podczas gdy DuckDB udostępnia metadane bez prefiksu katalogu jako `information_schema.columns`.
  **Rozwiązanie**: zaimplementowano zgodne z DuckDB makro `dbt_project/macros/profile_relation.sql`, zwracające identyczny schemat 14 kolumn profilowych (`column_name`, `data_type`, `row_count`, `not_null_proportion`, `distinct_proportion`, `distinct_count`, `is_unique`, `min`, `max`, `avg`, `median`, `std_dev_population`, `std_dev_sample`, `profiled_at`) oraz deterministycznie rzutujące `TIMESTAMPTZ` przez `AT TIME ZONE 'UTC'`.

---

## 2. Przegląd wszystkich 9 tabel w warstwie `raw`

| Plik CSV | Tabela `raw` | Wiersze | Kolumny | Typy danych (DuckDB) | Kandydat na PK (`is_unique` w `raw`) | Pełne duplikaty wierszy |
|---|---|---:|---:|---|---|---:|
| `olist_orders_dataset.csv` | `raw.orders` | 99 441 | 8 | `VARCHAR` (3), `TIMESTAMPTZ` (5) | `order_id` (`True`, 99 441 unikalnych) | 0 |
| `olist_order_items_dataset.csv` | `raw.order_items` | 112 650 | 7 | `VARCHAR` (3), `BIGINT` (1), `DOUBLE` (2), `TIMESTAMPTZ` (1) | `(order_id, order_item_id)` (złożony, `True`) | 0 |
| `olist_products_dataset.csv` | `raw.products` | 32 951 | 9 | `VARCHAR` (2), `BIGINT` (7) | `product_id` (`True`, 32 951 unikalnych) | 0 |
| `olist_customers_dataset.csv` | `raw.customers` | 99 441 | 5 | `VARCHAR` (5) | `customer_id` (`True`, 99 441 unikalnych) | 0 |
| `product_category_name_translation.csv` | `raw.category_translation` | 71 | 2 | `VARCHAR` (2) | `product_category_name` (`True`, 71 unikalnych) | 0 |
| `olist_geolocation_dataset.csv` | `raw.geolocation` | 1 000 163 | 5 | `VARCHAR` (3), `DOUBLE` (2) | **Brak naturalnego PK** (19 015 unikalnych prefiksów ZIP) | **261 831** |
| `olist_order_payments_dataset.csv` | `raw.order_payments` | 103 886 | 5 | `VARCHAR` (2), `BIGINT` (2), `DOUBLE` (1) | `(order_id, payment_sequential)` (złożony, `True`) | 0 |
| `olist_order_reviews_dataset.csv` | `raw.order_reviews` | 99 224 | 7 | `VARCHAR` (4), `BIGINT` (1), `TIMESTAMPTZ` (2) | `(review_id, order_id)` (złożony, `True`; samo `review_id` ma tylko 98 410 unikalnych) | 0 |
| `olist_sellers_dataset.csv` | `raw.sellers` | 3 095 | 4 | `VARCHAR` (4) | `seller_id` (`True`, 3 095 unikalnych) | 0 |

### Kluczowe statystyki liczbowe i zakresy czasowe (UTC) z `profiling.prof_olist__*`

- **`raw.orders`**: `order_purchase_timestamp` od `2016-09-04 21:15:19` do `2018-10-17 17:30:18`; `order_estimated_delivery_date` od `2016-09-30` do `2018-11-12`. Niepuste proporcje: `order_approved_at` `99,84%`, `order_delivered_carrier_date` `98,21%`, `order_delivered_customer_date` `97,02%`.
- **`raw.order_items`**: `order_item_id` od `1` do `21` (mediana `1.0`); `price` od `0.85` do `6735.0` (średnia `120.65`, mediana `74.99`); `freight_value` od `0.0` do `409.68` (średnia `19.99`, mediana `16.26`); `shipping_limit_date` od `2016-09-19 00:15:34` do **`2020-04-09 22:35:08`** (4 pozycje z 2020 r.).
- **`raw.products`**: `product_weight_g` od **`0`** do `40 425` (średnia `2276.47`, mediana `700.0`); wymiary w cm (`length`: `7–105`, `height`: `2–105`, `width`: `6–118`). Kolumny `product_category_name`, `product_name_lenght`, `product_description_lenght`, `product_photos_qty` mają `not_null_proportion = 0.981488` (brak w 610 wierszach).
- **`raw.order_payments`**: `payment_sequential` od `1` do `29`; `payment_installments` od **`0`** do `24` (mediana `1.0`); `payment_value` od **`0.0`** do `13 664.08` (średnia `154.10`, mediana `100.0`).
- **`raw.order_reviews`**: `review_score` od `1` do `5` (średnia `4.09`, mediana `5.0`); `review_comment_title` obecny w `11,66%` wierszy; `review_comment_message` obecny w `41,30%` wierszy.
- **`raw.geolocation`**: `geolocation_lat` od **`-36.605`** do **`45.066`** (mediana `-22.919`); `geolocation_lng` od **`-101.467`** do **`121.105`** (mediana `-46.638`).
- **Integralność kluczy obcych (FK)**: `0` osieroconych rekordów we wszystkich 6 głównych relacjach (`orders.customer_id`, `order_items.order_id/product_id/seller_id`, `order_payments.order_id`, `order_reviews.order_id`). Wyjątki biznesowe: `775` zamówień bez pozycji w `order_items` (głównie `unavailable` 603, `canceled` 164, `created` 5, `invoiced` 2, `shipped` 1) oraz `1` zamówienie (`bfbd0f9bdef84302105ad712db648a6c`, status `delivered`) bez płatności w `order_payments`.

---

## 3. Analiza kontekstu biznesowego (co NIE jest błędem vs rzeczywiste defekty)

### 3.1. Rozkład braków i anomalii chronologii w `raw.orders` wg `order_status`

Test `not_null` na `order_delivered_customer_date` zgłosił **2 965** braków. Dopiero rozbicie po `order_status` (`profiling.prof_olist__business_context`) oddziela stany poprawne biznesowo od defektów:

| `order_status` | Liczba zamówień | Brak `approved_at` | Brak `carrier_date` | Brak `customer_date` | `carrier < approved` | `customer < carrier` | Interpretacja |
|---|---:|---:|---:|---:|---:|---:|---|
| `delivered` | 96 478 | **14** | **2** | **8** | **1 350** | **23** | **Błędy danych**: dostarczone zamówienie musi mieć datę dostawy; odwrócone etapy logistyczne wymagają flagowania/kwarantanny |
| `shipped` | 1 107 | 0 | 0 | 1 107 | **9** | 0 | Brak daty dostawy poprawny (w drodze); 9 szt. ma `carrier < approved` |
| `canceled` | 625 | 141 | 550 | 619 | 0 | 0 | Poprawne biznesowo (anulowane przed realizacją; 6 anulowano po dostawie) |
| `unavailable` | 609 | 0 | 609 | 609 | 0 | 0 | Poprawne biznesowo (towar niedostępny) |
| `invoiced` | 314 | 0 | 314 | 314 | 0 | 0 | Poprawne biznesowo (wystawiona faktura, przed wysyłką) |
| `processing` | 301 | 0 | 301 | 301 | 0 | 0 | Poprawne biznesowo (w trakcie kompletacji) |
| `created` | 5 | 5 | 5 | 5 | 0 | 0 | Poprawne biznesowo (utworzone, nieopłacone) |
| `approved` | 2 | 0 | 2 | 2 | 0 | 0 | Poprawne biznesowo (zatwierdzone, przed wysyłką) |
| **Suma** | **99 441** | **160** | **1 783** | **2 965** | **1 359** | **23** | **2 957 braków dostawy jest uzasadnionych statusem; 8 to realny defekt** |

### 3.2. Identyfikatory klientów (`customer_id` vs `customer_unique_id`)
W `raw.customers` jest `99 441` unikalnych `customer_id` (1:1 z `raw.orders`), ale tylko `96 096` unikalnych `customer_unique_id`. **`2 997`** klientów powtórzyło zakupy, generując `3 345` kolejnych rekordów `customer_id`. **Nie jest to duplikat** — model danych Olist nadaje nowy `customer_id` każdemu zamówieniu, a `customer_unique_id` identyfikuje osobę fizyczną.

### 3.3. Płatności wielokrotne (`raw.order_payments`)
W `raw.order_payments` (`103 886` wierszy dla `99 440` zamówień) **`2 961`** zamówień posiada więcej niż jedną płatność (`payment_sequential` do `29` — np. łączenie voucherów z kartą kredytową). Samo istnienie wielu wierszy na `order_id` jest poprawne, lecz wymaga agregacji przed łączeniem do poziomu pozycji zamówienia, aby nie zwielokrotniać kwot `price` i `freight_value`.

### 3.4. Recenzje (`raw.order_reviews`) — powtórzone `review_id` i opcjonalne komentarze
- **Braki komentarzy**: `87 658` recenzji (`88,34%`) nie ma tytułu (`review_comment_title`), `58 256` (`58,70%`) nie ma treści (`review_comment_message`), a `56 527` (`56,97%`) nie ma żadnego tekstu. Jest to poprawne biznesowo (komentarz jest opcjonalny przy ocenie gwiazdkowej `1–5`).
- **Złożony klucz vs samo `review_id`**: w `raw.order_reviews` jest `98 410` unikalnych `review_id` na `99 224` wierszy (**`789`** identyfikatorów `review_id` występuje wielokrotnie, tworząc **`814`** nadmiarowych wierszy), natomiast para `(review_id, order_id)` jest unikalna w 100% (`0` duplikatów). Wynika to ze wspólnej recenzji przypisanej do kilku zamówień z jednego koszyka — wymaga jednak jawnej decyzji modelowej (`PK = (review_id, order_id)` lub deduplikacja po `review_id`).

---

## 4. Zestawienie wykrytych problemów jakości danych (Zadanie 1 pkt 4)

| Problem | Plik i kolumna | Liczba rekordów | Wpływ na dalszą analizę | Proponowane postępowanie |
|---|---|---:|---|---|
| Dokładne duplikaty całych wierszy | `olist_geolocation_dataset.csv` (`raw.geolocation`, wszystkie kolumny) | **261 831** nadmiarowych wierszy (128 174 powtarzających się krotek) | Zawyża liczności i zniekształca agregacje geograficzne (np. przy złączeniach po kodzie pocztowym powoduje eksplozję iloczynu kartezjańskiego). | Deduplikacja po usunięciu błędnych współrzędnych: agregacja do 1 deterministycznego rekordu na `geolocation_zip_code_prefix` (mediana `lat`/`lng`, dominanta znormalizowanego miasta i stanu). |
| Współrzędne geograficzne poza terytorium Brazylii | `olist_geolocation_dataset.csv` (`geolocation_lat`, `geolocation_lng`) | **42** wiersze (`31` poza `lat [-34.0, 5.5]`, `37` poza `lng [-74.0, -34.0]`) | Zakłóca mapy, obliczenia odległości klient–sprzedawca oraz mediany współrzędnych dla kodów pocztowych (np. punkty w Europie/USA o `lat` do `45.07`, `lng` do `121.11`). | Przeniesienie do `clean.quarantine_records` z przyczyną `OUTSIDE_BRAZIL_BBOX` przed wyliczaniem mediany dla prefiksów ZIP. |
| Niespójna pisownia miast, diakrytyki i doklejony stan | `olist_geolocation_dataset.csv` (`geolocation_city`), `olist_customers_dataset.csv` (`customer_city`), `olist_sellers_dataset.csv` (`seller_city`) | **76 795** wierszy `geolocation` (`8 556` prefiksów ZIP z >= 2 wariantami pisowni), **450** wierszy `customers`, **33** wiersze `sellers` | Rozbija grupowania po mieście (np. `guarujá` vs `guaruja`, `sao paulo - sp` vs `sao paulo`, `santa barbara d´oeste` vs `d'oeste`). | Standaryzacja w `transform/staging`: `TRIM`, usunięcie diakrytyków, usunięcie sufiksów stanu (`/sp`, `- sp`), ujednolicenie apostrofów i wielokrotnych spacji. |
| Brakujące nazwy kategorii oraz metadane opisowe produktów | `olist_products_dataset.csv` (`product_category_name`, `product_name_lenght`, `product_description_lenght`, `product_photos_qty`) | **610** produktów | Produkty bez kategorii wypadają przy `INNER JOIN` do słownika tłumaczeń lub zniekształcają raporty sprzedaży wg kategorii. | Zachowanie w `clean.clean_products` z wartością domyślną `'sem_categoria'` / `'unknown'` i flagą `is_category_missing = true` (bez ukrytego odrzucania pozycji zamówień). |
| Kategorie produktów bez angielskiego tłumaczenia | `olist_products_dataset.csv` -> `product_category_name_translation.csv` (`product_category_name`) | **13** produktów (`2` unikalne kategorie: `portateis_cozinha_e_preparadores_de_alimentos` — 10 szt., `pc_gamer` — 3 szt.) | `INNER JOIN` ze słownikiem tłumaczeń gubi 13 produktów i powiązane pozycje zamówień; `LEFT JOIN` pozostawia `NULL` w nazwie angielskiej. | `LEFT JOIN` + słownik uzupełniający w `transform` (`pc_gamer` -> `pc_gamer`, `portateis_cozinha_e_preparadores_de_alimentos` -> `kitchen_appliances_and_food_preparers`) + flaga audytowa. |
| Niepoprawne lub brakujące parametry fizyczne produktów + literówki w nazwach kolumn | `olist_products_dataset.csv` (`product_weight_g`, `product_length/height/width_cm`, `*_lenght`) | **6** produktów (`2` z `NULL` masy i wymiarów, **4** z `product_weight_g = 0`) + 2 kolumny z literówką (`*_lenght`) | Zerowa masa lub `NULL` fałszują analizy logistyczne (koszt wysyłki na kg); literówki w nazwach kolumn psują kontrakty schematu w `clean`. | Zmiana nazw kolumn (`*_lenght` -> `*_length`) w `staging`; `6` wadliwych rekordów (`weight <= 0` lub `NULL`) do jawnego otagowania / kwarantanny (do zatwierdzenia przed Zad. 3). |
| Dostarczone zamówienia bez daty dostawy lub daty zatwierdzenia/nadania | `olist_orders_dataset.csv` (`order_status = 'delivered'` + daty operacyjne) | **8** bez `delivered_customer_date`, **14** bez `approved_at`, **2** bez `delivered_carrier_date` | Uniemożliwia wyliczenie rzeczywistego czasu dostawy (`lead time`) i SLA dla zamówień oznaczonych jako zrealizowane. | `8` rekordów `delivered` bez `order_delivered_customer_date` do `clean.quarantine_records` (`DELIVERED_WITHOUT_DELIVERY_DATE`); braki dla statusów innych niż `delivered` (`2 957`) zachować jako `NULL`. |
| Odwrócona chronologia etapów realizacji zamówienia | `olist_orders_dataset.csv` (`order_delivered_carrier_date`, `order_approved_at`, `order_delivered_customer_date`) | **1 359** z `carrier < approved` (`1 350` `delivered`, `9` `shipped`); **23** z `delivered_customer < delivered_carrier` | Daje ujemne czasy obsługi magazynowej lub transportu w metrykach SLA. | Jawna walidacja: `23` zamówienia z `customer < carrier` do kwarantanny (`DELIVERED_BEFORE_CARRIER`), a `1 359` z `carrier < approved` (częste przy opóźnionym księgowaniu płatności np. `boleto`) — oflagować `is_carrier_before_approved` lub skwarantannować wg decyzji po Etapie 1. |
| Płatności o wartości `0.0`, nieznanym typie `not_defined` lub `0` ratach | `olist_order_payments_dataset.csv` (`payment_value`, `payment_type`, `payment_installments`) | **9** z `payment_value = 0.0` (w tym **3** `not_defined`), **2** z `payment_installments = 0`; dodatkowo **1** zamówienie `delivered` bez płatności | Płatności zerowe i `not_defined` zniekształcają średnią wartość płatności i rozkład metod; zamówienie bez płatności łamie bilans `orders` vs `payments`. | Przeniesienie `3` rekordów `not_defined` i/lub `9` zerowych płatności do `quarantine_records` (`INVALID_PAYMENT_VALUE` / `UNDEFINED_PAYMENT_TYPE`) oraz korekta/kwarantanna `2` rekordów z `0` rat; zachowanie kompletności bilansu kwot. |
| Niejednoznaczność PK w recenzjach (`review_id` vs `(review_id, order_id)`) | `olist_order_reviews_dataset.csv` (`review_id`, `order_id`) | **789** powtórzonych `review_id` (**814** nadmiarowych wierszy; `0` duplikatów pary `(review_id, order_id)`) | Traktowanie samego `review_id` jako PK powoduje błędy unikalności i zduplikowane złączenia przy agregacji ocen. | Przyjęcie klucza złożonego `(review_id, order_id)` jako PK w `clean.clean_order_reviews` (lub deduplikacja po `review_id` z zachowaniem najnowszego `review_answer_timestamp` — zależnie od ziarna analizy). |

---

## 5. Plan 2-minutowego podsumowania na Zajęcia 1

1. **Stack ELT i zakres (20 s)**: Dane źródłowe Olist (wszystkie **9 plików CSV**, **1 550 922 wierszy** łącznie, w tym 1 mln w `geolocation`) zostały wczytane 1:1 bez modyfikacji przez **`dlt`** do schematu `raw` w bazie docelowej **DuckDB**. Profilowanie i audyt wykonano w **`dbt-core`** (85 testów diagnostycznych z `dbt_expectations` w trybie `warn` oraz makro profilujące w SQL zastępujące `dbt_profiler`, który nie obsługuje składni `information_schema` DuckDB).
2. **Najważniejsze odkrycia i kontekst biznesowy (60 s)**:
   - Z **2 965** braków daty dostawy aż **2 957** to poprawne biznesowo statusy w toku lub anulowane (`shipped`, `canceled`, `unavailable`), a tylko **8** to realny błąd (`delivered` bez daty). Podobnie **2 997** powtórzeń `customer_unique_id` i **88%** braków tytułów recenzji wynika z modelu biznesowego, nie z błędów ETL.
   - Rzeczywiste defekty wymagające naprawy lub kwarantanny w Zadaniach 2–3 to m.in.: **261 831** duplikatów i **42** błędne współrzędne poza Brazylią w `geolocation`, **76 795** niespójnych diakrytyków/nazw miast, **610** brakujących kategorii + **13** nieprzetłumaczonych produktów (`pc_gamer`, `portateis_cozinha_e_preparadores_de_alimentos`), **1 359** + **23** anomalie chronologii dostaw, **9** zerowych/`not_defined` płatności oraz **789** współdzielonych `review_id`.
3. **Co robimy dalej (40 s)**: Po zatwierdzeniu granic „naprawa vs kwarantanna” budujemy w `dbt` warstwę `transform` (czyszczenie nazw, słownik tłumaczeń, deduplikacja `geolocation` do mediany po kodzie pocztowym) i warstwę `clean` (8 czystych encji + szeroka tabela `clean_order_items_enriched` + tabela odrzutów `quarantine_records` z pełnym bilansem wierszy i kwot przed/po).
