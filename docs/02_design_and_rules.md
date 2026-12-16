# Projekt architektury ELT i reguły czyszczenia danych (Zadanie 2)

Dokument definiuje architekturę trójwarstwowego pipeline'u **ELT** dla zbioru **Brazilian E-Commerce Public Dataset by Olist**, uzasadnienie wyboru podejścia **ELT** z silnikiem **DuckDB** oraz dokładne mapowanie **1:1** wszystkich problemów jakości danych zidentyfikowanych w [docs/01_profiling.md](file:///Users/piotrhirkyj/Documents/Obsidian/Studia/Semestr%205/Systemy%20Business%20Intelligence/Laboratoria/Laboratorium%207/szesc-dbt-siedem-dlt/docs/01_profiling.md) na reguły **naprawy** lub **kwarantanny** zaimplementowane w warstwie `transform`.

---

## 1. Architektura trójwarstwowa ELT (`RAW` -> `TRANSFORM` -> `CLEAN`)

Pipeline rozdziela odpowiedzialność pozyskania i ładowania (`dlt`) od logiki transformacji, walidacji i audytu jakości (`dbt-core` + `dbt-duckdb`) wewnątrz jednej bazy analitycznej `data/olist.duckdb`:

```mermaid
flowchart LR
    subgraph SRC["Źródła CSV (data/raw)"]
        CSV["9 plików CSV Olist<br/>(1 550 922 wierszy)"]
    end

    subgraph RAW["Warstwa 1: raw (dlt)"]
        R_TBL["9 tabel surowych 1:1<br/>(merge po PK / replace dla geolocation)"]
        R_META["raw._dlt_loads<br/>(historia load_id i timestampów)"]
    end

    subgraph TRANSFORM["Warstwa 2: transform (dbt)"]
        STG["9 widoków stg_olist__*<br/>(100% wierszy, UTC, typy,<br/>normalize_city, is_valid, rejection_reason, raw_payload)"]
        INT["4 tabele int_olist__*<br/>(geolocation_dedup, products_translated,<br/>order_payments_agg, order_reviews_agg)"]
        STG --> INT
    end

    subgraph CLEAN["Warstwa 3: clean (dbt — Zadanie 3)"]
        C_ENT["8 czystych tabel encji<br/>(clean_orders, clean_order_items, ...)"]
        C_ENR["clean_order_items_enriched<br/>(ziarno: order_id + order_item_id)"]
        C_QUA["quarantine_records<br/>(odrzuty + kaskada FK + bilans)"]
    end

    CSV -->|"dlt (PyArrow + UTF-8 BOM strip)"| R_TBL
    CSV -->|"metadane ładowania"| R_META
    R_TBL --> STG
    R_META --> STG
    STG -->|"is_valid = true"| C_ENT
    INT --> C_ENT
    INT --> C_ENR
    C_ENT --> C_ENR
    STG -->|"is_valid = false + kaskada FK"| C_QUA
```

### Rola poszczególnych warstw
1. **Warstwa `raw` (`dlt`)**: ładuje surowe pliki CSV 1:1 do DuckDB bez modyfikacji wartości biznesowych (poza technicznym usunięciem UTF-8 BOM oraz wymuszeniem `VARCHAR` dla prefiksów kodów pocztowych z wiodącymi zerami). Zachowuje niemutowalny punkt odniesienia do audytu i bilansowania.
2. **Warstwa `transform` (`dbt` — `staging` + `intermediate`)**:
   - **Staging (`stg_olist__*`, materializacja `view`)**: zachowuje **100% wierszy** z `raw.*` (weryfikowane testem `assert_staging_preserves_raw_row_counts`), standaryzuje nazwy i typy (m.in. `DECIMAL(12, 2)`, konwersja `TIMESTAMPTZ` do naive UTC przez `CAST(... AT TIME ZONE 'UTC' AS TIMESTAMP)`), normalizuje miasta wspólnym makrem `normalize_city`, buduje `raw_payload` w formacie `JSON` (`to_json(struct_pack(...))` z oryginalnych kolumn biznesowych CSV), zachowuje per-wierszowy `_dlt_load_id` z `raw.*` oraz ocenia wiersze deterministycznymi flagami `is_valid` i `rejection_reason`.
   - **Intermediate (`int_olist__*`, materializacja `table`)**: operuje wyłącznie na rekordach poprawnych (`is_valid = true`), rozwiązując relacje `N:1` przed złączeniami w warstwie `clean` (deduplikacja `geolocation` do 1 rekordu na ZIP, tłumaczenie kategorii produktów z fallbackiem, agregacja wielokrotnych płatności i recenzji do poziomu `order_id`).
3. **Warstwa `clean` (`dbt` — Zadanie 3)**: materializuje 8 czystych tabel encji, tabelę `clean_order_items_enriched` oraz centralną tabelę `quarantine_records`, gwarantując 100% spójności PK/FK oraz pełny bilans wierszy i kwot (`raw == clean + quarantine`).

---

## 2. Uzasadnienie podejścia ELT vs ETL (dlaczego DuckDB + `dlt` + `dbt`)

W klasycznym **ETL** czyszczenie, deduplikacja i łączenie słowników odbywają się w pamięci procesu Pythona przed zapisem do bazy. W tym projekcie świadomie wybrano **ELT**:

1. **DuckDB jako silnik transformacji kolumnowo-wektorowych**:
   - Agregacje na `1 000 163` wierszach `raw.geolocation` (`median`, `row_number() over (...)`, `regexp_replace`, `strip_accents`) wykonują się w DuckDB w **~0,11 s**, a cała warstwa `transform` (13 modeli) buduje się w **0,35 s**.
   - Wyrażenia SQL w DuckDB natywnie wspierają operacje wymagane przez Olist: precyzyjną arytmetykę `DECIMAL(12, 2)`, funkcje analityczne okienkowe do deterministycznego rozstrzygania remisów oraz serializację `to_json(struct_pack(...))` do audytu odrzutów.
2. **Pełna odtwarzalność i niemutowalność `raw`**:
   - Gdy zmieni się reguła walidacji (np. zmiana progu wagi produktu czy akceptacji statusu zamówienia), w modelu ELT wystarczy zmienić kod SQL w `dbt` i przeliczyć warstwy `transform` i `clean` bezpośrednio z `raw`, bez ponownego pobierania czy przetwarzania plików CSV.
3. **Rozdzielenie odpowiedzialności i testowalność**:
   - `dlt` odpowiada wyłącznie za idempotentną inkrementalną ekstrakcję i ładowanie (`merge` po PK / `replace` dla tabeli bez PK) oraz śledzenie partii w `raw._dlt_loads`.
   - `dbt` zarządza grafem zależności (DAG), wersjonowaną dokumentacją (`schema.yml`), makro-logiką DRY (`normalize_city`, `utc_timestamp`) oraz zautomatyzowaną bramką jakości (`dbt test`).
4. **Spójność bilansowania (`raw == clean + quarantine`)**:
   - Przechowanie wszystkich rekordów (poprawnych i błędnych) w `raw` i `stg_olist__*` pozwala wykonywać pojedyncze zapytania SQL rozliczające co do 1 wiersza i 0,01 BRL sumy `price`, `freight_value` i `payment_value` między wejściem a wyjściem.

---

## 3. Kontrakt techniczny warstwy `transform` (obserwacje implementacyjne)

- **Obsługa stref czasowych UTC**: `dlt` wczytuje kolumny czasowe z PyArrow jako `TIMESTAMPTZ` w UTC. Wszystkie 9 modeli `stg_olist__*` używają makra `utc_timestamp(...)` (`CAST(col AT TIME ZONE 'UTC' AS TIMESTAMP)`), dzięki czemu wartości czasu w `transform` odpowiadają dokładnie zegarowi ściennemu z plików CSV niezależnie od strefy czasowej hosta (`Europe/Warsaw`).
- **Prawdziwy per-wierszowy `_dlt_load_id` z `dlt` (`add_dlt_load_id = true`)**: Ponieważ `pipelines/load_olist.py` przekazuje do `dlt` obiekty `pyarrow.Table`, domyślna konfiguracja `parquet_normalizer` pomija kolumnę `_dlt_load_id`. W `pipelines/load_olist.py` włączono jawnie `dlt.config["normalize.parquet_normalizer.add_dlt_load_id"] = True`, dzięki czemu `dlt` dopisuje prawdziwe per-wierszowe `_dlt_load_id` do każdej tabeli `raw.*` (a przy kolejnych partiach `merge` zachowuje oryginalne `_dlt_load_id` rekordów z Partii 1). Warstwa `staging` przekazuje `_dlt_load_id` dalej do `clean` na potrzeby przyrostowego filtrowania i kolumny `quarantine_records.loaded_at` (łączonej z `raw._dlt_loads`). Kolumna `raw_payload` zawiera wyłącznie oryginalne kolumny biznesowe CSV (bez metadanych `_dlt_*`).
- **Współdzielone makro `normalize_city.sql`**: Zapewnia jedną regułę normalizacji dla `customers`, `sellers` i `geolocation`: `lower(trim(...))` -> `strip_accents(...)` (obsługuje zarówno złożone znaki UTF-8 jak `são`, jak i znaki łączone jak `são`) -> ujednolicenie apostrofów (`´`, `` ` ``, `’`, `‘` -> `'`) -> usunięcie sufiksów kraju/stanu (`, ...`, `/...`, `\...` oraz `-<uf>` ograniczone do 27 kodów stanów Brazylii, aby zachować prawdziwe nazwy typu `xangri-la`) -> redukcja wielokrotnych spacji.

---

## 4. Mapowanie 1:1 problemów z profilowania (`01_profiling.md`) na reguły `transform`

Poniższa tabela mapuje **każdy z 10 problemów** opisanych w sekcji 4 [docs/01_profiling.md](file:///Users/piotrhirkyj/Documents/Obsidian/Studia/Semestr%205/Systemy%20Business%20Intelligence/Laboratoria/Laboratorium%207/szesc-dbt-siedem-dlt/docs/01_profiling.md) na konkretną decyzję architektoniczną (**Naprawa** vs **Kwarantanna** vs **Akceptacja kontekstu biznesowego**) oraz dokładną liczbę rekordów zmierzoną w DuckDB:

| # | Problem z `01_profiling.md` | Model docelowy | Decyzja | Dokładna reguła w `dbt` (`transform`) | Uzasadnienie biznesowe | Zmierzony efekt (pełny zbiór Olist) |
|---:|---|---|---|---|---|---|
| 1 | Dokładne duplikaty całych wierszy w `geolocation` (**261 831** nadmiarowych wierszy) | `int_olist__geolocation_dedup` | **Naprawa** (deduplikacja po walidacji) | Po odfiltrowaniu rekordów spoza Brazylii (`is_valid`), grupowanie po `geolocation_zip_code_prefix`: `median(lat)`, `median(lng)`, deterministyczna dominanta miasta i stanu (`ORDER BY count(*) DESC, value ASC`), plus `source_row_count = COUNT(*)`. | Jeden kod pocztowy ma wiele pomiarów GPS i powtórzeń; `JOIN` po niezagregowanej tabeli powodowałby eksplozję wierszy (fan-out) w `clean_order_items_enriched`. | **1 000 121** poprawnych wierszy zredukowanych do **19 010** unikalnych prefiksów ZIP (`SUM(source_row_count) = 1 000 121`). |
| 2 | Współrzędne geograficzne poza terytorium Brazylii (**42** wiersze) | `stg_olist__geolocation` | **Kwarantanna** | `geolocation_lat IS NULL OR geolocation_lng IS NULL OR geolocation_lat NOT BETWEEN -34.0 AND 5.5 OR geolocation_lng NOT BETWEEN -74.0 AND -34.0` -> kod `OUTSIDE_BRAZIL_BBOX` (+ walidacja formatu ZIP `^[0-9]{5}$` i stanu `^[A-Z]{2}$`). | Punkty w Europie/Azji/USA (`lat` do `45.07`, `lng` do `121.11`) zniekształcają mediany współrzędnych i odległości logistyczne. Usunięcie *przed* agregacją w `int_olist__geolocation_dedup` chroni mediany. | **42** wiersze oznaczone `is_valid = false` (`OUTSIDE_BRAZIL_BBOX`), w tym **5** prefiksów ZIP posiadających wyłącznie błędne punkty. |
| 3 | Niespójna pisownia miast, diakrytyki i doklejony stan (**76 795** / **450** / **33**) | `stg_olist__customers`, `stg_olist__sellers`, `stg_olist__geolocation` | **Naprawa** (zachowanie oryginału + normalizacja) | Zachowanie `*_city_raw` oraz wyliczenie `*_city` makrem `normalize_city(...)`; `UPPER(TRIM(*_state))`; weryfikacja `^[0-9]{5}$` i `^[A-Z]{2}$` (`INVALID_ZIP_CODE_PREFIX`, `INVALID_STATE`). | Różne zapisy tego samego miasta (`são paulo` vs `são paulo`, `santa barbara d´oeste` vs `d'oeste`, `andira-pr`) rozbijają agregacje geograficzne. Zachowanie `*_city_raw` gwarantuje audytowalność. | `geolocation_city`: **8 011 -> 5 962** unikalnych nazw (**73 453** wiersze poprawione); `seller_city`: **611 -> 587** (**29** wierszy poprawionych); `customer_city`: **4 119** bez zmian (`0` odrzutów). |
| 4 | Brakujące nazwy kategorii i metadane opisowe produktów (**610** produktów) | `stg_olist__products` | **Naprawa** (wartość domyślna + flaga) | `COALESCE(NULLIF(LOWER(TRIM(product_category_name)), ''), 'unknown')` oraz flaga `is_category_missing = true`. | Odrzucenie 610 produktów oznaczałoby kaskadowe usunięcie poprawnych finansowo pozycji zamówień. Wartość `'unknown'` zapobiega gubieniu sprzedaży przy `JOIN`. | **610** produktów oznaczonych `is_category_missing = true` (**609** poprawnych w `int_olist__products_translated`, **1** dodatkowo odrzucony w pkt 6). |
| 5 | Kategorie produktów bez angielskiego tłumaczenia (**13** produktów, **2** kategorie) | `int_olist__products_translated` | **Naprawa** (słownik fallback + flaga) | `LEFT JOIN` do `stg_olist__category_translation` (`is_valid`) + jawne mapowanie: `'pc_gamer'` -> `'pc_gamer'`, `'portateis_cozinha_e_preparadores_de_alimentos'` -> `'kitchen_appliances_and_food_preparers'`, `'unknown'` -> `'unknown'`, z flagą `is_fallback_translation = true` dla 2 uzupełnionych kategorii. | `INNER JOIN` powodował utratę 13 produktów i ich sprzedaży, a czysty `LEFT JOIN` zostawiał `NULL` w nazwie angielskiej. | **13** produktów otrzymało jawne tłumaczenie (`is_fallback_translation = true`); **0** wartości `NULL` w `product_category_name_english`. |
| 6 | Niepoprawne parametry fizyczne produktów + literówki w kolumnach (**6** produktów + **2** kolumny) | `stg_olist__products` | **Naprawa** (nazwy) + **Kwarantanna** (parametry) | Zmiana nazw `product_name_lenght` -> `product_name_length`, `product_description_lenght` -> `product_description_length`. Kwarantanna gdy `product_id IS NULL` (`MISSING_PRODUCT_ID`) lub którykolwiek z parametrów (`weight_g`, `length_cm`, `height_cm`, `width_cm`) jest `NULL` lub `<= 0` (`INVALID_PHYSICAL_DIMENSIONS`). | Literówki psuły kontrakt schematu, a zerowa lub brakująca masa/wymiary (2 `NULL`, 4 `weight_g = 0`) uniemożliwiają wyliczenie gęstości i kosztów frachtu. | **6** produktów oznaczonych `is_valid = false` (`INVALID_PHYSICAL_DIMENSIONS`). |
| 7 | Dostarczone zamówienia bez daty dostawy lub dat pośrednich (**8** bez `delivered_customer_date`, **14** bez `approved_at`, **2** bez `carrier_date`) | `stg_olist__orders` | **Kwarantanna** (brak dostawy) + **Flaga** (daty pośrednie) | Kwarantanna: `order_status = 'delivered' AND order_delivered_customer_date IS NULL` -> `DELIVERED_WITHOUT_DELIVERY_DATE`. Braki daty dostawy przy statusach != `delivered` (`2 957`) pozostają `NULL` (`is_valid = true`). Flaga `is_missing_intermediate_timestamp = true` dla `delivered` bez `approved_at` lub `carrier_date`. | Zamówienie oznaczone jako `delivered` bez daty dostawy nie pozwala policzyć `lead time` ani SLA, natomiast zamówienia `shipped`/`canceled`/`unavailable` naturalnie nie mają dostawy. | **8** zamówień odrzuconych (`DELIVERED_WITHOUT_DELIVERY_DATE`); **15** poprawnych zamówień oznaczonych flagą `is_missing_intermediate_timestamp = true` (łącznie **16** z 1 odrzuconym). |
| 8 | Odwrócona chronologia etapów realizacji (**1 359** `carrier < approved`, **23** `customer < carrier`) | `stg_olist__orders` | **Kwarantanna** (`customer < carrier/purchase`) + **Flaga** (`carrier < approved`) | Kwarantanna: `order_delivered_customer_date < order_purchase_timestamp` (`DELIVERED_BEFORE_PURCHASE`) oraz `order_delivered_customer_date < order_delivered_carrier_date` (`DELIVERED_BEFORE_CARRIER`). Zachowanie + flaga `is_carrier_before_approved = true` gdy `order_delivered_carrier_date < order_approved_at`. | Dostarczenie klientowi przed nadaniem u przewoźnika lub przed zakupem jest fizycznie niemożliwe (błąd dat). Natomiast `carrier < approved` wynika z asynchronicznego księgowania płatności (np. `boleto`) — odrzucenie zniekształciłoby przychód o ~1,4% zamówień. | **23** zamówienia odrzucone (`DELIVERED_BEFORE_CARRIER`), **0** `DELIVERED_BEFORE_PURCHASE`; **1 359** poprawnych zamówień oznaczonych flagą `is_carrier_before_approved = true`. |
| 9 | Płatności `0.0`, `not_defined` lub `0` rat (**9** z `value <= 0`, **3** `not_defined`, **2** z `installments <= 0`) | `stg_olist__order_payments` | **Kwarantanna** (z kodyfikacją wieloprzyczynową) | Rzutowanie `payment_value` na `DECIMAL(12, 2)`. Kody rozdzielane `|`: `UNDEFINED_PAYMENT_TYPE` (`payment_type IS NULL OR = 'not_defined'`), `NON_POSITIVE_PAYMENT` (`payment_value IS NULL OR <= 0`), `INVALID_PAYMENT_INSTALLMENTS` (`payment_installments IS NULL OR <= 0`). Po odfiltrowaniu agregacja w `int_olist__order_payments_agg`. | Płatności zerowe, niezdefiniowane i bezratowe psują statystyki metod płatności. Rozdzielenie kodów przez `|` zachowuje pełną diagnozę dla 3 rekordów łączących `not_defined` i `0.00`. Zachowanie w `staging` zapewnia 100% bilansu kwot z `raw`. | **11** wierszy odrzuconych (**6** `NON_POSITIVE_PAYMENT`, **3** `UNDEFINED_PAYMENT_TYPE|NON_POSITIVE_PAYMENT`, **2** `INVALID_PAYMENT_INSTALLMENTS`); `99 435` zamówień w `int_olist__order_payments_agg` (suma `16 008 683.49`). |
| 10 | Niejednoznaczność PK w recenzjach (**789** powtórzonych `review_id`, **814** nadmiarowych wierszy) oraz puste komentarze | `stg_olist__order_reviews`, `int_olist__order_reviews_agg` | **Akceptacja modelu + agregacja** | Przyjęcie złożonego PK `(review_id, order_id)`. Zamiana pustych napisów komentarza na `NULL` + flaga `has_comment`. Kwarantanna tylko przy `MISSING_PRIMARY_KEY`, `INVALID_REVIEW_SCORE` (`NOT BETWEEN 1 AND 5`) lub `ANSWER_BEFORE_CREATION`. W `intermediate` agregacja do 1 wiersza na `order_id` (`avg_review_score`, `review_count`, `latest_review_creation_date`). | Współdzielone `review_id` wynika z jednego formularza oceny dla zamówienia koszykowego podzielonego na kilka `order_id`, a brak komentarza jest opcjonalny w Olist. | **0** wierszy odrzuconych (`99 224` poprawnych, `42 697` z komentarzem); po agregacji **98 673** unikalnych `order_id`. |

### Uwagi uzupełniające do reguł:
- **`stg_olist__order_items`**: rzutowanie `price` i `freight_value` do `DECIMAL(12, 2)`; kwarantanna dla `MISSING_PRIMARY_KEY`, `INVALID_PRICE` (`<= 0`) i `NEGATIVE_FREIGHT` (`< 0`), przy czym **`freight_value = 0.00` jest akceptowane** jako darmowa dostawa (**0** wierszy odrzuconych na **112 650**).
- **Kontekst `customer_id` vs `customer_unique_id` i `orders` bez pozycji**: zgodnie z ustaleniami z profilowania, `2 997` powtarzających się klientów (`customer_unique_id`) oraz `775` zamówień bez pozycji (głównie `unavailable`/`canceled`) i `1` zamówienie `delivered` bez płatności **nie są odrzucane** na poziomie `staging`, ponieważ odzwierciedlają poprawny model biznesowy lub braki po stronie powiązanych tabel (widoczne na `LEFT JOIN` w raportach).

---

## 5. Podsumowanie zmierzonych wolumenów w warstwie `transform`

### 5.1. Modele `staging` (`stg_olist__*`)

| Model `transform` | Wiersze `raw` | Wiersze `stg` | Poprawne (`is_valid = true`) | Odrzucone (`is_valid = false`) | Kody `rejection_reason` |
|---|---:|---:|---:|---:|---|
| `stg_olist__orders` | 99 441 | 99 441 | 99 410 | 31 | `DELIVERED_BEFORE_CARRIER` (23), `DELIVERED_WITHOUT_DELIVERY_DATE` (8) |
| `stg_olist__order_items` | 112 650 | 112 650 | 112 650 | 0 | — |
| `stg_olist__products` | 32 951 | 32 951 | 32 945 | 6 | `INVALID_PHYSICAL_DIMENSIONS` (6) |
| `stg_olist__customers` | 99 441 | 99 441 | 99 441 | 0 | — |
| `stg_olist__sellers` | 3 095 | 3 095 | 3 095 | 0 | — |
| `stg_olist__category_translation` | 71 | 71 | 71 | 0 | — |
| `stg_olist__geolocation` | 1 000 163 | 1 000 163 | 1 000 121 | 42 | `OUTSIDE_BRAZIL_BBOX` (42) |
| `stg_olist__order_payments` | 103 886 | 103 886 | 103 875 | 11 | `NON_POSITIVE_PAYMENT` (6), `UNDEFINED_PAYMENT_TYPE|NON_POSITIVE_PAYMENT` (3), `INVALID_PAYMENT_INSTALLMENTS` (2) |
| `stg_olist__order_reviews` | 99 224 | 99 224 | 99 224 | 0 | — |
| **Suma** | **1 550 922** | **1 550 922** | **1 550 832** | **90** | **100% zachowania wierszy (`assert_staging_preserves_raw_row_counts` PASS)** |

### 5.2. Modele `intermediate` (`int_olist__*`)

| Model `transform` | Liczba wierszy | Ziarno / Klucz | Kluczowa gwarancja deterministyczności |
|---|---:|---|---|
| `int_olist__geolocation_dedup` | 19 010 | `geolocation_zip_code_prefix` | Mediana `lat`/`lng`; dominanta miasta i stanu z remisem rozstrzyganym alfabetycznie (`count DESC, value ASC`); `SUM(source_row_count) = 1 000 121`. |
| `int_olist__products_translated` | 32 945 | `product_id` | `0` braków `product_category_name_english`; `609` z `'unknown'`; `13` z `is_fallback_translation = true`. |
| `int_olist__order_payments_agg` | 99 435 | `order_id` | `primary_payment_type` wybierany wg `payment_value DESC, payment_sequential ASC`; suma `total_payment_value = 16 008 683.49`. |
| `int_olist__order_reviews_agg` | 98 673 | `order_id` | Średnia ocena `avg_review_score`, liczba recenzji `review_count`, najnowsza data `latest_review_creation_date`. |
