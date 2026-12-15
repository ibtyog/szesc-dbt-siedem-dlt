# Specyfikacja techniczna projektu `szesc-dbt-siedem-dlt`

Projekt realizuje kompletny, powtarzalny proces **ELT** dla zbioru **Brazilian E-Commerce Public Dataset by Olist** (wszystkie 9 plików CSV) na potrzeby **Laboratorium 7 – Systemy Business Intelligence**.

---

## 1. Architektura procesu (ELT) i stack technologiczny

- **Extract & Load (`dlt`)**: ładuje surowe pliki CSV bez żadnych modyfikacji biznesowych do schematu `raw` w bazie docelowej DuckDB, inferując schematy tabel i obsługując przyrostowe ładowanie (`merge` po kluczu głównym).
- **Transform, Profile & Test (`dbt-core` + `dbt-duckdb`)**: wykonuje profilowanie warstwy `raw` (`data-mie/dbt_profiler`), deklaratywną walidację (`metaplane/dbt_expectations` + testy wbudowane i singularne `dbt`), czyszczenie, standaryzację, kwarantannę błędnych rekordów oraz integrację w warstwach `transform` i `clean` bezpośrednio w silniku bazy docelowej.
- **Baza docelowa (`DuckDB`)**: lokalny plik `data/olist.duckdb` (zgodnie z instrukcją: *„DuckDB może jednak pełnić rolę bazy docelowej”* — nie jest głównym narzędziem procesu, lecz docelową bazą analityczną dla `dlt` i `dbt`).
- **Uzasadnienie wyboru ELT (vs ETL)**: transformacje odbywają się **po załadowaniu** surowych danych do bazy docelowej (`raw`), w oparciu o SQL kompilowany przez `dbt`. Daje to pełny audyt `raw` vs `clean`, możliwość wielokrotnego przeliczania reguł bez ponownego parsowania plików źródłowych oraz wersjonowanie logiki i lineage w `dbt`.

```mermaid
flowchart LR
    subgraph SRC["Pliki źródłowe (CSV)"]
        CSV["9 plików Olist<br/>(pełne lub batch_1 / batch_2)"]
    end

    subgraph EL["Extract & Load (dlt)"]
        DLT["pipelines/load_olist.py<br/>merge / replace + schema inference"]
    end

    subgraph DUCK["Baza docelowa: DuckDB (data/olist.duckdb)"]
        RAW["Warstwa RAW (schemat: raw)<br/>9 tabel 1:1 bez zmian"]
        PROF["Profilowanie & Audyt RAW<br/>dbt_profiler + dbt_expectations (warn)"]
        TRF["Warstwa TRANSFORM (schemat: transform)<br/>staging (czyszczenie, typy, flagi)<br/>+ intermediate (walidacja, integracja)"]
        CLN["Warstwa CLEAN (schemat: clean)<br/>8 oczyszczonych encji<br/>+ clean_order_items_enriched"]
        QUAR["Kwarantanna (schemat: clean)<br/>quarantine_records<br/>(z rejection_reason)"]
        TEST["Bramka jakości CLEAN<br/>dbt test + dbt_expectations (error)<br/>+ bilans liczb i sum przed/po"]
    end

    CSV --> DLT --> RAW
    RAW --> PROF
    RAW --> TRF
    TRF --> CLN
    TRF --> QUAR
    CLN --> TEST
    QUAR --> TEST
```

> **Uwaga dot. modelowania**: zgodnie z instrukcją Lab 07 nie projektujemy sztucznego modelu wielowymiarowego / schematu gwiazdy — warstwa `clean` dostarcza znormalizowane oczyszczone encje, jedną szeroką tabelę zintegrowaną gotową do analizy oraz tabelę kwarantanny.

---

## 2. Docelowa struktura repozytorium

```text
szesc-dbt-siedem-dlt/
├── pyproject.toml
├── uv.lock
├── Makefile                          # Uruchamianie 1 komendą (bonus Zad. 4)
├── README.md                         # Instrukcja instalacji i uruchomienia
├── data/
│   ├── raw/                          # 9 surowych CSV (ignorowane w git)
│   ├── batches/                      # Wygenerowane batch_1 (<=2017) i batch_2 (>=2018)
│   └── olist.duckdb                  # Baza docelowa DuckDB (ignorowana w git)
├── pipelines/
│   ├── __init__.py
│   ├── split_batches.py              # Podział danych na batch_1 i batch_2 (Zad. 4)
│   ├── load_olist.py                 # Pipeline dlt ładujący RAW (full / batch_1 / batch_2)
│   └── verify_pipeline.py            # Automatyzacja weryfikacji liczb, sum i idempotentności
├── dbt_project/
│   ├── dbt_project.yml
│   ├── profiles.yml                  # Lokalny profil DuckDB (ścieżka względna do data/olist.duckdb)
│   ├── packages.yml                  # metaplane/dbt_expectations, data-mie/dbt_profiler
│   ├── models/
│   │   ├── sources.yml               # Definicja 9 tabel raw + testy diagnostyczne (severity: warn)
│   │   ├── profiling/                # Modele dbt_profiler dla wszystkich 9 tabel RAW (Zad. 1)
│   │   ├── transform/
│   │   │   ├── staging/              # stg_olist__* (typy, trimming, normalizacja, flagi walidacji)
│   │   │   └── intermediate/         # int_olist__* (deduplikacja, agregacje, mapowanie błędów)
│   │   └── clean/
│   │       ├── schema.yml            # Testy PK, FK, dbt_expectations (severity: error)
│   │       ├── clean_orders.sql
│   │       ├── clean_order_items.sql
│   │       ├── clean_products.sql
│   │       ├── clean_customers.sql
│   │       ├── clean_sellers.sql
│   │       ├── clean_order_payments.sql
│   │       ├── clean_order_reviews.sql
│   │       ├── clean_geolocation.sql
│   │       ├── clean_order_items_enriched.sql   # Tabela zintegrowana (Zad. 3.2)
│   │       └── quarantine_records.sql           # Jednolita kwarantanna z przyczyną (Zad. 3.3)
│   └── tests/                        # Testy singularne (bilans liczności/sum, kontekst biznesowy)
└── docs/
    ├── SPEC.md                       # Niniejsza specyfikacja
    ├── 01_profiling.md               # Wyniki Zadania 1 + tabela min. 5 problemów + 2-min plan
    ├── 02_design_and_rules.md        # Schemat ELT + uzasadnienie + reguły transformacji (Zad. 2)
    ├── 03_verification_and_batches.md# Wyniki weryfikacji przed/po + testy Zadania 4
    └── 04_demo_runbook.md            # Scenariusz 15-min prezentacji i 6-min demo na żywo (Zad. 5)
```

---

## 3. Zakres danych (9 plików Olist) i strategia ładowania w `dlt`

Wszystkie 9 plików CSV trafia do schematu `raw` **bez usuwania wierszy i bez modyfikacji wartości** (zgodnie z Zad. 1 pkt 1). Do szybkiego wczytywania CSV (w szczególności ~1 mln wierszy `geolocation`) dodajemy `pyarrow` jako zależność w `uv`.

| Plik źródłowy | Tabela w `raw` | Rola w Lab 07 | Podział na partie (Zad. 4) | Strategia `dlt` (`write_disposition`) | Klucz `primary_key` w `dlt` |
|---|---|---|---|---|---|
| `olist_orders_dataset.csv` | `raw.orders` | Obowiązkowy | Tak (`order_purchase_timestamp`) | `merge` | `order_id` |
| `olist_order_items_dataset.csv` | `raw.order_items` | Obowiązkowy | Tak (po `order_id` z `orders`) | `merge` | `["order_id", "order_item_id"]` |
| `olist_products_dataset.csv` | `raw.products` | Obowiązkowy | Referencyjny (pełny w obu partiach) | `merge` | `product_id` |
| `olist_customers_dataset.csv` | `raw.customers` | Obowiązkowy | Tak (po `customer_id` z `orders`) | `merge` | `customer_id` |
| `product_category_name_translation.csv` | `raw.category_translation` | Obowiązkowy | Referencyjny (pełny) | `merge` | `product_category_name` |
| `olist_geolocation_dataset.csv` | `raw.geolocation` | Bonus (Zad. 4) | Referencyjny (pełny) | `replace` *(brak naturalnego PK + celowe zachowanie duplikatów w RAW)* | — |
| `olist_order_payments_dataset.csv` | `raw.order_payments` | Rozszerzenie | Tak (po `order_id` z `orders`) | `merge` | `["order_id", "payment_sequential"]` |
| `olist_order_reviews_dataset.csv` | `raw.order_reviews` | Rozszerzenie | Tak (po `order_id` z `orders`) | `merge` | `["review_id", "order_id"]` *(zweryfikować przy profilowaniu)* |
| `olist_sellers_dataset.csv` | `raw.sellers` | Rozszerzenie | Referencyjny (pełny) | `merge` | `seller_id` |

> **Dlaczego `replace` dla `raw.geolocation`?** W surowym pliku brak unikalnego identyfikatora wiersza, a ponad 25% wierszy to dokładne duplikaty. Użycie `append` łamałoby idempotentność przy re-runie, a deduplikacja w `dlt` naruszyłaby zasadę „RAW bez zmian”. `replace` dla tej jednej statycznej tabeli referencyjnej zachowuje 100% surowych rekordów i pełną idempotentność.
>
> **Uwaga na kody pocztowe przy wczytywaniu CSV**: brazylijskie prefiksy kodów pocztowych (`*_zip_code_prefix`) mają wiodące zera (np. `"01037"`). Czytnik `pyarrow` w `load_olist.py` musi wymusić dla nich typ tekstowy (`string`), żeby nie obciąć wiodących zer już przy ładowaniu do `raw`.

---

## 4. Profilowanie i wykrywanie problemów (Zadanie 1)

Realizowane **natywnie w `dlt + dbt`** (bez ręcznego profilowania czystym DuckDB):

1. **Schemat i typy źródłowe**: `dlt` inferuje strukturę podczas ładowania `raw` (zapisany schemat w `.dlt/schemas/`).
2. **Statystyki kolumn (Zad. 1 pkt 2 i 3a–d)**: pakiet `data-mie/dbt_profiler` (`>=1.0.0`) uruchomiony w `dbt` dla każdej z 9 tabel `raw.*` -> liczba wierszy, kolumny, typy danych, `% null`, liczba wartości unikalnych, `min`, `max`, `avg`, `median`.
3. **Reguły diagnostyczne na `raw` (Zad. 1 pkt 3b–e)**: w `models/sources.yml` z `severity: warn` przy użyciu wbudowanych testów `dbt` oraz `metaplane/dbt_expectations` (`>=0.10.0`):
   - unikalność kandydatów na PK (w tym klucze złożone `expect_compound_columns_to_be_unique`),
   - wykrywanie dokładnych duplikatów całych wierszy,
   - brakujące wartości i puste ciągi znaków,
   - walidacja zakresów liczbowych (`price`, `freight_value`, `product_weight_g`, wymiary, `payment_value`, `review_score`, współrzędne geograficzne w bounding-box Brazylii),
   - kolejność znaczników czasu (`purchase <= approved <= delivered_carrier <= delivered_customer`),
   - integralność wszystkich relacji FK między 9 tabelami (`relationships`), w tym pokrycie tłumaczeń kategorii produktów,
   - analiza niespójności tekstowych (diakrytyki i spacje w `city`, wielkość liter w `state`, literówki w kolumnach `product_name_lenght` / `product_description_lenght`).
4. **Kontekst biznesowy (kluczowa uwaga z Zad. 1)**: osobny model/zapytanie audytowe w `dbt` rozbijające braki dat dostawy po `order_status`, powtórzenia `customer_unique_id` vs `customer_id`, wielokrotne płatności na zamówienie (`payment_sequential`), oraz brak komentarzy tekstowych przy ocenach gwiazdkowych.
5. **Wynik Zadania 1**: po uruchomieniu Etapu 1 generujemy [docs/01_profiling.md](file:///Users/piotrhirkyj/Documents/Obsidian/Studia/Semestr%205/Systemy%20Business%20Intelligence/Laboratoria/Laboratorium%207/szesc-dbt-siedem-dlt/docs/01_profiling.md) z dokładnymi liczbami, tabelą **co najmniej 5 (docelowo 8–10) realnych problemów** w układzie wymaganym przez PDF (`problem | plik i kolumna | liczba rekordów | wpływ na dalszą analizę | proponowane postępowanie`) oraz gotowym 2-minutowym podsumowaniem pod Zajęcia 1.

---

## 5. Warstwy `TRANSFORM`, `CLEAN` i kwarantanna (Zadania 2 i 3)

### 5.1. Zasady transformacji (ostateczne liczby i progi zatwierdzamy po Etapie 1)
- **Standaryzacja nazw i typów (`transform/staging`)**:
  - naprawa źródłowych literówek w nazwach kolumn (`product_name_lenght` -> `product_name_length`, `product_description_lenght` -> `product_description_length`),
  - jawne rzutowanie typów (`TIMESTAMP`, `DECIMAL(12,2)` dla kwot pieniężnych, `INTEGER`, `VARCHAR`),
  - normalizacja tekstów (`TRIM`, standaryzacja wielkości liter kodów stanów `UPPER`, ujednolicenie nazw miast z usunięciem nadmiarowych spacji i niespójnych diakrytyków w `geolocation`/`customers`/`sellers`).
- **Obsługa braków z uwzględnieniem kontekstu biznesowego**:
  - brak `order_delivered_customer_date` dla statusów innych niż `delivered` -> pozostaje `NULL` (nie jest błędem),
  - brak `product_category_name` -> `'unknown'` (z flagą `is_category_missing = true`),
  - kategorie bez tłumaczenia w `product_category_name_translation` -> uzupełnienie słownikiem fallback + jawna flaga w audycie,
  - brak `review_comment_title` / `review_comment_message` -> `NULL` (komentarz opcjonalny).
- **Deduplikacja**:
  - `geolocation`: odfiltrowanie współrzędnych spoza obszaru Brazylii (do kwarantanny), następnie agregacja do jednego deterministycznego rekordu na `geolocation_zip_code_prefix` (mediana `lat`/`lng`, najczęstsza znormalizowana nazwa miasta i stan) — z zachowaniem liczby zredukowanych duplikatów do raportu weryfikacji.
  - `order_reviews` (jeśli profilowanie potwierdzi zduplikowane `review_id` lub konflikty): jawna reguła wyboru najnowszego rekordu + odrzucenie/oznaczenie duplikatu.

### 5.2. Kwarantanna (`clean.quarantine_records`) — Zad. 3 pkt 3
Żaden rekord odrzucony na walidacji nie znika po cichu. Trafia do `clean.quarantine_records` o wspólnym schemacie:
- `quarantine_id` (deterministyczny klucz),
- `source_table` (np. `raw.orders`, `raw.products`, `raw.geolocation`),
- `record_key` (klucz źródłowy rekordu),
- `rejection_reason` (czytelny kod przyczyny, np. `DELIVERED_WITHOUT_DELIVERY_DATE`, `DELIVERED_BEFORE_PURCHASE`, `NON_POSITIVE_WEIGHT`, `INVALID_PRICE`, `OUTSIDE_BRAZIL_BBOX`, `ORPHAN_FOREIGN_KEY`),
- `raw_payload` (JSON z oryginalnymi wartościami wiersza),
- `loaded_at` (znacznik czasu z `dlt`).

*(Konkretna lista reguł kwalifikujących do kwarantanny vs naprawy zostanie doprecyzowana wspólnie po obejrzeniu wyników profilowania w Etapie 1.)*

### 5.3. Warstwa `CLEAN` — Zad. 3 pkt 2 i 4
1. **8 oczyszczonych encji**:
   - `clean.clean_orders` (PK: `order_id`, FK: `customer_id`),
   - `clean.clean_order_items` (PK: `(order_id, order_item_id)`, FK: `order_id`, `product_id`, `seller_id`),
   - `clean.clean_products` (PK: `product_id`, z dołączonym angielskim tłumaczeniem kategorii),
   - `clean.clean_customers` (PK: `customer_id`, opcjonalnie wzbogacone o współrzędne ze zdeduplikowanego `clean_geolocation`),
   - `clean.clean_sellers` (PK: `seller_id`, ze współrzędnymi z `clean_geolocation`),
   - `clean.clean_order_payments` (PK: `(order_id, payment_sequential)`, FK: `order_id`),
   - `clean.clean_order_reviews` (PK: `(review_id, order_id)`, FK: `order_id`),
   - `clean.clean_geolocation` (PK: `zip_code_prefix`, 1 wiersz na kod pocztowy).
2. **1 szeroka tabela zintegrowana** (`clean.clean_order_items_enriched`):
   - poziom szczegółowości: pozycja zamówienia `(order_id, order_item_id)`,
   - łączy `clean_order_items` + `clean_orders` + `clean_products` (z angielską nazwą kategorii) + `clean_customers` + `clean_sellers` + `clean_geolocation` (współrzędne klienta i sprzedawcy) + zagregowane na poziomie zamówienia `payments` (`total_payment_value`, `payment_types_count`) i `reviews` (`avg_review_score`),
   - zapewnia brak duplikacji kwot `price` i `freight_value` przy dołączaniu tabel 1:N (`payments`/`reviews` są najpierw agregowane do 1 wiersza na `order_id`).
3. **Kwarantanna**: `clean.quarantine_records`.

### 5.4. Weryfikacja wyniku — Zad. 3 pkt 5
Realizowana przez `dbt test` (testy wbudowane + `dbt_expectations` z `severity: error` + testy singularne) oraz raport `pipelines/verify_pipeline.py`:
- **Bilans liczności**: `count(raw) == count(clean) + count(quarantine)` (dla tabel z deduplikacją jawnie: `count(raw) == count(clean) + count(quarantine) + count(deduplicated)`).
- **Bilans kwot**: porównanie `SUM(price)`, `SUM(freight_value)`, `SUM(payment_value)` między `raw`, `clean` i `quarantine` (różnica `raw - clean` musi równać się dokładnie sumie wartości z `quarantine`).
- **Integralność**: `unique` + `not_null` na każdym PK w `clean`, `relationships` na każdym FK.

---

## 6. Powtarzalność, partie 1/2 i idempotentność (Zadanie 4)

1. **Podział na partie (`pipelines/split_batches.py`)**:
   - `data/batches/batch_1/`: `orders` gdzie `order_purchase_timestamp <= '2017-12-31 23:59:59'` oraz dopasowane po `order_id`/`customer_id` rekordy `order_items`, `order_payments`, `order_reviews`, `customers` + pełne tabele referencyjne (`products`, `sellers`, `category_translation`, `geolocation`).
   - `data/batches/batch_2/`: `orders` gdzie `order_purchase_timestamp >= '2018-01-01 00:00:00'` oraz dopasowane rekordy `order_items`, `order_payments`, `order_reviews`, `customers` + pełne tabele referencyjne.
2. **Ładowanie przyrostowe w `dlt` + `dbt`**:
   - `dlt`: `write_disposition="merge"` z kluczem głównym dla tabel transakcyjnych i wymiarowych (oraz `replace` dla statycznego słownika `geolocation`).
   - `dbt`: modele warstwy `clean` dla encji transakcyjnych (`clean_orders`, `clean_order_items`, `clean_order_payments`, `clean_order_reviews`, `clean_order_items_enriched`) skonfigurowane jako `materialized='incremental'` z `unique_key` oraz `incremental_strategy='delete+insert'` (najbardziej przewidywalna strategia w `dbt-duckdb`), filtrujące nowe/zaktualizowane rekordy po `_dlt_load_id` / znaczniku czasu.
3. **Scenariusz testowy (zautomatyzowany jedną komendą `make test-idempotency`)**:
   - Krok A: czysty start -> uruchomienie dla `batch_1` -> zapis snapshotu metryk (liczności + sumy).
   - Krok B: uruchomienie dla `batch_2` -> sprawdzenie, że wynik zawiera obie partie bez duplikatów i jest tożsamy z sumą `batch_1 + batch_2`.
   - Krok C: **ponowne uruchomienie `batch_2`** -> asercja, że wszystkie liczności w `raw`, `clean`, `quarantine` oraz sumy `price`, `freight_value`, `payment_value` są **identyczne co do grosza i wiersza**.

---

## 7. Macierz zgodności z wymaganiami `LAB_07.pdf`

| Wymaganie z `LAB_07.pdf` | Realizacja w projekcie | Status / Uwagi |
|---|---|---|
| Narzędzie z listy (`dlt + dbt`), nie Power Query / DuckDB jako główne narzędzie | `dlt` (E+L) + `dbt` (T, profilowanie, walidacja); DuckDB wyłącznie jako baza docelowa (jawnie dozwolone na str. 1) | Zgodne 100% |
| 5 plików obowiązkowych Olist + opcjonalnie `geolocation` | Wszystkie 9 plików Olist (5 obowiązkowych + `geolocation` + `payments`, `reviews`, `sellers`) | Zgodne + rozszerzenie |
| **Zad. 1.1**: Wczytanie plików bez zmian | `dlt` ładuje 9 CSV 1:1 do `raw.*` bez filtrowania i modyfikacji | Zgodne |
| **Zad. 1.2**: Liczba wierszy, kolumny, typy, PK dla każdego pliku | Schemat `dlt` + `dbt_profiler` na wszystkich 9 tabelach `raw` -> `docs/01_profiling.md` | Zgodne |
| **Zad. 1.3**: Braki, duplikaty (wierszy i ID), formaty/nazwy, nietypowe liczby, zgodność FK | `dbt_profiler` + `metaplane/dbt_expectations` (`severity: warn`) + testy singularne FK | Zgodne |
| **Zad. 1.4**: Tabela min. 5 problemów (`problem – plik i kolumna – liczba rekordów – wpływ – postępowanie`) + kontekst biznesowy | Tabela w `docs/01_profiling.md` + sekcja analizy kontekstu (`order_status`, `customer_unique_id` itd.) + 2-min plan na Zajęcia 1 | Zgodne |
| **Zad. 2.1**: Schemat przepływu min. 3 warstwy (`RAW`, `TRANSFORM`, `CLEAN`) | Diagram Mermaid + opisy warstw w `docs/02_design_and_rules.md` | Zgodne |
| **Zad. 2.2**: Określenie ETL vs ELT i uzasadnienie | Jawne uzasadnienie ELT (transformacje przez `dbt` wewnątrz DuckDB) | Zgodne |
| **Zad. 2.3**: Reguła transformacji + uzasadnienie dla każdego problemu z Zad. 1 | Mapowanie 1:1 każdego problemu z Zad. 1 na regułę w `docs/02_design_and_rules.md` | Zgodne |
| **Zad. 2 (uwaga)**: Brak wymogu schematu gwiazdy | Świadomie brak sztucznego schematu gwiazdy — czyste encje + zintegrowana tabela | Zgodne |
| **Zad. 3.1**: Implementacja transformacji z Zad. 2 | Modele `dbt` w `models/transform/` i `models/clean/` | Zgodne |
| **Zad. 3.2**: Integracja `order_items+orders+products`, `orders+customers`, `products+translation` (+ sprawdzenie nieprzetłumaczonych kategorii) | `clean_order_items_enriched` + dedykowane sprawdzenie brakujących tłumaczeń + integracja pozostałych 4 tabel | Zgodne |
| **Zad. 3.3**: Odrzucone rekordy nie znikają — osobna tabela/plik z przyczyną odrzucenia | `clean.quarantine_records` z `source_table`, `record_key`, `rejection_reason`, `raw_payload` | Zgodne |
| **Zad. 3.4**: Zapis w bazie docelowej (DuckDB) jako jedna lub kilka powiązanych tabel | Schemat `clean` w `data/olist.duckdb` (8 encji + `clean_order_items_enriched` + `quarantine_records`) | Zgodne |
| **Zad. 3.5**: Porównanie liczb rekordów i sum (`price`, `freight_value`) przed/po, unikalność PK i poprawność FK | `dbt test` (`severity: error`) + raport bilansowy `pipelines/verify_pipeline.py` -> `docs/03_verification_and_batches.md` | Zgodne |
| **Zad. 4.1**: Podział na partię 1 (`<= 31.12.2017`) i partię 2 (`>= 01.01.2018`) wg `order_purchase_timestamp` | `pipelines/split_batches.py` tnie `orders` + powiązane tabele transakcyjne (`order_items`, `payments`, `reviews`, `customers`) | Zgodne |
| **Zad. 4.2**: Uruchomienie partii 1 -> partii 2 -> wynik zawiera obie bez duplikatów | `dlt merge` + `dbt incremental` (`delete+insert`), weryfikacja automatyczna | Zgodne |
| **Zad. 4.3**: Ponowne uruchomienie tej samej partii -> wynik bez zmian | Zautomatyzowany test idempotentności (`batch_2` x2) | Zgodne |
| **Zad. 4.4**: Opis obsługi ładowania przyrostowego i re-runu | Sekcja w `docs/03_verification_and_batches.md` opisująca `dlt` state/merge i `dbt` incremental | Zgodne |
| **Zad. 4 (opcjonalne)**: Automatyzacja 1 poleceniem lub deduplikacja `geolocation` | Realizujemy **oba**: `Makefile` (1 komenda) + deduplikacja i integracja `geolocation` | Zgodne (2/2 bonusy) |
| **Zad. 5**: Demo na żywo (uruchomienie partii 2 + porównanie przed/po) + 15-min podział ról | `docs/04_demo_runbook.md` z komendami krok po kroku i podziałem na 3–4 osoby | Zgodne |
| **ePortal**: Bez oczyszczonych danych wynikowych (odtwarzalne przez uruchomienie procesu) | `.gitignore` blokuje `.duckdb` i CSV; proces odtwarza całość z `data/raw/` jedną komendą | Zgodne |

---

## 8. Plan realizacji (2 etapy)

1. **Etap 1 — Wczytanie `RAW` i profilowanie (Zadanie 1)**:
   - Dodanie `pyarrow` w `uv`, napisanie `pipelines/load_olist.py` (`dlt` -> `raw.*` dla 9 plików).
   - Inicjalizacja `dbt_project/` z pakietami `data-mie/dbt_profiler` i `metaplane/dbt_expectations`.
   - Uruchomienie `dlt` load + profilowania i testów diagnostycznych na `raw`.
   - Przegląd realnych liczb z użytkownikiem i zatwierdzenie konkretnych reguł naprawy vs kwarantanny.
2. **Etap 2 — Implementacja pełnego ELT, partii 1/2 i dokumentacji (Zadania 2–5)**:
   - Implementacja `models/transform/` i `models/clean/` (encje, `clean_order_items_enriched`, `quarantine_records`) + `dbt test` (`severity: error`).
   - Implementacja `split_batches.py`, trybu `incremental`, `verify_pipeline.py` i `Makefile`.
   - Pełne uruchomienie testu `batch_1 -> batch_2 -> batch_2` i zapisanie realnych wyników do `docs/01_profiling.md`, `docs/02_design_and_rules.md`, `docs/03_verification_and_batches.md`, `docs/04_demo_runbook.md` oraz aktualizacja `README.md`.
