# szesc-dbt-siedem-dlt

Kompletny, w pełni powtarzalny proces **ELT** dla zbioru [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (wszystkie **9 plików CSV**, `1 550 922` rekordów), zrealizowany w ramach **Laboratorium 7 – Systemy Business Intelligence**.

Pipeline rozdziela etap ekstrakcji i ładowania (**`dlt`** -> warstwa `raw`) od profilowania, standaryzacji, deduplikacji, kwarantanny i walidacji jakości (**`dbt-core` + `dbt-duckdb`** -> warstwy `transform` i `clean`) w lokalnej bazie docelowej **DuckDB** (`data/olist.duckdb`).

---

## Architektura i główne wyniki

- **Warstwa `raw` (`dlt`)**: ładuje 9 plików CSV 1:1 bez modyfikacji wartości biznesowych (`merge` po PK dla 8 tabel oraz `replace` dla pozbawionej PK tabeli `geolocation`; z wymuszeniem `VARCHAR` dla kodów pocztowych z wiodącymi zerami oraz per-wierszowym `_dlt_load_id`).
- **Warstwa `transform` (`dbt`)**:
  - `9` widoków `stg_olist__*` (zachowanie 100% wierszy z `raw`, konwersja czasów do UTC, naprawa literówek w nazwach kolumn, normalizacja nazw miast makrem `normalize_city`, serializacja `raw_payload` JSON, deterministyczne flagi `is_valid` i `rejection_reason`),
  - `4` tabele `int_olist__*` (deduplikacja `geolocation` do mediany po prefiksie ZIP, tłumaczenie kategorii produktów z fallbackiem dla 2 brakujących kategorii, agregacja płatności i recenzji do poziomu `order_id`).
- **Warstwa `clean` (`dbt`)**:
  - `8` oczyszczonych encji (`clean_orders`, `clean_order_items`, `clean_products`, `clean_customers`, `clean_sellers`, `clean_order_payments`, `clean_order_reviews`, `clean_geolocation`),
  - `1` szeroka tabela zintegrowana `clean_order_items_enriched` (`112 566` wierszy na ziarnie `(order_id, order_item_id)`, zero multiplikacji kwot),
  - `1` centralna tabela odrzutów `quarantine_records` (`239` wierszy: `90` błędów własnych + `149` kaskad FK; bilans liczności i kwot `price`, `freight_value`, `payment_value` z różnicą **`0.00`** względem `raw`).

---

## Wymagania

- [`uv`](https://docs.astral.sh/uv/) (Python 3.12 jest pobierany automatycznie zgodnie z `.python-version`)
- `make` oraz `git`

---

## Odtworzenie projektu od zera (Quickstart)

### 1. Klonowanie repozytorium i instalacja zależności

```bash
git clone https://github.com/ibtyog/szesc-dbt-siedem-dlt.git
cd szesc-dbt-siedem-dlt
make setup
```

Polecenie `make setup` wykonuje `uv sync` (instalacja `dlt`, `dbt-core`, `dbt-duckdb`, `pyarrow`, `duckdb`, `rich`, `pytest`) oraz `uv run dbt deps` (instalacja pakietów `metaplane/dbt_expectations` i `data-mie/dbt_profiler`).

### 2. Umieszczenie plików źródłowych Olist

Pobierz archiwum z Kaggle i wypakuj wszystkie **9 plików CSV** bezpośrednio do katalogu `data/raw/`:

- `olist_orders_dataset.csv`
- `olist_order_items_dataset.csv`
- `olist_products_dataset.csv`
- `olist_customers_dataset.csv`
- `product_category_name_translation.csv`
- `olist_geolocation_dataset.csv`
- `olist_order_payments_dataset.csv`
- `olist_order_reviews_dataset.csv`
- `olist_sellers_dataset.csv`

### 3. Pełne uruchomienie i weryfikacja jednym poleceniem

Aby przetestować cały proces przyrostowy od czystej bazy (`Batch 1 <= 2017-12-31` -> `Batch 2 >= 2018-01-01` -> powtórny re-run `Batch 2` + weryfikacja bilansów i ścisłej idempotentności):

```bash
make test-idempotency
```

Aby uruchomić pełny zestaw testów jednostkowych i integracyjnych Pythona oraz profilowanie `raw`:

```bash
make test
make profile
```

---

## Referencja komend `Makefile`

| Komenda | Opis działania |
|---|---|
| `make setup` | Instaluje środowisko Pythona (`uv sync`) oraz zależności pakietowe `dbt` (`dbt deps`). |
| `make split-batches` | Dzieli surowe CSV z `data/raw/` na `data/batches/batch_1` (`< 2018-01-01`) i `batch_2` (`>= 2018-01-01`). |
| `make load-full` | Czyści bazę `data/olist.duckdb`, ładuje wszystkie 9 plików CSV jednorazowo do `raw` i buduje `transform` + `clean` z pełną bramką 139 modeli i testów (`dbt build --exclude source:raw --indirect-selection cautious`). |
| `make profile` | Buduje modele profilujące w schemacie `profiling` i uruchamia 85 testów diagnostycznych warstwy surowej (`dbt test --select source:raw --indirect-selection cautious`, wynik `PASS=65 WARN=20`). |
| `make run-batch1` | Ładuje `batch_1` przez `dlt` do `raw` i uruchamia `dbt build --exclude source:raw --indirect-selection cautious`. |
| `make run-batch2` | Ładuje przyrostowo `batch_2` przez `dlt` (`merge`/`replace`) i uruchamia przyrostowy `dbt build --exclude source:raw --indirect-selection cautious`. |
| `make verify` | Wyświetla raport tabelaryczny (`rich`): bilanse wierszy `raw = clean + quarantine`, bilanse finansowe `price`/`freight`/`payment` oraz lineage `_dlt_load_id`. |
| `make demo-reset` | Resetuje bazę, dzieli partie, ładuje wyłącznie `batch_1` i wypisuje `make verify` (stan startowy do prezentacji na żywo). |
| `make test-idempotency` | Pełny test end-to-end od zera: `split-batches` -> `run-batch1` (snapshot `m1`) -> `run-batch2` (snapshot `m2`) -> ponowne `run-batch2` + asercja identyczności z `m2`. |
| `make test` | Uruchamia cały zestaw testów `uv run pytest -v`. |

Dodatkowo bezpośrednia weryfikacja testów bilansowych łączących `clean` i `raw`:

```bash
OLIST_DB_PATH="$(pwd)/data/olist.duckdb" uv run dbt test --select clean --project-dir dbt_project --profiles-dir dbt_project
```

---

## Dokumentacja projektu

- [docs/SPEC.md](docs/SPEC.md) — pełna specyfikacja techniczna i macierz zgodności z wymaganiami `LAB_07.pdf`.
- [docs/01_profiling.md](docs/01_profiling.md) — raport z profilowania warstwy `raw`, analiza kontekstu biznesowego i tabela wykrytych problemów (Zadanie 1).
- [docs/02_design_and_rules.md](docs/02_design_and_rules.md) — architektura trójwarstwowa ELT, uzasadnienie ELT vs ETL oraz mapowanie 1:1 problemów na reguły `transform` (Zadanie 2).
- [docs/03_verification_and_batches.md](docs/03_verification_and_batches.md) — bilanse wierszy i sum finansowych przed/po, testy PK/FK, porównanie Partii 1/2 oraz wyjaśnienie mechanizmu przyrostowości i idempotentności (Zadania 3 i 4).
- [docs/04_demo_runbook.md](docs/04_demo_runbook.md) — scenariusz 15-minutowej prezentacji, podział ról, komendy 6-minutowego demo na żywo oraz zalety i ograniczenia narzędzi (Zadanie 5).

---

## Higiena repozytorium (oddanie na ePortal)

Plik `.gitignore` blokuje przechowywanie w Git jakichkolwiek danych źródłowych, plików tymczasowych i wyjściowych (`.csv`, `.zip`, `.parquet`, `*.duckdb*`, `data/raw/`, `data/batches/`, `data/snapshots/`, `data/.dlt/`, `dbt_project/target/`, `dbt_project/dbt_packages/`). Repozytorium zawiera wyłącznie kod pipeline'u, modele `dbt`, testy oraz dokumentację umożliwiającą pełne odtworzenie wyników na lokalnej maszynie.
