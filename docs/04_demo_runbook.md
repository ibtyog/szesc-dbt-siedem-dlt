# Scenariusz prezentacji i demo na żywo (Zadanie 5 — 15 min)

Dokument stanowi gotowy scenariusz wystąpienia końcowego (**15 minut**) zgodnie z wymaganiami Zadania 5 z `LAB_07.pdf`, podział ról dla zespołu 3- lub 4-osobowego, dokładne komendy do wykonania na żywo oraz podsumowanie zalet i ograniczeń stosu **`dlt` + `dbt` + DuckDB**.

---

## 1. Harmonogram 15-minutowej prezentacji (zgodnie z `LAB_07.pdf`)

| Czas | Blok tematyczny | Kluczowe punkty do przekazania | Materiał pomocniczy |
|---|---|---|---|
| **0:00 – 3:00** *(3 min)* | **Architektura ELT i wybór narzędzi** | • Narzędzia: **`dlt`** (E+L do `raw`), **`dbt-core` + `dbt-duckdb`** (profilowanie, T, testy jakości), **DuckDB** jako baza docelowa.<br>• Uzasadnienie **ELT vs ETL**: surowe CSV trafiają 1:1 do `raw`; transformacje SQL działają wektorowo w DuckDB (~0,35 s dla całej warstwy `transform`), umożliwiając audyt i zmianę reguł bez ponownego parsowania CSV.<br>• Architektura 3-warstwowa: **`RAW`** (9 tabel) -> **`TRANSFORM`** (`9 stg_*` widoków + `4 int_*` tabele) -> **`CLEAN`** (8 czystych encji + `clean_order_items_enriched` + `quarantine_records`). | Diagram Mermaid z [docs/02_design_and_rules.md](02_design_and_rules.md) |
| **3:00 – 7:00** *(4 min)* | **Profilowanie, kontekst biznesowy i reguły czyszczenia** | • **Co NIE jest błędem (kontekst biznesowy)**: `2 957` z `2 965` braków daty dostawy to poprawne statusy (`shipped`, `canceled`, `unavailable`); `2 997` powtórzeń `customer_unique_id` to klienci powracający; `789` współdzielonych `review_id` to wspólna ocena koszyka (`PK = (review_id, order_id)`); wielokrotne płatności wymagają agregacji przed złączeniem.<br>• **Naprawa vs Kwarantanna**: `geolocation` (`261 831` duplikatów + `42` punkty poza Brazylią -> `19 010` kodów ZIP przez medianę); `73 453` znormalizowanych miast `geolocation` (`normalize_city`); `610` braków kategorii (`unknown`) + `13` braków tłumaczeń (fallback); `31` błędnych zamówień i `6` produktów z masą `<= 0` oraz `149` kaskad FK trafia jawnie do `clean.quarantine_records` (`239` rekordów łącznie, `0` po cichu usuniętych). | Tabele z [docs/01_profiling.md](01_profiling.md) i [docs/02_design_and_rules.md](02_design_and_rules.md) |
| **7:00 – 13:00** *(6 min)* | **Demo na żywo w terminalu** | • Stan wyjściowy: baza wgrana wyłącznie do **`Batch 1`** (`<= 2017-12-31`).<br>• Pokazanie `make verify` -> uruchomienie na żywo `make run-batch2` -> ponowne `make verify` (porównanie przed/po + `_dlt_load_id`!) -> ponowne uruchomienie `make run-batch2` (dowód ścisłej idempotentności) -> podgląd `quarantine_records` (i opcjonalnie grafu `dbt docs`). | Sekcja 3 poniżej (komendy krok po kroku) |
| **13:00 – 15:00** *(2 min)* | **Zalety, ograniczenia i pytania (Q&A)** | • Konkretne wnioski z implementacji: code-first + Git + `dbt test` vs brak wizualnego GUI, pułapka `dlt` z `add_dlt_load_id` przy PyArrow oraz obejście błędu `dbt_profiler` na DuckDB (`information_schema`). | Sekcja 4 poniżej |

---

## 2. Sugerowany podział ról w zespole (3–4 osoby)

### Wariant dla 4 osób (optymalny przy 4 blokach)
- **Osoba 1 (3 min — Architektura ELT)**: przedstawia stos `dlt + dbt + DuckDB`, uzasadnia wybór ELT nad ETL oraz omawia diagram warstw `RAW -> TRANSFORM -> CLEAN`.
- **Osoba 2 (4 min — Profilowanie i reguły)**: prezentuje kluczowe odkrycia z profilowania (rozróżnienie kontekstu biznesowego od realnych błędów) oraz mapowanie na reguły naprawy i kwarantanny.
- **Osoba 3 (6 min — Operator Demo na żywo)**: prowadzi terminal podczas pokazu `make verify` -> `make run-batch2` -> `make verify` -> re-run `make run-batch2` -> inspekcja `quarantine_records`, komentując na bieżąco tabele `rich` i kolumnę `_dlt_load_id`.
- **Osoba 4 (2 min — Wnioski i Q&A)**: podsumowuje zalety oraz realne ograniczenia napotkane przy `dlt` i `dbt-duckdb`, moderuje pytania od prowadzącego.

### Wariant dla 3 osób
- **Osoba 1 (3 min + 2 min)**: otwiera prezentację (architektura ELT i narzędzia) oraz zamyka ją podsumowaniem zalet/ograniczeń i Q&A.
- **Osoba 2 (4 min)**: profilowanie warstwy `raw`, kontekst biznesowy i reguły naprawy vs kwarantanny.
- **Osoba 3 (6 min)**: kompletne demo na żywo w terminalu (`Batch 1` -> `Batch 2` -> idempotentność -> `quarantine_records`).

---

## 3. Sekwencja Demo na żywo (6 minut — dokładne komendy)

> **Ważne dla czytelności rzutnika**: ustaw szerokość okna terminala na co najmniej **120–130 kolumn**, aby tabele `rich` z `make verify` nie zawijały długich nazw metryk i `_dlt_load_id`.

### Przygotowanie PRZED prezentacją (poza czasem wystąpienia)

Przed podejściem do tablicy / udostępnieniem ekranu zresetuj bazę do stanu po samej **Partii 1** (`<= 2017-12-31`):

```bash
make demo-reset
```

Komenda usuwa starą bazę `data/olist.duckdb` i stan `data/.dlt/pipelines`, dzieli surowe pliki na `data/batches/batch_1` i `batch_2`, uruchamia `dlt` + `dbt build --exclude source:raw --indirect-selection cautious` dla `batch_1` oraz wypisuje początkowe metryki (`~11 s`).

---

### Krok 1 (ok. 1:00) — Stan początkowy `Batch 1`

```bash
make verify
```

**Co pokazać na ekranie:**
- W tabeli `Row Count Reconciliation`: `raw.orders = 45 430`, `clean.clean_orders = 45 405`, `clean.clean_order_items = 51 164`, `clean.clean_order_items_enriched = 51 164`, `clean.quarantine_records = 201`, wszystkie kolumny `diff = 0`.
- W tabeli `Financial Sums Reconciliation`: sumy `raw` i `clean + quarantine` zgadzają się z `diff = 0.00` (`raw_price = 6 205 592.90`).
- W tabeli `dlt Load Lineage`: dokładnie **1 wpis** w `raw._dlt_loads`, 1 `_dlt_load_id` z zakresem dat `2016-09-04 21:15:19` – `2017-12-31 23:29:31` (`45 405` wierszy).

---

### Krok 2 (ok. 1:30) — Przyrostowe załadowanie `Batch 2` na żywo

```bash
make run-batch2
```

**Co skomentować w trakcie wykonania:**
1. `pipelines/load_olist.py` ładuje `data/batches/batch_2` przez `dlt`: 8 tabel z kluczem działa w trybie `merge`, a `geolocation` w trybie `replace` (zachowując surowe duplikaty w `raw`).
2. `dbt build --exclude source:raw --indirect-selection cautious` uruchamia 5 modeli inkrementalnych (`delete+insert` po `unique_key` dla nowych `_dlt_load_id`), przelicza tabele wymiarowe i `quarantine_records`, a na końcu zalicza wszystkie **139** testów i modeli (`PASS=139 WARN=0 ERROR=0`, w tym wszystkie 4 testy singularne).

---

### Krok 3 (ok. 1:15) — Weryfikacja połączenia Partii 1 i 2 (`przed` vs `po`)

```bash
make verify
```

**Co pokazać na ekranie:**
- **Liczności**: `raw.orders = 99 441`, `clean.clean_orders = 99 410`, `clean.clean_order_items = 112 566`, `clean.clean_order_items_enriched = 112 566`, `clean.clean_geolocation = 19 010` (z `1 000 121` poprawnych punktów), `clean.quarantine_records = 239`, wszędzie `diff = 0`.
- **Bilans kwot (`diff = 0.00`)**: `price` = `13 583 189.28 + 8 454.42 = 13 591 643.70`; `freight_value` = `2 250 549.67 + 1 359.87 = 2 251 909.54`; `payment_value` = `16 002 767.85 + 6 104.27 = 16 008 872.12`.
- **Kluczowy dowód przyrostowości (`dlt Load Lineage`)**:
  - `45 405` wierszy z Partii 1 (`2016-09-04` – `2017-12-31`) **zachowało swoje pierwotne `_dlt_load_id`** — nie zostały tknięte!
  - Obok nich pojawiło się **`54 005`** wierszy z Partii 2 (`2018-01-01` – `2018-10-17`) z nowym `_dlt_load_id`.

---

### Krok 4 (ok. 1:15) — Dowód idempotentności (ponowne uruchomienie `Batch 2`)

```bash
make run-batch2 && make verify
```

*(Poza prezentacją pełny automatyczny test porównujący snapshoty JSON uruchamia się jedną komendą `make test-idempotency`, która wykonuje pełny cykl `batch_1 -> batch_2 -> batch_2` od zera i kończy się komunikatem `IDEMPOTENCY CHECK: PASSED`.)*

**Co pokazać na ekranie:**
- W tabeli `dlt Load Lineage` pojawia się 3. wpis w `raw._dlt_loads`, wiersze `Batch 1` (`45 405`) nadal mają pierwszy `_dlt_load_id`, natomiast wiersze `Batch 2` (`54 005`) zostały zaktualizowane najnowszym `_dlt_load_id`.
- Wszystkie liczniki (`99 410` zamówień, `112 566` pozycji, `239` w kwarantannie) oraz sumy finansowe (`diff = 0.00`) są **identyczne** jak przed re-runem — zero duplikatów.

---

### Krok 5 (ok. 1:00) — Podgląd kwarantanny i (opcjonalnie) grafu lineage `dbt`

Szybka inspekcja tabeli `clean.quarantine_records` z rozbiciem na `source_table, rejection_reason` oraz próbką klucza/ładunku JSON:

```bash
uv run python -c "import duckdb; con = duckdb.connect('data/olist.duckdb', read_only=True); print(con.sql('SELECT source_table, rejection_reason, COUNT(*) AS rows, MIN(record_key) AS sample_key FROM clean.quarantine_records GROUP BY 1, 2 ORDER BY 1, 2'))"
```

Opcjonalnie (jeśli zostanie 30 s lub przy pytaniu o lineage): uruchomienie interaktywnego grafu zależności `dbt docs`:

```bash
OLIST_DB_PATH="$(pwd)/data/olist.duckdb" uv run dbt docs generate --project-dir dbt_project --profiles-dir dbt_project
OLIST_DB_PATH="$(pwd)/data/olist.duckdb" uv run dbt docs serve --project-dir dbt_project --profiles-dir dbt_project
```

---

## 4. Zalety i ograniczenia stosu `dlt + dbt + DuckDB` (do bloku 2-minutowego)

### Zalety zaobserwowane w projekcie
1. **Pełna powtarzalność i wersjonowanie w Git (Code-First)**: każda reguła czyszczenia, test PK/FK i skrypt ładowania jest kodem (SQL/Python/YAML) możliwym do przetestowania automatycznie (`139` kontroli w `dbt build`, `105` w `dbt test --select clean`, `85` w `dbt test --select source:raw --indirect-selection cautious`, `11` testów integracyjnych `pytest`) oraz uruchomienia jedną komendą (`make test-idempotency`).
2. **Wydajność kolumnowego DuckDB przy ELT**: deduplikacja `1 000 163` wierszy `geolocation` z medianą i dominantą wykonuje się w ~0,11 s, a cały graf 33 modeli i 106 testów przechodzi w ~2,5–3,2 s lokalnie bez infrastruktury chmurowej.
3. **Wbudowany audyt i idempotentność w `dlt`**: automatyczna inferencja schematów, tryb `merge` po kluczu głównym oraz tabela historii ładowań `raw._dlt_loads` upraszczają budowę przyrostowych pipeline'ów w porównaniu z ręcznymi skryptami `INSERT/UPDATE`.
4. **Bezpieczeństwo danych (zero cichego gubienia)**: rozdzielenie `staging` (100% wierszy + `is_valid` + `raw_payload` JSON) od `clean` pozwala wprost rozliczać bilans `raw == clean + quarantine` z dokładnością `0.00`.

### Ograniczenia i pułapki napotkane podczas wdrożenia
1. **Domyślne zachowanie `dlt` z `pyarrow`**: przy przekazywaniu obiektów `pyarrow.Table` normalizer Parquet ma domyślnie wyłączoną opcję `add_dlt_load_id` — bez jawnego włączenia `dlt.config["normalize.parquet_normalizer.add_dlt_load_id"] = True` w `raw.*` nie ma per-wierszowego `_dlt_load_id` potrzebnego do przyrostowego filtrowania w `dbt`.
2. **Luki kompatybilności ekosystemu `dbt` z DuckDB**: popularny pakiet `data-mie/dbt_profiler` (`1.0.0`) nie posiada adaptera DuckDB i generuje nieobsługiwaną składnię `"olist".INFORMATION_SCHEMA.COLUMNS`, co wymusiło implementację własnego makra `dbt_project/macros/profile_relation.sql`.
3. **Brak interfejsu wizualnego drag-and-drop**: w porównaniu z narzędziami klasy GUI (Power Query, KNIME, Talend) próg wejścia dla osób nieznających SQL/Pythona/CLI jest wyższy (częściowo rekompensuje to dokumentacja i graf DAG z `dbt docs`).
4. **Domyślna selekcja pośrednia `eager` w `dbt` przy `source:raw`**: domyślny tryb `eager` dopasowuje również testy singularne łączące `source('raw', ...)` z modelami `transform`/`clean`, co przy `--exclude source:raw` pomijałoby 3 testy bilansowe, a przy `--select source:raw` powodowałoby błąd na bazie posiadającej sam schemat `raw`. Jawna flaga `--indirect-selection cautious` precyzyjnie rozdziela oba etapy (`85` testów surowych w `make profile` oraz pełne `139` węzłów wraz z 4 testami singularnymi w `dbt build`). Modele wymiarowe (`table`) oraz `quarantine_records` przeliczają się deterministycznie w całości przy każdym przebiegu, aby utrzymać kaskadę FK.
