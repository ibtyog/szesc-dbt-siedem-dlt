# szesc-dbt-siedem-dlt

Proces ELT zbudowany w oparciu o **dlt** (ładowanie danych źródłowych `RAW`), **dbt** (transformacje `TRANSFORM` i warstwa `CLEAN`, walidacja, kwarantanna) oraz **DuckDB** jako bazę docelową dla zbioru [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (Laboratorium 7 – Systemy Business Intelligence).

## Wymagania

- [uv](https://docs.astral.sh/uv/) (Python 3.12 pobierany automatycznie)

## Szybki start

```bash
git clone https://github.com/ibtyog/szesc-dbt-siedem-dlt.git
cd szesc-dbt-siedem-dlt
uv sync
```

Sprawdzenie narzędzi:

```bash
uv run dlt --version
uv run dbt --version
```

## Dane źródłowe

Pobierz zbiór Olist z Kaggle i umieść pliki CSV w `data/raw/` (pliki CSV/ZIP oraz bazy `.duckdb` są ignorowane przez Git):

- `olist_orders_dataset.csv`
- `olist_order_items_dataset.csv`
- `olist_products_dataset.csv`
- `olist_customers_dataset.csv`
- `product_category_name_translation.csv`
- `olist_geolocation_dataset.csv` *(opcjonalnie)*
