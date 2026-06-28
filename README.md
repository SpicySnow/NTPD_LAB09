# Laboratorium 09 - Apache Spark i PySpark

## 1. Cel cwiczenia
Celem cwiczenia bylo uruchomienie lokalnego srodowiska Apache Spark oraz wykonanie podstawowych operacji na danych z uzyciem PySpark DataFrame i RDD.

W rozwiazaniu wykorzystano:
- Python
- PySpark
- Apache Spark uruchamiany lokalnie
- Kaggle dataset
- DataFrame
- RDD
- Parquet

---

## 2. Dataset

Wybrano dataset **Brazilian E-Commerce Public Dataset by Olist**:

```text
https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce
```

Dataset zawiera dane e-commerce z kilku plikow CSV, m.in.:
- zamowienia,
- pozycje zamowien,
- platnosci,
- klientow,
- produkty,
- sprzedawcow,
- tlumaczenia kategorii produktow.

Do pobrania danych wykorzystano pakiet `kagglehub`.

Po pobraniu pliki CSV zajmuja okolo:

```text
121 MB
```

Pliki danych surowych nie sa przechowywane w repozytorium, poniewaz sa pobierane z Kaggle.

---

## 3. Przygotowanie srodowiska

Projekt ma wlasny plik `pyproject.toml`, dlatego po sklonowaniu repozytorium mozna uruchomic go osobno:

```bash
git clone <adres_repozytorium>
cd NTPD_LAB09
uv sync
```

Sprawdzenie Javy:

```bash
java -version
```

Sprawdzenie PySpark:

```bash
SPARK_LOCAL_IP=127.0.0.1 uv run pyspark --version
```

Sprawdzenie Spark shell:

```bash
SPARK_LOCAL_IP=127.0.0.1 uv run spark-shell --version
```

Sprawdzone srodowisko:
- Spark `4.1.2`,
- Scala `2.13.17`,
- OpenJDK `21.0.11`.

---

## 4. Pobranie danych

Pobranie datasetu z Kaggle:

```bash
uv run python download_data.py
```

Pliki CSV zostana zapisane w katalogu:

```text
data/raw/
```

Wynik pobierania:

| Plik | Rozmiar |
|---|---:|
| `olist_customers_dataset.csv` | 8.62 MB |
| `olist_geolocation_dataset.csv` | 58.44 MB |
| `olist_order_items_dataset.csv` | 14.72 MB |
| `olist_order_payments_dataset.csv` | 5.51 MB |
| `olist_order_reviews_dataset.csv` | 13.78 MB |
| `olist_orders_dataset.csv` | 16.84 MB |
| `olist_products_dataset.csv` | 2.27 MB |
| `olist_sellers_dataset.csv` | 0.17 MB |
| `product_category_name_translation.csv` | 0.00 MB |

---

## 5. Operacje DataFrame


Uruchomienie:

```bash
uv run python spark_dataframe.py
```

W skrypcie wykonano:
- wczytanie wielu plikow CSV do DataFrame,
- wyswietlenie danych i schematu,
- selekcje kolumn,
- filtrowanie zamowien dostarczonych,
- grupowanie i agregacje,
- joiny pomiedzy tabelami,
- zapis wynikow do Parquet.

Najwazniejsze zrodla danych:
- `olist_orders_dataset.csv`,
- `olist_order_items_dataset.csv`,
- `olist_order_payments_dataset.csv`,
- `olist_customers_dataset.csv`,
- `olist_products_dataset.csv`,
- `olist_sellers_dataset.csv`,
- `product_category_name_translation.csv`.

Po joinach otrzymano:

```text
112650 rekordow sprzedazy
```

Po filtracji zamowien dostarczonych:

```text
108660 rekordow sprzedazy
```

Liczba grup po agregacji kategorii i stanu klienta:

```text
1362
```

Liczba miesiecy w agregacji miesiecznej:

```text
23
```

---

## 6. Wyniki DataFrame

Najwieksza sprzedaz wedlug kategorii i stanu klienta:

| Kategoria | Stan klienta | Zamowienia | Produkty | Wartosc laczna | Sredni czas dostawy |
|---|---|---:|---:|---:|---:|
| `bed_bath_table` | SP | 4347 | 5157 | 549061.89 | 9.15 |
| `health_beauty` | SP | 3715 | 4125 | 510255.38 | 8.15 |
| `watches_gifts` | SP | 2090 | 2234 | 448582.76 | 8.27 |
| `sports_leisure` | SP | 3216 | 3576 | 428212.45 | 8.62 |
| `computers_accessories` | SP | 2616 | 3099 | 386280.65 | 9.83 |

Poczatkowe miesiace w agregacji miesiecznej:

| Miesiac | Zamowienia | Produkty | Wartosc laczna |
|---|---:|---:|---:|
| `2016-09` | 1 | 3 | 143.46 |
| `2016-10` | 263 | 311 | 46394.74 |
| `2016-12` | 1 | 1 | 19.62 |
| `2017-01` | 740 | 901 | 125683.64 |
| `2017-02` | 1603 | 1802 | 261694.98 |

Wyniki zapisano do plikow Parquet:

```text
data/processed/sales_by_category_state_parquet
data/processed/monthly_sales_parquet
```

Podsumowanie zapisano w:

```text
reports/dataframe_summary.json
```

---

## 7. Operacje RDD

Uruchomienie:

```bash
uv run python spark_rdd.py
```

W skrypcie wykorzystano plik:

```text
olist_order_items_dataset.csv
```

Wykonano operacje:
- `textFile` do wczytania CSV jako RDD,
- `map` do parsowania wierszy,
- `filter` do wyboru drogich pozycji,
- `reduceByKey` do sumowania wartosci sprzedawcow,
- `count`, `distinct`, `sum`, `takeOrdered` jako akcje.

---

## 8. Wyniki RDD

Uzyskane wartosci:

| Metryka | Wartosc |
|---|---:|
| liczba pozycji zamowien | 112650 |
| liczba unikalnych zamowien | 98666 |
| pozycje z cena `>= 500` | 3239 |
| suma wartosci produktow | 13591643.70 |
| suma kosztow dostawy | 2251909.54 |

Najwieksi sprzedawcy wedlug wartosci produktow i dostawy:

| Sprzedawca | Wartosc |
|---|---:|
| `4869f7a5dfa277a7dca6462dcf3b52b2` | 249640.70 |
| `7c67e1448b00f6e969d365cea6b010ab` | 239536.44 |
| `53243585a1d6dc2643021fd1853d8905` | 235856.68 |
| `4a3ca9315b744ce9f8e9374361493884` | 235539.96 |
| `fa1c13f2614d7b5c4749cbc52fecda94` | 204084.73 |

Podsumowanie zapisano w:

```text
reports/rdd_summary.json
```

---

## 9. Wnioski

- PySpark pozwala lokalnie przetwarzac wieksze zbiory CSV.
- DataFrame dobrze nadaje sie do joinow, filtrowania i agregacji.
- Parquet jest wygodnym formatem wynikowym dla danych po przetworzeniu.
- RDD daje wieksza kontrole nad transformacjami, ale wymaga wiecej kodu.
- Przy danych tabelarycznych DataFrame jest czytelniejszy niz RDD.
