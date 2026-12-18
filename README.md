# Итоговый проект по дисциплине "Инфраструктура Big Data" (НИЯУ МИФИ)

## Анализ метаданных рентгеновских снимков для эпидемиологического мониторинга COVID-19

### Выполнил: А. Любошенко

Аналитическая система на PySpark по метаданным открытого датасета [COVID-19 Chest X-Ray Dataset](https://github.com/ieee8023/covid-chestxray-dataset) (ieee8023): подготовка среды, очистка данных, анализ качества, пять запросов на Spark SQL с оконными функциями, обработка через UDF, сохранение в Parquet и четыре графика.

**Содержание:** [Состав](#состав-репозитория) | [Требования](#требования) | [Запуск](#запуск) | [Что внутри ноутбука](#что-внутри-ноутбука) | [Результаты](#результаты)

## Технический стек

<p align="left">
  <a href="https://www.python.org"><img src="https://img.shields.io/badge/Python-3.12-3776AB?style=for-the-badge&logo=python&logoColor=white" alt="Python 3.12" /></a>
  <a href="https://spark.apache.org/docs/3.5.3/api/python/"><img src="https://img.shields.io/badge/PySpark-3.5.3-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white" alt="PySpark 3.5.3" /></a>
  <a href="https://spark.apache.org/docs/3.5.3/sql-programming-guide.html"><img src="https://img.shields.io/badge/Spark_SQL-3.5.3-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white" alt="Spark SQL 3.5.3" /></a>
  <a href="https://parquet.apache.org"><img src="https://img.shields.io/badge/Apache_Parquet-50ABF1?style=for-the-badge&logo=apacheparquet&logoColor=white" alt="Apache Parquet" /></a>
  <a href="https://openjdk.org"><img src="https://img.shields.io/badge/Java-17_%7C_21-437291?style=for-the-badge&logo=openjdk&logoColor=white" alt="Java 17 или 21" /></a>
  <a href="https://pandas.pydata.org"><img src="https://img.shields.io/badge/pandas-2.3.3-150458?style=for-the-badge&logo=pandas&logoColor=white" alt="pandas 2.3.3" /></a>
  <a href="https://numpy.org"><img src="https://img.shields.io/badge/NumPy-2.5.5-013243?style=for-the-badge&logo=numpy&logoColor=white" alt="NumPy 2.5.5" /></a>
  <a href="https://matplotlib.org"><img src="https://img.shields.io/badge/Matplotlib-3.11.2-11557C?style=for-the-badge" alt="Matplotlib 3.11.2" /></a>
  <a href="https://seaborn.pydata.org"><img src="https://img.shields.io/badge/seaborn-0.13.2-4C72B0?style=for-the-badge" alt="seaborn 0.13.2" /></a>
  <a href="https://jupyter.org"><img src="https://img.shields.io/badge/Jupyter-1.1.1-F37626?style=for-the-badge&logo=jupyter&logoColor=white" alt="Jupyter 1.1.1" /></a>
</p>

Spark работает локально в режиме `local[*, 4]`: очистка, запросы и UDF выполняются в Spark, обработанные данные сохраняются в Parquet, а в pandas через `toPandas()` переходят только результаты запросов и небольшие выборки - для таблиц и графиков.

## Состав репозитория

```
analysis.ipynb          - полное решение с комментариями к каждому шагу (уже выполнен, выводы ячеек сохранены)
presentation.pdf        - презентация: 6 слайдов (архитектура, ключевые статистики, 4 слайда визуализаций с выводами)
make_presentation.py    - скрипт сборки presentation.pdf из графиков папки figures/
README.md               - этот файл
requirements.txt        - зависимости с проверенными версиями
.python-version         - версия Python (3.12)
.gitignore              - что не входит в репозиторий
figures/                - графики, которые сохраняет ноутбук (PNG)
```

Создаются при запуске и в репозиторий не входят:

```
covid-chestxray-dataset/  - клон датасета (скачивается отдельно, шаг 2 ниже)
venv3.12/                 - виртуальное окружение
output/                   - результаты в формате Parquet
```

Ноутбук в репозитории уже выполнен - его можно смотреть без запуска, все таблицы и графики на месте.

## Требования

- **Python 3.12** (проверено на 3.12.3).
- **Java 17 или 21** - Spark работает внутри JVM, без Java сессия не запустится. Проверено на OpenJDK 21.0.7.
- **Оперативная память** - от 8 ГБ: драйверу Spark выделяется до 4 ГБ.
- **Диск** - около 530 МБ под клон датасета со снимками (шаг 2 скачивает его командой `git clone --depth 1`; полный клон с историей git занимает около 1.2 ГБ).
- Команды ниже - для Linux и macOS. На Windows вместо `./venv3.12/bin/` используйте `venv3.12\Scripts\`.

## Запуск

Все команды выполняются из корня проекта.

1. Клонировать репозиторий проекта и перейти в него:

```bash
git clone <URL-репозитория>
cd <папка-репозитория>
```

2. Клонировать датасет внутрь проекта. Ноутбук читает `covid-chestxray-dataset/metadata.csv`, а файлы снимков из `covid-chestxray-dataset/images/` нужны для поиска дубликатов по содержимому (md5):

```bash
git clone --depth 1 https://github.com/ieee8023/covid-chestxray-dataset.git
```

Работа выполнена на коммите датасета `7854329` (2021-03-22) - это последний коммит репозитория, поэтому `--depth 1` скачивает именно его.

3. Создать виртуальное окружение Python 3.12:

```bash
python3.12 -m venv venv3.12
```

4. Установить зависимости:

```bash
./venv3.12/bin/python -m pip install -r requirements.txt
```

5. Выполнить ноутбук целиком. Результаты сохранятся в сам `analysis.ipynb`, графики - в `figures/`, Parquet - в `output/`. Прогон занимает 2-3 минуты:

```bash
./venv3.12/bin/jupyter nbconvert --to notebook --execute --inplace analysis.ipynb --ExecutePreprocessor.timeout=1200 --ExecutePreprocessor.kernel_name=python3
```

Или открыть интерактивно:

```bash
./venv3.12/bin/jupyter notebook analysis.ipynb
```

В VS Code выберите интерпретатор `./venv3.12/bin/python` этого проекта. Ячейка 1.1 печатает путь к интерпретатору - по нему видно, что ядро правильное.

6. Пересобрать презентацию (необязательно, `presentation.pdf` уже в репозитории). Скрипт берет графики из `figures/`, поэтому сначала нужен шаг 5:

```bash
./venv3.12/bin/python make_presentation.py
```

## Что внутри ноутбука

Номера разделов 1-6 совпадают с пунктами задания; разделы 7-8 - итоговая сводка и выводы.

| Раздел | Содержание |
|---|---|
| 1. Подготовка среды | версии и Java, Spark-сессия с обоснованием каждого параметра, проверка базовых операций (CSV, filter, groupBy, SQL, UDF, toPandas) |
| 2. Предобработка данных | первый взгляд на данные, дубликаты по 4 уровням (включая md5 файлов через Spark `binaryFile`), унификация 25 диагнозов в 5 групп через UDF, разбор 7 форматов дат, заполнение возраста и пола с выбором способа на цифрах |
| 3. Анализ качества данных | пропуски по всем 30 полям, аномалии (диапазоны, категории, логика между полями), обработка, реестр из 24 проблем данных |
| 4. SQL-аналитика | 5 обязательных запросов: CTE, условная агрегация, оконные функции (`ROW_NUMBER`, `RANK`, `DENSE_RANK`, `LAG`, `SUM() OVER`), `PIVOT`, broadcast join, план выполнения |
| 5. Обработка в PySpark | UDF возрастных групп с тестами на границах, UDF диагнозов в SQL и сравнение скорости со встроенными функциями, фильтрация, сохранение в Parquet с партициями |
| 6. Визуализация | круговая диаграмма диагнозов, столбчатая по возрастным группам, временные тренды, heatmap диагнозов по проекциям |
| 7. Итоговая сводка | вся работа на одном экране: данные, шаги "проблема -> решение", ключевые цифры |
| 8. Выводы | заключение, что сделано, что можно улучшить |

## Заметки о совместимости

- `PYSPARK_PYTHON` задается в ноутбуке явно (`sys.executable`). Без этого воркеры Spark запускаются системным Python, и при другой его версии любая UDF падает с ошибкой `PYTHON_VERSION_MISMATCH`.
- `setuptools` есть в `requirements.txt` не случайно: PySpark 3.5 импортирует `distutils` при `toPandas()`, а в Python 3.12 этого модуля больше нет.
- `pandas` закреплен на ветке 2.x: PySpark 3.5.3 вышел раньше pandas 3 и с ней не проверялся.
- Драйверу Spark выделено 4 ГБ, а Spark UI хранит планы только 100 последних запросов: с 2 ГБ и настройками по умолчанию полный прогон однажды завис из-за нехватки памяти драйвера.
- Сессия запускается в режиме `local[*, 4]` - до 4 попыток на задачу. PySpark 3.5 официально не заявляет поддержку Python 3.12, и его Python-воркер изредка падает (segfault). Без повтора одна такая авария роняет весь запуск, с повтором задача просто перезапускается.
- Если порт 4040 занят другим Spark-приложением, Spark UI откроется на 4041 - на работу ноутбука это не влияет.

## Данные и лицензии

Датасет в репозиторий не включен: он скачивается из исходного репозитория (шаг 2). Лицензия у каждого снимка своя, она указана в поле `license` файла `metadata.csv`. В работе используются только метаданные, сами изображения нужны лишь для подсчета md5 при поиске дубликатов.

## Результаты

Полные таблицы - в разделах 4-6 ноутбука, все 10 графиков - в папке `figures/`, сжато - в `presentation.pdf`. Здесь главное.

- **COVID-19 - 584 снимка (61.5%) у 321 пациента из 472.** Остальные группы: прочие пневмонии - 242, без разметки - 84, без патологии - 22, туберкулез - 18.
- **Пациенты с COVID-19 старше:** медиана возраста 58 против 50 у прочих пневмоний, 50 лет и старше - 66.8% (у пневмоний 55.2%), 70 лет и старше - 30.3% (у пневмоний 17.1%).
- **По полу группы не различаются:** мужчин 63.6% у COVID-19 (95% интервал 58.1-69.2) и 58.1% у пневмоний - разница в пределах случайности.
- **2020 год - 82.8% датированных снимков.** Сезонность по этим данным не выявить: месяц известен только у 114 снимков. Зато помесячно видно, как COVID-19 шел по странам: Китай -> Тайвань -> Италия.
- **Проекция снимка - косвенный признак тяжести:** у пациентов с COVID-19, снятых в палате (проекции AP, AP Supine), реанимация в 88-90% случаев, у снятых стоя (PA) - в 42%.
- **Главное ограничение - данные:** возраста нет у 24.9% снимков, даты - у 30.4%, у 83% дат известен только год, шестая часть снимков - из одного госпиталя.

Графики ниже - диаграммы Mermaid прямо в тексте README: GitHub рисует их сам, отдельные файлы картинок не нужны.

```mermaid
---
config:
  xyChart:
    width: 760
    height: 330
  themeVariables:
    xyChart:
      backgroundColor: "transparent"
      plotColorPalette: "#4483B6"
---
xychart-beta horizontal
    title "Снимки по группам диагноза (всего 950)"
    x-axis ["COVID-19: 584", "Прочие пневмонии: 242", "Без разметки: 84", "Без патологии: 22", "Туберкулез: 18"]
    y-axis "Число снимков" 0 --> 600
    bar [584, 242, 84, 22, 18]
```

Запрос 1, п. 4.1 ноутбука. Без разметки - 83 снимка с заглушкой `todo` вместо диагноза и 1 снимок с `Unknown`.

```mermaid
---
config:
  xyChart:
    width: 760
    height: 290
  themeVariables:
    xyChart:
      backgroundColor: "transparent"
      plotColorPalette: "#4483B6"
---
xychart-beta horizontal
    title "COVID-19: пациент был в реанимации, % снимков"
    x-axis "Проекция" ["AP: 89.8%", "AP Supine: 87.8%", "PA: 42.4%", "L: 22.2%"]
    y-axis "% снимков с известным went_icu" 0 --> 100
    bar [89.8, 87.8, 42.4, 22.2]
```

Запрос 5, п. 4.5 ноутбука. Считаются рентген-снимки COVID-19 с заполненным полем `went_icu` - их 250 из 504: AP 53 из 59, AP Supine 79 из 90, PA 39 из 92, L 2 из 9 (по L данных мало).
