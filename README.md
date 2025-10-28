# Мониторинг погоды ETL с Docker Airflow

Проект с кастомным DAG для мониторинга погоды.

## Быстрый старт

1. Клонирование оригинального репозитория

``` bash
git clone https://github.com/puckel/docker-airflow.git
cd docker-airflow
```
2. Добавление вашего DAG

``` bash
# Поместите ваш weather_etl.py в папку dags
cp /path/to/your/weather_etl.py ./dags/

# Или создайте напрямую
nano ./dags/weather_etl.py
```
3. Запуск с Local Executor

``` bash
docker-compose -f docker-compose-LocalExecutor.yml up -d
```
4. Доступ к Airflow
```
URL: http://localhost:8080
Логин: airflow
Пароль: airflow
```

##  Структура проекта

``` text
docker-airflow/
├── dags/
│   └── weather_etl.py          # Ваш кастомный DAG
├── docker-compose-LocalExecutor.yml
├── config/
│   └── airflow.cfg
└── ...
```
##  Ваш DAG: Smart Weather Monitor

Описание

ETL пайплайн для сбора и анализа данных о погоде в разных городах с автоматическим определением аномалий.

Города для мониторинга
```
Moscow, Miami, Kyzyl, Krasnodar
Расписание

Каждые 5 минут (для тестирования)
```
## Ключевые особенности

✅ Автоматическое ветвление (Branching) based на данных
✅ Обнаружение аномалий - жара, холод, дождь
✅ Сохранение в структурированные папки (extract/transform/load)
✅ Исторические данные в CSV
✅ Уведомления об экстремальных условиях
🛠️ Команды управления

## Запуск и остановка

``` bash
# Запуск
docker-compose -f docker-compose-LocalExecutor.yml up -d

# Остановка
docker-compose -f docker-compose-LocalExecutor.yml down

# Перезапуск
docker-compose -f docker-compose-LocalExecutor.yml restart
```
## Просмотр логов

``` bash
# Логи webserver
docker-compose -f docker-compose-LocalExecutor.yml logs webserver

# Логи всех сервисов
docker-compose -f docker-compose-LocalExecutor.yml logs -f
```
## Работа с DAG

``` bash
# Вход в контейнер
docker exec -it docker-airflow_webserver_1 bash

# Просмотр DAG
airflow list_dags

# Тестирование задач
airflow test smart_weather_monitor extract_weather_data 2024-01-01

``` 
## Мониторинг выполнения

В Airflow UI
```
Откройте http://localhost:8080
Найдите DAG smart_weather_monitor
Включите его (toggle ON)
Наблюдайте выполнение в Graph/Tree View
Файлы данных
```
Данные сохраняются внутри контейнера:

```bash
# Просмотр созданных файлов
docker exec -it docker-airflow_webserver_1 find /usr/local/airflow/data -type f
```
```# Структура папок
/usr/local/airflow/data/
├── extract/          # Сырые данные
├── transform/        # Аналитика
└── load/            # Отчеты и история
    ├── reports/
    ├── history/
    └── alerts/
```
## Кастомизация
```
Изменение городов

Отредактируйте список CITIES в файле weather_etl.py:

```python
CITIES = ['Moscow', 'Miami', 'Kyzyl', 'Krasnodar']  # Ваши города
```
Изменение расписания

В настройках DAG:

``` python
schedule_interval=timedelta(minutes=5)  # Измените на нужный интервал
```

## Дальнейшее развитие

Для продакшена
```
Используйте CeleryExecutor для параллельной обработки
Добавьте реальный Weather API вместо тестовых данных
Настройте мониторинг и алертинг
Добавьте обработку ошибок и retry логику
Улучшения DAG

Добавьте сенсоры для проверки доступности данных
Реализуйте backfill для исторических данных
Добавьте SLA мониторинг
Создайте дашборды для визуализации
```
