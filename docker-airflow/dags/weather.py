import json
import os
from datetime import datetime, timedelta
import pandas as pd
from airflow import DAG
from airflow.operators.python_operator import PythonOperator, BranchPythonOperator
from airflow.operators.dummy_operator import DummyOperator

CITIES = ['Moscow', 'Miami', 'Kyzyl', 'Krasnodar']


def extract_weather_data(**context):
    """
    Extract: Получаем погоду для нескольких городов
    """
    print("🌍 Собираем данные о погоде по всему миру...")

    all_weather_data = []

    for city in CITIES:
        try:
            import random
            weather_data = {
                'city': city,
                'temperature': random.randint(-10, 35),
                'humidity': random.randint(30, 90),
                'conditions': random.choice(['sunny', 'cloudy', 'rainy', 'snowy']),
                'timestamp': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                'wind_speed': random.randint(0, 25)
            }
            all_weather_data.append(weather_data)
            print(f"✅ {city}: {weather_data['temperature']}°C, {weather_data['conditions']}")

        except Exception as e:
            print(f"❌ Ошибка для {city}: {e}")
            continue

    # СОХРАНЯЕМ В ПАПКУ EXTRACT
    os.makedirs('/usr/local/airflow/data/extract', exist_ok=True)
    raw_file = f"/usr/local/airflow/data/extract/weather_raw_{context['ds_nodash']}.json"

    with open(raw_file, 'w') as f:
        json.dump(all_weather_data, f, indent=2)

    context['ti'].xcom_push(key='raw_weather_data', value=all_weather_data)
    print(f"📊 Собраны данные для {len(all_weather_data)} городов")
    return all_weather_data


def analyze_weather_trends(**context):
    """
    Transform: Анализируем данные и находим аномалии
    """
    print("🔍 Анализируем погодные тенденции...")

    weather_data = context['ti'].xcom_pull(task_ids='extract_weather_data', key='raw_weather_data')
    df = pd.DataFrame(weather_data)

    # Анализ данных
    analysis = {
        'hottest_city': df.loc[df['temperature'].idxmax()]['city'],
        'hottest_temp': df['temperature'].max(),
        'coldest_city': df.loc[df['temperature'].idxmin()]['city'],
        'coldest_temp': df['temperature'].min(),
        'average_temp': round(df['temperature'].mean(), 1),
        'rainy_cities': df[df['conditions'] == 'rainy']['city'].tolist(),
        'extreme_cities': df[df['temperature'] > 30]['city'].tolist() + df[df['temperature'] < -5]['city'].tolist(),
        'total_cities': len(df)
    }

    print(f"🔥 Самый жаркий: {analysis['hottest_city']} ({analysis['hottest_temp']}°C)")
    print(f"❄️ Самый холодный: {analysis['coldest_city']} ({analysis['coldest_temp']}°C)")
    print(f"🌧️ Дождливые города: {analysis['rainy_cities']}")

    # СОХРАНЯЕМ В ПАПКУ TRANSFORM
    os.makedirs('/usr/local/airflow/data/transform', exist_ok=True)
    analysis_file = f"/usr/local/airflow/data/transform/weather_analysis_{context['ds_nodash']}.json"

    with open(analysis_file, 'w') as f:
        json.dump(analysis, f, indent=2, ensure_ascii=False)

    context['ti'].xcom_push(key='weather_analysis', value=analysis)
    return analysis


def decide_processing_path(**context):
    """
    Branch: Решаем какой путь обработки выбрать
    """
    analysis = context['ti'].xcom_pull(task_ids='analyze_weather_trends', key='weather_analysis')

    print("🔄 Принимаем решение о пути обработки...")

    # Логика ветвления
    if analysis['hottest_temp'] > 30:
        print("🎯 Выбран путь: экстремальная жара")
        return 'alert_heat_wave'
    elif analysis['coldest_temp'] < -5:
        print("🎯 Выбран путь: экстремальный холод")
        return 'alert_cold_wave'
    elif len(analysis['rainy_cities']) > len(CITIES) / 2:
        print("🎯 Выбран путь: дождливый день")
        return 'process_rainy_day'
    else:
        print("🎯 Выбран путь: нормальная погода")
        return 'process_normal_weather'


def alert_heat_wave(**context):
    """
    Действие: Уведомление о жаре
    """
    analysis = context['ti'].xcom_pull(task_ids='analyze_weather_trends', key='weather_analysis')

    alert_message = f"""
    🔥 ТРЕВОГА: ЭКСТРЕМАЛЬНАЯ ЖАРА!
    --------------------
    Город: {analysis['hottest_city']}
    Температура: {analysis['hottest_temp']}°C
    Время: {datetime.now().strftime('%Y-%m-%d %H:%M')}
    --------------------
    Рекомендация: Избегать длительного нахождения на солнце
    """

    print(alert_message)

    # СОХРАНЯЕМ В ПАПКУ LOAD/ALERTS
    os.makedirs('/usr/local/airflow/data/load/alerts', exist_ok=True)
    alert_file = f"/usr/local/airflow/data/load/alerts/heat_alert_{context['ds_nodash']}.txt"

    with open(alert_file, 'w', encoding='utf-8') as f:
        f.write(alert_message)

    context['ti'].xcom_push(key='alert_type', value='heat_wave')
    return "Heat alert processed"


def alert_cold_wave(**context):
    """
    Действие: Уведомление о холоде
    """
    analysis = context['ti'].xcom_pull(task_ids='analyze_weather_trends', key='weather_analysis')

    alert_message = f"""
    ❄️ ТРЕВОГА: ЭКСТРЕМАЛЬНЫЙ ХОЛОД!
    --------------------
    Город: {analysis['coldest_city']}
    Температура: {analysis['coldest_temp']}°C
    Время: {datetime.now().strftime('%Y-%m-%d %H:%M')}
    --------------------
    Рекомендация: Одеться теплее, избегать переохлаждения
    """

    print(alert_message)

    os.makedirs('/usr/local/airflow/data/load/alerts', exist_ok=True)
    alert_file = f"/usr/local/airflow/data/load/alerts/cold_alert_{context['ds_nodash']}.txt"

    with open(alert_file, 'w', encoding='utf-8') as f:
        f.write(alert_message)

    context['ti'].xcom_push(key='alert_type', value='cold_wave')
    return "Cold alert processed"


def process_rainy_day(**context):
    """
    Действие: Обработка дождливого дня
    """
    analysis = context['ti'].xcom_pull(task_ids='analyze_weather_trends', key='weather_analysis')

    message = f"🌧️ Дождливый день! Затронуты города: {', '.join(analysis['rainy_cities'])}"
    print(message)

    context['ti'].xcom_push(key='alert_type', value='rainy_day')
    return "Rainy day processed"


def process_normal_weather(**context):
    """
    Действие: Обработка нормальной погоды
    """
    analysis = context['ti'].xcom_pull(task_ids='analyze_weather_trends', key='weather_analysis')

    message = f"☀️ Погода в норме. Средняя температура: {analysis['average_temp']:.1f}°C"
    print(message)

    context['ti'].xcom_push(key='alert_type', value='normal_weather')
    return "Normal weather processed"


def save_weather_report(**context):
    """
    Load: Сохраняем итоговый отчет
    """
    print("💾 Сохраняем итоговый отчет...")

    # Получаем данные из разных задач
    raw_data = context['ti'].xcom_pull(task_ids='extract_weather_data', key='raw_weather_data')
    analysis = context['ti'].xcom_pull(task_ids='analyze_weather_trends', key='weather_analysis')
    alert_type = context['ti'].xcom_pull(task_ids=None, key='alert_type')  # Из любой задачи

    # Создаем итоговый отчет
    report = {
        'date': context['ds'],
        'alert_type': alert_type,
        'analysis': analysis,
        'cities_data': raw_data,
        'processed_at': datetime.now().isoformat()
    }

    # СОХРАНЯЕМ В ПАПКУ LOAD/REPORTS
    os.makedirs('/usr/local/airflow/data/load/reports', exist_ok=True)
    report_file = f"/usr/local/airflow/data/load/reports/weather_report_{context['ds_nodash']}.json"

    with open(report_file, 'w', encoding='utf-8') as f:
        json.dump(report, f, indent=2, ensure_ascii=False)

    # СОХРАНЯЕМ ИСТОРИЮ В ПАПКУ LOAD/HISTORY
    os.makedirs('/usr/local/airflow/data/load/history', exist_ok=True)
    csv_file = f"/usr/local/airflow/data/load/history/weather_history.csv"

    df = pd.DataFrame(raw_data)
    if not os.path.exists(csv_file):
        df.to_csv(csv_file, index=False)
    else:
        df.to_csv(csv_file, mode='a', header=False, index=False)

    print(f"✅ Отчет сохранен: {report_file}")

    # Безопасная проверка количества записей
    try:
        if os.path.exists(csv_file):
            record_count = len(pd.read_csv(csv_file))
            print(f"📈 Всего записей в истории: {record_count}")
        else:
            print("📈 Файл истории создан")
    except Exception as e:
        print(f"⚠️ Не удалось посчитать записи: {e}")

    return f"Report saved: {alert_type}"


def send_summary_notification(**context):
    """
    Финальное уведомление
    """
    alert_type = context['ti'].xcom_pull(task_ids=None, key='alert_type')

    summary = f"""
    🎉 ПОГОДНЫЙ МОНИТОРИНГ ЗАВЕРШЕН
    ====================
    Дата: {context['ds']}
    Статус: {alert_type}
    Обработано городов: {len(CITIES)}
    Время выполнения: {datetime.now().strftime('%H:%M')}
    ====================
    """

    print(summary)

    # Сохраняем summary
    summary_file = f"/usr/local/airflow/data/summary_{context['ds_nodash']}.txt"
    with open(summary_file, 'w', encoding='utf-8') as f:
        f.write(summary)

    return "Monitoring completed"


# Исправленные аргументы DAG
default_args = {
    'owner': 'Monge',
    'start_date': datetime(2024, 1, 1),  # Фиксированная дата в прошлом
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
        'smart_weather_monitor',
        description='Умная система мониторинга погоды с ветвлениями',
        schedule_interval=timedelta(minutes=5),  # Каждые 5 минут для тестирования
        catchup=False,
        default_args=default_args,
        tags=['weather', 'monitoring', 'branching', 'dimon']
) as dag:
    start = DummyOperator(task_id='start')

    # E - Extract
    extract_task = PythonOperator(
        task_id='extract_weather_data',
        python_callable=extract_weather_data
    )

    # T - Transform
    analyze_task = PythonOperator(
        task_id='analyze_weather_trends',
        python_callable=analyze_weather_trends
    )

    # Branching
    branch_task = BranchPythonOperator(
        task_id='decide_processing_path',
        python_callable=decide_processing_path
    )

    # Branch paths
    heat_alert_task = PythonOperator(
        task_id='alert_heat_wave',
        python_callable=alert_heat_wave
    )

    cold_alert_task = PythonOperator(
        task_id='alert_cold_wave',
        python_callable=alert_cold_wave
    )

    rainy_task = PythonOperator(
        task_id='process_rainy_day',
        python_callable=process_rainy_day
    )

    normal_task = PythonOperator(
        task_id='process_normal_weather',
        python_callable=process_normal_weather
    )

    # L - Load
    save_report_task = PythonOperator(
        task_id='save_weather_report',
        python_callable=save_weather_report
    )

    # Final
    notification_task = PythonOperator(
        task_id='send_summary_notification',
        python_callable=send_summary_notification,
        trigger_rule='one_success'
    )

    end = DummyOperator(
        task_id='end',
        trigger_rule='one_success'
    )

    # Определяем workflow
    start >> extract_task >> analyze_task >> branch_task
    branch_task >> [heat_alert_task, cold_alert_task, rainy_task, normal_task]
    [heat_alert_task, cold_alert_task, rainy_task, normal_task] >> save_report_task
    save_report_task >> notification_task >> end