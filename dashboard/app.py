import streamlit as st
import pandas as pd
import plotly.express as px
from cassandra.cluster import Cluster
from streamlit_autorefresh import st_autorefresh

st.set_page_config(page_title="Антифрод Мониторинг", layout="wide")
st.title("🛡️ Мониторинг транзакций в реальном времени")

# Автообновление каждые 2 секунды
st_autorefresh(interval=2000, key="data_refresh")

# Инициализация подключения к Cassandra
@st.cache_resource
def init_connection():
    cluster = Cluster(['fraud_cassandra'])
    session = cluster.connect('bank')
    return session

try:
    session = init_connection()
    st.success("✅ Успешное подключение к Cassandra")
except Exception as e:
    st.error(f"❌ Ошибка подключения к базе: {e}")
    st.stop()

# Инициализация состояния сессии
if 'offset' not in st.session_state:
    st.session_state.offset = 0

# Запрашиваем ВСЕ транзакции
try:
    query = "SELECT * FROM fraud_alerts"
    rows = session.execute(query)
    data = [row._asdict() for row in rows]

    if not data:
        st.warning("⚠️ Нет данных в таблице fraud_alerts. Проверьте запись из Spark.")
    else:
        df = pd.DataFrame(data)
        df.columns = [col.lower() for col in df.columns]

        # Сортируем по timestamp (новые сверху)
        if 'timestamp' in df.columns:
            df = df.sort_values(by='timestamp', ascending=False).reset_index(drop=True)

        # Общее количество транзакций
        total = len(df)

        # ---- БОКОВАЯ ПАНЕЛЬ С НАСТРОЙКАМИ ----
        with st.sidebar:
            st.subheader("⚙️ Настройки отображения")
            st.write(f"**Всего транзакций в БД:** {total}")
            
            # Кнопка "Скрыть 100 самых ранних"
            if st.button("📌 Скрыть 100 самых ранних"):
                st.session_state.offset += 100
                st.rerun()
            
            # Кнопка "Показать всё"
            if st.button("📂 Показать всё") and st.session_state.offset > 0:
                st.session_state.offset = 0
                st.rerun()
            
            # Ручная настройка смещения
            new_offset = st.number_input(
                "Смещение:",
                min_value=0,
                max_value=total,
                value=st.session_state.offset,
                step=10
            )
            if new_offset != st.session_state.offset:
                st.session_state.offset = new_offset
                st.rerun()
            
            st.divider()
            st.info(f"📊 Показано: {min(total, total - st.session_state.offset)} транзакций")
            if st.session_state.offset > 0:
                st.warning(f"⏭️ Пропущено: {st.session_state.offset}")
            
            # ---- КНОПКА ОЧИСТКИ БАЗЫ ДАННЫХ ----
            st.divider()
            st.subheader("🗑️ Управление данными")
            if st.button("🧹 Очистить все транзакции", type="primary"):
                try:
                    session.execute("TRUNCATE TABLE bank.fraud_alerts")
                    st.success("✅ База данных очищена! Страница обновится...")
                    st.session_state.offset = 0
                    time.sleep(1)
                    st.rerun()
                except Exception as e:
                    st.error(f"❌ Ошибка очистки: {e}")

        # Применяем смещение (показываем только последние N транзакций)
        df_display = df.iloc[st.session_state.offset:].copy() if st.session_state.offset < len(df) else pd.DataFrame()
        
        # ---- МЕТРИКИ (ТОЛЬКО ПО ВЫВЕДЕННЫМ ТРАНЗАКЦИЯМ) ----
        col1, col2, col3, col4 = st.columns(4)
        
        if not df_display.empty and 'risk_level' in df_display.columns:
            safe_count = len(df_display[df_display['risk_level'].str.upper() == 'SAFE'])
            susp_count = len(df_display[df_display['risk_level'].str.upper() == 'SUSPICIOUS'])
            dang_count = len(df_display[df_display['risk_level'].str.upper() == 'DANGEROUS'])
            displayed_total = len(df_display)
        else:
            safe_count = susp_count = dang_count = displayed_total = 0

        col1.metric(label="Безопасные", value=safe_count)
        col2.metric(label="Подозрительные", value=susp_count)
        col3.metric(label="Опасные", value=dang_count)
        col4.metric(label="На экране", value=displayed_total)

        st.divider()
        st.subheader(f"Журнал транзакций (последние {displayed_total} из {total})")

        # Функция раскраски строк
        def color_risk(val):
            val_str = str(val).upper()
            if val_str == 'DANGEROUS': return 'color: #ff4b4b; font-weight: bold;'
            if val_str == 'SUSPICIOUS': return 'color: #ffa421; font-weight: bold;'
            return 'color: #21c354;'

        # Отображаем таблицу
        if not df_display.empty:
            if 'risk_level' in df_display.columns:
                st.dataframe(
                    df_display.style.applymap(color_risk, subset=['risk_level']),
                    use_container_width=True,
                    height=500
                )
            else:
                st.dataframe(df_display, use_container_width=True, height=500)
        else:
            st.info("ℹ️ Все транзакции скрыты. Нажмите 'Показать всё' или уменьшите смещение.")

        # ---- СТАТИСТИКА ПО РИСКАМ (ПО ВСЕМ ДАННЫМ, ЛОГАРИФМИЧЕСКАЯ ШКАЛА) ----
        with st.expander("Общая статистика", expanded=True):
            if 'risk_level' in df.columns:
                # Считаем распределение по ВСЕМ данным
                risk_counts = df['risk_level'].value_counts().reset_index()
                risk_counts.columns = ['risk_level', 'count']
                
                # Цвета для рисков
                color_map = {
                    'SAFE': '#21c354',
                    'SUSPICIOUS': '#ffa421',
                    'DANGEROUS': '#ff4b4b'
                }
                
                # Создаем столбчатую диаграмму с логарифмической шкалой
                fig = px.bar(
                    risk_counts,
                    x='risk_level',
                    y='count',
                    color='risk_level',
                    color_discrete_map=color_map,
                    title="Распределение транзакций по уровням риска (логарифмическая шкала)",
                    labels={'count': 'Количество транзакций', 'risk_level': 'Уровень риска'},  # <--- ИСПРАВЛЕНО
                    text='count'
                )
                
                # Настройка логарифмической шкалы
                fig.update_layout(
                    yaxis_type="log",
                    yaxis_title="Количество транзакций",  # <--- ИСПРАВЛЕНО
                    showlegend=False,
                    height=400
                )
                
                # Настройка отображения значений на столбцах
                fig.update_traces(textposition='outside')
                
                st.plotly_chart(fig, use_container_width=True)
                
                # ---- СТАТИСТИКА (РЕАЛЬНЫЕ ЧИСЛА, А НЕ ПРОЦЕНТЫ) ----
                col1_stat, col2_stat, col3_stat = st.columns(3)
                total_all = len(df)
                if total_all > 0:
                    # ТЕПЕРЬ ПОКАЗЫВАЕМ РЕАЛЬНЫЕ ЧИСЛА
                    safe_count_all = len(df[df['risk_level'].str.upper() == 'SAFE'])
                    susp_count_all = len(df[df['risk_level'].str.upper() == 'SUSPICIOUS'])
                    dang_count_all = len(df[df['risk_level'].str.upper() == 'DANGEROUS'])
                    
                    col1_stat.metric("✅ Безопасные", f"{safe_count_all}")  # <--- ТОЛЬКО ЧИСЛО
                    col2_stat.metric("⚠️ Подозрительные", f"{susp_count_all}")  # <--- ТОЛЬКО ЧИСЛО
                    col3_stat.metric("🚨 Опасные", f"{dang_count_all}")  # <--- ТОЛЬКО ЧИСЛО
                
                # ---- ДЕТАЛЬНАЯ СТАТИСТИКА (ПРОЦЕНТЫ) ----
                st.write("**Детальная статистика:**")
                risk_stats = df['risk_level'].value_counts(normalize=True).mul(100).round(2).reset_index()
                risk_stats.columns = ['Уровень риска', 'Процент']
                st.dataframe(risk_stats, use_container_width=True, hide_index=True)

except Exception as e:
    st.error(f"💥 Ошибка обработки данных в Streamlit: {e}")
    st.exception(e)