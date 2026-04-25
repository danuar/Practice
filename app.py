import streamlit as st
import json
import os
from pipeline import DataPipeline
from streamlit_autorefresh import st_autorefresh

# --- КОМПАКТИЗАЦИЯ ---
st.set_page_config(page_title="Pipeline UI", layout="wide")
st.markdown("""
    <style>
    [data-testid="stMetricValue"] { font-size: 1.6rem !important; }
    .stTextArea textarea { font-family: monospace; font-size: 0.85rem; height: 85vh !important; }
    </style>
    """, unsafe_allow_html=True)

# Автообновление раз в 2 сек
st_autorefresh(interval=2000, key="auto_refresh")

@st.cache_resource
def get_pipeline():
    return DataPipeline()

pipe = get_pipeline()
state = pipe.get_state()
metrics = state.get('metrics', {})

st.title("🛰 Контрольная панель")

tab_dash, tab_diff, tab_config, tab_logs = st.tabs(["📊 Мониторинг", "🔀 Изменения", "⚙️ Настройки", "📜 Журнал событий"])

# --- ВКЛАДКА МОНИТОРИНГА ---
with tab_dash:
    c1, c2, c3, c4 = st.columns([1.5, 1, 1.5, 1])

    status = metrics.get('status', 'Idle')
    color = "green" if "Success" in status else "red" if "Error" in status else "orange"
    c1.markdown(f"**Статус**<br><span style='color:{color}; font-size:1.1rem;'>{status}</span>", unsafe_allow_html=True)
    c2.metric("Записей", metrics.get('count', 0), delta=metrics.get('delta', 0))
    c3.metric("Проверка", state.get('last_update', '---'))
    c4.metric("Ошибки", "Есть" if state.get('error_trace') else "Нет")

    st.divider()

    if st.button("🚀 Актуализировать данные вручную"):
        pipe.run_cycle()
        st.rerun()

    col_inf, col_schema = st.columns(2)
    with col_inf:
        st.subheader("📝 Текущее состояние (state.json)")
        # expanded=True разворачивает JSON по умолчанию
        st.json(state, expanded=True)

    with col_schema:
        st.subheader("🏗 Схема (schema.json)")
        if os.path.exists("schema.json"):
            with open("schema.json", "r", encoding="utf-8") as f:
                st.json(json.load(f), expanded=True)
        else:
            st.info("Схема не создана")

with tab_diff:
    st.subheader("Последние изменения данных")

    if os.path.exists("last_diff.txt"):
        with open("last_diff.txt", "r", encoding="utf-8") as f:
            diff_text = f.read()

        if not diff_text.strip():
            st.info("Изменений не обнаружено.")
        elif diff_text == "Первичная инициализация. Все данные добавлены.":
            st.success(diff_text)
        else:
            html = """
            <div style='font-family: ui-monospace, SFMono-Regular, Consolas, "Liberation Mono", Menlo, monospace; 
                        font-size: 14px; 
                        line-height: 1.5; 
                        background-color: #ffffff; 
                        border: 1px solid #d0d7de; 
                        border-radius: 6px; 
                        overflow-x: auto;'>
            """
            for line in diff_text.split('\n'):
                # Экранируем HTML-символы, если они есть в JSON
                safe_line = line.replace('<', '&lt;').replace('>', '&gt;')

                if line.startswith('+') and not line.startswith('+++'):
                    # Зеленый (добавление)
                    html += f"<div style='background-color: #e6ffec; color: #1a7f37; padding: 0 10px;'>{safe_line}</div>"
                elif line.startswith('-') and not line.startswith('---'):
                    # Красный (удаление)
                    html += f"<div style='background-color: #ffebe9; color: #cf222e; padding: 0 10px;'>{safe_line}</div>"
                elif line.startswith('@@'):
                    # Голубой (информация о строках)
                    html += f"<div style='background-color: #ddf4ff; color: #0969da; padding: 0 10px; margin-top: 5px; border-top: 1px solid #d0d7de;'>{safe_line}</div>"
                elif line.startswith('---') or line.startswith('+++'):
                    # Заголовки файлов (жирный текст)
                    html += f"<div style='font-weight: bold; color: #24292f; padding: 5px 10px;'>{safe_line}</div>"
                else:
                    # Обычный текст (без изменений)
                    html += f"<div style='color: #24292f; padding: 0 10px;'>{safe_line}</div>"

            html += "</div>"

            st.markdown(html, unsafe_allow_html=True)

            st.download_button("📥 Скачать diff", data=diff_text, file_name="patch.diff", mime="text/plain")
    else:
        st.warning("История изменений пока пуста. Дождитесь первого обновления.")

# --- ВКЛАДКА НАСТРОЕК ---
with tab_config:
    # 1. Выбор типа источника
    mode = st.radio("Тип источника", ["Сеть (URL)", "Локальный файл"], horizontal=True, index=1 - pipe.config.is_http)

    # 2. Логика источника
    current_source = pipe.config.source if pipe.config.source else ""

    if mode == "Сеть (URL)":
        # Убираем возможные остатки путей к файлам для чистоты ввода
        display_source = current_source if current_source.startswith("http") else "http://localhost:32400/data"
        hint = "Введите полный URL (https://...)"
    else:
        # Если в конфиге пусто, предлагаем ваш стандартный файл-источник
        display_source = current_source if current_source and not current_source.startswith(
            "http") else "actual_data.json"
        hint = "Имя файла или полный путь к источнику"

    new_source = st.text_input("Источник данных", value=display_source, help=hint)

    # 3. Остальные параметры
    new_int = st.number_input("Интервал обновления (сек)", value=pipe.config.update_interval, min_value=1)

    new_path = st.text_input(
        "Путь сохранения (local_path)",
        value=pipe.config.local_path,
        help="Куда пайплайн сохраняет 'слепок' данных для работы"
    )

    use_wd = st.checkbox("Использовать Обработку события изменения локальных файлов",
                         value=getattr(pipe.config, 'use_watchdog', False),
                         help="Мгновенное обновление при изменении файла без ожидания таймера (только для локальных файлов)")

    # 4. Сохранение
    if st.button("💾 Сохранить"):
        with open("config.conf", "w", encoding="utf-8") as f:
            f.write(f"source = {new_source.strip()}\n")
            f.write(f"update_interval = {new_int}\n")
            f.write(f"local_path = {new_path.strip()}\n")
            f.write(f"use_watchdog = {str(bool(use_wd)).lower()}\n")

        st.success("Конфигурация обновлена")
        st.rerun()

# --- ВКЛАДКА ЛОГОВ ---
with tab_logs:
    if os.path.exists("pipeline.log"):
        with open("pipeline.log", "r", encoding="utf-8") as f:
            raw_content = f.read()

        # Разделяем логи по дате (начало новой записи)
        # Регулярка ищет паттерн ГГГГ-ММ-ДД
        import re

        log_entries = re.split(r'(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})', raw_content)

        # Собираем записи обратно (дата + текст)
        parsed_logs = []
        for i in range(1, len(log_entries), 2):
            parsed_logs.append(log_entries[i] + log_entries[i + 1])

        parsed_logs = parsed_logs[::-1]  # Новые сверху

        # Фильтры
        f1, f2 = st.columns([2, 1])
        with f1:
            lvls = st.multiselect("Уровни", ["INFO", "WARNING", "ERROR", "DEBUG"], default=["INFO", "WARNING", "ERROR"])
        with f2:
            limit_choice = st.selectbox("Показать строк", options=[50, 100, 500, "Все"], index=1)
            limit = len(parsed_logs) if limit_choice == "Все" else limit_choice

        # Рендеринг логов
        count = 0
        for entry in parsed_logs:
            if count >= limit: break

            # Определяем уровень для фильтрации и цвета
            current_lvl = "INFO"
            if "[ERROR]" in entry:
                current_lvl = "ERROR"
            elif "[WARNING]" in entry:
                current_lvl = "WARNING"
            elif "[DEBUG]" in entry:
                current_lvl = "DEBUG"

            if current_lvl in lvls:
                # Если это ошибка и в ней есть Traceback
                if "Traceback" in entry:
                    header = entry.split('\n')[0]  # Берем только первую строку для заголовка
                    color = {"ERROR" : "🔴", "WARNING": "🟡"}.get(current_lvl, "🟢")
                    with st.expander(f"{color} {header}"):
                        st.code(entry, language="python")
                else:
                    # Обычные логи выводим компактно
                    st.text(entry.strip())
                count += 1
    else:
        st.warning("Логи не найдены")