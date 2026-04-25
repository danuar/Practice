import logging
import os
import json
import hashlib
import traceback
import requests
import configparser
import time
import difflib

from datetime import datetime
from pydantic import create_model, BaseModel, ConfigDict, ValidationError
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler

from models import AppConfig
from setup_logging import logger

class PipelineHandler(FileSystemEventHandler):
    def __init__(self, callback, target_file):
        self.callback = callback
        self.target_file = os.path.abspath(target_file)

    def on_modified(self, event):
        # Проверяем, что изменился именно наш файл данных, а не папка
        if os.path.abspath(event.src_path) == self.target_file:
            logger.info(f"Watchdog: обнаружено изменение в {event.src_path}")
            self.callback()


class DataPipeline:
    _config = None
    _config_observer = None
    _data_observer = None
    _dynamic_model = None

    CONFIG_PATH = "config.conf"

    def __init__(self):
        self.config_path = self.CONFIG_PATH
        self.state_path = "state.json"
        self.schema_path = "schema.json"
        self._last_config_mtime = 0
        if DataPipeline._config is None:
            self.refresh_class_config()
            self._setup_config_watchdog()
        self._dynamic_model: BaseModel | None = None
        self.observer = None

    @classmethod
    def refresh_class_config(cls):
        """Читает конфиг и управляет состоянием наблюдателя данных"""
        logger.info(f"Обновление конфигурации из {cls.CONFIG_PATH}")
        try:
            new_conf = {}
            with open(cls.CONFIG_PATH, "r", encoding="utf-8") as f:
                for line in f:
                    if "=" in line:
                        k, v = line.split("=", 1)
                        key = k.strip()
                        val = v.strip()
                        # Приведение типов
                        if val.lower() in ['true', 'false']:
                            new_conf[key] = val.lower() == 'true'
                        elif val.isdigit():
                            new_conf[key] = int(val)
                        else:
                            new_conf[key] = val

            # Сохраняем в атрибут класса (теперь доступно всем экземплярам)
            from types import SimpleNamespace
            cls._config = SimpleNamespace(**new_conf)
            cls._config.is_http = cls._config.source.startswith("http")

            # Динамическое управление вторым Watchdog (для данных)
            cls._manage_data_watchdog()
        except Exception as e:
            logger.error(f"Ошибка чтения конфига: {e}")

    def _setup_config_watchdog(self):
        """Запуск постоянного наблюдателя за файлом настроек"""
        if DataPipeline._config_observer is None:
            DataPipeline._config_observer = Observer()
            handler = PipelineHandler(self.refresh_class_config, self.CONFIG_PATH)
            parent_dir = os.path.dirname(os.path.abspath(self.CONFIG_PATH)) or "."
            DataPipeline._config_observer.schedule(handler, parent_dir, recursive=False)
            DataPipeline._config_observer.start()
            logger.info("Watchdog для config.conf запущен")

    @classmethod
    def _manage_data_watchdog(cls):
        """Включает или выключает наблюдатель данных в зависимости от настроек"""
        should_run = (not cls._config.is_http) and getattr(cls._config, 'use_watchdog', False)

        if cls._data_observer and not should_run:
            cls._data_observer.stop()
            cls._data_observer = None
            logger.info("Watchdog для данных остановлен")

        if should_run and cls._data_observer is None:
            target = cls._config.source
            if os.path.exists(target):
                cls._data_observer = Observer()
                handler = PipelineHandler(lambda: DataPipeline().run_cycle(), target)
                parent_dir = os.path.dirname(os.path.abspath(target)) or "."
                cls._data_observer.schedule(handler, parent_dir, recursive=False)
                cls._data_observer.start()
                logger.info(f"Watchdog для данных запущен: {target}")

    def run_cycle(self):
        state = self.get_state()
        if not state:
            return
        state['error_trace'] = None
        logger.debug(f"Запуск актуализации данных {state=}")

        try:
            if not self.config:
                raise ValueError("Конфигурация не загружена")
            verifyed_local_file = not self.config.need_check_local_file
            # Проверка локального кэша перед запросом
            if self.config.need_check_local_file and os.path.exists(self.config.local_path) and state.get('last_hash'):
                with open(self.config.local_path, 'rb') as f:
                    l_content = f.read()
                    verifyed_local_file = hashlib.md5(l_content).hexdigest() == state['last_hash']
            if self.config.is_http:
                resp = requests.get(self.config.source, timeout=5)
                resp.raise_for_status()
                content = resp.content  # Сохраняем сырые байты
                cur_md5 = hashlib.md5(content).hexdigest()
                new_mark = resp.headers.get('ETag', cur_md5)

                if verifyed_local_file and new_mark == state.get('last_etag'):
                    state['last_update'] = datetime.now().strftime("%H:%M:%S %d.%m.%Y")
                    state['metrics']['status'] = "Success (No changes etag)"
                    self._save_state(state)
                    return "Актуально (ETag)", state

                data = resp.json()
                state['last_etag'] = new_mark
            else:
                if not os.path.exists(self.config.source):
                    raise FileNotFoundError(f"Файл {self.config.source} не найден")
                with open(self.config.source, 'rb') as f:
                    content = f.read()
                new_mark = hashlib.md5(content).hexdigest()
                cur_md5 = new_mark

                if new_mark == state.get('last_hash'):
                    state['last_update'] = datetime.now().strftime("%H:%M:%S %d.%m.%Y")
                    state['metrics']['status'] = "Success (No changes hash)"
                    self._save_state(state)
                    return "Актуально (Hash)", state

                data = json.loads(content)
                state['last_hash'] = new_mark

            # --- РАБОТА СО СХЕМОЙ И МОДЕЛЬЮ ---
            sample = data[0] if isinstance(data, list) and data else data
            strict_config = {"extra": "forbid"}

            # Если схемы еще нет — создаем её (Первичная формация)
            if not os.path.exists(self.schema_path):
                logger.info("Первичная генерация схемы данных")
                DynamicModel = create_model("DynamicModel", __config__=strict_config, **{k: (type(v), ...) for k, v in sample.items()})
                with open(self.schema_path, 'w', encoding='utf-8') as f:
                    json.dump(DynamicModel.model_json_schema(), f, indent=4)
                self._dynamic_model = DynamicModel
            elif self._dynamic_model is None:
                with open(self.schema_path, 'r', encoding='utf-8') as f:
                    schema_data = json.load(f)

                fields = {}
                properties = schema_data.get("properties", {})
                sample = data[0] if isinstance(data, list) and data else data

                for field_name in properties.keys():
                    val = sample.get(field_name)
                    # Если поля из схемы нет в новых данных, Pydantic сам кинет ошибку при валидации
                    fields[field_name] = (type(val) if val is not None else object, ...)

                self._dynamic_model = create_model("DynamicModel", __config__=strict_config, **fields)
                logger.info("Модель воссоздана из сохраненной схемы")

            # Валидация всех входящих данных
            for item in data:
                self._dynamic_model.model_validate(item, strict=True)

            # --- ЗАВЕРШЕНИЕ И СОХРАНЕНИЕ ---
            self.get_diff(l_content, data)
            old_count = state['metrics'].get('count', 0)
            state['last_update'] = datetime.now().strftime("%H:%M:%S %d.%m.%Y")
            state['metrics'] = {"status": "Success", "count": len(data), "delta": len(data) - old_count}
            state['last_hash'] = cur_md5

            self._save_state(state)

            with open(self.config.local_path, 'wb') as f:
                f.write(content)

            logger.info(f"Цикл завершен. Записей: {len(data)}")
            return "Обновлено", state

        except Exception as e:
            full_trace = traceback.format_exc()
            logger.error(f"Критическая ошибка в цикле:\n{full_trace}")
            if 'metrics' not in state: state['metrics'] = {}
            state['metrics']['status'] = "Error"
            state['error_trace'] = full_trace
            self._save_state(state)
            return f"Ошибка: {e}", state

    def get_diff(self, old_data, data):
        diff_path = "last_diff.txt"
        if os.path.exists(self.config.local_path):
            try:
                old_data = json.loads(old_data)

                # Форматируем оба словаря с одинаковыми отступами, чтобы сравнение было корректным
                old_str = json.dumps(old_data, indent=4, ensure_ascii=False).splitlines()
                new_str = json.dumps(data, indent=4, ensure_ascii=False).splitlines()

                # Генерируем Git-подобный diff
                diff = list(difflib.unified_diff(
                    old_str, new_str,
                    fromfile='Текущая версия',
                    tofile='Новая версия',
                    lineterm=''
                ))

                # Сохраняем разницу
                with open(diff_path, "w", encoding="utf-8") as df:
                    df.write('\n'.join(diff))
            except Exception as e:
                logger.error(f"Не удалось сгенерировать diff: {e}", exc_info=e)
        else:
            # Если старого файла нет (первый запуск)
            with open(diff_path, "w", encoding="utf-8") as df:
                df.write("Первичная инициализация. Все данные добавлены.")

    def get_state(self):
        if not os.path.exists(self.state_path):
            return {"metrics": {"status": "Idle", "count": 0, "delta": 0}, "error_trace": None}
        try:
            return json.load(open(self.state_path, 'r', encoding='utf-8'))
        except Exception as e:
            return None  # Файл заблокирован, можно скипать обновление уже произошло

    def _save_state(self, state):
        json.dump(state, open(self.state_path, 'w', encoding='utf-8'), indent=4, ensure_ascii=False)

    @property
    def config(self):
        return DataPipeline._config