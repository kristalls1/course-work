import os
import time

import mysql.connector
from mysql.connector import Error


IMPORT_LOCK_NAME = "polis_csv_import_lock"


class Database:
    def __init__(self, config):
        self.config = config

    def connect(self):
        ssl_ca = os.getenv("DB_SSL_CA")

        if not ssl_ca and os.getenv("RENDER"):
            ssl_ca = "/etc/secrets/ca.pem"

        connection_params = {
            "host": self.config["MYSQL_HOST"],
            "port": self.config["MYSQL_PORT"],
            "user": self.config["MYSQL_USER"],
            "password": self.config["MYSQL_PASSWORD"],
            "database": self.config["MYSQL_DATABASE"],
            "charset": "utf8mb4",
            "use_unicode": True,
            "autocommit": False,
        }

        if ssl_ca:
            connection_params.update({
                "ssl_ca": ssl_ca,
                "ssl_verify_cert": True,
                "ssl_verify_identity": True,
            })

        return mysql.connector.connect(**connection_params)

    def query(self, sql, params=(), fetch="all"):
        conn = self.connect()
        try:
            cur = conn.cursor(dictionary=True)
            cur.execute(sql, params)
            if fetch == "one":
                return cur.fetchone()
            if fetch == "none":
                conn.commit()
                return cur.lastrowid
            return cur.fetchall()
        finally:
            conn.close()

    @staticmethod
    def _acquire_write_lock(conn):
        cur = conn.cursor()
        cur.execute("SELECT GET_LOCK(%s, 0)", (IMPORT_LOCK_NAME,))
        acquired = cur.fetchone()[0]
        cur.close()
        if acquired != 1:
            raise Error("Імпорт триває. Поки він не завершиться, зміни в базі заборонені.")

    @staticmethod
    def _release_write_lock(conn):
        try:
            cur = conn.cursor()
            cur.execute("SELECT RELEASE_LOCK(%s)", (IMPORT_LOCK_NAME,))
            cur.fetchone()
            cur.close()
        except Error:
            pass

    def execute(self, sql, params=()):
        """Одна атомарна операція запису; блокується на час імпорту."""
        conn = self.connect()
        lock_acquired = False
        try:
            self._acquire_write_lock(conn)
            lock_acquired = True
            cur = conn.cursor()
            cur.execute(sql, params)
            conn.commit()
            return cur.lastrowid
        except Exception:
            conn.rollback()
            raise
        finally:
            if lock_acquired:
                self._release_write_lock(conn)
            conn.close()

    def import_rows(self, table, columns, rows):
        """Імпортує один CSV у межах ОДНІЄЇ транзакції. Помилка = повний rollback."""
        if not rows:
            raise ValueError("Файл не містить рядків для імпорту.")

        quoted_table = f"`{table}`"
        quoted_columns = ", ".join(f"`{column}`" for column in columns)
        placeholders = ", ".join(["%s"] * len(columns))
        sql = f"INSERT INTO {quoted_table} ({quoted_columns}) VALUES ({placeholders})"

        conn = self.connect()
        lock_acquired = False
        inserted = 0
        try:
            self._acquire_write_lock(conn)
            lock_acquired = True
            conn.start_transaction()
            cur = conn.cursor()

            for row_number, values in enumerate(rows, start=2):
                try:
                    cur.execute(sql, values)
                    inserted += 1
                except Error as exc:
                    raise ValueError(
                        f"Помилка в рядку CSV №{row_number}: {exc.msg}"
                    ) from exc

            conn.commit()
            return inserted
        except Exception:
            conn.rollback()
            raise
        finally:
            if lock_acquired:
                self._release_write_lock(conn)
            conn.close()

    def import_file_batches_stream(
        self, table, columns, batches, required_columns=(), delay=0.8
    ):
        """Імпортує кілька CSV-файлів в одну транзакцію.

        Будь-яка помилка в будь-якому файлі скасовує весь пакет.
        """
        if not batches:
            yield {
                "type": "error",
                "index": None,
                "message": "Пакет не містить файлів.",
                "rolled_back": True,
            }
            return

        quoted_table = f"`{table}`"
        quoted_columns = ", ".join(f"`{column}`" for column in columns)
        placeholders = ", ".join(["%s"] * len(columns))
        sql = f"INSERT INTO {quoted_table} ({quoted_columns}) VALUES ({placeholders})"

        column_positions = {
            name: index for index, name in enumerate(columns)
        }
        required_positions = {
            name: column_positions[name]
            for name in required_columns
            if name in column_positions
        }

        total = sum(len(batch["rows"]) for batch in batches)
        conn = self.connect()
        lock_acquired = False
        inserted = 0
        global_index = 0

        try:
            self._acquire_write_lock(conn)
            lock_acquired = True
            conn.start_transaction()
            cur = conn.cursor()

            for file_index, batch in enumerate(batches):
                filename = batch.get("filename", f"Файл {file_index + 1}")

                for row_index, values in enumerate(batch["rows"]):
                    yield {
                        "type": "processing",
                        "index": global_index,
                        "file_index": file_index,
                        "file": filename,
                        "file_row": row_index + 2,
                        "inserted": inserted,
                        "total": total,
                    }

                    try:
                        # Перевіряємо обов'язкові поля під час обробки рядка.
                        for column_name, position in required_positions.items():
                            value = values[position] if position < len(values) else None
                            if value is None or (
                                isinstance(value, str) and not value.strip()
                            ):
                                raise ValueError(
                                    f"Порожнє обов'язкове поле '{column_name}'"
                                )

                        cur.execute(sql, values)
                        inserted += 1

                    except (Error, ValueError) as exc:
                        conn.rollback()
                        detail = exc.msg if isinstance(exc, Error) else str(exc)
                        yield {
                            "type": "error",
                            "index": global_index,
                            "file_index": file_index,
                            "file": filename,
                            "file_row": row_index + 2,
                            "message": (
                                f"Файл «{filename}», рядок CSV "
                                f"№{row_index + 2}: {detail}"
                            ),
                            "rolled_back": True,
                            "inserted_before_rollback": inserted,
                        }
                        return

                    if delay:
                        time.sleep(delay)

                    yield {
                        "type": "staged",
                        "index": global_index,
                        "file_index": file_index,
                        "file": filename,
                        "inserted": inserted,
                        "total": total,
                    }
                    global_index += 1

            conn.commit()
            yield {
                "type": "done",
                "inserted": inserted,
                "total": total,
                "files": len(batches),
            }

        except GeneratorExit:
            conn.rollback()
            raise
        except Exception as exc:
            conn.rollback()
            yield {
                "type": "error",
                "index": None,
                "message": str(exc),
                "rolled_back": True,
            }
        finally:
            if lock_acquired:
                self._release_write_lock(conn)
            conn.close()

    def import_rows_stream(self, table, columns, rows, delay=0.8):
        """Поступово виконує INSERT в одній транзакції та віддає події прогресу.

        До COMMIT записи не видимі іншим підключенням до БД.
        """
        if not rows:
            raise ValueError("Файл не містить рядків для імпорту.")

        quoted_table = f"`{table}`"
        quoted_columns = ", ".join(f"`{column}`" for column in columns)
        placeholders = ", ".join(["%s"] * len(columns))
        sql = f"INSERT INTO {quoted_table} ({quoted_columns}) VALUES ({placeholders})"

        conn = self.connect()
        lock_acquired = False
        inserted = 0

        try:
            self._acquire_write_lock(conn)
            lock_acquired = True
            conn.start_transaction()
            cur = conn.cursor()

            for index, values in enumerate(rows):
                yield {"type": "processing", "index": index}

                try:
                    cur.execute(sql, values)
                    inserted += 1
                except Error as exc:
                    conn.rollback()
                    yield {
                        "type": "error",
                        "index": index,
                        "message": (
                            f"Помилка в рядку CSV №{index + 2}: {exc.msg}"
                        ),
                        "rolled_back": True,
                    }
                    return

                if delay:
                    time.sleep(delay)

                yield {
                    "type": "staged",
                    "index": index,
                    "inserted": inserted,
                    "total": len(rows),
                }

            conn.commit()
            yield {
                "type": "done",
                "inserted": inserted,
                "total": len(rows),
            }

        except GeneratorExit:
            conn.rollback()
            raise
        except Exception as exc:
            conn.rollback()
            yield {
                "type": "error",
                "index": None,
                "message": str(exc),
                "rolled_back": True,
            }
        finally:
            if lock_acquired:
                self._release_write_lock(conn)
            conn.close()
