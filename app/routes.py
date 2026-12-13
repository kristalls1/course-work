
import os
import re
import uuid
import csv
import io
from datetime import date, datetime
from decimal import Decimal

from flask import (
    Blueprint, current_app, render_template, request,
    redirect, url_for, flash, abort, make_response, jsonify, Response, stream_with_context
)
from werkzeug.utils import secure_filename
from mysql.connector import Error


bp = Blueprint("main", __name__)


# Назви таблиць
LABELS = {
    "persons": "Особи",
    "employees": "Працівники",
    "cases": "Кримінальні справи",
    "case_persons": "Учасники справ",
    "offense_types": "Типи правопорушень",
    "offenses": "Правопорушення",
    "locations": "Місця подій",
    "events": "Події",
    "materials": "Матеріали",
    "case_materials": "Матеріали справ"
}


# Іконки таблиць
ICONS = {
    "persons": "users",
    "employees": "badge",
    "cases": "folder",
    "case_persons": "users-round",
    "offense_types": "scale",
    "offenses": "file-warning",
    "locations": "map-pin",
    "events": "calendar-days",
    "materials": "paperclip",
    "case_materials": "files"
}


# Таблиці-зв’язки залишаються в БД, але не показуються як окремі розділи інтерфейсу.
NAV_LABELS = {key: value for key, value in LABELS.items() if key != "case_materials"}
ALLOWED_TABLES = set(LABELS)

# Зрозумілі назви колонок для користувача.
COLUMN_LABELS = {
    "person_id": "Особа",
    "employee_id": "Відповідальний працівник",
    "case_id": "Кримінальна справа",
    "location_id": "Місце події",
    "offense_type_id": "Вид правопорушення",
    "material_id": "Матеріал",
    "event_id": "Подія",
    "offense_id": "Правопорушення",
    "first_name": "Ім’я",
    "last_name": "Прізвище",
    "date_of_birth": "Дата народження",
    "phone": "Телефон",
    "email": "Електронна пошта",
    "address": "Адреса",
    "case_number": "Номер справи",
    "opened_at": "Дата відкриття",
    "closed_at": "Дата закриття",
    "status": "Статус",
    "description": "Опис",
    "position": "Посада",
    "police_rank": "Звання",
    "event_type": "Тип події",
    "event_date": "Дата події",
    "event_time": "Час події",
    "article": "Стаття КК України",
    "offense_date": "Дата правопорушення",
    "city": "Місто",
    "street": "Вулиця",
    "building": "Будинок",
    "name": "Назва",
    "type": "Тип",
    "file_path": "Файл",
    "created_at": "Дата додавання",
    "role": "Роль у справі",
}


# Отримання підключення до БД
def db():
    return current_app.db


# Перевірка назв таблиць і стовпців
def ident(name):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        abort(400)
    return f"`{name}`"


# Отримання структури таблиці
def schema(table):
    cols = db().query("""
        SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, IS_NULLABLE,
               COLUMN_KEY, EXTRA, CHARACTER_MAXIMUM_LENGTH, COLUMN_DEFAULT
        FROM information_schema.COLUMNS
        WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s
        ORDER BY ORDINAL_POSITION
    """, (current_app.config["MYSQL_DATABASE"], table))

    fks = db().query("""
        SELECT COLUMN_NAME, REFERENCED_TABLE_NAME, REFERENCED_COLUMN_NAME
        FROM information_schema.KEY_COLUMN_USAGE
        WHERE TABLE_SCHEMA=%s
          AND TABLE_NAME=%s
          AND REFERENCED_TABLE_NAME IS NOT NULL
    """, (current_app.config["MYSQL_DATABASE"], table))

    pk = [
        c["COLUMN_NAME"]
        for c in cols
        if c["COLUMN_KEY"] == "PRI"
    ]

    return cols, fks, pk


# Отримання ВСІХ записів таблиці без обмеження LIMIT
def table_rows(table, search=""):
    cols, fks, pk = schema(table)

    searchable = [
        c["COLUMN_NAME"]
        for c in cols
        if c["DATA_TYPE"] in (
            "varchar", "char", "text", "int", "date", "datetime"
        )
    ]

    sql = f"SELECT * FROM {ident(table)}"
    params = []

    # Пошук за всіма текстовими та відповідними числовими полями
    if search and searchable:
        sql += " WHERE " + " OR ".join(
            f"CAST({ident(c)} AS CHAR) LIKE %s"
            for c in searchable
        )
        params = [f"%{search}%"] * len(searchable)

    # Для зовнішніх ключів додаємо читабельне представлення пов’язаного запису.
    # Початкові ID залишаються в рядку для редагування/видалення та збереження зв’язків.
    display_expressions = {
        ("persons", "person_id"): "(SELECT CONCAT_WS(' ', p.first_name, p.last_name) FROM persons p WHERE p.person_id = t.person_id)",
        ("employees", "employee_id"): "(SELECT CONCAT_WS(' ', p.first_name, p.last_name) FROM employees e JOIN persons p ON p.person_id=e.person_id WHERE e.employee_id=t.employee_id)",
        ("cases", "case_id"): "(SELECT c.case_number FROM cases c WHERE c.case_id=t.case_id)",
        ("locations", "location_id"): "(SELECT CONCAT_WS(', ', l.city, NULLIF(CONCAT_WS(' ', l.street, l.building), '')) FROM locations l WHERE l.location_id=t.location_id)",
        ("offense_types", "offense_type_id"): "(SELECT ot.name FROM offense_types ot WHERE ot.offense_type_id=t.offense_type_id)",
        ("materials", "material_id"): "(SELECT m.name FROM materials m WHERE m.material_id=t.material_id)",
    }
    select_display = []
    for fk in fks:
        ref_table = fk["REFERENCED_TABLE_NAME"]
        fk_column = fk["COLUMN_NAME"]
        expression = display_expressions.get((ref_table, fk_column))
        if expression:
            select_display.append(f"{expression} AS {ident('__display_' + fk_column)}")

    if select_display:
        sql = sql.replace("SELECT *", "SELECT t.*, " + ", ".join(select_display), 1)
        sql = sql.replace(f"FROM {ident(table)}", f"FROM {ident(table)} t", 1)

    rows = db().query(sql, tuple(params))

    # Формуємо значення первинного ключа для посилань редагування та видалення.
    # Підтримується як звичайний, так і складений первинний ключ.
    for row in rows:
        row["_pk_key"] = "~".join(str(row[column]) for column in pk)

    return rows, cols, pk


# Отримання варіантів для зовнішніх ключів
def fk_options(fks):
    options = {}

    for fk in fks:
        table = fk["REFERENCED_TABLE_NAME"]
        column = fk["REFERENCED_COLUMN_NAME"]

        if table not in ALLOWED_TABLES:
            continue

        tcols, _, _ = schema(table)
        names = [x["COLUMN_NAME"] for x in tcols]

        display = next(
            (
                x for x in (
                    "name", "case_number", "last_name",
                    "first_name", "city", "position"
                )
                if x in names
            ),
            column
        )

        if display != column and "first_name" in names and "last_name" in names:
            rows = db().query(
                f"""
                SELECT {ident(column)} AS id,
                       CONCAT(first_name, ' ', last_name) AS label
                FROM {ident(table)}
                ORDER BY id
                """
            )
        else:
            rows = db().query(
                f"""
                SELECT {ident(column)} AS id,
                       CONCAT({ident(display)}, ' (#', {ident(column)}, ')') AS label
                FROM {ident(table)}
                ORDER BY id
                """
            )

        options[fk["COLUMN_NAME"]] = rows

    return options


# Перетворення значень відповідно до типів MySQL
def cast_value(value, col):
    typ = col["DATA_TYPE"]

    if value == "" and col["IS_NULLABLE"] == "YES":
        return None

    if typ in ("int", "bigint", "smallint", "mediumint", "tinyint"):
        return int(value) if value != "" else None

    if typ in ("decimal", "float", "double"):
        return Decimal(value) if value else None

    if typ == "date":
        return value or None

    if typ in ("datetime", "timestamp"):
        return value.replace("T", " ") if value else None

    return value if value != "" else None


# Отримання глобальних змінних для шаблонів
@bp.app_context_processor
def inject_globals():
    return {
        "table_labels": NAV_LABELS,
        "table_icons": ICONS
    }


# Головна сторінка
@bp.route("/")
def dashboard():
    counts = {}
    recent = []

    try:
        for table in LABELS:
            counts[table] = db().query(
                f"SELECT COUNT(*) AS n FROM {ident(table)}",
                fetch="one"
            )["n"]

        recent = db().query("""
            SELECT
                c.case_id,
                c.case_number,
                c.status,
                c.opened_at,
                CONCAT(p.first_name, ' ', p.last_name) AS officer
            FROM cases c
            JOIN employees e ON e.employee_id = c.employee_id
            JOIN persons p ON p.person_id = e.person_id
            ORDER BY c.opened_at DESC
            LIMIT 8
        """)

        return render_template(
            "dashboard.html",
            counts=counts,
            recent=recent,
            db_error=None
        )

    except Error as e:
        return render_template(
            "dashboard.html",
            counts={},
            recent=[],
            db_error=str(e)
        )


# Перегляд таблиці та пошук
@bp.route("/<table>")
def listing(table):
    if table not in ALLOWED_TABLES:
        abort(404)

    search = request.args.get("q", "").strip()

    try:
        rows, cols, pk = table_rows(table, search=search)

        return render_template(
            "list.html",
            table=table,
            title=LABELS[table],
            rows=rows,
            columns=cols,
            visible_columns=cols,
            pk=pk,
            search=search,
            column_labels=COLUMN_LABELS
        )

    except Error as e:
        flash(f"Помилка читання таблиці: {e}", "danger")
        return redirect(url_for("main.dashboard"))


# Створення нового запису
@bp.route("/<table>/new", methods=["GET", "POST"])
def create(table):
    if table not in ALLOWED_TABLES:
        abort(404)

    cols, fks, pk = schema(table)

    if request.method == "POST":
        try:
            fields = []
            values = []

            for col in cols:
                name = col["COLUMN_NAME"]

                if "auto_increment" in col["EXTRA"]:
                    continue

                if name not in request.form:
                    continue

                fields.append(ident(name))
                values.append(
                    cast_value(request.form.get(name), col)
                )

            if not fields:
                raise ValueError("Немає полів для збереження.")

            sql = (
                f"INSERT INTO {ident(table)} "
                f"({', '.join(fields)}) "
                f"VALUES ({', '.join(['%s'] * len(values))})"
            )

            db().execute(sql, tuple(values))

            flash("Запис успішно створено.", "success")

            return redirect(
                url_for("main.listing", table=table)
            )

        except (Error, ValueError, TypeError) as e:
            flash(f"Не вдалося створити запис: {e}", "danger")

    return render_template(
        "form.html",
        table=table,
        title=LABELS[table],
        mode="new",
        columns=cols,
        fks=fks,
        options=fk_options(fks),
        record={},
        pk=pk,
        column_labels=COLUMN_LABELS
    )


# Редагування запису
@bp.route("/<table>/<path:key>/edit", methods=["GET", "POST"])
def edit(table, key):
    if table not in ALLOWED_TABLES:
        abort(404)

    cols, fks, pk = schema(table)

    if not pk:
        abort(400)

    key_parts = key.split("~")

    if len(key_parts) != len(pk):
        abort(404)

    where = " AND ".join(
        f"{ident(k)}=%s"
        for k in pk
    )

    record = db().query(
        f"SELECT * FROM {ident(table)} WHERE {where}",
        tuple(key_parts),
        fetch="one"
    )

    if not record:
        abort(404)

    if request.method == "POST":
        try:
            sets = []
            values = []

            for col in cols:
                name = col["COLUMN_NAME"]

                if (
                    name in pk
                    or "auto_increment" in col["EXTRA"]
                    or name not in request.form
                ):
                    continue

                sets.append(f"{ident(name)}=%s")
                values.append(
                    cast_value(request.form.get(name), col)
                )

            if sets:
                db().execute(
                    f"UPDATE {ident(table)} "
                    f"SET {', '.join(sets)} "
                    f"WHERE {where}",
                    tuple(values + key_parts)
                )

            flash("Запис успішно оновлено.", "success")

            return redirect(
                url_for("main.listing", table=table)
            )

        except (Error, ValueError, TypeError) as e:
            flash(f"Не вдалося оновити запис: {e}", "danger")

    return render_template(
        "form.html",
        table=table,
        title=LABELS[table],
        mode="edit",
        columns=cols,
        fks=fks,
        options=fk_options(fks),
        record=record,
        pk=pk,
        column_labels=COLUMN_LABELS
    )


# Видалення запису
@bp.route("/<table>/<path:key>/delete", methods=["POST"])
def delete(table, key):
    if table not in ALLOWED_TABLES:
        abort(404)

    cols, fks, pk = schema(table)
    parts = key.split("~")

    if len(parts) != len(pk):
        abort(404)

    where = " AND ".join(
        f"{ident(k)}=%s"
        for k in pk
    )

    try:
        db().execute(
            f"DELETE FROM {ident(table)} WHERE {where}",
            tuple(parts)
        )

        flash("Запис видалено.", "success")

    except Error as e:
        flash(
            "Не вдалося видалити запис. "
            f"Можливо, на нього посилаються інші таблиці. Деталі: {e.msg}",
            "danger"
        )

    return redirect(
        url_for("main.listing", table=table)
    )



# Перевірка та читання CSV. Ця функція використовується і для попереднього перегляду, і для імпорту.
def read_import_csv(upload, table):
    if table not in ALLOWED_TABLES:
        raise ValueError("Оберіть коректну таблицю для імпорту.")
    if not upload or not upload.filename:
        raise ValueError("Оберіть CSV-файл.")
    if not upload.filename.lower().endswith(".csv"):
        raise ValueError("Підтримуються лише CSV-файли.")

    raw = upload.read()
    if len(raw) > 10 * 1024 * 1024:
        raise ValueError("Розмір файлу перевищує 10 МБ.")
    try:
        content = raw.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise ValueError("Файл має бути збережений у кодуванні UTF-8.") from exc

    try:
        dialect = csv.Sniffer().sniff(content[:4096], delimiters=",;\t")
    except csv.Error:
        dialect = csv.excel
    reader = csv.DictReader(io.StringIO(content), dialect=dialect)
    headers = [h.strip() for h in (reader.fieldnames or []) if h]
    if not headers:
        raise ValueError("У CSV не знайдено заголовків стовпців.")
    if len(headers) != len(set(headers)):
        raise ValueError("У CSV є повторювані назви стовпців.")

    columns_info, _, _ = schema(table)
    by_name = {c["COLUMN_NAME"]: c for c in columns_info}
    unknown = [h for h in headers if h not in by_name]
    if unknown:
        raise ValueError("Невідомі для цієї таблиці стовпці: " + ", ".join(unknown))

    generated = {c["COLUMN_NAME"] for c in columns_info if "auto_increment" in (c.get("EXTRA") or "")}
    missing_required = [
        c["COLUMN_NAME"] for c in columns_info
        if c["COLUMN_NAME"] not in headers
        and c["COLUMN_NAME"] not in generated
        and c["IS_NULLABLE"] == "NO"
        and c["COLUMN_DEFAULT"] is None
    ]
    if missing_required:
        raise ValueError("У CSV відсутні обов'язкові стовпці: " + ", ".join(missing_required))

    rows = []
    for line_no, item in enumerate(reader, start=2):
        if not item or all((v or "").strip() == "" for v in item.values()):
            continue
        if len(rows) >= 10000:
            raise ValueError("За один імпорт можна завантажити не більше 10 000 рядків.")
        values = []
        for name in headers:
            value = item.get(name)
            value = value.strip() if isinstance(value, str) else value
            col = by_name[name]
            # Перевірку порожніх NOT NULL полів навмисно виконуємо
            # під час INSERT у межах транзакції, а не на етапі preview.
            # Так помилка в будь-якому рядку спричинить ROLLBACK усього пакета.
            if value == "" and col["IS_NULLABLE"] == "YES":
                value = None
            values.append(value)
        rows.append(tuple(values))

    if not rows:
        raise ValueError("У CSV немає даних для імпорту.")
    return headers, rows


@bp.route("/import", methods=["GET"])
def import_data():
    return render_template("import.html", title="Імпорт даних", tables=LABELS)


@bp.route("/import/preview", methods=["POST"])
def import_preview():
    table = request.form.get("table", "")
    uploads = [f for f in request.files.getlist("files") if f and f.filename]
    # Backward compatibility with the previous single-file field.
    if not uploads and request.files.get("file"):
        uploads = [request.files.get("file")]
    try:
        if not uploads:
            raise ValueError("Оберіть хоча б один CSV-файл.")
        if len(uploads) > 20:
            raise ValueError("За один пакет можна вибрати не більше 20 CSV-файлів.")

        groups = []
        total = 0
        common_headers = None
        for upload in uploads:
            headers, rows = read_import_csv(upload, table)
            if common_headers is None:
                common_headers = headers
            elif headers != common_headers:
                raise ValueError(
                    f"Файл «{upload.filename}» має інший набір або порядок стовпців. "
                    "Усі файли одного пакета для вибраної таблиці повинні мати однакові заголовки."
                )
            groups.append({
                "filename": secure_filename(upload.filename) or upload.filename,
                "headers": headers,
                "rows": [[v if v is not None else "—" for v in row] for row in rows],
                "count": len(rows),
            })
            total += len(rows)
        if total > 50000:
            raise ValueError("Загальна кількість рядків у пакеті не може перевищувати 50 000.")
        return jsonify({"ok": True, "headers": common_headers, "groups": groups, "total": total, "files": len(groups)})
    except (Error, ValueError, TypeError) as exc:
        return jsonify({"ok": False, "message": str(exc)}), 400


@bp.route("/import/stream", methods=["POST"])
def import_stream():
    table = request.form.get("table", "")
    uploads = [f for f in request.files.getlist("files") if f and f.filename]
    if not uploads and request.files.get("file"):
        uploads = [request.files.get("file")]
    try:
        if not uploads:
            raise ValueError("Оберіть хоча б один CSV-файл.")
        if len(uploads) > 20:
            raise ValueError("За один пакет можна вибрати не більше 20 CSV-файлів.")

        if table not in ALLOWED_TABLES:
            raise ValueError("Оберіть коректну таблицю для імпорту.")

        batches = []
        common_headers = None
        total = 0
        for upload in uploads:
            headers, rows = read_import_csv(upload, table)
            if common_headers is None:
                common_headers = headers
            elif headers != common_headers:
                raise ValueError(f"Файл «{upload.filename}» має інші заголовки CSV.")
            batches.append({"filename": upload.filename, "rows": rows})
            total += len(rows)
        if total > 50000:
            raise ValueError("Загальна кількість рядків у пакеті не може перевищувати 50 000.")

        columns_info, _, _ = schema(table)
        generated = {
            c["COLUMN_NAME"] for c in columns_info
            if "auto_increment" in (c.get("EXTRA") or "")
        }
        required_columns = [
            c["COLUMN_NAME"] for c in columns_info
            if c["COLUMN_NAME"] in common_headers
            and c["IS_NULLABLE"] == "NO"
            and c["COLUMN_DEFAULT"] is None
            and c["COLUMN_NAME"] not in generated
        ]
    except (Error, ValueError, TypeError) as exc:
        return jsonify({"type": "error", "message": str(exc), "rolled_back": True}), 400

    def event_stream():
        import json
        # Структура файлів перевірена заздалегідь, а значення кожного рядка
        # перевіряються безпосередньо в одній транзакції імпорту.
        for event in db().import_file_batches_stream(
            table, common_headers, batches,
            required_columns=required_columns, delay=0.8
        ):
            yield json.dumps(event, ensure_ascii=False) + "\n"

    return Response(
        stream_with_context(event_stream()),
        mimetype="application/x-ndjson",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"}
    )


@bp.route("/import/template/<table>")
def import_template(table):
    if table not in ALLOWED_TABLES:
        abort(404)
    cols, _, _ = schema(table)
    headers = [
        c["COLUMN_NAME"] for c in cols
        if "auto_increment" not in (c.get("EXTRA") or "")
    ]
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow(headers)
    response = make_response("\ufeff" + output.getvalue())
    response.headers["Content-Type"] = "text/csv; charset=utf-8"
    response.headers["Content-Disposition"] = f'attachment; filename="{table}_template.csv"'
    return response


# Перевірка підключення до бази даних
@bp.route("/health")
def health():
    try:
        db().query("SELECT 1", fetch="one")

        return {
            "status": "ok",
            "database": current_app.config["MYSQL_DATABASE"]
        }

    except Error as e:
        return {
            "status": "error",
            "message": str(e)
        }, 500
