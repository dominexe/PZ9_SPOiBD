import psycopg2
from psycopg2 import extras, sql, Error
import logging
from typing import Any, Dict, List, Optional, Union, Tuple


class PostgresManager:
    """
    Адаптированный менеджер для PostgreSQL
    Основан на SQLManager с учётом особенностей:
    - Плейсхолдеры %s (совместимы)
    - RealDictCursor для возврата словарей
    - Поддержка ILIKE, JSONB, ARRAY
    - RETURNING для INSERT/UPDATE/DELETE
    """

    def __init__(self, config: dict, log_file: str = 'postgres_queries.log'):
        # Адаптация конфига под psycopg2
        self.config = {
            'host': config.get('host', 'localhost'),
            'port': config.get('port', 5432),
            'dbname': config.get('database', config.get('dbname')),
            'user': config.get('user'),
            'password': config.get('password'),
            **{k: v for k, v in config.items()
               if k not in ['host', 'port', 'database', 'dbname', 'user', 'password']}
        }
        self.connection = None
        self.cursor = None
        self._last_query = None
        self._last_params = None
        self._setup_logging(log_file)

    def _setup_logging(self, log_file: str):
        logging.basicConfig(
            filename=log_file,
            level=logging.INFO,
            format='%(asctime)s | %(levelname)s | %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S',
            force=True
        )
        self.logger = logging.getLogger("PostgresManager")

    def connect(self):
        try:
            self.connection = psycopg2.connect(**self.config)
            # RealDictCursor возвращает строки как словари
            self.cursor = self.connection.cursor(cursor_factory=extras.RealDictCursor)
            self.logger.info("✅ CONNECTED TO POSTGRESQL")
        except Error as e:
            self.logger.error(f"❌ CONNECTION FAILED: {e}")
            raise

    def disconnect(self):
        if self.cursor:
            self.cursor.close()
        if self.connection:
            self.connection.close()
            self.logger.info("🔌 DISCONNECTED")

    def __enter__(self):
        self.connect()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_type:
            self.logger.error(f"⚠️ RUNTIME ERROR: {exc_val}")
            if self.connection:
                self.connection.rollback()
        self.disconnect()
        return False

    def _build_condition(self, key: str, value, use_ilike: bool = False):
        """PostgreSQL-версия: поддержка ILIKE, JSONB (@>), массивов"""
        if '__' in key:
            col, op = key.rsplit('__', 1)
            op_upper = op.upper()

            # PostgreSQL-специфичные операторы
            if op_upper == 'ILIKE':
                return f"{col} ILIKE %s", [value]
            elif op_upper == 'NOT ILIKE':
                return f"{col} NOT ILIKE %s", [value]
            elif op_upper == 'JSON_CONTAINS' and isinstance(value, (dict, str)):
                # Оператор @> для JSONB
                return f"{col} @> %s", [psycopg2.extras.Json(value) if isinstance(value, dict) else value]
            elif op_upper == 'ARRAY_CONTAINS' and isinstance(value, list):
                return f"{col} @> %s", [value]
            elif op_upper == 'IN' and isinstance(value, (list, tuple)):
                placeholders = ', '.join(['%s'] * len(value))
                return f"{col} IN ({placeholders})", list(value)
            elif op_upper == 'IS NULL':
                return f"{col} IS NULL", []
            elif op_upper in ('>', '<', '>=', '<=', '!=', '<>', '='):
                return f"{col} {op_upper} %s", [value]
            elif op_upper in ('GTE', 'GT', 'LTE', 'LT', 'NE'):
                op_map = {'GTE': '>=', 'GT': '>', 'LTE': '<=', 'LT': '<', 'NE': '!='}
                return f"{col} {op_map[op_upper]} %s", [value]
            else:
                return f"{col} = %s", [value]
        else:
            if value is None:
                return f"{key} IS NULL", []
            elif use_ilike and isinstance(value, str) and '%' in value:
                return f"{key} ILIKE %s", [value]
            else:
                return f"{key} = %s", [value]

    def _build_where_clause(self, conditions: dict, logic: str = 'AND',
                            use_ilike: bool = False) -> tuple:
        if not conditions:
            return "", []
        clauses = []
        params = []
        for key, value in conditions.items():
            clause, param_list = self._build_condition(key, value, use_ilike)
            clauses.append(clause)
            params.extend(param_list)
        return f" WHERE {' {} '.format(logic).join(clauses)}", params

    def _execute_query(self, query: str, params: Optional[List] = None,
                       fetch: bool = False, return_id: bool = False,
                       returning: Optional[List[str]] = None) -> Any:
        try:
            self._last_query = query
            self._last_params = params or ()
            self.logger.info(f"🔍 EXECUTE: {query} | PARAMS: {params}")

            self.cursor.execute(query, params or ())

            if fetch:
                return self.cursor.fetchall()

            # Поддержка RETURNING
            if returning and self.cursor.description:
                return self.cursor.fetchall()

            self.connection.commit()

            if return_id:
                # В PostgreSQL lastrowid не всегда надёжен, лучше использовать RETURNING
                return self.cursor.lastrowid
            return self.cursor.rowcount

        except Error as e:
            self.logger.error(f"❌ QUERY ERROR: {e} | QUERY: {query}")
            self.connection.rollback()
            raise

    # === CRUD с PostgreSQL-фичами ===

    def create_table(self, name: str, columns: Dict[str, str],
                     if_not_exists: bool = True) -> bool:
        cols = []
        type_map = {
            'INT AUTO_INCREMENT': 'SERIAL PRIMARY KEY',
            'DATETIME': 'TIMESTAMP',
            'BOOLEAN': 'BOOLEAN',
            'JSON': 'JSONB',
        }
        for k, v in columns.items():
            pg_type = type_map.get(v.upper(), v)
            cols.append(f"{k} {pg_type}")

        exists = "IF NOT EXISTS " if if_not_exists else ""
        query = f"CREATE TABLE {exists}{name} ({', '.join(cols)})"
        self._execute_query(query)
        return True

    def insert(self, table, data, returning):
        if not data:
            return None
        columns = ', '.join(data.keys())
        placeholders = ', '.join(['%s'] * len(data))
        query = f"INSERT INTO {table} ({columns}) VALUES ({placeholders})"

        if returning:
            query += f" RETURNING {', '.join(returning)}"
            return self._execute_query(query, list(data.values()), returning=returning)

        return self._execute_query(query, list(data.values()), return_id=True)


    def select(self, table, columns='*', where=None, order_by=None, limit=None,
               joins: list = None, group_by=None, having=None, offset=None,
               where_logic: str = 'AND', use_ilike: bool = False):
        query = f"SELECT {columns} FROM {table}"
        params = []

        if joins:
            for join_type, join_table, on_condition in joins:
                query += f" {self._add_join(join_table, on_condition, join_type)}"

        if where:
            where_clause, where_params = self._build_where_clause(
                where, where_logic, use_ilike)
            query += where_clause
            params.extend(where_params)

        if group_by:
            query += f" GROUP BY {group_by}"
            if having:
                query += f" HAVING {having}"

        if order_by:
            query += f" ORDER BY {order_by}"

        if limit is not None:
            query += f" LIMIT {int(limit)}"
        if offset is not None:
            query += f" OFFSET {int(offset)}"

        return self._execute_query(query, params, fetch=True)

    def _add_join(self, table: str, condition: str, join_type: str):
        return f"{join_type.upper()} JOIN {table} ON {condition}"

    def join(self, table: str, condition: str):
        self._current_joins.append(self._add_join(table, condition, 'INNER'))
        return self

    def left_join(self, table: str, condition: str):
        self._current_joins.append(self._add_join(table, condition, 'LEFT'))
        return self

    def right_join(self, table: str, condition: str):
        self._current_joins.append(self._add_join(table, condition, 'RIGHT'))
        return self

    def full_join(self, table: str, condition: str):
        # MySQL не поддерживает FULL JOIN нативно, эмулируем
        self._current_joins.append(f"/* FULL JOIN эмуляция: {table} ON {condition} */")
        return self

    def cross_join(self, table: str):
        self._current_joins.append(f"CROSS JOIN {table}")
        return self

    def _reset_joins(self):
        self._current_joins = []

    def update(self, table, data, where, where_logic: str = 'AND',
               returning: Optional[List[str]] = None):
        set_clause = ', '.join([f"{k} = %s" for k in data.keys()])
        where_clause, where_params = self._build_where_clause(where, where_logic)
        query = f"UPDATE {table} SET {set_clause}{where_clause}"
        params = list(data.values()) + where_params

        if returning:
            query += f" RETURNING {', '.join(returning)}"
            return self._execute_query(query, params, returning=returning)

        return self._execute_query(query, params)


    def delete(self, table, where, where_logic: str = 'AND',
               returning: Optional[List[str]] = None):
        where_clause, params = self._build_where_clause(where, where_logic)
        query = f"DELETE FROM {table}{where_clause}"

        if returning:
            query += f" RETURNING {', '.join(returning)}"
            return self._execute_query(query, params, returning=returning)

        return self._execute_query(query, params)


    def union(self, query1: str, params1: list, query2: str, params2: list,
              all: bool = False, order_by: str = None, limit: int = None):
        union_type = "UNION ALL" if all else "UNION"
        final_query = f"({query1}) {union_type} ({query2})"
        if order_by:
            final_query += f" ORDER BY {order_by}"
        if limit:
            final_query += f" LIMIT {limit}"
        all_params = (params1 or []) + (params2 or [])
        return self._execute_query(final_query, all_params, fetch=True)