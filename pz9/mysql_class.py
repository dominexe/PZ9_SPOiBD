import mysql.connector
import logging
from mysql.connector import Error


class SQLManager:
    def __init__(self, config, log_file='sql_queries.log'):
        self.config = config
        self.connection = None
        self.cursor = None
        self._setup_logging(log_file)

    def _setup_logging(self, log_file):
        logging.basicConfig(
            filename=log_file,
            level=logging.INFO,
            format='%(asctime)s | %(levelname)s | %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )
        self.logger = logging.getLogger("SQLManager")

    def connect(self):
        try:
            self.connection = mysql.connector.connect(**self.config)
            self.cursor = self.connection.cursor(dictionary=True)
            self.logger.info("CONNECTED TO DATABASE")
        except Error as e:
            self.logger.error(f"CONNECTION FAILED: {e}")
            raise

    def disconnect(self):
        if self.cursor:
            self.cursor.close()
        if self.connection:
            self.connection.close()
            self.logger.info("DISCONNECTED")

    def __enter__(self):
        self.connect()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_type:
            self.logger.error(f"RUNTIME ERROR: {exc_val}")
        self.disconnect()
        return False

    def _execute_query(self, query, params=None, fetch=False, return_id=False):
        try:
            self.logger.info(f"EXECUTE: {query} | PARAMS: {params}")
            self.cursor.execute(query, params or ())
            if fetch:
                return self.cursor.fetchall()
            self.connection.commit()
            if return_id:
                return self.cursor.lastrowid
            return self.cursor.rowcount
        except Error as e:
            self.logger.error(f"QUERY ERROR: {e}")
            self.connection.rollback()
            return None

    # === БАЗОВЫЕ CRUD  ===

    def create_table(self, name, columns):
        cols = ', '.join([f"{k} {v}" for k, v in columns.items()])
        query = f"CREATE TABLE IF NOT EXISTS {name} ({cols})"
        self._execute_query(query)

    def insert(self, table, data):
        columns = ', '.join(data.keys())
        placeholders = ', '.join(['%s'] * len(data))
        query = f"INSERT INTO {table} ({columns}) VALUES ({placeholders})"
        return self._execute_query(query, list(data.values()), return_id=True)

    def select(self, table, columns='*', where=None, order_by=None, limit=None,
               joins: list = None, group_by=None, having=None, offset=None,
               where_logic: str = 'AND'):

        self._reset_joins()

        query = f"SELECT {columns} FROM {table}"
        params = []

        if joins:
            for join_type, join_table, on_condition in joins:
                query += f" {self._add_join(join_table, on_condition, join_type)}"

        if where:
            where_clause, where_params = self._build_where_clause(where, where_logic)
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

    def update(self, table, data, where, where_logic: str = 'AND'):
        set_clause = ', '.join([f"{k} = %s" for k in data.keys()])
        where_clause, where_params = self._build_where_clause(where, where_logic)
        query = f"UPDATE {table} SET {set_clause}{where_clause}"
        params = list(data.values()) + where_params
        return self._execute_query(query, params)

    def delete(self, table, where, where_logic: str = 'AND'):
        where_clause, params = self._build_where_clause(where, where_logic)
        query = f"DELETE FROM {table}{where_clause}"
        return self._execute_query(query, params)

    # ========================
    #  СЛОЖНЫЕ ЗАПРОСЫ (JOIN + UNION)
    # ========================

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

    def union(self, query1: str, params1: list, query2: str, params2: list,
              all: bool = False, order_by: str = None, limit: int = None):

        # Объединение результатов двух SELECT-запросов
        # all=True → UNION ALL (не убирает дубликаты, быстрее)

        union_type = "UNION ALL" if all else "UNION"
        final_query = f"({query1}) {union_type} ({query2})"

        if order_by:
            final_query += f" ORDER BY {order_by}"
        if limit:
            final_query += f" LIMIT {limit}"

        all_params = (params1 or []) + (params2 or [])
        return self._execute_query(final_query, all_params, fetch=True)

    # ========================
    # 🔹 ЗАДАНИЕ 2: РАСШИРЕННАЯ ФИЛЬТРАЦИЯ
    # ========================

    def _build_condition(self, key: str, value) -> tuple:
        # Если в ключе есть '__' — это расширенный оператор
        if '__' in key:
            col, op = key.rsplit('__', 1)
            op = op.upper()

            if op == 'IN' and isinstance(value, (list, tuple)):
                placeholders = ', '.join(['%s'] * len(value))
                return f"{col} IN ({placeholders})", list(value)
            elif op == 'NOT IN' and isinstance(value, (list, tuple)):
                placeholders = ', '.join(['%s'] * len(value))
                return f"{col} NOT IN ({placeholders})", list(value)
            elif op == 'LIKE':
                return f"{col} LIKE %s", [value]
            elif op == 'NOT LIKE':
                return f"{col} NOT LIKE %s", [value]
            elif op == 'IS NULL':
                return f"{col} IS NULL", []
            elif op == 'IS NOT NULL':
                return f"{col} IS NOT NULL", []
            elif op in ('>', '<', '>=', '<=', '!=', '<>'):
                return f"{col} {op} %s", [value]
            elif op in ('GTE', 'GT', 'LTE', 'LT', 'NE'):
                op_map = {'GTE': '>=', 'GT': '>', 'LTE': '<=', 'LT': '<', 'NE': '!='}
                return f"{col} {op_map[op]} %s", [value]
            else:
                # По умолчанию =
                return f"{col} = %s", [value]
        else:
            # Простое равенство
            if value is None:
                return f"{key} IS NULL", []
            else:
                return f"{key} = %s", [value]

    def _build_where_clause(self, conditions: dict, logic: str = 'AND') -> tuple:
        if not conditions:
            return "", []

        clauses = []
        params = []

        for key, value in conditions.items():
            clause, param_list = self._build_condition(key, value)
            clauses.append(clause)
            params.extend(param_list)

        where_str = " WHERE " + f" {logic} ".join(clauses)
        return where_str, params