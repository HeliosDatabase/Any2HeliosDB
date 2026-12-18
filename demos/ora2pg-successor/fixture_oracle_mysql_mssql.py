#!/usr/bin/env python3
"""Create or mutate a representative Oracle/MySQL/MSSQL-style fixture dataset in SQLite."""
from __future__ import annotations

import argparse
import sqlite3
from pathlib import Path


def seed(db_path: Path) -> None:
    if db_path.exists():
        db_path.unlink()
    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA foreign_keys = ON")
    conn.executescript(
        """
        CREATE TABLE departments (
            dept_id   INTEGER PRIMARY KEY,
            dept_name TEXT NOT NULL,
            active    INTEGER NOT NULL DEFAULT 1
        );

        CREATE TABLE employees (
            emp_id    INTEGER PRIMARY KEY,
            dept_id   INTEGER NOT NULL REFERENCES departments(dept_id),
            full_name TEXT NOT NULL,
            email     TEXT,
            salary    NUMERIC(10, 2) NOT NULL,
            hired_at  TEXT NOT NULL,
            notes     TEXT
        );

        CREATE TABLE orders (
            order_id   INTEGER PRIMARY KEY,
            emp_id     INTEGER NOT NULL REFERENCES employees(emp_id),
            amount     NUMERIC(12, 2) NOT NULL,
            currency   TEXT NOT NULL DEFAULT 'USD',
            created_at TEXT NOT NULL
        );

        CREATE VIEW active_employees AS
        SELECT emp_id, full_name, salary
        FROM employees
        WHERE email IS NOT NULL;
        """
    )
    conn.executemany(
        "INSERT INTO departments (dept_id, dept_name, active) VALUES (?, ?, ?)",
        [(1, "Engineering", 1), (2, "Finance", 1), (3, "Operations", 0)],
    )
    conn.executemany(
        "INSERT INTO employees (emp_id, dept_id, full_name, email, salary, hired_at, notes) VALUES (?, ?, ?, ?, ?, ?, ?)",
        [
            (101, 1, "Alice Martín", "alice@heliosdb.com", "145000.50", "2024-03-15", "Lead Architect"),
            (102, 1, "Bob Chen", "bob@heliosdb.com", "132000.00", "2024-06-01", None),
            (103, 2, "Carol Diaz", None, "118500.75", "2025-01-10", "Empty email test"),
        ],
    )
    conn.executemany(
        "INSERT INTO orders (order_id, emp_id, amount, currency, created_at) VALUES (?, ?, ?, ?, ?)",
        [
            (1001, 101, "499.95", "USD", "2026-01-05 10:00:00"),
            (1002, 102, "1250.00", "EUR", "2026-01-06 14:30:00"),
        ],
    )
    conn.commit()
    conn.close()


def mutate(db_path: Path) -> None:
    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("DELETE FROM orders WHERE order_id = 1002")
    conn.execute("UPDATE employees SET salary = '150000.00', notes = 'Principal Architect' WHERE emp_id = 101")
    conn.execute(
        "INSERT INTO employees (emp_id, dept_id, full_name, email, salary, hired_at, notes) "
        "VALUES (104, 3, 'Dan O''Brien', 'dan@heliosdb.com', '121000.25', '2026-02-01', 'New hire')"
    )
    conn.execute(
        "INSERT INTO orders (order_id, emp_id, amount, currency, created_at) "
        "VALUES (1003, 104, '750.00', 'USD', '2026-02-02 09:15:00')"
    )
    conn.commit()
    conn.close()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("action", choices=["seed", "mutate"])
    ap.add_argument("db_path", type=Path)
    args = ap.parse_args()
    if args.action == "seed":
        seed(args.db_path)
    else:
        mutate(args.db_path)


if __name__ == "__main__":
    main()
