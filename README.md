# Povertygres

A small SQL database engine written in Rust, inspired by PostgreSQL.

Povertygres is a project for learning how a database works from the inside. Run an `UPDATE`, follow the old and new row versions on disk, then see what a `ROLLBACK` makes visible and what a `VACUUM` can reclaim.

[Quick start](#quick-start) · [SQL support](#sql-support) · [How it works](#how-it-works) · [Development](#development)

## Quick start

Install Rust with Cargo using a toolchain that supports Rust edition 2024. From a terminal:

```sh
git clone https://github.com/zimka1/povertygres.git
cd povertygres
cargo run --locked
```

Try this in a fresh database. Enter one statement per line and use lowercase SQL keywords. Type `exit` to leave.

```text
> create table books (id int primary key, title text not null)
> insert into books values (1, "The Left Hand of Darkness")
> begin
BEGIN (xid = 2)
> update books set title = "The Dispossessed" where id = 1
> rollback
ROLLBACK (xid = 2)
> select title from books where id = 1
+---------------------------+
| title                     |
+---------------------------+
| The Left Hand of Darkness |
+---------------------------+
> exit
```

For a longer walkthrough, run [`commands.sql`](commands.sql). It exercises joins, indexes, transactions, and `VACUUM`.

```sh
cargo run --locked -- --file commands.sql
```

In file mode, separate statements with semicolons. Both modes keep database state in `data/` under the current working directory. Use a fresh working directory when rerunning the demo so its tables and indexes start from scratch.

## SQL support

| Area | Supported |
| --- | --- |
| Tables and rows | `CREATE TABLE`, single-row `INSERT`, `SELECT`, `UPDATE`, `DELETE` |
| Values and constraints | `INT`, `TEXT`, `BOOL`, `NULL` values, `PRIMARY KEY`, `NOT NULL`, `DEFAULT`, and foreign keys |
| Filtering and joins | `WHERE` comparisons and `AND`, `OR`, `NOT` with strict type checking. `INNER JOIN` and `LEFT JOIN` with `ON` conditions |
| Indexes | `CREATE INDEX` on one or more columns. Equality lookups and single-column range scans for supported predicates |
| Transactions | `BEGIN`, `COMMIT`, `ROLLBACK`, and autocommit for writes to rows. `READ COMMITTED` by default, with `REPEATABLE READ` available per transaction or as the session default |
| Maintenance | `VACUUM table_name` compacts heap pages and updates index entries |

## How it works

The parser turns SQL into a `Query` syntax tree. The executor dispatches that tree directly to the code for each statement. For a single-table `SELECT`, the executor tries an eligible index and falls back to a heap scan when it cannot use one. The entry points are in the [parser](src/parser/main.rs) and [executor](src/executer/executer.rs).

**On disk.** The catalog stores schema, index definitions, and transaction statuses in `data/catalog.json`. Each table has its own `.tbl` heap file, split into 8 KiB pages. Slots point to tuples inside a page, and tuples carry a null bitmap. The engine rebuilds its in-memory `BTreeMap` indexes from heap files at startup. See the [engine](src/engine.rs) and [page layout](src/storage/page.rs).

**Row visibility.** Tuple headers carry `xmin` and `xmax` transaction IDs. An update marks the old version and writes a new one. The visibility check uses transaction status and a snapshot to decide which version a statement can read. The engine takes a fresh snapshot for statements under `READ COMMITTED` and saves a transaction snapshot at `BEGIN` under `REPEATABLE READ`. See the [tuple header](src/storage/tuple_header.rs) and [transaction manager](src/types/transaction_types.rs).

**Space reuse.** `VACUUM` compacts pages by copying surviving tuples into a fresh page layout, then updates index entries to account for moved and removed tuples. See the [heap file](src/storage/heap_file.rs).

## Development

```sh
cargo test --locked
```

The automated tests cover [SQL parsing](tests). Use the bundled SQL script to try storage, transaction, and query execution behavior through the CLI.

Povertygres currently runs as a single local process with one active transaction at a time. Its roadmap includes a separate query planner and optimizer, broader SQL support, concurrent sessions, and write-ahead logging for crash recovery.
