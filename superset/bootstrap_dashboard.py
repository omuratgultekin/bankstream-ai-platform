"""Create the local Trino connection, datasets, charts, and dashboard."""

import json
import os


# The dashboard can be provisioned before the first lakehouse batch runs.
# Keep these types aligned with lakehouse/transform.py.
DATASET_COLUMNS = {
    "transactions": [
        ("transaction_id", "VARCHAR"), ("event_time", "TIMESTAMP"),
        ("customer_id", "VARCHAR"), ("amount", "DOUBLE"),
        ("currency", "VARCHAR"), ("merchant_category", "VARCHAR"),
        ("country", "VARCHAR"), ("scenario", "VARCHAR"),
        ("is_suspicious", "BOOLEAN"), ("event_date", "DATE"),
    ],
    "daily_transaction_summary": [
        ("event_date", "DATE"), ("currency", "VARCHAR"),
        ("country", "VARCHAR"), ("merchant_category", "VARCHAR"),
        ("transaction_count", "BIGINT"), ("total_amount", "DOUBLE"),
        ("average_amount", "DOUBLE"), ("suspicious_count", "BIGINT"),
        ("suspicious_rate", "DOUBLE"),
    ],
}


def ensure_admin():
    from superset.extensions import appbuilder

    security_manager = appbuilder.sm
    username = os.environ["SUPERSET_ADMIN_USERNAME"]
    password = os.environ["SUPERSET_ADMIN_PASSWORD"]
    user = security_manager.find_user(username=username)
    if user:
        return user
    user = security_manager.add_user(
        username=username,
        first_name="BankStream",
        last_name="Admin",
        email="admin@bankstream.local",
        role=security_manager.find_role("Admin"),
        password=password,
    )
    if not user:
        raise RuntimeError("Could not create Superset admin account")
    return user


def ensure_database():
    from superset import db
    from superset.models.core import Database

    database = db.session.query(Database).filter_by(database_name="BankStream Trino").first()
    if database is None:
        database = Database(database_name="BankStream Trino")
        db.session.add(database)
    database.sqlalchemy_uri = os.environ["BANKSTREAM_TRINO_URI"]
    database.expose_in_sqllab = True
    database.allow_run_async = False
    database.allow_ctas = False
    database.allow_cvas = False
    database.allow_dml = False
    database.allow_file_upload = False
    database.extra = json.dumps({"metadata_params": {}, "engine_params": {}})
    db.session.flush()
    return database


def ensure_dataset(database, schema, table_name, main_dttm_col, metrics):
    from superset import db
    from superset.connectors.sqla.models import SqlaTable, SqlMetric, TableColumn

    dataset = (
        db.session.query(SqlaTable)
        .filter_by(database_id=database.id, schema=schema, table_name=table_name)
        .first()
    )
    if dataset is None:
        dataset = SqlaTable(
            table_name=table_name,
            schema=schema,
            database=database,
            columns=[],
            metrics=[],
            main_dttm_col=main_dttm_col,
        )
        db.session.add(dataset)
    dataset.main_dttm_col = main_dttm_col
    dataset.filter_select_enabled = True
    known_metrics = {metric.metric_name for metric in dataset.metrics}
    for metric_name, expression, verbose_name, metric_type in metrics:
        if metric_name not in known_metrics:
            dataset.metrics.append(
                SqlMetric(
                    metric_name=metric_name,
                    expression=expression,
                    verbose_name=verbose_name,
                    metric_type=metric_type,
                )
            )
    if table_name == "daily_transaction_summary":
        for metric in dataset.metrics:
            if metric.metric_name == "synthetic_suspicious_rate":
                metric.d3format = ".2%"
    # Fetching metadata here races the first Spark catalog initialization.
    # Register the known contract; queries become available after the first batch.
    known_columns = {column.column_name for column in dataset.columns}
    for column_name, column_type in DATASET_COLUMNS[table_name]:
        if column_name not in known_columns:
            dataset.columns.append(TableColumn(
                column_name=column_name,
                type=column_type,
                is_dttm=column_type in {"DATE", "TIMESTAMP"},
                groupby=True,
                filterable=True,
            ))
    db.session.flush()
    return dataset


def ensure_chart(name, dataset, viz_type, params, owner):
    from superset import db
    from superset.models.slice import Slice
    from superset.utils.core import DatasourceType
    from superset.examples.helpers import get_slice_json

    chart = db.session.query(Slice).filter_by(slice_name=name).first()
    if chart is None:
        chart = Slice(slice_name=name)
        db.session.add(chart)
    chart.viz_type = viz_type
    chart.datasource_type = DatasourceType.TABLE
    chart.datasource_id = dataset.id
    chart.params = get_slice_json(params, viz_type=viz_type, datasource=f"{dataset.id}__table")
    chart.description = "Synthetic portfolio demo data; not verified fraud outcomes."
    chart.owners = [owner]
    db.session.flush()
    return chart


def layout_for(charts):
    layout = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"children": ["GRID_ID"], "id": "ROOT_ID", "type": "ROOT"},
        "GRID_ID": {"children": [], "id": "GRID_ID", "type": "GRID"},
    }
    rows = [
        [charts[3], charts[4], charts[7]],
        [charts[0]],
        [charts[1], charts[2]],
        [charts[5], charts[6]],
    ]
    for row_index, row_charts in enumerate(rows):
        row_id = f"ROW-{row_index + 1}"
        chart_nodes = []
        for chart in row_charts:
            chart_node_id = f"CHART-{chart.id}"
            width = 4 if row_index == 0 else (12 if len(row_charts) == 1 else 6)
            layout[chart_node_id] = {
                "children": [],
                "id": chart_node_id,
                "meta": {
                    "chartId": chart.id,
                    "height": 50 if chart.viz_type != "big_number" else 25,
                    "sliceName": chart.slice_name,
                    "uuid": str(chart.uuid),
                    "width": width,
                },
                "type": "CHART",
            }
            chart_nodes.append(chart_node_id)
        layout[row_id] = {
            "children": chart_nodes,
            "id": row_id,
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
            "type": "ROW",
        }
        layout["GRID_ID"]["children"].append(row_id)
    return layout


def provision():
    from superset import db
    from superset.models.dashboard import Dashboard

    owner = ensure_admin()
    database = ensure_database()
    silver = ensure_dataset(
        database,
        "silver",
        "transactions",
        "event_time",
        [("count", "COUNT(*)", "Transactions", "count")],
    )
    gold = ensure_dataset(
        database,
        "gold",
        "daily_transaction_summary",
        "event_date",
        [
            ("sum__transaction_count", "SUM(transaction_count)", "Transactions", "sum"),
            ("sum__total_amount", "SUM(total_amount)", "Total amount", "sum"),
            ("sum__suspicious_count", "SUM(suspicious_count)", "Synthetic suspicious", "sum"),
            (
                "average_transaction_amount",
                "SUM(total_amount) / NULLIF(SUM(transaction_count), 0)",
                "Average transaction amount",
                "avg",
            ),
            (
                "synthetic_suspicious_rate",
                "SUM(suspicious_count) * 1.0 / NULLIF(SUM(transaction_count), 0)",
                "Synthetic suspicious rate",
                "avg",
            ),
        ],
    )

    base = {
        "cache_timeout": 300,
        "color_scheme": "supersetColors",
        "groupby": [],
        "row_limit": 10000,
        "time_range": "No filter",
        "time_range_endpoints": ["inclusive", "exclusive"],
        "url_params": {},
    }
    specs = [
        (
            "Transactions per minute",
            silver,
            "echarts_timeseries_line",
            {
                **base,
                "granularity_sqla": "event_time",
                "time_grain_sqla": "PT1M",
                "metrics": ["count"],
                "rich_tooltip": True,
                "show_legend": False,
            },
        ),
        (
            "Transactions by country",
            gold,
            "pie",
            {
                **base,
                "groupby": ["country"],
                "metric": "sum__transaction_count",
                "show_labels": True,
                "show_legend": True,
                "donut": True,
                "number_format": "SMART_NUMBER",
                "pie_label_type": "key_value_percent",
            },
        ),
        (
            "Synthetic suspicious transactions by country",
            gold,
            "pie",
            {
                **base,
                "groupby": ["country"],
                "metric": "sum__suspicious_count",
                "show_labels": True,
                "show_legend": True,
                "donut": True,
                "number_format": "SMART_NUMBER",
                "pie_label_type": "key_value_percent",
            },
        ),
        (
            "Total transactions",
            gold,
            "big_number_total",
            {
                **base,
                "metric": "sum__transaction_count",
                "subheader": "Curated synthetic events",
                "y_axis_format": "SMART_NUMBER",
            },
        ),
        (
            "Average transaction amount",
            gold,
            "big_number_total",
            {
                **base,
                "metric": "average_transaction_amount",
                "subheader": "Across synthetic events",
                "y_axis_format": ",.2f",
            },
        ),
        (
            "Volume by merchant category",
            gold,
            "pie",
            {
                **base,
                "groupby": ["merchant_category"],
                "metric": "sum__transaction_count",
                "show_labels": True,
                "show_legend": True,
                "donut": True,
                "number_format": "SMART_NUMBER",
                "pie_label_type": "key_value_percent",
            },
        ),
        (
            "Synthetic suspicious rate by category",
            gold,
            "table",
            {
                **base,
                "columns": ["merchant_category"],
                "metrics": ["sum__transaction_count", "sum__suspicious_count", "synthetic_suspicious_rate"],
                "order_by_cols": ["[\"synthetic_suspicious_rate\", true]"],
                "page_length": 10,
            },
        ),
        (
            "Synthetic suspicious events",
            gold,
            "big_number_total",
            {
                **base,
                "metric": "sum__suspicious_count",
                "subheader": "Scenario flags; not verified fraud",
                "y_axis_format": "SMART_NUMBER",
            },
        ),
    ]
    charts = [ensure_chart(*spec, owner) for spec in specs]
    dashboard = db.session.query(Dashboard).filter_by(slug="bankstream-transactions").first()
    if dashboard is None:
        dashboard = Dashboard(slug="bankstream-transactions")
        db.session.add(dashboard)
    dashboard.dashboard_title = "BankStream Transaction Monitoring"
    dashboard.description = (
        "Local synthetic transaction analytics from Silver and Gold Iceberg tables. "
        "Suspicious flags are generated scenarios, not verified fraud outcomes."
    )
    dashboard.published = True
    dashboard.owners = [owner]
    dashboard.slices = charts
    dashboard.position_json = json.dumps(layout_for(charts))
    dashboard.json_metadata = json.dumps(
        {"native_filter_configuration": [], "color_scheme": "supersetColors"}
    )
    db.session.commit()
    print(
        "M3_BOOTSTRAP_RESULT "
        f"database_id={database.id} silver_dataset_id={silver.id} gold_dataset_id={gold.id} "
        f"charts={len(charts)} dashboard_slug={dashboard.slug}",
        flush=True,
    )


if __name__ == "__main__":
    from superset.app import create_app

    app = create_app()
    with app.app_context():
        provision()
