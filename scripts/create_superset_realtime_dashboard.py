import json
from uuid import uuid4

from superset.app import create_app
from superset.extensions import db


DASHBOARD_TITLE = "电商实时经营大盘"
SLUG = "ecommerce-realtime-ops"


def datasource_ref(table):
    return f"{table.id}__table"


def metric_payload(metric_name):
    return metric_name


def ensure_metric(table, name, expression, verbose_name=None, d3format=None):
    from superset.connectors.sqla.models import SqlMetric

    metric = next((item for item in table.metrics if item.metric_name == name), None)
    if metric is None:
        metric = SqlMetric(metric_name=name, table_id=table.id)
        db.session.add(metric)
    metric.expression = expression
    metric.verbose_name = verbose_name or name
    metric.metric_type = "sum"
    metric.d3format = d3format
    metric.extra = json.dumps({"warning_markdown": ""})
    return metric


def base_params(table, viz_type, metrics=None):
    return {
        "datasource": datasource_ref(table),
        "viz_type": viz_type,
        "slice_id": None,
        "granularity_sqla": "window_start",
        "time_grain_sqla": "PT1M",
        "time_range": "No filter",
        "row_limit": 10000,
        "metrics": [metric_payload(item) for item in (metrics or [])],
        "adhoc_filters": [],
        "extra_form_data": {},
        "force": False,
        "result_format": "json",
        "result_type": "full",
    }


def timeseries_params(table, metrics, groupby=None, subtitle=None):
    params = base_params(table, "echarts_timeseries_line", metrics)
    params.update(
        {
            "groupby": groupby or [],
            "order_desc": True,
            "show_legend": True,
            "legendOrientation": "top",
            "legendType": "scroll",
            "x_axis_time_format": "smart_date",
            "rich_tooltip": True,
            "show_value": False,
            "truncate_metric": True,
            "y_axis_format": "SMART_NUMBER",
            "comparison_type": "values",
            "annotation_layers": [],
            "forecastEnabled": False,
            "subtitle": subtitle,
        }
    )
    return params


def big_number_params(table, metric, subtitle):
    params = base_params(table, "big_number_total", [metric])
    params.update(
        {
            "metric": metric_payload(metric),
            "subheader": subtitle,
            "header_font_size": 0.35,
            "subheader_font_size": 0.15,
            "y_axis_format": "SMART_NUMBER",
        }
    )
    return params


def bar_params(table, metric, groupby):
    params = base_params(table, "echarts_timeseries_bar", [metric])
    params.update(
        {
            "groupby": groupby,
            "order_desc": True,
            "show_legend": True,
            "legendOrientation": "top",
            "orientation": "vertical",
            "x_axis_time_format": "smart_date",
            "y_axis_format": "SMART_NUMBER",
            "rich_tooltip": True,
            "annotation_layers": [],
        }
    )
    return params


def table_params(table, columns, metrics):
    params = base_params(table, "table", metrics)
    params.update(
        {
            "groupby": columns,
            "all_columns": [],
            "order_by_cols": [],
            "percent_metrics": [],
            "table_timestamp_format": "smart_date",
            "page_length": 20,
            "include_search": True,
            "show_cell_bars": True,
            "align_pn": False,
            "server_page_length": 20,
        }
    )
    return params


def ensure_chart(name, table, viz_type, params):
    from superset.models.slice import Slice

    chart = db.session.query(Slice).filter(Slice.slice_name == name).one_or_none()
    if chart is None:
        chart = Slice(slice_name=name, uuid=uuid4())
        db.session.add(chart)
    chart.datasource_id = table.id
    chart.datasource_type = "table"
    chart.datasource_name = table.table_name
    chart.viz_type = viz_type
    chart.params = json.dumps(params, ensure_ascii=False)
    chart.query_context = None
    chart.description = "由实时链路 Flink -> StarRocks 产出的 ADS 指标自动创建。"
    return chart


def layout_for(charts):
    root = "ROOT_ID"
    grid = "GRID_ID"
    header = "HEADER_ID"
    rows = []
    position = {
        "DASHBOARD_VERSION_KEY": "v2",
        root: {"type": "ROOT", "id": root, "children": [grid]},
        header: {"type": "HEADER", "id": header, "meta": {"text": DASHBOARD_TITLE}},
        grid: {"type": "GRID", "id": grid, "children": rows},
    }

    row_specs = [
        charts[0:4],
        charts[4:6],
        charts[6:8],
    ]
    for row_index, row_charts in enumerate(row_specs, start=1):
        row_id = f"ROW-{row_index}"
        rows.append(row_id)
        position[row_id] = {
            "type": "ROW",
            "id": row_id,
            "children": [],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        }
        width = 3 if len(row_charts) == 4 else 6
        height = 24 if len(row_charts) == 4 else 44
        for chart in row_charts:
            component_id = f"CHART-{chart.id}"
            position[row_id]["children"].append(component_id)
            position[component_id] = {
                "type": "CHART",
                "id": component_id,
                "children": [],
                "meta": {
                    "chartId": chart.id,
                    "sliceName": chart.slice_name,
                    "height": height,
                    "width": width,
                    "uuid": str(chart.uuid),
                },
            }
    return position


def main():
    app = create_app()
    with app.app_context():
        from superset.connectors.sqla.models import SqlaTable
        from superset.models.dashboard import Dashboard

        tables = {
            table.table_name: table
            for table in db.session.query(SqlaTable).filter(
                SqlaTable.table_name.in_(
                    [
                        "ads_trade_minute",
                        "ads_traffic_minute",
                        "ads_business_trade_minute",
                    ]
                )
            )
        }
        trade = tables["ads_trade_minute"]
        traffic = tables["ads_traffic_minute"]
        business = tables["ads_business_trade_minute"]

        metric_specs = {
            trade: [
                ("sum_gmv", "SUM(gmv)", "GMV"),
                ("sum_order_count", "SUM(order_count)", "订单数"),
                ("sum_paid_user_count", "SUM(paid_user_count)", "支付用户数"),
                ("sum_payment_success_count", "SUM(payment_success_count)", "支付成功次数"),
            ],
            traffic: [
                ("sum_pv", "SUM(pv)", "PV"),
                ("sum_uv", "SUM(uv)", "UV"),
                ("sum_click_count", "SUM(click_count)", "点击数"),
                ("sum_cart_count", "SUM(cart_count)", "加购数"),
                ("sum_favorite_count", "SUM(favorite_count)", "收藏数"),
            ],
            business: [
                ("sum_biz_gmv", "SUM(gmv)", "业务GMV"),
                ("sum_biz_order_count", "SUM(order_count)", "业务订单数"),
                ("sum_biz_paid_user_count", "SUM(paid_user_count)", "业务支付用户数"),
                ("sum_biz_payment_success_count", "SUM(payment_success_count)", "业务支付成功次数"),
                ("sum_coupon_used_count", "SUM(coupon_used_count)", "优惠券使用数"),
                ("sum_coupon_discount_amount", "SUM(coupon_discount_amount)", "优惠金额"),
            ],
        }
        for table, specs in metric_specs.items():
            for name, expression, verbose_name in specs:
                ensure_metric(table, name, expression, verbose_name)

        db.session.flush()

        chart_specs = [
            ("实时GMV", trade, "big_number_total", big_number_params(trade, "sum_gmv", "行为流下单金额")),
            ("实时订单数", trade, "big_number_total", big_number_params(trade, "sum_order_count", "行为流订单量")),
            ("实时PV", traffic, "big_number_total", big_number_params(traffic, "sum_pv", "页面访问量")),
            ("实时UV", traffic, "big_number_total", big_number_params(traffic, "sum_uv", "独立访客数")),
            ("GMV分钟趋势-按渠道", trade, "echarts_timeseries_line", timeseries_params(trade, ["sum_gmv"], ["channel"])),
            ("业务支付GMV趋势-按省份", business, "echarts_timeseries_line", timeseries_params(business, ["sum_biz_gmv"], ["province"])),
            ("流量行为趋势", traffic, "echarts_timeseries_line", timeseries_params(traffic, ["sum_pv", "sum_click_count", "sum_cart_count"], ["channel"])),
            ("优惠券使用趋势", business, "echarts_timeseries_bar", bar_params(business, "sum_coupon_used_count", ["channel"])),
        ]
        charts = [ensure_chart(*spec) for spec in chart_specs]
        db.session.flush()

        dashboard = (
            db.session.query(Dashboard)
            .filter(Dashboard.dashboard_title == DASHBOARD_TITLE)
            .one_or_none()
        )
        if dashboard is None:
            dashboard = Dashboard(dashboard_title=DASHBOARD_TITLE, slug=SLUG)
            db.session.add(dashboard)
        dashboard.slug = SLUG
        dashboard.position_json = json.dumps(layout_for(charts), ensure_ascii=False)
        dashboard.json_metadata = json.dumps(
            {
                "refresh_frequency": 0,
                "timed_refresh_immune_slices": [],
                "expanded_slices": {},
                "label_colors": {},
                "color_namespace": "电商实时经营大盘",
            },
            ensure_ascii=False,
        )
        dashboard.slices = charts
        db.session.commit()

        print(f"dashboard id={dashboard.id} title={dashboard.dashboard_title}")
        for chart in charts:
            print(f"chart id={chart.id} name={chart.slice_name}")


if __name__ == "__main__":
    main()
