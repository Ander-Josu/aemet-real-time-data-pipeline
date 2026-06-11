import json
import os
from datetime import datetime

import boto3
import pandas as pd
import plotly.express as px
import streamlit as st
from botocore.client import Config
from dotenv import load_dotenv
from pymongo import MongoClient


TEMPERATURE_COLOR_SCALE = [
    (0.00, "#2166AC"),  # azul frío
    (0.25, "#67A9CF"),  # azul claro
    (0.50, "#FFFFBF"),  # amarillo templado
    (0.75, "#FDAE61"),  # naranja cálido
    (1.00, "#B2182B"),  # rojo calor
]


def load_capital_mapping():
    mapping_path = "config/capital_station_mapping.json"

    if not os.path.exists(mapping_path):
        return pd.DataFrame()

    mapping_df = pd.read_json(mapping_path)

    if mapping_df.empty:
        return mapping_df

    mapping_df["station_id"] = mapping_df["station_id"].astype(str)

    return mapping_df


def enrich_with_capitals(df):
    if df.empty:
        return df

    mapping_df = load_capital_mapping()

    if mapping_df.empty:
        df["province"] = None
        df["capital"] = df.get("station_name")
        df["capital_label"] = df.get("station_name")
        return df

    keep_columns = [
        "province",
        "capital",
        "station_id",
        "distance_km",
    ]

    mapping_df = mapping_df[keep_columns].copy()

    df = df.merge(
        mapping_df,
        on="station_id",
        how="left",
    )

    df["capital"] = df["capital"].fillna(df.get("station_name"))
    df["province"] = df["province"].fillna("Sin provincia")

    df["capital_label"] = df["province"] + " — " + df["capital"]

    return df


def load_config():
    load_dotenv("config/.env")

    config = {
        "mongo_uri": os.getenv("MONGO_URI"),
        "mongo_database": os.getenv("MONGO_DATABASE"),
        "mongo_collection": os.getenv("MONGO_COLLECTION"),
        "minio_endpoint": os.getenv("MINIO_ENDPOINT"),
        "minio_access_key": os.getenv("MINIO_ACCESS_KEY"),
        "minio_secret_key": os.getenv("MINIO_SECRET_KEY"),
        "minio_bucket": os.getenv("MINIO_BUCKET"),
    }

    missing = [key for key, value in config.items() if not value]

    if missing:
        raise ValueError(f"Faltan variables en config/.env: {missing}")

    return config


def load_gold_data(config):
    client = MongoClient(config["mongo_uri"])

    db = client[config["mongo_database"]]
    collection = db[config["mongo_collection"]]

    documents = list(collection.find({}, {"_id": 0}))

    client.close()

    df = pd.DataFrame(documents)

    if df.empty:
        return df

    if "station_id" in df.columns:
        df["station_id"] = df["station_id"].astype(str)

    df = enrich_with_capitals(df)

    return df


def create_s3_client(config):
    return boto3.client(
        "s3",
        endpoint_url=config["minio_endpoint"],
        aws_access_key_id=config["minio_access_key"],
        aws_secret_access_key=config["minio_secret_key"],
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def list_silver_files(s3_client, bucket):
    response = s3_client.list_objects_v2(
        Bucket=bucket,
        Prefix="silver/"
    )

    objects = response.get("Contents", [])

    return [
        obj["Key"]
        for obj in objects
        if obj["Key"].endswith(".jsonl")
    ]


def read_jsonl_from_minio(s3_client, bucket, key):
    response = s3_client.get_object(
        Bucket=bucket,
        Key=key
    )

    content = response["Body"].read().decode("utf-8")

    records = []

    for line in content.splitlines():
        line = line.strip()

        if not line:
            continue

        try:
            records.append(json.loads(line))
        except json.JSONDecodeError:
            continue

    return records


def load_silver_data(config):
    s3_client = create_s3_client(config)
    bucket = config["minio_bucket"]

    silver_files = list_silver_files(s3_client, bucket)

    all_records = []

    for key in silver_files:
        records = read_jsonl_from_minio(s3_client, bucket, key)
        all_records.extend(records)

    df = pd.DataFrame(all_records)

    if df.empty:
        return df

    if "station_id" in df.columns:
        df["station_id"] = df["station_id"].astype(str)

    if "timestamp" in df.columns:
        df["timestamp_utc"] = pd.to_datetime(
            df["timestamp"],
            errors="coerce",
            utc=True
        )

        try:
            df["timestamp_local"] = df["timestamp_utc"].dt.tz_convert("Europe/Madrid")
        except Exception:
            df["timestamp_local"] = df["timestamp_utc"]

    numeric_columns = [
        "temperature",
        "humidity",
        "wind_speed",
        "precipitation",
        "latitude",
        "longitude",
        "altitude",
    ]

    for column in numeric_columns:
        if column in df.columns:
            df[column] = pd.to_numeric(df[column], errors="coerce")

    if "timestamp_utc" in df.columns:
        df = df.dropna(subset=["timestamp_utc"])

    if "station_id" in df.columns and "timestamp" in df.columns:
        df = df.drop_duplicates(
            subset=["station_id", "timestamp"],
            keep="last"
        )

    sort_columns = [col for col in ["station_name", "timestamp_utc"] if col in df.columns]

    df = enrich_with_capitals(df)

    sort_columns = [col for col in ["province", "capital", "timestamp_utc"] if col in df.columns]

    if sort_columns:
        df = df.sort_values(sort_columns)

    return df


def apply_custom_styles():
    st.markdown(
        """
        <style>
        .main-title {
            font-size: 2.3rem;
            font-weight: 800;
            margin-bottom: 0rem;
        }

        .subtitle {
            font-size: 1rem;
            color: #6c757d;
            margin-bottom: 1.5rem;
        }

        .section-title {
            font-size: 1.3rem;
            font-weight: 700;
            margin-top: 1rem;
            margin-bottom: 0.6rem;
        }

        .small-note {
            color: #6c757d;
            font-size: 0.9rem;
        }

        div[data-testid="stMetric"] {
            background-color: #f8f9fa;
            padding: 1rem;
            border-radius: 0.8rem;
            border: 1px solid #e9ecef;
        }
        </style>
        """,
        unsafe_allow_html=True,
    )


def get_station_options(silver_df, gold_df):
    station_names = set()

    if not silver_df.empty and "capital_label" in silver_df.columns:
        station_names.update(silver_df["capital_label"].dropna().unique().tolist())

    if not gold_df.empty and "capital_label" in gold_df.columns:
        station_names.update(gold_df["capital_label"].dropna().unique().tolist())

    return sorted(station_names)


def get_latest_rows(silver_df):
    if silver_df.empty:
        return silver_df

    latest_rows = (
        silver_df.sort_values("timestamp_utc")
        .groupby("station_id", as_index=False)
        .tail(1)
        .sort_values("capital_label")
    )

    return latest_rows


def render_sidebar(silver_df, gold_df):
    st.sidebar.title("Panel de control")

    station_options = get_station_options(silver_df, gold_df)

    selected_stations = st.sidebar.multiselect(
        "Estaciones",
        options=station_options,
        default=station_options[:15] if len(station_options) > 15 else station_options,
    )

    chart_metric = st.sidebar.selectbox(
        "Variable principal",
        options=[
            "temperature",
            "humidity",
            "wind_speed",
            "precipitation",
        ],
        format_func=lambda value: {
            "temperature": "Temperatura",
            "humidity": "Humedad",
            "wind_speed": "Viento",
            "precipitation": "Precipitación",
        }[value],
    )

    st.sidebar.markdown("---")

    if not silver_df.empty and "timestamp_local" in silver_df.columns:
        min_time = silver_df["timestamp_local"].min()
        max_time = silver_df["timestamp_local"].max()

        st.sidebar.caption(f"Datos desde: {min_time}")
        st.sidebar.caption(f"Datos hasta: {max_time}")

    if st.sidebar.button("Actualizar dashboard"):
        st.rerun()

    return selected_stations, chart_metric


def filter_dataframes(gold_df, silver_df, selected_stations):
    if selected_stations:
        if not gold_df.empty and "capital_label" in gold_df.columns:
            gold_df = gold_df[gold_df["capital_label"].isin(selected_stations)].copy()

        if not silver_df.empty and "capital_label" in silver_df.columns:
            silver_df = silver_df[silver_df["capital_label"].isin(selected_stations)].copy()

    return gold_df, silver_df


def render_kpis(silver_df):
    latest_rows = get_latest_rows(silver_df)

    total_stations = latest_rows["station_id"].nunique() if not latest_rows.empty else 0

    if not latest_rows.empty:
        latest_avg_temp = latest_rows["temperature"].mean()
        max_temp = latest_rows["temperature"].max()
        total_precipitation = silver_df["precipitation"].sum()
        avg_wind = latest_rows["wind_speed"].mean()
    else:
        latest_avg_temp = None
        max_temp = None
        total_precipitation = None
        avg_wind = None

    col1, col2, col3, col4, col5 = st.columns(5)

    col1.metric("Estaciones activas", total_stations)

    col2.metric(
        "Temp. media actual",
        "Sin datos" if latest_avg_temp is None else f"{latest_avg_temp:.1f} °C"
    )

    col3.metric(
        "Temp. máxima actual",
        "Sin datos" if max_temp is None else f"{max_temp:.1f} °C"
    )

    col4.metric(
        "Precipitación acumulada",
        "Sin datos" if total_precipitation is None else f"{total_precipitation:.1f} mm"
    )

    col5.metric(
        "Viento medio actual",
        "Sin datos" if avg_wind is None else f"{avg_wind:.1f} m/s"
    )


def render_main_chart(silver_df, chart_metric):
    metric_labels = {
        "temperature": "Temperatura (°C)",
        "humidity": "Humedad (%)",
        "wind_speed": "Viento (m/s)",
        "precipitation": "Precipitación (mm)",
    }

    st.markdown(
        f"<div class='section-title'>Evolución temporal: {metric_labels[chart_metric]}</div>",
        unsafe_allow_html=True,
    )

    if silver_df.empty or chart_metric not in silver_df.columns:
        st.warning("No hay datos suficientes para mostrar la serie temporal.")
        return

    chart_df = silver_df.dropna(subset=[chart_metric]).copy()

    if chart_df.empty:
        st.warning("No hay valores disponibles para la variable seleccionada.")
        return

    fig = px.line(
        chart_df,
        x="timestamp_local",
        y=chart_metric,
        color="capital_label",
        markers=True,
        labels={
            "timestamp_local": "Fecha y hora",
            chart_metric: metric_labels[chart_metric],
            "capital_label": "Capital",
        },
    )

    fig.update_layout(
        height=430,
        legend_title_text="Capital",
        margin=dict(l=20, r=20, t=30, b=20),
    )

    st.plotly_chart(fig, use_container_width=True)


def render_latest_table(silver_df):
    latest_rows = get_latest_rows(silver_df)

    st.markdown(
        "<div class='section-title'>Última observación por estación</div>",
        unsafe_allow_html=True,
    )

    if latest_rows.empty:
        st.warning("No hay últimas observaciones disponibles.")
        return

    columns = [
        "province",
        "capital",
        "station_name",
        "distance_km",
        "timestamp_local",
        "temperature",
        "humidity",
        "wind_speed",
        "precipitation",
        "latitude",
        "longitude",
    ]

    available_columns = [column for column in columns if column in latest_rows.columns]

    table = latest_rows[available_columns].copy()

    table = table.rename(
        columns={
            "capital_label": "Capital",
            "timestamp_local": "Fecha/hora",
            "temperature": "Temp. °C",
            "humidity": "Humedad %",
            "wind_speed": "Viento m/s",
            "precipitation": "Precipitación mm",
            "latitude": "Latitud",
            "longitude": "Longitud",
        }
    )

    st.dataframe(table, width="stretch", hide_index=True)


def render_temperature_map(silver_df):
    latest_rows = get_latest_rows(silver_df)

    st.markdown(
        "<div class='section-title'>Mapa térmico de estaciones</div>",
        unsafe_allow_html=True,
    )

    if latest_rows.empty:
        st.warning("No hay datos para el mapa.")
        return

    map_df = latest_rows.dropna(subset=["latitude", "longitude", "temperature"]).copy()

    if map_df.empty:
        st.warning("No hay coordenadas o temperaturas válidas para el mapa.")
        return

    fig = px.scatter_mapbox(
        map_df,
        lat="latitude",
        lon="longitude",
        color="temperature",
        hover_name="capital_label",
        hover_data={
            "temperature": True,
            "humidity": True,
            "wind_speed": True,
            "precipitation": True,
            "latitude": False,
            "longitude": False,
        },
        color_continuous_scale=TEMPERATURE_COLOR_SCALE,
        zoom=4,
        height=520,
        center={"lat": 40.2, "lon": -3.5},
    )

    fig.update_traces(marker={"size": 14})
    fig.update_layout(
        mapbox_style="carto-positron",
        margin=dict(l=0, r=0, t=20, b=0),
        coloraxis_colorbar=dict(title="Temp. °C"),
    )

    st.plotly_chart(fig, use_container_width=True)

    st.caption("Escala térmica: azul = más frío, amarillo/naranja = templado-cálido, rojo = más cálido.")


def render_gold_summary(gold_df):
    st.markdown(
        "<div class='section-title'>Resumen Gold por estación</div>",
        unsafe_allow_html=True,
    )

    if gold_df.empty:
        st.warning("No hay datos Gold disponibles en MongoDB.")
        return

    columns = [
        "province",
        "capital",
        "station_name",
        "distance_km",
        "record_count",
        "avg_temperature",
        "min_temperature",
        "max_temperature",
        "avg_humidity",
        "avg_wind_speed",
        "total_precipitation",
        "latest_observation_timestamp",
    ]

    available_columns = [column for column in columns if column in gold_df.columns]

    table = gold_df[available_columns].copy()

    table = table.rename(
        columns={
            "capital_label": "Capital",
            "record_count": "Registros",
            "avg_temperature": "Temp. media °C",
            "min_temperature": "Temp. mín. °C",
            "max_temperature": "Temp. máx. °C",
            "avg_humidity": "Humedad media %",
            "avg_wind_speed": "Viento medio m/s",
            "total_precipitation": "Precipitación total mm",
            "latest_observation_timestamp": "Última observación",
        }
    )

    st.dataframe(table, width="stretch", hide_index=True)


def render_ranking_chart(silver_df):
    latest_rows = get_latest_rows(silver_df)

    st.markdown(
        "<div class='section-title'>Ranking de temperatura actual</div>",
        unsafe_allow_html=True,
    )

    if latest_rows.empty:
        st.warning("No hay datos para el ranking.")
        return

    ranking_df = latest_rows.dropna(subset=["temperature"]).sort_values(
        "temperature",
        ascending=True,
    )

    if ranking_df.empty:
        st.warning("No hay temperaturas válidas para el ranking.")
        return

    fig = px.bar(
        ranking_df,
        x="temperature",
        y="capital_label",
        orientation="h",
        labels={
            "temperature": "Temperatura (°C)",
            "capital_label": "Capital",
        },
        color="temperature",
        color_continuous_scale=TEMPERATURE_COLOR_SCALE,
    )

    fig.update_layout(
        height=420,
        margin=dict(l=20, r=20, t=20, b=20),
        coloraxis_showscale=False,
    )

    st.plotly_chart(fig, use_container_width=True)


def main():
    st.set_page_config(
        page_title="AEMET Weather Dashboard",
        page_icon="🌦️",
        layout="wide",
    )

    apply_custom_styles()

    st.markdown(
        "<div class='main-title'>🌦️ AEMET Capitales de Provincia Dashboard</div>",
        unsafe_allow_html=True,
    )

    st.markdown(
        "<div class='subtitle'>Visualización meteorológica de capitales de provincia usando estación AEMET más cercana, Kafka, MinIO, MongoDB y Streamlit.</div>",
        unsafe_allow_html=True,
    )

    config = load_config()

    gold_df = load_gold_data(config)
    silver_df = load_silver_data(config)

    if gold_df.empty and silver_df.empty:
        st.warning("No hay datos disponibles. Ejecuta primero la pipeline completa.")
        st.code(
            """
python producer/producer_aemet.py
python consumers/bronze/bronze_consumer.py
python consumers/silver/silver_processor.py
python gold/gold_aggregation.py
            """.strip()
        )
        st.stop()

    selected_stations, chart_metric = render_sidebar(silver_df, gold_df)

    if not selected_stations:
        st.warning("Selecciona al menos una estación en el panel lateral.")
        st.stop()

    gold_df, silver_df = filter_dataframes(
        gold_df=gold_df,
        silver_df=silver_df,
        selected_stations=selected_stations,
    )

    render_kpis(silver_df)

    st.markdown("---")

    tab1, tab2, tab3, tab4, tab5 = st.tabs(
        [
            "Evolución temporal",
            "Última observación",
            "Mapa térmico",
            "Ranking",
            "Gold / MongoDB",
        ]
    )

    with tab1:
        render_main_chart(silver_df, chart_metric)

    with tab2:
        render_latest_table(silver_df)

    with tab3:
        render_temperature_map(silver_df)

    with tab4:
        render_ranking_chart(silver_df)

    with tab5:
        render_gold_summary(gold_df)

    st.markdown("---")

    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    st.markdown(
        f"<div class='small-note'>Dashboard actualizado en pantalla: {now}</div>",
        unsafe_allow_html=True,
    )


if __name__ == "__main__":
    main()
