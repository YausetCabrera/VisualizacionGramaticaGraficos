import os
from dagster import Definitions, sensor, RunRequest, AssetSelection
from template_ia import template_ia
from codigo_generadoia import codigo_generado_ia
from visualizacion_ia import visualizacion_png
from lab_renta import (
    renta_canarias_df,
    islas_maestro_df,
    estudios_canarias_df,
    visualizacion_evolucion_renta,
    geo_municipios,
    renta_municipios,
    geo_renta_merge,
    mapa_renta_municipios,
    renta_por_isla
)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

# Sensor para detectar cambios en los archivos de datos y disparar el pipeline automáticamente
@sensor(asset_selection=AssetSelection.all())
def sensor_actualizacion_datos(context):
    todos_los_archivos = os.listdir(BASE_DIR)
    
    # Solo vigilamos archivos de datos para evitar bucles con la imagen .png
    extensiones_vigiladas = ('.csv', '.xlsx', '.json', '.parquet')
    archivos_datos = [f for f in todos_los_archivos if f.endswith(extensiones_vigiladas)]
    
    # Estado basado en nombres y fecha de modificación
    estado_actual = ""
    for f in sorted(archivos_datos):
        mtime = os.path.getmtime(os.path.join(BASE_DIR, f))
        estado_actual += f"{f}:{mtime}|"

    # Si el estado cambió respecto a la última vez
    if context.cursor != estado_actual:
        context.update_cursor(estado_actual)
        yield RunRequest(
            run_key=None,
            message="Detectado cambio en archivos de datos. Iniciando pipeline."
        )

# Definiciones
defs = Definitions(
    assets=[
        visualizacion_evolucion_renta,
        template_ia,
        codigo_generado_ia,
        visualizacion_png,
        renta_canarias_df,
        islas_maestro_df,
        estudios_canarias_df,
        geo_municipios,
        renta_municipios,
        geo_renta_merge,
        mapa_renta_municipios,
        renta_por_isla
    ],
    sensors=[sensor_actualizacion_datos] # Sensor registrado aquí
)