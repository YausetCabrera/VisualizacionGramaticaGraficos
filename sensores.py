import os
from dagster import sensor, RunRequest, Definitions, AssetSelection

FOLDER_PATH = os.path.dirname(os.path.abspath(__file__))

@sensor(asset_selection=AssetSelection.all())
def sensor_nuevos_datos(context):
    # Obtenemos la lista de archivos actuales (puedes filtrar por .csv o .xlsx)
    archivos_actuales = [f for f in os.listdir(FOLDER_PATH) if os.path.isfile(os.path.join(FOLDER_PATH, f))]
    
    # Usamos el cursor del sensor para no repetir ejecuciones sobre archivos viejos
    # El cursor guardará el "estado" de la carpeta en la última ejecución exitosa
    ultimo_estado = context.cursor or ""
    nuevo_estado = ",".join(sorted(archivos_actuales))

    if nuevo_estado != ultimo_estado:
        context.update_cursor(nuevo_estado)
        yield RunRequest(
            run_key=None,  # Genera una ejecución nueva
            message="Se detectaron cambios o nuevos archivos en la carpeta del proyecto."
        )