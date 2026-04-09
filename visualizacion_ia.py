from dagster import asset, Output
import pandas as pd
import plotnine
from plotnine import * 
import os
import subprocess

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

@asset
def visualizacion_png(context, codigo_generado_ia, renta_por_isla):
    entorno_ejecucion = {}
    entorno_ejecucion.update(plotnine.__dict__)
    entorno_ejecucion['pd'] = pd
    entorno_ejecucion['plotnine'] = plotnine

    try:
        # 1. Ejecutar código de la IA
        exec(codigo_generado_ia, entorno_ejecucion)

        if 'generar_plot' not in entorno_ejecucion:
            raise Exception("La función generar_plot no fue definida por la IA")

        # 2. Generar y guardar el gráfico
        grafico = entorno_ejecucion['generar_plot'](renta_por_isla)
        nombre_archivo = "visualizacion_ia.png"
        ruta_archivo = os.path.join(BASE_DIR, nombre_archivo)
        grafico.save(ruta_archivo, width=10, height=6, dpi=150)

        context.log.info(f"Gráfico guardado en {ruta_archivo}")

        # 3. Automatizar el envío a GitHub
        try:
            # Ejecutamos los comandos desde el directorio donde está el archivo
            subprocess.run(["git", "add", ruta_archivo], check=True, cwd=BASE_DIR)
            subprocess.run(["git", "commit", "-m", "Actualización automática del gráfico [Dagster Bot]"], check=True, cwd=BASE_DIR)
            subprocess.run(["git", "push"], check=True, cwd=BASE_DIR)
            context.log.info("Gráfico subido a GitHub exitosamente.")
        except subprocess.CalledProcessError as e:
            context.log.warning(f"No se pudo subir a GitHub (¿hay cambios nuevos o falta config?): {e}")

        return Output(
            value=ruta_archivo,
            metadata={"ruta": ruta_archivo, "mensaje": "Gráfico generado y sincronizado con Git"}
        )

    except Exception as e:
        context.log.error(f"Error al renderizar el gráfico: {e}")
        raise e