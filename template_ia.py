from dagster import asset

@asset
def template_ia(renta_por_isla):  # 👈 cambio aquí
    df = renta_por_isla
    columnas = ", ".join(df.columns)

    template_tecnico = """
def generar_plot(df):

    plot = (
        ggplot(df, aes(x='anio', y='OBS_VALUE', color='isla', group='isla'))
        + geom_line()
        + geom_point()
    )

    return plot
"""

    system_content = (
        "Eres un experto en plotnine. "
        "Devuelve SOLO código Python válido siguiendo este template: "
        f"{template_tecnico}"
    )

    user_content = f"""Columnas del dataset: isla, anio, OBS_VALUE

INSTRUCCIONES:
- NO modificar el dataset
- NO agrupar
- NO filtrar
- NO crear columnas nuevas

GRÁFICO:
- X: anio
- Y: OBS_VALUE
- color: isla
- group: isla

ESTILO:
- Título: 'Evolución de la renta por isla'
- Tenerife en rojo (#FF0000)
- resto en gris (#D3D3D3)
- scale_color_manual
- theme_minimal

Devuelve SOLO código Python válido.
"""

    return {
        "model": "ollama/llama3.1:8b",
        "messages": [
            {"role": "system", "content": system_content},
            {"role": "user", "content": user_content}
        ],
        "temperature": 0.1,
        "stream": False
    }