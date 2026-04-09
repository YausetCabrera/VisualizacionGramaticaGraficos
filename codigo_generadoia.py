# codigo_generadoia.py — CORRECCIÓN
import re
import requests
from dagster import asset

@asset
def codigo_generado_ia(template_ia):
    url = "http://gpu1.esit.ull.es:4000/v1/chat/completions"

    response = requests.post(url, json=template_ia)
    data = response.json()
    contenido = data["choices"][0]["message"]["content"]

    # Limpieza con regex (más robusta)
    match = re.search(r"```python\s*(.*?)\s*```", contenido, re.DOTALL)
    if match:
        contenido = match.group(1)
    else:
        # Quitar cualquier línea que empiece por ``` 
        contenido = "\n".join(
            line for line in contenido.splitlines()
            if not line.strip().startswith("```")
        )

    contenido = contenido.strip()

    if "def generar_plot" not in contenido:
        raise Exception(f"La IA no devolvió la función correcta. Respuesta:\n{contenido}")

    return contenido