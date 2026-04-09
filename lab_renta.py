import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
import os
from matplotlib.gridspec import GridSpec
from dagster import asset, AssetIn, Output
import geopandas as gpd
from plotnine import *
import unicodedata

from mizani.formatters import percent_format

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

# -----------------------
# Lista de islas reales (nivel de módulo)
# -----------------------
islas_reales = ['Lanzarote', 'Fuerteventura', 'Gran Canaria', 'Tenerife', 'La Palma', 'La Gomera', 'El Hierro']

# -----------------------
# Assets existentes
# -----------------------
@asset
def renta_canarias_df():
    path = os.path.join(BASE_DIR, "distribucion-renta-canarias.csv")
    df = pd.read_csv(path)
    df['OBS_VALUE'] = pd.to_numeric(df['OBS_VALUE'], errors='coerce')
    df['TERRITORIO#es'] = df['TERRITORIO#es'].str.strip()
    return df

@asset
def islas_maestro_df():
    path = os.path.join(BASE_DIR, "codislas.csv")
    df = pd.read_csv(path, sep=";", encoding="latin-1")
    df['NOMBRE_LIMPIO'] = df['NOMBRE'].str.replace(r'^\d+\s+', '', regex=True).str.strip()
    return df[['NOMBRE_LIMPIO', 'ISLA']]

@asset
def estudios_canarias_df():
    path = os.path.join(BASE_DIR, "nivelestudios.xlsx")
    df = pd.read_excel(path, engine='openpyxl')
    
    df['MUN_LIMPIO'] = df['Municipios de 500 habitantes o más'].str.replace(r'^\d+\s+', '', regex=True).str.strip()
    df['ANIO'] = pd.to_datetime(df['Periodo'], errors='coerce').dt.year
    
    return df.groupby(['MUN_LIMPIO', 'ANIO'])['Total'].sum().reset_index()

# -----------------------
# Visualización integrada
# -----------------------

@asset(
    ins={
        "renta": AssetIn("renta_canarias_df"),
        "maestro": AssetIn("islas_maestro_df")
    }
)

def renta_por_isla(renta, maestro):

    df = renta.merge(
        maestro,
        left_on="TERRITORIO#es",
        right_on="NOMBRE_LIMPIO",
        how="left"
    )

    # Nos quedamos solo con renta
    df = df[df['MEDIDAS#es'].str.contains("Sueldos y salarios", case=False, na=False)]

    # Agrupamos correctamente
    df = df.groupby(['ISLA', 'TIME_PERIOD_CODE'])['OBS_VALUE'].mean().reset_index()

    df = df.rename(columns={
        "ISLA": "isla",
        "TIME_PERIOD_CODE": "anio"
    })

    return df

@asset(
    ins={
        "renta": AssetIn("renta_canarias_df"),
        "maestro": AssetIn("islas_maestro_df"),
        "estudios": AssetIn("estudios_canarias_df")
    }
)
def visualizacion_evolucion_renta(renta, maestro, estudios):
    df_merged = renta.merge(maestro, left_on="TERRITORIO#es", right_on="NOMBRE_LIMPIO", how="left")
    df_merged['ISLA_FINAL'] = df_merged['ISLA'].fillna(df_merged['TERRITORIO#es'])
    
    df_final = df_merged.merge(
        estudios, 
        left_on=['TERRITORIO#es', 'TIME_PERIOD_CODE'], 
        right_on=['MUN_LIMPIO', 'ANIO'], 
        how='left'
    )

    df_plot = df_final[df_final['ISLA_FINAL'].isin(islas_reales)].copy()

    variables = df_plot['MEDIDAS#es'].unique()
    n_vars = len(variables)
    n_rows = (n_vars + 1) // 2

    fig = plt.figure(figsize=(18, n_rows * 5))
    gs = GridSpec(n_rows, 2, figure=fig)
    sns.set_theme(style="whitegrid")
    
    for i, var in enumerate(variables):
        if i == n_vars - 1 and n_vars % 2 != 0:
            ax = fig.add_subplot(gs[i // 2, :])
        else:
            ax = fig.add_subplot(gs[i // 2, i % 2])

        data_var = df_plot[df_plot['MEDIDAS#es'] == var]
        
        sns.lineplot(
            data=data_var, x='TIME_PERIOD_CODE', y='OBS_VALUE',
            hue='ISLA_FINAL', legend=True, ax=ax, alpha=0.6
        )
        
        sns.scatterplot(
            data=data_var, x='TIME_PERIOD_CODE', y='OBS_VALUE',
            hue='ISLA_FINAL', size='Total', sizes=(20, 200),
            legend=False, ax=ax, edgecolor='none', alpha=0.8
        )
        
        ax.set_title(f"Renta vs Nivel Estudios: {var}", fontsize=13, fontweight='bold')
        ax.set_ylabel("Valor (%)")
        ax.set_xlabel("Año")
        ax.legend(title="Isla", bbox_to_anchor=(1.02, 1), loc='upper left', fontsize='x-small')

    plt.tight_layout(pad=3.0)
    
    output_path = os.path.join(BASE_DIR, "renta_y_estudios_integrado.png")
    plt.savefig(output_path, bbox_inches='tight', dpi=150)
    plt.close()
    
    return f"Visualización integrada guardada en {output_path}"

# =====================================================
# NUEVO: MAPA DE RENTAS POR MUNICIPIO

@asset
def geo_municipios():
    path = os.path.join(BASE_DIR, "Municipios-2024.json")
    gdf = gpd.read_file(path)
    gdf['municipio'] = gdf['label'].str.strip()
    return gdf

@asset
def renta_municipios(renta_canarias_df):
    df = renta_canarias_df.copy()
    
    df = df[df['MEDIDAS#es'] == "Sueldos y salarios"]
    
    # EXCLUIR AGREGADOS
    # Islas
    # Provincias
    excluir = ['Canarias', 'Las Palmas', 'Santa Cruz de Tenerife',
               'Lanzarote', 'Fuerteventura', 'Gran Canaria',
               'Tenerife', 'La Palma', 'La Gomera', 'El Hierro']
    df = df[~df['TERRITORIO#es'].isin(excluir)]
    
    # Seleccionar solo el año más reciente
    anio_reciente = df['TIME_PERIOD_CODE'].max()
    df = df[df['TIME_PERIOD_CODE'] == anio_reciente]
    
    df['municipio'] = df['TERRITORIO#es'].str.strip()
    
    return df[['municipio', 'OBS_VALUE']]

@asset(
    ins={
        "geo": AssetIn("geo_municipios"),
        "renta": AssetIn("renta_municipios")
    }
)
def geo_renta_merge(geo, renta):
    import unicodedata

    def normalizar(x):
        x = str(x).lower().strip()
        x = unicodedata.normalize('NFD', x)
        x = ''.join(c for c in x if unicodedata.category(c) != 'Mn')
        return x

    geo = geo.copy()
    renta = renta.copy()
    geo['municipio_norm'] = geo['municipio'].apply(normalizar)
    renta['municipio_norm'] = renta['municipio'].apply(normalizar)

    merged = geo.merge(renta[['municipio_norm', 'OBS_VALUE']], on="municipio_norm", how="left")
    return merged

@asset(
    ins={
        "geo_renta_merge": AssetIn()
    }
)
def mapa_renta_municipios(context, geo_renta_merge):
    """
    Genera el mapa usando directamente GeoPandas para evitar errores de trazado
    y asegurar que no existan líneas diagonales.
    """
    import matplotlib.pyplot as plt

    gdf = geo_renta_merge.copy()
    
    fig, ax = plt.subplots(1, 1, figsize=(12, 8))
    
    # missing_kwds pinta de gris los municipios sin datos (NaN)
    gdf.plot(
        column='OBS_VALUE',
        ax=ax,
        legend=True,
        cmap='Blues',
        edgecolor='black',
        linewidth=0.1,
        legend_kwds={
            'label': "Sueldos y salarios (%)",
            'orientation': "vertical",
            'shrink': 0.7,
            'format': "%.0f%%"
        },
        missing_kwds={
            "color": "lightgrey",
            "label": "Sin datos"
        }
    )

    ax.set_axis_off()
    plt.title(
        "Peso de los sueldos y salarios sobre la renta total (%)\nCanarias - Año más reciente",
        fontsize=14, 
        fontweight='bold',
        pad=20
    )
    
    plt.figtext(0.5, 0.05, "Generado con GeoPandas y Dagster.", 
                ha="center", fontsize=8, color="gray")

    # Guardar
    ruta_output = os.path.join(BASE_DIR, "mapa_dependencia_salarial_canarias.png")
    plt.savefig(ruta_output, dpi=150, bbox_inches='tight')
    plt.close()
    
    context.log.info(f"Mapa generado en: {ruta_output}")
    return ruta_output
