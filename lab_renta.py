import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
import os
from matplotlib.gridspec import GridSpec
from dagster import asset, AssetIn

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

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
    
    # Limpieza de nombres
    df['MUN_LIMPIO'] = df['Municipios de 500 habitantes o más'].str.replace(r'^\d+\s+', '', regex=True).str.strip()
    
    # Convertir periodo a Año
    df['ANIO'] = pd.to_datetime(df['Periodo'], errors='coerce').dt.year
    
    # IMPORTANTE: Agrupamos por Isla (si el dataset lo permite) o Municipio
    # Para simplificar la visualización, sumamos el total de personas por año y municipio
    return df.groupby(['MUN_LIMPIO', 'ANIO'])['Total'].sum().reset_index()

@asset(
    ins={
        "renta": AssetIn("renta_canarias_df"),
        "maestro": AssetIn("islas_maestro_df"),
        "estudios": AssetIn("estudios_canarias_df")
    }
)
def visualizacion_evolucion_renta(renta, maestro, estudios):
    # Unión de datos
    df_merged = renta.merge(maestro, left_on="TERRITORIO#es", right_on="NOMBRE_LIMPIO", how="left")
    df_merged['ISLA_FINAL'] = df_merged['ISLA'].fillna(df_merged['TERRITORIO#es'])
    
    # Unión con estudios
    df_final = df_merged.merge(
        estudios, 
        left_on=['TERRITORIO#es', 'TIME_PERIOD_CODE'], 
        right_on=['MUN_LIMPIO', 'ANIO'], 
        how='left'
    )

    islas_reales = ['Lanzarote', 'Fuerteventura', 'Gran Canaria', 'Tenerife', 'La Palma', 'La Gomera', 'El Hierro']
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
            pos = ax.get_position()
            ax.set_position([pos.x0 + pos.width * 0.25, pos.y0, pos.width * 0.5, pos.height])
        else:
            ax = fig.add_subplot(gs[i // 2, i % 2])

        data_var = df_plot[df_plot['MEDIDAS#es'] == var]
        
        # --- INTEGRACIÓN VISUAL DE ESTUDIOS ---
        # Dibujamos la línea de tendencia normal
        sns.lineplot(
            data=data_var, x='TIME_PERIOD_CODE', y='OBS_VALUE',
            hue='ISLA_FINAL', legend=True, ax=ax, alpha=0.6
        )
        
        # Añadimos puntos cuyo TAMAÑO depende de la columna 'Total' (Nivel de estudios)
        # Esto permite ver si las islas con más población formada tienen comportamientos distintos
        sns.scatterplot(
            data=data_var, x='TIME_PERIOD_CODE', y='OBS_VALUE',
            hue='ISLA_FINAL', size='Total', sizes=(20, 200),
            legend=False, ax=ax, edgecolor='none', alpha=0.8
        )
        
        ax.set_title(f"Renta vs Nivel Estudios: {var}", fontsize=13, fontweight='bold')
        ax.set_ylabel("Valor (%)")
        ax.set_xlabel("Año")
        
        # Ajustar leyenda para que no estorbe
        ax.legend(title="Isla", bbox_to_anchor=(1.02, 1), loc='upper left', fontsize='x-small')

    plt.tight_layout(pad=3.0)
    
    output_path = os.path.join(BASE_DIR, "renta_y_estudios_integrado.png")
    plt.savefig(output_path, bbox_inches='tight', dpi=150)
    plt.close()
    
    return f"Visualización integrada guardada en {output_path}"
