# Plataforma de Gobierno y Calidad de Datos · Línea Directa

Databricks App (Streamlit) para registrar, aprobar y perfilar reglas de calidad de datos (DQX).

## Estructura

```
app_dq/
├── app.py                    Orquestador: página, login, barra lateral y navegación
├── app.yaml                  Comando de arranque y variables de entorno de la App
├── requirements.txt
├── parametrizar_tabla.xlsx   Etiquetas funcionales de los campos (editable por Admin)
├── .streamlit/config.toml    Límite de subida, XSRF, sin trazas de error al usuario
├── core/                     Lógica sin dependencias de interfaz
│   ├── settings.py           Configuración por variables de entorno (interruptor Lakebase)
│   ├── auth.py               Usuarios de la aplicación (contraseñas con hash PBKDF2)
│   ├── roles.py              Perfiles User / Owner / Admin
│   ├── column_mapping.py     Mapeo constante lógica -> etiqueta funcional
│   ├── catalog_metadata.py   Tablas maestras y catálogo de reglas DQX
│   ├── validation.py         Reglas de negocio comunes (alta individual y masiva)
│   ├── sql_utils.py          Escapado seguro de literales e identificadores SQL
│   └── models.py             DTOs
├── services/
│   └── databricks_backend.py Acceso a Databricks (conexión perezosa)
├── ui/                       Estilos corporativos y componentes reutilizables
├── ui_logic/                 Controladores de cada pantalla
├── views/                    Renderizado de cada pantalla + registro de vistas
└── tools/generate_password_hash.py
```

## Perfiles

| Perfil | Pantallas |
|---|---|
| User | Alta de validaciones (individual y masiva), Catálogo de reglas (lectura), Profiling |
| Owner | Catálogo de reglas (aprobar y eliminar borradores), Profiling |
| Admin | Configuración |

## Profiling

La aplicación **no calcula** el profiling: un proceso de Databricks lo calcula y lo guarda en la tabla
`DQ_PROFILING_TABLE`, y la app solo consulta esos resultados (sin coste de cómputo sobre las tablas de
negocio). Columnas esperadas, una fila por columna analizada y ejecución:

`executed_at, table_name, total_rows, total_columns, global_null_pct, columna, tipo, nulos, null_pct, unicos`

Si el proceso usa otros nombres, se ajustan en `PROFILING_COLUMNS` (`services/databricks_backend.py`).

## Sin conexión a Lakebase (estado actual)

Con `DQ_LAKEBASE_ENABLED = "false"` (valor por defecto) la aplicación es plenamente accesible y no muestra avisos:

| Funcionalidad | Sin Lakebase |
|---|---|
| Login, navegación por perfiles | Operativa |
| Alta individual | Formulario y comprobación operativos; no guarda |
| Carga masiva: plantilla, importación y comprobación | Operativa |
| Ejecución de carga masiva | Resumen y previsualización SQL; botón de ejecución inactivo |
| Catálogo de reglas | Estructura visible, sin registros |
| Profiling | Selector visible, sin métricas |
| Configuración (Admin) | Operativa |

## Conexión a Lakebase (cuando esté disponible)

1. En `app.yaml`: `DQ_LAKEBASE_ENABLED = "true"`, `DQ_CATALOG` y `DQ_SCHEMA` con la ubicación de las tablas de gobierno.
2. Añadir a la App un recurso **SQL warehouse** (clave `sql-warehouse`) y descomentar `DQ_WAREHOUSE_ID`.
3. Conceder al *service principal* de la App: `USE CATALOG`, `USE SCHEMA`, `SELECT` / `MODIFY` sobre
   `dq_validations_catalog` y `SELECT` sobre la tabla de profiling.
4. Crear la tabla del catálogo si no existe (mismo esquema que el entorno personal):

```sql
CREATE TABLE IF NOT EXISTS <catalogo>.<esquema>.dq_validations_catalog (
  validation_id STRING, rule_id STRING, table_id STRING, perimeter_definition STRING,
  is_active BOOLEAN, severity STRING, validation_definition STRING, owner STRING,
  tags ARRAY<STRING>, updated_at TIMESTAMP, updated_by STRING, domain STRING,
  Param_columns ARRAY<STRING>, Param_value STRING, Param_value_min STRING,
  Param_value_max STRING, Param_range STRING, Param_data_type STRING,
  Param_expression STRING, Param_query_SQL STRING, Param_merge_columns STRING, status STRING
);
```

## Seguridad

* **Usuarios**: definidos en `core/auth.py` con hash PBKDF2-SHA256 (600.000 iteraciones). Para cambiar una
  contraseña: `python tools/generate_password_hash.py` y sustituir el hash. Bloqueo de 60 s tras 5 intentos
  fallidos y cierre de sesión tras `DQ_SESSION_TIMEOUT_MIN` minutos de inactividad.
* **Firma de plantillas**: definir `DQ_TEMPLATE_SECRET` como secreto de Databricks (ver `app.yaml`). Sin él se usa
  una clave de desarrollo y se registra un aviso en los logs.
* **SQL**: parámetros nativos en consultas por identificador; escapado completo de literales en inserciones;
  identificadores de tabla validados y entrecomillados.
* **Errores**: el detalle técnico va a los logs de la App; el usuario ve un mensaje con una referencia.

## Notas

* El sistema de ficheros de una Databricks App no es persistente entre despliegues: las filas añadidas desde
  *Configuración* deben llevarse también al `parametrizar_tabla.xlsx` del repositorio.
* El botón *Actualizar catálogo* está oculto (`Settings.show_catalog_refresh_button`). El catálogo se refresca
  solo cada 60 s y tras cada alta, aprobación o borrado.
