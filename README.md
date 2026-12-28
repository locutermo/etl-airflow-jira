# ETL Jira Cloud - Data Warehouse

Pipeline de extracción incremental desde Jira Cloud (proyectos, tickets, changelog, Jira Service Management y Assets/CMDB) hacia un Data Warehouse en PostgreSQL 16 para consumo en Power BI, orquestado con Apache Airflow y administrado desde una interfaz web en Streamlit.

## Servicios incluidos

| Servicio | Contenedor | Puerto | Uso |
| :--- | :--- | :--- | :--- |
| PostgreSQL 16 (DW) | `gobti-jira-dw` | `5433` | Base de datos analítica (`jira_dw`) para Power BI |
| PostgreSQL 15 (Airflow) | `gobti-airflow-metadb` | interno | Metadatos de Airflow |
| Airflow Webserver | `gobti-airflow-webserver` | `8080` | Consola web para activar y revisar DAGs |
| Airflow Scheduler | `gobti-airflow-scheduler` | interno | Ejecución programada de los pipelines |
| Portal Operativo (Streamlit) | `gobti-jira-ui` | `8501` | Seguimiento de sincronización, proyectos y homologación |
| cAdvisor | `gobti-cadvisor` | `8085` | Monitoreo opcional de CPU y RAM de contenedores |
| Ngrok | `gobti-ngrok-tunnel` | `4040` | Túnel HTTPS opcional hacia el portal (requiere token en `.env`) |

---

## Requisitos previos

* **Git** y **Docker** con **Docker Compose v2** (`docker compose version`).
  * En Windows (laptop o Windows Server): Docker Desktop con WSL2 o Docker Engine con contenedores Linux.
  * En macOS: Docker Desktop.
  * En Linux: Docker Engine + plugin `docker-compose-plugin`.
* **Recursos recomendados:** 8 GB de RAM asignados a Docker (16 GB en servidor de producción) y al menos 80 GB libres en disco si se va a restaurar la base de datos completa.
* **Archivos que entrega el equipo por fuera de Git:**
  1. Archivo `.env` con las credenciales y tokens de Jira/BD.
  2. Respaldo de la base de datos (`jira_dw_completo.dump` o `jira_dw_analitico.dump`) para evitar la extracción histórica inicial.

> **Nota para Windows con Docker Desktop (WSL2):** conviene definir el límite de memoria en `C:\Users\<Usuario>\.wslconfig` antes de levantar los contenedores:
> ```ini
> [wsl2]
> memory=12GB
> processors=4
> swap=4GB
> ```

---

## Puesta en marcha (laptop o servidor)

Estos pasos aplican por igual en Windows (PowerShell), macOS y Linux después de clonar el repositorio.

### 1. Clonar el repositorio y colocar el `.env`

```bash
git clone <URL_DEL_REPOSITORIO> airflow-gobierno
cd airflow-gobierno
```

Colocar en la raíz del proyecto el archivo `.env` entregado por el equipo. Si se configura desde cero:

```bash
# macOS / Linux
cp .env.example .env

# Windows (PowerShell / CMD)
copy .env.example .env
```

Revisar que en `.env` estén definidos `JIRA_BASE_URL`, `JIRA_USER_EMAIL`, `JIRA_API_TOKEN`, las credenciales del DW (`DW_USER`, `DW_PASSWORD`, `DW_DB`) y `AIRFLOW_UID=5000`.

### 2. Levantar el contenedor del Data Warehouse

```bash
docker compose up -d postgres-dw
```

Esperar 15 segundos y comprobar que aparezca como `Up (healthy)`:

```bash
docker compose ps postgres-dw
```

### 3. Restaurar la base de datos entregada

*Si no se cuenta con un respaldo y se quiere iniciar la extracción desde cero, omitir este paso y continuar en el paso 4.*

1. Mover o copiar el archivo `.dump` descargado (`jira_dw_analitico.dump` o `jira_dw_completo.dump`) a la raíz del proyecto clonado.
2. Copiar el archivo dentro del contenedor (ejecutar **solo el comando que corresponda al archivo recibido**):

```bash
# Si recibiste el respaldo analítico (pruebas en laptop):
docker cp jira_dw_analitico.dump gobti-jira-dw:/tmp/jira_dw.dump

# Si recibiste el respaldo completo (servidor de producción):
docker cp jira_dw_completo.dump gobti-jira-dw:/tmp/jira_dw.dump
```

3. Recrear la base limpia, restaurar en paralelo y borrar el archivo temporal dentro del contenedor:

```bash
# Recrear la base vacía
docker exec -i gobti-jira-dw psql -U dw_admin -d postgres -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = 'jira_dw';"
docker exec -i gobti-jira-dw psql -U dw_admin -d postgres -c "DROP DATABASE IF EXISTS jira_dw;"
docker exec -i gobti-jira-dw psql -U dw_admin -d postgres -c "CREATE DATABASE jira_dw OWNER dw_admin;"

# Restaurar el respaldo (tarda algunos minutos mientras carga tablas y reconstruye índices)
docker exec -i gobti-jira-dw pg_restore -U dw_admin -d jira_dw -j 4 -v /tmp/jira_dw.dump

# Borrar el archivo temporal del contenedor
docker exec -i gobti-jira-dw rm /tmp/jira_dw.dump
```

4. Comprobar que los tickets quedaron cargados:

```bash
docker exec -i gobti-jira-dw psql -U dw_admin -d jira_dw -c "SELECT count(*) AS total_tickets FROM fact_jira_issues_core;"
```

Una vez validado el conteo (más de 1.1 millones de tickets), ya se puede eliminar el archivo `.dump` de la carpeta local del equipo para liberar espacio; los datos quedan persistidos en el volumen `jira_dw_vol` de Docker.

### 4. Inicializar Airflow (solo la primera vez)

```bash
docker compose up airflow-init
```

Esperar a que termine con `gobti-airflow-init exited with code 0`.

### 5. Levantar el resto de la plataforma

```bash
docker compose up -d
docker compose ps
```

Deben quedar activos `gobti-jira-dw`, `gobti-airflow-metadb`, `gobti-airflow-webserver`, `gobti-airflow-scheduler` y `gobti-jira-ui`.  
*(Si no se configuró `NGROK_AUTHTOKEN` en `.env`, el contenedor `gobti-ngrok-tunnel` no se usa y puede ignorarse o detenerse con `docker stop gobti-ngrok-tunnel`).*

### 6. Validar accesos y encender los DAGs

| Herramienta | Dirección local | Credenciales |
| :--- | :--- | :--- |
| Portal Operativo (Streamlit) | `http://localhost:8501` | Sin autenticación local |
| Airflow | `http://localhost:8080` | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` de `.env` |
| PostgreSQL DW (Power BI) | `localhost:5433` (BD: `jira_dw`) | `DW_USER` / `DW_PASSWORD` de `.env` |
| cAdvisor | `http://localhost:8085` | Sin autenticación |

En Airflow (`http://localhost:8080`), activar los DAGs requeridos:

| DAG | Frecuencia | Función |
| :--- | :--- | :--- |
| `etl_jira_incremental_sync` | Cada 15 min | Extracción incremental de proyectos, tickets, changelog y campos homologados |
| `etl_jira_assets_cmdb` | Diario 7:00 AM | Sincronización de objetos de Jira Assets / CMDB |
| `etl_jira_reconciliation_deletes` | Diario 3:00 AM | Marca `is_deleted = TRUE` en tickets eliminados en Jira |
| `admin_backfill_and_maintenance` | Manual | Regularización de campos desde staging JSONB (disparado desde la UI) |

* **Con respaldo restaurado:** al activar `etl_jira_incremental_sync`, el proceso lee `meta_etl_watermarks` y extrae únicamente los cambios posteriores al último corte. No vuelve a descargar el histórico completo.
* **Instalación desde cero (sin respaldo):** abrir primero `http://localhost:8501`, ir a **Homologación de Campos** y ejecutar **Auto-Mapear Pantallas**; luego lanzar `etl_jira_assets_cmdb` y activar `etl_jira_incremental_sync`.

---

## Adicional para servidor de producción (Windows Server)

Para permitir conexiones desde Power BI On-premises Data Gateway y desde el navegador del equipo en red interna, abrir los puertos en PowerShell como Administrador:

```powershell
# PostgreSQL DW (restringir en red corporativa al servidor del Gateway de Power BI si aplica)
New-NetFirewallRule -DisplayName "Plataforma TI - PostgreSQL DW" -Direction Inbound -LocalPort 5433 -Protocol TCP -Action Allow

# Portal Operativo Streamlit
New-NetFirewallRule -DisplayName "Plataforma TI - Portal Operativo" -Direction Inbound -LocalPort 8501 -Protocol TCP -Action Allow

# Consola Airflow (opcional, restringir a administradores)
New-NetFirewallRule -DisplayName "Plataforma TI - Airflow Webserver" -Direction Inbound -LocalPort 8080 -Protocol TCP -Action Allow
```

Para una referencia centrada únicamente en Windows Server, consultar [GUIA_DESPLIEGUE_WINDOWS.md](GUIA_DESPLIEGUE_WINDOWS.md).

---

## Generar un respaldo de la base de datos

Para exportar el estado actual de `jira_dw` y pasarlo a otro equipo o al servidor:

* **Respaldo completo** (incluye `stg_jira_issues_raw` en JSONB para regularizaciones sin consultar la API):
  ```bash
  docker exec -i gobti-jira-dw pg_dump -U dw_admin -d jira_dw -Fc > jira_dw_completo.dump
  ```

* **Respaldo analítico ligero** (excluye los datos de `stg_jira_issues_raw` pero conserva su tabla vacía y el 100% de tablas analíticas, CMDB, homologaciones y watermarks):
  ```bash
  docker exec -i gobti-jira-dw pg_dump -U dw_admin -d jira_dw -Fc --exclude-table-data=stg_jira_issues_raw > jira_dw_analitico.dump
  ```

Los archivos `*.dump` están ignorados en `.gitignore` para no subirse al repositorio.

---

## Comandos frecuentes

| Acción | Comando |
| :--- | :--- |
| Levantar servicios | `docker compose up -d` |
| Pausar servicios | `docker compose stop` |
| Reanudar servicios | `docker compose start` |
| Apagar contenedores (conserva los volúmenes de datos) | `docker compose down` |
| Ver estado de contenedores | `docker compose ps` |
| Ver logs del scheduler | `docker logs -f --tail 50 gobti-airflow-scheduler` |
| Ver logs de PostgreSQL DW | `docker logs -f --tail 50 gobti-jira-dw` |
| Reiniciar scheduler tras cambios en `dags/` o `plugins/` | `docker restart gobti-airflow-scheduler` |
| Reiniciar portal web | `docker restart gobti-jira-ui` |
| Abrir consola SQL en el DW | `docker exec -it gobti-jira-dw psql -U dw_admin -d jira_dw` |

---

## Estructura del proyecto y modelo de datos

```text
airflow-gobierno/
├── dags/               # DAGs de Airflow (incremental, deletes, CMDB, mantenimiento)
├── plugins/            # Clientes de API Jira/Assets, lógica ETL y acceso a PostgreSQL
├── sql/                # DDL inicial (01_init_schema.sql) y procedimientos (02_stored_procedures.sql)
├── ui/                 # Aplicación Streamlit (portal operativo y seguimiento)
├── scripts/            # Scripts de soporte puntual (backfills)
├── docs/images/        # Diagramas de arquitectura y modelo de datos
├── docker-compose.yaml
└── .env.example
```

### Tablas principales en `jira_dw`

* **Hechos:** `fact_jira_issues_core`, `fact_issue_custom_values` (EAV tipado de campos personalizados), `fact_jira_changelog`, `fact_issue_transitions`, `fact_jsm_requests`.
* **Dimensiones:** `dim_jira_project`, `dim_jira_user`, `dim_cmdb_schema`, `dim_cmdb_object_type`, `dim_cmdb_object`.
* **Staging:** `stg_jira_issues_raw` (payload JSONB original de Jira para regularizaciones históricas).
* **Control y metadatos:** `meta_etl_watermarks`, `meta_etl_thread_monitor`, `meta_jira_field_catalog`, `meta_project_field_association`, `meta_field_homologation`, `meta_project_sync_stats`.

![Arquitectura](docs/images/01_arquitectura_capas.png)

![Modelo de Datos](docs/images/03_modelo_datos_er.png)
