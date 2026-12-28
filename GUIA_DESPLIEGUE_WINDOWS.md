# Guia de Despliegue y Puesta en Produccion en Windows Server
## Plataforma de Gobierno y Analitica de Datos Jira Cloud

Este documento establece las instrucciones operativas para poner en marcha la plataforma en un entorno **Windows Server 2019 / 2022** (o Windows 10/11 Pro/Enterprise) luego de haber clonado el repositorio, utilizando la base de datos pre-cargada entregada por el equipo de ingenieria para evitar la extraccion inicial desde cero.

---

## 1. Requisitos Previos del Sistema

### Hardware Recomendado
* **CPU:** Minimo 4 nucleos (recomendado 8 nucleos virtuales).
* **Memoria RAM:** Minimo 8 GB asignados a Docker (recomendado 16 GB).
* **Almacenamiento:** Minimo 80 GB de espacio libre en disco SSD (el Data Warehouse actual ocupa aproximadamente 28 GB y aumentara con la ingesta incremental).

### Software Base
1. **Docker en Windows:**
   * Docker Desktop configurado con backend WSL2 (Windows Subsystem for Linux), o Docker Engine para Windows Server con soporte de contenedores Linux.
   * Verificar en PowerShell:
     ```powershell
     docker --version
     docker compose version
     ```
2. **Git for Windows:**
   * Verificar en PowerShell:
     ```powershell
     git --version
     ```
3. **Archivos provistos por el equipo:**
   * Acceso al repositorio Git.
   * Archivo de variables de entorno `.env` (o plantilla `.env.example`).
   * Archivo de volcado de base de datos: `jira_dw_completo.dump` (o `jira_dw_analitico.dump`).

> **[IMPORTANTE - ASIGNACION DE MEMORIA EN WSL2]**: Si utiliza Docker Desktop con WSL2 en Windows, asegurese de que WSL tenga asignada suficiente memoria RAM. Puede verificar o crear el archivo `C:\Users\<Usuario>\.wslconfig` con el siguiente contenido:
> ```ini
> [wsl2]
> memory=12GB
> processors=4
> swap=4GB
> ```

---

## 2. Estructura de Archivos Requerida

Al clonar el repositorio, la estructura base en el servidor debe quedar organizada de la siguiente manera:

```text
C:\airflow-gobierno\
├── .env                        <- Archivo de configuracion con credenciales corporativas
├── .env.example
├── docker-compose.yaml         <- Orquestacion de contenedores
├── Dockerfile.airflow
├── jira_dw_completo.dump       <- Archivo de respaldo entregado (colocarlo en la raiz)
├── dags\                       <- Flujos de trabajo de Airflow
├── plugins\                    <- Modulos de conexion y transformacion
├── sql\                        <- Scripts DDL y procedimientos almacenados
└── ui\                         <- Portal administrativo Streamlit
```

---

## 3. Secuencia de Despliegue Paso a Paso

Ejecute los siguientes pasos en una terminal de **PowerShell** (o **Símbolo del sistema / CMD**) abierta con permisos de administrador en la ruta del proyecto:

```powershell
cd C:\airflow-gobierno
```

### Paso 1: Configuracion del Archivo de Variables de Entorno (`.env`)

Si cuenta con el archivo `.env` provisto por el equipo, copielo directamente en la raiz del proyecto. Si parte de la plantilla:

```powershell
copy .env.example .env
```

Abra el archivo `.env` con un editor de texto (Notepad o VS Code) y confirme los siguientes parametros:
* `AIRFLOW_UID=5000`
* `DW_USER=dw_admin`
* `DW_PASSWORD=dw_pass_gobierno_2026` (o la contrasena definida para produccion)
* `DW_DB=jira_dw`
* `JIRA_BASE_URL`, `JIRA_USER_EMAIL`, `JIRA_API_TOKEN`

---

### Paso 2: Iniciar el Servicio del Data Warehouse

Inicie unicamente el contenedor de la base de datos PostgreSQL:

```powershell
docker compose up -d postgres-dw
```

Espere entre 15 y 20 segundos para que el motor complete su inicio interno y verifique que figure en estado saludable:

```powershell
docker compose ps postgres-dw
```

El estado debe reflejar: `Up (healthy)`.

---

### Paso 3: Restaurar la Base de Datos Entregada

Para evitar problemas de codificacion o saltos de linea tipicos de PowerShell al usar pipes (`<`), se utiliza el metodo directo de copia dentro del contenedor:

#### A. Copiar el archivo dump al interior del contenedor (ejecute solo el que corresponda al archivo recibido):
```powershell
# Si recibio el respaldo analitico (pruebas en laptop):
docker cp jira_dw_analitico.dump gobti-jira-dw:/tmp/jira_dw.dump

# Si recibio el respaldo completo (servidor de produccion):
docker cp jira_dw_completo.dump gobti-jira-dw:/tmp/jira_dw.dump
```

#### B. Recrear la base de datos limpia:
```powershell
docker exec -i gobti-jira-dw psql -U dw_admin -d postgres -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = 'jira_dw';"
docker exec -i gobti-jira-dw psql -U dw_admin -d postgres -c "DROP DATABASE IF EXISTS jira_dw;"
docker exec -i gobti-jira-dw psql -U dw_admin -d postgres -c "CREATE DATABASE jira_dw OWNER dw_admin;"
```

#### C. Ejecutar la restauracion del volcado:
*(Este proceso tarda algunos minutos mientras carga las tablas y reconstruye los indices).*
```powershell
docker exec -i gobti-jira-dw pg_restore -U dw_admin -d jira_dw -j 4 -v /tmp/jira_dw.dump
```

#### D. Limpiar el archivo temporal del contenedor:
```powershell
docker exec -i gobti-jira-dw rm /tmp/jira_dw.dump
```

> **[NOTA DE VALIDACION]**: Al finalizar, valide que las tablas se encuentren pobladas ejecutando:
> ```powershell
> docker exec -i gobti-jira-dw psql -U dw_admin -d jira_dw -c "SELECT count(*) AS total_tickets FROM fact_jira_issues_core;"
> ```
> Debe retornar el total de tickets sincronizados (mas de 1.1 millones de registros). Una vez validado, puede eliminar el archivo `.dump` de la carpeta local del servidor o laptop para liberar espacio; los datos permanecen en el volumen `jira_dw_vol` de Docker.

---

### Paso 4: Inicializar la Base de Metadatos de Airflow

Inicialice la base interna de migraciones de Apache Airflow (este paso se ejecuta solo la primera vez):

```powershell
docker compose up airflow-init
```

Espere hasta que la consola finalice con el mensaje:
`gobti-airflow-init exited with code 0`

---

### Paso 5: Levantamiento Integral de la Plataforma

Inicie todos los servicios en modo desacoplado en segundo plano:

```powershell
docker compose up -d
```

Verifique que todos los contenedores esten en ejecucion:

```powershell
docker compose ps
```

Lista de servicios activos esperados:
* `gobti-jira-dw`: Data Warehouse PostgreSQL 16 (puerto `5433`).
* `gobti-airflow-metadb`: Base interna de metadatos de Airflow.
* `gobti-airflow-webserver`: Consola web de Airflow (puerto `8080`).
* `gobti-airflow-scheduler`: Planificador de tareas en segundo plano.
* `gobti-jira-ui`: Portal operativo y Daily Tracker (puerto `8501`).

---

## 4. Matriz de Accesos y Verificacion Funcional

| Servicio | URL Local en el Servidor | Credenciales | Proposito |
| :--- | :--- | :--- | :--- |
| **Portal de Gobierno y Dailys** | `http://localhost:8501` | Acceso directo sin autenticacion | Monitoreo de hilos, homologacion de pantallas y metricas operativas. |
| **Consola Apache Airflow** | `http://localhost:8080` | Usuario: `admin`<br>Password: segun `.env` | Supervisar y activar DAGs incrementales. |
| **PostgreSQL Data Warehouse** | `localhost:5433`<br>(BD: `jira_dw`) | Usuario: `dw_admin`<br>Password: segun `.env` | Conectar Microsoft Power BI Gateway / Desktop. |
| **Monitoreo de Recursos (cAdvisor)**| `http://localhost:8085` | Acceso directo | Uso de CPU y RAM de cada contenedor. |

---

## 5. Continuidad Operativa de las Extracciones

Dado que la base de datos restaurada incluye la tabla de control `meta_etl_watermarks`:
* El sistema **no iniciara una extraccion desde cero**.
* Al encender el interruptor del DAG `etl_jira_incremental_sync` en Airflow (`http://localhost:8080`), el motor detectara automaticamente la marca temporal del ultimo ticket procesado y extraera unicamente las modificaciones ocurridas con posterioridad.

---

## 6. Apertura de Puertos en el Firewall de Windows Server

Para permitir el acceso a los servicios desde otros equipos de la red corporativa o desde el servidor del **On-premises Data Gateway de Microsoft Power BI**, ejecute los siguientes comandos en PowerShell como Administrador:

```powershell
# 1. Permitir acceso al Data Warehouse PostgreSQL (Power BI Gateway)
New-NetFirewallRule -DisplayName "Plataforma TI - PostgreSQL DW" -Direction Inbound -LocalPort 5433 -Protocol TCP -Action Allow

# 2. Permitir acceso al Portal Web Streamlit (Operaciones Gobierno TI)
New-NetFirewallRule -DisplayName "Plataforma TI - Portal Operativo" -Direction Inbound -LocalPort 8501 -Protocol TCP -Action Allow

# 3. Permitir acceso a la consola Airflow (Opcional, restringir segun politica de seguridad)
New-NetFirewallRule -DisplayName "Plataforma TI - Airflow Webserver" -Direction Inbound -LocalPort 8080 -Protocol TCP -Action Allow
```

---

## 7. Comandos de Administracion Frecuentes

| Accion | Comando PowerShell |
| :--- | :--- |
| **Iniciar toda la plataforma** | `docker compose up -d` |
| **Detener la plataforma** | `docker compose stop` |
| **Reanudar la plataforma** | `docker compose start` |
| **Apagar contenedores sin borrar datos** | `docker compose down` |
| **Ver estado de los contenedores** | `docker compose ps` |
| **Ver logs del planificador Airflow** | `docker logs -f --tail 50 gobti-airflow-scheduler` |
| **Ver logs de la base de datos DW** | `docker logs -f --tail 50 gobti-jira-dw` |
| **Reiniciar el portal operativo** | `docker restart gobti-jira-ui` |
| **Acceder a la consola SQL del DW** | `docker exec -it gobti-jira-dw psql -U dw_admin -d jira_dw` |
