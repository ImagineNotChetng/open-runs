[English](../README.md) · [Français](README.fr.md) · [العربية](README.ar.md) · **Español** · [简体中文](README.zh-CN.md)

<h1 align="center"><img src="assets/banner.svg" width="100%" alt="Open Runs"></h1>

<p align="center" dir="ltr">
  <a href="https://github.com/b4d5hub/open-runs/actions/workflows/collector.yml"><img src="https://github.com/b4d5hub/open-runs/actions/workflows/collector.yml/badge.svg?branch=main" height="28" alt="Collector CI"></a>
  <a href="../LICENSE"><img src="assets/badges/license.svg" alt="MIT"></a>
  <a href="../ingestion/README.md"><img src="assets/badges/python.svg" alt="Python 3.10+"></a>
  <a href="../ingestion/compose.kafka.yml"><img src="assets/badges/kafka.svg" alt="Kafka"></a>
  <a href="../analytics/README.md"><img src="assets/badges/spark.svg" alt="Spark"></a>
  <a href="../orchestration/README.md"><img src="assets/badges/airflow.svg" alt="Airflow"></a>
  <a href="../dashboard/README.md"><img src="assets/badges/grafana.svg" alt="Grafana"></a>
  <a href="../docker-compose.yml"><img src="assets/badges/docker.svg" alt="Docker"></a>
</p>

**Análisis de GitHub Actions**

Supervisa la fiabilidad de los flujos de trabajo de GitHub Actions en un repositorio de GitHub.com a la vez. En Grafana puedes comparar tasas de éxito y tiempos de ejecución, detectar tareas que fallan y también se completan con éxito en el mismo commit, y consultar la frecuencia de despliegue y las predicciones de fallos de compilación.

El ejemplo predeterminado es [freeCodeCamp/freeCodeCamp](https://github.com/freeCodeCamp/freeCodeCamp). Para analizar otro proyecto, indica el propietario y el nombre del repositorio en `.env`. El recolector debe tener acceso a las ejecuciones de Actions del período elegido. Los datos de GitHub Deployments son opcionales.

## Inicio rápido

Usa Docker con Compose v2 y contenedores Linux. En Windows recomendamos un equipo con 16 GB de RAM y al menos 8 GB disponibles para Docker Desktop a través de WSL2. Ejecuta los comandos desde la raíz del repositorio.

### 1. Elegir un repositorio

Copia `.env.example` a `.env` una sola vez. Si ya tienes un archivo de configuración, consérvalo.

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
```

En Linux o macOS, ejecuta `cp -n .env.example .env`. Por ejemplo, para analizar [pallets/flask](https://github.com/pallets/flask), modifica las siguientes líneas en `.env`.

```dotenv
GITHUB_OWNER=pallets
GITHUB_REPO=flask
DEFAULT_BRANCH=main
```

Asigna a `GITHUB_TOKEN` un token con permisos de lectura para Actions y Deployments en el repositorio elegido. Si el repositorio es privado, comprueba que el token tenga acceso a él. Antes de iniciar la plataforma, sustituye las contraseñas de ejemplo y asigna un valor aleatorio a `AIRFLOW_SECRET_KEY`. Puedes generar la clave con `python -c "import secrets; print(secrets.token_hex(32))"`. Mantén el archivo `.env` en privado.

| Parámetro opcional | Valor predeterminado | Función |
| --- | --- | --- |
| `BACKFILL_MONTHS` | `2` | Meses naturales de historial que se recuperan en la primera consulta en directo |
| `POLL_INTERVAL_SECONDS` | `300` | Intervalo en segundos entre consultas |
| `DEFAULT_BRANCH` | `main` | Rama que el modelo considera predeterminada. Se recopilan datos de todas las ramas. |
| `ML_WORKFLOW` | vacío | El modelo se entrena con el flujo que suma más ejecuciones exitosas y fallidas. Para elegir otro, escribe su nombre exacto. |
| `PRODUCTION_ENVIRONMENTS` | `production,prod` | Nombres adicionales de entornos de producción, sin distinguir mayúsculas de minúsculas. También se reconocen el indicador de producción de GitHub y el prefijo `prd-`. |

### 2. Iniciar la recopilación

```sh
docker compose config --quiet
docker compose up -d --build
docker compose ps -a
docker compose logs -f github-collector
```

La primera compilación descarga las dependencias de Spark. Los servicios de inicialización `kafka-volume-init`, `kafka-topics-init`, `pipeline-image` y `airflow-init` deben terminar con el código 0. Espera a que el recolector indique en el registro que ha guardado un punto de control para los flujos de trabajo. Pulsa Ctrl+C para salir de la vista de registros.

Revisa el tema `builds` en [Kafka UI](http://localhost:8085) y busca archivos Parquet en `cicd-lakehouse/bronze/builds/` dentro de [MinIO](http://localhost:9101). Si no llegan datos de compilación, comprueba el propietario, el nombre del repositorio, los permisos del token y las fechas de las últimas ejecuciones de Actions. Si hay datos en Kafka pero no en MinIO, ejecuta `docker compose logs bronze-stream`.

### 3. Mostrar los datos en Grafana

1. Abre [Airflow](http://localhost:8081) con las credenciales de administración de `.env`.
2. Activa y ejecuta `cicd_daily_pipeline`. Espera a que `export_postgres` termine correctamente. En el entorno del equipo, la primera ejecución tardó entre 15 y 20 minutos.
3. Activa `cicd_weekly_ml_retrain` para actualizar las predicciones a medida que se acumulen datos.
4. Abre [Grafana](http://localhost:3000) y selecciona **Open Runs**. Elige un flujo de trabajo y un intervalo que abarque tus datos. Las etiquetas del panel están en francés.

La capa Bronze lee los datos de Kafka cada diez segundos. El DAG diario actualiza el panel a las 02:00 UTC. Para actualizarlo antes, ejecuta el DAG manualmente.

### Cambiar de repositorio

Espera a que terminen las tareas de Airflow y ejecuta `docker compose down` **antes** de editar `.env`. Cambia el propietario, el repositorio, el token y los parámetros opcionales. Después, repite los pasos 2 y 3. Para retomar un conjunto de datos anterior, escribe los nombres exactamente igual, respetando las mayúsculas y minúsculas.

La configuración de Compose en la raíz separa por repositorio los datos de Kafka, MinIO, PostgreSQL y Grafana, los registros de Airflow y los puntos de control del recolector. Los servicios comparten puertos locales y una red de Docker, así que ejecuta una sola instancia a la vez. Las instalaciones anteriores y los módulos independientes usan otros nombres de almacenamiento. Sus datos se conservan y la nueva instancia inicia una recopilación desde cero. Usa `docker compose down -v` únicamente si quieres eliminar los volúmenes.

## Interpretar los resultados

- **Tasa de éxito de las compilaciones** — Se divide el número de intentos exitosos entre la suma de éxitos y fallos. Las ejecuciones canceladas u omitidas no afectan a la tasa. La duración se estima a partir de la hora de la última actualización y se excluyen las duraciones superiores a 24 horas.
- **Tareas inestables** — El análisis se realiza por tarea de GitHub Actions, no por prueba individual. Un fallo cuenta como indicio de inestabilidad si la misma tarea también tuvo éxito en el mismo commit. Se marca una tarea cuando acumula al menos 20 ejecuciones válidas y su puntuación supera el 5 %.
- **Frecuencia de despliegue** — Se cuentan los despliegues exitosos en producción. El tiempo de entrega se estima desde el primer inicio de la integración continua para el mismo SHA hasta el despliegue exitoso. Sin despliegues no hay datos de frecuencia. Sin un commit coincidente no se puede estimar el tiempo de entrega. No hay datos de incidentes ni de recuperación.
- **Predicción de fallos** — Se comparan la regresión logística y el bosque aleatorio. El 80 % más antiguo de las ejecuciones se usa para entrenar los modelos y el 20 % más reciente para evaluarlos. Se requieren al menos 50 ejecuciones válidas y tanto éxitos como fallos en cada grupo. Si se omite el entrenamiento, no se generan nuevas predicciones.
- **Alerta** — Abarca todos los flujos y ramas. Compara la tasa de éxito de las últimas 24 horas de datos válidos con un umbral del 80 %, independientemente del flujo seleccionado en el panel.

### Conjunto de datos de referencia

La muestra de freeCodeCamp recopilada por el equipo del 17 de septiembre al 17 de noviembre de 2026 registró 5857 intentos exitosos y 808 fallidos (87,9 % de éxito). Solo una tarea, `Check PR Template`, superó el umbral de inestabilidad. El equipo registró 2,67 despliegues diarios en producción, una mediana estimada del tiempo de entrega de 3,8 horas y un AUC de 0,704 para el bosque aleatorio. Estas cifras corresponden únicamente a esa muestra histórica.

Para reproducir el archivo del equipo, usa un espacio de almacenamiento vacío para freeCodeCamp. En el paso 2, inicia la plataforma con `docker compose up -d --build --scale github-collector=0`. El archivo ZIP se distribuye por separado. En un entorno virtual con Python 3.10 o posterior, ejecuta los siguientes comandos una sola vez y continúa con el paso 3.

```sh
python -m pip install -r ingestion/requirements.txt
python ingestion/history/kafka_history.py replay ingestion/history/github-actions-history.zip
```

El archivo original contiene 7441 compilaciones, 22 747 tareas y 306 despliegues.

## Arquitectura

```text
GitHub Actions y Deployments
  -> Recolector Python -> Kafka (builds, tests, deployments)
  -> Spark Structured Streaming -> MinIO Bronze (Parquet sin procesar)
  -> Spark -> MinIO Silver (tablas Hudi sin duplicados)
  -> Spark SQL y MLlib -> MinIO Gold (métricas y predicciones)
  -> PostgreSQL -> Grafana
```

Airflow coordina las etapas Silver y Gold, la validación y la exportación. Kafka usa el puerto local 9092, MinIO el 9100 y PostgreSQL el 5432. Ejecuta `docker compose down` para detener la plataforma y conservar los datos.

| Módulo | Integrante del equipo original | Responsabilidad |
| --- | --- | --- |
| [Ingesta](../ingestion/README.md) | Badr Eddine OUAJIH | API de GitHub y Kafka |
| [Lakehouse](../lakehouse/README.md) | Mohamed OUABEN | MinIO, Bronze y Silver |
| [Análisis](../analytics/README.md) | Kamal ZAITAR | Métricas Gold, DORA y MLlib |
| [Orquestación](../orchestration/README.md) y [panel](../dashboard/README.md) | Youssef Alahyane | Compose, Airflow, PostgreSQL y Grafana |

## Contribuciones y licencia

Consulta [CONTRIBUTING.md](../CONTRIBUTING.md) para ejecutar las pruebas en local y enviar una solicitud de incorporación de cambios (pull request). El código fuente se distribuye bajo la [licencia MIT](../LICENSE).
