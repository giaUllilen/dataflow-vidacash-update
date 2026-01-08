# Variables de entorno

A continuación se detallan las variables de entorno utilizadas en el proyecto Dataflow Vidacash Update:

| Variable | Descripción | Valores |
|----------|-------------|---------|
| `JDBC_DRIVER` | Driver JDBC para la conexión a PostgreSQL | `org.postgresql.Driver` |
| `JDBC_URL` | URL de conexión JDBC a la base de datos PostgreSQL | **Desarrollo Local:** `jdbc:postgresql://35.245.129.169:30032/vidacash-db-dev`<br>**Desarrollo Dataflow:** `jdbc:postgresql://10.129.5.41:30032/vidacash-db-dev`<br>**Producción:** `jdbc:postgresql://10.127.49.2:5432/vidacash-db` |
| `DB_USERNAME` | Usuario de la base de datos PostgreSQL | `postgres` |
| `DB_PASSWORD` | Contraseña de la base de datos PostgreSQL | **Desarrollo:** `Vida2019$.`<br>**Producción:** `c45Hprd.V1D4$` |
| `GCP_PROJECT_ID` | ID del proyecto de Google Cloud Platform | **Desarrollo:** `dataflowactual`<br>**Producción:** `interseguro-vida` |
| `GCP_REGION` | Región de GCP donde se ejecuta Dataflow | `us-east4` |
| `GCP_STAGING_LOCATION` | Ubicación de staging en Google Cloud Storage | `gs://dataflow-vida/is-dataflow-vidacash-update/staging/` |
| `GCP_TEMP_LOCATION` | Ubicación temporal en Google Cloud Storage | `gs://dataflow-vida/is-dataflow-vidacash-update/temp/` |
| `GCP_TEMP_LOCATION_2` | Ubicación temporal adicional de GCP | `gs://dataflow-vida/is-dataflow-vidacash-update/temp_gcp/` |
| `GCP_SUBNET` | Subred VPC para Dataflow | `https://www.googleapis.com/compute/v1/projects/interseguro-vida/regions/us-east4/subnetworks/subred-vpc-vida` |
| `BIGQUERY_PROJECT` | Proyecto de BigQuery para consultas | `interseguro-data` |
| `SERVICE_ACCOUNT` | Cuenta de servicio de GCP para Dataflow | `dataflow-service@interseguro-vida.iam.gserviceaccount.com` |
| `DATAFLOW_JOB_NAME` | Nombre del job de Dataflow | `job-vidacash-update`, `job-vidavash-update-2` |
| `ADMIN_USER` | Usuario administrador (configuración YAML) | `admin` |
| `ADMIN_PASSWORD` | Contraseña de administrador (configuración YAML) | **Config:** `1234`<br>**Config Dev:** `2222` |
| `ADMIN_PORT` | Puerto de administración (configuración YAML) | **Config:** `9292`<br>**Config Dev:** `3552` |
| `HOST` | Host de conexión (configuración YAML) | `localhost` |
| `ENV` | Entorno de ejecución | `local`, `dataflow`, `gcp` |

## Notas Importantes

- **Seguridad:** Las credenciales y contraseñas mostradas en este documento están actualmente hardcodeadas en el código fuente. Se recomienda migrarlas a variables de entorno reales o usar servicios de gestión de secretos como Google Secret Manager.

- **Configuración por Ambiente:** El proyecto distingue entre ambiente local y Dataflow mediante la variable `env` en el código.

- **BigQuery:** Las consultas de BigQuery apuntan a las tablas `interseguro-data.goldenrecord_data.POLIZA` y `bigquery-public-data.san_francisco_bikeshare.bikeshare_trips` (para pruebas).

- **Conexión Cloud SQL:** El proyecto incluye código comentado para conexión directa a Cloud SQL usando Socket Factory.

