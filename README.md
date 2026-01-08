# is-dataflow-vidacash-update

## Descripción y propósito

Pipeline de Apache Beam/Google Cloud Dataflow diseñado para la sincronización automática de estados de pólizas Vidacash entre BigQuery (sistema Golden Record) y PostgreSQL (base de datos transaccional Vidacash).

El servicio realiza las siguientes operaciones:
- **Lee pólizas desde BigQuery**: Extrae pólizas del producto Vidacash que se encuentren en estados finales (ANULADO, CADUCADA, CANCELADA, TERMINADO)
- **Lee pólizas desde PostgreSQL**: Obtiene pólizas que aún se encuentren en estado VIGENTE (estado = 3)
- **Realiza un join**: Cruza ambas fuentes de datos por número de póliza para identificar inconsistencias
- **Actualiza estados**: Sincroniza los estados en PostgreSQL para reflejar el estado real desde BigQuery
- **Registra histórico**: Inserta en una tabla de auditoría (poliza_historico) el cambio de estado anterior al nuevo

Este proceso asegura la consistencia de datos entre el sistema maestro (BigQuery) y la aplicación transaccional (PostgreSQL).

## Repositorio

```
https://github.com/interseguro/is-dataflow-vidacash-update
```

## Requisitos

Para preparar el ambiente de desarrollo y ejecución se necesitan los siguientes componentes:

- **Java Development Kit (JDK) 8** - Requerido para compilar y ejecutar el proyecto
- **Apache Maven 3.x** - Sistema de gestión de dependencias y construcción del proyecto
- **Google Cloud SDK (gcloud CLI)** - Para autenticación y despliegue en GCP
- **Cuenta de Google Cloud Platform** con permisos en:
  - BigQuery (lectura de tablas en `interseguro-data.goldenrecord_data`)
  - Cloud Dataflow (ejecución de pipelines)
  - Cloud Storage (acceso a buckets de staging/temp)
- **Acceso a base de datos PostgreSQL Vidacash** - Conexión a la base de datos transaccional
- **Credenciales GCP** - Service Account con permisos necesarios o credenciales de usuario

### Dependencias principales:
- Apache Beam SDK 2.33.0
- Google Cloud Dataflow Runner
- BigQuery API
- JDBC para PostgreSQL
- SnakeYAML para configuración

## Estructura del proyecto

```
is-dataflow-vidacash-update/
├── src/
│   └── main/
│       ├── java/
│       │   └── org/
│       │       └── interseguro/
│       │           └── beam/
│       │               ├── config/                              # Paquete de configuración
│       │               │   ├── Config.java                      # Clase modelo para configuración YAML
│       │               │   └── ConfigHandler.java               # Manejador de carga de archivos de configuración
│       │               ├── StarterPipeline.java                 # Pipeline de ejemplo básico (demo)
│       │               ├── VidacashApplication.java             # Pipeline inicial/desarrollo (legacy)
│       │               └── VidacashApplicationGcp.java          # Pipeline principal de producción
│       └── resources/
│           ├── config.yml                                       # Configuración por defecto
│           └── config_dev.yml                                   # Configuración para ambiente de desarrollo
├── pom.xml                                                      # Descriptor Maven con dependencias y configuración de build
└── README.md                                                    # Documentación del proyecto
```

## Quickstart

Para levantar el servicio en ambiente local, ejecutar los siguientes comandos:

### 1. Clonar el repositorio
```bash
git clone https://github.com/interseguro/is-dataflow-vidacash-update.git
cd is-dataflow-vidacash-update
```

### 2. Compilar el proyecto
```bash
mvn clean compile
```

### 3. Autenticarse con Google Cloud
```bash
gcloud auth application-default login
gcloud config set project interseguro-vida
```

### 4. Ejecutar el pipeline localmente (DirectRunner)
```bash
mvn compile exec:java \
  -Dexec.mainClass=org.interseguro.beam.VidacashApplicationGcp \
  -Dexec.args="--tempLocation=gs://dataflow-vida/is-dataflow-vidacash-update/temp/"
```

### 5. Ejecutar el pipeline en Dataflow (DataflowRunner)
Modificar la variable `env` en `VidacashApplicationGcp.java` de `"local"` a `"dataflow"` y ejecutar:
```bash
mvn compile exec:java \
  -Dexec.mainClass=org.interseguro.beam.VidacashApplicationGcp
```

## Configuración esencial

El servicio requiere las siguientes variables de entorno y configuraciones para su correcta ejecución:

### Variables de GCP (configuradas en el código)

| Variable | Descripción | Valor requerido |
|----------|-------------|-----------------|
| `project` | ID del proyecto GCP | `interseguro-vida` |
| `region` | Región de ejecución del job | `us-east4` |
| `stagingLocation` | Bucket para archivos de staging | `gs://dataflow-vida/is-dataflow-vidacash-update/staging/` |
| `tempLocation` | Bucket para archivos temporales | `gs://dataflow-vida/is-dataflow-vidacash-update/temp/` |
| `gcpTempLocation` | Bucket para archivos temporales GCP | `gs://dataflow-vida/is-dataflow-vidacash-update/temp_gcp/` |
| `subnetwork` | Subred VPC para el pipeline | `https://www.googleapis.com/compute/v1/projects/interseguro-vida/regions/us-east4/subnetworks/subred-vpc-vida` |
| `bigQueryProject` | Proyecto de BigQuery | `interseguro-data` |
| `serviceAccount` | Service Account para ejecución | `dataflow-service@interseguro-vida.iam.gserviceaccount.com` |

### Configuración de Base de Datos PostgreSQL

Configurar según el ambiente en el archivo `VidacashApplicationGcp.java`:

**Desarrollo (Local con IP Pública):**
```java
String conUrl = "jdbc:postgresql://35.245.129.169:30032/vidacash-db-dev";
String userName = "postgres";
String password = "Vida2019$.";
```

**Desarrollo (Dataflow con IP Privada):**
```java
String conUrl = "jdbc:postgresql://10.129.5.41:30032/vidacash-db-dev";
String userName = "postgres";
String password = "Vida2019$.";
```

**Producción (Dataflow con IP Privada):**
```java
String conUrl = "jdbc:postgresql://10.127.49.2:5432/vidacash-db";
String userName = "postgres";
String password = "c45Hprd.V1D4$";
```

### Configuración YAML (config.yml / config_dev.yml)

Los archivos YAML contienen configuraciones adicionales del servicio:
```yaml
adminPassword: [password]
adminPort: [port]
adminUser: admin
host: localhost
```

## Despliegue

**Dónde vive:** GCP Cloud Run

**Ambientes:** Dev / Stg / Prod → docs/deployment.md
