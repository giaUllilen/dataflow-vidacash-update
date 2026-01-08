# Integraciones

Este documento describe todas las integraciones externas utilizadas por el servicio Dataflow Vidacash Update.

## APIs HTTP Externas

| Dependencia | Propósito | Focalpoint |
|-------------|-----------|------------|
| Google BigQuery API | Consultar datos de pólizas desde el Golden Record para identificar pólizas con estados finales (ANULADO, CANCELADA, TERMINADO, CADUCADA) | |
| PostgreSQL Database | Leer y actualizar el estado de pólizas en la base de datos Vidacash, así como registrar el histórico de cambios | |
| Google Cloud Storage (GCS) | Almacenar archivos temporales y de staging durante la ejecución del pipeline de Dataflow | |
| Google Dataflow API | Orquestar y ejecutar el pipeline de procesamiento de datos en Google Cloud Platform | |
| Google Cloud SQL Connector | Facilitar la conexión segura a instancias de Cloud SQL PostgreSQL desde Dataflow mediante Socket Factory | |

## Detalles de Integración

### 1. Google BigQuery API

**URL Base:** `bigquery-public-data` / `interseguro-data`

**Protocolo:** BigQuery Standard SQL

**Autenticación:** Service Account con credenciales de Google Cloud

**Operaciones:**

#### 1.1 Consulta de Pólizas Vidacash
- **Método:** Query (Read)
- **Dataset:** `interseguro-data.goldenrecord_data.POLIZA`
- **Query:**
  ```sql
  SELECT NUMERO_POLIZA, ESTADO 
  FROM interseguro-data.goldenrecord_data.POLIZA POL
  WHERE POL.ID_GRUPO_PRODUCTO IN('01') 
    AND POL.ID_PRODUCTO IN('VIDACASH','77969', '77949') 
    AND (ESTADO = 'ANULADO' OR ESTADO = 'CADUCADA' OR ESTADO = 'CANCELADA' OR ESTADO = 'TERMINADO')
  ```
- **Propósito:** Obtener todas las pólizas Vidacash que han cambiado a un estado final en el sistema fuente (BigQuery)
- **Frecuencia:** Por demanda / Programado
- **Transformaciones Aplicadas:**
  - Filtrado por estados finales
  - Conversión de ESTADO a mayúsculas
  - Validación de grupo de producto '01'
  - Validación de productos específicos (VIDACASH, 77969, 77949)

#### 1.2 Query de Prueba (Bikeshare)
- **Método:** Query (Read)
- **Dataset:** `bigquery-public-data.san_francisco_bikeshare.bikeshare_trips`
- **Query:**
  ```sql
  SELECT trip_id, subscriber_type, start_station_name, end_station_name 
  FROM bigquery-public-data.san_francisco_bikeshare.bikeshare_trips 
  WHERE subscriber_type = 'Customer' 
  LIMIT 10
  ```
- **Propósito:** Dataset de pruebas para validación del pipeline
- **Uso:** Solo en ambiente de desarrollo/testing

**Configuración de Conexión:**
- **Project ID:** `interseguro-data` (consultas) / `interseguro-vida` (proyecto ejecutor)
- **Validación:** `withoutValidation()`
- **SQL Standard:** Habilitado con `usingStandardSql()`

**Manejo de Errores:**
- Reintentos automáticos de BigQuery SDK
- Logging de errores en Dataflow
- Validación de resultados nulos

---

### 2. PostgreSQL Database

**Ambientes:**

- **Desarrollo (Local):**
  - Host: `35.245.129.169:30032`
  - Database: `vidacash-db-dev`
  
- **Desarrollo (Dataflow):**
  - Host: `10.129.5.41:30032` (IP Privada)
  - Database: `vidacash-db-dev`
  
- **Producción:**
  - Host: `10.127.49.2:5432` (IP Privada)
  - Database: `vidacash-db`

**Driver:** `org.postgresql.Driver`

**Autenticación:**
- Username: `postgres`
- Password: Variable según ambiente

**Operaciones:**

#### 2.1 Lectura de Pólizas Vigentes
- **Método:** SELECT
- **Tabla:** `public.poliza`
- **Query:**
  ```sql
  SELECT numero_poliza, estado 
  FROM poliza 
  WHERE estado IN (3)
  ```
- **Propósito:** Obtener todas las pólizas que actualmente están en estado VIGENTE (código 3) en PostgreSQL
- **Frecuencia:** Cada ejecución del pipeline
- **Transformaciones:**
  - Conversión a TableRow para procesamiento en Beam
  - Generación de clave (key) por número de póliza para el join

#### 2.2 Actualización de Estado de Pólizas
- **Método:** UPDATE
- **Tabla:** `public.poliza`
- **Statement:**
  ```sql
  UPDATE public.poliza 
  SET estado = ? 
  WHERE numero_poliza = ?
  ```
- **Parámetros:**
  - `?1` (Integer): Nuevo estado (códigos 0-7)
  - `?2` (String): Número de póliza
- **Propósito:** Actualizar el estado de pólizas vigentes que han sido finalizadas en BigQuery
- **Lógica de Negocio:**
  - Solo actualiza pólizas que existen en ambos sistemas
  - Aplica mapeo de estados de texto a numérico:
    - NO_COMPLETADO → 0
    - VENDIDO → 1
    - PENDIENTE → 2
    - VIGENTE → 3
    - CANCELADA → 4
    - TERMINADO → 5
    - ANULADO → 6
    - CADUCADA → 7

#### 2.3 Inserción de Histórico
- **Método:** INSERT
- **Tabla:** `public.poliza_historico`
- **Statement:**
  ```sql
  INSERT INTO public.poliza_historico 
  (numero_poliza, estado_anterior, estado_nuevo) 
  VALUES(?, ?, ?)
  ```
- **Parámetros:**
  - `?1` (String): Número de póliza
  - `?2` (Integer): Estado anterior (siempre 3 - VIGENTE)
  - `?3` (Integer): Estado nuevo (4, 5, 6 o 7)
- **Propósito:** Registrar auditoría de todos los cambios de estado realizados
- **Frecuencia:** Por cada póliza actualizada

**Gestión de Conexiones:**
- Connection pooling automático de JdbcIO
- Retry automático en caso de fallo temporal
- Uso de `withResults()` para confirmar inserciones

**Manejo de Transacciones:**
- Las operaciones UPDATE e INSERT se ejecutan de forma independiente
- Uso de `Wait.on()` para garantizar orden de ejecución
- El histórico se inserta después de confirmar la actualización

---

### 3. Google Cloud Storage (GCS)

**Buckets:**

- **Staging:** `gs://dataflow-vida/is-dataflow-vidacash-update/staging/`
- **Temporal:** `gs://dataflow-vida/is-dataflow-vidacash-update/temp/`
- **Temporal GCP:** `gs://dataflow-vida/is-dataflow-vidacash-update/temp_gcp/`

**Propósito:**
- Almacenar archivos JAR y dependencias durante el staging
- Guardar archivos temporales generados durante la ejecución del pipeline
- Almacenar logs y métricas de ejecución

**Permisos Requeridos:**
- `storage.objects.create`
- `storage.objects.delete`
- `storage.objects.get`
- `storage.objects.list`

**Ciclo de Vida:**
- Los archivos temporales se limpian automáticamente después de 7 días
- Los archivos de staging se mantienen para reutilización

---

### 4. Google Dataflow API

**Región:** `us-east4`

**Proyecto:** `interseguro-vida`

**Red:** `subred-vpc-vida` (VPC privada)

**Service Account:** `dataflow-service@interseguro-vida.iam.gserviceaccount.com`

**Configuración de Pipeline:**

#### 4.1 Opciones de Ejecución
- **Job Name:** `job-vidacash-update`
- **Runner:** `DataflowRunner`
- **Subnetwork:** `https://www.googleapis.com/compute/v1/projects/interseguro-vida/regions/us-east4/subnetworks/subred-vpc-vida`

#### 4.2 Recursos
- Escalado automático de workers
- Uso de máquinas estándar
- Conexión a servicios mediante VPC privada

#### 4.3 Monitoreo
- Logs automáticos en Cloud Logging
- Métricas de ejecución en Cloud Monitoring
- Visualización de pipeline en Dataflow Console

**Operaciones del Pipeline:**

1. **Lectura desde BigQuery** → Transformación → Filtrado por estados
2. **Lectura desde PostgreSQL** → Transformación → Filtrado por vigentes
3. **Join (CoGroupByKey)** → Emparejar pólizas por número
4. **Transformación de Estados** → Mapeo de texto a código numérico
5. **Actualización PostgreSQL** → Cambiar estado de pólizas
6. **Inserción Histórico** → Registrar auditoría

---

### 5. Google Cloud SQL Connector

**Tipo:** PostgreSQL Socket Factory

**Dependencia:** `com.google.cloud.sql:postgres-socket-factory:1.4.0`

**Propósito:** Permitir conexión segura desde Dataflow a Cloud SQL sin necesidad de IPs públicas

**Configuración (Comentada en código):**
```
jdbc:postgresql://google/dbDataflow?cloudSqlInstance=dataflowactual:us-east4:instancia-sql-postgresql-13&socketFactory=com.google.cloud.sql.postgres.SocketFactory&user=postgres&password=instSqlPostgreSQL2021&useSSL=false
```

**Estado Actual:** 
- Implementación comentada
- Se utiliza conexión directa mediante IPs privadas en VPC

**Ventajas de Socket Factory:**
- Conexión cifrada automática
- No requiere gestión de IPs
- Autenticación mediante IAM (opcional)

---

## Flujo de Integración Completo

```
1. INICIO → Dataflow recibe trigger de ejecución
         ↓
2. BigQuery Query → Obtener pólizas finalizadas (ANULADO, CANCELADA, etc.)
         ↓
3. PostgreSQL Query → Obtener pólizas vigentes (estado = 3)
         ↓
4. CoGroupByKey → Emparejar pólizas por número_poliza
         ↓
5. Transformación → Convertir estados de texto a código numérico
         ↓
6. PostgreSQL UPDATE → Actualizar estado de pólizas emparejadas
         ↓
7. PostgreSQL INSERT → Registrar cambio en poliza_historico
         ↓
8. FIN → Pipeline completa exitosamente
```

## Dependencias Maven

```xml
<!-- BigQuery -->
<dependency>
    <groupId>org.apache.beam</groupId>
    <artifactId>beam-sdks-java-io-google-cloud-platform</artifactId>
    <version>2.33.0</version>
</dependency>

<!-- PostgreSQL -->
<dependency>
    <groupId>org.postgresql</groupId>
    <artifactId>postgresql</artifactId>
    <version>42.3.1</version>
</dependency>

<!-- JDBC IO -->
<dependency>
    <groupId>org.apache.beam</groupId>
    <artifactId>beam-sdks-java-io-jdbc</artifactId>
    <version>2.33.0</version>
</dependency>

<!-- Cloud SQL Socket Factory -->
<dependency>
    <groupId>com.google.cloud.sql</groupId>
    <artifactId>postgres-socket-factory</artifactId>
    <version>1.4.0</version>
</dependency>
```

## Consideraciones de Seguridad

1. **Credenciales:** Actualmente hardcodeadas en el código, se recomienda usar Secret Manager
2. **Red:** Pipeline ejecuta en VPC privada para mayor seguridad
3. **Service Account:** Cuenta dedicada con permisos mínimos necesarios
4. **Cifrado:** Todas las conexiones utilizan SSL/TLS
5. **Auditoría:** Todos los cambios se registran en `poliza_historico`

## Manejo de Errores y Reintentos

- **BigQuery:** Reintentos automáticos del SDK (3 intentos por defecto)
- **PostgreSQL:** Gestión de reintentos de JdbcIO
- **Dataflow:** Reintentos a nivel de worker automáticamente
- **Logging:** Todos los errores se registran en Cloud Logging con nivel ERROR

## Monitoreo y Alertas Recomendadas

1. Alertar si el pipeline falla 3 veces consecutivas
2. Monitorear tiempo de ejecución > 30 minutos
3. Alertar si no hay pólizas procesadas en 24 horas
4. Monitorear errores de conexión a PostgreSQL
5. Alertar si el número de actualizaciones es > 1000 (posible error)

