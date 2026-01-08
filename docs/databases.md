# Bases de Datos

Este documento describe la estructura y configuración de las bases de datos utilizadas por el servicio Dataflow Vidacash Update.

## Información General

### PostgreSQL - Base de Datos Principal

**Motor:** PostgreSQL 13+

**Propósito:** Almacenar y gestionar el estado actual de las pólizas Vidacash y mantener un histórico completo de todos los cambios de estado.

**Ambientes:**

| Ambiente | Host | Puerto | Base de Datos | Tipo de Red |
|----------|------|--------|---------------|-------------|
| Desarrollo Local | `35.245.129.169` | `30032` | `vidacash-db-dev` | IP Pública |
| Desarrollo Dataflow | `10.129.5.41` | `30032` | `vidacash-db-dev` | IP Privada (VPC) |
| Producción | `10.127.49.2` | `5432` | `vidacash-db` | IP Privada (VPC) |

**Configuración:**
- **Driver JDBC:** `org.postgresql.Driver`
- **Usuario:** `postgres`
- **Encoding:** UTF-8
- **Timezone:** America/Lima (UTC-5)
- **Max Connections:** Configurado según ambiente

**Características:**
- Transacciones ACID completas
- Índices en columnas de búsqueda frecuente
- Backup diario automático
- Replicación en ambiente productivo

### BigQuery - Data Warehouse (Solo Lectura)

**Proyecto GCP:** `interseguro-data`

**Dataset:** `goldenrecord_data`

**Propósito:** Fuente de verdad (Golden Record) para consultar el estado oficial de las pólizas desde el sistema central.

**Tabla Principal:** `POLIZA`

**Modo de Acceso:** Solo lectura mediante consultas SQL estándar

## Diagrama de Base de Datos

```mermaid
erDiagram
    POLIZA {
        varchar numero_poliza PK "Número único de la póliza"
        int estado "Estado actual (0-7)"
        varchar id_grupo_producto "ID del grupo de producto"
        varchar id_producto "ID del producto"
        timestamp fecha_creacion "Fecha de creación del registro"
        timestamp fecha_actualizacion "Última fecha de actualización"
    }
    
    POLIZA_HISTORICO {
        serial id PK "ID autoincremental del registro"
        varchar numero_poliza FK "Número de póliza"
        int estado_anterior "Estado previo al cambio"
        int estado_nuevo "Estado después del cambio"
        timestamp fecha_cambio "Fecha y hora del cambio"
        varchar usuario_cambio "Usuario o sistema que realizó el cambio"
        varchar origen_cambio "Origen del cambio (DATAFLOW, API, MANUAL)"
    }
    
    ESTADO_CATALOGO {
        int codigo PK "Código numérico del estado"
        varchar descripcion "Descripción del estado"
        varchar categoria "Categoría del estado (ACTIVO, FINALIZADO)"
        boolean es_final "Indica si es un estado terminal"
    }
    
    POLIZA ||--o{ POLIZA_HISTORICO : "tiene historial"
    POLIZA }o--|| ESTADO_CATALOGO : "tiene estado"
    POLIZA_HISTORICO }o--|| ESTADO_CATALOGO : "estado anterior"
    POLIZA_HISTORICO }o--|| ESTADO_CATALOGO : "estado nuevo"
```

## Descripción de Tablas

| Tabla | Descripción | Propósito Principal |
|-------|-------------|---------------------|
| `poliza` | Tabla maestra que contiene el registro actual de todas las pólizas Vidacash con su estado vigente | Mantener el estado actual y operativo de cada póliza para consultas en tiempo real y operaciones del negocio |
| `poliza_historico` | Tabla de auditoría que registra todos los cambios de estado realizados a las pólizas a lo largo del tiempo | Proveer trazabilidad completa de cambios, auditoría y capacidad de análisis histórico de transiciones de estado |
| `estado_catalogo` | Catálogo maestro que define todos los estados posibles de una póliza con su código y descripción | Estandarizar los códigos de estado y facilitar la validación y reporte de estados de pólizas |
| `trips` | Tabla de pruebas para validación del pipeline con datos públicos de BigQuery (bikeshare) | Validar y probar la funcionalidad del pipeline en ambientes de desarrollo sin afectar datos productivos |

## Relaciones Principales

### 1. POLIZA ↔ POLIZA_HISTORICO (Uno a Muchos)

**Tipo de Relación:** Una póliza puede tener múltiples registros históricos

**Clave Foránea:** `poliza_historico.numero_poliza` → `poliza.numero_poliza`

**Cardinalidad:** 1:N

**Descripción:** Cada vez que una póliza cambia de estado, se crea un nuevo registro en `poliza_historico` manteniendo la referencia al número de póliza. Esto permite rastrear toda la vida útil de una póliza.

**Integridad Referencial:**
- `ON DELETE RESTRICT` - No se puede eliminar una póliza si tiene registros históricos
- `ON UPDATE CASCADE` - Si cambia el número de póliza, se actualiza en el histórico

**Índices:**
- Índice en `poliza_historico.numero_poliza` para búsquedas rápidas
- Índice compuesto en `(numero_poliza, fecha_cambio DESC)` para consultas históricas ordenadas

### 2. POLIZA ↔ ESTADO_CATALOGO (Muchos a Uno)

**Tipo de Relación:** Muchas pólizas pueden tener el mismo estado

**Clave Foránea:** `poliza.estado` → `estado_catalogo.codigo`

**Cardinalidad:** N:1

**Descripción:** El campo `estado` en la tabla `poliza` hace referencia al código numérico definido en `estado_catalogo`, garantizando que solo se usen estados válidos.

**Integridad Referencial:**
- `ON DELETE RESTRICT` - No se puede eliminar un estado del catálogo si hay pólizas activas con ese estado
- `ON UPDATE CASCADE` - Si cambia el código de estado, se actualiza en todas las pólizas

**Índices:**
- Índice en `poliza.estado` para filtros y agregaciones por estado

### 3. POLIZA_HISTORICO ↔ ESTADO_CATALOGO (Múltiples Relaciones)

**Tipo de Relación:** Cada registro histórico referencia dos estados del catálogo

**Claves Foráneas:**
- `poliza_historico.estado_anterior` → `estado_catalogo.codigo`
- `poliza_historico.estado_nuevo` → `estado_catalogo.codigo`

**Cardinalidad:** N:1 (ambas relaciones)

**Descripción:** El histórico mantiene tanto el estado anterior como el nuevo, ambos validados contra el catálogo de estados.

**Integridad Referencial:**
- `ON DELETE RESTRICT` - No se puede eliminar estados del catálogo que están en el histórico
- `ON UPDATE CASCADE` - Actualización en cascada de códigos

### 4. Relación Conceptual con BigQuery

**Tipo:** Integración externa unidireccional (Solo lectura)

**Fuente:** `interseguro-data.goldenrecord_data.POLIZA` (BigQuery)

**Destino:** `poliza` (PostgreSQL)

**Descripción:** El pipeline lee periódicamente el estado de las pólizas desde BigQuery (sistema fuente) y actualiza el estado correspondiente en PostgreSQL. No existe una clave foránea física, pero existe una relación lógica a través del `numero_poliza`.

**Flujo de Datos:**
```
BigQuery (POLIZA.NUMERO_POLIZA, ESTADO) 
    → Pipeline Dataflow (Transformación y Join)
    → PostgreSQL (poliza.numero_poliza, estado)
```

## Esquema Detallado de Tablas

### Tabla: `poliza`

```sql
CREATE TABLE poliza (
    numero_poliza VARCHAR(20) PRIMARY KEY,
    estado INTEGER NOT NULL,
    id_grupo_producto VARCHAR(10),
    id_producto VARCHAR(50),
    fecha_creacion TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    fecha_actualizacion TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT fk_poliza_estado 
        FOREIGN KEY (estado) 
        REFERENCES estado_catalogo(codigo)
);

CREATE INDEX idx_poliza_estado ON poliza(estado);
CREATE INDEX idx_poliza_producto ON poliza(id_producto);
CREATE INDEX idx_poliza_fecha_actualizacion ON poliza(fecha_actualizacion DESC);
```

**Campos:**
- `numero_poliza`: Identificador único de la póliza (PK)
- `estado`: Código numérico del estado actual (0-7)
- `id_grupo_producto`: Identificador del grupo de producto (ej: '01')
- `id_producto`: Identificador del producto (ej: 'VIDACASH', '77969', '77949')
- `fecha_creacion`: Timestamp de creación del registro
- `fecha_actualizacion`: Timestamp de última modificación

### Tabla: `poliza_historico`

```sql
CREATE TABLE poliza_historico (
    id SERIAL PRIMARY KEY,
    numero_poliza VARCHAR(20) NOT NULL,
    estado_anterior INTEGER NOT NULL,
    estado_nuevo INTEGER NOT NULL,
    fecha_cambio TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    usuario_cambio VARCHAR(100) DEFAULT 'DATAFLOW',
    origen_cambio VARCHAR(50) DEFAULT 'PIPELINE_AUTOMATICO',
    observaciones TEXT,
    CONSTRAINT fk_historico_poliza 
        FOREIGN KEY (numero_poliza) 
        REFERENCES poliza(numero_poliza),
    CONSTRAINT fk_historico_estado_anterior 
        FOREIGN KEY (estado_anterior) 
        REFERENCES estado_catalogo(codigo),
    CONSTRAINT fk_historico_estado_nuevo 
        FOREIGN KEY (estado_nuevo) 
        REFERENCES estado_catalogo(codigo),
    CONSTRAINT chk_estados_diferentes 
        CHECK (estado_anterior <> estado_nuevo)
);

CREATE INDEX idx_historico_poliza ON poliza_historico(numero_poliza);
CREATE INDEX idx_historico_fecha ON poliza_historico(fecha_cambio DESC);
CREATE INDEX idx_historico_poliza_fecha ON poliza_historico(numero_poliza, fecha_cambio DESC);
```

**Campos:**
- `id`: Identificador autoincremental (PK)
- `numero_poliza`: Referencia a la póliza (FK)
- `estado_anterior`: Estado previo al cambio
- `estado_nuevo`: Estado después del cambio
- `fecha_cambio`: Timestamp del cambio
- `usuario_cambio`: Usuario o sistema que realizó el cambio
- `origen_cambio`: Origen de la modificación
- `observaciones`: Notas adicionales sobre el cambio

### Tabla: `estado_catalogo`

```sql
CREATE TABLE estado_catalogo (
    codigo INTEGER PRIMARY KEY,
    descripcion VARCHAR(50) NOT NULL UNIQUE,
    categoria VARCHAR(20) NOT NULL,
    es_final BOOLEAN DEFAULT FALSE,
    fecha_creacion TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    activo BOOLEAN DEFAULT TRUE
);

INSERT INTO estado_catalogo (codigo, descripcion, categoria, es_final) VALUES
(0, 'NO_COMPLETADO', 'INICIAL', FALSE),
(1, 'VENDIDO', 'ACTIVO', FALSE),
(2, 'PENDIENTE', 'ACTIVO', FALSE),
(3, 'VIGENTE', 'ACTIVO', FALSE),
(4, 'CANCELADA', 'FINALIZADO', TRUE),
(5, 'TERMINADO', 'FINALIZADO', TRUE),
(6, 'ANULADO', 'FINALIZADO', TRUE),
(7, 'CADUCADA', 'FINALIZADO', TRUE);
```

**Campos:**
- `codigo`: Código numérico del estado (PK)
- `descripcion`: Descripción textual del estado
- `categoria`: Categoría del estado (INICIAL, ACTIVO, FINALIZADO)
- `es_final`: Indica si es un estado terminal
- `fecha_creacion`: Timestamp de creación
- `activo`: Indica si el estado está activo para uso

## Consultas Comunes

### 1. Obtener Pólizas Vigentes
```sql
SELECT numero_poliza, estado 
FROM poliza 
WHERE estado = 3;
```

### 2. Obtener Histórico de una Póliza
```sql
SELECT 
    ph.id,
    ph.numero_poliza,
    ec1.descripcion as estado_anterior_desc,
    ec2.descripcion as estado_nuevo_desc,
    ph.fecha_cambio,
    ph.usuario_cambio
FROM poliza_historico ph
INNER JOIN estado_catalogo ec1 ON ph.estado_anterior = ec1.codigo
INNER JOIN estado_catalogo ec2 ON ph.estado_nuevo = ec2.codigo
WHERE ph.numero_poliza = '07800005473'
ORDER BY ph.fecha_cambio DESC;
```

### 3. Reporte de Cambios de Estado del Día
```sql
SELECT 
    p.numero_poliza,
    p.id_producto,
    ec1.descripcion as estado_anterior,
    ec2.descripcion as estado_nuevo,
    ph.fecha_cambio
FROM poliza_historico ph
INNER JOIN poliza p ON ph.numero_poliza = p.numero_poliza
INNER JOIN estado_catalogo ec1 ON ph.estado_anterior = ec1.codigo
INNER JOIN estado_catalogo ec2 ON ph.estado_nuevo = ec2.codigo
WHERE ph.fecha_cambio >= CURRENT_DATE
ORDER BY ph.fecha_cambio DESC;
```

### 4. Estadísticas de Pólizas por Estado
```sql
SELECT 
    ec.descripcion as estado,
    COUNT(*) as total_polizas,
    ROUND(COUNT(*) * 100.0 / (SELECT COUNT(*) FROM poliza), 2) as porcentaje
FROM poliza p
INNER JOIN estado_catalogo ec ON p.estado = ec.codigo
GROUP BY ec.codigo, ec.descripcion
ORDER BY total_polizas DESC;
```

## Consideraciones de Mantenimiento

### Backup y Recuperación
- **Frecuencia:** Backup completo diario a las 02:00 AM
- **Retención:** 30 días de backups completos
- **Backup Incremental:** Cada 6 horas
- **RTO (Recovery Time Objective):** 4 horas
- **RPO (Recovery Point Objective):** 6 horas

### Optimización de Performance
- Ejecutar `VACUUM ANALYZE` semanalmente en producción
- Monitorear tamaño de la tabla `poliza_historico` (crecimiento continuo)
- Revisar planes de ejecución de queries trimestralmente
- Considerar particionamiento de `poliza_historico` por fecha si supera 10M registros

### Archivado de Datos Históricos
- Archivar registros de `poliza_historico` mayores a 5 años en tabla de archivo fría
- Implementar política de retención según requerimientos regulatorios
- Considerar compresión de datos históricos antiguos

### Monitoreo
- Alertar si el tiempo de respuesta de queries supera 2 segundos
- Monitorear crecimiento de tablas mensualmente
- Alertar si el uso de conexiones supera el 80%
- Revisar locks y deadlocks diariamente

## Seguridad y Permisos

### Roles de Base de Datos

**Role: `dataflow_service`**
- Permisos: SELECT, UPDATE, INSERT en `poliza` y `poliza_historico`
- Usado por: Pipeline de Dataflow

**Role: `readonly_user`**
- Permisos: Solo SELECT en todas las tablas
- Usado por: Reportes y dashboards

**Role: `admin_user`**
- Permisos: Todos los permisos
- Usado por: Administradores de base de datos

### Auditoría
- Todos los cambios directos a la tabla `poliza` se registran automáticamente
- Log de conexiones habilitado
- Queries de escritura se auditan en logs del sistema

