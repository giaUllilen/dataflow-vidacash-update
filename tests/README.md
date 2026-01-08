# Pruebas Unitarias - Dataflow Vidacash Update

Este directorio contiene las pruebas unitarias para el proyecto Apache Beam Dataflow Vidacash Update.

## Estructura de Pruebas

```
src/test/java/org/interseguro/beam/
├── config/
│   ├── ConfigTest.java              # Pruebas para la clase Config
│   └── ConfigHandlerTest.java       # Pruebas para ConfigHandler
├── StarterPipelineTest.java         # Pruebas para StarterPipeline
├── VidacashApplicationTest.java     # Pruebas para VidacashApplication
└── README.md                        # Este archivo
```

## Descripción de las Pruebas

### ConfigTest.java
Pruebas para la clase `Config` que incluyen:
- Validación de getters y setters para todas las propiedades
- Prueba del método `toString()`
- Manejo de valores nulos
- Inicialización correcta del objeto

### ConfigHandlerTest.java
Pruebas para la clase `ConfigHandler` que incluyen:
- Carga de archivos de configuración YAML
- Patrón Singleton
- Persistencia de configuración (dump)
- Manejo de rutas inválidas
- Soporte para diferentes tipos de datos

### StarterPipelineTest.java
Pruebas para el pipeline de ejemplo que incluyen:
- Transformaciones de texto a mayúsculas
- Manejo de diferentes tipos de entrada (vacío, minúsculas, mixto)
- Procesamiento con caracteres especiales y números
- Validación de múltiples elementos

### VidacashApplicationTest.java
Pruebas para la aplicación principal que incluyen:
- Transformación `TransformUpperCase`
- Procesamiento de `TableRow` de BigQuery
- Validación de múltiples filas
- Manejo de diferentes tipos de datos

## Ejecutar las Pruebas

### Ejecutar todas las pruebas
```bash
mvn test
```

### Ejecutar una clase de prueba específica
```bash
mvn test -Dtest=ConfigTest
mvn test -Dtest=ConfigHandlerTest
mvn test -Dtest=StarterPipelineTest
mvn test -Dtest=VidacashApplicationTest
```

### Ejecutar un método de prueba específico
```bash
mvn test -Dtest=ConfigTest#testSetAndGetAdminPassword
```

### Ejecutar pruebas con reporte de cobertura
```bash
mvn clean test jacoco:report
```

### Ver resultados de las pruebas
Los resultados de las pruebas se pueden encontrar en:
- Reportes en formato texto: `target/surefire-reports/`
- Reportes XML: `target/surefire-reports/*.xml`

## Dependencias de Testing

Las siguientes dependencias están configuradas en el `pom.xml`:

- **JUnit 4.13.2**: Framework de pruebas unitarias
- **Mockito 3.12.4**: Framework para crear mocks y stubs
- **Apache Beam DirectRunner**: Para ejecutar pipelines en modo de prueba
- **Hamcrest 1.3**: Matchers para aserciones más expresivas

## Cobertura de Código

Las pruebas cubren:
- ✅ Clases de configuración (Config, ConfigHandler)
- ✅ Pipeline de ejemplo (StarterPipeline)
- ✅ Transformaciones principales (VidacashApplication)
- ✅ Manejo de errores y casos edge
- ✅ Validación de datos

## Mejores Prácticas

1. **Nomenclatura**: Todos los archivos de prueba terminan con `Test.java`
2. **Aislamiento**: Cada prueba es independiente y no depende de otras
3. **Limpieza**: Se usan `@Before` y `@Rule` para configuración y limpieza
4. **Aserciones claras**: Se usan mensajes descriptivos en las aserciones
5. **Cobertura**: Se prueban casos normales, edge cases y errores

## Agregar Nuevas Pruebas

Para agregar nuevas pruebas:

1. Crear un archivo `*Test.java` en el paquete correspondiente
2. Usar anotaciones de JUnit:
   - `@Test` para métodos de prueba
   - `@Before` para configuración previa
   - `@After` para limpieza posterior
   - `@Rule` para reglas (ej: TemporaryFolder)
3. Seguir el patrón AAA (Arrange-Act-Assert):
   ```java
   @Test
   public void testExampleMethod() {
       // Arrange (Preparar)
       Object obj = new Object();
       
       // Act (Actuar)
       String result = obj.method();
       
       // Assert (Verificar)
       assertEquals("expected", result);
   }
   ```

## Solución de Problemas

### Error: No se encuentra la clase de configuración
Asegúrate de que el archivo `config_dev.yml` existe en `src/main/resources/`

### Error: TestPipeline no funciona
Verifica que la dependencia `beam-runners-direct-java` está en el scope `test`

### Error: Tests fallan aleatoriamente
Los tests de Apache Beam deben ser determinísticos. Usa `PAssert` para validaciones

## Recursos Adicionales

- [JUnit 4 Documentation](https://junit.org/junit4/)
- [Mockito Documentation](https://site.mockito.org/)
- [Apache Beam Testing](https://beam.apache.org/documentation/pipelines/test-your-pipeline/)
- [Maven Surefire Plugin](https://maven.apache.org/surefire/maven-surefire-plugin/)

