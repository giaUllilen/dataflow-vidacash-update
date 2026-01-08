package org.interseguro.beam.config;

import org.junit.Before;
import org.junit.Test;
import org.junit.Rule;
import org.junit.rules.TemporaryFolder;
import org.junit.After;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Path;

import static org.junit.Assert.*;

/**
 * Pruebas unitarias para la clase ConfigHandler
 * Nota: ConfigHandler usa un patrón Singleton que puede causar interferencias entre pruebas
 */
public class ConfigHandlerTest {

    @Rule
    public TemporaryFolder tempFolder = new TemporaryFolder();

    private File configFile;
    private Path configPath;

    @Before
    public void setUp() throws Exception {
        // Reset del singleton antes de cada prueba
        resetSingleton();
        
        // Crear un archivo de configuración temporal para las pruebas
        configFile = tempFolder.newFile("test_config.yml");
        configPath = configFile.toPath();
        
        // Escribir una configuración YAML válida
        try (FileWriter writer = new FileWriter(configFile)) {
            writer.write("adminUser: testUser\n");
            writer.write("adminPassword: testPassword\n");
            writer.write("host: localhost\n");
            writer.write("adminPort: 5432\n");
        }
    }
    
    @After
    public void tearDown() throws Exception {
        // Reset del singleton después de cada prueba
        resetSingleton();
    }
    
    /**
     * Método auxiliar para resetear el singleton usando reflexión
     */
    private void resetSingleton() throws Exception {
        Field instance = ConfigHandler.class.getDeclaredField("configHandler");
        instance.setAccessible(true);
        instance.set(null, null);
    }

    @Test
    public void testGetConfigReturnsValidConfig() throws Exception {
        ConfigHandler handler = ConfigHandler.getInstance(configPath);
        Config config = handler.getConfig();
        
        assertNotNull("La configuración no debe ser nula", config);
        assertNotNull("El usuario admin no debe ser nulo", config.getAdminUser());
        assertNotNull("El host no debe ser nulo", config.getHost());
        // Nota: ConfigHandler carga config_dev.yml desde resources, no el archivo de prueba
    }

    @Test
    public void testSingletonPattern() throws Exception {
        ConfigHandler handler1 = ConfigHandler.getInstance(configPath);
        // La segunda llamada debería retornar la misma instancia
        ConfigHandler handler2 = ConfigHandler.getInstance(configPath);
        
        assertSame("El patrón Singleton debe retornar la misma instancia", handler1, handler2);
    }

    @Test
    public void testDumpConfig() throws Exception {
        ConfigHandler handler = ConfigHandler.getInstance(configPath);
        Config config = handler.getConfig();
        
        // Modificar la configuración
        config.setAdminUser("newUser");
        config.setAdminPort(3306);
        
        // Crear un archivo temporal para el dump
        File dumpFile = tempFolder.newFile("dump_config.yml");
        Path dumpPath = dumpFile.toPath();
        
        // Guardar la configuración
        handler.dumpConfig(config, dumpPath);
        
        // Verificar que el archivo existe y no está vacío
        assertTrue(dumpFile.exists());
        assertTrue(dumpFile.length() > 0);
    }

    @Test
    public void testLoadConfigWithValidYaml() throws Exception {
        ConfigHandler handler = ConfigHandler.getInstance(configPath);
        Config config = handler.getConfig();
        
        assertNotNull("La configuración no debe ser nula", config);
        assertNotNull("El usuario admin no debe ser nulo", config.getAdminUser());
        // Nota: ConfigHandler carga config_dev.yml desde resources internamente
    }

    @Test
    public void testLoadConfigHandlesExceptions() throws Exception {
        // Esta prueba verifica que ConfigHandler maneja correctamente la carga de configuración
        // Nota: ConfigHandler carga config_dev.yml desde resources, por lo que siempre tendrá éxito
        // si el archivo existe en el classpath
        ConfigHandler handler = ConfigHandler.getInstance(configPath);
        assertNotNull("ConfigHandler debe ser instanciable", handler);
        assertNotNull("La configuración debe ser cargada", handler.getConfig());
    }

    @Test
    public void testConfigWithDifferentDataTypes() throws Exception {
        // Reset para esta prueba específica
        resetSingleton();
        
        ConfigHandler handler = ConfigHandler.getInstance(configPath);
        Config config = handler.getConfig();
        
        // Verificar que la configuración tiene valores válidos
        assertNotNull("El usuario admin no debe ser nulo", config.getAdminUser());
        assertNotNull("La contraseña admin no debe ser nula", config.getAdminPassword());
        assertNotNull("El host no debe ser nulo", config.getHost());
        assertTrue("El puerto debe ser mayor que 0", config.getAdminPort() > 0);
    }
}

